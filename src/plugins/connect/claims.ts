import { randomUUID } from "node:crypto";
import { decodeFirstSqlRow } from "../sql-decode.js";
import { ClaimRowSchema } from "./schemas.js";
import { BusyError } from "./store.js";
import type { ConnectDeps, Guard, Link } from "./store.js";

const CLAIM_MS = 60_000;

export type Claim = {
  /** The peer redacted the message before it arrived here. */
  readonly isRedacted: boolean;
  readonly guard: Guard;
  /** Refuses the message if it still arrives, for example from a request the peer gave up on. */
  readonly markRedacted: () => Promise<void>;
};

const nowAnd = (ms: number): string => new Date(Date.now() + ms).toISOString();

const acquire = async (
  deps: ConnectDeps,
  link: Link,
  remoteId: string,
  owner: string,
): Promise<boolean> => {
  const { rows } = await deps.db.query(
    `INSERT INTO connect_receiving(connection_id,remote_id,claimed_by,claimed_until) VALUES (?,?,?,?)
     ON CONFLICT (connection_id, remote_id) DO UPDATE
       SET claimed_by = EXCLUDED.claimed_by, claimed_until = EXCLUDED.claimed_until
     WHERE connect_receiving.claimed_until IS NULL OR connect_receiving.claimed_until < ?
     RETURNING redacted`,
    [link.id, remoteId, owner, nowAnd(CLAIM_MS), nowAnd(0)],
  );

  const row = decodeFirstSqlRow(ClaimRowSchema, rows, "connect_receiving");

  if (row === null) {
    throw new BusyError();
  }

  return row.redacted === 1;
};

const release = async (
  deps: ConnectDeps,
  link: Link,
  remoteId: string,
  owner: string,
): Promise<void> => {
  const key = [link.id, remoteId, owner];

  await deps.db.query(
    "DELETE FROM connect_receiving WHERE connection_id=? AND remote_id=? AND claimed_by=? AND redacted=0",
    key,
  );
  await deps.db.query(
    `UPDATE connect_receiving SET claimed_by=NULL, claimed_until=NULL
      WHERE connection_id=? AND remote_id=? AND claimed_by=?`,
    key,
  );
};

/**
 * Runs `work` while no other request changes the same message, on any host. A peer that timed out
 * sends again while its first request may still be storing attachments here. After a minute another
 * request can take over, so everything `work` writes has to go through `guard`.
 */
export const withClaim = async <T>(
  deps: ConnectDeps,
  link: Link,
  remoteId: string,
  work: (claim: Claim) => Promise<T>,
): Promise<T> => {
  const owner = randomUUID();
  const isRedacted = await acquire(deps, link, remoteId, owner);

  const guard: Guard = async (tx) => {
    const { rows } = await tx.query(
      `SELECT 1 FROM connect_receiving
        WHERE connection_id=? AND remote_id=? AND claimed_by=? FOR UPDATE`,
      [link.id, remoteId, owner],
    );

    if (rows.length === 0) {
      throw new BusyError();
    }
  };

  const markRedacted = async (): Promise<void> => {
    await deps.db.tx(async (tx) => {
      await guard(tx);
      await tx.query(
        "UPDATE connect_receiving SET redacted=1 WHERE connection_id=? AND remote_id=?",
        [link.id, remoteId],
      );
    });
  };

  try {
    return await work({ isRedacted, guard, markRedacted });
  } finally {
    await release(deps, link, remoteId, owner);
  }
};
