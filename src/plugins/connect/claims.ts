import { randomUUID } from "node:crypto";
import type { DbClient } from "../../db.js";
import { decodeFirstSqlRow } from "../sql-decode.js";
import { ClaimRowSchema } from "./schemas.js";
import type { ConnectDeps, Link } from "./store.js";

const CLAIM_MS = 60_000;

/** Another request works on the same message, so the peer should try again. */
export class BusyError extends Error {
  constructor() {
    super("another delivery of this message is in progress");
    this.name = "BusyError";
  }
}

/**
 * Throws a `BusyError` if another request took over the message. Otherwise none can until `tx`
 * ends, so what `tx` writes is there for the next one to find.
 */
export type Guard = (tx: DbClient) => Promise<void>;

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
  const claim = [owner, nowAnd(CLAIM_MS)];

  const created = await deps.db.query(
    `INSERT INTO connect_receiving(connection_id,remote_id,claimed_by,claimed_until)
     VALUES (?,?,?,?) ON CONFLICT DO NOTHING RETURNING redacted`,
    [link.id, remoteId, ...claim],
  );

  // Waiting for a request that is writing would hold a connection for each time the peer retries.
  const { rows } =
    created.rows.length > 0
      ? created
      : await deps.db.query(
          `UPDATE connect_receiving r SET claimed_by = ?, claimed_until = ?
             FROM (SELECT connection_id, remote_id FROM connect_receiving
                    WHERE connection_id = ? AND remote_id = ?
                      AND (claimed_until IS NULL OR claimed_until < ?)
                      FOR UPDATE SKIP LOCKED) free
            WHERE r.connection_id = free.connection_id AND r.remote_id = free.remote_id
            RETURNING r.redacted`,
          [...claim, link.id, remoteId, nowAnd(0)],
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
