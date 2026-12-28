import { randomUUID } from "node:crypto";
import { decodeFirstSqlRow } from "../sql-decode.js";
import { ClaimRowSchema } from "./schemas.js";
import type { ConnectDeps, Link } from "./store.js";

const CLAIM_MS = 60_000;

export type Claim = {
  /** The peer redacted the message before it arrived here. */
  readonly isRedacted: boolean;
  /** Call right before a write. Throws if another request took over because this one was slow. */
  readonly renew: () => Promise<void>;
  /** Refuses the message if it still arrives, for example from a request the peer gave up on. */
  readonly markRedacted: () => Promise<void>;
};

/** Another request works on the same message, so the peer should try again. */
export class BusyError extends Error {
  constructor() {
    super("another delivery of this message is in progress");
    this.name = "BusyError";
  }
}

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
 * sends again while its first request may still be storing attachments here.
 */
export const withClaim = async <T>(
  deps: ConnectDeps,
  link: Link,
  remoteId: string,
  work: (claim: Claim) => Promise<T>,
): Promise<T> => {
  const owner = randomUUID();
  const isRedacted = await acquire(deps, link, remoteId, owner);

  try {
    return await work({
      isRedacted,
      renew: async () => {
        const { rows } = await deps.db.query(
          `UPDATE connect_receiving SET claimed_until = ?
            WHERE connection_id=? AND remote_id=? AND claimed_by=? RETURNING redacted`,
          [nowAnd(CLAIM_MS), link.id, remoteId, owner],
        );

        if (rows.length === 0) {
          throw new BusyError();
        }
      },
      markRedacted: async () => {
        await deps.db.query(
          "UPDATE connect_receiving SET redacted=1 WHERE connection_id=? AND remote_id=?",
          [link.id, remoteId],
        );
      },
    });
  } finally {
    await release(deps, link, remoteId, owner);
  }
};
