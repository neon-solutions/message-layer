import type { KeyObject } from "node:crypto";
import type { DbClient, SqlDatabase } from "../../db.js";
import type { MessageLayerService } from "../../service.js";
import type { Principal, Visibility } from "../../types.js";
import { decodeFirstSqlRow, decodeSqlRows } from "../sql-decode.js";
import {
  ActorLinkRowSchema,
  ConnectionRowSchema,
  IdRowSchema,
  LocalIdRowSchema,
} from "./schemas.js";
import type { ConnectConnection, ThreadParent } from "./schemas.js";

export type ConnectDeps = {
  readonly db: SqlDatabase;
  readonly service: MessageLayerService;
};

export type Link = ConnectConnection & {
  readonly orgId: string;
  readonly visibility: Visibility;
  readonly peerKey: KeyObject;
  /** The connection's own actor. It reads the channel for delivery and adds remote authors. */
  readonly principal: Principal;
};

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

/** Remote id reserved for the connection's own actor. Deliveries can't carry an empty author id. */
const CONNECTION_ACTOR = "";

export const idempotencyKey = (connectionId: string, remoteMessageId: string): string =>
  `connect:${connectionId}:${remoteMessageId}`;

export const remotePrincipal = (link: Pick<Link, "orgId">, actorId: string): Principal => ({
  actorId,
  orgId: link.orgId,
  scopes: ["message:append", "thread:create"],
  provider: "connect",
});

const connectionPrincipal = (orgId: string, actorId: string): Principal => ({
  actorId,
  orgId,
  scopes: ["channel:admin"],
  provider: "connect",
});

type LinkKind = "actor" | "thread" | "artifact";

const findLocalId = async (
  deps: ConnectDeps,
  connectionId: string,
  kind: LinkKind,
  remoteId: string,
): Promise<string | null> => {
  const { rows } = await deps.db.query(
    "SELECT local_id FROM connect_links WHERE connection_id=? AND kind=? AND remote_id=?",
    [connectionId, kind, remoteId],
  );

  return decodeFirstSqlRow(LocalIdRowSchema, rows, "connect_links")?.local_id ?? null;
};

/**
 * Two requests can create the same actor, thread or artifact at once. The first to record it wins
 * and both use that one, so a retried delivery reaches the same stream under the same author.
 */
export const findOrLink = async (
  deps: ConnectDeps,
  key: {
    readonly connectionId: string;
    readonly kind: LinkKind;
    readonly remoteId: string;
  },
  options: {
    readonly create: () => Promise<string>;
    readonly discard?: (localId: string) => Promise<void>;
    readonly guard?: Guard;
  },
): Promise<string> => {
  const known = await findLocalId(deps, key.connectionId, key.kind, key.remoteId);

  if (known !== null) {
    return known;
  }

  const { create, discard, guard } = options;
  const created = await create();

  try {
    const isFirst = await deps.db.tx(async (tx) => {
      await guard?.(tx);

      const { rows } = await tx.query(
        `INSERT INTO connect_links(connection_id,kind,remote_id,local_id) VALUES (?,?,?,?)
         ON CONFLICT (connection_id, kind, remote_id) DO NOTHING
         RETURNING local_id`,
        [key.connectionId, key.kind, key.remoteId, created],
      );

      return rows.length > 0;
    });

    if (isFirst) {
      return created;
    }
  } catch (error) {
    // After any other error the link may exist, and a retry then uses it.
    if (error instanceof BusyError) {
      await discard?.(created);
    }

    throw error;
  }

  await discard?.(created);

  return findOrLink(deps, key, options);
};

/**
 * Lets an operator correct a wrong id, keeping the messages that wait. Once anything was sent or
 * received the id stays, because the received messages' idempotency keys contain it. While a host
 * holds the lease, its first message may already be on the way under the old id.
 */
const correctId = async (deps: ConnectDeps, connection: ConnectConnection): Promise<void> => {
  await deps.db.tx(async (tx) => {
    // Without the lock, the update could miss a cursor written after it started. A row that shows up
    // later wasn't locked, so it stays as it is.
    const { rows } = await tx.query(
      "SELECT id FROM connect_connections WHERE channel_id = ? FOR UPDATE",
      [connection.channelId],
    );

    if (rows.length === 0) {
      return;
    }

    await tx.query(
      `UPDATE connect_connections SET id = ?
        WHERE channel_id = ?
          AND (lease_until IS NULL OR lease_until < ?)
          AND NOT EXISTS (SELECT 1 FROM connect_connections o WHERE o.id = ?)
          AND NOT EXISTS (SELECT 1 FROM connect_cursors c WHERE c.connection_id = connect_connections.id)
          AND NOT EXISTS (
            SELECT 1 FROM connect_links l
             WHERE l.connection_id = connect_connections.id AND l.remote_id <> ?)`,
      [
        connection.id,
        connection.channelId,
        new Date().toISOString(),
        connection.id,
        CONNECTION_ACTOR,
      ],
    );
  });
};

const recordConnection = async (
  deps: ConnectDeps,
  connection: ConnectConnection,
): Promise<{ readonly orgId: string; readonly visibility: Visibility }> => {
  await correctId(deps, connection);

  await deps.db.query(
    `INSERT INTO connect_connections(id,org_id,channel_id,shared_after_seq,created_at)
     SELECT ?, c.org_id, c.id, COALESCE(n.next_seq - 1, 0), ?
       FROM channels c LEFT JOIN stream_counters n ON n.stream_id = c.id
      WHERE c.id = ?
     ON CONFLICT DO NOTHING`,
    [connection.id, new Date().toISOString(), connection.channelId],
  );

  const { rows } = await deps.db.query(
    `SELECT k.id, k.org_id, k.channel_id, c.visibility
       FROM connect_connections k JOIN channels c ON c.id = k.channel_id
      WHERE k.id = ? OR k.channel_id = ?`,
    [connection.id, connection.channelId],
  );

  const recorded = decodeSqlRows(ConnectionRowSchema, rows, "connect_connections");
  const [row] = recorded;

  if (row === undefined) {
    throw new Error(`connect: channel ${connection.channelId} of "${connection.id}" not found`);
  }

  const taken = recorded.find(
    ({ id, channel_id: channelId }) => id !== connection.id || channelId !== connection.channelId,
  );

  if (taken !== undefined) {
    throw new Error(
      `connect: "${taken.id}" already belongs to channel ${taken.channel_id}; use an id and a channel that no other connection has used`,
    );
  }

  return { orgId: row.org_id, visibility: row.visibility };
};

export const openLink = async (
  deps: ConnectDeps,
  connection: ConnectConnection,
  peerKey: KeyObject,
): Promise<Link> => {
  const { orgId, visibility } = await recordConnection(deps, connection);

  const actorId = await findOrLink(
    deps,
    { connectionId: connection.id, kind: "actor", remoteId: CONNECTION_ACTOR },
    {
      create: async () => {
        const created = await deps.service.createActor(
          orgId,
          "app",
          `${connection.peer.name} (connect)`,
        );

        await deps.service.addChannelMember(
          connectionPrincipal(orgId, created),
          connection.channelId,
          created,
        );

        return created;
      },
      discard: async (created) =>
        deps.service.removeChannelMember(
          connectionPrincipal(orgId, created),
          connection.channelId,
          created,
        ),
    },
  );

  return {
    ...connection,
    orgId,
    visibility,
    peerKey,
    principal: connectionPrincipal(orgId, actorId),
  };
};

export const isMember = async (deps: ConnectDeps, link: Link, actorId: string): Promise<boolean> => {
  const { rows } = await deps.db.query(
    "SELECT actor_id FROM memberships WHERE org_id=? AND actor_id=? AND channel_id=?",
    [link.orgId, actorId, link.channelId],
  );

  return rows.length > 0;
};

/** False while the operator paused sharing, and for a host whose configuration was replaced. */
export const isActive = async (deps: ConnectDeps, link: Link): Promise<boolean> => {
  const { rows } = await deps.db.query(
    `SELECT k.id FROM connect_connections k
       JOIN memberships m ON m.org_id = k.org_id AND m.channel_id = k.channel_id
      WHERE k.id = ? AND k.channel_id = ? AND m.actor_id = ?`,
    [link.id, link.channelId, link.principal.actorId],
  );

  return rows.length > 0;
};

/** Keyed by local actor id. */
export const remoteIdsByActor = async (
  deps: ConnectDeps,
  link: Link,
): Promise<ReadonlyMap<string, string>> => {
  const { rows } = await deps.db.query(
    "SELECT local_id, remote_id FROM connect_links WHERE connection_id=? AND kind='actor'",
    [link.id],
  );

  return new Map(
    decodeSqlRows(ActorLinkRowSchema, rows, "connect_links").map((row) => [
      row.local_id,
      row.remote_id,
    ]),
  );
};

export type Lease = { readonly owner: string; readonly durationMs: number };

/**
 * Takes the right to send for a connection. Without it, two hosts would send the same page and one
 * could deliver a message the other already recorded as rejected.
 */
export const acquireLease = async (
  deps: ConnectDeps,
  link: Pick<Link, "id" | "channelId">,
  lease: Lease,
): Promise<boolean> => {
  const now = Date.now();

  const { rows } = await deps.db.query(
    `UPDATE connect_connections SET lease_owner = ?, lease_until = ?
      WHERE id = ? AND channel_id = ? AND (lease_until IS NULL OR lease_until < ?)
      RETURNING id`,
    [
      lease.owner,
      new Date(now + lease.durationMs).toISOString(),
      link.id,
      link.channelId,
      new Date(now).toISOString(),
    ],
  );

  return rows.length > 0;
};

/** False once the lease ran out, even if it is free: another host may have sent since. */
export const renewLease = async (
  deps: ConnectDeps,
  connectionId: string,
  lease: Lease,
): Promise<boolean> => {
  const now = Date.now();

  const { rows } = await deps.db.query(
    `UPDATE connect_connections SET lease_until = ?
      WHERE id = ? AND lease_owner = ? AND lease_until >= ?
      RETURNING id`,
    [
      new Date(now + lease.durationMs).toISOString(),
      connectionId,
      lease.owner,
      new Date(now).toISOString(),
    ],
  );

  return rows.length > 0;
};

export const releaseLease = async (
  deps: ConnectDeps,
  connectionId: string,
  owner: string,
): Promise<void> => {
  await deps.db.query(
    "UPDATE connect_connections SET lease_owner=NULL, lease_until=NULL WHERE id=? AND lease_owner=?",
    [connectionId, owner],
  );
};

/** The channel message a thread hangs on, whichever side wrote it. */
export const findSharedMessage = async (
  deps: ConnectDeps,
  link: Link,
  parent: ThreadParent,
): Promise<string | null> => {
  const { rows } =
    parent.parentFrom === "recipient"
      ? await deps.db.query(
          `SELECT m.id
             FROM messages m
             JOIN connect_connections k ON k.id = ? AND k.channel_id = m.stream_id
            WHERE m.id = ? AND m.stream_seq > k.shared_after_seq`,
          [link.id, parent.parentMessageId],
        )
      : await deps.db.query(
          `SELECT m.id
             FROM connect_links a JOIN messages m ON m.actor_id = a.local_id
            WHERE a.connection_id = ? AND a.kind = 'actor'
              AND m.org_id = ? AND m.stream_id = ? AND m.idempotency_key = ?`,
          [link.id, link.orgId, link.channelId, idempotencyKey(link.id, parent.parentMessageId)],
        );

  return decodeFirstSqlRow(IdRowSchema, rows, "messages")?.id ?? null;
};

/** Call before sending a reply: without an answer, nothing else tells that the peer may have it. */
export const recordAttempt = async (
  deps: ConnectDeps,
  connectionId: string,
  stream: { readonly streamId: string; readonly afterSeq: number },
  seq: number,
): Promise<void> => {
  await deps.db.query(
    `INSERT INTO connect_cursors(connection_id,stream_id,sent_seq,attempted_seq) VALUES (?,?,?,?)
     ON CONFLICT (connection_id, stream_id) DO UPDATE SET attempted_seq = EXCLUDED.attempted_seq`,
    [connectionId, stream.streamId, stream.afterSeq, seq],
  );
};

/** Moves the cursor past `seq`. Returns false when another flush already moved it that far. */
export const advanceCursor = async (
  db: DbClient,
  connectionId: string,
  streamId: string,
  seq: number,
): Promise<boolean> => {
  const { rows } = await db.query(
    `INSERT INTO connect_cursors(connection_id,stream_id,sent_seq) VALUES (?,?,?)
     ON CONFLICT (connection_id, stream_id) DO UPDATE SET sent_seq = EXCLUDED.sent_seq
     WHERE connect_cursors.sent_seq < EXCLUDED.sent_seq
     RETURNING sent_seq`,
    [connectionId, streamId, seq],
  );

  return rows.length > 0;
};

export const rejectMessage = async (
  deps: ConnectDeps,
  connectionId: string,
  message: { readonly streamId: string; readonly seq: number },
  reason: string,
): Promise<void> => {
  await deps.db.tx(async (tx) => {
    if (await advanceCursor(tx, connectionId, message.streamId, message.seq)) {
      await tx.query(
        `UPDATE connect_connections
            SET rejected_count = rejected_count + 1, last_error = ?, last_error_at = ?
          WHERE id = ?`,
        [reason, new Date().toISOString(), connectionId],
      );
    }
  });
};

export const recordError = async (
  deps: ConnectDeps,
  connectionId: string,
  reason: string,
): Promise<void> => {
  await deps.db.query("UPDATE connect_connections SET last_error=?, last_error_at=? WHERE id=?", [
    reason,
    new Date().toISOString(),
    connectionId,
  ]);
};
