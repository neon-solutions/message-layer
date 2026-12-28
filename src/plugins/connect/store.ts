import type { KeyObject } from "node:crypto";
import type { DbClient, SqlDatabase } from "../../db.js";
import type { MessageLayerService } from "../../service.js";
import type { Principal, StreamType, Visibility } from "../../types.js";
import { decodeFirstSqlRow, decodeSqlRows } from "../sql-decode.js";
import {
  ActorLinkRowSchema,
  ConnectionRowSchema,
  IdRowSchema,
  LocalIdRowSchema,
  PendingStreamRowSchema,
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
  create: () => Promise<string>,
  discard?: (localId: string) => Promise<void>,
): Promise<string> => {
  const known = await findLocalId(deps, key.connectionId, key.kind, key.remoteId);

  if (known !== null) {
    return known;
  }

  const created = await create();

  const { rows } = await deps.db.query(
    `INSERT INTO connect_links(connection_id,kind,remote_id,local_id) VALUES (?,?,?,?)
     ON CONFLICT (connection_id, kind, remote_id) DO NOTHING
     RETURNING local_id`,
    [key.connectionId, key.kind, key.remoteId, created],
  );

  if (rows.length > 0) {
    return created;
  }

  await discard?.(created);

  return findOrLink(deps, key, create, discard);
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
    async () => {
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
    async (created) =>
      deps.service.removeChannelMember(
        connectionPrincipal(orgId, created),
        connection.channelId,
        created,
      ),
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

/** True if the message or, in a thread, its parent was redacted. */
export const isRedacted = async (
  deps: ConnectDeps,
  message: { readonly streamId: string; readonly id: string },
): Promise<boolean> => {
  const { rows } = await deps.db.query(
    `SELECT id FROM messages
      WHERE redacted = 1
        AND (id = ? OR id = (SELECT parent_message_id FROM threads WHERE id = ?))`,
    [message.id, message.streamId],
  );

  return rows.length > 0;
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

export const findDelivered = async (
  deps: ConnectDeps,
  link: Link,
  input: { readonly streamId: string; readonly actorId: string; readonly remoteId: string },
): Promise<string | null> => {
  const { rows } = await deps.db.query(
    "SELECT id FROM messages WHERE org_id=? AND stream_id=? AND actor_id=? AND idempotency_key=?",
    [link.orgId, input.streamId, input.actorId, idempotencyKey(link.id, input.remoteId)],
  );

  return decodeFirstSqlRow(IdRowSchema, rows, "messages")?.id ?? null;
};

export type PendingStream = {
  readonly streamId: string;
  readonly streamType: StreamType;
  readonly parent: ThreadParent | null;
  readonly afterSeq: number;
  readonly lastSeq: number;
};

/** Streams with messages the peer hasn't accepted. The channel comes first so parents precede threads. */
export const pendingStreams = async (
  deps: ConnectDeps,
  connectionId: string,
): Promise<readonly PendingStream[]> => {
  const { rows } = await deps.db.query(
    `WITH shared AS (
       SELECT k.channel_id AS stream_id, 'channel' AS stream_type, NULL AS parent_message_id,
              NULL AS parent_from, k.shared_after_seq AS first_seq, '' AS created_at
         FROM connect_connections k WHERE k.id = ?
       UNION ALL
       SELECT t.id, 'thread',
              CASE WHEN a.local_id IS NULL THEN p.id
                   ELSE SUBSTR(p.idempotency_key, LENGTH('connect:' || k.id || ':') + 1) END,
              CASE WHEN a.local_id IS NULL THEN 'sender' ELSE 'recipient' END, 0, t.created_at
         FROM connect_connections k
         JOIN channels c ON c.id = k.channel_id
         JOIN threads t
           ON t.org_id = c.org_id AND t.channel_id = c.id AND t.visibility = c.visibility
         JOIN messages p
           ON p.id = t.parent_message_id AND p.stream_seq > k.shared_after_seq AND p.redacted = 0
         LEFT JOIN connect_links a
           ON a.connection_id = k.id AND a.kind = 'actor' AND a.local_id = p.actor_id
        WHERE k.id = ?
     )
     SELECT s.stream_id, s.stream_type, s.parent_message_id, s.parent_from,
            COALESCE(cur.sent_seq, s.first_seq) AS after_seq, n.next_seq - 1 AS last_seq
       FROM shared s
       JOIN stream_counters n ON n.stream_id = s.stream_id
       LEFT JOIN connect_cursors cur ON cur.connection_id = ? AND cur.stream_id = s.stream_id
      WHERE n.next_seq - 1 > COALESCE(cur.sent_seq, s.first_seq)
      ORDER BY s.stream_type, s.created_at`,
    [connectionId, connectionId, connectionId],
  );

  return decodeSqlRows(PendingStreamRowSchema, rows, "connect pending streams").map((row) => ({
    streamId: row.stream_id,
    streamType: row.stream_type,
    parent:
      row.parent_message_id === null || row.parent_from === null
        ? null
        : { parentMessageId: row.parent_message_id, parentFrom: row.parent_from },
    afterSeq: row.after_seq,
    lastSeq: row.last_seq,
  }));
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
