import { decodeFirstSqlRow, decodeSqlRows } from "../sql-decode.js";
import { ActorLinkRowSchema, IdRowSchema, ReceivedRowSchema } from "./schemas.js";
import { idempotencyKey } from "./store.js";
import type { ConnectDeps, Link } from "./store.js";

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

export type Received = typeof ReceivedRowSchema.Type;

/** A message the peer sent. Only its own messages match, so it can't change anyone else's. */
export const findReceived = async (
  deps: ConnectDeps,
  link: Link,
  remoteId: string,
): Promise<Received | null> => {
  const { rows } = await deps.db.query(
    `SELECT m.id, m.actor_id, m.stream_id, m.stream_type, m.redacted,
            (SELECT p.payload_json FROM message_parts p
              WHERE p.message_id = m.id ORDER BY p.part_index LIMIT 1) AS payload_json
       FROM connect_links a JOIN messages m ON m.actor_id = a.local_id
      WHERE a.connection_id = ? AND a.kind = 'actor'
        AND m.org_id = ? AND m.idempotency_key = ?
        AND m.stream_id IN (SELECT ? UNION ALL SELECT t.id FROM threads t WHERE t.channel_id = ?)`,
    [link.id, link.orgId, idempotencyKey(link.id, remoteId), link.channelId, link.channelId],
  );

  return decodeFirstSqlRow(ReceivedRowSchema, rows, "messages");
};

export const artifactLinkId = (remoteMessageId: string, digest: string): string =>
  `${remoteMessageId}:${digest}`;

/** Attachments received with an earlier version of a message that its current version doesn't have. */
export const droppedArtifacts = async (
  deps: ConnectDeps,
  link: Link,
  message: { readonly id: string; readonly remoteId: string },
): Promise<readonly (typeof ActorLinkRowSchema.Type)[]> => {
  const prefix = artifactLinkId(message.remoteId, "");

  const { rows } = await deps.db.query(
    `SELECT l.local_id, l.remote_id FROM connect_links l
      WHERE l.connection_id = ? AND l.kind = 'artifact' AND STARTS_WITH(l.remote_id, ?)
        AND NOT EXISTS (
          SELECT 1 FROM message_parts p
           WHERE p.message_id = ? AND p.part_type = 'artifact'
             AND STRPOS(p.payload_json, l.local_id) > 0)`,
    [link.id, prefix, message.id],
  );

  // The peer's ids can contain a colon, so another message's id can start with the prefix too.
  return decodeSqlRows(ActorLinkRowSchema, rows, "connect_links").filter(
    (row) => row.remote_id.lastIndexOf(":") === prefix.length - 1,
  );
};

export const unlinkArtifact = async (
  deps: ConnectDeps,
  link: Link,
  remoteId: string,
): Promise<void> => {
  await deps.db.query(
    "DELETE FROM connect_links WHERE connection_id=? AND kind='artifact' AND remote_id=?",
    [link.id, remoteId],
  );
};
