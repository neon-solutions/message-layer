import type { StreamType } from "../../types.js";
import { decodeSqlRows } from "../sql-decode.js";
import { ChangeRowSchema, PendingStreamRowSchema } from "./schemas.js";
import type { ThreadParent } from "./schemas.js";
import type { ConnectDeps, Link } from "./store.js";

export type PendingStream = {
  readonly streamId: string;
  readonly streamType: StreamType;
  readonly parent: ThreadParent | null;
  readonly afterSeq: number;
  readonly lastSeq: number;
};

/** Streams with messages, edits or redactions the peer hasn't accepted. The channel comes first so parents precede threads. */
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
           ON p.id = t.parent_message_id AND p.stream_seq > k.shared_after_seq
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

export type Change = typeof ChangeRowSchema.Type;

/**
 * What happened in a stream, in order. A message shows up where it was posted and again where it
 * was last edited or redacted. It can't show up only once: the peer may have accepted the post
 * without its answer arriving, and then ignores the newer version in the repeated post. Messages
 * from before the channel was shared don't show up.
 */
export const listChanges = async (
  deps: ConnectDeps,
  link: Link,
  stream: Pick<PendingStream, "streamId" | "afterSeq" | "lastSeq">,
  limit: number,
): Promise<readonly Change[]> => {
  const { streamId, afterSeq, lastSeq } = stream;

  const { rows } = await deps.db.query(
    // The limit in each half lets its index stop early. Without it, a page reads all that waits.
    `(SELECT stream_seq AS seq, 'post' AS kind, id, actor_id, stream_seq,
             COALESCE(changed_seq, 0) AS revision
        FROM messages
       WHERE stream_id = ? AND stream_seq > ? AND stream_seq <= ? AND redacted = 0
       ORDER BY stream_seq LIMIT ?)
     UNION ALL
     (SELECT m.changed_seq, CASE WHEN m.redacted = 1 THEN 'redaction' ELSE 'edit' END, m.id,
             m.actor_id, m.stream_seq, m.changed_seq
        FROM messages m JOIN connect_connections k ON k.id = ?
       WHERE m.stream_id = ? AND m.changed_seq > ? AND m.changed_seq <= ?
         AND (m.stream_id <> k.channel_id OR m.stream_seq > k.shared_after_seq)
       ORDER BY m.changed_seq LIMIT ?)
     ORDER BY seq LIMIT ?`,
    [streamId, afterSeq, lastSeq, limit, link.id, streamId, afterSeq, lastSeq, limit, limit],
  );

  return decodeSqlRows(ChangeRowSchema, rows, "connect changes");
};

/**
 * True if the message is redacted, for a post in a thread if the thread's parent is, and for an
 * edit if the post was withheld for that reason. Another edit under a redacted parent goes out,
 * because the peer has the old version. A parent without `changed_seq` was redacted by a version
 * that didn't record what it withheld, so no edit under it goes out.
 */
export const isWithdrawn = async (
  deps: ConnectDeps,
  link: Pick<Link, "id">,
  streamId: string,
  { id, kind }: Pick<Change, "id" | "kind">,
): Promise<boolean> => {
  const { rows } = await deps.db.query(
    `SELECT id FROM messages WHERE id = ? AND redacted = 1
     UNION ALL
     SELECT p.id FROM threads t JOIN messages p ON p.id = t.parent_message_id
      WHERE t.id = ? AND p.redacted = 1 AND (p.changed_seq IS NULL OR CAST(? AS TEXT) = 'post')
     UNION ALL
     SELECT message_id FROM connect_withheld WHERE connection_id = ? AND message_id = ?`,
    [id, streamId, kind, link.id, id],
  );

  return rows.length > 0;
};

/** Records nothing for a post that was sent before without an answer: the peer may have it. */
export const recordWithheld = async (
  deps: ConnectDeps,
  link: Pick<Link, "id">,
  streamId: string,
  { id, seq }: Pick<Change, "id" | "seq">,
): Promise<void> => {
  await deps.db.query(
    `INSERT INTO connect_withheld(connection_id,message_id)
     SELECT ?, ? WHERE NOT EXISTS (
       SELECT 1 FROM connect_cursors
        WHERE connection_id = ? AND stream_id = ? AND attempted_seq >= ?)
     ON CONFLICT DO NOTHING`,
    [link.id, id, link.id, streamId, seq],
  );
};
