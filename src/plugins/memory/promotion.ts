import { Schema } from "effect";
import type { DbClient, SqlDatabase } from "../../db.js";
import type { DomainEvent } from "../../types.js";
import { decodeSqlRows } from "../sql-decode.js";
import { forgetMessages, lockOrg, lockStreams } from "./messages.js";
import type { Forgotten } from "./messages.js";

const MessageVersionSchema = Schema.Struct({
  messageId: Schema.String,
  changedSeq: Schema.NullOr(Schema.Finite),
});

type MessageVersion = typeof MessageVersionSchema.Type;

const decodePromoted = Schema.decodeUnknownPromise(
  Schema.Struct({
    memoryId: Schema.String,
    promotedAt: Schema.String,
    promotedByActorId: Schema.String,
    sourceStreamId: Schema.String,
    summary: Schema.NullOr(Schema.String),
    sources: MessageVersionSchema.pipe(Schema.Array, Schema.NullOr),
  }),
);

export const loadSources = async (
  db: DbClient,
  memoryId: string,
): Promise<readonly MessageVersion[]> => {
  const { rows } = await db.query(
    `SELECT message_id AS "messageId", changed_seq AS "changedSeq"
       FROM memory_source_messages WHERE memory_id = ?`,
    [memoryId],
  );

  return decodeSqlRows(MessageVersionSchema, rows, "memory_source_messages");
};

/**
 * The first promotion of a memory counts, also when another one failed and is tried again. It holds
 * for the messages that the memory had when it was approved. What else said the same since then is
 * read again, and becomes a memory of its own.
 */
export const applyPromotion = async (db: SqlDatabase, event: DomainEvent): Promise<Forgotten> => {
  const { memoryId, promotedAt, promotedByActorId, sources, sourceStreamId, summary } =
    await decodePromoted(event.payload);

  return db.tx(async (tx) => {
    await lockStreams(tx, [sourceStreamId]);
    await lockOrg(tx, event.orgId);

    const { rows } = await tx.query(
      `UPDATE memory_units
          SET promoted=1, promoted_at=?, promoted_by_actor_id=?, promotion_summary=?, updated_at=?
        WHERE id=? AND org_id=? AND source_stream_id=? AND promoted=0 RETURNING id`,
      [promotedAt, promotedByActorId, summary, promotedAt, memoryId, event.orgId, sourceStreamId],
    );

    if (rows.length === 0) {
      return { deleted: [], kept: [] };
    }

    const current = await loadSources(tx, memoryId);

    const later = current.filter(
      ({ changedSeq, messageId }) =>
        sources?.some((one) => one.messageId === messageId && one.changedSeq === changedSeq) ===
        false,
    );

    // Deletes the memory if no approved message is left.
    const forgotten = await forgetMessages(
      tx,
      later.map(({ messageId }) => messageId),
      memoryId,
    );

    return { deleted: forgotten.deleted, kept: [memoryId, ...forgotten.kept] };
  });
};
