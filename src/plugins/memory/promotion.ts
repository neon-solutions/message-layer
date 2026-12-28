import { randomUUID } from "node:crypto";
import { Schema } from "effect";
import type { SqlDatabase } from "../../db.js";
import type { DomainEvent } from "../../types.js";
import { decodeSqlRows } from "../sql-decode.js";
import { lockStreams } from "./messages.js";

const decodePromoted = Schema.decodeUnknownPromise(
  Schema.Struct({
    memoryId: Schema.String,
    promotedAt: Schema.String,
    promotedByActorId: Schema.String,
    sourceStreamId: Schema.String,
    summary: Schema.NullOr(Schema.String),
    sourceMessageIds: Schema.String.pipe(Schema.Array, Schema.NullOr),
  }),
);

const SourceRowSchema = Schema.Struct({ message_id: Schema.String, derivation: Schema.String });

/**
 * The first promotion of a memory counts, also when another one failed and is tried again. It holds
 * for the messages that the memory had when it was approved: what else said the same since then
 * becomes a memory of its own. Returns the ids of the memories that changed.
 */
export const applyPromotion = async (
  db: SqlDatabase,
  event: DomainEvent,
): Promise<readonly string[]> => {
  const { memoryId, promotedAt, promotedByActorId, sourceMessageIds, sourceStreamId, summary } =
    await decodePromoted(event.payload);

  return db.tx(async (tx) => {
    await lockStreams(tx, [sourceStreamId]);

    const { rows } = await tx.query(
      `SELECT s.message_id, COALESCE(s.derivation_id, s.message_id) AS derivation
         FROM memory_source_messages s JOIN memory_units u ON u.id = s.memory_id
         JOIN organizations o ON o.id = u.org_id
        WHERE u.id = ? AND u.org_id = ? AND u.source_stream_id = ? AND u.promoted = 0
          FOR KEY SHARE OF o`,
      [memoryId, event.orgId, sourceStreamId],
    );

    const sources = decodeSqlRows(SourceRowSchema, rows, "memory_source_messages");

    const later = new Set(
      sources
        .filter((row) => sourceMessageIds?.includes(row.message_id) === false)
        .map((row) => row.derivation),
    );

    // Promoted already, or gone.
    if (sources.every((row) => later.has(row.derivation))) {
      return [];
    }

    await tx.query(
      `UPDATE memory_units
          SET promoted=1, promoted_at=?, promoted_by_actor_id=?, promotion_summary=?, updated_at=?
        WHERE id=?`,
      [promotedAt, promotedByActorId, summary, promotedAt, memoryId],
    );

    if (later.size === 0) {
      return [memoryId];
    }

    const ownId = randomUUID().replaceAll("-", "");

    await tx.query(
      `INSERT INTO memory_units(
         id, org_id, source_stream_id, source_stream_type, source_visibility, content_hash,
         canonical_text, summary, keywords_json, created_by_actor_id, promoted, created_at, updated_at)
       SELECT ?, org_id, source_stream_id, source_stream_type, source_visibility, content_hash,
              canonical_text, summary, keywords_json, created_by_actor_id, 0, created_at, updated_at
         FROM memory_units WHERE id = ?`,
      [ownId, memoryId],
    );
    await tx.query(
      `UPDATE memory_source_messages SET memory_id = ?
        WHERE memory_id = ? AND COALESCE(derivation_id, message_id) IN (
          SELECT jsonb_array_elements_text(CAST(? AS JSONB)))`,
      [ownId, memoryId, JSON.stringify([...later])],
    );

    return [memoryId, ownId];
  });
};
