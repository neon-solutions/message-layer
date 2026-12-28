import { Schema } from "effect";
import type { DbClient } from "../../db.js";
import type { DomainEvent } from "../../types.js";

const decodePromoted = Schema.decodeUnknownPromise(
  Schema.Struct({
    memoryId: Schema.String,
    promotedAt: Schema.String,
    promotedByActorId: Schema.String,
    summary: Schema.NullOr(Schema.String),
  }),
);

/**
 * The first promotion of a memory counts, also when another one failed and is tried again. Returns
 * the id of the memory.
 */
export const applyPromotion = async (db: DbClient, event: DomainEvent): Promise<string> => {
  const { memoryId, promotedAt, promotedByActorId, summary } = await decodePromoted(event.payload);

  await db.query(
    `UPDATE memory_units
        SET promoted=1, promoted_at=?, promoted_by_actor_id=?, promotion_summary=?, updated_at=?
      WHERE id=? AND org_id=? AND promoted=0`,
    [promotedAt, promotedByActorId, summary, promotedAt, memoryId, event.orgId],
  );

  return memoryId;
};
