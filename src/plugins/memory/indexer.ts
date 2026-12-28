import { randomUUID } from "node:crypto";
import { Predicate } from "effect";
import type { DbClient } from "../../db.js";
import type { PluginRuntimeContext } from "../../plugins.js";
import type { DomainEvent } from "../../types.js";
import { decodeFirstSqlRow, decodeSqlRows } from "../sql-decode.js";
import {
  ChangedMessageRowSchema,
  MemoryIdRowSchema,
  MemoryRowSchema,
  STALE_SOURCES_SQL,
  chunkIntoCandidates,
  contentHash,
  extractKeywords,
  isFiller,
  mapRow,
  normalizeText,
  notifyProviders,
  summarize,
} from "./schemas.js";
import type { MemoryUnit } from "./schemas.js";
import {
  hydrateTextParts,
  loadMemoryById,
  loadMemorySourceIds,
  resolveSourceStream,
} from "./store.js";
import type { ResolvedStream } from "./store.js";

type UpsertCandidateInput = {
  readonly orgId: string;
  readonly streamId: string;
  readonly resolved: ResolvedStream;
  readonly messageId: string;
  readonly actorId: string;
  readonly canonical: string;
  readonly changedSeq: number | null;
  readonly now: string;
};

const insertSource = async (
  db: DbClient,
  input: UpsertCandidateInput,
  memoryId: string,
): Promise<void> => {
  await db.query(
    `INSERT INTO memory_source_messages(memory_id,org_id,message_id,actor_id,created_at,changed_seq)
     VALUES (?,?,?,?,?,?)
     ON CONFLICT (memory_id, message_id) DO UPDATE SET changed_seq = EXCLUDED.changed_seq`,
    [memoryId, input.orgId, input.messageId, input.actorId, input.now, input.changedSeq],
  );
};

const insertCandidateUnit = async (
  ctx: PluginRuntimeContext,
  input: UpsertCandidateInput,
  hash: string,
): Promise<MemoryUnit> => {
  const id = randomUUID().replaceAll("-", "");
  const summary = summarize(input.canonical);
  const keywords = extractKeywords(input.canonical);

  // A unit without its source would keep the text of a message that is redacted later.
  await ctx.service.db.tx(async (tx) => {
    await tx.query(
      `INSERT INTO memory_units(
          id,org_id,source_stream_id,source_stream_type,source_visibility,
          content_hash,canonical_text,summary,keywords_json,
          created_by_actor_id,promoted,created_at,updated_at
       ) VALUES (?,?,?,?,?,?,?,?,?,?,0,?,?)`,
      [
        id,
        input.orgId,
        input.streamId,
        input.resolved.streamType,
        input.resolved.visibility,
        hash,
        input.canonical,
        summary,
        JSON.stringify(keywords),
        input.actorId,
        input.now,
        input.now,
      ],
    );
    await insertSource(tx, input, id);
  });

  return {
    id,
    orgId: input.orgId,
    sourceStreamId: input.streamId,
    sourceStreamType: input.resolved.streamType,
    sourceVisibility: input.resolved.visibility,
    canonicalText: input.canonical,
    summary,
    keywords,
    createdByActorId: input.actorId,
    sourceMessageIds: [input.messageId],
    promoted: false,
    promotedAt: null,
    promotedByActorId: null,
    promotionSummary: null,
    createdAt: input.now,
    updatedAt: input.now,
  };
};

const upsertCandidateUnit = async (
  ctx: PluginRuntimeContext,
  input: UpsertCandidateInput,
): Promise<MemoryUnit> => {
  const hash = contentHash(input.orgId, input.streamId, input.canonical);

  const existingRes = await ctx.service.db.query(
    "SELECT * FROM memory_units WHERE org_id=? AND source_stream_id=? AND content_hash=?",
    [input.orgId, input.streamId, hash],
  );

  const existing = decodeFirstSqlRow(MemoryRowSchema, existingRes.rows, "memory_units");

  if (existing === null) {
    return insertCandidateUnit(ctx, input, hash);
  }

  await insertSource(ctx.service.db, input, existing.id);
  await ctx.service.db.query("UPDATE memory_units SET updated_at=? WHERE id=?", [
    input.now,
    existing.id,
  ]);

  return mapRow({ ...existing, updated_at: input.now }, await loadMemorySourceIds(ctx, existing.id));
};

export const ingestMessageAppended = async (
  ctx: PluginRuntimeContext,
  event: DomainEvent,
): Promise<void> => {
  const { streamId } = event;
  const messageId = Predicate.isString(event.payload.messageId) ? event.payload.messageId : null;
  const actorId = Predicate.isString(event.payload.actorId) ? event.payload.actorId : null;

  if (streamId === null || messageId === null || actorId === null) {
    return;
  }

  const { texts, changedSeq } = await hydrateTextParts(ctx, messageId);

  if (texts.length === 0) {
    return;
  }

  const resolved = await resolveSourceStream(ctx, streamId);

  if (resolved === null) {
    return;
  }

  const now = new Date().toISOString();

  const candidates = texts
    .flatMap((rawText) => chunkIntoCandidates(normalizeText(rawText)))
    .filter((candidate) => !isFiller(candidate));

  const newOrUpdated: MemoryUnit[] = [];

  // oxlint-disable-next-line anti-slop-martinfowler/loops -- candidates can share content_hash and must upsert sequentially
  for (const canonical of candidates) {
    // oxlint-disable-next-line no-await-in-loop -- candidates in one message can hash identically and must upsert sequentially
    const unit = await upsertCandidateUnit(ctx, {
      orgId: event.orgId,
      streamId,
      resolved,
      messageId,
      actorId,
      canonical,
      changedSeq,
      now,
    });

    newOrUpdated.push(unit);
  }

  for (const unit of newOrUpdated) {
    // oxlint-disable-next-line no-await-in-loop -- preserve deterministic provider notification ordering
    await notifyProviders({ kind: "upsert", unit });
  }
};

export const applyPromotion = async (
  ctx: PluginRuntimeContext,
  event: DomainEvent,
): Promise<void> => {
  const memoryId = Predicate.isString(event.payload.memoryId) ? event.payload.memoryId : null;

  if (memoryId === null) {
    return;
  }

  const promotedAt = Predicate.isString(event.payload.promotedAt)
    ? event.payload.promotedAt
    : new Date().toISOString();

  const promotedBy = Predicate.isString(event.payload.promotedByActorId)
    ? event.payload.promotedByActorId
    : null;

  const summary = Predicate.isString(event.payload.summary) ? event.payload.summary : null;

  await ctx.service.db.query(
    `UPDATE memory_units
        SET promoted=1, promoted_at=?, promoted_by_actor_id=?, promotion_summary=?, updated_at=?
      WHERE id=? AND org_id=?`,
    [promotedAt, promotedBy, summary, promotedAt, memoryId, event.orgId],
  );

  const unit = await loadMemoryById(ctx, event.orgId, memoryId);

  if (unit !== null) {
    await notifyProviders({ kind: "upsert", unit });
  }
};

export const applyMessageRedaction = async (
  ctx: PluginRuntimeContext,
  event: DomainEvent,
): Promise<void> => {
  const messageId = Predicate.isString(event.payload.messageId) ? event.payload.messageId : null;

  if (messageId === null) {
    return;
  }

  const { linked, deleted } = await ctx.service.db.tx(async (tx) => {
    const sources = await tx.query(
      "DELETE FROM memory_source_messages WHERE message_id=? AND org_id=? RETURNING memory_id",
      [messageId, event.orgId],
    );

    const ids = decodeSqlRows(MemoryIdRowSchema, sources.rows, "memory_source_messages").map(
      (row) => row.memory_id,
    );

    const units = await tx.query(
      `DELETE FROM memory_units u
        WHERE u.org_id=? AND u.id IN (SELECT JSONB_ARRAY_ELEMENTS_TEXT(CAST(? AS JSONB)))
          AND NOT EXISTS (SELECT 1 FROM memory_source_messages s WHERE s.memory_id = u.id)
       RETURNING u.id AS memory_id`,
      [event.orgId, JSON.stringify(ids)],
    );

    const gone = decodeSqlRows(MemoryIdRowSchema, units.rows, "memory_units");

    return { linked: ids, deleted: new Set(gone.map((row) => row.memory_id)) };
  });

  await Promise.all(
    linked.map(async (memoryId) => {
      const unit = deleted.has(memoryId) ? null : await loadMemoryById(ctx, event.orgId, memoryId);

      await notifyProviders(
        unit === null
          ? { kind: "delete", orgId: event.orgId, memoryId }
          : { kind: "upsert", unit },
      );
    }),
  );
};

export const applyMessageEdit = async (
  ctx: PluginRuntimeContext,
  event: DomainEvent,
): Promise<void> => {
  await applyMessageRedaction(ctx, event);
  await ingestMessageAppended(ctx, event);
};

/** Drops what was derived from an older version of a message that changed while memory was off. */
export const catchUpWithChanges = async (ctx: PluginRuntimeContext): Promise<void> => {
  // Before 0.4.0, a stop between two writes could leave a unit that no redaction finds.
  await ctx.service.db.query(
    `DELETE FROM memory_units u
      WHERE NOT EXISTS (SELECT 1 FROM memory_source_messages s WHERE s.memory_id = u.id)`,
  );

  const { rows } = await ctx.service.db.query(
    `SELECT DISTINCT m.id, m.org_id, m.stream_id, m.actor_id, m.created_at
       FROM ${STALE_SOURCES_SQL} ORDER BY m.id`,
  );

  for (const message of decodeSqlRows(ChangedMessageRowSchema, rows, "messages")) {
    // oxlint-disable-next-line no-await-in-loop -- messages can share a unit and must be applied sequentially
    await applyMessageEdit(ctx, {
      type: "message.edited",
      orgId: message.org_id,
      streamId: message.stream_id,
      streamSeq: null,
      createdAt: message.created_at,
      payload: { messageId: message.id, actorId: message.actor_id },
    });
  }
};
