import { Predicate, Schema } from "effect";
import type { PluginRuntimeContext } from "../../plugins.js";
import type { DomainEvent } from "../../types.js";
import { MemoryRowSchema, mapRow } from "../memory/schemas.js";
import { decodeFirstSqlRow, decodeSqlRows } from "../sql-decode.js";
import {
  ActorRowSchema,
  BackfillMessageRowSchema,
  ChannelRowSchema,
  MessagePartRowSchema,
  OrgEntityRefRowSchema,
  ThreadRowSchema,
  VisibilityRowSchema,
  deterministicDocId,
  extractTextPayload,
  memoryUnitToDoc,
  tokenize,
} from "./schemas.js";
import type { SearchEntityType, UpsertInput } from "./schemas.js";

export const upsertDocument = async (
  ctx: PluginRuntimeContext,
  input: UpsertInput,
): Promise<void> => {
  const id = deterministicDocId(input.orgId, input.entityType, input.entityId);
  const now = new Date().toISOString();
  const keywords = JSON.stringify(tokenize(`${input.title} ${input.body}`));

  const existing = await ctx.service.db.query("SELECT 1 FROM search_documents WHERE id=?", [id]);

  if (existing.rows.length > 0) {
    await ctx.service.db.query(
      `UPDATE search_documents
          SET source_stream_id=?, source_stream_type=?, source_visibility=?, promoted=?,
              title=?, body=?, keywords_json=?, actor_type=?, metadata_json=?, updated_at=?
        WHERE id=?`,
      [
        input.sourceStreamId,
        input.sourceStreamType,
        input.sourceVisibility,
        input.promoted ? 1 : 0,
        input.title,
        input.body,
        keywords,
        input.actorType ?? null,
        JSON.stringify(input.metadata ?? {}),
        now,
        id,
      ],
    );

    return;
  }

  await ctx.service.db.query(
    `INSERT INTO search_documents(
        id, org_id, entity_type, entity_id,
        source_stream_id, source_stream_type, source_visibility, promoted,
        title, body, keywords_json, actor_type, metadata_json,
        created_at, updated_at
     ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
    [
      id,
      input.orgId,
      input.entityType,
      input.entityId,
      input.sourceStreamId,
      input.sourceStreamType,
      input.sourceVisibility,
      input.promoted ? 1 : 0,
      input.title,
      input.body,
      keywords,
      input.actorType ?? null,
      JSON.stringify(input.metadata ?? {}),
      now,
      now,
    ],
  );
};

export const deleteDocument = async (
  ctx: PluginRuntimeContext,
  orgId: string,
  entityType: SearchEntityType,
  entityId: string,
): Promise<void> => {
  const id = deterministicDocId(orgId, entityType, entityId);

  await ctx.service.db.query("DELETE FROM search_documents WHERE id=?", [id]);
};

export const indexActor = async (
  ctx: PluginRuntimeContext,
  orgId: string,
  actorId: string,
): Promise<void> => {
  const res = await ctx.service.db.query(
    "SELECT id, type, display_name, created_at FROM actors WHERE id=? AND org_id=?",
    [actorId, orgId],
  );

  const row = decodeFirstSqlRow(ActorRowSchema, res.rows, "actors");

  if (row === null) {
    return;
  }

  await upsertDocument(ctx, {
    orgId,
    entityType: "actor",
    entityId: row.id,
    sourceStreamId: null,
    sourceStreamType: null,
    sourceVisibility: null,
    promoted: false,
    title: row.display_name,
    body: `${row.display_name} (${row.type})`,
    actorType: row.type,
    metadata: { displayName: row.display_name, actorType: row.type, createdAt: row.created_at },
  });
};

export const indexChannelById = async (
  ctx: PluginRuntimeContext,
  orgId: string,
  channelId: string,
): Promise<void> => {
  const res = await ctx.service.db.query(
    "SELECT id, name, visibility, created_at FROM channels WHERE id=? AND org_id=?",
    [channelId, orgId],
  );

  const row = decodeFirstSqlRow(ChannelRowSchema, res.rows, "channels");

  if (row === null) {
    return;
  }

  await upsertDocument(ctx, {
    orgId,
    entityType: "channel",
    entityId: row.id,
    sourceStreamId: row.id,
    sourceStreamType: "channel",
    sourceVisibility: row.visibility,
    promoted: false,
    title: row.name,
    body: `#${row.name}`,
    metadata: { name: row.name, visibility: row.visibility, createdAt: row.created_at },
  });
};

const firstTextOfMessage = async (
  ctx: PluginRuntimeContext,
  messageId: string,
): Promise<string | null> => {
  const res = await ctx.service.db.query(
    "SELECT part_type, payload_json FROM message_parts WHERE message_id=? ORDER BY part_index ASC",
    [messageId],
  );

  const rows = decodeSqlRows(MessagePartRowSchema, res.rows, "message_parts");

  for (const r of rows) {
    if (r.part_type !== "text") {
      continue;
    }

    const text = extractTextPayload(r.payload_json);

    if (text !== null) {
      return text;
    }
  }

  return null;
};

export const indexThreadById = async (
  ctx: PluginRuntimeContext,
  orgId: string,
  threadId: string,
): Promise<void> => {
  const res = await ctx.service.db.query(
    "SELECT id, channel_id, parent_message_id, visibility, created_at FROM threads WHERE id=? AND org_id=?",
    [threadId, orgId],
  );

  const row = decodeFirstSqlRow(ThreadRowSchema, res.rows, "threads");

  if (row === null) {
    return;
  }

  const parentText = await firstTextOfMessage(ctx, row.parent_message_id);

  const title =
    parentText !== null && parentText.length > 0
      ? `re: ${parentText.slice(0, 80)}`
      : `thread ${row.id.slice(0, 6)}`;

  await upsertDocument(ctx, {
    orgId,
    entityType: "thread",
    entityId: row.id,
    sourceStreamId: row.id,
    sourceStreamType: "thread",
    sourceVisibility: row.visibility,
    promoted: false,
    title,
    body: title,
    metadata: {
      channelId: row.channel_id,
      parentMessageId: row.parent_message_id,
      visibility: row.visibility,
      createdAt: row.created_at,
    },
  });
};

export const indexMessage = async (
  ctx: PluginRuntimeContext,
  event: DomainEvent,
): Promise<void> => {
  const { streamId } = event;

  if (streamId === null) {
    return;
  }

  const messageId = Predicate.isString(event.payload.messageId) ? event.payload.messageId : null;
  const actorId = Predicate.isString(event.payload.actorId) ? event.payload.actorId : null;

  const streamType =
    event.payload.streamType === "channel" || event.payload.streamType === "thread"
      ? event.payload.streamType
      : null;

  if (messageId === null || actorId === null || streamType === null) {
    return;
  }

  const text = await firstTextOfMessage(ctx, messageId);

  if (text === null || text.length === 0) {
    // An earlier version may have had text.
    await deleteDocument(ctx, event.orgId, "message", messageId);

    return;
  }

  const visRes = await ctx.service.db.query(
    streamType === "channel"
      ? "SELECT visibility FROM channels WHERE id=?"
      : "SELECT visibility FROM threads WHERE id=?",
    [streamId],
  );

  const visRow = decodeFirstSqlRow(VisibilityRowSchema, visRes.rows, streamType);
  const visibility = visRow?.visibility ?? "private";

  await upsertDocument(ctx, {
    orgId: event.orgId,
    entityType: "message",
    entityId: messageId,
    sourceStreamId: streamId,
    sourceStreamType: streamType,
    sourceVisibility: visibility,
    promoted: false,
    title: text.length > 80 ? `${text.slice(0, 77)}…` : text,
    body: text,
    metadata: {
      messageId,
      actorId,
      streamId,
      streamType,
      // The message's own, which differ from the event's for an edit.
      streamSeq: event.payload.streamSeq,
      createdAt: event.payload.createdAt,
    },
  });
};

const hasMemoryTables = async (ctx: PluginRuntimeContext): Promise<boolean> => {
  const { rows } = await ctx.service.db.query(
    "SELECT 1 WHERE to_regclass('memory_units') IS NOT NULL",
  );

  return rows.length > 0;
};

/** Units with text from before their message changed. Memory replaces them, but only while it is on. */
const STALE_MEMORY_IDS_SQL = `
  SELECT s.memory_id FROM messages m JOIN memory_source_messages s ON s.message_id = m.id
   WHERE m.changed_seq IS NOT NULL AND s.created_at < COALESCE(m.redacted_at, m.edited_at)`;

const deleteStaleMemoriesOf = async (
  ctx: PluginRuntimeContext,
  orgId: string,
  messageId: string,
): Promise<void> => {
  if (await hasMemoryTables(ctx)) {
    await ctx.service.db.query(
      `DELETE FROM search_documents
        WHERE org_id=? AND entity_type='memory' AND entity_id IN (${STALE_MEMORY_IDS_SQL} AND m.id=?)`,
      [orgId, messageId],
    );
  }
};

/** A thread's title quotes the message it hangs on, and memories are made of messages. */
const refreshDerived = async (
  ctx: PluginRuntimeContext,
  orgId: string,
  messageId: string,
): Promise<void> => {
  const { rows } = await ctx.service.db.query(
    "SELECT id, org_id FROM threads WHERE org_id=? AND parent_message_id=?",
    [orgId, messageId],
  );

  await Promise.all(
    decodeSqlRows(OrgEntityRefRowSchema, rows, "threads").map(async (thread) =>
      indexThreadById(ctx, orgId, thread.id),
    ),
  );

  await deleteStaleMemoriesOf(ctx, orgId, messageId);
};

const MemoryWithSourcesRowSchema = Schema.Struct({
  ...MemoryRowSchema.fields,
  source_ids_json: Schema.String.pipe(Schema.Array, Schema.fromJsonString),
});

/** Memory can run without search and the other way round, so either may have missed changes. */
const catchUpWithMemories = async (ctx: PluginRuntimeContext): Promise<void> => {
  if (!(await hasMemoryTables(ctx))) {
    return;
  }

  await ctx.service.db.query(
    `DELETE FROM search_documents d
      WHERE d.entity_type='memory'
        AND (d.entity_id IN (${STALE_MEMORY_IDS_SQL})
          OR NOT EXISTS (SELECT 1 FROM memory_units u WHERE u.id = d.entity_id))`,
  );

  const { rows } = await ctx.service.db.query(
    `SELECT u.*, (
         SELECT CAST(COALESCE(JSON_AGG(s.message_id ORDER BY s.created_at), '[]') AS TEXT)
           FROM memory_source_messages s WHERE s.memory_id = u.id
       ) AS source_ids_json
       FROM memory_units u
      WHERE u.id NOT IN (${STALE_MEMORY_IDS_SQL})
        AND NOT EXISTS (
          SELECT 1 FROM search_documents d
           WHERE d.org_id = u.org_id AND d.entity_type='memory' AND d.entity_id = u.id)`,
  );

  for (const row of decodeSqlRows(MemoryWithSourcesRowSchema, rows, "memory_units")) {
    // oxlint-disable-next-line no-await-in-loop -- bound startup backfill DB fan-out on large databases
    await upsertDocument(ctx, memoryUnitToDoc(mapRow(row, [...row.source_ids_json])));
  }
};

export const handleSearchBusEvent = async (
  ctx: PluginRuntimeContext,
  event: DomainEvent,
): Promise<void> => {
  if (event.type === "channel.created" && Predicate.isString(event.payload.channelId)) {
    await indexChannelById(ctx, event.orgId, event.payload.channelId);

    return;
  }

  if (event.type === "thread.created" && Predicate.isString(event.payload.threadId)) {
    await indexThreadById(ctx, event.orgId, event.payload.threadId);

    return;
  }

  if (
    event.type === "membership.updated" &&
    event.payload.scope === "org" &&
    Predicate.isString(event.payload.actorId)
  ) {
    await indexActor(ctx, event.orgId, event.payload.actorId);

    return;
  }

  if (event.type === "message.appended") {
    await indexMessage(ctx, event);

    return;
  }

  if (event.type === "message.edited" && Predicate.isString(event.payload.messageId)) {
    await indexMessage(ctx, event);
    await refreshDerived(ctx, event.orgId, event.payload.messageId);

    return;
  }

  if (event.type === "message.redacted" && Predicate.isString(event.payload.messageId)) {
    await deleteDocument(ctx, event.orgId, "message", event.payload.messageId);
    await refreshDerived(ctx, event.orgId, event.payload.messageId);
  }
};

export const backfillExisting = async (ctx: PluginRuntimeContext): Promise<void> => {
  await catchUpWithMemories(ctx);

  const actorRes = await ctx.service.db.query("SELECT id, org_id FROM actors");
  const actors = decodeSqlRows(OrgEntityRefRowSchema, actorRes.rows, "actors");

  for (const a of actors) {
    // oxlint-disable-next-line no-await-in-loop -- bound startup backfill DB fan-out on large databases
    await indexActor(ctx, a.org_id, a.id);
  }

  const channelRes = await ctx.service.db.query("SELECT id, org_id FROM channels");
  const channels = decodeSqlRows(OrgEntityRefRowSchema, channelRes.rows, "channels");

  for (const c of channels) {
    // oxlint-disable-next-line no-await-in-loop -- bound startup backfill DB fan-out on large databases
    await indexChannelById(ctx, c.org_id, c.id);
  }

  const threadRes = await ctx.service.db.query("SELECT id, org_id FROM threads");
  const threads = decodeSqlRows(OrgEntityRefRowSchema, threadRes.rows, "threads");

  for (const t of threads) {
    // oxlint-disable-next-line no-await-in-loop -- bound startup backfill DB fan-out on large databases
    await indexThreadById(ctx, t.org_id, t.id);
  }

  const msgRes = await ctx.service.db.query(
    "SELECT id, org_id, stream_id, stream_type, actor_id, stream_seq, created_at FROM messages",
  );

  const messages = decodeSqlRows(BackfillMessageRowSchema, msgRes.rows, "messages");

  for (const m of messages) {
    // oxlint-disable-next-line no-await-in-loop -- bound startup backfill DB fan-out on large databases
    await indexMessage(ctx, {
      type: "message.appended",
      orgId: m.org_id,
      streamId: m.stream_id,
      streamSeq: m.stream_seq,
      createdAt: m.created_at,
      payload: {
        messageId: m.id,
        actorId: m.actor_id,
        streamType: m.stream_type,
        streamSeq: m.stream_seq,
        createdAt: m.created_at,
      },
    });
  }
};
