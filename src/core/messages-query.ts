import { Effect, Schema } from "effect";
import { buildQueryMessagesSql, buildUnreadSummarySql } from "./messages-query-sql.js";
import {
  encodeQueryCursor,
  validateQueryMessagesOptions,
  validateUnreadSummaryOptions,
} from "./messages-query-validation.js";
import { PartsJsonSchema, toRecordParts } from "./messages-parts-read.js";
import type { MessageDeps } from "./messages-read.js";
import { StreamTypeSchema } from "./schemas.js";
import type { Principal } from "./schemas.js";
import type {
  QueriedMessageRecord,
  QueryMessagesOptions,
  QueryMessagesResult,
  UnreadStreamSummary,
  UnreadSummaryOptions,
  UnreadSummaryResult,
} from "./types.js";

const QueriedMessageRowSchema = Schema.Struct({
  id: Schema.String,
  stream_id: Schema.String,
  stream_type: StreamTypeSchema,
  channel_id: Schema.String,
  stream_seq: Schema.Finite,
  actor_id: Schema.String,
  created_at: Schema.String,
  redacted: Schema.Finite,
  redacted_at: Schema.NullOr(Schema.String),
  edited_at: Schema.NullOr(Schema.String),
  parts_json: PartsJsonSchema,
});

const UnreadSummaryRowSchema = Schema.Struct({
  stream_id: Schema.String,
  stream_type: StreamTypeSchema,
  channel_id: Schema.String,
  cursor_seq: Schema.Finite,
  unread_count: Schema.Finite,
  latest_seq: Schema.Finite,
  latest_created_at: Schema.String,
  total_unread: Schema.Finite,
  total_streams: Schema.Finite,
});

export const queryMessagesOp = (deps: MessageDeps) =>
  Effect.fn("messages.query")(function* (
    principal: Principal,
    options: QueryMessagesOptions = {},
  ) {
    yield* deps.privacy.assertOrgActor(principal);

    const validated = yield* validateQueryMessagesOptions(options);

    if (validated.empty) {
      return { messages: [], nextCursor: null, hasMore: false } satisfies QueryMessagesResult;
    }

    const { sql, params } = buildQueryMessagesSql(principal, validated);
    const rows = yield* deps.db.queryRows(sql, params, QueriedMessageRowSchema);

    const hasMore = rows.length > validated.limit;
    const pageRows = hasMore ? rows.slice(0, validated.limit) : rows;

    const messages: QueriedMessageRecord[] = pageRows.map((row) => ({
      id: row.id,
      streamId: row.stream_id,
      streamType: row.stream_type,
      channelId: row.channel_id,
      streamSeq: row.stream_seq,
      actorId: row.actor_id,
      createdAt: row.created_at,
      redacted: row.redacted === 1,
      redactedAt: row.redacted_at,
      editedAt: row.edited_at,
      parts: toRecordParts(row.parts_json),
    }));

    const tail = hasMore ? pageRows.at(-1) : undefined;

    const nextCursor =
      tail === undefined
        ? null
        : encodeQueryCursor({
            createdAt: tail.created_at,
            streamId: tail.stream_id,
            streamSeq: tail.stream_seq,
            order: validated.order,
          });

    return { messages, nextCursor, hasMore } satisfies QueryMessagesResult;
  });

export const getUnreadSummaryOp = (deps: MessageDeps) =>
  Effect.fn("messages.unread_summary")(function* (
    principal: Principal,
    options: UnreadSummaryOptions = {},
  ) {
    yield* deps.privacy.assertOrgActor(principal);

    const validated = yield* validateUnreadSummaryOptions(options);

    if (validated.empty) {
      return {
        unread: validated.unread,
        totalUnread: 0,
        totalStreams: 0,
        streams: [],
      } satisfies UnreadSummaryResult;
    }

    const { sql, params } = buildUnreadSummarySql(principal, validated);
    const rows = yield* deps.db.queryRows(sql, params, UnreadSummaryRowSchema);

    const first = rows.at(0);

    const streams: UnreadStreamSummary[] = rows.map((row) => ({
      streamId: row.stream_id,
      streamType: row.stream_type,
      channelId: row.channel_id,
      unreadCount: row.unread_count,
      cursorSeq: row.cursor_seq,
      latestSeq: row.latest_seq,
      latestCreatedAt: row.latest_created_at,
    }));

    return {
      unread: validated.unread,
      totalUnread: first?.total_unread ?? 0,
      totalStreams: first?.total_streams ?? 0,
      streams,
    } satisfies UnreadSummaryResult;
  });
