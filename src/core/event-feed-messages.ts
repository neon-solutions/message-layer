import { Effect, Predicate, Schema } from "effect";
import type { SqlReader } from "./db.js";
import { readPage } from "./event-feed-page.js";
import type { FeedDeps, FeedEvent, FeedPosition } from "./event-feed-page.js";
import { buildReadableStreamsCte } from "./readable-streams-sql.js";
import type { SqlQuery } from "./readable-streams-sql.js";
import { matchesLevel } from "./notifications-match.js";
import { levelOrOverrideSql, READER_IN_STREAM } from "./notifications-sql.js";
import { NotificationLevelSchema, StreamTypeSchema } from "./schemas.js";
import type { NotificationLevel, StreamType } from "./schemas.js";
import { parseJsonRecord } from "./utils.js";

export const FEED_PREVIEW_LENGTH = 280;

export type MessageFeedType =
  | "message.appended"
  | "message.edited"
  | "message.redacted"
  | "mention.recorded";

export type MessageFeedInput = FeedPosition & {
  readonly eventType: MessageFeedType;
  /** A channel with all of its threads, or one thread. Left out, every stream the principal can read. */
  readonly streamId: string | undefined;
  /** Goes before the principal's notification settings. */
  readonly notificationLevel: NotificationLevel | undefined;
};

export type MessageFeedData = {
  readonly messageId: string;
  readonly streamId: string;
  readonly streamType: StreamType;
  readonly streamSeq: number;
  readonly channelId: string;
  readonly parentMessageId: string | null;
  readonly actorId: string;
  readonly preview: string | null;
};

const targetActorIds = Schema.String.pipe(Schema.Array, Schema.optional);

const PayloadSchema = Schema.Union([
  Schema.Struct({
    messageId: Schema.String,
    redactedByActorId: Schema.String,
    targetActorIds,
  }),
  Schema.Struct({
    messageId: Schema.String,
    actorId: Schema.String,
    targetActorIds,
    mentionedActorId: Schema.optional(Schema.String),
  }),
]);

type Payload = typeof PayloadSchema.Type;

const actorOf = (payload: Payload): string =>
  "redactedByActorId" in payload ? payload.redactedByActorId : payload.actorId;

const isFor = (payload: Payload, input: MessageFeedInput): boolean => {
  const { actorId } = input.principal;

  if (
    "mentionedActorId" in payload &&
    payload.mentionedActorId !== undefined &&
    payload.mentionedActorId !== actorId
  ) {
    return false;
  }

  return input.includeOwn || actorOf(payload) !== actorId;
};

const ReadableMessageRowSchema = Schema.Struct({
  id: Schema.String,
  stream_id: Schema.String,
  stream_type: StreamTypeSchema,
  stream_seq: Schema.Finite,
  channel_id: Schema.String,
  parent_message_id: Schema.NullOr(Schema.String),
  level: NotificationLevelSchema,
});

const placeholders = (values: readonly string[]): string => values.map(() => "?").join(",");

const readableMessagesQuery = (
  { principal, streamId, notificationLevel }: MessageFeedInput,
  messageIds: readonly string[],
): SqlQuery => {
  const readable = buildReadableStreamsCte(principal, "readable");
  const level = levelOrOverrideSql(READER_IN_STREAM, notificationLevel);

  const params = [
    ...readable.params,
    ...level.params,
    principal.actorId,
    principal.orgId,
    ...messageIds,
  ];

  let inStream = "";

  if (streamId !== undefined) {
    inStream = "AND (rs.stream_id=? OR rs.channel_id=?)";
    params.push(streamId, streamId);
  }

  return {
    sql: `WITH ${readable.sql}
      SELECT m.id,m.stream_id,m.stream_type,m.stream_seq,rs.channel_id,t.parent_message_id,${level.sql} AS level
      FROM messages m
      INNER JOIN readable_streams rs ON rs.stream_id=m.stream_id
      INNER JOIN actors me ON me.id=?
      LEFT JOIN threads t ON t.id=m.stream_id
      WHERE m.org_id=? AND m.id IN (${placeholders(messageIds)}) ${inStream}`,
    params,
  };
};

/**
 * A message can mention an actor twice, and an edit can bring a mention back. Their events would be
 * equal, because each describes the message as it is now.
 */
const oncePerMessage = (
  events: readonly FeedEvent<Payload>[],
): readonly FeedEvent<Payload>[] => {
  // The last one, or a cursor between them would return the others on the next page.
  const last = new Map(events.map(({ id, data }) => [data.messageId, id]));

  return events.filter(({ id, data }) => last.get(data.messageId) === id);
};

type MessageLocation = Omit<MessageFeedData, "preview">;

const selectReadable = (tx: SqlReader, input: MessageFeedInput) =>
  Effect.fn("event_feed.select_readable_messages")(function* (
    events: readonly FeedEvent<Payload>[],
  ) {
    const own = events.filter((event) => isFor(event.data, input));
    const candidates = input.eventType === "mention.recorded" ? oncePerMessage(own) : own;

    if (candidates.length === 0) {
      return [];
    }

    const query = readableMessagesQuery(
      input,
      candidates.map((event) => event.data.messageId),
    );

    const rows = yield* tx.queryRows(query.sql, query.params, ReadableMessageRowSchema);
    const messages = new Map(rows.map((row) => [row.id, row]));

    return candidates.flatMap(({ id, createdAt, data }): FeedEvent<MessageLocation>[] => {
      const message = messages.get(data.messageId);

      if (
        message === undefined ||
        !matchesLevel(message.level, data, input.principal.actorId)
      ) {
        return [];
      }

      return [
        {
          id,
          createdAt,
          data: {
            messageId: message.id,
            streamId: message.stream_id,
            streamType: message.stream_type,
            streamSeq: message.stream_seq,
            channelId: message.channel_id,
            parentMessageId: message.parent_message_id,
            actorId: actorOf(data),
          },
        },
      ];
    });
  });

const TextPartRowSchema = Schema.Struct({
  message_id: Schema.String,
  payload_json: Schema.String,
});

const toPreview = (text: string): string =>
  // Without the half of an emoji that the cut can leave.
  text.slice(0, FEED_PREVIEW_LENGTH).replace(/\p{Surrogate}$/u, "").toWellFormed();

const readPreviews = Effect.fn("event_feed.read_previews")(function* (
  tx: SqlReader,
  messageIds: readonly string[],
) {
  if (messageIds.length === 0) {
    return new Map<string, string>();
  }

  const rows = yield* tx.queryRows(
    `SELECT p.message_id,p.payload_json
     FROM message_parts p INNER JOIN messages m ON m.id=p.message_id
     WHERE m.redacted=0 AND p.part_type='text' AND p.message_id IN (${placeholders(messageIds)})
     ORDER BY p.message_id,p.part_index`,
    messageIds,
    TextPartRowSchema,
  );

  // A text part is stored as it was sent, so its text can be missing.
  const texts = rows.flatMap((row) => {
    const { text } = parseJsonRecord(row.payload_json);

    return Predicate.isString(text) ? [{ messageId: row.message_id, text }] : [];
  });

  const byMessage = Map.groupBy(texts, ({ messageId }) => messageId);

  return new Map(
    [...byMessage].map(([messageId, parts]) => [
      messageId,
      toPreview(parts.map(({ text }) => text).join("\n")),
    ]),
  );
});

export const readMessageEventsOp = (deps: FeedDeps) =>
  Effect.fn("event_feed.read_messages")(function* (input: MessageFeedInput) {
    // One snapshot, or the messages could be newer than the access check.
    return yield* deps.db.snapshot((tx) =>
      Effect.gen(function* () {
        yield* deps.privacy.assertOrgActor(input.principal, tx);

        if (input.streamId !== undefined) {
          const streamType = yield* deps.privacy.inferStreamType(input.streamId, tx);

          yield* deps.privacy.assertStreamReadable(
            input.principal,
            input.streamId,
            streamType,
            tx,
          );
        }

        const page = yield* readPage(tx, input, {
          eventType: input.eventType,
          payload: PayloadSchema,
          select: selectReadable(tx, input),
        });

        const previews = yield* readPreviews(
          tx,
          page.events.map((event) => event.data.messageId),
        );

        return {
          ...page,
          events: page.events.map(({ id, createdAt, data }): FeedEvent<MessageFeedData> => ({
            id,
            createdAt,
            data: { ...data, preview: previews.get(data.messageId) ?? null },
          })),
        };
      }),
    );
  });
