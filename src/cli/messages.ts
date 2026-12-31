import { randomUUID } from "node:crypto";
import { Effect, Schema } from "effect";
import { Argument, Command, Flag } from "effect/cli";
import {
  MessagePartTypeSchema,
  MessageQueryScopeSchema,
  QueryMessagesOrderSchema,
  StreamTypeSchema,
  UnreadWatermarkSchema,
} from "../core/schemas.js";
import {
  afterSeq,
  id,
  levelOverride,
  limit,
  list,
  messageText,
  optional,
  parts,
  readParts,
  reason,
  anyStreamId,
  streamType,
  switchFlag,
  text,
  typedStreamId,
} from "./params.js";
import { path, printJson, requestAndPrint, requestJson, unsuccessful } from "./request.js";

const filters = {
  scope: optional(
    Flag.Literals("scope", MessageQueryScopeSchema.literals).pipe(
      Flag.withDescription("Streams you can read, or only those you are a member of"),
    ),
  ),
  streamId: list(Flag.String("stream-id").pipe(Flag.withDescription("Repeat for several"))),
  channelId: text("channel-id", "The channel and its threads"),
  streamType: list(
    Flag.Literals("stream-type", StreamTypeSchema.literals).pipe(
      Flag.withDescription("Repeat for several"),
    ),
  ),
  authorActorId: text("author-actor-id", "Written by this actor"),
  excludeActorId: text("exclude-actor-id", "Not written by this actor"),
  excludeSelf: switchFlag("exclude-self", "Not written by you"),
  partType: list(
    Flag.Literals("part-type", MessagePartTypeSchema.literals).pipe(
      Flag.withDescription("With a part of this type. Repeat for several"),
    ),
  ),
  mentionedActorId: text("mentioned-actor-id", "Mentions this actor"),
  commandOwnerActorId: text("command-owner-actor-id", "Calls a command of this actor"),
  commandName: text("command-name", "Calls this command"),
  targetActorId: text("target-actor-id", "Mentions this actor or calls one of its commands"),
  since: text("since", "ISO 8601 time"),
  until: text("until", "ISO 8601 time"),
  includeRedacted: switchFlag("include-redacted", "Also redacted messages"),
  unread: optional(
    Flag.Literals("unread", UnreadWatermarkSchema.literals).pipe(
      Flag.withDescription("After your cursor's last seen or last acknowledged message"),
    ),
  ),
  notificationLevel: levelOverride,
  limit,
};

const isDenied = Schema.is(
  Schema.Struct({ denied: Schema.Literal(true), requestId: Schema.String }),
);

const post = Command.make(
  "post",
  {
    streamId: typedStreamId,
    text: messageText,
    parts,
    streamType,
    idempotencyKey: text(
      "idempotency-key",
      "Posts once per key, so a retry is safe. Default: a random one",
    ),
    autoRequestOnDeny: switchFlag("auto-request-on-deny", "Ask for the permission if you lack it"),
  },
  Effect.fnUntraced(function* (input) {
    const result = yield* requestJson(
      {
        method: "POST",
        path: "/v1/messages",
        body: {
          streamId: input.streamId,
          streamType: input.streamType,
          parts: yield* readParts(input),
          idempotencyKey: input.idempotencyKey ?? (yield* Effect.sync(() => randomUUID())),
          autoRequestOnDeny: input.autoRequestOnDeny,
        },
      },
      Schema.Json,
    );

    yield* printJson(result);

    if (isDenied(result)) {
      return yield* unsuccessful(
        `Not posted: it needs a permission, which was requested. Wait for the answer with: message-layer permission-requests wait ${result.requestId}`,
      );
    }
  }),
).pipe(Command.withDescription("Post a message"));

export const messages = Command.make("messages").pipe(
  Command.withDescription("Read and write messages"),
  Command.withSubcommands([
    post,
    Command.make(
      "list",
      { streamId: anyStreamId, afterSeq, limit },
      ({ streamId, ...query }) =>
        requestAndPrint({ path: path`/v1/streams/${streamId}/messages`, query }),
    ).pipe(Command.withDescription("List the messages of a channel or a thread")),
    Command.make(
      "query",
      {
        ...filters,
        order: optional(Flag.Literals("order", QueryMessagesOrderSchema.literals)),
        cursor: text("cursor", "nextCursor of the page before"),
      },
      (query) => requestAndPrint({ path: "/v1/messages", query }),
    ).pipe(Command.withDescription("Find messages across streams")),
    Command.make("unread", filters, (query) =>
      requestAndPrint({ path: "/v1/unread", query }),
    ).pipe(Command.withDescription("Count unread messages by stream")),
    Command.make(
      "edit",
      { messageId: id("message-id"), text: messageText, parts },
      Effect.fnUntraced(function* (input) {
        yield* requestAndPrint({
          method: "POST",
          path: path`/v1/messages/${input.messageId}/edit`,
          body: { parts: yield* readParts(input) },
        });
      }),
    ).pipe(Command.withDescription("Replace the content of a message")),
    Command.make("redact", { messageId: id("message-id"), reason }, ({ messageId, ...body }) =>
      requestAndPrint({ method: "POST", path: path`/v1/messages/${messageId}/redact`, body }),
    ).pipe(Command.withDescription("Delete the content of a message")),
    Command.make(
      "versions",
      { messageId: id("message-id"), afterSeq, limit },
      ({ messageId, ...query }) =>
        requestAndPrint({ path: path`/v1/audit/messages/${messageId}/versions`, query }),
    ).pipe(Command.withDescription("Show what a message said before each edit")),
  ]),
);

export const cursors = Command.make("cursors").pipe(
  Command.withDescription("How far you have read a stream"),
  Command.withSubcommands([
    Command.make("get", { streamId: anyStreamId }, ({ streamId }) =>
      requestAndPrint({ path: path`/v1/streams/${streamId}/cursor` }),
    ).pipe(Command.withDescription("Show your cursor")),
    Command.make(
      "update",
      {
        streamId: typedStreamId,
        lastSeenSeq: Argument.Int("last-seen-seq"),
        lastAckSeq: optional(
          Flag.Int("last-ack-seq").pipe(Flag.withDescription("Default: last-seen-seq")),
        ),
      },
      ({ lastAckSeq, ...body }) =>
        requestAndPrint({
          method: "POST",
          path: "/v1/cursors",
          body: { ...body, lastAckSeq: lastAckSeq ?? body.lastSeenSeq },
        }),
    ).pipe(Command.withDescription("Move your cursor")),
  ]),
);
