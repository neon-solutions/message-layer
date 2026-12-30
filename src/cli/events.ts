import { Console, Effect, Match, Option, Ref, Schema, Stream } from "effect";
import { Argument, Command } from "effect/cli";
import { REPLAY_PAGE_SIZE } from "../core/schemas.js";
import { MessageLayerClient } from "../sdk/effect.js";
import type { MessageLayerClientOperations, SubscribeError } from "../sdk/effect.js";
import { WebSocketEventSchema } from "../sdk/schemas.js";
import type { WebSocketEvent } from "../sdk/types.js";
import type { StreamScope, SubscriptionScope } from "../sdk/websocket.js";
import { readConnection, requirePrincipal } from "./connection.js";
import { anyStreamId, integer, levelOverride, switchFlag } from "./params.js";
import { path, requestAndPrint, requestJson, userError } from "./request.js";

const fromSeq = integer("from-seq", "Only after this sequence number");

const watchFromSeq = integer(
  "from-seq",
  "Start with what happened after this sequence number. Default: the next event",
);

const watchFailure = (error: SubscribeError, advice: string) =>
  Match.value(error).pipe(
    Match.tag("SocketError", (cause) =>
      userError(`The connection to the server failed or closed. ${advice}`, cause),
    ),
    Match.orElse((cause) => userError(cause.message, cause)),
  );

const printEvent = (event: WebSocketEvent) => Console.log(JSON.stringify(event));

const ReplaySchema = Schema.Struct({
  events: Schema.Array(WebSocketEventSchema),
  lastSeq: Schema.Finite,
});

const NewestSchema = Schema.Struct({
  messages: Schema.Array(Schema.Struct({ streamSeq: Schema.Finite })),
});

const readPage = (
  streamId: string,
  position: number,
  notificationLevel: SubscriptionScope["notificationLevel"],
) =>
  requestJson(
    {
      path: path`/v1/streams/${streamId}/subscribe`,
      query: { fromSeq: position, notified: true, notificationLevel },
    },
    ReplaySchema,
  );

/** Prints what happened after a position, and returns how far it read. */
const printFrom = Effect.fnUntraced(function* (
  streamId: string,
  start: number,
  notificationLevel: SubscriptionScope["notificationLevel"],
) {
  let position = start;

  while (true) {
    const { events: missed, lastSeq } = yield* readPage(streamId, position, notificationLevel);

    yield* Effect.forEach(missed, printEvent, { concurrency: 1, discard: true });

    if (lastSeq === position) {
      return position;
    }

    position = lastSeq;
  }
});

/**
 * The position of the last event. After the newest message, only edits and redactions follow. It
 * stops at the first page that isn't full, since a busy stream can always have one more event.
 */
const currentPosition = Effect.fnUntraced(function* (streamId: string) {
  const { messages } = yield* requestJson(
    { path: "/v1/messages", query: { streamId, order: "desc", limit: 1, includeRedacted: true } },
    NewestSchema,
  );

  let position = messages[0]?.streamSeq ?? 0;

  while (true) {
    const page = yield* readPage(streamId, position, "all");

    if (page.events.length < REPLAY_PAGE_SIZE) {
      return page.lastSeq;
    }

    position = page.lastSeq;
  }
});

const watchStream = Effect.fnUntraced(function* (
  client: MessageLayerClientOperations,
  streamId: string,
  { fromSeq: requested, notificationLevel }: StreamScope,
) {
  // A subscription replays one page, and all of it can be events that don't notify.
  const start =
    requested === undefined
      ? yield* currentPosition(streamId)
      : yield* printFrom(streamId, requested, notificationLevel);

  const resumeSeq = yield* Ref.make(start);

  yield* client.subscribe(streamId, { notificationLevel, fromSeq: start }).pipe(
    Stream.runForEach((event) =>
      printEvent(event).pipe(
        // One before this event, because others with its number may still follow.
        Effect.andThen(
          Ref.update(resumeSeq, (seq) =>
            event.streamSeq === null ? seq : Math.max(seq, event.streamSeq - 1),
          ),
        ),
      ),
    ),
    Effect.catch((error) =>
      Effect.flatMap(Ref.get(resumeSeq), (seq) =>
        Effect.fail(watchFailure(error, `Continue with: --from-seq ${seq}`)),
      ),
    ),
  );
});

const watchAll = (client: MessageLayerClientOperations, options: SubscriptionScope) =>
  client.subscribeAll(options).pipe(
    Stream.runForEach(printEvent),
    Effect.mapError((error) =>
      watchFailure(error, "Find what you missed with: message-layer messages unread"),
    ),
  );

const watch = Command.make(
  "watch",
  {
    streamId: Argument.String("stream-id").pipe(
      Argument.withDescription(
        "A channel or thread id. Default: every stream you can read",
      ),
      Argument.optional,
      Argument.map((value) => Option.getOrUndefined(value)),
    ),
    fromSeq: watchFromSeq,
    notificationLevel: levelOverride,
  },
  Effect.fnUntraced(function* ({ streamId, ...options }) {
    if (streamId === undefined && options.fromSeq !== undefined) {
      return yield* userError("--from-seq needs a stream-id.");
    }

    const connection = yield* readConnection;
    const principal = yield* requirePrincipal(connection);
    const client = yield* MessageLayerClient.make({ ...connection, principal });

    yield* streamId === undefined
      ? watchAll(client, options)
      : watchStream(client, streamId, options);
  }),
).pipe(
  Command.withDescription(
    "Print each event you are notified of as it happens, one JSON object per line. Needs the server's websocket plugin",
  ),
);

export const events = Command.make("events").pipe(
  Command.withDescription("What happened"),
  Command.withSubcommands([
    watch,
    Command.make(
      "list",
      {
        streamId: anyStreamId,
        fromSeq,
        notified: switchFlag("notified", "Only those you are notified of"),
        notificationLevel: levelOverride,
      },
      ({ streamId, ...query }) =>
        requestAndPrint({ path: path`/v1/streams/${streamId}/subscribe`, query }),
    ).pipe(Command.withDescription("List the events of a stream")),
  ]),
);
