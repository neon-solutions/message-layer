import { Console, Effect, Match, Option, Ref, Stream } from "effect";
import { Argument, Command } from "effect/cli";
import { MessageLayerClient } from "../sdk/effect.js";
import type { MessageLayerClientOperations, SubscribeError } from "../sdk/effect.js";
import type { WebSocketEvent } from "../sdk/types.js";
import type { StreamScope, SubscriptionScope } from "../sdk/websocket.js";
import { readConnection, requirePrincipal } from "./connection.js";
import { anyStreamId, integer, levelOverride, streamType, switchFlag } from "./params.js";
import { path, requestAndPrint, userError } from "./request.js";

const fromSeq = integer("from-seq", "Only after this sequence number");

const watchFailure = (error: SubscribeError, advice: string) =>
  Match.value(error).pipe(
    Match.tag("SocketError", (cause) =>
      userError(`The connection to the server failed or closed. ${advice}`, cause),
    ),
    Match.orElse((cause) => userError(cause.message, cause)),
  );

const printEvent = (event: WebSocketEvent) => Console.log(JSON.stringify(event));

const watchStream = Effect.fnUntraced(function* (
  client: MessageLayerClientOperations,
  streamId: string,
  options: StreamScope,
) {
  const resumeSeq = yield* Ref.make(options.fromSeq ?? 0);

  yield* client.subscribe(streamId, options).pipe(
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
        "A channel id, or a thread id with --stream-type thread. Default: every stream you can read",
      ),
      Argument.optional,
      Argument.map((value) => Option.getOrUndefined(value)),
    ),
    streamType,
    fromSeq,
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
      },
      ({ streamId, ...query }) =>
        requestAndPrint({ path: path`/v1/streams/${streamId}/subscribe`, query }),
    ).pipe(Command.withDescription("List the events of a stream")),
  ]),
);
