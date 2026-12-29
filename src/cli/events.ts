import { Console, Effect, Match, Ref, Stream } from "effect";
import { Argument, Command, Flag } from "effect/cli";
import { MessageLayerClient } from "../sdk/effect.js";
import type { SubscribeError } from "../sdk/effect.js";
import { readConnection, requirePrincipal } from "./connection.js";
import { id, streamType } from "./params.js";
import { path, requestAndPrint, userError } from "./request.js";

const fromSeq = Flag.Int("from-seq").pipe(
  Flag.withDescription("Only after this sequence number"),
  Flag.withDefault(0),
);

const watchFailure = (error: SubscribeError, resumeSeq: number) =>
  Match.value(error).pipe(
    Match.tag("SocketError", (cause) =>
      userError(
        `The connection to the server failed or closed. Continue with: --from-seq ${resumeSeq}`,
        cause,
      ),
    ),
    Match.orElse((cause) => userError(cause.message, cause)),
  );

const watch = Command.make(
  "watch",
  { streamId: Argument.String("stream-id"), streamType, fromSeq },
  Effect.fnUntraced(function* (input) {
    const connection = yield* readConnection;
    const principal = yield* requirePrincipal(connection);
    const client = yield* MessageLayerClient.make({ ...connection, principal });
    const resumeSeq = yield* Ref.make(input.fromSeq);

    yield* client.subscribe(input.streamId, input).pipe(
      Stream.runForEach((event) =>
        Console.log(JSON.stringify(event)).pipe(
          // One before this event, because others with its number may still follow.
          Effect.andThen(
            Ref.update(resumeSeq, (seq) =>
              event.streamSeq === null ? seq : Math.max(seq, event.streamSeq - 1),
            ),
          ),
        ),
      ),
      Effect.catch((error) =>
        Effect.flatMap(Ref.get(resumeSeq), (seq) => Effect.fail(watchFailure(error, seq))),
      ),
    );
  }),
).pipe(
  Command.withDescription(
    "Print each event of a stream as it happens, one JSON object per line. Needs the server's websocket plugin",
  ),
);

export const events = Command.make("events").pipe(
  Command.withDescription("What happened in a stream"),
  Command.withSubcommands([
    watch,
    Command.make("list", { streamId: id("stream-id"), fromSeq }, ({ streamId, ...query }) =>
      requestAndPrint({ path: path`/v1/streams/${streamId}/subscribe`, query }),
    ).pipe(Command.withDescription("List the events of a stream")),
  ]),
);
