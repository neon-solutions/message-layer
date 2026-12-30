import { Effect, Option, Schema, Stdio, Stream } from "effect";
import { Argument, Flag } from "effect/cli";
import type { CliError } from "effect/cli";
import {
  ActorTypeSchema,
  JsonRecordSchema,
  NotificationLevelSchema,
  StreamTypeSchema,
  VisibilitySchema,
} from "../core/schemas.js";
import { userError } from "./request.js";

const JsonArraySchema = Schema.Array(Schema.Json);

export const optional = <A>(flag: Flag.Flag<A>): Flag.Flag<A | undefined> =>
  flag.pipe(Flag.optional, Flag.map((value) => Option.getOrUndefined(value)));

/** A URL parser resolves `.` and `..` even when they are encoded. */
const isPathSegment = (value: string): boolean => value !== "" && value !== "." && value !== "..";

export const id = (name: string): Argument.Argument<string> =>
  Argument.String(name).pipe(
    Argument.filter((value) => isPathSegment(value), () => "an id"),
  );

export const anyStreamId = id("stream-id").pipe(
  Argument.withDescription("A channel id or a thread id"),
);

/** For the commands that also have `--stream-type`. */
export const typedStreamId = Argument.String("stream-id").pipe(
  Argument.withDescription("A channel id, or a thread id with --stream-type thread"),
);

export const text = (name: string, description: string): Flag.Flag<string | undefined> =>
  optional(Flag.String(name).pipe(Flag.withDescription(description)));

export const integer = (name: string, description: string): Flag.Flag<number | undefined> =>
  optional(Flag.Int(name).pipe(Flag.withDescription(description)));

const jsonOf = <A>(schema: Schema.Codec<A, unknown>, name: string, description: string) =>
  optional(
    Flag.String(name).pipe(
      Flag.withDescription(description),
      Flag.withMetavar("json"),
      Flag.withSchema(Schema.fromJsonString(schema)),
    ),
  );

export const json = (name: string, description: string) =>
  jsonOf(JsonRecordSchema, name, description);

export const anyJson = (name: string, description: string) =>
  jsonOf(Schema.Json, name, description);

export const switchFlag = (name: string, description: string): Flag.Flag<boolean> =>
  Flag.Boolean(name).pipe(
    Flag.withoutNegation,
    Flag.withDescription(description),
    Flag.withDefault(false),
  );

/** Undefined without a value, because an empty list would match nothing. */
export const list = <A>(flag: Flag.Flag<A>): Flag.Flag<readonly A[] | undefined> =>
  flag.pipe(
    Flag.atLeast(0),
    Flag.map((values) => (values.length === 0 ? undefined : values)),
  );

export const limit = integer("limit", "At most this many");

export const afterSeq = integer("after-seq", "Only after this sequence number");

export const reason = text("reason", "Kept in the audit log");

export const visibility = optional(
  Flag.Literals("visibility", VisibilitySchema.literals).pipe(
    Flag.withDescription("Default: private"),
  ),
);

export const levels = NotificationLevelSchema.literals;

export const notificationLevel = (description: string) =>
  optional(
    Flag.Literals("notification-level", levels).pipe(Flag.withDescription(description)),
  );

export const defaultLevel = notificationLevel(
  "What its readers are notified of, unless they choose otherwise",
);

/** For what otherwise follows the settings of the actor. */
export const levelOverride = notificationLevel("In place of your notification settings");

export const streamType = Flag.Literals("stream-type", StreamTypeSchema.literals).pipe(
  Flag.withDescription("What the stream is"),
  Flag.withDefault("channel"),
);

export const actorTypes = ActorTypeSchema.literals;

export const parts = jsonOf(
  JsonArraySchema,
  "parts",
  'Structured parts in place of the text: [{"type":"text","payload":{"text":"Hi"}}]',
);

export const messageText = Argument.String("text").pipe(
  Argument.withDescription("The message. - reads standard input"),
  Argument.optional,
  Argument.map((value) => Option.getOrUndefined(value)),
);

const readStdin = Effect.gen(function* () {
  const stdio = yield* Stdio.Stdio;
  const input = yield* stdio.stdin.pipe(Stream.decodeText, Stream.mkString);

  return input.replace(/\r?\n$/u, "");
}).pipe(Effect.mapError((cause) => userError("Could not read standard input.", cause)));

export const readParts = Effect.fnUntraced(function* (input: {
  readonly text: string | undefined;
  readonly parts: readonly Schema.Json[] | undefined;
}): Effect.fn.Return<readonly Schema.Json[], CliError.UserError, Stdio.Stdio> {
  if (input.text !== undefined && input.parts === undefined) {
    const value = input.text === "-" ? yield* readStdin : input.text;

    return [{ type: "text", payload: { text: value } }];
  }

  if (input.text === undefined && input.parts !== undefined) {
    return input.parts;
  }

  return yield* userError("Pass either the text or --parts.");
});
