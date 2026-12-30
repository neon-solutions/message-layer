import { Effect, Schema } from "effect";
import { ValidationFailedError } from "./errors.js";
import {
  ActorTypeSchema,
  decodeJsonValue,
  formatSchemaError,
  NotificationLevelSchema,
  PositiveIntSchema,
} from "./schemas.js";
import type { NotificationLevel } from "./schemas.js";

const NullableLevelSchema = Schema.NullOr(NotificationLevelSchema);

export const SetNotificationLevelInputSchema = Schema.Struct({
  /** Null removes the setting, so the next one that applies decides. */
  level: NullableLevelSchema,
  /** Left out, the setting covers every stream of the org. */
  streamId: Schema.optional(Schema.NonEmptyString),
});

export const SetDefaultNotificationLevelInputSchema = Schema.Struct({
  ...SetNotificationLevelInputSchema.fields,
  /** Left out, the default is for every type of actor. */
  actorType: Schema.optional(ActorTypeSchema),
});

export type SetNotificationLevelInput = typeof SetNotificationLevelInputSchema.Type;

export type SetDefaultNotificationLevelInput = typeof SetDefaultNotificationLevelInputSchema.Type;

export const NotifiedActorsOptionsSchema = Schema.Struct({
  /** Only these actors, for a transport that knows who listens. */
  actorIds: Schema.String.pipe(Schema.Array, Schema.optional),
  limit: Schema.optional(PositiveIntSchema),
  /** Replaces the settings of the actors. */
  notificationLevel: Schema.optional(NotificationLevelSchema),
});

export type NotifiedActorsOptions = typeof NotifiedActorsOptionsSchema.Type;

/** Refuses unknown fields. A misspelled `streamId` would change the whole org. */
export const decodeStrictInput = <A, I>(schema: Schema.Codec<A, I>, input: A) =>
  Schema.decodeUnknownEffect(schema)(input, { onExcessProperty: "error" }).pipe(
    Effect.mapError((cause) =>
      ValidationFailedError.make({ message: formatSchemaError(cause), cause }),
    ),
  );

export const decodeNotificationLevel = (level: NotificationLevel | null | undefined) =>
  decodeJsonValue(NullableLevelSchema, level ?? null, "notificationLevel");
