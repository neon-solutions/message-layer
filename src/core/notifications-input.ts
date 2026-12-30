import { Effect, Schema } from "effect";
import { ValidationFailedError } from "./errors.js";
import {
  ActorTypeSchema,
  decodeJsonValue,
  formatSchemaError,
  NotificationLevelSchema,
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

/** Refuses unknown fields, since a misspelled `streamId` would change the whole org. */
export const decodeSettingInput = <A, I>(schema: Schema.Codec<A, I>, input: A) =>
  Schema.decodeUnknownEffect(schema)(input, { onExcessProperty: "error" }).pipe(
    Effect.mapError((cause) =>
      ValidationFailedError.make({ message: formatSchemaError(cause), cause }),
    ),
  );

export const decodeNotificationLevel = (level: NotificationLevel | null | undefined) =>
  decodeJsonValue(NullableLevelSchema, level ?? null, "notificationLevel");
