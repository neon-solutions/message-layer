import { Predicate, Result, Schema } from "effect";
import type { RawData } from "ws";
import {
  NonNegativeIntSchema,
  NotificationLevelSchema,
  StreamTypeSchema,
  formatSchemaError,
} from "./core/schemas.js";
import type { NotificationLevel } from "./core/schemas.js";
import type { DomainEvent } from "./types.js";

/** One stream, or `null` for every stream the principal can read. */
const StreamIdSchema = Schema.NullOr(Schema.NonEmptyString);

const SubscribeMessageSchema = Schema.Struct({
  type: Schema.Literal("subscribe"),
  streamId: StreamIdSchema,
  streamType: Schema.optional(StreamTypeSchema),
  fromSeq: Schema.optional(NonNegativeIntSchema),
  /** Replaces the principal's notification settings for this subscription. */
  notificationLevel: Schema.optional(NotificationLevelSchema),
});

const UnsubscribeMessageSchema = Schema.Struct({
  type: Schema.Literal("unsubscribe"),
  streamId: StreamIdSchema,
});

const PingMessageSchema = Schema.Struct({
  type: Schema.Literal("ping"),
});

const ClientMessageSchema = Schema.Union([
  SubscribeMessageSchema,
  UnsubscribeMessageSchema,
  PingMessageSchema,
]);

export type SubscribeMessage = typeof SubscribeMessageSchema.Type;

export type WsServerFrame =
  | { readonly type: "welcome"; readonly actorId: string; readonly orgId: string }
  | { readonly type: "pong" }
  | {
      readonly type: "subscribed";
      readonly streamId: string;
      readonly lastSeq: number;
      readonly notificationLevel: NotificationLevel;
    }
  | { readonly type: "subscribed"; readonly streamId: null }
  | { readonly type: "unsubscribed"; readonly streamId: string | null }
  | { readonly type: "event"; readonly event: DomainEvent }
  | {
      readonly type: "error";
      readonly error: string;
      readonly code?: string;
      readonly streamId?: string | null;
    };

export const rawDataToString = (raw: RawData): string => {
  if (Predicate.isString(raw)) {
    return raw;
  }

  if (Buffer.isBuffer(raw)) {
    return raw.toString("utf8");
  }

  if (Array.isArray(raw)) {
    return Buffer.concat(raw).toString("utf8");
  }

  return Buffer.from(raw).toString("utf8");
};

export const parseClientFrame = (
  raw: RawData,
):
  | { readonly ok: true; readonly msg: typeof ClientMessageSchema.Type }
  | { readonly ok: false; readonly error: string } => {
  let parsed: unknown = undefined;

  try {
    parsed = JSON.parse(rawDataToString(raw));
  } catch {
    return { ok: false, error: "invalid json" };
  }

  const decoded = Schema.decodeUnknownResult(ClientMessageSchema)(parsed);

  if (Result.isFailure(decoded)) {
    return { ok: false, error: `invalid frame: ${formatSchemaError(decoded.failure)}` };
  }

  return { ok: true, msg: decoded.success };
};
