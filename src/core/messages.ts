import { Context, Effect, Layer, Predicate, Schema } from "effect";
import { RuntimeClockId } from "./clock-id.js";
import { DatabaseService } from "./db.js";
import type { DatabaseError } from "./errors.js";
import { PermissionDeniedError, ResourceNotFoundError, ValidationFailedError } from "./errors.js";
import { EventBusService, EventEmitterService } from "./events.js";
import { GrantService } from "./grants.js";
import {
  buildAppendRequestContext,
  buildCommandInvokeRequestContext,
  collectCommandParts,
  collectMentionParts,
} from "./messages-parts.js";
import type { CommandPartInput } from "./messages-parts.js";
import { getUnreadSummaryOp, queryMessagesOp } from "./messages-query.js";
import { getCursorOp, listMessagesOp, subscribeOp, updateCursorOp } from "./messages-read.js";
import type { MessageDeps } from "./messages-read.js";
import { findReplayedMessage, insertMessageInTx } from "./messages-write.js";
import { PermissionRequestService } from "./permission-requests.js";
import { PrivacyService, decodeStreamType } from "./privacy.js";
import { formatSchemaError, MessagePartSchema, StreamTypeSchema } from "./schemas.js";
import type { MessagePart, Principal, StreamType } from "./schemas.js";
import type {
  AppendMessageInput,
  AppendMessageResult,
  CursorRecord,
  DomainEvent,
  MessageRecord,
  QueryMessagesOptions,
  QueryMessagesResult,
  UnreadSummaryOptions,
  UnreadSummaryResult,
} from "./types.js";

const RedactRowSchema = Schema.Struct({
  id: Schema.String,
  stream_id: Schema.String,
  stream_type: StreamTypeSchema,
  actor_id: Schema.String,
  redacted: Schema.Finite,
});

/** Opens the permission request that `autoRequestOnDeny` asks for in place of a denial. */
const requestAppendCapability = (
  deps: MessageDeps,
  capability: string,
  params: {
    readonly principal: Principal;
    readonly input: AppendMessageInput;
    readonly streamType: StreamType;
    readonly parts: readonly MessagePart[];
    readonly commands: readonly CommandPartInput[];
  },
) =>
  deps.requests
    .createPermissionRequest({
      principal: params.principal,
      action: capability,
      resourceType: params.streamType,
      resourceId: params.input.streamId,
      context:
        capability === "message:append"
          ? buildAppendRequestContext(params.input, params.parts)
          : buildCommandInvokeRequestContext(params.input, params.commands),
    })
    .pipe(
      Effect.map((requestId) => ({
        denied: true as const,
        requestId,
        capability,
        resourceType: params.streamType,
        resourceId: params.input.streamId,
      })),
    );

const validateAppendInput = (input: AppendMessageInput) =>
  Effect.gen(function* () {
    const streamType = yield* decodeStreamType(input.streamType);

    if (input.streamId.length === 0) {
      return yield* ValidationFailedError.make({ message: "streamId is required" });
    }

    if (input.idempotencyKey.length === 0) {
      return yield* ValidationFailedError.make({ message: "idempotencyKey is required" });
    }

    const parts = yield* Effect.forEach(
      input.parts,
      (part) =>
        Schema.decodeEffect(MessagePartSchema)(part).pipe(
          Effect.mapError((cause) =>
            ValidationFailedError.make({
              message: `invalid message part: ${formatSchemaError(cause)}`,
              cause,
            }),
          ),
        ),
      { concurrency: 1 },
    );

    if (parts.length === 0) {
      return yield* ValidationFailedError.make({ message: "parts must be non-empty" });
    }

    return { streamType, parts };
  });

const appendMessageOp = (deps: MessageDeps) =>
  Effect.fn("messages.append")(function* (
    principal: Principal,
    input: AppendMessageInput,
  ): Effect.fn.Return<
    AppendMessageResult,
    PermissionDeniedError | ResourceNotFoundError | ValidationFailedError | DatabaseError
  > {
    yield* deps.privacy.assertOrgActor(principal);

    const { streamType, parts } = yield* validateAppendInput(input);

    const resolved = yield* deps.privacy.assertStreamReadable(
      principal,
      input.streamId,
      streamType,
    );

    // A replay returns the original message even when its commands no longer resolve.
    const replayed = yield* findReplayedMessage(deps.db, principal, input);

    if (replayed !== null) {
      return replayed;
    }

    const mentions = yield* collectMentionParts({
      db: deps.db,
      privacy: deps.privacy,
      principal,
      resolved,
      parts,
    });

    const commands = yield* collectCommandParts(deps.db, principal, resolved.channelId, parts);
    const append = { principal, input, streamType, parts, mentions, commands };

    return yield* deps.db
      .orgTx(principal.orgId, (tx) => insertMessageInTx(deps, tx, append))
      .pipe(
        Effect.tap((outcome) => deps.bus.publishAll(outcome.events)),
        Effect.map((outcome): AppendMessageResult => outcome.result),
        Effect.catchTag("PermissionDeniedError", (error) =>
          input.autoRequestOnDeny === true && Predicate.isString(error.capability)
            ? requestAppendCapability(deps, error.capability, append)
            : Effect.fail(error),
        ),
      );
  });

const redactMessageOp = (deps: MessageDeps) =>
  Effect.fn("messages.redact")(function* (
    principal: Principal,
    messageId: string,
    reason?: string,
  ) {
    yield* deps.privacy.assertOrgActor(principal);

    const resolvedReason = reason ?? "";
    const redactedAt = yield* deps.clockId.nowIso;

    const events = yield* deps.db.orgTx(principal.orgId, (tx) =>
      Effect.gen(function* () {
        const row = yield* tx.queryRowOne(
          "SELECT id,stream_id,stream_type,actor_id,redacted FROM messages WHERE id=? AND org_id=?",
          [messageId, principal.orgId],
          RedactRowSchema,
        );

        if (row === null) {
          return yield* ResourceNotFoundError.make({ message: `message not found: ${messageId}` });
        }

        if (row.redacted === 1) {
          return [];
        }

        const extra: DomainEvent[] = [];

        if (row.actor_id !== principal.actorId) {
          const consume = yield* deps.grants.consumeGrantInTx(tx, {
            principal,
            capability: "message:redact",
            resourceType: row.stream_type,
            resourceId: row.stream_id,
          });

          if (!consume.consumed) {
            return yield* PermissionDeniedError.make({
              message: "missing message:redact",
              capability: "message:redact",
              resourceType: row.stream_type,
              resourceId: row.stream_id,
            });
          }

          extra.push(...consume.events);
        }

        yield* tx.query(
          "UPDATE messages SET redacted=1, redacted_at=?, redacted_by_actor_id=?, redaction_reason=? WHERE id=?",
          [redactedAt, principal.actorId, resolvedReason, messageId],
        );
        yield* tx.query("DELETE FROM message_parts WHERE message_id=?", [messageId]);
        yield* tx.query("DELETE FROM message_targets WHERE message_id=?", [messageId]);

        const redacted = yield* deps.emitter.emit(tx, {
          orgId: principal.orgId,
          streamId: row.stream_id,
          eventType: "message.redacted",
          payload: {
            orgId: principal.orgId,
            messageId,
            streamId: row.stream_id,
            redactedAt,
            redactedByActorId: principal.actorId,
            reason: resolvedReason,
          },
        });

        return [...extra, redacted];
      }),
    );

    yield* deps.bus.publishAll(events);
  });

export type MessageApi = {
  readonly appendMessage: (
    principal: Principal,
    input: AppendMessageInput,
  ) => Effect.Effect<
    AppendMessageResult,
    PermissionDeniedError | ResourceNotFoundError | ValidationFailedError | DatabaseError
  >;
  readonly redactMessage: (
    principal: Principal,
    messageId: string,
    reason?: string,
  ) => Effect.Effect<
    void,
    PermissionDeniedError | ResourceNotFoundError | ValidationFailedError | DatabaseError
  >;
  readonly listMessages: (
    principal: Principal,
    streamId: string,
    options?: {
      readonly streamType?: StreamType;
      readonly afterSeq?: number;
      readonly limit?: number;
    },
  ) => Effect.Effect<
    MessageRecord[],
    PermissionDeniedError | ResourceNotFoundError | ValidationFailedError | DatabaseError
  >;
  readonly subscribe: (
    principal: Principal,
    streamId: string,
    options?: {
      readonly streamType?: StreamType;
      readonly fromSeq?: number;
      readonly limit?: number;
    },
  ) => Effect.Effect<
    DomainEvent[],
    PermissionDeniedError | ResourceNotFoundError | ValidationFailedError | DatabaseError
  >;
  readonly updateCursor: (
    principal: Principal,
    streamId: string,
    lastSeenSeq: number,
    lastAckSeq: number,
  ) => Effect.Effect<
    void,
    PermissionDeniedError | ResourceNotFoundError | ValidationFailedError | DatabaseError
  >;
  readonly getCursor: (
    principal: Principal,
    streamId: string,
  ) => Effect.Effect<
    CursorRecord | null,
    PermissionDeniedError | ResourceNotFoundError | ValidationFailedError | DatabaseError
  >;
  readonly queryMessages: (
    principal: Principal,
    options?: QueryMessagesOptions,
  ) => Effect.Effect<
    QueryMessagesResult,
    PermissionDeniedError | ResourceNotFoundError | ValidationFailedError | DatabaseError
  >;
  readonly getUnreadSummary: (
    principal: Principal,
    options?: UnreadSummaryOptions,
  ) => Effect.Effect<
    UnreadSummaryResult,
    PermissionDeniedError | ResourceNotFoundError | ValidationFailedError | DatabaseError
  >;
};

export class MessageService extends Context.Service<MessageService, MessageApi>()(
  "message-layer/core/messages/MessageService",
) {
  static readonly make = Effect.gen(function* () {
    const db = yield* DatabaseService;
    const clockId = yield* RuntimeClockId;
    const bus = yield* EventBusService;
    const emitter = yield* EventEmitterService;
    const privacy = yield* PrivacyService;
    const grants = yield* GrantService;
    const requests = yield* PermissionRequestService;
    const deps = { db, clockId, bus, emitter, privacy, grants, requests };

    return {
      appendMessage: appendMessageOp(deps),
      redactMessage: redactMessageOp(deps),
      listMessages: listMessagesOp(deps),
      subscribe: subscribeOp(deps),
      updateCursor: updateCursorOp(deps),
      getCursor: getCursorOp(deps),
      queryMessages: queryMessagesOp(deps),
      getUnreadSummary: getUnreadSummaryOp(deps),
    };
  });

  static readonly layer: Layer.Layer<
    MessageService,
    never,
    | DatabaseService
    | RuntimeClockId
    | EventBusService
    | EventEmitterService
    | PrivacyService
    | GrantService
    | PermissionRequestService
  > = Layer.effect(this, this.make);
}
