import { Context, Effect, Layer, Schema } from "effect";
import { RuntimeClockId } from "./clock-id.js";
import { DatabaseService } from "./db.js";
import type { DatabaseError } from "./errors.js";
import { PermissionDeniedError, ResourceNotFoundError, ValidationFailedError } from "./errors.js";
import { EventBusService, EventEmitterService } from "./events.js";
import { GrantService } from "./grants.js";
import { parseMessageTargets } from "./messages-parts.js";
import { getUnreadSummaryOp, queryMessagesOp } from "./messages-query.js";
import { getCursorOp, listMessagesOp, subscribeOp, updateCursorOp } from "./messages-read.js";
import type { MessageDeps } from "./messages-read.js";
import { appendMessageInTx } from "./messages-write.js";
import { PermissionRequestService } from "./permission-requests.js";
import { PrivacyService, decodeStreamType } from "./privacy.js";
import { formatSchemaError, MessagePartSchema, StreamTypeSchema } from "./schemas.js";
import type { Principal, StreamType } from "./schemas.js";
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

    return { streamType, parts, targets: yield* parseMessageTargets(parts) };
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

    const validated = yield* validateAppendInput(input);

    const { result, events } = yield* deps.db.orgTx(principal.orgId, (tx) =>
      appendMessageInTx(deps, tx, { principal, input, ...validated }),
    );

    yield* deps.bus.publishAll(events);

    return result;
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
