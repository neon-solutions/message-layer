import { Context, Effect, Layer, Option, Schema } from "effect";
import { RuntimeClockId } from "./clock-id.js";
import { DatabaseService } from "./db.js";
import type { DatabaseError, PermissionDeniedError } from "./errors.js";
import { ResourceNotFoundError, ValidationFailedError } from "./errors.js";
import { EventBusService, EventEmitterService } from "./events.js";
import { GrantService } from "./grants.js";
import { spendGrantInTx } from "./grants-spend.js";
import { editMessageOp } from "./messages-edit.js";
import { decodeMessageParts } from "./messages-parts.js";
import { getUnreadSummaryOp, queryMessagesOp } from "./messages-query.js";
import {
  getCursorOp,
  listMessagesOp,
  replayNotifiedOp,
  subscribeOp,
  updateCursorOp,
} from "./messages-read.js";
import { deleteVersionsInTx, messageVersionsOp } from "./messages-versions.js";
import type { MessageVersionsOptions } from "./messages-versions.js";
import type { MessageDeps, ReplayNotifiedOptions } from "./messages-read.js";
import { targetActorsInTx } from "./messages-targets.js";
import { appendMessageInTx, nextSeqTx, runGuard } from "./messages-write.js";
import type { WriteOptions } from "./messages-write.js";
import { PermissionRequestService } from "./permission-requests.js";
import { PrivacyService, decodeStreamType } from "./privacy.js";
import { StreamTypeSchema } from "./schemas.js";
import type { MessagePart, Principal, StreamType } from "./schemas.js";
import type {
  AppendMessageInput,
  AppendMessageResult,
  AppendMessageSuccess,
  CursorRecord,
  DomainEvent,
  MessageRecord,
  MessageVersion,
  MessageSource,
  NotifiedReplay,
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

    return { streamType, parts: yield* decodeMessageParts(input.parts) };
  });

const appendMessageOp = (deps: MessageDeps) =>
  Effect.fn("messages.append")(function* (
    principal: Principal,
    input: AppendMessageInput,
    options: WriteOptions = {},
  ): Effect.fn.Return<
    AppendMessageResult,
    PermissionDeniedError | ResourceNotFoundError | ValidationFailedError | DatabaseError
  > {
    yield* deps.privacy.assertOrgActor(principal);

    const validated = yield* validateAppendInput(input);

    const { result, events } = yield* deps.db.orgTx(principal.orgId, (tx) =>
      runGuard(tx, options).pipe(
        Effect.andThen(appendMessageInTx(deps, tx, { principal, input, ...validated })),
      ),
    );

    yield* deps.bus.publishAll(events);

    return result;
  });

const isStored = (result: AppendMessageResult): result is AppendMessageSuccess =>
  result.denied !== true;

const appendMessageFromOp = (deps: MessageDeps) =>
  Effect.fn("messages.append_from")(function* (
    principal: Principal,
    source: MessageSource,
  ): Effect.fn.Return<
    AppendMessageSuccess | null,
    PermissionDeniedError | ResourceNotFoundError | ValidationFailedError | DatabaseError
  > {
    yield* deps.privacy.assertOrgActor(principal);

    const appended = yield* deps.db.preparedOrgTx(
      principal.orgId,
      (tx) => Effect.promise(async () => source.compose(tx.rawClient)),
      Effect.fnUntraced(function* (tx, input) {
        if (input === null) {
          return { message: null, events: [] };
        }

        const validated = yield* validateAppendInput(input);

        const { result, events } = yield* appendMessageInTx(deps, tx, {
          principal,
          input,
          ...validated,
        });

        // Only `autoRequestOnDeny` answers a denial, and a source can't ask for it.
        const message = yield* Effect.fromOption(Option.liftPredicate(isStored)(result)).pipe(
          Effect.orDie,
        );

        yield* Effect.promise(async () => source.stored(tx.rawClient, message));

        return { message, events };
      }),
    );

    yield* deps.bus.publishAll(appended.events);

    return appended.message;
  });

const redactMessageOp = (deps: MessageDeps) =>
  Effect.fn("messages.redact")(function* (
    principal: Principal,
    messageId: string,
    reason?: string,
  ) {
    yield* deps.privacy.assertOrgActor(principal);

    const resolvedReason = reason ?? "";

    const events = yield* deps.db.orgTx(principal.orgId, (tx) =>
      Effect.gen(function* () {
        const redactedAt = yield* deps.clockId.nowIso;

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
          const spent = yield* spendGrantInTx(deps.grants, tx, {
            principal,
            capability: "message:redact",
            resourceType: row.stream_type,
            resourceId: row.stream_id,
          });

          extra.push(...spent);
        }

        const changedSeq = yield* nextSeqTx(tx, row.stream_id);
        const targetActorIds = [...(yield* targetActorsInTx(tx, messageId))];

        yield* tx.query(
          "UPDATE messages SET redacted=1, redacted_at=?, redacted_by_actor_id=?, redaction_reason=?, changed_seq=? WHERE id=?",
          [redactedAt, principal.actorId, resolvedReason, changedSeq, messageId],
        );
        yield* tx.query("DELETE FROM message_parts WHERE message_id=?", [messageId]);
        yield* tx.query("DELETE FROM message_targets WHERE message_id=?", [messageId]);
        yield* deleteVersionsInTx(tx, messageId);

        const redacted = yield* deps.emitter.emit(tx, {
          orgId: principal.orgId,
          streamId: row.stream_id,
          streamSeq: changedSeq,
          eventType: "message.redacted",
          payload: {
            orgId: principal.orgId,
            messageId,
            streamId: row.stream_id,
            redactedAt,
            redactedByActorId: principal.actorId,
            targetActorIds,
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
    options?: WriteOptions,
  ) => Effect.Effect<
    AppendMessageResult,
    PermissionDeniedError | ResourceNotFoundError | ValidationFailedError | DatabaseError
  >;
  readonly editMessage: (
    principal: Principal,
    messageId: string,
    parts: readonly MessagePart[],
    options?: WriteOptions,
  ) => Effect.Effect<
    void,
    PermissionDeniedError | ResourceNotFoundError | ValidationFailedError | DatabaseError
  >;
  readonly appendMessageFrom: (
    principal: Principal,
    source: MessageSource,
  ) => Effect.Effect<
    AppendMessageSuccess | null,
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
  readonly messageVersions: (
    principal: Principal,
    messageId: string,
    options?: MessageVersionsOptions,
  ) => Effect.Effect<
    MessageVersion[],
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
  readonly replayNotified: (
    principal: Principal,
    streamId: string,
    options?: ReplayNotifiedOptions,
  ) => Effect.Effect<
    NotifiedReplay,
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
      editMessage: editMessageOp(deps),
      appendMessageFrom: appendMessageFromOp(deps),
      redactMessage: redactMessageOp(deps),
      messageVersions: messageVersionsOp(deps),
      listMessages: listMessagesOp(deps),
      subscribe: subscribeOp(deps),
      replayNotified: replayNotifiedOp(deps),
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
