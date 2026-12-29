import { Array as Arr, Effect, Schema } from "effect";
import type { DbClient } from "../db.js";
import type { SqlTransaction } from "./db.js";
import { PermissionDeniedError } from "./errors.js";
import type { DatabaseError, ValidationFailedError } from "./errors.js";
import {
  assertMentionable,
  buildAppendRequestContext,
  buildCommandInvokeRequestContext,
  parseMessageTargets,
  resolveCommands,
} from "./messages-parts.js";
import type { CommandPartInput, MentionPartInput, MessageTargets } from "./messages-parts.js";
import type { MessageDeps } from "./messages-read.js";
import type { MessagePart, Principal, StreamType } from "./schemas.js";
import type {
  AppendMessageInput,
  AppendMessageResult,
  AppendMessageSuccess,
  DomainEvent,
} from "./types.js";
import { stableJson } from "./utils.js";

type AppendOutcome = {
  readonly result: AppendMessageResult;
  readonly events: readonly DomainEvent[];
};

const ExistingMessageRowSchema = Schema.Struct({
  id: Schema.String,
  stream_seq: Schema.Finite,
});

const NextSeqRowSchema = Schema.Struct({
  next_seq: Schema.Finite,
});

/** Takes the stream's next position. */
export const nextSeqTx = (tx: SqlTransaction, streamId: string) =>
  Effect.gen(function* () {
    const [row] = yield* tx.queryRows(
      `INSERT INTO stream_counters(stream_id,next_seq) VALUES (?,2)
       ON CONFLICT (stream_id) DO UPDATE SET next_seq=stream_counters.next_seq+1
       RETURNING next_seq`,
      [streamId],
      NextSeqRowSchema,
    );

    return row.next_seq - 1;
  });

/** `eventSeq` is the position of the append or edit. The payload names the message's own. */
export const emitMentionsInTx = (
  deps: MessageDeps,
  tx: SqlTransaction,
  params: {
    readonly principal: Principal;
    readonly streamId: string;
    readonly streamType: StreamType;
    readonly messageId: string;
    readonly streamSeq: number;
    readonly eventSeq: number;
    readonly mentions: readonly MentionPartInput[];
  },
) =>
  Effect.forEach(
    params.mentions,
    (mention) =>
      deps.emitter.emit(tx, {
        orgId: params.principal.orgId,
        streamId: params.streamId,
        streamSeq: params.eventSeq,
        eventType: "mention.recorded",
        payload: {
          orgId: params.principal.orgId,
          streamId: params.streamId,
          streamType: params.streamType,
          messageId: params.messageId,
          streamSeq: params.streamSeq,
          mentionedActorId: mention.actorId,
          partIndex: mention.partIndex,
          label: mention.label ?? null,
          start: mention.start ?? null,
          end: mention.end ?? null,
          actorId: params.principal.actorId,
        },
      }),
    { concurrency: 1 },
  );

const emitAppendEventsInTx = (
  deps: MessageDeps,
  tx: SqlTransaction,
  params: {
    readonly principal: Principal;
    readonly streamId: string;
    readonly streamType: StreamType;
    readonly messageId: string;
    readonly streamSeq: number;
    readonly createdAt: string;
    readonly partCount: number;
    readonly mentions: readonly MentionPartInput[];
    readonly commands: readonly CommandPartInput[];
  },
) =>
  Effect.gen(function* () {
    const appended = yield* deps.emitter.emit(tx, {
      orgId: params.principal.orgId,
      streamId: params.streamId,
      streamSeq: params.streamSeq,
      eventType: "message.appended",
      payload: {
        orgId: params.principal.orgId,
        streamId: params.streamId,
        streamType: params.streamType,
        messageId: params.messageId,
        streamSeq: params.streamSeq,
        actorId: params.principal.actorId,
        partCount: params.partCount,
        createdAt: params.createdAt,
      },
    });

    const mentionEvents = yield* emitMentionsInTx(deps, tx, {
      ...params,
      eventSeq: params.streamSeq,
    });

    const commandEvents = yield* Effect.forEach(
      params.commands,
      (command) =>
        deps.emitter.emit(tx, {
          orgId: params.principal.orgId,
          streamId: params.streamId,
          streamSeq: params.streamSeq,
          eventType: "command.invoked",
          payload: {
            orgId: params.principal.orgId,
            streamId: params.streamId,
            streamType: params.streamType,
            messageId: params.messageId,
            streamSeq: params.streamSeq,
            command: command.command,
            commandId: command.commandId,
            ownerActorId: command.ownerActorId,
            invocationId: command.invocationId,
            partIndex: command.partIndex,
            argKeys: Object.keys(command.args),
            actorId: params.principal.actorId,
          },
        }),
      { concurrency: 1 },
    );

    const allEvents: readonly DomainEvent[] = [appended, ...mentionEvents, ...commandEvents];

    return allEvents;
  });

type AppendParams = {
  readonly principal: Principal;
  readonly input: AppendMessageInput;
  readonly streamType: StreamType;
  readonly parts: readonly MessagePart[];
  readonly targets: MessageTargets;
};

type AppendPayment =
  | { readonly missing: "command:invoke" | "message:append" }
  | { readonly missing: null; readonly events: readonly DomainEvent[] };

/** Spends one use of each capability the append needs, or names the first one that is missing. */
const consumeAppendGrantsInTx = (
  deps: MessageDeps,
  tx: SqlTransaction,
  { principal, input, streamType, targets }: AppendParams,
): Effect.Effect<AppendPayment, DatabaseError | ValidationFailedError> =>
  Effect.gen(function* () {
    const events: DomainEvent[] = [];

    const needed =
      targets.commands.length > 0
        ? (["message:append", "command:invoke"] as const)
        : (["message:append"] as const);

    for (const capability of needed) {
      const consume = yield* deps.grants.consumeGrantInTx(tx, {
        principal,
        capability,
        resourceType: streamType,
        resourceId: input.streamId,
      });

      if (!consume.consumed) {
        return { missing: capability };
      }

      events.push(...consume.events);
    }

    return { missing: null, events };
  });

export const insertMessagePartsInTx = (
  deps: MessageDeps,
  tx: SqlTransaction,
  messageId: string,
  parts: readonly MessagePart[],
) =>
  Effect.gen(function* () {
    // Bound the number of parameters per statement. Part indices span batches.
    for (const batch of Arr.chunksOf(parts.entries(), 512)) {
      const values = yield* Effect.forEach(
        batch,
        ([index, part]) =>
          Effect.map(deps.clockId.nextId, (id) =>
            [id, messageId, index, part.type, stableJson(part.payload)],
          ),
        { concurrency: 1 },
      );

      yield* tx.query(
        `INSERT INTO message_parts(id,message_id,part_index,part_type,payload_json)
         VALUES ${batch.map(() => "(?,?,?,?,?)").join(",")}`,
        values.flat(),
      );
    }
  });

export const insertMessageTargetsInTx = (
  deps: MessageDeps,
  tx: SqlTransaction,
  params: {
    readonly orgId: string;
    readonly streamId: string;
    readonly messageId: string;
    readonly mentions: readonly MentionPartInput[];
    readonly commands: readonly CommandPartInput[];
  },
) =>
  Effect.gen(function* () {
    yield* Effect.forEach(
      params.mentions,
      (mention) =>
        Effect.gen(function* () {
          const targetId = yield* deps.clockId.nextId;

          yield* tx.query(
            "INSERT INTO message_targets(id,org_id,message_id,stream_id,part_index,target_kind,target_actor_id,command_id,command_name) VALUES (?,?,?,?,?,'mention',?,NULL,NULL)",
            [
              targetId,
              params.orgId,
              params.messageId,
              params.streamId,
              mention.partIndex,
              mention.actorId,
            ],
          );
        }),
      { concurrency: 1 },
    );

    yield* Effect.forEach(
      params.commands,
      (command) =>
        Effect.gen(function* () {
          const targetId = yield* deps.clockId.nextId;

          yield* tx.query(
            "INSERT INTO message_targets(id,org_id,message_id,stream_id,part_index,target_kind,target_actor_id,command_id,command_name) VALUES (?,?,?,?,?,'command',?,?,?)",
            [
              targetId,
              params.orgId,
              params.messageId,
              params.streamId,
              command.partIndex,
              command.ownerActorId,
              command.commandId,
              command.commandName,
            ],
          );
        }),
      { concurrency: 1 },
    );
  });

/** The message this idempotency key already names, for the author and stream it was first used in. */
const findReplayedMessage = (tx: SqlTransaction, principal: Principal, input: AppendMessageInput) =>
  tx
    .queryRowOne(
      "SELECT id,stream_seq FROM messages WHERE org_id=? AND stream_id=? AND actor_id=? AND idempotency_key=?",
      [principal.orgId, input.streamId, principal.actorId, input.idempotencyKey],
      ExistingMessageRowSchema,
    )
    .pipe(
      Effect.map((row): AppendMessageSuccess | null =>
        row === null
          ? null
          : { messageId: row.id, streamSeq: row.stream_seq, idempotent: true },
      ),
    );

/** Opens the permission request that `autoRequestOnDeny` asks for in place of a denial. */
const requestCapabilityInTx = (
  deps: MessageDeps,
  tx: SqlTransaction,
  params: AppendParams,
  capability: "command:invoke" | "message:append",
) =>
  deps.requests
    .insertRequestInTx(tx, {
      principal: params.principal,
      action: capability,
      resourceType: params.streamType,
      resourceId: params.input.streamId,
      context:
        capability === "message:append"
          ? buildAppendRequestContext(params.input, params.parts)
          : buildCommandInvokeRequestContext(params.input, params.targets.commands),
    })
    .pipe(
      Effect.map(({ requestId, event }): AppendOutcome => ({
        result: {
          denied: true,
          requestId,
          capability,
          resourceType: params.streamType,
          resourceId: params.input.streamId,
        },
        events: [event],
      })),
    );

const insertMessageInTx = (
  deps: MessageDeps,
  tx: SqlTransaction,
  params: AppendParams,
  commands: readonly CommandPartInput[],
) =>
  Effect.gen(function* () {
    const { mentions } = params.targets;
    const messageId = yield* deps.clockId.nextId;
    const streamSeq = yield* nextSeqTx(tx, params.input.streamId);
    const createdAt = yield* deps.clockId.nowIso;

    yield* tx.query(
      "INSERT INTO messages(id,org_id,stream_id,stream_type,actor_id,stream_seq,idempotency_key,created_at,redacted) VALUES (?,?,?,?,?,?,?,?,0)",
      [
        messageId,
        params.principal.orgId,
        params.input.streamId,
        params.streamType,
        params.principal.actorId,
        streamSeq,
        params.input.idempotencyKey,
        createdAt,
      ],
    );

    yield* insertMessagePartsInTx(deps, tx, messageId, params.parts);

    yield* insertMessageTargetsInTx(deps, tx, {
      orgId: params.principal.orgId,
      streamId: params.input.streamId,
      messageId,
      mentions,
      commands,
    });

    const emitted = yield* emitAppendEventsInTx(deps, tx, {
      principal: params.principal,
      streamId: params.input.streamId,
      streamType: params.streamType,
      messageId,
      streamSeq,
      createdAt,
      partCount: params.parts.length,
      mentions,
      commands,
    });

    return {
      result: { messageId, streamSeq, idempotent: false },
      events: emitted,
    } satisfies AppendOutcome;
  });

export type WriteOptions = {
  /**
   * Runs in the transaction of the write, before anything is written. If it throws, nothing is
   * written and the caller gets that error. A row it locks stays locked until the write is visible.
   */
  readonly guard?: (tx: DbClient) => Promise<void>;
};

export const runGuard = (tx: SqlTransaction, { guard }: WriteOptions) =>
  guard === undefined ? Effect.void : Effect.promise(async () => guard(tx.rawClient));

export const appendMessageInTx = (
  deps: MessageDeps,
  tx: SqlTransaction,
  request: Omit<AppendParams, "targets">,
) =>
  Effect.gen(function* () {
    const { principal, input, streamType, parts } = request;

    const resolved = yield* deps.privacy.assertStreamReadable(
      principal,
      input.streamId,
      streamType,
      tx,
    );

    const targets = yield* parseMessageTargets(parts);
    const params = { ...request, targets };

    // A retry gets the original message back even when its targets no longer resolve or its
    // author's last use is spent.
    const replayed = yield* findReplayedMessage(tx, principal, input);

    if (replayed !== null) {
      return { result: replayed, events: [] } satisfies AppendOutcome;
    }

    yield* assertMentionable({
      db: tx,
      principal,
      resolved,
      mentions: targets.mentions,
    });

    const commands = yield* resolveCommands(tx, principal, resolved.channelId, targets.commands);
    const autoRequest = input.autoRequestOnDeny === true;

    if (autoRequest) {
      yield* tx.query("SAVEPOINT append_grants");
    }

    const paid = yield* consumeAppendGrantsInTx(deps, tx, params);

    if (paid.missing === null) {
      const inserted = yield* insertMessageInTx(deps, tx, params, commands);

      return { ...inserted, events: [...inserted.events, ...paid.events] };
    }

    if (!autoRequest) {
      return yield* PermissionDeniedError.make({
        message: `missing ${paid.missing}`,
        capability: paid.missing,
        resourceType: streamType,
        resourceId: input.streamId,
      });
    }

    // `message:append` is already spent when `command:invoke` is the one missing. The request
    // replaces the append, so it must not keep that use.
    yield* tx.query("ROLLBACK TO SAVEPOINT append_grants");

    return yield* requestCapabilityInTx(deps, tx, params, paid.missing);
  });
