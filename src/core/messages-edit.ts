import { Effect, Schema } from "effect";
import type { SqlTransaction } from "./db.js";
import { PermissionDeniedError, ResourceNotFoundError, ValidationFailedError } from "./errors.js";
import { spendGrantInTx } from "./grants-spend.js";
import { assertMentionable, decodeMessageParts, parseMessageTargets } from "./messages-parts.js";
import type { MentionPartInput } from "./messages-parts.js";
import type { MessageDeps } from "./messages-read.js";
import {
  emitMentionsInTx,
  insertMessagePartsInTx,
  insertMessageTargetsInTx,
  nextSeqTx,
  runGuard,
} from "./messages-write.js";
import type { WriteOptions } from "./messages-write.js";
import { keepVersionInTx } from "./messages-versions.js";
import { MessagePartTypeSchema, StreamTypeSchema } from "./schemas.js";
import type { MessagePart, Principal } from "./schemas.js";
import type { DomainEvent } from "./types.js";
import { stableJson } from "./utils.js";

const EditedRowSchema = Schema.Struct({
  id: Schema.String,
  stream_id: Schema.String,
  stream_type: StreamTypeSchema,
  actor_id: Schema.String,
  stream_seq: Schema.Finite,
  created_at: Schema.String,
  redacted: Schema.Finite,
});

const CurrentPartRowSchema = Schema.Struct({
  part_type: MessagePartTypeSchema,
  payload_json: Schema.String,
});

const MentionedRowSchema = Schema.Struct({ target_actor_id: Schema.NullOr(Schema.String) });

const loadEditable = (tx: SqlTransaction, principal: Principal, messageId: string) =>
  Effect.gen(function* () {
    const row = yield* tx.queryRowOne(
      `SELECT id,stream_id,stream_type,actor_id,stream_seq,created_at,redacted
         FROM messages WHERE id=? AND org_id=?`,
      [messageId, principal.orgId],
      EditedRowSchema,
    );

    if (row === null) {
      return yield* ResourceNotFoundError.make({ message: `message not found: ${messageId}` });
    }

    // No capability covers this: it would put words in the author's mouth.
    if (row.actor_id !== principal.actorId) {
      return yield* PermissionDeniedError.make({ message: "only the author can edit a message" });
    }

    if (row.redacted === 1) {
      return yield* ValidationFailedError.make({ message: "a redacted message can't be edited" });
    }

    return row;
  });

const isUnchanged = (
  current: readonly (typeof CurrentPartRowSchema.Type)[],
  parts: readonly MessagePart[],
): boolean =>
  current.length === parts.length &&
  parts.every(
    (part, index) =>
      part.type === current[index]?.part_type &&
      stableJson(part.payload) === current[index].payload_json,
  );

/** False when the message already has these parts. */
const needsEdit = (tx: SqlTransaction, messageId: string, parts: readonly MessagePart[]) =>
  Effect.gen(function* () {
    const current = yield* tx.queryRows(
      "SELECT part_type,payload_json FROM message_parts WHERE message_id=? ORDER BY part_index",
      [messageId],
      CurrentPartRowSchema,
    );

    const types = [...current.map((part) => part.part_type), ...parts.map((part) => part.type)];

    // The command already ran, or would have to run now.
    if (types.includes("command")) {
      return yield* ValidationFailedError.make({
        message: "a message with a command can't be edited",
      });
    }

    return !isUnchanged(current, parts);
  });

const mentionedActors = (tx: SqlTransaction, messageId: string) =>
  Effect.map(
    tx.queryRows(
      "SELECT target_actor_id FROM message_targets WHERE message_id=? AND target_kind='mention'",
      [messageId],
      MentionedRowSchema,
    ),
    (rows) => new Set(rows.map((row) => row.target_actor_id)),
  );

type Edit = {
  readonly principal: Principal;
  readonly message: typeof EditedRowSchema.Type;
  readonly parts: readonly MessagePart[];
  readonly mentions: readonly MentionPartInput[];
};

/** Takes the next position in the stream, so readers who follow it get the edit in order. */
const writeEditInTx = (deps: MessageDeps, tx: SqlTransaction, edit: Edit) =>
  Effect.gen(function* () {
    const { principal, message, parts, mentions } = edit;
    const { id: messageId, stream_id: streamId, stream_type: streamType } = message;
    const { orgId } = principal;
    const known = yield* mentionedActors(tx, messageId);
    const eventSeq = yield* nextSeqTx(tx, streamId);
    const editedAt = yield* deps.clockId.nowIso;

    yield* keepVersionInTx(tx, messageId, { eventSeq, editedAt });
    yield* tx.query("UPDATE messages SET edited_at=?, changed_seq=? WHERE id=?", [
      editedAt,
      eventSeq,
      messageId,
    ]);
    yield* tx.query("DELETE FROM message_parts WHERE message_id=?", [messageId]);
    yield* tx.query("DELETE FROM message_targets WHERE message_id=?", [messageId]);
    yield* insertMessagePartsInTx(deps, tx, messageId, parts);
    yield* insertMessageTargetsInTx(deps, tx, {
      orgId,
      streamId,
      messageId,
      mentions,
      commands: [],
    });

    const edited = yield* deps.emitter.emit(tx, {
      orgId,
      streamId,
      streamSeq: eventSeq,
      eventType: "message.edited",
      payload: {
        orgId,
        streamId,
        streamType,
        messageId,
        streamSeq: message.stream_seq,
        actorId: principal.actorId,
        partCount: parts.length,
        createdAt: message.created_at,
        editedAt,
      },
    });

    const mentionEvents = yield* emitMentionsInTx(deps, tx, {
      principal,
      streamId,
      streamType,
      messageId,
      streamSeq: message.stream_seq,
      eventSeq,
      mentions: mentions.filter(({ actorId }) => !known.has(actorId)),
    });

    return [edited, ...mentionEvents];
  });

export const editMessageOp = (deps: MessageDeps) =>
  Effect.fn("messages.edit")(function* (
    principal: Principal,
    messageId: string,
    input: readonly MessagePart[],
    options: WriteOptions = {},
  ) {
    yield* deps.privacy.assertOrgActor(principal);

    const parts = yield* decodeMessageParts(input);
    const { mentions } = yield* parseMessageTargets(parts);

    const events = yield* deps.db.orgTx(principal.orgId, (tx) =>
      Effect.gen(function* () {
        yield* runGuard(tx, options);

        const message = yield* loadEditable(tx, principal, messageId);

        const resolved = yield* deps.privacy.assertStreamReadable(
          principal,
          message.stream_id,
          message.stream_type,
          tx,
        );

        if (!(yield* needsEdit(tx, messageId, parts))) {
          return [];
        }

        yield* assertMentionable({ db: tx, principal, resolved, mentions });

        const spent = yield* spendGrantInTx(deps.grants, tx, {
          principal,
          capability: "message:append",
          resourceType: message.stream_type,
          resourceId: message.stream_id,
        });

        const edited = yield* writeEditInTx(deps, tx, { principal, message, parts, mentions });

        return [...edited, ...spent] satisfies readonly DomainEvent[];
      }),
    );

    yield* deps.bus.publishAll(events);
  });
