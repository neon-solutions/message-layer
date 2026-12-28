import { Effect, Predicate, Schema } from "effect";
import type { SqlReader } from "./db.js";
import { ValidationFailedError } from "./errors.js";
import type { PrivacyApi } from "./privacy.js";
import { JsonRecordSchema } from "./schemas.js";
import type { JsonObject, MessagePart, Principal, Visibility } from "./schemas.js";
import type { AppendMessageInput, PermissionRequestContext } from "./types.js";

const IdRowSchema = Schema.Struct({ id: Schema.String });
const ActorOrgRowSchema = Schema.Struct({ id: Schema.String, org_id: Schema.String });
const OwnerDisplayRowSchema = Schema.Struct({ id: Schema.String, display_name: Schema.String });

const LongFormCommandRowSchema = Schema.Struct({
  id: Schema.String,
  owner_actor_id: Schema.String,
});

const ShortFormCommandRowSchema = Schema.Struct({
  id: Schema.String,
  owner_actor_id: Schema.String,
  channel_id: Schema.NullOr(Schema.String),
});

export type MentionPartInput = {
  readonly actorId: string;
  readonly label?: string;
  readonly start?: number;
  readonly end?: number;
  readonly partIndex: number;
};

export type CommandPartInput = {
  readonly command: string;
  readonly commandName: string;
  readonly args: JsonObject;
  readonly invocationId: string | null;
  readonly partIndex: number;
  readonly commandId: string | null;
  readonly ownerActorId: string | null;
};

/** A command part before its name is looked up. The long form `owner:name` sets `ownerName`. */
type RequestedCommand = Omit<CommandPartInput, "commandId" | "ownerActorId"> & {
  readonly ownerName: string | null;
};

export const buildAppendRequestContext = (
  input: AppendMessageInput,
  parts: readonly MessagePart[],
): PermissionRequestContext => {
  const preview: JsonObject[] = parts.map((part, idx): JsonObject => {
    if (part.type === "text") {
      const text = Predicate.isString(part.payload.text) ? part.payload.text : "";

      return {
        index: idx,
        type: part.type,
        text: text.length > 500 ? `${text.slice(0, 500)}…` : text,
      };
    }

    return {
      index: idx,
      type: part.type,
      keys: Object.keys(part.payload).slice(0, 8),
    };
  });

  return {
    kind: "message.append",
    streamType: input.streamType,
    streamId: input.streamId,
    idempotencyKey: input.idempotencyKey,
    partCount: parts.length,
    parts: preview,
  };
};

export const buildCommandInvokeRequestContext = (
  input: AppendMessageInput,
  commands: readonly RequestedCommand[],
): PermissionRequestContext => ({
  kind: "command.invoke",
  streamType: input.streamType,
  streamId: input.streamId,
  idempotencyKey: input.idempotencyKey,
  commands: commands.map((command) => ({
    command: command.command,
    invocationId: command.invocationId,
    partIndex: command.partIndex,
    argKeys: Object.keys(command.args).slice(0, 12),
  })),
});

const resolveLongFormCommand = (
  db: SqlReader,
  input: {
    readonly orgId: string;
    readonly channelId: string;
    readonly ownerName: string;
    readonly commandName: string;
  },
) =>
  Effect.gen(function* () {
    const ownerRow = yield* db.queryRowOne(
      "SELECT id FROM actors WHERE org_id=? AND display_name=? LIMIT 1",
      [input.orgId, input.ownerName],
      IdRowSchema,
    );

    if (ownerRow === null) {
      return { commandId: null, ownerActorId: null };
    }

    const cmdRow = yield* db.queryRowOne(
      `SELECT id, owner_actor_id FROM registered_commands
        WHERE org_id=? AND owner_actor_id=? AND name=? AND status='active'
        ORDER BY CASE WHEN channel_id=? THEN 0 ELSE 1 END ASC
        LIMIT 1`,
      [input.orgId, ownerRow.id, input.commandName, input.channelId],
      LongFormCommandRowSchema,
    );

    return cmdRow === null
      ? { commandId: null, ownerActorId: null }
      : { commandId: cmdRow.id, ownerActorId: cmdRow.owner_actor_id };
  });

const resolveSingleCommand = (
  db: SqlReader,
  orgId: string,
  channelId: string,
  { ownerName, commandName }: RequestedCommand,
) =>
  Effect.gen(function* () {
    if (ownerName !== null) {
      return yield* resolveLongFormCommand(db, { orgId, channelId, ownerName, commandName });
    }

    const cmdRows = yield* db.queryRows(
      `SELECT id, owner_actor_id, channel_id FROM registered_commands
        WHERE org_id=? AND name=? AND status='active'
          AND (channel_id=? OR channel_id IS NULL)`,
      [orgId, commandName, channelId],
      ShortFormCommandRowSchema,
    );

    const channelScoped = cmdRows.filter((row) => row.channel_id !== null);
    const orgScoped = cmdRows.filter((row) => row.channel_id === null);
    const candidates = channelScoped.length > 0 ? channelScoped : orgScoped;

    if (candidates.length > 1) {
      const ownerIds = candidates.map((row) => row.owner_actor_id);
      const placeholders = ownerIds.map(() => "?").join(",");

      const ownerRows = yield* db.queryRows(
        `SELECT id, display_name FROM actors WHERE id IN (${placeholders})`,
        ownerIds,
        OwnerDisplayRowSchema,
      );

      const names = ownerRows.map((row) => `${row.display_name}:${commandName}`).join(", ");

      return yield* ValidationFailedError.make({
        message: `ambiguous command '${commandName}'; use long form — e.g. ${names}`,
      });
    }

    const single = candidates.at(0);

    return single === undefined
      ? { commandId: null, ownerActorId: null }
      : { commandId: single.id, ownerActorId: single.owner_actor_id };
  });

const parseCommandPart = (payload: JsonObject, partIndex: number) =>
  Effect.gen(function* () {
    const command = Predicate.isString(payload.command) ? payload.command.trim() : "";

    if (command.length === 0) {
      return yield* ValidationFailedError.make({
        message: "command part requires a non-empty payload.command",
      });
    }

    const colonIdx = command.indexOf(":");
    const ownerName = colonIdx > 0 ? command.slice(0, colonIdx).trim() : null;
    const commandName = colonIdx > 0 ? command.slice(colonIdx + 1).trim() : command;

    if (ownerName?.length === 0 || commandName.length === 0) {
      return yield* ValidationFailedError.make({
        message: `invalid long-form command syntax: ${command}`,
      });
    }

    const args: JsonObject =
      payload.args === undefined
        ? {}
        : yield* Schema.decodeUnknownEffect(JsonRecordSchema)(payload.args).pipe(
            Effect.mapError((cause) =>
              ValidationFailedError.make({
                message: "command part payload.args must be a JSON object when present",
                cause,
              }),
            ),
          );

    const invocationId =
      Predicate.isString(payload.invocationId) && payload.invocationId.trim().length > 0
        ? payload.invocationId.trim()
        : null;

    return {
      command,
      commandName,
      ownerName,
      args,
      invocationId,
      partIndex,
    } satisfies RequestedCommand;
  });

const parseMentionSpan = (payload: JsonObject) =>
  Effect.gen(function* () {
    const start =
      Predicate.isNumber(payload.start) && Number.isInteger(payload.start)
        ? payload.start
        : undefined;

    const end =
      Predicate.isNumber(payload.end) && Number.isInteger(payload.end)
        ? payload.end
        : undefined;

    if (start !== undefined && start < 0) {
      return yield* ValidationFailedError.make({
        message: "mention part payload.start must be >= 0",
      });
    }

    if (end !== undefined && end < 0) {
      return yield* ValidationFailedError.make({
        message: "mention part payload.end must be >= 0",
      });
    }

    if (start !== undefined && end !== undefined && end < start) {
      return yield* ValidationFailedError.make({
        message: "mention part payload.end must be >= payload.start",
      });
    }

    const label =
      Predicate.isString(payload.label) && payload.label.length > 0
        ? payload.label
        : undefined;

    return { start, end, label };
  });

const parseMentionPart = (payload: JsonObject, partIndex: number) =>
  Effect.gen(function* () {
    const actorId = Predicate.isString(payload.actorId) ? payload.actorId.trim() : "";

    if (actorId.length === 0) {
      return yield* ValidationFailedError.make({
        message: "mention part requires a non-empty payload.actorId",
      });
    }

    const span = yield* parseMentionSpan(payload);

    return {
      actorId,
      label: span.label,
      start: span.start,
      end: span.end,
      partIndex,
    } satisfies MentionPartInput;
  });

export type MessageTargets = {
  readonly mentions: readonly MentionPartInput[];
  readonly commands: readonly RequestedCommand[];
};

/** Reads the mentions and commands out of the parts, before anything is looked up. */
export const parseMessageTargets = (
  parts: readonly MessagePart[],
): Effect.Effect<MessageTargets, ValidationFailedError> =>
  Effect.gen(function* () {
    const indexed = parts.map((part, partIndex) => ({ part, partIndex }));

    const mentions = yield* Effect.forEach(
      indexed.filter(({ part }) => part.type === "mention"),
      ({ part, partIndex }) => parseMentionPart(part.payload, partIndex),
      { concurrency: 1 },
    );

    const commands = yield* Effect.forEach(
      indexed.filter(({ part }) => part.type === "command"),
      ({ part, partIndex }) => parseCommandPart(part.payload, partIndex),
      { concurrency: 1 },
    );

    return { mentions, commands };
  });

export const resolveCommands = (
  db: SqlReader,
  principal: Principal,
  channelId: string,
  commands: readonly RequestedCommand[],
) =>
  Effect.forEach(
    commands,
    (requested) =>
      resolveSingleCommand(db, principal.orgId, channelId, requested).pipe(
        Effect.map((resolved): CommandPartInput => ({ ...requested, ...resolved })),
      ),
    { concurrency: 1 },
  );

export type AssertMentionableInput = {
  readonly db: SqlReader;
  readonly privacy: PrivacyApi;
  readonly principal: Principal;
  readonly resolved: { readonly channelId: string; readonly visibility: Visibility };
  readonly mentions: readonly MentionPartInput[];
};

/** A mention may only name an actor of the org who can read the stream. */
export const assertMentionable = (input: AssertMentionableInput) =>
  Effect.forEach(
    input.mentions,
    ({ actorId }) =>
      Effect.gen(function* () {
        const actor = yield* input.db.queryRowOne(
          "SELECT id,org_id FROM actors WHERE id=?",
          [actorId],
          ActorOrgRowSchema,
        );

        if (actor === null || actor.org_id !== input.principal.orgId) {
          return yield* ValidationFailedError.make({
            message: `mentioned actor is not in principal org: ${actorId}`,
          });
        }

        if (input.resolved.visibility === "private") {
          const visible = yield* input.privacy.isChannelMember(
            input.principal.orgId,
            actorId,
            input.resolved.channelId,
            input.db,
          );

          if (!visible) {
            return yield* ValidationFailedError.make({
              message: `cannot mention actor without private stream access: ${actorId}`,
            });
          }
        }
      }),
    { concurrency: 1, discard: true },
  );
