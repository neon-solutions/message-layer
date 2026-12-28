import { Effect, Predicate, Schema } from "effect";
import type { SqlReader } from "./db.js";
import { ValidationFailedError } from "./errors.js";
import { formatSchemaError, JsonRecordSchema, MessagePartSchema } from "./schemas.js";
import type { JsonObject, MessagePart, Principal, Visibility } from "./schemas.js";
import type { AppendMessageInput, PermissionRequestContext } from "./types.js";

const MentionedActorRowSchema = Schema.Struct({
  id: Schema.String,
  is_member: Schema.Boolean,
});

const ActiveCommandRowSchema = Schema.Struct({
  id: Schema.String,
  name: Schema.String,
  channel_id: Schema.NullOr(Schema.String),
  owner_actor_id: Schema.String,
  display_name: Schema.String,
});

export const decodeMessageParts = (parts: readonly MessagePart[]) =>
  Effect.gen(function* () {
    if (parts.length === 0) {
      return yield* ValidationFailedError.make({ message: "parts must be non-empty" });
    }

    return yield* Effect.forEach(
      parts,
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

/** A `?::jsonb` array of texts. Unlike a text parameter, jsonb refuses an unpaired surrogate. */
const toJsonTexts = (values: readonly string[]): string =>
  JSON.stringify(values.map((value) => value.toWellFormed()));

type ActiveCommandRow = typeof ActiveCommandRowSchema.Type;

const commandCandidates = (
  named: readonly ActiveCommandRow[],
  ownerName: string | null,
): readonly ActiveCommandRow[] => {
  if (ownerName !== null) {
    // Several actors can share a display name; the first registration among them answers.
    return named.filter((row) => row.display_name === ownerName).slice(0, 1);
  }

  const ofChannel = named.filter((row) => row.channel_id !== null);

  return ofChannel.length > 0 ? ofChannel : named;
};

const resolveCommand = (named: readonly ActiveCommandRow[], requested: RequestedCommand) => {
  const { commandName, ownerName } = requested;
  const candidates = commandCandidates(named, ownerName);

  if (candidates.length > 1) {
    const names = candidates.map((row) => `${row.display_name}:${commandName}`).join(", ");

    return Effect.fail(
      ValidationFailedError.make({
        message: `ambiguous command '${commandName}'; use long form — e.g. ${names}`,
      }),
    );
  }

  const single = candidates.at(0);

  return Effect.succeed<CommandPartInput>({
    ...requested,
    commandId: single?.id ?? null,
    ownerActorId: single?.owner_actor_id ?? null,
  });
};

/**
 * Splits the long form `owner:name`. The text is trimmed already. A command name has no colon and a
 * display name can, so the last colon separates them. No command answers to a text that ends in a
 * colon; it splits at the first one, so `bot:` lacks a name and `ci:bot:` is unregistered.
 */
export const splitCommand = (
  command: string,
): { readonly ownerName: string | null; readonly commandName: string } => {
  const separator = command.endsWith(":") ? command.indexOf(":") : command.lastIndexOf(":");

  return separator > 0
    ? {
        ownerName: command.slice(0, separator).trim(),
        commandName: command.slice(separator + 1).trim(),
      }
    : { ownerName: null, commandName: command };
};

const parseCommandPart = (payload: JsonObject, partIndex: number) =>
  Effect.gen(function* () {
    const command = Predicate.isString(payload.command) ? payload.command.trim() : "";

    if (command.length === 0) {
      return yield* ValidationFailedError.make({
        message: "command part requires a non-empty payload.command",
      });
    }

    const { ownerName, commandName } = splitCommand(command);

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

/** One query for all commands, because the caller holds the org's lock. */
export const resolveCommands = (
  db: SqlReader,
  principal: Principal,
  channelId: string,
  commands: readonly RequestedCommand[],
) =>
  Effect.gen(function* () {
    if (commands.length === 0) {
      return [];
    }

    const rows = yield* db.queryRows(
      `SELECT c.id, c.name, c.channel_id, c.owner_actor_id, a.display_name
         FROM registered_commands c
         JOIN actors a ON a.id=c.owner_actor_id
        WHERE c.org_id=? AND c.status='active'
          AND (c.channel_id=? OR c.channel_id IS NULL)
          AND c.name IN (SELECT jsonb_array_elements_text(?::jsonb))
        ORDER BY CASE WHEN c.channel_id IS NULL THEN 1 ELSE 0 END, c.created_at, c.id`,
      [
        principal.orgId,
        channelId,
        toJsonTexts(commands.map(({ commandName }) => commandName)),
      ],
      ActiveCommandRowSchema,
    );

    const byName = Map.groupBy(rows, (row) => row.name);

    return yield* Effect.forEach(
      commands,
      (requested) => resolveCommand(byName.get(requested.commandName) ?? [], requested),
      { concurrency: 1 },
    );
  });

export type AssertMentionableInput = {
  readonly db: SqlReader;
  readonly principal: Principal;
  readonly resolved: { readonly channelId: string; readonly visibility: Visibility };
  readonly mentions: readonly MentionPartInput[];
};

/**
 * A mention may only name an actor of the org who can read the stream. One query for all
 * mentions, because the caller holds the org's lock.
 */
export const assertMentionable = ({
  db,
  principal,
  resolved,
  mentions,
}: AssertMentionableInput) =>
  Effect.gen(function* () {
    if (mentions.length === 0) {
      return;
    }

    const rows = yield* db.queryRows(
      `SELECT a.id, EXISTS (
          SELECT 1 FROM memberships m
           WHERE m.org_id=a.org_id AND m.actor_id=a.id AND m.channel_id=?
        ) AS is_member
         FROM actors a
        WHERE a.org_id=? AND a.id IN (SELECT jsonb_array_elements_text(?::jsonb))`,
      [
        resolved.channelId,
        principal.orgId,
        toJsonTexts(mentions.map(({ actorId }) => actorId)),
      ],
      MentionedActorRowSchema,
    );

    const isMember = new Map(rows.map((row) => [row.id, row.is_member]));

    for (const { actorId } of mentions) {
      const member = isMember.get(actorId);

      if (member === undefined) {
        return yield* ValidationFailedError.make({
          message: `mentioned actor is not in principal org: ${actorId}`,
        });
      }

      if (resolved.visibility === "private" && !member) {
        return yield* ValidationFailedError.make({
          message: `cannot mention actor without private stream access: ${actorId}`,
        });
      }
    }
  });
