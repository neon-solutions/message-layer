import { Effect, Schema } from "effect";
import type { SqlTransaction } from "./db.js";
import type { CommandPartInput, MentionPartInput } from "./messages-parts.js";
import type { MessageDeps } from "./messages-read.js";

/** The actors a message mentions and the owners of the commands it calls, each once. */
export const targetActorIdsOf = (
  mentions: readonly MentionPartInput[],
  commands: readonly CommandPartInput[],
): string[] => {
  const owners = commands.flatMap(({ ownerActorId }) => (ownerActorId === null ? [] : [ownerActorId]));

  return [...new Set([...mentions.map(({ actorId }) => actorId), ...owners])];
};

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

const TargetRowSchema = Schema.Struct({ target_actor_id: Schema.String });

/** The actors a stored message mentions and the owners of the commands it calls. */
export const targetActorsInTx = (tx: SqlTransaction, messageId: string) =>
  Effect.map(
    tx.queryRows(
      `SELECT target_actor_id FROM message_targets
       WHERE message_id=? AND target_actor_id IS NOT NULL ORDER BY part_index`,
      [messageId],
      TargetRowSchema,
    ),
    (rows) => new Set(rows.map((row) => row.target_actor_id)),
  );
