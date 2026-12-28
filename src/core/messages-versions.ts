import { Effect, Schema } from "effect";
import type { SqlTransaction } from "./db.js";
import { PermissionDeniedError, ResourceNotFoundError } from "./errors.js";
import { PARTS_JSON_SQL, PartsJsonSchema, toRecordParts } from "./messages-parts-read.js";
import { DEFAULT_LIST_LIMIT, MAX_LIST_LIMIT } from "./messages-read.js";
import type { MessageDeps } from "./messages-read.js";
import { StreamTypeSchema } from "./schemas.js";
import type { Principal } from "./schemas.js";
import type { MessageVersion } from "./types.js";
import { requireStorableInteger } from "./utils.js";

const MessageStreamRowSchema = Schema.Struct({
  stream_id: Schema.String,
  stream_type: StreamTypeSchema,
});

const VersionRowSchema = Schema.Struct({
  replaced_seq: Schema.Finite,
  parts_json: PartsJsonSchema,
  written_at: Schema.String,
  replaced_at: Schema.String,
});

/** Runs before the edit writes, while the message still has the parts to keep. */
export const keepVersionInTx = (
  tx: SqlTransaction,
  messageId: string,
  edit: { readonly eventSeq: number; readonly editedAt: string },
) =>
  tx.query(
    `INSERT INTO message_versions(message_id,replaced_seq,replaced_at,written_at,parts_json)
     SELECT m.id, CAST(? AS INTEGER), ?, COALESCE(m.edited_at, m.created_at), ${PARTS_JSON_SQL}
       FROM messages m WHERE m.id=?`,
    [edit.eventSeq, edit.editedAt, messageId],
  );

export const deleteVersionsInTx = (tx: SqlTransaction, messageId: string) =>
  tx.query("DELETE FROM message_versions WHERE message_id=?", [messageId]);

export type MessageVersionsOptions = { readonly afterSeq?: number; readonly limit?: number };

export const messageVersionsOp = (deps: MessageDeps) =>
  Effect.fn("messages.versions")(function* (
    principal: Principal,
    messageId: string,
    options: MessageVersionsOptions = {},
  ) {
    if (!principal.scopes.includes("audit:read")) {
      return yield* PermissionDeniedError.make({ message: "missing audit:read scope" });
    }

    const afterSeq = yield* requireStorableInteger("afterSeq", options.afterSeq ?? 0);
    const requested = yield* requireStorableInteger("limit", options.limit ?? DEFAULT_LIST_LIMIT);
    const limit = Math.min(Math.max(requested, 1), MAX_LIST_LIMIT);

    // One snapshot, or the versions could be newer than the access check.
    const rows = yield* deps.db.snapshot((tx) =>
      Effect.gen(function* () {
        yield* deps.privacy.assertOrgActor(principal, tx);

        const message = yield* tx.queryRowOne(
          "SELECT stream_id,stream_type FROM messages WHERE id=? AND org_id=?",
          [messageId, principal.orgId],
          MessageStreamRowSchema,
        );

        if (message === null) {
          return yield* ResourceNotFoundError.make({ message: `message not found: ${messageId}` });
        }

        // The scope alone must not open a private channel to someone outside it.
        yield* deps.privacy.assertStreamReadable(
          principal,
          message.stream_id,
          message.stream_type,
          tx,
        );

        return yield* tx.queryRows(
          // A server without this table leaves versions behind when it redacts.
          `SELECT v.replaced_seq,v.parts_json,v.written_at,v.replaced_at
             FROM message_versions v JOIN messages m ON m.id = v.message_id AND m.redacted = 0
            WHERE v.message_id=? AND v.replaced_seq>? ORDER BY v.replaced_seq LIMIT ?`,
          [messageId, afterSeq, limit],
          VersionRowSchema,
        );
      }),
    );

    return rows.map((row): MessageVersion => ({
      parts: toRecordParts(row.parts_json),
      writtenAt: row.written_at,
      replacedAt: row.replaced_at,
      replacedSeq: row.replaced_seq,
    }));
  });
