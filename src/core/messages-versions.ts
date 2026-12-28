import { Effect, Schema } from "effect";
import type { SqlTransaction } from "./db.js";
import { PermissionDeniedError, ResourceNotFoundError } from "./errors.js";
import { PARTS_JSON_SQL, PartsJsonSchema, toRecordParts } from "./messages-parts-read.js";
import type { MessageDeps } from "./messages-read.js";
import { StreamTypeSchema } from "./schemas.js";
import type { Principal } from "./schemas.js";
import type { MessageVersion } from "./types.js";

const MessageStreamRowSchema = Schema.Struct({
  stream_id: Schema.String,
  stream_type: StreamTypeSchema,
});

const VersionRowSchema = Schema.Struct({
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

export const messageVersionsOp = (deps: MessageDeps) =>
  Effect.fn("messages.versions")(function* (principal: Principal, messageId: string) {
    if (!principal.scopes.includes("audit:read")) {
      return yield* PermissionDeniedError.make({ message: "missing audit:read scope" });
    }

    // One snapshot, or a redaction could land between the access check and the read.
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
          `SELECT parts_json,written_at,replaced_at FROM message_versions
            WHERE message_id=? ORDER BY replaced_seq`,
          [messageId],
          VersionRowSchema,
        );
      }),
    );

    return rows.map((row): MessageVersion => ({
      parts: toRecordParts(row.parts_json),
      writtenAt: row.written_at,
      replacedAt: row.replaced_at,
    }));
  });
