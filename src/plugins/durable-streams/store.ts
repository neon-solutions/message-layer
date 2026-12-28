import { randomUUID } from "node:crypto";
import { Schema } from "effect";
import type { DbClient } from "../../db.js";
import type { PluginRuntimeContext } from "../../plugins.js";
import { deriveStorageKey } from "../../storage.js";
import type { StorageAdapter } from "../../storage.js";
import { PermissionError, StreamTypeSchema, ValidationError } from "../../types.js";
import type { AppendMessageSuccess, Principal, StreamType } from "../../types.js";
import { hasOrgCapability } from "../org-capability.js";
import { decodeFirstSqlRow, decodeSqlRows } from "../sql-decode.js";
import { StreamStatusSchema, appendMessageFrom, safeJsonObject } from "./shared.js";

const NullableString = Schema.NullOr(Schema.String);

export const DURABLE_STREAMS_SCHEMA_SQL: readonly string[] = [
  `CREATE TABLE IF NOT EXISTS durable_streams (
    id TEXT PRIMARY KEY,
    org_id TEXT NOT NULL,
    actor_id TEXT NOT NULL,
    target_stream_id TEXT,
    target_stream_type TEXT,
    content_type TEXT NOT NULL,
    latest_offset INTEGER NOT NULL DEFAULT 0,
    status TEXT NOT NULL DEFAULT 'open',
    metadata_json TEXT NOT NULL DEFAULT '{}',
    backup_key TEXT,
    committed_message_id TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    closed_at TEXT,
    FOREIGN KEY (org_id) REFERENCES organizations(id) ON DELETE CASCADE,
    FOREIGN KEY (actor_id) REFERENCES actors(id) ON DELETE CASCADE
  )`,
  "CREATE INDEX IF NOT EXISTS idx_durable_streams_org_actor ON durable_streams(org_id, actor_id, created_at)",
  "CREATE INDEX IF NOT EXISTS idx_durable_streams_org_target ON durable_streams(org_id, target_stream_id)",
  `CREATE TABLE IF NOT EXISTS durable_stream_chunks (
    id TEXT PRIMARY KEY,
    stream_id TEXT NOT NULL,
    org_id TEXT NOT NULL,
    chunk_offset INTEGER NOT NULL,
    chunk_text TEXT NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY (stream_id) REFERENCES durable_streams(id) ON DELETE CASCADE,
    UNIQUE(stream_id, chunk_offset)
  )`,
  "CREATE INDEX IF NOT EXISTS idx_durable_stream_chunks_stream_offset ON durable_stream_chunks(stream_id, chunk_offset)",
];

export const DurableStreamRowSchema = Schema.Struct({
  id: Schema.String,
  org_id: Schema.String,
  actor_id: Schema.String,
  target_stream_id: NullableString,
  target_stream_type: Schema.NullOr(StreamTypeSchema),
  content_type: Schema.String,
  latest_offset: Schema.Finite,
  status: StreamStatusSchema,
  metadata_json: Schema.String,
  backup_key: NullableString,
  committed_message_id: NullableString,
  created_at: Schema.String,
  updated_at: Schema.String,
  closed_at: NullableString,
});

export type DurableStreamRow = typeof DurableStreamRowSchema.Type;

export const DurableChunkRowSchema = Schema.Struct({
  stream_id: Schema.String,
  chunk_offset: Schema.Finite,
  chunk_text: Schema.String,
  created_at: Schema.String,
});

export type DurableChunkRow = typeof DurableChunkRowSchema.Type;

const SELECT_STREAM_SQL = `SELECT id,org_id,actor_id,target_stream_id,target_stream_type,
          content_type,latest_offset,status,metadata_json,backup_key,
          committed_message_id,created_at,updated_at,closed_at
     FROM durable_streams
    WHERE id=?`;

export const loadDurableStream = async (
  db: DbClient,
  streamId: string,
): Promise<DurableStreamRow | null> => {
  const res = await db.query(SELECT_STREAM_SQL, [streamId]);

  return decodeFirstSqlRow(DurableStreamRowSchema, res.rows, "durable_streams");
};

/**
 * Appends, closes and commits of a stream take this lock, so a stream that isn't open keeps the
 * chunks it has.
 */
const lockDurableStream = async (tx: DbClient, streamId: string): Promise<DurableStreamRow> => {
  const res = await tx.query(`${SELECT_STREAM_SQL} FOR UPDATE`, [streamId]);
  const row = decodeFirstSqlRow(DurableStreamRowSchema, res.rows, "durable_streams");

  if (row === null) {
    throw new ValidationError("stream not found");
  }

  return row;
};

export const assertDurableReadAccess = async (
  principal: Principal,
  streamRow: DurableStreamRow,
  ctx: PluginRuntimeContext,
): Promise<void> => {
  if (streamRow.org_id !== principal.orgId) {
    throw new PermissionError("durable stream not found");
  }

  if (streamRow.actor_id === principal.actorId) {
    return;
  }

  if (streamRow.target_stream_id !== null && streamRow.target_stream_id.length > 0) {
    // Linked streams inherit the target stream's privacy boundary; broad durable_stream:read
    // capability must never bypass private-stream membership checks.
    await ctx.service.assertCanReadStream(principal, streamRow.target_stream_id);

    return;
  }

  if (await hasOrgCapability(ctx, principal, "durable_stream:read")) {
    return;
  }

  throw new PermissionError("missing durable_stream:read for the org");
};

export const assertDurableWriteAccess = async (
  principal: Principal,
  streamRow: DurableStreamRow,
  ctx: PluginRuntimeContext,
): Promise<void> => {
  if (streamRow.org_id !== principal.orgId) {
    throw new PermissionError("durable stream not found");
  }

  if (streamRow.actor_id === principal.actorId) {
    return;
  }

  if (await hasOrgCapability(ctx, principal, "durable_stream:write")) {
    return;
  }

  throw new PermissionError("missing durable_stream:write for the org");
};

export const readDurableChunks = async (
  db: DbClient,
  streamId: string,
  fromOffset: number,
  limit: number,
): Promise<DurableChunkRow[]> => {
  const res = await db.query(
    `SELECT stream_id,chunk_offset,chunk_text,created_at
       FROM durable_stream_chunks
      WHERE stream_id=? AND chunk_offset>?
      ORDER BY chunk_offset ASC
      LIMIT ?`,
    [streamId, fromOffset, limit],
  );

  return decodeSqlRows(DurableChunkRowSchema, res.rows, "durable_stream_chunks");
};

const readAllDurableChunks = async (
  db: DbClient,
  streamId: string,
): Promise<DurableChunkRow[]> => {
  const res = await db.query(
    `SELECT stream_id,chunk_offset,chunk_text,created_at
       FROM durable_stream_chunks
      WHERE stream_id=?
      ORDER BY chunk_offset ASC`,
    [streamId],
  );

  return decodeSqlRows(DurableChunkRowSchema, res.rows, "durable_stream_chunks");
};

export const appendDurableChunksTx = async (
  ctx: PluginRuntimeContext,
  input: {
    readonly streamId: string;
    readonly orgId: string;
    readonly chunks: readonly { readonly text: string }[];
    readonly now: string;
  },
): Promise<number> =>
  ctx.db.tx(async (tx) => {
    const locked = await lockDurableStream(tx, input.streamId);

    if (locked.status !== "open") {
      throw new ValidationError("stream is closed");
    }

    const baseOffset = locked.latest_offset;
    const placeholders = input.chunks.map(() => "(?,?,?,?,?,?)").join(",");

    const values = input.chunks.flatMap((chunk, index) => [
      randomUUID().replaceAll("-", ""),
      input.streamId,
      input.orgId,
      baseOffset + index + 1,
      chunk.text,
      input.now,
    ]);

    await tx.query(
      `INSERT INTO durable_stream_chunks(id,stream_id,org_id,chunk_offset,chunk_text,created_at)
       VALUES ${placeholders}`,
      values,
    );

    const nextOffset = baseOffset + input.chunks.length;

    await tx.query("UPDATE durable_streams SET latest_offset=?, updated_at=? WHERE id=?", [
      nextOffset,
      input.now,
      input.streamId,
    ]);

    return nextOffset;
  });

const backupDurableStream = async (
  streamRow: DurableStreamRow,
  tx: DbClient,
  storage: StorageAdapter,
): Promise<string> => {
  const chunks = await readAllDurableChunks(tx, streamRow.id);

  const backupPayload = {
    stream: {
      id: streamRow.id,
      orgId: streamRow.org_id,
      actorId: streamRow.actor_id,
      status: streamRow.status,
      targetStreamId: streamRow.target_stream_id,
      targetStreamType: streamRow.target_stream_type,
      contentType: streamRow.content_type,
      latestOffset: streamRow.latest_offset,
      metadata: safeJsonObject(streamRow.metadata_json),
      createdAt: streamRow.created_at,
      updatedAt: streamRow.updated_at,
    },
    chunks: chunks.map((row) => ({
      offset: row.chunk_offset,
      text: row.chunk_text,
      createdAt: row.created_at,
    })),
  };

  const key = deriveStorageKey(streamRow.org_id, `durable-stream-${streamRow.id}`);

  await storage.put(key, Buffer.from(JSON.stringify(backupPayload), "utf8"), {
    contentType: "application/json",
  });

  return key;
};

/** Closes an open stream. One that is closed or committed already stays as it is. */
export const closeDurableStreamTx = async (
  ctx: PluginRuntimeContext,
  streamId: string,
): Promise<DurableStreamRow> =>
  ctx.db.tx(async (tx) => {
    const locked = await lockDurableStream(tx, streamId);

    if (locked.status !== "open") {
      return locked;
    }

    const now = new Date().toISOString();

    await tx.query(
      "UPDATE durable_streams SET status='closed', updated_at=?, closed_at=? WHERE id=?",
      [now, now, streamId],
    );

    return { ...locked, status: "closed", updated_at: now, closed_at: now };
  });

/**
 * Posts all chunks as one message and marks the stream committed, in one transaction. Answers
 * `null` for a stream that has its message already.
 */
export const commitDurableStream = async (
  ctx: PluginRuntimeContext,
  principal: Principal,
  input: {
    readonly streamId: string;
    readonly target: { readonly streamId: string; readonly streamType: StreamType };
    readonly idempotencyKey: string;
  },
): Promise<AppendMessageSuccess | null> =>
  appendMessageFrom(ctx, principal, {
    compose: async (tx) => {
      const locked = await lockDurableStream(tx, input.streamId);

      if (locked.committed_message_id !== null) {
        return null;
      }

      const chunks = await readAllDurableChunks(tx, input.streamId);
      const text = chunks.map((chunk) => chunk.chunk_text).join("");

      return {
        ...input.target,
        parts: [{ type: "text", payload: { text } }],
        idempotencyKey: input.idempotencyKey,
      };
    },
    stored: async (tx, { messageId }) => {
      const now = new Date().toISOString();

      await tx.query(
        "UPDATE durable_streams SET status='committed', committed_message_id=?, updated_at=?, closed_at=? WHERE id=?",
        [messageId, now, now, input.streamId],
      );
    },
  });

/**
 * Stores the backup of a closed or committed stream, unless it has one. The stream gets no more
 * chunks, so the next close or commit can still do it when the storage fails. Holds the stream's
 * lock, because a close and a commit that write the same file at once can garble it. Answers the
 * stream as it is by then: a commit can overtake a close that waits here.
 */
export const ensureDurableBackup = async (
  row: DurableStreamRow,
  ctx: PluginRuntimeContext,
): Promise<DurableStreamRow> =>
  row.backup_key === null
    ? ctx.db.tx(async (tx) => {
        const locked = await lockDurableStream(tx, row.id);

        if (locked.backup_key !== null) {
          return locked;
        }

        const backupKey = await backupDurableStream(locked, tx, ctx.service.storage);

        await tx.query("UPDATE durable_streams SET backup_key=? WHERE id=?", [backupKey, row.id]);

        return { ...locked, backup_key: backupKey };
      })
    : row;
