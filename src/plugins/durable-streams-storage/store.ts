import { randomUUID } from "node:crypto";
import { Schema } from "effect";
import type { DbClient } from "../../db.js";
import type { PluginRuntimeContext } from "../../plugins.js";
import type { StorageAdapter } from "../../storage.js";
import { PermissionError, StreamTypeSchema, ValidationError } from "../../types.js";
import type { AppendMessageSuccess, Principal, StreamType } from "../../types.js";
import { StreamStatusSchema, appendMessageFrom, safeJsonObject } from "../durable-streams/shared.js";
import { hasOrgGrant } from "../org-capability.js";
import { decodeFirstSqlRow, decodeSqlRows } from "../sql-decode.js";

const NullableString = Schema.NullOr(Schema.String);

export const DSS_SCHEMA_SQL: readonly string[] = [
  `CREATE TABLE IF NOT EXISTS dss_streams (
    id            TEXT PRIMARY KEY,
    org_id        TEXT NOT NULL,
    actor_id      TEXT NOT NULL,
    target_stream_id   TEXT,
    target_stream_type TEXT,
    content_type  TEXT NOT NULL DEFAULT 'text/plain; charset=utf-8',
    chunk_count   INTEGER NOT NULL DEFAULT 0,
    byte_count    INTEGER NOT NULL DEFAULT 0,
    status        TEXT NOT NULL DEFAULT 'open',
    committed_message_id TEXT,
    metadata_json TEXT NOT NULL DEFAULT '{}',
    created_at    TEXT NOT NULL,
    updated_at    TEXT NOT NULL,
    closed_at     TEXT,
    FOREIGN KEY (org_id) REFERENCES organizations(id) ON DELETE CASCADE,
    FOREIGN KEY (actor_id) REFERENCES actors(id) ON DELETE CASCADE
  )`,
  "CREATE INDEX IF NOT EXISTS idx_dss_streams_org_actor ON dss_streams(org_id, actor_id, created_at)",
  "CREATE INDEX IF NOT EXISTS idx_dss_streams_org_target ON dss_streams(org_id, target_stream_id)",
  "ALTER TABLE dss_streams ADD COLUMN IF NOT EXISTS manifest_key TEXT",
  `CREATE TABLE IF NOT EXISTS dss_chunks (
    stream_id     TEXT NOT NULL,
    chunk_offset  INTEGER NOT NULL,
    object_key    TEXT NOT NULL,
    PRIMARY KEY (stream_id, chunk_offset),
    FOREIGN KEY (stream_id) REFERENCES dss_streams(id) ON DELETE CASCADE
  )`,
];

export const DssStreamRowSchema = Schema.Struct({
  id: Schema.String,
  org_id: Schema.String,
  actor_id: Schema.String,
  target_stream_id: NullableString,
  target_stream_type: Schema.NullOr(StreamTypeSchema),
  content_type: Schema.String,
  chunk_count: Schema.Finite,
  byte_count: Schema.Finite,
  status: StreamStatusSchema,
  committed_message_id: NullableString,
  metadata_json: Schema.String,
  created_at: Schema.String,
  updated_at: Schema.String,
  closed_at: NullableString,
  manifest_key: NullableString,
});

export type DssStreamRow = typeof DssStreamRowSchema.Type;

/**
 * A request that loses its database connection during an upload also loses the stream's lock, and
 * its upload can finish after those of later requests. So each upload gets a name of its own, and
 * the database says which objects are part of the stream.
 */
const newObjectKey = ({ id, org_id }: DssStreamRow, name: string): string =>
  `${org_id}/dss/${id}/${name}-${randomUUID()}`;

const newChunkKey = (row: DssStreamRow, offset: number): string =>
  // Zero-pad to 10 digits so lexicographic object listings match numeric offset order.
  newObjectKey(row, `chunk-${String(offset).padStart(10, "0")}`);

const SELECT_STREAM_SQL = `SELECT id,org_id,actor_id,target_stream_id,target_stream_type,
          content_type,chunk_count,byte_count,status,committed_message_id,
          metadata_json,created_at,updated_at,closed_at,manifest_key
     FROM dss_streams
    WHERE id=?`;

export const loadDssStream = async (db: DbClient, id: string): Promise<DssStreamRow | null> => {
  const res = await db.query(SELECT_STREAM_SQL, [id]);

  return decodeFirstSqlRow(DssStreamRowSchema, res.rows, "dss_streams");
};

/**
 * Appends, closes and commits of a stream take this lock, so a stream that isn't open keeps the
 * chunks it has.
 */
const lockDssStream = async (tx: DbClient, id: string): Promise<DssStreamRow> => {
  const res = await tx.query(`${SELECT_STREAM_SQL} FOR UPDATE`, [id]);
  const row = decodeFirstSqlRow(DssStreamRowSchema, res.rows, "dss_streams");

  if (row === null) {
    throw new ValidationError("stream not found");
  }

  return row;
};

export const assertDssReadAccess = async (
  row: DssStreamRow,
  principal: Principal,
  ctx: PluginRuntimeContext,
): Promise<void> => {
  if (row.org_id !== principal.orgId) {
    throw new PermissionError("stream not found");
  }

  if (row.actor_id === principal.actorId) {
    return;
  }

  if (row.target_stream_id !== null && row.target_stream_id.length > 0) {
    await ctx.service.assertCanReadStream(principal, row.target_stream_id);

    return;
  }

  if (await hasOrgGrant(ctx, principal, "durable_stream:read")) {
    return;
  }

  throw new PermissionError("missing durable_stream:read for the org");
};

export const assertDssWriteAccess = async (
  row: DssStreamRow,
  principal: Principal,
  ctx: PluginRuntimeContext,
): Promise<void> => {
  if (row.org_id !== principal.orgId) {
    throw new PermissionError("stream not found");
  }

  if (row.actor_id === principal.actorId) {
    return;
  }

  if (await hasOrgGrant(ctx, principal, "durable_stream:write")) {
    return;
  }

  throw new PermissionError("missing durable_stream:write for the org");
};

const ChunkRowSchema = Schema.Struct({ chunk_offset: Schema.Finite, object_key: Schema.String });

type ChunkRange = {
  readonly streamId: string;
  readonly startOffset: number;
  readonly endOffset: number;
};

const loadChunkRows = async (
  db: DbClient,
  { streamId, startOffset, endOffset }: ChunkRange,
): Promise<(typeof ChunkRowSchema.Type)[]> => {
  const { rows } = await db.query(
    `SELECT chunk_offset,object_key FROM dss_chunks
      WHERE stream_id=? AND chunk_offset BETWEEN ? AND ? ORDER BY chunk_offset`,
    [streamId, startOffset, endOffset],
  );

  return decodeSqlRows(ChunkRowSchema, rows, "dss_chunks");
};

export const readDssChunkRange = async (
  db: DbClient,
  storage: StorageAdapter,
  range: ChunkRange,
): Promise<{ readonly offset: number; readonly text: string }[]> => {
  if (range.endOffset < range.startOffset) {
    return [];
  }

  const out: { readonly offset: number; readonly text: string }[] = [];

  // oxlint-disable-next-line anti-slop-martinfowler/loops -- sequential storage reads bound S3/adapter fan-out
  for (const { chunk_offset: offset, object_key: key } of await loadChunkRows(db, range)) {
    // oxlint-disable-next-line no-await-in-loop -- bound storage adapter request concurrency for large chunk ranges
    const obj = await storage.get(key);

    if (obj !== null) {
      out.push({ offset, text: obj.content.toString("utf8") });
    }
  }

  return out;
};

export const appendDssChunksTx = async (
  ctx: PluginRuntimeContext,
  input: {
    readonly streamId: string;
    readonly chunks: readonly { readonly text: string }[];
    readonly now: string;
  },
): Promise<{ readonly offset: number; readonly totalBytes: number }> => {
  const encodedChunks = input.chunks.map((chunk) => Buffer.from(chunk.text, "utf8"));
  const addedBytes = encodedChunks.reduce((sum, buf) => sum + buf.byteLength, 0);

  return ctx.db.tx(async (tx) => {
    const locked = await lockDssStream(tx, input.streamId);

    if (locked.status !== "open") {
      throw new ValidationError("stream is closed");
    }

    const baseOffset = locked.chunk_count;

    const uploads = encodedChunks.map((bytes, index) => ({
      key: newChunkKey(locked, baseOffset + index + 1),
      bytes,
    }));

    // Write chunks sequentially while holding the row lock to bound storage fan-out and keep the
    // chunks of overlapping appends in the order of their requests.
    for (const { key, bytes } of uploads) {
      // oxlint-disable-next-line no-await-in-loop -- bound storage request concurrency per append batch
      await ctx.service.storage.put(key, bytes, { contentType: locked.content_type });
    }

    await tx.query(
      `INSERT INTO dss_chunks(stream_id,chunk_offset,object_key)
       SELECT ?, CAST(? AS INTEGER) + position, key
         FROM jsonb_array_elements_text(CAST(? AS JSONB)) WITH ORDINALITY AS keys(key, position)`,
      [locked.id, baseOffset, JSON.stringify(uploads.map(({ key }) => key))],
    );

    const nextOffset = baseOffset + encodedChunks.length;
    const totalBytes = locked.byte_count + addedBytes;

    await tx.query("UPDATE dss_streams SET chunk_count=?, byte_count=?, updated_at=? WHERE id=?", [
      nextOffset,
      totalBytes,
      input.now,
      input.streamId,
    ]);

    return { offset: nextOffset, totalBytes };
  });
};

const storeManifest = async (
  tx: DbClient,
  storage: StorageAdapter,
  closed: DssStreamRow,
  principal: Principal,
): Promise<DssStreamRow> => {
  if (closed.manifest_key !== null || closed.status === "committed") {
    return closed;
  }

  const chunks = await loadChunkRows(tx, {
    streamId: closed.id,
    startOffset: 1,
    endOffset: closed.chunk_count,
  });

  const manifest = {
    streamId: closed.id,
    orgId: closed.org_id,
    actorId: principal.actorId,
    contentType: closed.content_type,
    chunkCount: closed.chunk_count,
    chunkKeys: chunks.map((chunk) => chunk.object_key),
    byteCount: closed.byte_count,
    targetStreamId: closed.target_stream_id,
    targetStreamType: closed.target_stream_type,
    metadata: safeJsonObject(closed.metadata_json),
    closedAt: closed.closed_at,
  };

  const key = newObjectKey(closed, "manifest");

  await storage.put(key, Buffer.from(JSON.stringify(manifest), "utf8"), {
    contentType: "application/json",
  });
  await tx.query("UPDATE dss_streams SET manifest_key=? WHERE id=?", [key, closed.id]);

  return { ...closed, manifest_key: key };
};

const markClosed = async (tx: DbClient, row: DssStreamRow): Promise<DssStreamRow> => {
  const now = new Date().toISOString();

  await tx.query("UPDATE dss_streams SET status='closed', updated_at=?, closed_at=? WHERE id=?", [
    now,
    now,
    row.id,
  ]);

  return { ...row, status: "closed", updated_at: now, closed_at: now };
};

/**
 * Closes an open stream and stores its manifest. A stream whose manifest fails is closed anyway: it
 * gets no more chunks, so the next close can store the same counts.
 */
export const closeDssStream = async (
  ctx: PluginRuntimeContext,
  principal: Principal,
  streamId: string,
): Promise<DssStreamRow> => {
  const manifest = await ctx.db.tx(async (tx) => {
    const locked = await lockDssStream(tx, streamId);
    const closed = locked.status === "open" ? await markClosed(tx, locked) : locked;

    const [settled] = await Promise.allSettled([
      storeManifest(tx, ctx.service.storage, closed, principal),
    ]);

    return settled;
  });

  if (manifest.status === "rejected") {
    throw manifest.reason;
  }

  return manifest.value;
};

/**
 * Posts all chunks as one message and marks the stream committed, in one transaction. Answers
 * `null` for a stream that has its message already.
 */
export const commitDssStream = async (
  ctx: PluginRuntimeContext,
  principal: Principal,
  input: {
    readonly row: DssStreamRow;
    readonly target: { readonly streamId: string; readonly streamType: StreamType };
    readonly idempotencyKey: string;
  },
): Promise<AppendMessageSuccess | null> => {
  const { id: streamId, chunk_count: loadedCount } = input.row;

  if (input.row.committed_message_id !== null) {
    return null;
  }

  const readChunks = async (db: DbClient, startOffset: number, endOffset: number) =>
    readDssChunkRange(db, ctx.service.storage, { streamId, startOffset, endOffset });

  // The transaction holds the stream's lock and a connection, so it only reads what came since.
  const loaded = await readChunks(ctx.db, 1, loadedCount);

  return appendMessageFrom(ctx, principal, {
    compose: async (tx) => {
      const locked = await lockDssStream(tx, streamId);

      if (locked.committed_message_id !== null) {
        return null;
      }

      const chunks = [...loaded, ...(await readChunks(tx, loadedCount + 1, locked.chunk_count))];

      if (chunks.length !== locked.chunk_count) {
        throw new Error(
          `storage has ${chunks.length} of the ${locked.chunk_count} chunks of stream ${streamId}`,
        );
      }

      return {
        ...input.target,
        parts: [{ type: "text", payload: { text: chunks.map(({ text }) => text).join("") } }],
        idempotencyKey: input.idempotencyKey,
      };
    },
    stored: async (tx, { messageId }) => {
      const now = new Date().toISOString();

      await tx.query(
        "UPDATE dss_streams SET status='committed', committed_message_id=?, updated_at=?, closed_at=? WHERE id=?",
        [messageId, now, now, streamId],
      );
    },
  });
};
