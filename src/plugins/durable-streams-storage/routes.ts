import { randomUUID } from "node:crypto";
import type { HttpRouteContext } from "../../http/app.js";
import type { PluginRuntimeContext } from "../../plugins.js";
import { ValidationError } from "../../types.js";
import {
  AppendChunksBodySchema,
  CloseBodySchema,
  CommitBodySchema,
  CreateStreamBodySchema,
  createSseTailResponse,
  decodeOptionalBody,
  decodeRequiredBody,
  parseBoundedInt,
  parseReadStreamQuery,
  safeJsonObject,
  withDurablePrincipal,
} from "../durable-streams/shared.js";
import type { NextNews, StreamWaiterRegistry } from "../durable-streams/shared.js";
import {
  appendDssChunksTx,
  assertDssReadAccess,
  assertDssWriteAccess,
  closeDssStream,
  commitDssStream,
  loadDssStream,
  readDssChunkRange,
} from "./store.js";
import type { DssStreamRow } from "./store.js";

type DssRouteDeps = {
  readonly ctx: PluginRuntimeContext;
  readonly waiters: StreamWaiterRegistry;
  readonly longPollTimeoutMs: number;
};

const handleCreate = async (c: HttpRouteContext, deps: DssRouteDeps): Promise<Response> =>
  withDurablePrincipal(c, deps.ctx, async (principal) => {
    const body = decodeOptionalBody(CreateStreamBodySchema, await c.req.text());
    const hasTargetId = body.targetStreamId !== undefined;
    const hasTargetType = body.targetStreamType !== undefined;

    if (hasTargetId !== hasTargetType) {
      throw new ValidationError("targetStreamId and targetStreamType must be provided together");
    }

    if (body.targetStreamId !== undefined) {
      await deps.ctx.service.assertCanReadStream(principal, body.targetStreamId);
    }

    const id = randomUUID().replaceAll("-", "");
    const now = new Date().toISOString();

    await deps.ctx.db.query(
      `INSERT INTO dss_streams(
         id,org_id,actor_id,target_stream_id,target_stream_type,
         content_type,chunk_count,byte_count,status,metadata_json,created_at,updated_at
       ) VALUES (?,?,?,?,?,?,0,0,'open',?,?,?)`,
      [
        id,
        principal.orgId,
        principal.actorId,
        body.targetStreamId ?? null,
        body.targetStreamType ?? null,
        body.contentType ?? "text/plain; charset=utf-8",
        JSON.stringify(body.metadata ?? {}),
        now,
        now,
      ],
    );

    return c.json({ durableStreamId: id, status: "open", chunkCount: 0 });
  });

const handleHead = async (c: HttpRouteContext, deps: DssRouteDeps): Promise<Response> =>
  withDurablePrincipal(c, deps.ctx, async (principal) => {
    const row = await loadDssStream(deps.ctx.db, c.req.param("id"));

    if (row === null) {
      return c.json({ error: "stream not found", code: "NOT_FOUND" }, 404);
    }

    await assertDssReadAccess(row, principal, deps.ctx);

    return c.json({
      durableStreamId: row.id,
      status: row.status,
      chunkCount: row.chunk_count,
      byteCount: row.byte_count,
      contentType: row.content_type,
      targetStreamId: row.target_stream_id,
      targetStreamType: row.target_stream_type,
      committedMessageId: row.committed_message_id,
      metadata: safeJsonObject(row.metadata_json),
      manifestKey: row.manifest_key,
      createdAt: row.created_at,
      updatedAt: row.updated_at,
      closedAt: row.closed_at,
    });
  });

const handleAppend = async (c: HttpRouteContext, deps: DssRouteDeps): Promise<Response> =>
  withDurablePrincipal(c, deps.ctx, async (principal) => {
    const streamId = c.req.param("id");
    const row = await loadDssStream(deps.ctx.db, streamId);

    if (row === null) {
      return c.json({ error: "stream not found", code: "NOT_FOUND" }, 404);
    }

    await assertDssWriteAccess(row, principal, deps.ctx);

    if (row.status !== "open") {
      throw new ValidationError("stream is closed");
    }

    const body = decodeRequiredBody(AppendChunksBodySchema, await c.req.text());

    const result = await appendDssChunksTx(deps.ctx, {
      streamId,
      chunks: body.chunks,
      now: new Date().toISOString(),
    });

    deps.waiters.notify(streamId);

    return c.json({
      durableStreamId: streamId,
      appended: body.chunks.length,
      offset: result.offset,
      byteCount: result.totalBytes,
    });
  });

const readDssWithLiveWait = async (
  deps: DssRouteDeps,
  row: DssStreamRow,
  query: ReturnType<typeof parseReadStreamQuery>,
  signal: AbortSignal,
) => {
  const readUpTo = async (latest: DssStreamRow) => ({
    chunks: await readDssChunkRange(deps.ctx.db, deps.ctx.service.storage, {
      streamId: row.id,
      startOffset: query.offset + 1,
      endOffset: Math.min(query.offset + query.limit, latest.chunk_count),
    }),
    latest,
  });

  if (!query.live) {
    return readUpTo(row);
  }

  const reload = async () => (await loadDssStream(deps.ctx.db, row.id)) ?? row;

  return deps.waiters.listen(row.id, async (news) => {
    const current = await readUpTo(await reload());

    if (current.chunks.length > 0 || current.latest.status !== "open") {
      return current;
    }

    await news(query.timeoutMs, signal);

    return readUpTo(await reload());
  });
};

const handleRead = async (c: HttpRouteContext, deps: DssRouteDeps): Promise<Response> =>
  withDurablePrincipal(c, deps.ctx, async (principal) => {
    const streamId = c.req.param("id");
    const row = await loadDssStream(deps.ctx.db, streamId);

    if (row === null) {
      return c.json({ error: "stream not found", code: "NOT_FOUND" }, 404);
    }

    await assertDssReadAccess(row, principal, deps.ctx);

    const query = parseReadStreamQuery((name) => c.req.query(name), deps.longPollTimeoutMs);
    const { chunks, latest } = await readDssWithLiveWait(deps, row, query, c.req.raw.signal);
    const nextOffset = chunks.at(-1)?.offset ?? query.offset;

    return c.json({
      durableStreamId: streamId,
      status: latest.status,
      fromOffset: query.offset,
      nextOffset,
      upToDate: nextOffset >= latest.chunk_count,
      chunks,
    });
  });

const handleTail = async (c: HttpRouteContext, deps: DssRouteDeps): Promise<Response> =>
  withDurablePrincipal(c, deps.ctx, async (principal) => {
    const streamId = c.req.param("id");
    const row = await loadDssStream(deps.ctx.db, streamId);

    if (row === null) {
      return c.json({ error: "stream not found", code: "NOT_FOUND" }, 404);
    }

    await assertDssReadAccess(row, principal, deps.ctx);

    const startOffset = parseBoundedInt(c.req.query("offset"), 0, {
      min: 0,
      max: Number.MAX_SAFE_INTEGER,
    });

    return createSseTailResponse(c.req.raw.signal, async (emit, signal) => {
      emit("ready", { durableStreamId: streamId, offset: startOffset });
      let offset = startOffset;

      const sendNews = async (news: NextNews): Promise<boolean> => {
        const current = await loadDssStream(deps.ctx.db, streamId);

        if (current === null) {
          return true;
        }

        const batch = await readDssChunkRange(deps.ctx.db, deps.ctx.service.storage, {
          streamId,
          startOffset: offset + 1,
          endOffset: current.chunk_count,
        });

        const lastChunk = batch.at(-1);

        if (lastChunk !== undefined) {
          ({ offset } = lastChunk);
          emit("chunks", { offset, items: batch });

          return false;
        }

        if (current.status !== "open") {
          emit("eof", { durableStreamId: streamId, offset });

          return true;
        }

        await news(deps.longPollTimeoutMs, signal);

        return false;
      };

      let isDone = false;

      while (!isDone && !signal.aborted) {
        // oxlint-disable-next-line no-await-in-loop -- one batch after the other, in order
        isDone = await deps.waiters.listen(streamId, sendNews);
      }
    });
  });

const handleClose = async (c: HttpRouteContext, deps: DssRouteDeps): Promise<Response> =>
  withDurablePrincipal(c, deps.ctx, async (principal) => {
    const streamId = c.req.param("id");
    const row = await loadDssStream(deps.ctx.db, streamId);

    if (row === null) {
      return c.json({ error: "stream not found", code: "NOT_FOUND" }, 404);
    }

    await assertDssWriteAccess(row, principal, deps.ctx);
    decodeOptionalBody(CloseBodySchema, await c.req.text());

    try {
      const closed = await closeDssStream(deps.ctx, principal, streamId);

      return c.json({
        durableStreamId: streamId,
        status: closed.status,
        manifestKey: closed.manifest_key,
        chunkCount: closed.chunk_count,
      });
    } finally {
      deps.waiters.notify(streamId);
    }
  });

const handleCommit = async (c: HttpRouteContext, deps: DssRouteDeps): Promise<Response> =>
  withDurablePrincipal(c, deps.ctx, async (principal) => {
    const streamId = c.req.param("id");
    const row = await loadDssStream(deps.ctx.db, streamId);

    if (row === null) {
      return c.json({ error: "stream not found", code: "NOT_FOUND" }, 404);
    }

    await assertDssWriteAccess(row, principal, deps.ctx);

    const body = decodeOptionalBody(CommitBodySchema, await c.req.text());

    if (row.target_stream_id === null || row.target_stream_type === null) {
      throw new ValidationError("stream has no target stream for commit");
    }

    const message = await commitDssStream(deps.ctx, principal, {
      row,
      target: { streamId: row.target_stream_id, streamType: row.target_stream_type },
      idempotencyKey: body.idempotencyKey ?? `dss-commit-${streamId}-${principal.actorId}`,
    });

    deps.waiters.notify(streamId);

    const committed = await loadDssStream(deps.ctx.db, streamId);

    if (committed === null) {
      return c.json({ error: "stream not found", code: "NOT_FOUND" }, 404);
    }

    return c.json({
      durableStreamId: streamId,
      status: committed.status,
      committedMessageId: committed.committed_message_id,
      streamSeq: message?.streamSeq,
      // Whoever repeats the commit may write the stream and still not be allowed to read it.
      chunkCount: message === null ? undefined : committed.chunk_count,
      byteCount: message === null ? undefined : committed.byte_count,
    });
  });

export const registerDssRoutes = (mountPath: string, deps: DssRouteDeps): void => {
  deps.ctx.app.post(mountPath, async (c) => handleCreate(c, deps));
  deps.ctx.app.get(`${mountPath}/:id/head`, async (c) => handleHead(c, deps));
  deps.ctx.app.post(`${mountPath}/:id/chunks`, async (c) => handleAppend(c, deps));
  deps.ctx.app.get(`${mountPath}/:id/read`, async (c) => handleRead(c, deps));
  deps.ctx.app.get(`${mountPath}/:id/tail`, async (c) => handleTail(c, deps));
  deps.ctx.app.post(`${mountPath}/:id/close`, async (c) => handleClose(c, deps));
  deps.ctx.app.post(`${mountPath}/:id/commit`, async (c) => handleCommit(c, deps));
};
