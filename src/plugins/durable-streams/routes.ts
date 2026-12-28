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
  withDurablePrincipal,
} from "./shared.js";
import type { NextNews, StreamWaiterRegistry } from "./shared.js";
import {
  appendDurableChunksTx,
  assertDurableReadAccess,
  assertDurableWriteAccess,
  backUpCommitted,
  closeDurableStream,
  commitDurableStream,
  loadDurableStream,
  readDurableChunks,
} from "./store.js";
import type { DurableStreamRow } from "./store.js";

type RouteDeps = {
  readonly ctx: PluginRuntimeContext;
  readonly waiters: StreamWaiterRegistry;
  readonly longPollTimeoutMs: number;
};

const handleCreate = async (c: HttpRouteContext, deps: RouteDeps): Promise<Response> =>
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

    const streamId = randomUUID().replaceAll("-", "");
    const now = new Date().toISOString();

    await deps.ctx.db.query(
      `INSERT INTO durable_streams(id,org_id,actor_id,target_stream_id,target_stream_type,content_type,latest_offset,status,metadata_json,created_at,updated_at)
       VALUES (?,?,?,?,?,?,?,?,?,?,?)`,
      [
        streamId,
        principal.orgId,
        principal.actorId,
        body.targetStreamId ?? null,
        body.targetStreamType ?? null,
        body.contentType ?? "text/plain; charset=utf-8",
        0,
        "open",
        JSON.stringify(body.metadata ?? {}),
        now,
        now,
      ],
    );

    return c.json({ durableStreamId: streamId, status: "open", offset: 0 });
  });

const handleHead = async (c: HttpRouteContext, deps: RouteDeps): Promise<Response> =>
  withDurablePrincipal(c, deps.ctx, async (principal) => {
    const row = await loadDurableStream(deps.ctx.db, c.req.param("streamId"));

    if (row === null) {
      return c.json({ error: "stream not found", code: "NOT_FOUND" }, 404);
    }

    await assertDurableReadAccess(principal, row, deps.ctx);

    return c.json({
      durableStreamId: row.id,
      status: row.status,
      offset: row.latest_offset,
      targetStreamId: row.target_stream_id,
      targetStreamType: row.target_stream_type,
      backupKey: row.backup_key,
      committedMessageId: row.committed_message_id,
      createdAt: row.created_at,
      updatedAt: row.updated_at,
      closedAt: row.closed_at,
    });
  });

const handleAppend = async (c: HttpRouteContext, deps: RouteDeps): Promise<Response> =>
  withDurablePrincipal(c, deps.ctx, async (principal) => {
    const streamId = c.req.param("streamId");
    const row = await loadDurableStream(deps.ctx.db, streamId);

    if (row === null) {
      return c.json({ error: "stream not found", code: "NOT_FOUND" }, 404);
    }

    await assertDurableWriteAccess(principal, row, deps.ctx);

    if (row.status !== "open") {
      throw new ValidationError("stream is closed");
    }

    const body = decodeRequiredBody(AppendChunksBodySchema, await c.req.text());

    const nextOffset = await appendDurableChunksTx(deps.ctx, {
      streamId,
      orgId: principal.orgId,
      chunks: body.chunks,
      now: new Date().toISOString(),
    });

    deps.waiters.notify(streamId);

    return c.json({ durableStreamId: streamId, appended: body.chunks.length, offset: nextOffset });
  });

const readStreamWithLiveWait = async (
  deps: RouteDeps,
  row: DurableStreamRow,
  query: ReturnType<typeof parseReadStreamQuery>,
  signal: AbortSignal,
) => {
  const readChunks = async () =>
    readDurableChunks(deps.ctx.db, row.id, query.offset, query.limit);

  if (!query.live) {
    return { chunks: await readChunks(), latest: row };
  }

  const reload = async () => (await loadDurableStream(deps.ctx.db, row.id)) ?? row;

  return deps.waiters.listen(row.id, async (news) => {
    const chunks = await readChunks();

    if (chunks.length > 0) {
      return { chunks, latest: row };
    }

    const current = await reload();

    if (current.status === "open") {
      await news(query.timeoutMs, signal);
    }

    // Status first: a stream that is closed gets no more chunks.
    const latest = await reload();

    return { chunks: await readChunks(), latest };
  });
};

const handleRead = async (c: HttpRouteContext, deps: RouteDeps): Promise<Response> =>
  withDurablePrincipal(c, deps.ctx, async (principal) => {
    const streamId = c.req.param("streamId");
    const row = await loadDurableStream(deps.ctx.db, streamId);

    if (row === null) {
      return c.json({ error: "stream not found", code: "NOT_FOUND" }, 404);
    }

    await assertDurableReadAccess(principal, row, deps.ctx);

    const query = parseReadStreamQuery((name) => c.req.query(name), deps.longPollTimeoutMs);
    const { chunks, latest } = await readStreamWithLiveWait(deps, row, query, c.req.raw.signal);
    const nextOffset = chunks.at(-1)?.chunk_offset ?? query.offset;

    return c.json({
      durableStreamId: streamId,
      status: latest.status,
      fromOffset: query.offset,
      nextOffset,
      upToDate: nextOffset >= latest.latest_offset,
      chunks: chunks.map((chunk) => ({
        offset: chunk.chunk_offset,
        text: chunk.chunk_text,
        createdAt: chunk.created_at,
      })),
    });
  });

const handleTail = async (c: HttpRouteContext, deps: RouteDeps): Promise<Response> =>
  withDurablePrincipal(c, deps.ctx, async (principal) => {
    const streamId = c.req.param("streamId");
    const row = await loadDurableStream(deps.ctx.db, streamId);

    if (row === null) {
      return c.json({ error: "stream not found", code: "NOT_FOUND" }, 404);
    }

    await assertDurableReadAccess(principal, row, deps.ctx);

    const startOffset = parseBoundedInt(c.req.query("offset"), 0, {
      min: 0,
      max: Number.MAX_SAFE_INTEGER,
    });

    return createSseTailResponse(c.req.raw.signal, async (emit, signal) => {
      emit("ready", { durableStreamId: streamId, offset: startOffset });
      let offset = startOffset;
      let isClosed = false;

      const sendNews = async (news: NextNews): Promise<boolean> => {
        const chunks = await readDurableChunks(deps.ctx.db, streamId, offset, 200);
        const lastChunk = chunks.at(-1);

        if (lastChunk !== undefined) {
          offset = lastChunk.chunk_offset;
          emit("chunks", {
            offset,
            items: chunks.map((chunk) => ({
              offset: chunk.chunk_offset,
              text: chunk.chunk_text,
              createdAt: chunk.created_at,
            })),
          });

          return false;
        }

        if (isClosed) {
          emit("eof", { durableStreamId: streamId, offset });

          return true;
        }

        const current = await loadDurableStream(deps.ctx.db, streamId);

        // The last chunk can arrive just before the close, so a closed stream is read once more.
        isClosed = current?.status !== "open";

        if (!isClosed) {
          await news(deps.longPollTimeoutMs, signal);
        }

        return false;
      };

      let isDone = false;

      while (!isDone && !signal.aborted) {
        // oxlint-disable-next-line no-await-in-loop -- one batch after the other, in order
        isDone = await deps.waiters.listen(streamId, sendNews);
      }
    });
  });

const handleClose = async (c: HttpRouteContext, deps: RouteDeps): Promise<Response> =>
  withDurablePrincipal(c, deps.ctx, async (principal) => {
    const streamId = c.req.param("streamId");
    const row = await loadDurableStream(deps.ctx.db, streamId);

    if (row === null) {
      return c.json({ error: "stream not found", code: "NOT_FOUND" }, 404);
    }

    await assertDurableWriteAccess(principal, row, deps.ctx);
    decodeOptionalBody(CloseBodySchema, await c.req.text());

    try {
      const closed = await closeDurableStream(deps.ctx, streamId);

      return c.json({
        durableStreamId: streamId,
        status: closed.status,
        backupKey: closed.backup_key,
        offset: closed.latest_offset,
      });
    } finally {
      deps.waiters.notify(streamId);
    }
  });

const handleCommit = async (c: HttpRouteContext, deps: RouteDeps): Promise<Response> =>
  withDurablePrincipal(c, deps.ctx, async (principal) => {
    const streamId = c.req.param("streamId");
    const row = await loadDurableStream(deps.ctx.db, streamId);

    if (row === null) {
      return c.json({ error: "stream not found", code: "NOT_FOUND" }, 404);
    }

    await assertDurableWriteAccess(principal, row, deps.ctx);

    const body = decodeOptionalBody(CommitBodySchema, await c.req.text());

    if (row.target_stream_id === null || row.target_stream_type === null) {
      throw new ValidationError("stream has no target stream for commit");
    }

    const message = await commitDurableStream(deps.ctx, principal, {
      row,
      target: { streamId: row.target_stream_id, streamType: row.target_stream_type },
      idempotencyKey:
        body.idempotencyKey ?? `durable-stream-commit-${streamId}-${principal.actorId}`,
    });

    deps.waiters.notify(streamId);

    const committed = await loadDurableStream(deps.ctx.db, streamId);

    if (committed === null) {
      return c.json({ error: "stream not found", code: "NOT_FOUND" }, 404);
    }

    const { backup_key: backupKey } = await backUpCommitted(deps.ctx, committed);

    return c.json({
      durableStreamId: streamId,
      status: committed.status,
      committedMessageId: committed.committed_message_id,
      backupKey,
      streamSeq: message?.streamSeq,
    });
  });

export const registerDurableStreamRoutes = (
  mountPath: string,
  deps: RouteDeps,
): void => {
  deps.ctx.app.post(mountPath, async (c) => handleCreate(c, deps));
  deps.ctx.app.get(`${mountPath}/:streamId/head`, async (c) => handleHead(c, deps));
  deps.ctx.app.post(`${mountPath}/:streamId/chunks`, async (c) => handleAppend(c, deps));
  deps.ctx.app.get(`${mountPath}/:streamId/read`, async (c) => handleRead(c, deps));
  deps.ctx.app.get(`${mountPath}/:streamId/tail`, async (c) => handleTail(c, deps));
  deps.ctx.app.post(`${mountPath}/:streamId/close`, async (c) => handleClose(c, deps));
  deps.ctx.app.post(`${mountPath}/:streamId/commit`, async (c) => handleCommit(c, deps));
};
