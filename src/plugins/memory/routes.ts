import { Result, Schema } from "effect";
import { formatSchemaError } from "../../core/schemas.js";
import type { HttpRouteContext } from "../../http/app.js";
import { parsePrincipalHeader } from "../../http/helpers.js";
import type { PluginRuntimeContext } from "../../plugins.js";
import { NotFoundError, PermissionError, ValidationError } from "../../types.js";
import type { Principal } from "../../types.js";
import { createStreamReader, readableStreams } from "../readable-streams.js";
import type { Condition } from "../readable-streams.js";
import type { RankedDocument, SearchIndex } from "../search/search-index.js";
import { ANY_WORD, highlights } from "../search/text.js";
import { decodeSqlRows } from "../sql-decode.js";
import { loadSources } from "./promotion.js";
import { MEMORY_UNITS, PromoteBodySchema, clampLimit } from "./schemas.js";
import {
  assertActorInOrg,
  listMemoriesOfStream,
  listPromotedMemories,
  loadMemories,
  loadMemoryById,
} from "./store.js";

const withMemoryErrorHandling = async (
  c: HttpRouteContext,
  ctx: PluginRuntimeContext,
  fn: () => Promise<Response>,
): Promise<Response> => {
  try {
    return await fn();
  } catch (error) {
    if (error instanceof PermissionError) {
      return c.json({ error: error.message, code: "PERMISSION_DENIED" }, 403);
    }

    if (error instanceof NotFoundError) {
      return c.json({ error: error.message, code: "NOT_FOUND" }, 404);
    }

    if (error instanceof ValidationError) {
      return c.json({ error: error.message, code: "VALIDATION" }, 400);
    }

    ctx.logger(
      `[memory] ${c.req.raw.method} ${new URL(c.req.raw.url).pathname} failed: ${String(error)}`,
    );

    return c.json({ error: "internal error", code: "ERROR" }, 500);
  }
};

const handleListMemory = async (
  c: HttpRouteContext,
  ctx: PluginRuntimeContext,
): Promise<Response> => {
  const principal = parsePrincipalHeader(c.req.header("x-principal"));

  if (principal === null) {
    return c.json({ error: "missing or invalid principal" }, 401);
  }

  return withMemoryErrorHandling(c, ctx, async () => {
    const streamId = c.req.query("streamId");
    const promotedOnly = c.req.query("promoted") === "true";

    if (streamId !== undefined && streamId.length > 0) {
      await ctx.service.assertCanReadStream(principal, streamId);

      const allUnits = await listMemoriesOfStream(ctx.db, principal.orgId, streamId);
      const units = promotedOnly ? allUnits.filter((u) => u.promoted) : allUnits;

      return c.json({ units });
    }

    if (!promotedOnly) {
      return c.json(
        { error: "either streamId or promoted=true is required", code: "VALIDATION" },
        400,
      );
    }

    await assertActorInOrg(ctx, principal);

    const units = await listPromotedMemories(ctx.db, principal.orgId);

    return c.json({ units });
  });
};

const HighlightRowSchema = Schema.Struct({
  id: Schema.String,
  highlights: Schema.String.pipe(Schema.Array, Schema.fromJsonString),
});

const loadHighlights = async (
  ctx: PluginRuntimeContext,
  query: string,
  memoryIds: readonly string[],
): Promise<ReadonlyMap<string, readonly string[]>> => {
  const { rows } = await ctx.db.query(
    `SELECT d.id, ${highlights("canonical_text")} AS highlights
       FROM memory_units d, (SELECT ${ANY_WORD} AS terms) q
      WHERE d.id IN (SELECT jsonb_array_elements_text(CAST(? AS JSONB)))`,
    [query, JSON.stringify(memoryIds)],
  );

  return new Map(
    decodeSqlRows(HighlightRowSchema, rows, "memory_units").map((row) => [row.id, row.highlights]),
  );
};

/** Loads what an index ranked, without what is gone, out of date, or may not be read. */
const loadHits = async (
  ctx: PluginRuntimeContext,
  principal: Principal,
  query: string,
  ranked: readonly RankedDocument[],
) => {
  const ids = ranked.map((document) => document.documentId);
  const readable = createStreamReader(ctx, principal);

  const [units, around] = await Promise.all([
    loadMemories(ctx.db, ids),
    loadHighlights(ctx, query, ids),
  ]);

  const found = new Map(units.map((unit) => [unit.id, unit]));

  const hits = await Promise.all(
    ranked.map(async ({ documentId, score }) => {
      const unit = found.get(documentId);
      const highlighted = around.get(documentId);

      if (unit === undefined || highlighted === undefined || unit.orgId !== principal.orgId) {
        return [];
      }

      return unit.promoted || (await readable(unit.sourceStreamId, unit.sourceStreamType))
        ? [{ unit, score: Number(score.toFixed(6)), highlights: highlighted }]
        : [];
    }),
  );

  return hits.flat();
};

const readableMemories = (principal: Principal, streamId: string): Condition => {
  const streams = readableStreams(principal);
  const readable = `${MEMORY_UNITS.current} AND d.org_id = ? AND (d.promoted = 1 OR d.source_stream_id IN (${streams.sql}))`;
  const params = [principal.orgId, ...streams.params];

  return streamId.length === 0
    ? { sql: readable, params }
    : { sql: `${readable} AND d.source_stream_id = ?`, params: [...params, streamId] };
};

const handleSearchMemory = async (
  c: HttpRouteContext,
  ctx: PluginRuntimeContext,
  index: SearchIndex,
): Promise<Response> => {
  const principal = parsePrincipalHeader(c.req.header("x-principal"));

  if (principal === null) {
    return c.json({ error: "missing or invalid principal" }, 401);
  }

  return withMemoryErrorHandling(c, ctx, async () => {
    // Postgres takes no text with a NUL.
    const q = (c.req.query("q") ?? "").replaceAll("\0", " ").trim();

    if (q.length === 0) {
      return c.json({ error: "q is required", code: "VALIDATION" }, 400);
    }

    await assertActorInOrg(ctx, principal);

    const limit = clampLimit(c.req.query("limit"));

    const { degraded, documents } = await index.search({
      query: q,
      where: readableMemories(principal, c.req.query("streamId") ?? ""),
      limit,
    });

    const hits = await loadHits(ctx, principal, q, documents);

    // An index may return more than it was asked for.
    return c.json({ query: q, hits: hits.slice(0, limit), degraded });
  });
};

const handleGetMemory = async (
  c: HttpRouteContext,
  ctx: PluginRuntimeContext,
): Promise<Response> => {
  const principal = parsePrincipalHeader(c.req.header("x-principal"));

  if (principal === null) {
    return c.json({ error: "missing or invalid principal" }, 401);
  }

  return withMemoryErrorHandling(c, ctx, async () => {
    const memoryId = c.req.param("memoryId");
    const unit = await loadMemoryById(ctx.db, principal.orgId, memoryId);

    if (unit === null) {
      return c.json({ error: "not found", code: "NOT_FOUND" }, 404);
    }

    await (unit.promoted
      ? assertActorInOrg(ctx, principal)
      : ctx.service.assertCanReadStream(principal, unit.sourceStreamId, unit.sourceStreamType));

    return c.json({ unit });
  });
};

const handlePromoteMemory = async (
  c: HttpRouteContext,
  ctx: PluginRuntimeContext,
): Promise<Response> => {
  const principal = parsePrincipalHeader(c.req.header("x-principal"));

  if (principal === null) {
    return c.json({ error: "missing or invalid principal" }, 401);
  }

  return withMemoryErrorHandling(c, ctx, async () => {
    await assertActorInOrg(ctx, principal);

    const memoryId = c.req.param("memoryId");
    const unit = await loadMemoryById(ctx.db, principal.orgId, memoryId);

    if (unit === null) {
      return c.json({ error: "not found", code: "NOT_FOUND" }, 404);
    }

    if (unit.promoted) {
      return c.json({ unit });
    }

    const rawBodyText = await c.req.text();
    const bodyText = rawBodyText.trim();

    const decoded =
      bodyText.length === 0
        ? Result.succeed({ summary: undefined })
        : Schema.decodeResult(Schema.fromJsonString(PromoteBodySchema))(bodyText);

    if (Result.isFailure(decoded)) {
      throw new ValidationError(formatSchemaError(decoded.failure));
    }

    await ctx.service.recordMemoryPromotion(principal, {
      memoryId,
      sourceStreamId: unit.sourceStreamId,
      sourceStreamType: unit.sourceStreamType,
      sources: await loadSources(ctx.db, memoryId),
      summary: decoded.success.summary,
    });

    const updated = await loadMemoryById(ctx.db, principal.orgId, memoryId);

    // One of its messages may have been redacted meanwhile.
    return updated === null
      ? c.json({ error: "not found", code: "NOT_FOUND" }, 404)
      : c.json({ unit: updated });
  });
};

export const registerMemoryRoutes = (ctx: PluginRuntimeContext, index: SearchIndex): void => {
  ctx.app.get("/v1/memory", async (c) => handleListMemory(c, ctx));
  ctx.app.get("/v1/memory/search", async (c) => handleSearchMemory(c, ctx, index));
  ctx.app.get("/v1/memory/:memoryId", async (c) => handleGetMemory(c, ctx));
  ctx.app.post("/v1/memory/:memoryId/promote", async (c) => handlePromoteMemory(c, ctx));
};
