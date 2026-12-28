import { Result, Schema } from "effect";
import { formatSchemaError } from "../../core/schemas.js";
import type { HttpRouteContext } from "../../http/app.js";
import { parsePrincipalHeader } from "../../http/helpers.js";
import type { PluginRuntimeContext } from "../../plugins.js";
import type { Principal } from "../../types.js";
import { createStreamReader } from "../readable-streams.js";
import { decodeSqlRows } from "../sql-decode.js";
import { readableBy } from "./documents.js";
import {
  SearchDocumentRowSchema,
  SearchQuerySchema,
  SuggestQuerySchema,
  SuggestionRowSchema,
  isSearchEntityType,
  parseCsv,
  rowToHit,
} from "./schemas.js";
import type { SearchDocumentRow, SearchHit, SearchSuggestion } from "./schemas.js";
import type { RankedDocument, SearchIndex } from "./search-index.js";
import { ANY_WORD, highlights } from "./text.js";

const assertActorInOrg = async (
  ctx: PluginRuntimeContext,
  principal: Principal,
): Promise<boolean> => {
  const row = await ctx.service.db.query(
    "SELECT 1 FROM actors WHERE id=? AND org_id=? LIMIT 1",
    [principal.actorId, principal.orgId],
  );

  return row.rows.length > 0;
};

/** Postgres takes no text with a NUL. */
const queryText = (c: HttpRouteContext): string =>
  (c.req.query("q") ?? "").replaceAll("\0", " ");

const parseActorTypeParam = (
  raw: string | undefined,
): "human" | "agent" | "app" | undefined =>
  raw === "human" || raw === "agent" || raw === "app" ? raw : undefined;

type Ranked = {
  readonly query: string;
  readonly ranked: readonly RankedDocument[];
  /** The condition of the table. */
  readonly current: string;
};

/** Loads what an index ranked, without what is gone, out of date, or may not be read. */
const loadHits = async (
  ctx: PluginRuntimeContext,
  principal: Principal,
  { query, ranked, current }: Ranked,
): Promise<SearchHit[]> => {
  const { rows } = await ctx.db.query(
    `SELECT d.id, d.entity_type, d.entity_id, d.source_stream_id, d.source_stream_type,
            d.source_visibility, d.promoted, d.title, d.actor_type, d.metadata_json, d.updated_at,
            CASE WHEN length(d.body) > 160 THEN left(d.body, 157) || '…' ELSE d.body END AS snippet,
            ${highlights("body")} AS highlights
       FROM search_documents d, (SELECT ${ANY_WORD} AS terms) q
      WHERE d.org_id = ? AND d.id IN (SELECT jsonb_array_elements_text(CAST(? AS JSONB)))
        AND ${current}`,
    [query, principal.orgId, JSON.stringify(ranked.map((document) => document.documentId))],
  );

  const found = new Map(
    decodeSqlRows(SearchDocumentRowSchema, rows, "search_documents").map((row) => [row.id, row]),
  );

  const readable = createStreamReader(ctx, principal);

  const canRead = async (row: SearchDocumentRow): Promise<boolean> =>
    row.source_stream_id === null || row.source_stream_type === null || row.promoted === 1
      ? true
      : readable(row.source_stream_id, row.source_stream_type);

  const hits = await Promise.all(
    ranked.map(async ({ documentId, score }) => {
      const row = found.get(documentId);

      return row !== undefined && (await canRead(row)) ? [rowToHit(row, score)] : [];
    }),
  );

  return hits.flat();
};

const handleSearchRoute = async (
  c: HttpRouteContext,
  ctx: PluginRuntimeContext,
  index: SearchIndex,
  current: string,
): Promise<Response> => {
  const principal = parsePrincipalHeader(c.req.header("x-principal"));

  if (principal === null) {
    return c.json({ error: "missing or invalid principal" }, 401);
  }

  const limitRaw = c.req.query("limit");
  const streamIdRaw = c.req.query("streamId");

  const decoded = Schema.decodeResult(SearchQuerySchema)({
    q: queryText(c),
    entityTypes: parseCsv(c.req.query("entityTypes"))?.filter((v) => isSearchEntityType(v)),
    streamId: streamIdRaw !== undefined && streamIdRaw.length > 0 ? streamIdRaw : undefined,
    actorType: parseActorTypeParam(c.req.query("actorType")),
    limit: limitRaw !== undefined && limitRaw.length > 0 ? Number(limitRaw) : undefined,
  });

  if (Result.isFailure(decoded)) {
    return c.json({ error: formatSchemaError(decoded.failure), code: "VALIDATION" }, 400);
  }

  if (!(await assertActorInOrg(ctx, principal))) {
    return c.json({ error: "actor is not in org", code: "PERMISSION_DENIED" }, 403);
  }

  const parsed = decoded.success;
  const limit = parsed.limit ?? 20;

  const { sql, params } = readableBy(principal, parsed);

  const { degraded, documents } = await index.search({
    query: parsed.q,
    where: { sql: `${sql} AND ${current}`, params },
    limit,
  });

  const hits = await loadHits(ctx, principal, { query: parsed.q, ranked: documents, current });

  // An index may return more than it was asked for.
  return c.json({ query: parsed.q, hits: hits.slice(0, limit), degraded });
};

const handleSuggestRoute = async (
  c: HttpRouteContext,
  ctx: PluginRuntimeContext,
  current: string,
): Promise<Response> => {
  const principal = parsePrincipalHeader(c.req.header("x-principal"));

  if (principal === null) {
    return c.json({ error: "missing or invalid principal" }, 401);
  }

  const limitRaw = c.req.query("limit");

  const decoded = Schema.decodeResult(SuggestQuerySchema)({
    q: queryText(c),
    limit: limitRaw !== undefined && limitRaw.length > 0 ? Number(limitRaw) : undefined,
  });

  if (Result.isFailure(decoded)) {
    return c.json({ error: formatSchemaError(decoded.failure), code: "VALIDATION" }, 400);
  }

  if (!(await assertActorInOrg(ctx, principal))) {
    return c.json({ error: "actor is not in org", code: "PERMISSION_DENIED" }, 403);
  }

  const { limit, q } = decoded.success;
  const { sql, params } = readableBy(principal, { entityTypes: ["actor", "channel", "thread"] });

  const { rows } = await ctx.db.query(
    `SELECT d.entity_type, d.entity_id, d.title, d.actor_type
       FROM search_documents d, (SELECT lower(?) AS typed) q
      WHERE strpos(lower(d.title), q.typed) > 0 AND ${sql} AND ${current}
      ORDER BY strpos(lower(d.title), q.typed) = 1 DESC, d.entity_type = 'thread', length(d.title), d.id
      LIMIT ?`,
    [q, ...params, limit ?? 8],
  );

  const suggestions = decodeSqlRows(SuggestionRowSchema, rows, "search_documents").map(
    (row): SearchSuggestion => ({
      entityType: row.entity_type,
      entityId: row.entity_id,
      label: row.title,
      actorType: row.actor_type,
    }),
  );

  return c.json({ query: q, suggestions });
};

export const registerSearchRoutes = (
  ctx: PluginRuntimeContext,
  index: SearchIndex,
  current: string,
): void => {
  ctx.app.get("/v1/search", async (c) => handleSearchRoute(c, ctx, index, current));
  ctx.app.get("/v1/search/suggest", async (c) => handleSuggestRoute(c, ctx, current));
};
