import { Result, Schema } from "effect";
import { formatSchemaError } from "../../core/schemas.js";
import type { HttpRouteContext } from "../../http/app.js";
import { parsePrincipalHeader } from "../../http/helpers.js";
import type { PluginRuntimeContext } from "../../plugins.js";
import { NotFoundError, PermissionError } from "../../types.js";
import type { Principal } from "../../types.js";
import { decodeSqlRows } from "../sql-decode.js";
import { ANY_WORD, currentDocuments, readableBy } from "./documents.js";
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

const canReadStream = async (
  ctx: PluginRuntimeContext,
  principal: Principal,
  streamId: string,
  streamType: "channel" | "thread",
): Promise<boolean> => {
  try {
    await ctx.service.assertCanReadStream(principal, streamId, streamType);

    return true;
  } catch (error) {
    if (error instanceof PermissionError || error instanceof NotFoundError) {
      return false;
    }

    throw error;
  }
};

/** Postgres takes no text with a NUL. */
const queryText = (c: HttpRouteContext): string =>
  (c.req.query("q") ?? "").replaceAll("\0", " ");

const parseActorTypeParam = (
  raw: string | undefined,
): "human" | "agent" | "app" | undefined =>
  raw === "human" || raw === "agent" || raw === "app" ? raw : undefined;

/** The text around the words of the query, up to three pieces. Empty if it has none of them. */
const HIGHLIGHTS = `CASE WHEN d.search_text @@ q.terms THEN
  to_json(string_to_array(
    ts_headline('english', left(d.body, 200000), q.terms,
      'StartSel="", StopSel="", MaxFragments=3, MaxWords=16, MinWords=6, FragmentDelimiter=' || chr(30)),
    chr(30)))
  ELSE '[]' END`;

type Ranked = {
  readonly query: string;
  readonly ranked: readonly RankedDocument[];
  /** The condition of `currentDocuments`. */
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
            CAST(${HIGHLIGHTS} AS TEXT) AS highlights
       FROM search_documents d, (SELECT ${ANY_WORD} AS terms) q
      WHERE d.org_id = ? AND d.id IN (SELECT jsonb_array_elements_text(CAST(? AS JSONB)))
        AND ${current}`,
    [query, principal.orgId, JSON.stringify(ranked.map((document) => document.documentId))],
  );

  const found = new Map(
    decodeSqlRows(SearchDocumentRowSchema, rows, "search_documents").map((row) => [row.id, row]),
  );

  const streams = new Map<string, Promise<boolean>>();

  /** Asks once per stream. */
  const canRead = async (row: SearchDocumentRow): Promise<boolean> => {
    if (row.source_stream_id === null || row.source_stream_type === null || row.promoted === 1) {
      return true;
    }

    const answer =
      streams.get(row.source_stream_id) ??
      canReadStream(ctx, principal, row.source_stream_id, row.source_stream_type);

    streams.set(row.source_stream_id, answer);

    return answer;
  };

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

export const registerSearchRoutes = async (
  ctx: PluginRuntimeContext,
  index: SearchIndex,
): Promise<void> => {
  const current = await currentDocuments(ctx.db);

  ctx.app.get("/v1/search", async (c) => handleSearchRoute(c, ctx, index, current));
  ctx.app.get("/v1/search/suggest", async (c) => handleSuggestRoute(c, ctx, current));
};
