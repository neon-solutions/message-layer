import { Schema } from "effect";
import type { DbClient, SqlDatabase, SqlValue } from "../../db.js";
import type { PluginLogger } from "../../plugins.js";
import { createRetry } from "../retry.js";
import { decodeSqlRows } from "../sql-decode.js";
import type { Embedder } from "./embeddings.js";
import type {
  RankedDocument,
  RankedDocuments,
  SearchIndex,
  SearchIndexFactory,
  SearchRequest,
  SearchTable,
} from "./search-index.js";
import { embedPending, embedTexts, sameVectors, setUpVectors, vectorsFrom } from "./vectors.js";

type IndexDefinition = { readonly name: string; readonly definition: string };

/** What differs between the search engines that run inside Postgres. */
export type SearchDialect = {
  readonly keyword: {
    readonly extension?: string;
    readonly index: IndexDefinition;
    /**
     * Selects `id` and `score`, lower is better, of the best rows `d`. The query is its one
     * parameter, and `$where` is where the condition of the search goes, after that parameter.
     */
    readonly matches: string;
  };
  readonly vector: {
    readonly extension: string;
    readonly index: IndexDefinition;
    /** Set in the transaction of each search. */
    readonly setting: string;
  };
  /** Its indexes keep the statistics of when they were built, so they are rebuilt as data grows. */
  readonly rebuildAsDataGrows: boolean;
};

/** How many documents each way of searching puts forward, at least as many as a request can ask for. */
export const CANDIDATES = 120;

/** Reciprocal rank fusion, with the constant of the paper: Cormack et al., SIGIR 2009. */
const RRF_K = 60;

/** Someone waits for the results, and keyword search has some without the query's vector. */
const QUERY_TIMEOUT_MS = 3000;

const decodeCount = Schema.decodeUnknownPromise(
  Schema.Tuple([Schema.Struct({ count: Schema.Int })]),
);

const RankedRowSchema = Schema.Struct({ id: Schema.String, score: Schema.Finite });

type Growth = { readonly count: number; readonly signal: AbortSignal };

type Indexed = {
  readonly db: SqlDatabase;
  readonly table: SearchTable;
  readonly dialect: SearchDialect;
  readonly withVectors: boolean;
};

const buildIndex = async (
  { db, dialect, table }: Indexed,
  { definition, name }: IndexDefinition,
  { count, signal }: Growth,
): Promise<void> => {
  signal.throwIfAborted();

  const existing = await db.query("SELECT 1 WHERE to_regclass(?) IS NOT NULL", [name]);

  await db.tx(async (tx) => {
    // Two servers that create an index at once would fail. This also waits for writes, as creating does.
    await tx.query(`LOCK TABLE ${table.name} IN SHARE ROW EXCLUSIVE MODE`);
    await tx.query(`CREATE INDEX IF NOT EXISTS ${name} ON ${table.name} USING ${definition}`);
  });

  // The one instance whose update finds the old count does the rebuild.
  const claimed = await db.query(
    `INSERT INTO search_index_state(key, value) VALUES (?, ?)
     ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value
      WHERE CAST(search_index_state.value AS INTEGER) * 2 < CAST(EXCLUDED.value AS INTEGER)
     RETURNING key`,
    [name, String(count)],
  );

  if (dialect.rebuildAsDataGrows && existing.rows.length > 0 && claimed.rows.length > 0) {
    try {
      signal.throwIfAborted();
      await db.query(`REINDEX INDEX CONCURRENTLY ${name}`);
    } catch (error) {
      await db.query("UPDATE search_index_state SET value = '0' WHERE key = ?", [name]);

      throw error;
    }
  }
};

const buildIndexes = async (indexed: Indexed, signal: AbortSignal): Promise<number> => {
  const { db, dialect, table, withVectors } = indexed;

  const { rows } = await db.query(
    `SELECT CAST(COUNT(*) AS INTEGER) AS count FROM ${table.name}`,
  );

  const [{ count }] = await decodeCount(rows);

  // One after the other: two concurrent rebuilds on one table wait for each other.
  await buildIndex(indexed, dialect.keyword.index, { count, signal });

  if (withVectors) {
    await buildIndex(indexed, dialect.vector.index, { count, signal });
  }

  return count;
};

const rank = (name: string, matches: string): string =>
  `${name} AS (SELECT id, RANK() OVER (ORDER BY score) AS rank FROM (${matches}) matches)`;

type Statement = { readonly sql: string; readonly params: readonly SqlValue[] };

const buildSearch = (
  table: SearchTable,
  dialect: SearchDialect,
  { query, where, limit }: SearchRequest,
  meaning: { readonly vector: readonly number[]; readonly from: string } | null,
): Statement => {
  const lists = [
    { name: "keyword", sql: dialect.keyword.matches.replace("$where", () => where.sql), params: [query, ...where.params] },
  ];

  if (table.named !== undefined) {
    lists.push({
      name: "names",
      sql: `SELECT d.id, length(d.title) AS score FROM ${table.name} d
             WHERE ${table.named} AND strpos(lower(d.title), lower(?)) > 0
               AND ${where.sql} ORDER BY score, d.id LIMIT ${CANDIDATES}`,
      params: [query, ...where.params],
    });
  }

  if (meaning !== null) {
    lists.push({
      name: "meaning",
      sql: `SELECT d.id, d.embedding <=> CAST(? AS vector) AS score FROM ${table.name} d
             WHERE d.embedding IS NOT NULL AND ${sameVectors(table)} AND ${where.sql}
             ORDER BY score LIMIT ${CANDIDATES}`,
      params: [JSON.stringify(meaning.vector), meaning.from, ...where.params],
    });
  }

  return {
    sql: `WITH ${lists.map((list) => rank(list.name, list.sql)).join(",\n")}
      SELECT r.id, CAST(SUM(1.0 / (${RRF_K} + r.rank)) AS DOUBLE PRECISION) AS score
        FROM (${lists.map((list) => `SELECT id, rank FROM ${list.name}`).join(" UNION ALL ")}) r
        JOIN ${table.name} d ON d.id = r.id
       GROUP BY r.id, d.updated_at ORDER BY score DESC, d.updated_at DESC, r.id LIMIT ?`,
    params: [...lists.flatMap((list) => list.params), limit],
  };
};

const runSearch = async (
  db: DbClient,
  search: Statement,
): Promise<RankedDocument[]> => {
  const { rows } = await db.query(search.sql, search.params);

  return decodeSqlRows(RankedRowSchema, rows, "ranked documents").map((row) => ({
    documentId: row.id,
    score: row.score,
  }));
};

const embedQuery = async (
  embedder: Embedder | undefined,
  query: string,
  logger: PluginLogger,
): Promise<readonly number[] | null> => {
  if (embedder === undefined) {
    return null;
  }

  try {
    const vectors = await embedTexts(
      embedder,
      [query],
      "query",
      AbortSignal.timeout(QUERY_TIMEOUT_MS),
    );

    return vectors.flat();
  } catch (error) {
    logger(`[search] searched by keyword only, the query has no vector: ${String(error)}`);

    return null;
  }
};

type Searched = {
  readonly db: SqlDatabase;
  readonly dialect: SearchDialect;
  readonly embedder: Embedder | undefined;
  readonly logger: PluginLogger;
  readonly table: SearchTable;
};

const searchWith = async (
  request: SearchRequest,
  { db, dialect, embedder, logger, table }: Searched,
): Promise<RankedDocuments> => {
  const vector = await embedQuery(embedder, request.query, logger);

  if (embedder === undefined || vector === null) {
    const search = buildSearch(table, dialect, request, null);

    return { documents: await runSearch(db, search), degraded: embedder !== undefined };
  }

  const search = buildSearch(table, dialect, request, { vector, from: vectorsFrom(embedder) });

  const documents = await db.tx(async (tx) => {
    await tx.query(`SET LOCAL ${dialect.vector.setting}`);

    return runSearch(tx, search);
  });

  return { documents, degraded: false };
};

export const createSqlSearchIndex = async (
  { db, logger, table }: Parameters<SearchIndexFactory>[0],
  dialect: SearchDialect,
  embedder: Embedder | undefined,
): Promise<SearchIndex> => {
  await db.query("CREATE TABLE IF NOT EXISTS search_index_state (key TEXT PRIMARY KEY, value TEXT NOT NULL)");

  if (dialect.keyword.extension !== undefined) {
    await db.query(`CREATE EXTENSION IF NOT EXISTS ${dialect.keyword.extension} CASCADE`);
  }

  if (embedder !== undefined) {
    await setUpVectors(db, table, dialect.vector.extension, embedder);
  }

  const stopped = new AbortController();
  const indexed = { db, dialect, table, withVectors: embedder !== undefined };
  let count = await buildIndexes(indexed, stopped.signal);
  let changes = 0;
  let running: Promise<void> | undefined = undefined;
  let changed = false;
  const retry = createRetry();

  const catchUp = async (): Promise<void> => {
    changed = false;

    const [embedding] = await Promise.allSettled([
      embedder === undefined ? undefined : embedPending({ db, embedder, logger, table }, stopped.signal),
    ]);

    stopped.signal.throwIfAborted();

    // Also without vectors: keyword search is what is left while the provider is down.
    // Counting reads the whole table, so it waits until a tenth of it may be new.
    if (dialect.rebuildAsDataGrows && changes * 10 >= count) {
      const counted = changes;

      count = await buildIndexes(indexed, stopped.signal);
      changes -= counted;
    }

    if (embedding.status === "rejected") {
      throw embedding.reason;
    }
  };

  const run = async (): Promise<void> => {
    try {
      await catchUp();
      retry.succeeded();
    } catch (error) {
      if (stopped.signal.aborted) {
        return;
      }

      logger(`[search] indexing failed, trying again in ${retry.later(start)} s: ${String(error)}`);
    } finally {
      running = undefined;

      if (changed) {
        start();
      }
    }
  };

  const start = (): void => {
    changed = true;

    if (!retry.waiting() && !stopped.signal.aborted) {
      running ??= run();
    }
  };

  const settled = async (): Promise<void> => {
    if (running !== undefined) {
      await running;
      await settled();
    }
  };

  return {
    search: async (request) => searchWith(request, { db, dialect, embedder, logger, table }),
    documentsChanged() {
      changes += 1;
      start();
    },
    settled,
    async dispose() {
      stopped.abort();
      await running;
      retry.stop();
    },
  };
};
