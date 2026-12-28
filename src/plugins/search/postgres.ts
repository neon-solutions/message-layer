import type { Embedder } from "./embeddings.js";
import type { SearchIndexFactory } from "./search-index.js";
import { CANDIDATES, createSqlSearchIndex } from "./sql-index.js";

/**
 * BM25 with two changes. How often a word occurs counts as in `ts_rank`, which is the frequency
 * that Postgres can compute quickly. How rare a word is and how long documents are comes from the
 * documents that match and may be read, so a score says nothing about the others.
 */
const rankByWords = (table: string): string => `
   WITH words AS MATERIALIZED (
     SELECT word, CAST('''' || replace(replace(word, '\\', '\\\\'), '''', '''''') || '''' AS tsquery) AS term
       FROM unnest(tsvector_to_array(to_tsvector('english', ?))) AS word
   ), found AS MATERIALIZED (
     SELECT d.id, w.word, ts_rank(d.search_text, w.term) AS frequency, length(d.search_text) AS length
       FROM words w JOIN ${table} d ON d.search_text @@ w.term
      WHERE $where
   ), documents AS (
     SELECT COUNT(*) AS count, AVG(length) AS length FROM (SELECT DISTINCT id, length FROM found) f
   ), rarity AS MATERIALIZED (
     SELECT f.word, ln(1 + (n.count - COUNT(*) + 0.5) / (COUNT(*) + 0.5)) AS weight
       FROM found f, documents n GROUP BY f.word, n.count
   )
   SELECT f.id, -SUM(f.frequency * r.weight / (0.25 + 0.75 * f.length / n.length)) AS score
     FROM found f JOIN rarity r ON r.word = f.word CROSS JOIN documents n
    GROUP BY f.id ORDER BY score, f.id LIMIT ${CANDIDATES}`;

/**
 * Postgres full-text search, on any Postgres and on PGlite. With an `embedder` it also searches by
 * meaning, which needs pgvector 0.8 or later.
 */
export const postgresSearch =
  (options: { readonly embedder?: Embedder } = {}): SearchIndexFactory =>
  async (ctx) =>
    createSqlSearchIndex(
      ctx,
      {
        keyword: {
          index: { name: `idx_${ctx.table.name}_text`, definition: "gin (search_text)" },
          matches: rankByWords(ctx.table.name),
        },
        vector: {
          extension: "vector",
          index: {
            name: `idx_${ctx.table.name}_embedding`,
            definition: "hnsw (embedding vector_cosine_ops)",
          },
          // Without it, a filter leaves only what is among the nearest `hnsw.ef_search` rows.
          setting: "hnsw.iterative_scan = strict_order",
        },
        rebuildAsDataGrows: false,
      },
      options.embedder,
    );
