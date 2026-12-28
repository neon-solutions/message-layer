import type { Embedder } from "./embeddings.js";
import type { SearchIndexFactory } from "./search-index.js";
import { CANDIDATES, createSqlSearchIndex } from "./sql-index.js";

/**
 * Lakebase Search on Neon and Databricks Lakebase, Postgres 16 or later: BM25 keyword search with
 * `lakebase_text`, and with an `embedder` also search by meaning with `lakebase_vector`.
 */
export const lakebaseSearch =
  (options: { readonly embedder?: Embedder } = {}): SearchIndexFactory =>
  async (ctx) =>
    createSqlSearchIndex(
      ctx,
      {
        keyword: {
          extension: "lakebase_text",
          index: {
            name: `idx_${ctx.table.name}_bm25`,
            definition: "lakebase_bm25 (search_text) WITH (prefilter = true)",
          },
          matches: `
             SELECT id, score FROM (
               SELECT d.id, d.search_text <@> to_bm25query(to_tsvector('english', ?), 'idx_${ctx.table.name}_bm25') AS score
                 FROM ${ctx.table.name} d WHERE $where
             ) scored WHERE score < 0 ORDER BY score LIMIT ${CANDIDATES}`,
        },
        vector: {
          extension: "lakebase_vector",
          index: {
            name: `idx_${ctx.table.name}_ann`,
            definition: "lakebase_ann (embedding vector_cosine_ops)",
          },
          setting: "lakebase_ann.prefilter = on",
        },
        rebuildAsDataGrows: true,
      },
      options.embedder,
    );
