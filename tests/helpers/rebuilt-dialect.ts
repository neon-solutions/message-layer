import type { SearchDialect } from "../../src/plugins/search/sql-index.js";

/** Rebuilds its index as data grows, like Lakebase search, on any Postgres. */
export const rebuiltDialect: SearchDialect = {
  keyword: {
    index: { name: "idx_search_documents_text", definition: "gin (search_text)" },
    matches: `SELECT d.id, 1 AS score FROM search_documents d
               WHERE d.search_text @@ plainto_tsquery('english', ?) AND $where`,
  },
  vector: {
    extension: "vector",
    index: { name: "unused", definition: "unused" },
    setting: "unused",
  },
  rebuildAsDataGrows: true,
};
