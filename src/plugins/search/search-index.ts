import type { SqlDatabase, SqlValue } from "../../db.js";
import type { PluginLogger } from "../../plugins.js";

export type SearchRequest = {
  readonly query: string;
  /**
   * A condition on the table, named `d`, that holds for what the principal may read and asked
   * for. Rank only documents it holds for. The plugin checks each hit again.
   */
  readonly where: { readonly sql: string; readonly params: readonly SqlValue[] };
  readonly limit: number;
};

export type RankedDocument = {
  readonly documentId: string;
  /** Higher is better. Comparable within one response only. */
  readonly score: number;
};

export type RankedDocuments = {
  /** Best first. */
  readonly documents: readonly RankedDocument[];
  /** A way of searching failed, such as by meaning, and these are the results of the others. */
  readonly degraded: boolean;
};

/** What is searched. Search has a table of documents, and memory one of memories. */
export type SearchTable = {
  /** A table with the columns `id`, `search_text`, `body_hash` and `updated_at`. */
  readonly name: string;
  /** Its column with the text. */
  readonly body: string;
  /** A condition for the rows to search by meaning too. */
  readonly embedded: string;
  /** A condition for the rows `d` that still say what their source says. The searches have it too. */
  readonly current: string;
  /** A condition for the rows to find by a part of their `title` too. */
  readonly named?: string;
};

/** Ranks the rows of a table that a plugin keeps up to date. */
export type SearchIndex = {
  readonly search: (request: SearchRequest) => Promise<RankedDocuments>;
  /** Called after documents were written. Doesn't wait for the work that starts. */
  readonly documentsChanged: () => void;
  /** Resolves once the work that `documentsChanged` started is done. For tests and scripts. */
  readonly settled?: () => Promise<void>;
  /** Called when the server stops, before the database closes. */
  readonly dispose: () => Promise<void>;
};

export type SearchIndexFactory = (ctx: {
  readonly db: SqlDatabase;
  readonly logger: PluginLogger;
  readonly table: SearchTable;
}) => Promise<SearchIndex>;
