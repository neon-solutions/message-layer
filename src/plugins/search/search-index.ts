import type { SqlDatabase, SqlValue } from "../../db.js";
import type { PluginLogger } from "../../plugins.js";

export type SearchRequest = {
  readonly query: string;
  /**
   * A condition on `search_documents d` that holds for what the principal may read and asked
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

/** Ranks the rows of `search_documents`, which the search plugin keeps up to date. */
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
}) => Promise<SearchIndex>;
