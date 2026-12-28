import type { ServerPlugin } from "../plugins.js";
import { registerMemoryIndexProvider } from "./memory.js";
import {
  searchDocuments,
  SEARCH_SCHEMA,
  deleteMemories,
  indexEverything,
  indexMemories,
} from "./search/documents.js";
import { indexEvent } from "./search/indexer.js";
import { postgresSearch } from "./search/postgres.js";
import { registerSearchRoutes } from "./search/routes.js";
import type { SearchIndex, SearchIndexFactory } from "./search/search-index.js";
import { createWriteQueue } from "./write-queue.js";
import type { WriteQueue } from "./write-queue.js";

export { EmbeddingRejectedError, openAiEmbedder } from "./search/embeddings.js";

export { lakebaseSearch } from "./search/lakebase.js";

export { postgresSearch } from "./search/postgres.js";

export type { Embedder, EmbeddingInput, OpenAiEmbedderOptions } from "./search/embeddings.js";

export type { SearchEntityType, SearchHit, SearchSuggestion } from "./search/schemas.js";

export type {
  RankedDocument,
  RankedDocuments,
  SearchIndex,
  SearchIndexFactory,
  SearchRequest,
  SearchTable,
} from "./search/search-index.js";

export type SearchPluginOptions = {
  /** What finds and ranks. Default: `postgresSearch()`, keyword search on any Postgres. */
  readonly index?: SearchIndexFactory;
};

export const searchPlugin = (options: SearchPluginOptions = {}): ServerPlugin => {
  const createIndex = options.index ?? postgresSearch();
  const stopListening: (() => void)[] = [];
  let writes: WriteQueue | undefined = undefined;
  let index: SearchIndex | undefined = undefined;

  return {
    name: "search",
    schemaSql: { name: "search", sql: SEARCH_SCHEMA },

    async setup(ctx) {
      await indexEverything(ctx.db);

      const table = await searchDocuments(ctx.db);
      const ready = await createIndex({ db: ctx.db, logger: ctx.logger, table });
      const queue = createWriteQueue("search", ctx.logger);

      index = ready;
      writes = queue;
      registerSearchRoutes(ctx, ready, table.current);
      ready.documentsChanged();

      const enqueue = async (write: () => Promise<void>): Promise<void> =>
        queue.enqueue(async () => {
          await write();
          ready.documentsChanged();
        });

      stopListening.push(
        ctx.bus.subscribe(async (event) => enqueue(async () => indexEvent(ctx.db, event))),
        registerMemoryIndexProvider(async (event) =>
          enqueue(async () =>
            event.kind === "delete"
              ? deleteMemories(ctx.db, event.memoryIds)
              : indexMemories(ctx.db, { id: event.unit.id }),
          ),
        ),
      );
    },

    async dispose() {
      for (const stop of stopListening) {
        stop();
      }

      await writes?.stop();
      await index?.dispose();
    },
  };
};
