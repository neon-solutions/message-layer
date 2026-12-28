import type { ServerPlugin } from "../plugins.js";
import { registerMemoryIndexProvider } from "./memory.js";
import { SEARCH_SCHEMA, indexEverything, indexMemories } from "./search/documents.js";
import { indexEvent } from "./search/indexer.js";
import { postgresSearch } from "./search/postgres.js";
import { registerSearchRoutes } from "./search/routes.js";
import type { SearchIndex, SearchIndexFactory } from "./search/search-index.js";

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
} from "./search/search-index.js";

export type SearchPluginOptions = {
  /** What finds and ranks. Default: `postgresSearch()`, keyword search on any Postgres. */
  readonly index?: SearchIndexFactory;
};

export const searchPlugin = (options: SearchPluginOptions = {}): ServerPlugin => {
  const createIndex = options.index ?? postgresSearch();
  const stopListening: (() => void)[] = [];
  let queue: Promise<void> = Promise.resolve();
  let index: SearchIndex | undefined = undefined;

  return {
    name: "search",
    schemaSql: { name: "search", sql: SEARCH_SCHEMA },

    async setup(ctx) {
      await indexEverything(ctx.db);

      const ready = await createIndex({ db: ctx.db, logger: ctx.logger });

      index = ready;
      registerSearchRoutes(ctx, ready);
      ready.documentsChanged();

      /** One at a time, in the order of the events. */
      const enqueue = async (write: () => Promise<void>): Promise<void> => {
        const next = queue.then(write);

        // Keep the chain advancing even if a previous write failed.
        queue = next.catch(() => undefined);
        await next;
        ready.documentsChanged();
      };

      stopListening.push(
        ctx.bus.subscribe(async (event) => enqueue(async () => indexEvent(ctx.db, event))),
        registerMemoryIndexProvider(async (event) => {
          await enqueue(async () =>
            indexMemories(ctx.db, { id: event.kind === "delete" ? event.memoryId : event.unit.id }),
          );
        }),
      );
    },

    async dispose() {
      for (const stop of stopListening) {
        stop();
      }

      await queue;
      await index?.dispose();
    },
  };
};
