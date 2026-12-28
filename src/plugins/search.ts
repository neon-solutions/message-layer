import type { ServerPlugin } from "../plugins.js";
import { registerMemoryIndexProvider } from "./memory.js";
import { createRetry } from "./retry.js";
import type { Retry } from "./retry.js";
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
  const retries = new Set<Retry>();
  let stopped = false;
  let queue: Promise<void> = Promise.resolve();
  let index: SearchIndex | undefined = undefined;

  return {
    name: "search",
    schemaSql: { name: "search", sql: SEARCH_SCHEMA },

    async setup(ctx) {
      await indexEverything(ctx.db);

      const ready = await createIndex({ db: ctx.db, logger: ctx.logger });

      index = ready;
      await registerSearchRoutes(ctx, ready);
      ready.documentsChanged();

      /**
       * A write takes its source as it is by then, so one that failed can run again later without
       * undoing what came after it.
       */
      const run = async (write: () => Promise<void>, retry: Retry): Promise<void> => {
        try {
          await write();
          retries.delete(retry);
          ready.documentsChanged();
        } catch (error) {
          if (stopped) {
            return;
          }

          retries.add(retry);

          const seconds = retry.later(() => void enqueue(write, retry));

          ctx.logger(`[search] update failed, trying again in ${seconds} s: ${String(error)}`);
        }
      };

      /** One at a time, in the order of the events. */
      const enqueue = async (write: () => Promise<void>, retry = createRetry()): Promise<void> => {
        queue = queue.then(async () => run(write, retry));
        await queue;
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
      stopped = true;

      for (const stop of stopListening) {
        stop();
      }

      for (const retry of retries) {
        retry.stop();
      }

      await queue;

      await index?.dispose();
    },
  };
};
