/**
 * Measures `GET /v1/search` on LongMemEval-S: does it find the messages that answer a question,
 * and how long does it take? See README.md.
 */
import { parseArgs } from "node:util";
import { lakebaseSearch, postgresSearch, searchPlugin } from "../src/plugins/search.js";
import type { SearchIndex } from "../src/plugins/search.js";
import { ndcg, recallAll, recallAny } from "./metrics.js";
import { ask, gatewayEmbedder, loadBench, pick, report, serve, waitForNone } from "./setup.js";
import type { Result } from "./setup.js";

const { values } = parseArgs({
  options: {
    data: { type: "string", default: "bench/.data/longmemeval_s.json" },
    questions: { type: "string", default: "60" },
    index: { type: "string", default: "postgres" },
    embeddings: { type: "boolean", default: false },
  },
});

const { db, loaded } = await loadBench(values.data, Number(values.questions));
const embedder = values.embeddings ? gatewayEmbedder() : undefined;
const createIndex = pick("index", values.index, { postgres: postgresSearch, lakebase: lakebaseSearch })({ embedder });
const indexes: SearchIndex[] = [];

const startedAt = performance.now();
const server = await serve(
  db,
  searchPlugin({
    index: async (ctx) => {
      const index = await createIndex(ctx);

      indexes.push(index);

      return index;
    },
  }),
);

if (embedder !== undefined) {
  await waitForNone(
    db,
    "messages without a vector",
    "search_documents WHERE entity_type = 'message' AND embedded_hash IS DISTINCT FROM body_hash",
  );
}

await indexes[0]?.settled?.();

const indexSeconds = (performance.now() - startedAt) / 1000;
const results: Result[] = [];

for (const entry of loaded) {
  const query = new URLSearchParams({ q: entry.question.question, entityTypes: "message", limit: "50" });
  const { hits, ms } = await ask<{ entityId: string; sourceStreamId: string }>(server, entry, `/v1/search?${query}`);
  const messages = hits.map((hit) => hit.entityId);
  const channels = [...new Set(hits.map((hit) => hit.sourceStreamId))];

  results.push({
    type: entry.question.question_type,
    ms,
    metrics: {
      "message any@10": recallAny(messages, entry.goldMessages, 10),
      "message ndcg@10": ndcg(messages, entry.goldMessages, 10),
      "session all@5": recallAll(channels, entry.goldChannels, 5),
      "session all@10": recallAll(channels, entry.goldChannels, 10),
      "session ndcg@10": ndcg(channels, entry.goldChannels, 10),
    },
  });
}

report(results);

const { rows } = await db.query("SELECT CAST(COUNT(*) AS INTEGER) AS n FROM search_documents");

console.log(`documents=${rows[0]?.n} index=${indexSeconds.toFixed(1)}s`);

await server.close();
await db.close?.();
