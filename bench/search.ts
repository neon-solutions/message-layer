/**
 * Measures `GET /v1/search` on LongMemEval-S: does it find the messages that answer a question,
 * and how long does it take? See README.md.
 */
import { parseArgs } from "node:util";
import { connect, createPgliteDatabase } from "../src/db.js";
import { lakebaseSearch, openAiEmbedder, postgresSearch, searchPlugin } from "../src/plugins/search.js";
import type { SearchIndex } from "../src/plugins/search.js";
import { startServer } from "../src/server-runtime.js";
import { vector } from "../src/storage/pglite.js";
import { loadQuestion } from "./load.js";
import type { LoadedQuestion } from "./load.js";
import { loadQuestions } from "./longmemeval.js";
import { mean, ndcg, percentile, recallAll, recallAny } from "./metrics.js";

const { values } = parseArgs({
  options: {
    data: { type: "string", default: "bench/.data/longmemeval_s.json" },
    questions: { type: "string", default: "60" },
    index: { type: "string", default: "postgres" },
    embeddings: { type: "boolean", default: false },
  },
});

const indexes = { postgres: postgresSearch, lakebase: lakebaseSearch };

const isIndex = (name: string): name is keyof typeof indexes => Object.hasOwn(indexes, name);

if (!isIndex(values.index)) {
  throw new Error(`--index is ${Object.keys(indexes).join(" or ")}, not ${values.index}`);
}

// Not DATABASE_URL, which may be set to the database of an app.
const databaseUrl = process.env.BENCH_DATABASE_URL;
const adapter = databaseUrl === undefined ? "pglite" : "postgres";
const path = databaseUrl ?? "memory://bench";
const db =
  databaseUrl === undefined
    ? await createPgliteDatabase(path, { extensions: { vector } })
    : await connect(path, adapter);
const loaded: LoadedQuestion[] = [];

const questions = await loadQuestions(values.data, Number(values.questions));

for (let start = 0; start < questions.length; start += 8) {
  loaded.push(
    ...(await Promise.all(questions.slice(start, start + 8).map(async (question) => loadQuestion(db, question)))),
  );
}

const env = (name: string): string => {
  const value = process.env[name];

  if (value === undefined) {
    throw new Error(`${name} is required`);
  }

  return value;
};

const embedder = values.embeddings
  ? openAiEmbedder({
      baseUrl: `${env("NEON_AI_GATEWAY_BASE_URL")}/v1`,
      apiKey: env("NEON_AI_GATEWAY_TOKEN"),
      model: "qwen3-embedding-0-6b",
      dimensions: 1024,
      queryPrefix:
        "Instruct: Given a question, retrieve the chat messages that answer it\nQuery: ",
    })
  : undefined;

const createIndex = indexes[values.index]({ embedder });
let index: SearchIndex | undefined = undefined;

const startedAt = performance.now();
const server = await startServer({
  port: 0,
  db,
  logger: (line) => { if (line.startsWith("[search]")) console.error(line); },
  config: {
    port: 0,
    storage: { adapter, path },
    artifacts: { kind: "memory" },
    plugins: [
      searchPlugin({
        index: async (ctx) => {
          index = await createIndex(ctx);

          return index;
        },
      }),
    ],
  },
});

/** A provider's rate limit can stop the indexing, which then goes on by itself. */
const waitForVectors = async (): Promise<void> => {
  for (;;) {
    await index?.settled?.();

    const { rows } = await db.query(
      "SELECT CAST(COUNT(*) AS INTEGER) AS n FROM search_documents WHERE entity_type = 'message' AND embedded_hash IS DISTINCT FROM body_hash",
    );

    if (rows[0]?.n === 0) {
      return;
    }

    console.error(`${rows[0]?.n} messages without a vector`);
    await new Promise((resolve) => setTimeout(resolve, 5000));
  }
};

if (embedder !== undefined) {
  await waitForVectors();
}

const indexSeconds = (performance.now() - startedAt) / 1000;

type Hit = { readonly entityId: string; readonly sourceStreamId: string };

const search = async ({ principal, question }: LoadedQuestion): Promise<{ hits: Hit[]; ms: number }> => {
  const start = performance.now();
  const response = await fetch(
    `${server.address}/v1/search?${new URLSearchParams({ q: question.question, entityTypes: "message", limit: "50" })}`,
    { headers: { "x-principal": JSON.stringify(principal) } },
  );
  const body = (await response.json()) as { hits: Hit[]; degraded: boolean };

  // Results without the query's vector would lower the numbers of hybrid search.
  if (!response.ok || body.degraded) {
    throw new Error(`search failed: HTTP ${response.status} ${JSON.stringify(body)}`);
  }

  return { hits: body.hits, ms: performance.now() - start };
};

const results = [];

for (const entry of loaded) {
  const { hits, ms } = await search(entry);
  const messages = hits.map((hit) => hit.entityId);
  const channels = [...new Set(hits.map((hit) => hit.sourceStreamId))];

  results.push({
    type: entry.question.question_type,
    ms,
    "message any@10": recallAny(messages, entry.goldMessages, 10),
    "message ndcg@10": ndcg(messages, entry.goldMessages, 10),
    "session all@5": recallAll(channels, entry.goldChannels, 5),
    "session all@10": recallAll(channels, entry.goldChannels, 10),
    "session ndcg@10": ndcg(channels, entry.goldChannels, 10),
  });
}

const summarize = (rows: typeof results) => ({
  questions: rows.length,
  ...Object.fromEntries(
    (["message any@10", "message ndcg@10", "session all@5", "session all@10", "session ndcg@10"] as const).map(
      (metric) => [metric, Number(mean(rows.map((row) => row[metric])).toFixed(3))],
    ),
  ),
});

console.table({
  ...Object.fromEntries(
    [...Map.groupBy(results, (row) => row.type)].map(([type, rows]) => [type, summarize(rows)]),
  ),
  all: summarize(results),
});

const latencies = results.map((row) => row.ms);
const { rows } = await db.query("SELECT CAST(COUNT(*) AS INTEGER) AS n FROM search_documents");

console.log(
  `documents=${rows[0]?.n} index=${indexSeconds.toFixed(1)}s search p50=${percentile(latencies, 0.5).toFixed(0)}ms p95=${percentile(latencies, 0.95).toFixed(0)}ms`,
);

await server.close();
await db.close?.();
