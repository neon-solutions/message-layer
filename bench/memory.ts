/**
 * Measures the memory plugin on LongMemEval-S: does `GET /v1/memory/search` find what answers a
 * question, and does a model answer it from what was found? See README.md.
 */
import { parseArgs } from "node:util";
import { memoryPlugin, sentenceMemory } from "../src/plugins/memory.js";
import type { MemoryHit } from "../src/sdk/types.js";
import { mastraMemory } from "../src/plugins/memory/mastra.js";
import { lakebaseSearch, postgresSearch } from "../src/plugins/search.js";
import type { SearchIndex } from "../src/plugins/search.js";
import type { LoadedQuestion } from "./load.js";
import { mean, ndcg, recallAll } from "./metrics.js";
import { ask, env, gatewayEmbedder, loadBench, pick, report, serve, waitForNone } from "./setup.js";
import type { Result } from "./setup.js";

const { values } = parseArgs({
  options: {
    data: { type: "string", default: "bench/.data/longmemeval_s.json" },
    questions: { type: "string", default: "60" },
    engine: { type: "string", default: "sentences" },
    index: { type: "string", default: "postgres" },
    embeddings: { type: "boolean", default: false },
    answers: { type: "boolean", default: false },
    context: { type: "string", default: "4000" },
    model: { type: "string", default: "gpt-5-4-mini" },
  },
});

const engine = pick("engine", values.engine, {
  sentences: sentenceMemory,
  mastra: () =>
    mastraMemory({
      id: values.model,
      model: {
        id: `custom/${values.model}` as const,
        url: `${env("NEON_AI_GATEWAY_BASE_URL")}/v1`,
        apiKey: env("NEON_AI_GATEWAY_TOKEN"),
      },
    }),
})();

const { db, loaded } = await loadBench(values.data, Number(values.questions));
const embedder = values.embeddings ? gatewayEmbedder() : undefined;
const createIndex = pick("index", values.index, { postgres: postgresSearch, lakebase: lakebaseSearch })({ embedder });
const indexes: SearchIndex[] = [];

const startedAt = performance.now();
const server = await serve(
  db,
  memoryPlugin({
    engine,
    index: async (ctx) => {
      const index = await createIndex(ctx);

      indexes.push(index);

      return index;
    },
  }),
);

await waitForNone(db, "messages not read", "memory_messages WHERE waiting");

if (embedder !== undefined) {
  await waitForNone(
    db,
    "memories without a vector",
    "memory_units WHERE embedded_hash IS DISTINCT FROM body_hash",
  );
}

await indexes[0]?.settled?.();

const seconds = (performance.now() - startedAt) / 1000;

const chat = async (prompt: string): Promise<string> => {
  for (let attempt = 1; ; attempt += 1) {
    const response = await fetch(`${env("NEON_AI_GATEWAY_BASE_URL")}/v1/chat/completions`, {
      method: "POST",
      headers: {
        authorization: `Bearer ${env("NEON_AI_GATEWAY_TOKEN")}`,
        "content-type": "application/json",
      },
      body: JSON.stringify({ model: values.model, messages: [{ role: "user", content: prompt }] }),
    });

    if (response.ok) {
      const body = (await response.json()) as { choices: { message: { content: string } }[] };

      return body.choices[0]?.message.content ?? "";
    }

    if (response.status !== 429 || attempt === 8) {
      throw new Error(`the model failed: HTTP ${response.status}`);
    }

    await new Promise((resolve) => setTimeout(resolve, 5000 * attempt));
  }
};

/** The best memories that fit, from old to new. */
const contextOf = (hits: readonly MemoryHit[]): string => {
  let left = Number(values.context);

  return hits
    .map(({ unit: { canonicalText, createdAt } }) => ({
      createdAt,
      line: `[${createdAt.slice(0, 16)}] ${canonicalText}\n`,
    }))
    .filter(({ line }) => {
      const fits = line.length <= left;

      left -= fits ? line.length : 0;

      return fits;
    })
    .toSorted((a, b) => a.createdAt.localeCompare(b.createdAt))
    .map(({ line }) => line)
    .join("");
};

/** Whether the model answers the question right from the memories. The same model is the judge. */
const isAnswered = async ({ question }: LoadedQuestion, hits: readonly MemoryHit[]): Promise<boolean> => {
  const answer = await chat(`Answer the question from these notes of earlier conversations with the user. Use the dates. If a preference or fact changed, the latest one counts. If the notes don't say, answer that you don't know.

${contextOf(hits)}

Today is ${question.question_date}.
Question: ${question.question}
Answer in one or two sentences.`);

  const verdict = await chat(`Does the response contain the correct answer? For a preference question the correct answer is a rubric, and the response is correct if it uses the user's preference. Reply yes or no.

Question: ${question.question}
Correct answer: ${question.answer}
Response: ${answer}`);

  return /^\W*yes/iu.test(verdict);
};

const results: Result[] = [];

for (const entry of loaded) {
  const query = new URLSearchParams({ q: entry.question.question, limit: "100" });
  const { hits, ms } = await ask<MemoryHit>(server, entry, `/v1/memory/search?${query}`);
  const channels = [...new Set(hits.map((hit) => hit.unit.sourceStreamId))];

  results.push({
    type: entry.question.question_type,
    ms,
    metrics: {
      "session all@5": recallAll(channels, entry.goldChannels, 5),
      "session all@10": recallAll(channels, entry.goldChannels, 10),
      "session ndcg@10": ndcg(channels, entry.goldChannels, 10),
      ...(values.answers ? { answered: (await isAnswered(entry, hits)) ? 1 : 0 } : {}),
    },
  });
}

report(results);

const { rows } = await db.query("SELECT length(canonical_text) AS length FROM memory_units");

console.log(
  `memories=${rows.length} average=${mean(rows.map((row) => Number(row.length))).toFixed(0)} characters made and indexed in ${seconds.toFixed(1)}s`,
);

await server.close();
await db.close?.();
