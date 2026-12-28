import { connect, createPgliteDatabase } from "../src/db.js";
import type { SqlDatabase } from "../src/db.js";
import type { ServerPlugin } from "../src/plugins.js";
import { openAiEmbedder } from "../src/plugins/search.js";
import type { Embedder } from "../src/plugins/search.js";
import { startServer } from "../src/server-runtime.js";
import type { RunningServer } from "../src/server-runtime.js";
import { vector } from "../src/storage/pglite.js";
import { loadQuestion } from "./load.js";
import type { LoadedQuestion } from "./load.js";
import { loadQuestions } from "./longmemeval.js";
import { mean, percentile } from "./metrics.js";

export const env = (name: string): string => {
  const value = process.env[name];

  if (value === undefined) {
    throw new Error(`${name} is required`);
  }

  return value;
};

/** The choice that a command line option names. */
export const pick = <T>(option: string, name: string, choices: Readonly<Record<string, T>>): T => {
  const choice = Object.entries(choices).find(([key]) => key === name);

  if (choice === undefined) {
    throw new Error(`--${option} is ${Object.keys(choices).join(" or ")}, not ${name}`);
  }

  return choice[1];
};

// Not DATABASE_URL, which may be set to the database of an app.
const databaseUrl = process.env.BENCH_DATABASE_URL;
const adapter = databaseUrl === undefined ? "pglite" : "postgres";
const path = databaseUrl ?? "memory://bench";

/** Connects, and loads the questions that the database lacks. */
export const loadBench = async (
  data: string,
  count: number,
): Promise<{ db: SqlDatabase; loaded: LoadedQuestion[] }> => {
  const questions = await loadQuestions(data, count);
  const db =
    databaseUrl === undefined
      ? await createPgliteDatabase(path, { extensions: { vector } })
      : await connect(path, adapter);
  const loaded: LoadedQuestion[] = [];

  for (let start = 0; start < questions.length; start += 8) {
    loaded.push(
      ...(await Promise.all(
        questions.slice(start, start + 8).map(async (question) => loadQuestion(db, question)),
      )),
    );
  }

  return { db, loaded };
};

export const gatewayEmbedder = (): Embedder =>
  openAiEmbedder({
    baseUrl: `${env("NEON_AI_GATEWAY_BASE_URL")}/v1`,
    apiKey: env("NEON_AI_GATEWAY_TOKEN"),
    model: "qwen3-embedding-0-6b",
    dimensions: 1024,
    queryPrefix: "Instruct: Given a question, retrieve the chat messages that answer it\nQuery: ",
  });

export const serve = async (db: SqlDatabase, plugin: ServerPlugin): Promise<RunningServer> =>
  startServer({
    port: 0,
    db,
    logger: (line) => {
      if (line.startsWith(`[${plugin.name}]`)) {
        console.error(line);
      }
    },
    config: {
      port: 0,
      storage: { adapter, path },
      artifacts: { kind: "memory" },
      plugins: [plugin],
    },
  });

/** Asks until `sql` counts no more rows. A provider's rate limit can stop the work for a while. */
export const waitForNone = async (db: SqlDatabase, what: string, sql: string): Promise<void> => {
  for (let polls = 0; ; polls += 1) {
    const { rows } = await db.query(`SELECT CAST(COUNT(*) AS INTEGER) AS n FROM ${sql}`);
    const left = Number(rows[0]?.n);

    if (left === 0) {
      return;
    }

    if (polls % 60 === 59) {
      console.error(`${left} ${what}`);
    }

    await new Promise((resolve) => setTimeout(resolve, 500));
  }
};

/** Searches as the user of the question. Fails unless the whole search worked. */
export const ask = async <Hit>(
  server: RunningServer,
  { principal }: LoadedQuestion,
  request: string,
): Promise<{ hits: Hit[]; ms: number }> => {
  const start = performance.now();
  const response = await fetch(`${server.address}${request}`, {
    headers: { "x-principal": JSON.stringify(principal) },
  });
  const body = (await response.json()) as { hits: Hit[]; degraded: boolean };

  // Results without the query's vector would lower the numbers of hybrid search.
  if (!response.ok || body.degraded) {
    throw new Error(`search failed: HTTP ${response.status} ${JSON.stringify(body)}`);
  }

  return { hits: body.hits, ms: performance.now() - start };
};

export type Result = {
  readonly type: string;
  readonly ms: number;
  readonly metrics: Readonly<Record<string, number>>;
};

/** Prints the average of each metric, by type of question and over all. */
export const report = (results: readonly Result[]): void => {
  const average = (rows: readonly Result[]) => ({
    questions: rows.length,
    ...Object.fromEntries(
      Object.keys(rows[0]?.metrics ?? {}).map((metric) => [
        metric,
        Number(mean(rows.map((row) => row.metrics[metric] ?? 0)).toFixed(3)),
      ]),
    ),
  });

  console.table({
    ...Object.fromEntries(
      [...Map.groupBy(results, (row) => row.type)].map(([type, rows]) => [type, average(rows)]),
    ),
    all: average(results),
  });

  const latencies = results.map((row) => row.ms);

  console.log(
    `search p50=${percentile(latencies, 0.5).toFixed(0)}ms p95=${percentile(latencies, 0.95).toFixed(0)}ms`,
  );
};
