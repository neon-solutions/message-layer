import { Schema } from "effect";
import type { SqlDatabase } from "../../db.js";
import type { PluginLogger } from "../../plugins.js";
import { abortable } from "../abortable.js";
import { decodeFirstSqlRow, decodeSqlRows } from "../sql-decode.js";
import { EmbeddingRejectedError } from "./embeddings.js";
import type { Embedder, EmbeddingInput } from "./embeddings.js";
import type { SearchTable } from "./search-index.js";

const CONCURRENT_BATCHES = 4;
const TIMEOUT_MS = 30_000;

const StateRowSchema = Schema.Struct({ value: Schema.String });

const PendingRowSchema = Schema.Struct({
  id: Schema.String,
  body: Schema.String,
  body_hash: Schema.String,
});

type PendingRow = typeof PendingRowSchema.Type;

/** None if the provider refuses the text. */
type Vector = readonly number[] | null;

/** Rows whose current text has no vector yet. */
const pending = (table: SearchTable): string =>
  `${table.embedded} AND embedded_hash IS DISTINCT FROM body_hash`;

/** What the stored vectors are from, as in `search_index_state`. */
export const vectorsFrom = (embedder: Embedder): string => `${embedder.id} (${embedder.dimensions})`;

/**
 * Whether the parameter, a `vectorsFrom`, is still what the stored vectors are from. While servers
 * are replaced, one with the embedder from before may run next to one with a new embedder.
 */
export const sameVectors = (table: SearchTable): string =>
  `EXISTS (SELECT 1 FROM search_index_state WHERE key = 'embedder of ${table.name}' AND value = ?)`;

export const setUpVectors = async (
  db: SqlDatabase,
  table: SearchTable,
  extension: string,
  embedder: Embedder,
): Promise<void> => {
  try {
    await db.query(`CREATE EXTENSION IF NOT EXISTS ${extension} CASCADE`);
  } catch (error) {
    throw new Error(
      `search with an embedder needs the Postgres extension "${extension}". On PGlite, use postgresSearch and pass \`{ extensions: { vector } }\` to createPgliteDatabase.`,
      { cause: error },
    );
  }

  await db.tx(async (tx) => {
    // Another server may start with another model at the same time.
    await tx.query(`LOCK TABLE ${table.name} IN ACCESS EXCLUSIVE MODE`);

    const { rows } = await tx.query("SELECT value FROM search_index_state WHERE key = ?", [
      `embedder of ${table.name}`,
    ]);

    const previous = decodeFirstSqlRow(StateRowSchema, rows, "search_index_state");

    // The vectors of another model can't be compared with this one's.
    if (previous?.value !== vectorsFrom(embedder)) {
      await tx.query(
        `ALTER TABLE ${table.name} DROP COLUMN IF EXISTS embedding,
                                      DROP COLUMN IF EXISTS embedded_hash`,
      );
    }

    await tx.query(
      `ALTER TABLE ${table.name} ADD COLUMN IF NOT EXISTS embedding vector(${embedder.dimensions}),
                                    ADD COLUMN IF NOT EXISTS embedded_hash TEXT`,
    );
    await tx.query(
      `INSERT INTO search_index_state(key, value) VALUES (?, ?)
       ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value`,
      [`embedder of ${table.name}`, vectorsFrom(embedder)],
    );
    await tx.query(
      `CREATE INDEX IF NOT EXISTS idx_${table.name}_pending ON ${table.name}(id) WHERE ${pending(table)}`,
    );
  });
};

export const embedTexts = async (
  embedder: Embedder,
  texts: readonly string[],
  input: EmbeddingInput,
  signal: AbortSignal,
): Promise<readonly (readonly number[])[]> => {
  const vectors = await abortable(signal, async () => embedder.embed(texts, input, signal));
  const wrong = vectors.find((vector) => vector.length !== embedder.dimensions);

  if (vectors.length !== texts.length) {
    throw new Error(
      `expected ${texts.length} embeddings from ${embedder.id}, got ${vectors.length}`,
    );
  }

  if (wrong !== undefined) {
    throw new Error(
      `expected embeddings with ${embedder.dimensions} dimensions from ${embedder.id}, got ${wrong.length}. Set \`dimensions: ${wrong.length}\`, or \`requestDimensions: true\` if the model can shorten its vectors.`,
    );
  }

  return vectors;
};

type Embedding = {
  readonly db: SqlDatabase;
  readonly embedder: Embedder;
  readonly logger: PluginLogger;
  readonly table: SearchTable;
};

const storeVectors = async (
  { db, embedder, table }: Omit<Embedding, "logger">,
  documents: readonly PendingRow[],
  vectors: readonly Vector[],
): Promise<void> => {
  const rows = vectors.map((vector, position) => ({
    id: documents.at(position)?.id,
    body_hash: documents.at(position)?.body_hash,
    embedding: JSON.stringify(vector),
  }));

  await db.query(
    `UPDATE ${table.name} d
        SET embedding = CAST(NULLIF(v.embedding, 'null') AS vector), embedded_hash = v.body_hash
       FROM jsonb_to_recordset(CAST(? AS JSONB)) AS v(id TEXT, body_hash TEXT, embedding TEXT)
      WHERE d.id = v.id AND d.body_hash = v.body_hash AND ${sameVectors(table)}`,
    [JSON.stringify(rows), vectorsFrom(embedder)],
  );
};

/** Gives every document without a vector one, unless it is out of date. Rejects once `signal` aborts. */
export const embedPending = async (
  { db, embedder, logger, table }: Embedding,
  signal: AbortSignal,
): Promise<void> => {
  const embed = async (documents: readonly PendingRow[]): Promise<readonly Vector[]> => {
    try {
      return await embedTexts(
        embedder,
        documents.map((document) => document.body),
        "document",
        AbortSignal.any([signal, AbortSignal.timeout(TIMEOUT_MS)]),
      );
    } catch (error) {
      if (!(error instanceof EmbeddingRejectedError)) {
        throw error;
      }

      const [document] = documents;

      if (document !== undefined && documents.length === 1) {
        logger(`[search] document ${document.id} is found by keyword only: ${error.message}`);

        return [null];
      }

      // One text can get the whole batch refused, so look for it half by half.
      const middle = Math.ceil(documents.length / 2);
      const firstHalf = await embed(documents.slice(0, middle));

      return [...firstHalf, ...(await embed(documents.slice(middle)))];
    }
  };

  const embedNext = async (): Promise<void> => {
    const { rows } = await db.query(
      `SELECT d.id, d.${table.body} AS body, d.body_hash FROM ${table.name} d
        WHERE ${pending(table)} AND ${table.current} AND ${sameVectors(table)} ORDER BY d.id LIMIT ?`,
      [vectorsFrom(embedder), embedder.batchSize * CONCURRENT_BATCHES],
    );

    signal.throwIfAborted();

    const documents = decodeSqlRows(PendingRowSchema, rows, table.name);

    const batches = Array.from(
      { length: Math.ceil(documents.length / embedder.batchSize) },
      (_, n) => documents.slice(n * embedder.batchSize, (n + 1) * embedder.batchSize),
    );

    const stored = await Promise.allSettled(
      batches.map(async (batch) => storeVectors({ db, embedder, table }, batch, await embed(batch))),
    );

    const failure = stored.find((result) => result.status === "rejected");

    signal.throwIfAborted();

    if (failure !== undefined) {
      throw failure.reason;
    }

    if (documents.length > 0) {
      await embedNext();
    }
  };

  await embedNext();
};
