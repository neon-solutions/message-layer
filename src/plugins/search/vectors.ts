import { Schema } from "effect";
import type { SqlDatabase } from "../../db.js";
import type { PluginLogger } from "../../plugins.js";
import { decodeFirstSqlRow, decodeSqlRows } from "../sql-decode.js";
import { currentDocuments } from "./documents.js";
import { EmbeddingRejectedError } from "./embeddings.js";
import type { Embedder, EmbeddingInput } from "./embeddings.js";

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

/** Documents whose current text has no vector yet. Names and thread titles are found by keyword. */
const PENDING =
  "entity_type IN ('message','memory') AND embedded_hash IS DISTINCT FROM body_hash";

/** What the stored vectors are from, as in `search_index_state`. */
export const vectorsFrom = (embedder: Embedder): string => `${embedder.id} (${embedder.dimensions})`;

/**
 * Whether the parameter, a `vectorsFrom`, is still what the stored vectors are from. While servers
 * are replaced, one with the embedder from before may run next to one with a new embedder.
 */
export const SAME_VECTORS =
  "EXISTS (SELECT 1 FROM search_index_state WHERE key = 'embedder' AND value = ?)";

export const setUpVectors = async (
  db: SqlDatabase,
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
    await tx.query("LOCK TABLE search_documents IN ACCESS EXCLUSIVE MODE");

    const { rows } = await tx.query("SELECT value FROM search_index_state WHERE key = 'embedder'");
    const previous = decodeFirstSqlRow(StateRowSchema, rows, "search_index_state");

    // The vectors of another model can't be compared with this one's.
    if (previous?.value !== vectorsFrom(embedder)) {
      await tx.query(
        `ALTER TABLE search_documents DROP COLUMN IF EXISTS embedding,
                                      DROP COLUMN IF EXISTS embedded_hash`,
      );
    }

    await tx.query(
      `ALTER TABLE search_documents ADD COLUMN IF NOT EXISTS embedding vector(${embedder.dimensions}),
                                    ADD COLUMN IF NOT EXISTS embedded_hash TEXT`,
    );
    await tx.query(
      `INSERT INTO search_index_state(key, value) VALUES ('embedder', ?)
       ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value`,
      [vectorsFrom(embedder)],
    );
    await tx.query(
      `CREATE INDEX IF NOT EXISTS idx_search_documents_pending ON search_documents(id) WHERE ${PENDING}`,
    );
  });
};

export const embedTexts = async (
  embedder: Embedder,
  texts: readonly string[],
  input: EmbeddingInput,
  signal: AbortSignal,
): Promise<readonly (readonly number[])[]> => {
  signal.throwIfAborted();

  // An embedder may throw at once, and may not heed the signal.
  const embed = async () => embedder.embed(texts, input, signal);
  const aborted = Promise.withResolvers<never>();

  const abort = (): void => {
    aborted.reject(signal.reason);
  };

  signal.addEventListener("abort", abort, { once: true });

  const vectors = await Promise.race([embed(), aborted.promise]);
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

const storeVectors = async (
  db: SqlDatabase,
  embedder: Embedder,
  documents: readonly PendingRow[],
  vectors: readonly Vector[],
): Promise<void> => {
  const rows = vectors.map((vector, position) => ({
    id: documents.at(position)?.id,
    body_hash: documents.at(position)?.body_hash,
    embedding: JSON.stringify(vector),
  }));

  await db.query(
    `UPDATE search_documents d
        SET embedding = CAST(NULLIF(v.embedding, 'null') AS vector), embedded_hash = v.body_hash
       FROM jsonb_to_recordset(CAST(? AS JSONB)) AS v(id TEXT, body_hash TEXT, embedding TEXT)
      WHERE d.id = v.id AND d.body_hash = v.body_hash AND ${SAME_VECTORS}`,
    [JSON.stringify(rows), vectorsFrom(embedder)],
  );
};

/** Gives every document without a vector one, unless it is out of date. Rejects once `signal` aborts. */
export const embedPending = async (
  db: SqlDatabase,
  embedder: Embedder,
  logger: PluginLogger,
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

  const current = await currentDocuments(db);

  const embedNext = async (): Promise<void> => {
    const { rows } = await db.query(
      `SELECT d.id, d.body, d.body_hash FROM search_documents d
        WHERE ${PENDING} AND ${current} AND ${SAME_VECTORS} ORDER BY d.id LIMIT ?`,
      [vectorsFrom(embedder), embedder.batchSize * CONCURRENT_BATCHES],
    );

    signal.throwIfAborted();

    const pending = decodeSqlRows(PendingRowSchema, rows, "search_documents");

    const batches = Array.from(
      { length: Math.ceil(pending.length / embedder.batchSize) },
      (_, n) => pending.slice(n * embedder.batchSize, (n + 1) * embedder.batchSize),
    );

    const stored = await Promise.allSettled(
      batches.map(async (batch) => storeVectors(db, embedder, batch, await embed(batch))),
    );

    const failure = stored.find((result) => result.status === "rejected");

    signal.throwIfAborted();

    if (failure !== undefined) {
      throw failure.reason;
    }

    if (pending.length > 0) {
      await embedNext();
    }
  };

  await embedNext();
};
