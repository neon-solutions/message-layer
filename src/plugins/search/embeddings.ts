import { Option, Result, Schema } from "effect";
import { formatSchemaError } from "../../core/schemas.js";

export type EmbeddingInput = "document" | "query";

/** Turns text into vectors. The search index stores them and compares them by cosine distance. */
export type Embedder = {
  /** Names the vectors. A new id makes the index embed every document again. */
  readonly id: string;
  readonly dimensions: number;
  /** The most texts that one `embed` call takes. */
  readonly batchSize: number;
  /** One vector per text, in order. */
  readonly embed: (
    texts: readonly string[],
    input: EmbeddingInput,
    signal: AbortSignal,
  ) => Promise<readonly (readonly number[])[]>;
};

/** The provider refuses these texts, so sending them again won't help. */
export class EmbeddingRejectedError extends Error {
  public readonly code = "EMBEDDING_REJECTED";

  constructor(message: string) {
    super(message);
    this.name = "EmbeddingRejectedError";
  }
}

export type OpenAiEmbedderOptions = {
  /** Up to and with the version, such as `https://api.openai.com/v1`. */
  readonly baseUrl: string;
  readonly apiKey: string;
  readonly model: string;
  readonly dimensions: number;
  /** Asks the provider for vectors of that length, for models that can shorten theirs. */
  readonly requestDimensions?: boolean;
  /** Put before queries only. Some models, such as Qwen3, find more with one. */
  readonly queryPrefix?: string;
  readonly batchSize?: number;
  /** Longer texts are cut. Models refuse or ignore what is over their own limit. */
  readonly maxInputChars?: number;
};

const EmbeddingsResponseSchema = Schema.fromJsonString(
  Schema.Struct({
    data: Schema.Array(
      Schema.Struct({ index: Schema.Int, embedding: Schema.Array(Schema.Finite) }),
    ),
  }),
);

/** Statuses that are about the texts. Others are about the key, the quota or the provider. */
const REJECTED_STATUSES = new Set([400, 413, 422]);

const decodeVectors = (body: string): readonly (readonly number[])[] => {
  const decoded = Schema.decodeResult(EmbeddingsResponseSchema)(body);

  if (Result.isFailure(decoded)) {
    throw new Error(`unexpected embeddings response: ${formatSchemaError(decoded.failure)}`);
  }

  return decoded.success.data
    .toSorted((a, b) => a.index - b.index)
    .map((item) => item.embedding);
};

const ErrorSchema = Schema.fromJsonString(
  Schema.Struct({ error: Schema.Struct({ code: Schema.String }) }),
);

/** The provider's code for the error. Its message may quote the texts, which logs shouldn't have. */
const errorCode = (body: string): string => {
  const decoded = Schema.decodeOption(ErrorSchema)(body);

  return Option.isSome(decoded) ? ` ${decoded.value.error.code.slice(0, 100)}` : "";
};

/** Uses an OpenAI-compatible `/embeddings` endpoint, such as the Neon AI Gateway or OpenAI. */
export const openAiEmbedder = (options: OpenAiEmbedderOptions): Embedder => {
  const maxInputChars = options.maxInputChars ?? 6000;
  const queryPrefix = options.queryPrefix ?? "";

  return {
    id: `${options.model}/${options.dimensions}/${maxInputChars}`,
    dimensions: options.dimensions,
    batchSize: options.batchSize ?? 64,

    async embed(texts, input, signal) {
      const prefix = input === "query" ? queryPrefix : "";

      const response = await fetch(`${options.baseUrl.replace(/\/+$/u, "")}/embeddings`, {
        method: "POST",
        headers: {
          authorization: `Bearer ${options.apiKey}`,
          "content-type": "application/json",
        },
        body: JSON.stringify({
          model: options.model,
          // The cut can split an emoji.
          input: texts.map((text) => `${prefix}${text}`.slice(0, maxInputChars).toWellFormed()),
          encoding_format: "float",
          dimensions: options.requestDimensions === true ? options.dimensions : undefined,
        }),
        signal,
      });

      const body = await response.text();

      if (!response.ok) {
        const message = `embeddings request failed: HTTP ${response.status}${errorCode(body)}`;

        throw REJECTED_STATUSES.has(response.status)
          ? new EmbeddingRejectedError(message)
          : new Error(message);
      }

      return decodeVectors(body);
    },
  };
};
