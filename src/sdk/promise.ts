import { Effect, Schema } from "effect";
import { buildOperations } from "./operations.js";
import type { Operations } from "./operations.js";
import { buildTransport, requestHeaders } from "./transport.js";
import type { RequestOptions, SdkConnection } from "./transport.js";

export class MessageLayerHttpError extends Error {
  readonly status: number;
  readonly body: string;

  constructor(status: number, bodyText: string) {
    super(`message-layer ${status}: ${bodyText}`);
    this.name = "MessageLayerHttpError";
    this.status = status;
    this.body = bodyText;
  }
}

/** What a promise rejects with. That can be any value, because `fetch` can reject with any. */
export class Rejection extends Schema.TaggedError<Rejection, { readonly brand: unique symbol }>()(
  "Rejection",
  { value: Schema.Unknown },
) {}

const normalizeBody = (text: string): string => {
  try {
    return JSON.stringify(text.length === 0 ? {} : JSON.parse(text));
  } catch {
    return JSON.stringify({ raw: text });
  }
};

/** The operations of the Promise client, on `fetch`. */
export const buildPromiseOperations = (
  connection: SdkConnection,
  fetch: typeof globalThis.fetch,
): Operations<Rejection> =>
  buildOperations(
    buildTransport({
      send: (path: string, options: RequestOptions) =>
        Effect.tryPromise({
          try: async () => {
            const response = await fetch(`${connection.baseUrl}${path}`, {
              method: options.method ?? "GET",
              headers: requestHeaders(connection, options),
              body: options.body === undefined ? undefined : JSON.stringify(options.body),
            });

            return { response, text: await response.text() };
          },
          catch: (value) => Rejection.make({ value }),
        }),
      refused: ({ response, text }) =>
        Rejection.make({ value: new MessageLayerHttpError(response.status, normalizeBody(text)) }),
      unreadable: (_reply, description, cause) =>
        Rejection.make({ value: new Error(description, { cause }) }),
    }),
  );
