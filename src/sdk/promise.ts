import { Context, Effect, Layer, Match, Schema } from "effect";
import { FetchHttpClient } from "effect/http";
import type { HttpClientError } from "effect/http";
import { buildOperations } from "./operations.js";
import type { Operations } from "./operations.js";
import { buildTransport } from "./transport.js";
import type { SdkConnection } from "./transport.js";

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

/** A response that is not 2xx. */
export class RefusedRequest extends Schema.TaggedError<
  RefusedRequest,
  { readonly brand: unique symbol }
>()("RefusedRequest", {
  status: Schema.Finite,
  text: Schema.String,
}) {}

export type PromiseClientFailure = RefusedRequest | HttpClientError.HttpClientError;

const normalizeBody = (text: string): string => {
  try {
    return JSON.stringify(text.length === 0 ? {} : JSON.parse(text));
  } catch {
    return JSON.stringify({ raw: text });
  }
};

const causeOf = (cause: unknown, message: string): Error =>
  cause instanceof Error ? cause : new Error(message, { cause });

/** What the promise rejects with. Without a response, that is what `fetch` rejected with. */
export const toPromiseError = (failure: PromiseClientFailure): Error =>
  Match.value(failure).pipe(
    Match.tag("RefusedRequest", ({ status, text }) =>
      new MessageLayerHttpError(status, normalizeBody(text)),
    ),
    Match.tag("HttpClientError", ({ reason }) =>
      Match.value(reason).pipe(
        Match.tag("DecodeError", ({ cause, description, message }) =>
          description === undefined
            ? causeOf(cause, message)
            : new Error(description, { cause }),
        ),
        Match.orElse(({ cause, message }) => causeOf(cause, message)),
      ),
    ),
    Match.exhaustive,
  );

/** Calls the `fetch` option with the types it always got: a string, `Headers` and a string body. */
const customFetch =
  (fetch: typeof globalThis.fetch): typeof globalThis.fetch =>
  async (input, init) => {
    const { body, headers, ...rest } = { ...init };

    // oxlint-disable-next-line typescript/no-base-to-string -- Effect passes a URL.
    return fetch(String(input), {
      ...rest,
      headers: new Headers(headers),
      body: body instanceof Uint8Array ? new TextDecoder().decode(body) : body,
    });
  };

/** The operations of the Promise client. */
// oxlint-disable-next-line effecttsgo/lazy-effect -- each operation is one method of the client
export class PromiseOperations extends Context.Service<
  PromiseOperations,
  Operations<RefusedRequest>
>()("message-layer/sdk/promise/PromiseOperations") {
  static readonly make = (connection: SdkConnection) =>
    buildTransport(connection, (response, text) =>
      Effect.fail(RefusedRequest.make({ status: response.status, text })),
    ).pipe(Effect.map(buildOperations));

  static readonly layer = (connection: SdkConnection, fetch: typeof globalThis.fetch | undefined) =>
    Layer.effect(this, this.make(connection)).pipe(
      Layer.provide(FetchHttpClient.layer),
      Layer.provide(
        fetch === undefined
          ? Layer.empty
          : Layer.succeed(FetchHttpClient.Fetch, customFetch(fetch)),
      ),
    );
}
