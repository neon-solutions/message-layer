import { Effect, Redacted, Schema } from "effect";
import { formatSchemaError } from "../core/schemas.js";
import type { Principal } from "../types.js";

export type SdkConnection = {
  readonly baseUrl: string;
  readonly principal: Principal | undefined;
  readonly apiKey: Redacted.Redacted | undefined;
  readonly apiKeyHeader: string;
};

export type RequestOptions = {
  readonly method?: "GET" | "POST" | "PUT" | "PATCH" | "DELETE";
  readonly body?: object;
  readonly noAuth?: boolean;
};

export type Reply<R> = { readonly response: R; readonly text: string };

export type SdkTransport<E> = {
  readonly requestJson: <A, I>(
    path: string,
    schema: Schema.Codec<A, I>,
    options?: RequestOptions,
  ) => Effect.Effect<A, E>;
  /** A `GET` that answers null for a 404. */
  readonly findJson: <A, I>(
    path: string,
    schema: Schema.Codec<A, I>,
  ) => Effect.Effect<A | null, E>;
  readonly requestVoid: (path: string, options?: RequestOptions) => Effect.Effect<void, E>;
};

const JsonTextSchema = Schema.fromJsonString(Schema.Unknown);

export const buildConnection = (options: {
  readonly baseUrl: string;
  readonly principal?: Principal | undefined;
  readonly apiKey?: Redacted.Redacted | undefined;
  readonly apiKeyHeader?: string | undefined;
}): SdkConnection => ({
  baseUrl: options.baseUrl.replace(/\/$/u, ""),
  principal: options.principal,
  // An environment variable that is set to nothing is no key.
  apiKey:
    options.apiKey === undefined || Redacted.value(options.apiKey).length === 0
      ? undefined
      : options.apiKey,
  apiKeyHeader: options.apiKeyHeader ?? "x-api-key",
});

export const requestHeaders = (
  { apiKey, apiKeyHeader, principal }: SdkConnection,
  options: RequestOptions,
): Headers => {
  const headers = new Headers({ "content-type": "application/json" });

  if (options.noAuth !== true && principal !== undefined) {
    headers.set("x-principal", JSON.stringify(principal));
  }

  if (apiKey !== undefined) {
    headers.set(apiKeyHeader, Redacted.value(apiKey));
  }

  return headers;
};

/** Both clients read answers in the same way. They differ in how they send, and in their errors. */
export const buildTransport = <R extends { readonly status: number }, E>(client: {
  readonly send: (path: string, options: RequestOptions) => Effect.Effect<Reply<R>, E>;
  /** The error for a response that is not 2xx. */
  readonly refused: (reply: Reply<R>) => E;
  readonly unreadable: (reply: Reply<R>, description: string, cause: Schema.SchemaError) => E;
}): SdkTransport<E> => {
  const accept = (reply: Reply<R>): Effect.Effect<Reply<R>, E> =>
    reply.response.status >= 200 && reply.response.status < 300
      ? Effect.succeed(reply)
      : Effect.fail(client.refused(reply));

  const decode = <A, I>(
    path: string,
    schema: Schema.Codec<A, I>,
    reply: Reply<R>,
  ): Effect.Effect<A, E> => {
    // The query can contain what somebody searches for.
    const address = path.replace(/\?.*$/su, "");

    return Schema.decodeEffect(JsonTextSchema)(reply.text.length === 0 ? "{}" : reply.text).pipe(
      Effect.mapError((cause) =>
        client.unreadable(reply, `message-layer invalid JSON response from ${address}`, cause),
      ),
      Effect.flatMap((json) =>
        Schema.decodeUnknownEffect(schema)(json).pipe(
          Effect.mapError((cause) =>
            client.unreadable(
              reply,
              `message-layer unexpected response shape from ${address}: ${formatSchemaError(cause)}`,
              cause,
            ),
          ),
        ),
      ),
    );
  };

  return {
    requestJson: (path, schema, options = {}) =>
      client.send(path, options).pipe(
        Effect.flatMap(accept),
        Effect.flatMap((reply) => decode(path, schema, reply)),
      ),
    findJson: (path, schema) =>
      client.send(path, {}).pipe(
        Effect.flatMap((reply) =>
          reply.response.status === 404
            ? Effect.succeed(null)
            : Effect.flatMap(accept(reply), (accepted) => decode(path, schema, accepted)),
        ),
      ),
    requestVoid: (path, options = {}) =>
      client.send(path, options).pipe(Effect.flatMap(accept), Effect.asVoid),
  };
};
