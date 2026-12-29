import { Effect, Redacted, Schema } from "effect";
import { Headers, HttpClient, HttpClientError, HttpClientRequest, UrlParams } from "effect/http";
import type { HttpClientResponse } from "effect/http";
import { formatSchemaError } from "../core/schemas.js";
import type { Principal } from "../types.js";

export type SdkConnection = {
  readonly baseUrl: string;
  readonly principal: Principal | undefined;
  readonly apiKey: Redacted.Redacted | undefined;
  readonly apiKeyHeader: string;
};

export type RequestOptions = {
  readonly method?: "GET" | "POST" | "PATCH" | "DELETE";
  readonly body?: object;
  readonly noAuth?: boolean;
};

type Response = HttpClientResponse.HttpClientResponse;

/** Turns a response that is not 2xx into the error of the client. */
export type Refuse<E> = (response: Response, text: string) => Effect.Effect<never, E>;

export type SdkTransport<E> = {
  readonly requestJson: <A, I>(
    path: string,
    schema: Schema.Codec<A, I>,
    options?: RequestOptions,
  ) => Effect.Effect<A, E | HttpClientError.HttpClientError>;
  /** A `GET` that answers null for a 404. */
  readonly findJson: <A, I>(
    path: string,
    schema: Schema.Codec<A, I>,
  ) => Effect.Effect<A | null, E | HttpClientError.HttpClientError>;
  readonly requestVoid: (
    path: string,
    options?: RequestOptions,
  ) => Effect.Effect<void, E | HttpClientError.HttpClientError>;
};

const JsonTextSchema = Schema.fromJsonString(Schema.Unknown);

const isOk = (response: Response): boolean => response.status >= 200 && response.status < 300;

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

const buildRequest = (
  connection: SdkConnection,
  path: string,
  options: RequestOptions,
): Effect.Effect<HttpClientRequest.HttpClientRequest, HttpClientError.HttpClientError> => {
  const { apiKey, apiKeyHeader, principal } = connection;

  const request = HttpClientRequest.make(options.method ?? "GET")(`${connection.baseUrl}${path}`, {
    headers: {
      "content-type": "application/json",
      "x-principal":
        options.noAuth === true || principal === undefined ? undefined : JSON.stringify(principal),
      [apiKeyHeader]: apiKey === undefined ? undefined : Redacted.value(apiKey),
    },
  });

  if (options.body === undefined) {
    return Effect.succeed(request);
  }

  return HttpClientRequest.bodyJson(request, options.body).pipe(
    Effect.mapError(
      ({ cause }) =>
        new HttpClientError.HttpClientError({
          reason: new HttpClientError.EncodeError({ request, cause }),
        }),
    ),
  );
};

const decodeText = <A, I>(
  path: string,
  schema: Schema.Codec<A, I>,
  { response, text }: { readonly response: Response; readonly text: string },
): Effect.Effect<A, HttpClientError.HttpClientError> => {
  const fail = (description: string, cause: Schema.SchemaError): HttpClientError.HttpClientError =>
    new HttpClientError.HttpClientError({
      reason: new HttpClientError.DecodeError({
        request: response.request,
        response,
        cause,
        description,
      }),
    });

  return Schema.decodeEffect(JsonTextSchema)(text.length === 0 ? "{}" : text).pipe(
    Effect.mapError((cause) => fail(`message-layer invalid JSON response from ${path}`, cause)),
    Effect.flatMap((json) =>
      Schema.decodeUnknownEffect(schema)(json).pipe(
        Effect.mapError((cause) =>
          fail(
            `message-layer unexpected response shape from ${path}: ${formatSchemaError(cause)}`,
            cause,
          ),
        ),
      ),
    ),
  );
};

export const buildTransport = Effect.fn("message_layer.sdk.build_transport")(function* <E>(
  connection: SdkConnection,
  refuse: Refuse<E>,
) {
  const http = yield* HttpClient.HttpClient;

  const send = (path: string, options: RequestOptions) =>
    buildRequest(connection, path, options).pipe(
      Effect.flatMap(http.execute),
      Effect.flatMap((response) =>
        Effect.map(response.text, (text) => ({ response, text })),
      ),
      // Spans and logs show headers and queries, except for these names. `q` is what somebody searches.
      Effect.updateService(UrlParams.CurrentRedactedNames, (names) => [...names, "q"]),
      Effect.updateService(Headers.CurrentRedactedNames, (names) => [
        ...names,
        connection.apiKeyHeader,
      ]),
    );

  const accept = (reply: { readonly response: Response; readonly text: string }) =>
    isOk(reply.response) ? Effect.succeed(reply) : refuse(reply.response, reply.text);

  const transport: SdkTransport<E> = {
    requestJson: (path, schema, options = {}) =>
      send(path, options).pipe(
        Effect.flatMap(accept),
        Effect.flatMap((reply) => decodeText(path, schema, reply)),
      ),
    findJson: (path, schema) =>
      send(path, {}).pipe(
        Effect.flatMap((reply) =>
          reply.response.status === 404
            ? Effect.succeed(null)
            : Effect.flatMap(accept(reply), (accepted) => decodeText(path, schema, accepted)),
        ),
      ),
    requestVoid: (path, options = {}) =>
      send(path, options).pipe(Effect.flatMap(accept), Effect.asVoid),
  };

  return transport;
});
