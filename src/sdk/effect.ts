import {
  Config,
  Context,
  Effect,
  Layer,
  Match,
  Option,
  Predicate,
  Redacted,
  Schema,
  Stream,
} from "effect";
import { Headers, HttpClient, HttpClientError, HttpClientRequest, UrlParams } from "effect/http";
import type { HttpClientResponse } from "effect/http";
import { Socket } from "effect/socket";
import {
  PermissionDeniedError,
  ResourceNotFoundError,
  ValidationFailedError,
} from "../core/errors.js";
import type { Principal } from "../types.js";
import { buildOperations } from "./operations.js";
import type { Operations } from "./operations.js";
import { ErrorFrameSchema, EventFrameSchema, RefusalSchema } from "./schemas.js";
import { buildConnection, buildTransport, requestHeaders } from "./transport.js";
import type { Reply, RequestOptions, SdkConnection } from "./transport.js";
import type { WebSocketEvent } from "./types.js";
import { subscribeAllFrame, subscribeFrame, webSocketUrl } from "./websocket.js";
import type { StreamScope, SubscriptionScope } from "./websocket.js";

export {
  PermissionDeniedError,
  ResourceNotFoundError,
  ValidationFailedError,
} from "../core/errors.js";

export type { WaitForPermissionResolutionOptions } from "./client-governance.js";

/** The server does not accept the principal or the API key. */
export class UnauthorizedError extends Schema.TaggedError<
  UnauthorizedError,
  { readonly brand: unique symbol }
>()("UnauthorizedError", {
  message: Schema.String,
}) {}

/** The server refused a subscription for another reason than access, or sent an unreadable frame. */
export class SubscriptionError extends Schema.TaggedError<
  SubscriptionError,
  { readonly brand: unique symbol }
>()("SubscriptionError", {
  message: Schema.String,
  cause: Schema.optional(Schema.Unknown),
}) {}

type RefusedError =
  | PermissionDeniedError
  | ResourceNotFoundError
  | ValidationFailedError
  | UnauthorizedError;

/** `HttpClientError` is a failed connection, an unexpected status or an unreadable answer. */
export type MessageLayerClientError = RefusedError | HttpClientError.HttpClientError;

export type SubscribeError =
  | PermissionDeniedError
  | ResourceNotFoundError
  | SubscriptionError
  | Socket.SocketError;

export type MessageLayerClientOptions = {
  /** Such as `https://messages.example.com`. */
  readonly baseUrl: string;
  /** Who acts. Only `createOrg` and `createActor` work without it. */
  readonly principal?: Principal | undefined;
  /** For servers with the `api-key-header-auth` plugin. */
  readonly apiKey?: Redacted.Redacted | undefined;
  /** Default `x-api-key`. */
  readonly apiKeyHeader?: string | undefined;
};

export type MessageLayerClientOperations = Operations<MessageLayerClientError> & {
  /**
   * The events of a stream after `fromSeq` that you are notified of, and then the new ones. It never
   * ends by itself: when the connection closes, it fails with a `SocketError`. The server replays
   * about 200 events.
   */
  readonly subscribe: (
    streamId: string,
    options?: StreamScope,
  ) => Stream.Stream<WebSocketEvent, SubscribeError, Socket.WebSocketConstructor>;
  /** The new events you are notified of, from every stream you can read. It fails like `subscribe`. */
  readonly subscribeAll: (
    options?: SubscriptionScope,
  ) => Stream.Stream<WebSocketEvent, SubscribeError, Socket.WebSocketConstructor>;
};

type Refusal = typeof RefusalSchema.Type;

const accessError = (
  refusal: Refusal,
): Option.Option<PermissionDeniedError | ResourceNotFoundError> =>
  Match.value(refusal.code).pipe(
    Match.when("PERMISSION_DENIED", () =>
      PermissionDeniedError.make({
        message: refusal.error,
        capability: refusal.capability,
        resourceType: refusal.resourceType,
        resourceId: refusal.resourceId,
      }),
    ),
    Match.when("NOT_FOUND", () => ResourceNotFoundError.make({ message: refusal.error })),
    Match.option,
  );

const refused = ({
  response,
  text,
}: Reply<HttpClientResponse.HttpClientResponse>): MessageLayerClientError => {
  const refusal = Option.getOrUndefined(
    Schema.decodeOption(Schema.fromJsonString(RefusalSchema))(text),
  );

  if (response.status === 401) {
    return UnauthorizedError.make({ message: refusal?.error ?? "unauthorized" });
  }

  if (refusal?.code === "VALIDATION") {
    return ValidationFailedError.make({ message: refusal.error });
  }

  const unexpected = new HttpClientError.HttpClientError({
    reason: new HttpClientError.StatusCodeError({
      request: response.request,
      response,
      description: refusal?.error,
    }),
  });

  return refusal === undefined
    ? unexpected
    : Option.getOrElse(accessError(refusal), () => unexpected);
};

const buildRequest = Effect.fnUntraced(function* (
  connection: SdkConnection,
  path: string,
  options: RequestOptions,
) {
  const request = HttpClientRequest.make(options.method ?? "GET")(`${connection.baseUrl}${path}`);

  const headers = yield* Effect.try({
    try: () => requestHeaders(connection, options),
    // The cause is left out, because its message can contain the API key.
    catch: () =>
      new HttpClientError.HttpClientError({
        reason: new HttpClientError.EncodeError({
          request,
          description: "The principal or the API key has characters that a header cannot contain",
        }),
      }),
  });

  const withHeaders = HttpClientRequest.setHeaders(request, headers);

  if (options.body === undefined) {
    return withHeaders;
  }

  return yield* HttpClientRequest.bodyJson(withHeaders, options.body).pipe(
    Effect.mapError(
      ({ cause }) =>
        new HttpClientError.HttpClientError({
          reason: new HttpClientError.EncodeError({ request, cause }),
        }),
    ),
  );
});

const sendWith =
  (http: HttpClient.HttpClient, connection: SdkConnection) =>
  (path: string, options: RequestOptions) =>
    buildRequest(connection, path, options).pipe(
      Effect.flatMap(http.execute),
      Effect.flatMap((response) => Effect.map(response.text, (text) => ({ response, text }))),
      // Spans and logs show headers and queries, except for these names. `q` is what somebody searches.
      Effect.updateService(UrlParams.CurrentRedactedNames, (names) => [...names, "q"]),
      Effect.updateService(Headers.CurrentRedactedNames, (names) => [
        ...names,
        "x-principal",
        connection.apiKeyHeader,
      ]),
    );

const FrameTextSchema = Schema.fromJsonString(
  Schema.Union([
    EventFrameSchema,
    ErrorFrameSchema,
    // `welcome`, `subscribed` and others that are not about an event.
    Schema.Struct({ type: Schema.String.check(Schema.isPattern(/^(?!event$|error$)/u)) }),
  ]),
);

/** The event of a frame, or none for a frame that is not about an event. */
const readFrame = (
  text: string,
): Effect.Effect<Option.Option<WebSocketEvent>, Exclude<SubscribeError, Socket.SocketError>> =>
  Schema.decodeEffect(FrameTextSchema)(text).pipe(
    Effect.mapError((cause) =>
      SubscriptionError.make({ message: "The server sent an unexpected frame", cause }),
    ),
    Effect.flatMap((frame) => {
      if ("event" in frame) {
        return Effect.succeedSome(frame.event);
      }

      if ("error" in frame) {
        return Effect.fail(
          Option.getOrElse(accessError(frame), () =>
            SubscriptionError.make({ message: frame.error }),
          ),
        );
      }

      return Effect.succeedNone;
    }),
  );

/** The cause of a `ws` client holds the whole handshake, with the principal and the API key. */
const withoutHandshake = (error: Socket.SocketError): Socket.SocketError => {
  const { reason } = error;

  if (!(reason instanceof Socket.SocketOpenError || reason instanceof Socket.SocketReadError)) {
    return error;
  }

  const cause = Predicate.hasProperty(reason.cause, "error") ? reason.cause.error : undefined;

  return Socket.SocketError.make({
    reason:
      reason instanceof Socket.SocketOpenError
        ? Socket.SocketOpenError.make({ kind: reason.kind, status: reason.status, cause })
        : Socket.SocketReadError.make({ cause }),
  });
};

const openStream = (
  connection: SdkConnection,
  frame: string,
): Stream.Stream<WebSocketEvent, SubscribeError, Socket.WebSocketConstructor> =>
  Stream.unwrap(
    Effect.gen(function* () {
      const { apiKey, apiKeyHeader, baseUrl, principal } = connection;

      const socket = yield* Socket.makeWebSocket(webSocketUrl(baseUrl, principal), {
        headers: apiKey === undefined ? undefined : { [apiKeyHeader]: Redacted.value(apiKey) },
      });

      const pull = yield* Socket.readerString(socket);
      const writer = yield* socket.writer;

      yield* writer.write(frame);

      return Effect.succeed(pull).pipe(Stream.fromPull);
    }),
  ).pipe(
    Stream.mapError(withoutHandshake),
    Stream.mapEffect(readFrame),
    Stream.filter(Option.isSome),
    Stream.map((event) => event.value),
  );

const buildSubscriptions = (
  connection: SdkConnection,
): Pick<MessageLayerClientOperations, "subscribe" | "subscribeAll"> => ({
  subscribe: (streamId, options = {}) =>
    openStream(connection, subscribeFrame(streamId, options)).pipe(
      Stream.withSpan("message_layer.subscribe", { attributes: { streamId } }),
    ),
  subscribeAll: (options = {}) =>
    openStream(connection, subscribeAllFrame(options)).pipe(
      Stream.withSpan("message_layer.subscribe_all"),
    ),
});

const makeClient = Effect.fn("message_layer.make_client")(function* (
  options: MessageLayerClientOptions,
) {
  const connection = buildConnection(options);
  const http = yield* HttpClient.HttpClient;

  const transport = buildTransport<HttpClientResponse.HttpClientResponse, MessageLayerClientError>({
    send: sendWith(http, connection),
    refused,
    unreadable: ({ response }, description, cause) =>
      new HttpClientError.HttpClientError({
        reason: new HttpClientError.DecodeError({
          request: response.request,
          response,
          cause,
          description,
        }),
      }),
  });

  return { ...buildOperations(transport), ...buildSubscriptions(connection) };
});

/** The client of one principal. `message-layer/sdk` has the same client with promises. */
// oxlint-disable-next-line effecttsgo/lazy-effect -- the methods are those of the Promise client
export class MessageLayerClient extends Context.Service<
  MessageLayerClient,
  MessageLayerClientOperations
>()("message-layer/sdk/effect/MessageLayerClient") {
  /** For programs that act as several principals. */
  static readonly make = (
    options: MessageLayerClientOptions,
  ): Effect.Effect<MessageLayerClientOperations, never, HttpClient.HttpClient> =>
    makeClient(options);

  static readonly layer = (
    options: MessageLayerClientOptions,
  ): Layer.Layer<MessageLayerClient, never, HttpClient.HttpClient> =>
    Layer.effect(this, this.make(options));

  static readonly layerConfig = (
    options: Config.Wrap<MessageLayerClientOptions>,
  ): Layer.Layer<MessageLayerClient, Config.ConfigError, HttpClient.HttpClient> =>
    Layer.effect(this, Effect.flatMap(Config.unwrap(options), this.make));
}
