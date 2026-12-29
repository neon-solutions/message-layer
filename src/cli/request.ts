import { Console, Effect, Option, Predicate, Runtime, Schema } from "effect";
import { CliError } from "effect/cli";
import { FetchHttpClient, HttpClient, HttpClientRequest } from "effect/http";
import type { HttpClientError } from "effect/http";
import { RefusalSchema } from "../sdk/schemas.js";
import { requestHeaders } from "../sdk/transport.js";
import { readConnection, requirePrincipal } from "./connection.js";

export type QueryValue = string | number | boolean | readonly string[] | undefined;

export type ApiRequest = {
  readonly method?: "GET" | "POST" | "PUT" | "PATCH" | "DELETE";
  readonly path: string;
  readonly query?: Readonly<Record<string, QueryValue>>;
  /** Fields that are undefined are left out, so the server's defaults apply. */
  readonly body?: Schema.Json | Readonly<Record<string, Schema.Json | undefined>> | undefined;
  readonly needsPrincipal?: boolean;
};

const JsonTextSchema = Schema.fromJsonString(Schema.Json);

const toQueryString = (query: ApiRequest["query"] = {}): string => {
  const pairs = Object.entries(query).flatMap(([name, value]): [string, string][] => {
    if (value === undefined) {
      return [];
    }

    return Predicate.isIterable(value) && !Predicate.isString(value)
      ? value.map((item): [string, string] => [name, item])
      : [[name, String(value)]];
  });

  return pairs.length === 0 ? "" : `?${new URLSearchParams(pairs).toString()}`;
};

/** A path with its arguments encoded, so an id can't lead to another route. */
export const path = (strings: TemplateStringsArray, ...ids: readonly string[]): string =>
  String.raw({ raw: strings }, ...ids.map((id) => encodeURIComponent(id)));

export const userError = (userMessage: string, cause?: unknown): CliError.UserError =>
  CliError.UserError.make({ cause, userMessage });

/** For an answer that was printed but isn't a success, with an exit code of its own for scripts. */
export const unsuccessful = (userMessage: string): CliError.UserError =>
  Object.assign(userError(userMessage), { [Runtime.errorExitCode]: 3 });

const CodeSchema = Schema.Struct({ code: Schema.String });

/** Such as ECONNREFUSED. Bun has it on the cause of the client's error, Node on that one's cause. */
const networkCode = ({ cause }: HttpClientError.HttpClientError): Option.Option<string> =>
  Schema.decodeUnknownOption(CodeSchema)(cause).pipe(
    Option.orElse(() =>
      Option.map(
        Schema.decodeUnknownOption(Schema.Struct({ cause: CodeSchema }))(cause),
        (nested) => nested.cause,
      ),
    ),
    Option.map(({ code }) => code),
  );

const unreachable = (
  baseUrl: string,
  error: HttpClientError.HttpClientError,
): CliError.UserError => {
  const code = Option.match(networkCode(error), {
    onNone: () => "",
    onSome: (value) => ` (${value})`,
  });

  return userError(`Could not reach ${baseUrl}${code}.`, error);
};

const refusedMessage = (status: number, text: string): string => {
  const refusal = Schema.decodeOption(Schema.fromJsonString(RefusalSchema))(text);

  if (Option.isNone(refusal)) {
    return `The server answered with status ${status}.`;
  }

  const { code, error } = refusal.value;

  return `${error} (${code ?? status})`;
};

export const requestBytes = Effect.fn("cli.request")(function* (request: ApiRequest) {
  const connection = yield* readConnection;
  const http = yield* HttpClient.HttpClient;

  if (request.needsPrincipal !== false) {
    yield* requirePrincipal(connection);
  }

  const method = request.method ?? "GET";
  const url = `${connection.baseUrl}${request.path}${toQueryString(request.query)}`;

  const plain = HttpClientRequest.make(method)(url).pipe(
    HttpClientRequest.setHeaders(requestHeaders(connection, {})),
  );

  const prepared =
    request.body === undefined
      ? plain
      : HttpClientRequest.bodyText(plain, JSON.stringify(request.body), "application/json");

  const { status, bytes, location } = yield* http.execute(prepared).pipe(
    Effect.flatMap((response) =>
      Effect.map(response.arrayBuffer, (body) => ({
        status: response.status,
        bytes: new Uint8Array(body),
        location: response.headers.location,
      })),
    ),
    // A redirect to another host would take the API key and the principal there.
    Effect.provideService(FetchHttpClient.RequestInit, { redirect: "manual" }),
    Effect.mapError((cause) => unreachable(connection.baseUrl, cause)),
  );

  if (status >= 300 && status < 400 && location !== undefined && URL.canParse(location, url)) {
    // Without the rest of the address, which can repeat what was sent.
    const { origin } = new URL(location, url);

    return yield* userError(`The server redirects to ${origin}. Set the base URL to it.`);
  }

  if (status < 200 || status > 299) {
    return yield* userError(refusedMessage(status, new TextDecoder().decode(bytes)));
  }

  return bytes;
});

export const requestJson = Effect.fn("cli.request_json")(function* <A, I>(
  request: ApiRequest,
  schema: Schema.Codec<A, I>,
) {
  const bytes = yield* requestBytes(request);

  return yield* Schema.decodeEffect(JsonTextSchema)(new TextDecoder().decode(bytes)).pipe(
    Effect.flatMap(Schema.decodeUnknownEffect(schema)),
    Effect.mapError((cause) => userError("The server sent an unexpected answer.", cause)),
  );
});

export const printJson = (value: Schema.Json): Effect.Effect<void> =>
  Console.log(JSON.stringify(value, null, 2));

export const requestAndPrint = (request: ApiRequest) =>
  Effect.flatMap(requestJson(request, Schema.Json), printJson);
