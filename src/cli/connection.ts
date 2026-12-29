import { Config, Effect, Option, Schema } from "effect";
import { CliError, Flag, GlobalFlag } from "effect/cli";
import { formatSchemaError, PrincipalSchema } from "../core/schemas.js";
import type { Principal } from "../core/schemas.js";
import { buildConnection, requestHeaders } from "../sdk/transport.js";
import type { SdkConnection } from "../sdk/transport.js";

const EXAMPLE = '{"actorId":"…","orgId":"…","scopes":["message:append"],"provider":"cli"}';

export const BaseUrlFlag = GlobalFlag.Setting("base-url")({
  flag: Flag.String("base-url").pipe(
    Flag.withDescription("The server. Default: $MESSAGE_LAYER_BASE_URL or http://127.0.0.1:3000"),
    Flag.withFallbackConfig(
      Config.NonEmptyString("MESSAGE_LAYER_BASE_URL").pipe(
        Config.withDefault("http://127.0.0.1:3000"),
      ),
    ),
  ),
});

export const PrincipalFlag = GlobalFlag.Setting("principal")({
  flag: Flag.String("principal").pipe(
    Flag.withDescription(`Who acts, as JSON: ${EXAMPLE}. Default: $MESSAGE_LAYER_PRINCIPAL`),
    Flag.withFallbackConfig(Config.NonEmptyString("MESSAGE_LAYER_PRINCIPAL")),
    Flag.optional,
  ),
});

const decodePrincipal = Schema.decodeEffect(Schema.fromJsonString(PrincipalSchema));

const readPrincipal = Effect.gen(function* () {
  const text = yield* PrincipalFlag;

  if (Option.isNone(text)) {
    return undefined;
  }

  return yield* decodePrincipal(text.value).pipe(
    Effect.mapBoth({
      onSuccess: (principal): Principal => ({ ...principal, scopes: [...principal.scopes] }),
      onFailure: (cause) =>
        CliError.UserError.make({
          cause,
          userMessage: `The principal has to be JSON like ${EXAMPLE}. ${formatSchemaError(cause)}`,
        }),
    }),
  );
});

export const readConnection: Effect.Effect<
  SdkConnection,
  CliError.UserError | Config.ConfigError,
  typeof BaseUrlFlag.Identifier | typeof PrincipalFlag.Identifier
> = Effect.gen(function* () {
  const baseUrl = yield* BaseUrlFlag;

  // A path appended to a query or a fragment would not reach the route it names.
  if (!/^https?:\/\/[^?#]+$/u.test(baseUrl) || !URL.canParse(baseUrl)) {
    return yield* CliError.UserError.make({
      cause: undefined,
      userMessage: "The base URL has to start with http:// or https://, without a query or a fragment.",
    });
  }

  const principal = yield* readPrincipal;

  // No flags for these: other users of the machine can read the arguments of a process.
  const apiKey = yield* Config.Redacted("MESSAGE_LAYER_API_KEY").pipe(Config.option);

  const apiKeyHeader = yield* Config.NonEmptyString("MESSAGE_LAYER_API_KEY_HEADER").pipe(
    Config.option,
  );

  const connection = buildConnection({
    baseUrl,
    principal,
    apiKey: Option.getOrUndefined(apiKey),
    apiKeyHeader: Option.getOrUndefined(apiKeyHeader),
  });

  yield* Effect.try({
    try: () => requestHeaders(connection, {}),
    // Without the cause, whose message can contain the API key.
    catch: () =>
      CliError.UserError.make({
        cause: undefined,
        userMessage: "The principal or the API key has characters that a header can't contain.",
      }),
  });

  return connection;
});

export const requirePrincipal = (
  connection: SdkConnection,
): Effect.Effect<Principal, CliError.UserError> =>
  connection.principal === undefined
    ? Effect.fail(
        CliError.UserError.make({
          cause: undefined,
          userMessage: `This command needs a principal. Set MESSAGE_LAYER_PRINCIPAL or pass --principal: ${EXAMPLE}.`,
        }),
      )
    : Effect.succeed(connection.principal);
