import type { Server as HttpServer } from "node:http";
import { Effect, Exit, Predicate, Result, Schema } from "effect";
import type { ServerConfig } from "./config.js";
import { formatSchemaError, NonNegativeIntSchema, PositiveIntSchema } from "./core/schemas.js";
import type { JsonObject } from "./core/schemas.js";
import type { SqlDatabase } from "./db.js";
import type { EventBus } from "./event-bus.js";
import type { MessageLayerHttpApp } from "./http/app.js";
import { apiKeyAuthPlugin } from "./plugins/api-key-auth.js";
import { ConnectConnectionSchema } from "./plugins/connect/schemas.js";
import { connectPlugin } from "./plugins/connect.js";
import { durableStreamsStoragePlugin } from "./plugins/durable-streams-storage.js";
import { durableStreamsPlugin } from "./plugins/durable-streams.js";
import { eventLoggerPlugin } from "./plugins/event-logger.js";
import { healthMetaPlugin } from "./plugins/health-meta.js";
import { memoryPlugin } from "./plugins/memory.js";
import { neonDurableStreamsPlugin } from "./plugins/neon-durable-streams.js";
import { principalTokenAuthPlugin } from "./plugins/principal-token-auth.js";
import { requestLoggingPlugin } from "./plugins/request-logging.js";
import { searchPlugin } from "./plugins/search.js";
import { telegramBridgePlugin } from "./plugins/telegram-bridge.js";
import { webhookPlugin } from "./plugins/webhooks.js";
import { websocketOptions } from "./plugins/websocket-runtime.js";
import { websocketPlugin } from "./plugins/websocket.js";
import type { MessageLayerService } from "./service.js";
import type { DomainEvent } from "./types.js";

export type PluginLogger = (message: string) => void;

export type FetchHandler = (request: Request, ...args: unknown[]) => Promise<Response> | Response;

export type FetchWrapper = (next: FetchHandler) => FetchHandler;

export type PluginRuntimeContext = {
  readonly app: MessageLayerHttpApp;
  readonly db: SqlDatabase;
  readonly service: MessageLayerService;
  readonly bus: EventBus;
  readonly config: ServerConfig;
  readonly logger: PluginLogger;
  readonly env: NodeJS.ProcessEnv;
  readonly wrapFetch: (wrapper: FetchWrapper) => void;
};

export type PluginSchemaDef = {
  readonly name: string;
  readonly sql: readonly string[];
};

export type ServerPlugin = {
  readonly name: string;
  readonly schemaSql?: PluginSchemaDef | readonly PluginSchemaDef[];
  readonly setup?: (ctx: PluginRuntimeContext) => void | Promise<void>;
  readonly registerRoutes?: (ctx: PluginRuntimeContext) => void | Promise<void>;
  readonly onEvent?: (event: DomainEvent, ctx: PluginRuntimeContext) => void | Promise<void>;
  readonly onServerBound?: (server: HttpServer) => void | Promise<void>;
  readonly dispose?: () => void | Promise<void>;
};

export type PluginFactory = (options?: JsonObject) => ServerPlugin;

const RequestLoggingOptionsSchema = Schema.Struct({
  prefix: Schema.optional(Schema.String),
});

const HealthMetaOptionsSchema = Schema.Struct({
  version: Schema.optional(Schema.String),
  includeAdapter: Schema.optional(Schema.Boolean),
});

const ApiKeyOptionsSchema = Schema.Struct({
  headerName: Schema.optional(Schema.String),
  envKey: Schema.optional(Schema.String),
  protectedPrefixes: Schema.Array(Schema.String).pipe(Schema.optional),
  strict: Schema.optional(Schema.Boolean),
});

const WebSocketOptionsSchema = Schema.Struct({
  path: Schema.optional(Schema.String),
});

const NeonDurableStreamsOptionsSchema = Schema.Struct({
  connectionString: Schema.optional(Schema.String),
  schema: Schema.optional(Schema.String),
  environmentId: Schema.optional(Schema.String),
  basePath: Schema.optional(Schema.String),
  publicBaseUrl: Schema.optional(Schema.String),
  allowedOrigins: Schema.Array(Schema.String).pipe(Schema.optional),
  maxLiveSessionMs: Schema.optional(Schema.Finite),
  autoMigrate: Schema.optional(Schema.Boolean),
});

const ConnectPluginOptionsSchema = Schema.Struct({
  connections: Schema.Array(ConnectConnectionSchema),
  privateKey: Schema.optional(Schema.String),
  mountPath: Schema.optional(Schema.String),
  retryIntervalMs: Schema.optional(PositiveIntSchema),
  maxArtifactBytes: Schema.optional(NonNegativeIntSchema),
  timeoutMs: Schema.optional(PositiveIntSchema),
});

const EventLoggerOptionsSchema = Schema.Struct({
  prefix: Schema.optional(Schema.String),
});

const PrincipalTokenAuthOptionsSchema = Schema.Struct({
  envKey: Schema.optional(Schema.String),
  queryName: Schema.optional(Schema.String),
  injectApiKey: Schema.optional(Schema.Boolean),
  apiKeyEnvKey: Schema.optional(Schema.String),
  apiKeyHeader: Schema.optional(Schema.String),
  protectedPrefixes: Schema.Array(Schema.String).pipe(Schema.optional),
  replayWindowSeconds: Schema.optional(Schema.Finite),
});

const WebhookOptionsSchema = Schema.Struct({
  mountPath: Schema.optional(Schema.String),
  timeoutMs: Schema.optional(Schema.Finite),
  defaultSecret: Schema.optional(Schema.String),
  allowPrivateNetworks: Schema.optional(Schema.Boolean),
});

const DurableStreamsOptionsSchema = Schema.Struct({
  mountPath: Schema.optional(Schema.String),
  longPollTimeoutMs: Schema.optional(Schema.Finite),
});

const TelegramBridgeOptionsSchema = Schema.Struct({
  mountPath: Schema.optional(Schema.String),
  telegramApiBaseUrl: Schema.optional(Schema.String),
  requestTimeoutMs: Schema.optional(Schema.Finite),
  publicBaseUrl: Schema.optional(Schema.String),
  webhookSecretSigningKey: Schema.optional(Schema.String),
});

const rejectOptions = (pluginName: string, exportName: string, raw: JsonObject | undefined): void => {
  const keys = Object.keys(raw ?? {});

  if (keys.length > 0) {
    throw new Error(
      `plugin "${pluginName}" takes no options by name, and got ${keys.map((key) => `"${key}"`).join(", ")}. Pass ${exportName}({ ... }) in config.plugins instead`,
    );
  }
};

const decodeOptional = <A, I>(
  pluginName: string,
  schema: Schema.Codec<A, I>,
  raw: JsonObject | undefined,
): A | undefined => {
  if (raw === undefined) {
    return undefined;
  }

  const decoded = Schema.decodeUnknownResult(schema, { onExcessProperty: "error" })(raw);

  if (Result.isFailure(decoded)) {
    throw new Error(
      `invalid options for plugin "${pluginName}": ${formatSchemaError(decoded.failure)}`,
    );
  }

  return decoded.success;
};

const runSequentially = async <T>(
  items: readonly T[],
  fn: (item: T) => Promise<void> | void,
): Promise<void> => {
  await items.reduce<Promise<void>>(
    async (prev, item) => {
      await prev;
      await fn(item);
    },
    Promise.resolve(),
  );
};

export const builtInPluginFactories = {
  "request-logging": (options?: JsonObject) =>
    requestLoggingPlugin(decodeOptional("request-logging", RequestLoggingOptionsSchema, options)),
  "health-meta": (options?: JsonObject) =>
    healthMetaPlugin(decodeOptional("health-meta", HealthMetaOptionsSchema, options)),
  "api-key-header-auth": (options?: JsonObject) => {
    const opts = decodeOptional("api-key-header-auth", ApiKeyOptionsSchema, options);

    return apiKeyAuthPlugin(
      opts === undefined
        ? undefined
        : {
            headerName: opts.headerName,
            envKey: opts.envKey,
            protectedPrefixes:
              opts.protectedPrefixes === undefined ? undefined : [...opts.protectedPrefixes],
            strict: opts.strict,
          },
    );
  },
  "principal-token-auth": (options?: JsonObject) => {
    const opts = decodeOptional("principal-token-auth", PrincipalTokenAuthOptionsSchema, options);

    return principalTokenAuthPlugin(
      opts === undefined
        ? undefined
        : {
            envKey: opts.envKey,
            queryName: opts.queryName,
            injectApiKey: opts.injectApiKey,
            apiKeyEnvKey: opts.apiKeyEnvKey,
            apiKeyHeader: opts.apiKeyHeader,
            protectedPrefixes:
              opts.protectedPrefixes === undefined ? undefined : [...opts.protectedPrefixes],
            replayWindowSeconds: opts.replayWindowSeconds,
          },
    );
  },
  "event-logger": (options?: JsonObject) =>
    eventLoggerPlugin(decodeOptional("event-logger", EventLoggerOptionsSchema, options)),
  memory: (options?: JsonObject) => {
    rejectOptions("memory", "memoryPlugin", options);

    return memoryPlugin();
  },
  search: (options?: JsonObject) => {
    rejectOptions("search", "searchPlugin", options);

    return searchPlugin();
  },
  webhooks: (options?: JsonObject) =>
    webhookPlugin(decodeOptional("webhooks", WebhookOptionsSchema, options)),
  "durable-streams": (options?: JsonObject) =>
    durableStreamsPlugin(decodeOptional("durable-streams", DurableStreamsOptionsSchema, options)),
  "durable-streams-storage": (options?: JsonObject) =>
    durableStreamsStoragePlugin(
      decodeOptional("durable-streams-storage", DurableStreamsOptionsSchema, options),
    ),
  "neon-durable-streams": (options?: JsonObject) =>
    neonDurableStreamsPlugin(
      decodeOptional("neon-durable-streams", NeonDurableStreamsOptionsSchema, options),
    ),
  websocket: (options?: JsonObject) =>
    websocketPlugin(decodeOptional("websocket", WebSocketOptionsSchema, options)),
  "telegram-bridge": (options?: JsonObject) =>
    telegramBridgePlugin(decodeOptional("telegram-bridge", TelegramBridgeOptionsSchema, options)),
  connect: (options?: JsonObject) =>
    connectPlugin(
      decodeOptional("connect", ConnectPluginOptionsSchema, options) ?? { connections: [] },
    ),
} satisfies Record<string, PluginFactory>;

const builtInFactoryMap: ReadonlyMap<string, PluginFactory> = new Map(
  Object.entries(builtInPluginFactories),
);

export type PluginSpec =
  | string
  | { readonly name: string; readonly options?: JsonObject }
  | ServerPlugin;

const INSTANCE_KEYS = [
  "setup",
  "registerRoutes",
  "onEvent",
  "onServerBound",
  "dispose",
  "schemaSql",
] as const satisfies readonly (keyof ServerPlugin)[];

const isPluginInstance = (spec: PluginSpec): spec is ServerPlugin =>
  INSTANCE_KEYS.some((key) => Predicate.hasProperty(spec, key) && spec[key] !== undefined);

const rejectUnknownEntryKeys = (spec: { readonly name: string }): void => {
  const unknown = Object.keys(spec).filter((key) => key !== "name" && key !== "options");

  if (unknown.length > 0) {
    throw new Error(
      `plugin "${spec.name}" got the unknown key${unknown.length === 1 ? "" : "s"} ${unknown.map((key) => `"${key}"`).join(", ")}. An entry by name takes name and options`,
    );
  }
};

const lookupBuiltInFactory = (name: string): PluginFactory | undefined =>
  builtInFactoryMap.get(name);

export const instantiatePlugins = (specs: readonly PluginSpec[]): ServerPlugin[] =>
  specs.map((spec) => {
    if (isPluginInstance(spec)) {
      // Each server owns the handle it binds, even when callers reuse the same config.
      const websocket = websocketOptions.get(spec);

      return websocket === undefined ? spec : websocketPlugin(websocket);
    }

    if (!Predicate.isString(spec)) {
      rejectUnknownEntryKeys(spec);
    }

    const name = Predicate.isString(spec) ? spec : spec.name;
    const options = Predicate.isString(spec) ? undefined : spec.options;
    const factory = lookupBuiltInFactory(name);

    if (factory === undefined) {
      throw new Error(`unknown plugin: ${name}`);
    }

    return factory(options);
  });

export const resolvePlugins = (specs: readonly PluginSpec[]): ServerPlugin[] =>
  instantiatePlugins(specs);

export const applyPluginsToApp = async (
  ctx: Omit<PluginRuntimeContext, "wrapFetch">,
  plugins: readonly ServerPlugin[],
): Promise<() => Promise<void>> => {
  let currentFetch: FetchHandler = ctx.app.fetch.bind(ctx.app);

  const runtimeCtx: PluginRuntimeContext = {
    ...ctx,
    wrapFetch: (wrapper) => {
      currentFetch = wrapper(currentFetch);
      ctx.app.fetch = currentFetch;
    },
  };

  const cleanup: Effect.Effect<void>[] = [];

  const dispose = Effect.forEach(cleanup, Effect.exit, { concurrency: 1 }).pipe(
    Effect.flatMap(Exit.asVoidAll),
  );

  const subscribe = (plugin: ServerPlugin) => {
    if (plugin.onEvent !== undefined) {
      const handler = plugin.onEvent.bind(plugin);

      const unsubscribe = ctx.bus.subscribe(async (event) => {
        await handler(event, runtimeCtx);
      });

      cleanup.push(Effect.sync(unsubscribe));
    }
  };

  const setup = Effect.promise(async () => {
    for (const plugin of plugins) {
      subscribe(plugin);
    }

    await runSequentially(plugins, async (plugin) => {
      cleanup.push(Effect.promise(async () => plugin.dispose?.()));
      await plugin.setup?.(runtimeCtx);
    });

    await runSequentially(plugins, async (plugin) => {
      await plugin.registerRoutes?.(runtimeCtx);
    });
  });

  const release = await ctx.service.runtime.runPromise(
    setup.pipe(Effect.onError(() => dispose), Effect.andThen(Effect.cached(dispose))),
  );

  return async () => ctx.service.runtime.runPromise(release);
};

export const notifyPluginsServerBound = async (
  plugins: readonly ServerPlugin[],
  server: HttpServer,
): Promise<void> => {
  await runSequentially(plugins, async (plugin) => {
    await plugin.onServerBound?.(server);
  });
};

const isSchemaDefList = (
  value: PluginSchemaDef | readonly PluginSchemaDef[],
): value is readonly PluginSchemaDef[] => Array.isArray(value);

const normalizeSchemaDefs = (
  schemaSql: PluginSchemaDef | readonly PluginSchemaDef[] | undefined,
): readonly PluginSchemaDef[] => {
  if (schemaSql === undefined) {
    return [];
  }

  return isSchemaDefList(schemaSql) ? schemaSql : [schemaSql];
};

export const applyPluginSchemas = async (
  db: SqlDatabase,
  plugins: readonly ServerPlugin[],
  logger: PluginLogger = () => undefined,
): Promise<void> => {
  await runSequentially(plugins, async (plugin) => {
    const defs = normalizeSchemaDefs(plugin.schemaSql);

    await runSequentially(defs, async (def) => {
      await runSequentially(def.sql, async (statement) => {
        const sql = statement.trim();

        if (sql.length > 0) {
          await db.query(sql);
        }
      });

      logger(`[plugin-schema] ${plugin.name}/${def.name} applied`);
    });
  });
};
