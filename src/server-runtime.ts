import { createServer } from "node:http";
import type { Server as HttpServer, RequestListener } from "node:http";
import { NodeHttpServer } from "@effect/platform-node";
import { Effect, Exit, Predicate, Schema, Scope } from "effect";
import { loadServerConfig } from "./config.js";
import type { ServerConfig } from "./config.js";
import { connect } from "./db.js";
import type { SqlDatabase } from "./db.js";
import { InProcessEventBus } from "./event-bus.js";
import type { EventBus } from "./event-bus.js";
import { createApp, registerNodeRequestAbortSignal, toEffectWebHandler } from "./http.js";
import {
  applyPluginSchemas,
  applyPluginsToApp,
  notifyPluginsServerBound,
  resolvePlugins,
} from "./plugins.js";
import type { PluginLogger } from "./plugins.js";
import { MessageLayer } from "./service.js";
import type { MessageLayerService } from "./service.js";
import { createStorageAdapter } from "./storage.js";
import type { StorageAdapter, StorageConfig } from "./storage.js";

export type StartServerOptions = {
  config?: ServerConfig;
  db?: SqlDatabase;
  storage?: StorageAdapter;
  logger?: PluginLogger;
  env?: NodeJS.ProcessEnv;
  port?: number;
};

const OPTION_KEYS = {
  config: true,
  db: true,
  storage: true,
  logger: true,
  env: true,
  port: true,
} satisfies Record<keyof StartServerOptions, true>;

const CONFIG_KEYS = {
  port: true,
  storage: true,
  artifacts: true,
  plugins: true,
} satisfies Record<keyof ServerConfig, true>;

const STORAGE_KEYS = { adapter: true, path: true } satisfies Record<
  keyof ServerConfig["storage"],
  true
>;

const ARTIFACT_KEYS = {
  kind: true,
  basePath: true,
  s3Options: true,
  maxBytes: true,
} satisfies Record<keyof StorageConfig, true>;

const optionKeys = Object.keys(OPTION_KEYS);

const PLUGINS_HINT =
  '"plugins" belongs in config: startServer({ config: { ...defaultServerConfig(), plugins } }).';

const unknownKeys = (keys: readonly string[], known: readonly string[]): string[] =>
  keys.filter((key) => !known.includes(key));

const unknownOptionsError = (keys: readonly string[], hint: string): Error =>
  new Error(
    `startServer got the unknown option${keys.length === 1 ? "" : "s"} ${keys.map((key) => `"${key}"`).join(", ")}. ${hint}`,
  );

// TypeScript catches these, and JavaScript callers would get a server without the plugins that they
// passed, auth included.
const rejectUnknownOptions = (options: StartServerOptions): void => {
  const unknown = unknownKeys(Object.keys(options), optionKeys);

  if (unknown.length > 0) {
    const hint = unknown.includes("plugins") ? `${PLUGINS_HINT} ` : "";

    throw unknownOptionsError(unknown, `${hint}It takes ${optionKeys.join(", ")}.`);
  }

  if (options.config === undefined) {
    return;
  }

  const { config } = options;

  // JavaScript callers that pass db leave out config.storage, and the spreads allow that.
  const parts = [
    { path: "config", keys: Object.keys(config), known: Object.keys(CONFIG_KEYS) },
    {
      path: "config.storage",
      keys: Object.keys({ ...config.storage }),
      known: Object.keys(STORAGE_KEYS),
    },
    {
      path: "config.artifacts",
      keys: Object.keys({ ...config.artifacts }),
      known: Object.keys(ARTIFACT_KEYS),
    },
  ];

  for (const { path, keys, known } of parts) {
    const unknownInPart = unknownKeys(keys, known);

    if (unknownInPart.length > 0) {
      throw unknownOptionsError(
        unknownInPart.map((key) => `${path}.${key}`),
        `${path} takes ${known.join(", ")}.`,
      );
    }
  }
};

const resolveConfig = (options: StartServerOptions, env: NodeJS.ProcessEnv): ServerConfig => {
  rejectUnknownOptions(options);

  return options.config ?? loadServerConfig(env);
};

export type RunningServer = {
  config: ServerConfig;
  service: MessageLayerService;
  bus: EventBus;
  db: SqlDatabase;
  port: number;
  address: string;
  httpServer: HttpServer;
  disposePlugins: () => Promise<void>;
  close: () => Promise<void>;
};

const S3OptionsSchema = Schema.Struct({
  bucket: Schema.String.check(Schema.isMinLength(1)),
  region: Schema.optional(Schema.String),
  endpoint: Schema.optional(Schema.String),
  forcePathStyle: Schema.optional(Schema.Boolean),
  credentials: Schema.optional(
    Schema.Struct({
      accessKeyId: Schema.String,
      secretAccessKey: Schema.String,
      sessionToken: Schema.optional(Schema.String),
    }),
  ),
  maxBytes: Schema.optional(Schema.Finite),
});

const resolveStorageAdapter = async (config: StorageConfig): Promise<StorageAdapter> => {
  if (config.kind === "s3") {
    const { S3StorageAdapter } = await import("./storage/s3.js");

    const s3Opts = await Schema.decodeUnknownPromise(S3OptionsSchema, {
      onExcessProperty: "error",
    })(config.s3Options);

    return new S3StorageAdapter(s3Opts);
  }

  return createStorageAdapter(config);
};

const listenServer = async (server: HttpServer, port: number): Promise<void> => {
  const { promise, resolve, reject } = Promise.withResolvers<undefined>();

  const onError = (err: Error) => {
    reject(err);
  };

  server.once("error", onError);
  server.listen(port, () => {
    server.off("error", onError);
    resolve(undefined);
  });

  await promise;
};

const closeServer = async (server: HttpServer): Promise<void> => {
  const { promise, resolve, reject } = Promise.withResolvers<undefined>();

  server.close((err) => {
    if (err === undefined) {
      resolve(undefined);
    } else {
      reject(err);
    }
  });

  await promise;
};

const createHttpServer = (nodeHandler: RequestListener): HttpServer =>
  createServer((req, res) => {
    const controller = new AbortController();

    const abortOnDisconnect = () => {
      if (!res.writableEnded) {
        controller.abort();
      }
    };

    const unregisterAbortSignal = registerNodeRequestAbortSignal(req, controller.signal);

    res.once("close", () => {
      unregisterAbortSignal();
      abortOnDisconnect();
    });
    req.once("aborted", abortOnDisconnect);
    nodeHandler(req, res);
  });

export const isUnclaimedUpgradeSocket = (socket: {
  readonly destroyed: boolean;
  readonly writable: boolean;
  readonly bytesWritten?: unknown;
  readonly listenerCount: (event: string) => number;
}): boolean => {
  const bytesWritten =
    "bytesWritten" in socket && Predicate.isNumber(socket.bytesWritten) ? socket.bytesWritten : 0;

  return (
    !socket.destroyed &&
    socket.writable &&
    bytesWritten === 0 &&
    socket.listenerCount("data") === 0
  );
};

const attachUnclaimedUpgradeFallback = (httpServer: HttpServer): void => {
  // Only intercept upgrades when a plugin registered an upgrade listener; otherwise Node serves
  // requests with headers like `Upgrade: h2c` as normal HTTP.
  if (httpServer.listenerCount("upgrade") === 0) {
    return;
  }

  // Close upgrade sockets that no plugin claimed so clients fail fast instead of hanging.
  httpServer.on("upgrade", (_req, socket) => {
    setImmediate(() => {
      if (isUnclaimedUpgradeSocket(socket)) {
        socket.write("HTTP/1.1 404 Not Found\r\nConnection: close\r\nContent-Length: 0\r\n\r\n");
        socket.destroy();
      }
    });
  });
};

export const resolveBoundPort = (httpServer: HttpServer, fallbackPort: number): number => {
  const address = httpServer.address();

  return address !== null &&
    Predicate.isObject(address) &&
    "port" in address &&
    Predicate.isNumber(address.port)
    ? address.port
    : fallbackPort;
};

export const createServerMainProgram = (options?: StartServerOptions) =>
  Effect.scoped(
    Effect.gen(function* () {
      const server = yield* Effect.acquireRelease(
        Effect.promise(async () => startServer(options)),
        (running) => Effect.promise(async () => running.close()),
      );

      const wsEnabled = server.config.plugins.some((plugin) =>
        Predicate.isString(plugin) ? plugin === "websocket" : plugin.name === "websocket",
      );

      yield* Effect.logInfo(
        `message-layer listening on ${server.address} adapter=${server.config.storage.adapter} ws=${wsEnabled ? "on" : "off"}`,
      );

      return yield* Effect.never;
    }),
  );

export const startServer = async (options: StartServerOptions = {}): Promise<RunningServer> => {
  const env = options.env ?? process.env;
  const config = resolveConfig(options, env);
  const plugins = resolvePlugins(config.plugins);

  const logger: PluginLogger =
    options.logger ??
    ((msg) => {
      console.log(msg);
    });

  // Before the database, which a start that fails on its options would leave open.
  const storage = options.storage ?? (await resolveStorageAdapter(config.artifacts));
  const db = options.db ?? (await connect(config.storage.path, config.storage.adapter));

  const bus = new InProcessEventBus((m) => {
    logger(`[event-bus] ${m}`);
  });

  const service = new MessageLayer(db, {
    bus,
    storage,
    maxArtifactBytes: config.artifacts.maxBytes,
  });

  const app = createApp(service);

  await applyPluginSchemas(db, plugins, logger);

  const disposePlugins = await applyPluginsToApp(
    { app, db, service, bus, logger, env, config },
    plugins,
  );

  const serverScope = Scope.makeUnsafe();

  const nodeHandler = await service.runtime.runPromise(
    NodeHttpServer.makeHandler(toEffectWebHandler(app), { scope: serverScope }),
  );

  const httpServer = createHttpServer(nodeHandler);

  const port = options.port ?? config.port;

  await listenServer(httpServer, port);
  await notifyPluginsServerBound(plugins, httpServer);
  attachUnclaimedUpgradeFallback(httpServer);

  const resolvedPort = resolveBoundPort(httpServer, port);

  return {
    config,
    service,
    bus,
    db,
    port: resolvedPort,
    address: `http://127.0.0.1:${resolvedPort}`,
    httpServer,
    disposePlugins,
    close: async () => {
      await disposePlugins();
      await closeServer(httpServer);
      await service.runtime.runPromise(Scope.close(serverScope, Exit.void));
      await app.dispose();
      await service.dispose();

      if (options.db === undefined) {
        await db.close?.();
      }
    },
  };
};
