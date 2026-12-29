import { perServer } from "./per-server.js";
import type { ServerPlugin } from "../plugins.js";
import { createConnect } from "./connect/connect.js";
import type { Connect, ConnectOptions } from "./connect/connect.js";
import { CONNECT_SCHEMA_SQL } from "./connect/schemas.js";

export { createConnect, migrateConnect } from "./connect/connect.js";

export type { Connect, ConnectOptions, ConnectStatus } from "./connect/connect.js";

export type { ConnectConnection } from "./connect/schemas.js";

export { generateConnectKeyPair } from "./connect/signing.js";

export type { ConnectKeyPair } from "./connect/signing.js";

export type ConnectPluginOptions = Pick<
  ConnectOptions,
  "connections" | "maxArtifactBytes" | "retryIntervalMs" | "timeoutMs"
> & {
  /** Defaults to the `CONNECT_PRIVATE_KEY` environment variable. */
  readonly privateKey?: string;
  /** Path that receives deliveries. Defaults to `/connect`. */
  readonly mountPath?: string;
};

const SHARED_EVENTS: ReadonlySet<string> = new Set([
  "message.appended",
  "message.edited",
  "message.redacted",
]);

const makePlugin = (options: ConnectPluginOptions): ServerPlugin => {
  let connect: Connect | null = null;
  let timer: NodeJS.Timeout | undefined = undefined;

  return {
    name: "connect",
    schemaSql: { name: "connect", sql: CONNECT_SCHEMA_SQL },
    registerRoutes: async (ctx) => {
      const privateKey = options.privateKey ?? ctx.env.CONNECT_PRIVATE_KEY;

      if (privateKey === undefined) {
        throw new Error("connect: set privateKey or CONNECT_PRIVATE_KEY, from generateConnectKeyPair()");
      }

      const started = await createConnect({
        db: ctx.db,
        service: ctx.service,
        logger: ctx.logger,
        privateKey,
        connections: options.connections,
        maxArtifactBytes: options.maxArtifactBytes,
        timeoutMs: options.timeoutMs,
        retryIntervalMs: options.retryIntervalMs,
      });

      ctx.app.post(options.mountPath ?? "/connect", async (c) => started.fetch(c.req.raw));
      timer = setInterval(() => void started.retry(), options.retryIntervalMs ?? 30_000);
      connect = started;
      void started.flush();
    },
    onEvent: async (event) => {
      if (SHARED_EVENTS.has(event.type)) {
        await connect?.retry();
      }
    },
    dispose: async () => {
      clearInterval(timer);
      await connect?.stop();
    },
  };
};

export const connectPlugin = perServer(makePlugin);
