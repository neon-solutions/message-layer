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
  "connections" | "maxArtifactBytes" | "timeoutMs"
> & {
  /** Defaults to the `CONNECT_PRIVATE_KEY` environment variable. */
  readonly privateKey?: string;
  /** Path that receives deliveries. Defaults to `/connect`. */
  readonly mountPath?: string;
  /** How often undelivered messages are retried. Defaults to 30 seconds. */
  readonly retryIntervalMs?: number;
};

export const connectPlugin = (options: ConnectPluginOptions): ServerPlugin => {
  let connect: Connect | null = null;
  let timer: NodeJS.Timeout | undefined = undefined;

  return {
    name: "connect",
    schemaSql: { name: "connect", sql: CONNECT_SCHEMA_SQL },
    registerRoutes: async (ctx) => {
      const privateKey = options.privateKey ?? ctx.env.CONNECT_PRIVATE_KEY;

      if (privateKey === undefined) {
        throw new Error("connect requires privateKey (or CONNECT_PRIVATE_KEY)");
      }

      const started = await createConnect({
        db: ctx.db,
        service: ctx.service,
        logger: ctx.logger,
        privateKey,
        connections: options.connections,
        maxArtifactBytes: options.maxArtifactBytes,
        timeoutMs: options.timeoutMs,
      });

      ctx.app.post(options.mountPath ?? "/connect", async (c) => started.fetch(c.req.raw));
      timer = setInterval(() => void started.flush(), options.retryIntervalMs ?? 30_000);
      connect = started;
      void started.flush();
    },
    onEvent: async (event) => {
      if (event.type === "message.appended") {
        await connect?.flush();
      }
    },
    dispose: async () => {
      clearInterval(timer);
      await connect?.flush();
    },
  };
};
