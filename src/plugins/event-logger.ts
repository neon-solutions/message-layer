import { perServer } from "./per-server.js";
import type { ServerPlugin } from "../plugins.js";

export type EventLoggerOptions = {
  /** Prefix prepended to every log line. Defaults to `"[event]"`. */
  readonly prefix?: string;
};

const makePlugin = (options: EventLoggerOptions = {}): ServerPlugin => {
  const prefix = options.prefix ?? "[event]";
  let unsubscribe: (() => void) | undefined = undefined;

  return {
    name: "event-logger",
    setup: (ctx) => {
      unsubscribe = ctx.bus.subscribe((event) => {
        ctx.logger(
          `${prefix} ${event.type} org=${event.orgId} streamSeq=${event.streamSeq ?? "-"}`,
        );
      });
    },
    dispose: () => {
      unsubscribe?.();
    },
  };
};

export const eventLoggerPlugin = perServer(makePlugin);
