import { Effect } from "effect";
import type { ServerPlugin } from "../plugins.js";

const recreate = new WeakMap<ServerPlugin, () => ServerPlugin>();
const active = new WeakSet<ServerPlugin>();

export const perServer = <Args extends readonly unknown[], Plugin extends ServerPlugin>(
  make: (...args: Args) => Plugin,
) => (...args: Args): Plugin => {
  const plugin = make(...args);

  recreate.set(plugin, () => make(...args));

  return plugin;
};

// Keep the original handle (including getTransport) for its caller. Only a
// concurrent start needs new closures for the built-in plugin's mutable state.
const claimPlugin = (plugin: ServerPlugin) =>
  Effect.acquireRelease(
    Effect.sync(() => {
      const copy = recreate.get(plugin);

      if (copy === undefined) {
        return plugin;
      }

      if (active.has(plugin)) {
        return copy();
      }

      active.add(plugin);

      return plugin;
    }),
    (claimed) =>
      Effect.sync(() => {
        active.delete(claimed);
      }),
  );

export const claimPlugins = (plugins: readonly ServerPlugin[]) =>
  Effect.forEach(plugins, claimPlugin, { concurrency: 1 });
