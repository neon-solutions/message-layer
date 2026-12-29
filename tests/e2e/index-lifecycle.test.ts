import { describe, expect, it, onTestFinished } from "vitest";
import { createPgliteDatabase } from "../../src/db.js";
import { InProcessEventBus } from "../../src/event-bus.js";
import { createApp } from "../../src/http.js";
import { applyPluginSchemas, applyPluginsToApp } from "../../src/plugins.js";
import type { FetchWrapper, ServerPlugin } from "../../src/plugins.js";
import { memoryPlugin } from "../../src/plugins/memory.js";
import { postgresSearch, searchPlugin } from "../../src/plugins/search.js";
import { MessageLayer } from "../../src/service.js";

const prepare = async (plugin: ServerPlugin) => {
  const db = await createPgliteDatabase();
  const bus = new InProcessEventBus();
  const service = new MessageLayer(db, { bus });
  const app = createApp(service);

  onTestFinished(async () => {
    await app.dispose();
    await service.dispose();
    await db.close?.();
  });

  await applyPluginSchemas(db, [plugin]);

  return {
    db,
    bus,
    service,
    app,
    env: {},
    logger: console.error,
    config: {
      port: 0,
      storage: { adapter: "pglite" as const, path: "memory://" },
      artifacts: { kind: "memory" as const },
      plugins: [plugin],
    },
    wrapFetch: (wrap: FetchWrapper) => {
      app.fetch = wrap(app.fetch);
    },
  };
};

describe("index startup rollback", () => {
  it("keeps a standalone memory subscription until disposal", async () => {
    const plugin = memoryPlugin();
    const ctx = await prepare(plugin);

    await plugin.setup?.(ctx);

    expect(ctx.bus.listenerCount()).toBe(1);

    await plugin.dispose?.();

    expect(ctx.bus.listenerCount()).toBe(0);
  });

  it("releases the memory subscription and index if the waiting-stream query fails", async () => {
    const disposed: string[] = [];

    const plugin = memoryPlugin({
      index: async (ctx) => {
        const index = await postgresSearch()(ctx);

        // Break the query that runs after the event subscription is installed.
        await ctx.db.query("ALTER TABLE memory_messages RENAME COLUMN waiting TO unavailable");

        return {
          ...index,
          dispose: async () => {
            await index.dispose();
            disposed.push(ctx.table.name);
          },
        };
      },
    });

    const ctx = await prepare(plugin);

    await expect(plugin.setup?.(ctx)).rejects.toThrow(/waiting/u);
    expect(ctx.bus.listenerCount()).toBe(0);
    expect(disposed).toStrictEqual(["memory_units"]);

    await plugin.dispose?.();

    expect(disposed).toStrictEqual(["memory_units"]);
  });

  it("disposes a search index once across setup failure and plugin rollback", async () => {
    const disposed: string[] = [];
    const failure = new Error("initial indexing failed");

    const plugin = searchPlugin({
      index: async (ctx) => {
        const index = await postgresSearch()(ctx);

        return {
          ...index,
          documentsChanged: () => {
            index.documentsChanged();
            throw failure;
          },
          dispose: async () => {
            await index.dispose();
            disposed.push(ctx.table.name);
          },
        };
      },
    });

    const ctx = await prepare(plugin);

    await expect(applyPluginsToApp(ctx, [plugin])).rejects.toBe(failure);
    expect(ctx.bus.listenerCount()).toBe(0);
    expect(disposed).toStrictEqual(["search_documents"]);
  });
});
