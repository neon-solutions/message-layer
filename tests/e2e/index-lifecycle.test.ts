import { assert, describe, expect, it, onTestFinished } from "vitest";
import type { ServerConfig } from "../../src/config.js";
import { createPgliteDatabase } from "../../src/db.js";
import type { SqlDatabase } from "../../src/db.js";
import { InProcessEventBus } from "../../src/event-bus.js";
import { createApp } from "../../src/http.js";
import { applyPluginSchemas, applyPluginsToApp } from "../../src/plugins.js";
import type { FetchWrapper, ServerPlugin } from "../../src/plugins.js";
import { memoryPlugin } from "../../src/plugins/memory.js";
import { postgresSearch, searchPlugin } from "../../src/plugins/search.js";
import type { SearchIndexFactory } from "../../src/plugins/search.js";
import { MessageLayerClient } from "../../src/sdk/index.js";
import { startServer } from "../../src/server-runtime.js";
import { MessageLayer } from "../../src/service.js";
import { bootstrapOrg } from "../helpers/harness.js";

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
  it.each(["port binding", "memory setup"] as const)(
    "keeps the original memory and search indexes when a second server fails during %s",
    async (failure) => {
      const disposed: string[] = [];
      let original: SqlDatabase | undefined = undefined;

      const index: SearchIndexFactory = async (ctx) => {
        original ??= ctx.db;
        const server = ctx.db === original ? "first" : "second";
        const active = await postgresSearch()(ctx);

        // Fail after subscription but before memory setup saves its release callback.
        if (failure === "memory setup" && server === "second" && ctx.table.name === "memory_units") {
          await ctx.db.query("ALTER TABLE memory_messages RENAME COLUMN waiting TO unavailable");
        }

        return {
          ...active,
          dispose: async () => {
            await active.dispose();
            disposed.push(`${server} ${ctx.table.name}`);
          },
        };
      };

      const config: ServerConfig = {
        port: 0,
        storage: { adapter: "pglite", path: "memory://" },
        artifacts: { kind: "memory" },
        plugins: [memoryPlugin({ index }), searchPlugin({ index })],
      };

      const first = await startServer({ config });
      const rolledBack =
        failure === "port binding"
          ? ["second memory_units", "second search_documents"]
          : ["second memory_units"];

      try {
        assert.instanceOf(first.bus, InProcessEventBus);
        expect(first.bus.listenerCount()).toBe(2);

        const second = startServer({ config, port: first.port });

        if (failure === "port binding") {
          await expect(second).rejects.toMatchObject({ code: "EADDRINUSE" });
        } else {
          await expect(second).rejects.toThrow(/waiting/u);
        }

        expect(disposed.toSorted()).toStrictEqual(rolledBack);
        expect(first.bus.listenerCount()).toBe(2);

        const { admin } = await bootstrapOrg(first.service);
        const client = new MessageLayerClient({ baseUrl: first.address, principal: admin });
        const { channelId } = await client.createChannel("updates", "public");

        await client.appendMessage({
          streamId: channelId,
          streamType: "channel",
          idempotencyKey: "after-rollback",
          parts: [{ type: "text", payload: { text: "orchid indigo" } }],
        });

        await expect
          .poll(async () => {
            const { hits } = await client.search("orchid");

            return hits.map((hit) => hit.entityType).toSorted();
          }, { timeout: 5000 })
          .toStrictEqual(["memory", "message"]);
        await expect(client.searchMemory("orchid")).resolves.toMatchObject({
          hits: [{ unit: { canonicalText: "orchid indigo" } }],
        });
      } finally {
        await first.close();
      }

      expect(first.bus.listenerCount()).toBe(0);
      expect(disposed.toSorted()).toStrictEqual([
        "first memory_units",
        "first search_documents",
        ...rolledBack,
      ]);
    },
  );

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
