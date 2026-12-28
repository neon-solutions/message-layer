import { setTimeout } from "node:timers/promises";
import { beforeEach, expect, test } from "vitest";
import { connect, createPostgresDatabase } from "../src/db.js";
import { InProcessEventBus } from "../src/event-bus.js";
import { createApp } from "../src/http.js";
import { applyPluginsToApp } from "../src/plugins.js";
import { neonDurableStreamsPlugin } from "../src/plugins/neon-durable-streams.js";
import { MessageLayer } from "../src/service.js";
import { startLocalPostgresServer } from "./helpers/pg-wire-pglite.js";

// `pg` reports a lost connection as an "error" event, which ends the process when nobody listens.
// Vitest fails the run on one. tests/postgres/lost-connections.test.ts covers what happens to the
// writes on such a connection.

let postgres: Awaited<ReturnType<typeof startLocalPostgresServer>>;

beforeEach(async () => {
  postgres = await startLocalPostgresServer();
});

test("the server goes away while a connection is idle", async () => {
  const db = await createPostgresDatabase(postgres.connectionString);

  await postgres.close();

  // A pool that has seen the loss opens a new connection. One that hasn't reports the lost one.
  await setTimeout(200);
  await expect(db.query("SELECT 1")).rejects.toThrow("ECONNREFUSED");
  await db.close?.();
});

test("the server goes away during a transaction", async () => {
  const db = await createPostgresDatabase(postgres.connectionString);

  await expect(
    db.tx(async (tx) => {
      await postgres.close();
      await tx.query("SELECT 1");
    }),
  ).rejects.toThrow();

  await db.close?.();
});

test("the server goes away while a connection of the durable streams plugin is idle", async () => {
  const db = await connect();
  const bus = new InProcessEventBus();
  const service = new MessageLayer(db, { bus });
  const app = createApp(service);
  const logs: string[] = [];

  const disposePlugins = await applyPluginsToApp(
    {
      app,
      db,
      service,
      bus,
      logger: (message) => logs.push(message),
      env: {},
      config: {
        port: 0,
        storage: { adapter: "postgres", path: postgres.connectionString },
        artifacts: { kind: "memory" },
        plugins: [],
      },
    },
    [neonDurableStreamsPlugin({ autoMigrate: true })],
  );

  await postgres.close();

  await expect
    .poll(() => logs)
    .toContainEqual(
      expect.stringContaining("[neon-durable-streams] lost an idle Postgres connection: "),
    );

  await disposePlugins();
  await app.dispose();
  await service.dispose();
  await db.close?.();
});
