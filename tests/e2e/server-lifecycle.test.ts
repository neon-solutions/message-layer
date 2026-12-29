import { once } from "node:events";
import { createServer } from "node:http";
import type { Server } from "node:http";
import { Deferred, Effect } from "effect";
import { describe, expect, it } from "vitest";
import { WebSocket } from "ws";
import type { ServerConfig } from "../../src/config.js";
import { createPgliteDatabase } from "../../src/db.js";
import type { ServerPlugin } from "../../src/plugins.js";
import { websocketPlugin } from "../../src/plugins/websocket.js";
import { resolveBoundPort, startServer } from "../../src/server-runtime.js";
import type { MessageLayer } from "../../src/service.js";
import { bootstrapOrg } from "../helpers/harness.js";

const config = (...plugins: ServerPlugin[]): ServerConfig => ({
  port: 0,
  storage: { adapter: "pglite", path: "memory://" },
  artifacts: { kind: "memory" },
  plugins,
});

describe("server resource ownership", () => {
  it("keeps a shared WebSocket plugin's first connection open after another server fails to bind", async () => {
    const shared = config(websocketPlugin({ path: "/updates" }));
    const first = await startServer({ config: shared });

    try {
      const { admin } = await bootstrapOrg(first.service);

      const socket = new WebSocket(`ws://127.0.0.1:${first.port}/updates`, {
        headers: { "x-principal": JSON.stringify(admin) },
      });

      try {
        await once(socket, "message");

        await expect(
          startServer({ config: shared, db: first.db, port: first.port }),
        ).rejects.toMatchObject({ code: "EADDRINUSE" });

        expect(socket.readyState).toBe(WebSocket.OPEN);

        const second = await startServer({ config: shared, db: first.db });

        await second.close();

        expect(socket.readyState).toBe(WebSocket.OPEN);

        const pong = once(socket, "message");

        socket.send(JSON.stringify({ type: "ping" }));

        await expect(pong).resolves.toStrictEqual([Buffer.from('{"type":"pong"}'), false]);

        const closed = once(socket, "close");

        await first.disposePlugins();

        await expect(closed).resolves.toMatchObject([1000, Buffer.from("server closing")]);
      } finally {
        socket.terminate();
      }
    } finally {
      await first.close();
    }
  });

  it("releases plugins, runtime and owned database when the port is occupied", async () => {
    await using blocker = createServer();

    blocker.listen(0);
    await once(blocker, "listening");

    const services: MessageLayer[] = [];
    const events: string[] = [];

    const plugin: ServerPlugin = {
      name: "startup",
      setup: ({ service }) => {
        services.push(service);
      },
      dispose: () => {
        events.push("disposed");
        throw new Error("cleanup failed");
      },
    };

    await expect(
      startServer({ config: config(plugin), port: resolveBoundPort(blocker, 0) }),
    ).rejects.toMatchObject({ code: "EADDRINUSE" });

    const [service] = services;

    expect(events).toStrictEqual(["disposed"]);
    await expect(service.createOrg("closed")).rejects.toThrow("ManagedRuntime disposed");
    await expect(service.db.query("SELECT 1")).rejects.toThrow(/closed/iu);
  });

  it("unsubscribes and disposes only the plugins whose setup started", async () => {
    const db = await createPgliteDatabase();
    const failure = new Error("cannot start");
    const events: string[] = [];
    const services: MessageLayer[] = [];

    const configured: ServerPlugin = {
      name: "configured",
      onEvent: (event) => {
        events.push(event.type);
      },
      dispose: async () => {
        await services[0].createOrg("during disposal");
        events.push("configured");
      },
    };

    const partial: ServerPlugin = {
      name: "partial",
      async setup({ service }) {
        services.push(service);
        await service.createOrg("before failure");
        throw failure;
      },
      dispose: () => {
        events.push("partial");
      },
    };

    const later: ServerPlugin = {
      name: "later",
      dispose: () => {
        events.push("later");
      },
    };

    try {
      await expect(startServer({ db, config: config(configured, partial, later) })).rejects.toBe(
        failure,
      );
      expect(events).toStrictEqual(["org.created", "configured", "partial"]);
      await expect(db.query("SELECT 1 AS ok")).resolves.toMatchObject({ rows: [{ ok: 1 }] });
    } finally {
      await db.close?.();
    }
  });

  it("closes the listening socket on a failed bound hook and leaves the caller's database open", async () => {
    const db = await createPgliteDatabase();
    const servers: Server[] = [];
    const failure = new Error("bound hook failed");

    const plugin: ServerPlugin = {
      name: "bound",
      onServerBound: (server) => {
        servers.push(server);
        throw failure;
      },
    };

    try {
      await expect(startServer({ db, config: config(plugin) })).rejects.toBe(failure);
      expect(servers[0].listening).toBe(false);
      await expect(db.query("SELECT 1 AS ok")).resolves.toMatchObject({ rows: [{ ok: 1 }] });
    } finally {
      await db.close?.();
    }
  });

  it("waits for plugin disposal before closing the socket on concurrent close calls", async () => {
    const entered = Deferred.makeUnsafe<undefined>();
    const finish = Deferred.makeUnsafe<undefined>();
    const events: string[] = [];

    const plugin: ServerPlugin = {
      name: "drain",
      dispose: async () => {
        Deferred.doneUnsafe(entered, Effect.undefined);
        await finish.pipe(Deferred.await, Effect.runPromise);
        events.push("disposed");
      },
    };

    const server = await startServer({ config: config(plugin) });

    const disposing = server.disposePlugins();

    await entered.pipe(Deferred.await, Effect.runPromise);

    const first = server.close();
    const second = server.close();

    expect(server.httpServer.listening).toBe(true);

    Deferred.doneUnsafe(finish, Effect.undefined);

    await Promise.all([
      disposing,
      first,
      expect(second).rejects.toMatchObject({ code: "ERR_SERVER_NOT_RUNNING" }),
    ]);

    expect(events).toStrictEqual(["disposed"]);
    expect(server.httpServer.listening).toBe(false);
  });

  it("continues shutdown in order after a disposer rejects", async () => {
    const failure = new Error("dispose failed");
    const events: string[] = [];

    const first: ServerPlugin = {
      name: "first",
      onEvent: (event) => {
        events.push(event.type);
      },
      dispose: async () => {
        events.push("first");
        throw failure;
      },
    };

    const second: ServerPlugin = {
      name: "second",
      dispose: async () => {
        await server.service.createOrg("still open");

        events.push(`second listening=${String(server.httpServer.listening)}`);
      },
    };

    const server = await startServer({ config: config(first, second) });

    await expect(server.close()).rejects.toBe(failure);
    expect(events).toStrictEqual(["first", "second listening=true"]);
    expect(server.httpServer.listening).toBe(false);
    await expect(server.service.createOrg("closed")).rejects.toThrow("ManagedRuntime disposed");
    await expect(server.db.query("SELECT 1")).rejects.toThrow(/closed/iu);
  });
});
