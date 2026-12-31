/**
 * Tests for all plugin and storage subpath exports.
 *
 * Each plugin is imported from its own subpath (the way a real consumer would
 * use it) and exercised against a real startServer() instance on a random port.
 * The storage factories are also tested in isolation.
 *
 * This test suite does NOT duplicate the detailed behavioural tests in
 * plugins.test.ts — it focuses on:
 *   1. Typed subpath imports work (imports resolve and produce correct objects)
 *   2. Each plugin's factory produces a valid ServerPlugin with the right name
 *   3. Each plugin works end-to-end when passed to startServer via subpath import
 *   4. Storage factories return the correct descriptors and createXxx functions work
 */

import { mkdtempSync, readdirSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, beforeEach, describe, expect, test } from "vitest";
import { WebSocket as NodeWebSocket } from "ws";

import packageJson from "../../package.json" with { type: "json" };

// ── Plugin subpath imports ─────────────────────────────────────────────────
import { apiKeyAuthPlugin } from "../../src/plugins/api-key-auth.js";
import { durableStreamsPlugin } from "../../src/plugins/durable-streams.js";
import { eventLoggerPlugin } from "../../src/plugins/event-logger.js";
import { healthMetaPlugin } from "../../src/plugins/health-meta.js";
import { memoryPlugin } from "../../src/plugins/memory.js";
import { mastraMemory } from "../../src/plugins/memory/mastra.js";
import { requestLoggingPlugin } from "../../src/plugins/request-logging.js";
import { searchPlugin } from "../../src/plugins/search.js";
import { telegramBridgePlugin } from "../../src/plugins/telegram-bridge.js";
import { webhookPlugin } from "../../src/plugins/webhooks.js";
import { websocketPlugin } from "../../src/plugins/websocket.js";

// ── Storage subpath imports ────────────────────────────────────────────────
import { createPgliteDatabase, pglite } from "../../src/storage/pglite.js";
import { postgres } from "../../src/storage/postgres.js";

// ── Server infrastructure ─────────────────────────────────────────────────
import { startServer, type RunningServer } from "../../src/server-runtime.js";
import { defaultServerConfig } from "../../src/config.js";
import { MessageLayer } from "../../src/service.js";

// ─────────────────────────────────────────────────────────────────────────────

describe("plugin factory names", () => {
  test("all subpath-imported factories produce plugins with correct names", () => {
    expect(apiKeyAuthPlugin().name).toBe("api-key-header-auth");
    expect(durableStreamsPlugin().name).toBe("durable-streams");
    expect(eventLoggerPlugin().name).toBe("event-logger");
    expect(healthMetaPlugin().name).toBe("health-meta");
    expect(memoryPlugin().name).toBe("memory");
    expect(memoryPlugin({ engine: mastraMemory({ model: "openai/gpt-5-mini" }) }).name).toBe("memory");
    expect(requestLoggingPlugin().name).toBe("request-logging");
    expect(searchPlugin().name).toBe("search");
    expect(
      telegramBridgePlugin({
        publicBaseUrl: "https://ml.example.com",
        webhookSecretSigningKey: "subpath-test-secret",
      }).name,
    ).toBe("telegram-bridge");
    expect(webhookPlugin().name).toBe("webhooks");
    expect(websocketPlugin().name).toBe("websocket");
  });
});

// ─────────────────────────────────────────────────────────────────────────────

describe("package exports", () => {
  test("every message-layer import in the docs is exported", () => {
    const read = (path: string) => readFileSync(new URL(`../../${path}`, import.meta.url), "utf8");

    const pages = readdirSync(new URL("../../website/docs", import.meta.url), { recursive: true, encoding: "utf8" })
      .filter((path) => path.endsWith(".mdx"))
      .map((path) => `website/docs/${path}`);

    const documented = ["README.md", "docs/spec/plugins.md", ...pages].flatMap((path) =>
      [...read(path).matchAll(/from "message-layer(\/[^"]+)?"/gu)].map((match) => `.${match[1] ?? ""}`),
    );

    expect(documented).toContain("./plugins/telegram-bridge");
    expect(Object.keys(packageJson.exports)).toEqual(expect.arrayContaining(documented));
  });
});

// ─────────────────────────────────────────────────────────────────────────────

describe("storage factories", () => {
  test("pglite() returns correct storage descriptor", () => {
    expect(pglite()).toEqual({ adapter: "pglite", path: "memory://default" });
    expect(pglite("./.data/test")).toEqual({ adapter: "pglite", path: "./.data/test" });
    expect(pglite("memory://mydb")).toEqual({ adapter: "pglite", path: "memory://mydb" });
  });

  test("postgres() returns correct storage descriptor", () => {
    const url = "postgresql://user:pass@localhost:5432/db";
    expect(postgres(url)).toEqual({ adapter: "postgres", path: url });
  });

  test("postgres() throws on empty connection string", () => {
    expect(() => postgres("")).toThrow("connectionString must be non-empty");
    expect(() => postgres("   ")).toThrow("connectionString must be non-empty");
  });

  test("createPgliteDatabase() from subpath creates a working database", async () => {
    const db = await createPgliteDatabase("memory://subpath-test");
    const result = await db.query("SELECT 1 AS n");
    expect(result.rows[0]).toMatchObject({ n: 1 });
    await db.close?.();
  });

  test.each(["", "file://"])("createPgliteDatabase(%j + path) keeps data in a new nested folder", async (scheme) => {
    const root = mkdtempSync(join(tmpdir(), "ml-pglite-"));
    const path = `${scheme}${join(root, ".data", "db")}`;

    try {
      const first = await createPgliteDatabase(path);
      const orgId = await new MessageLayer(first).createOrg("Kept Org");
      await first.close?.();

      const second = await createPgliteDatabase(path);
      const { rows } = await second.query("SELECT id FROM organizations");
      await second.close?.();

      expect(rows).toEqual([{ id: orgId }]);
    } finally {
      rmSync(root, { recursive: true, force: true });
    }
  });

  test("pglite descriptor can be passed to MessageLayer via createPgliteDatabase", async () => {
    const descriptor = pglite("memory://factory-test");
    const db = await createPgliteDatabase(descriptor.path);
    const service = new MessageLayer(db);
    const orgId = await service.createOrg("Factory Test Org");
    expect(orgId).toMatch(/^[0-9a-f]{32}$/);
    await db.close?.();
  });
});

// ─────────────────────────────────────────────────────────────────────────────

describe("startServer() with options that it does not know", () => {
  // Object.assign gets past the type check, as a JavaScript caller does.
  test("plugins next to config is refused, with the place where they go", async () => {
    const options = Object.assign({ port: 0 }, { plugins: [apiKeyAuthPlugin({ strict: true })] });

    await expect(startServer(options)).rejects.toThrow(
      'startServer got the unknown option "plugins". "plugins" belongs in config: startServer({ config: { ...defaultServerConfig(), plugins } }). It takes config, db, storage, logger, env, port.',
    );
  });

  test("a misspelled option is refused, with the ones that exist", async () => {
    await expect(startServer(Object.assign({ port: 0 }, { databse: null }))).rejects.toThrow(
      'startServer got the unknown option "databse". It takes config, db, storage, logger, env, port.',
    );
  });

  test("a misspelled key of config is refused", async () => {
    const config = Object.assign(defaultServerConfig({}), { plugin: [], websocket: true });

    await expect(startServer({ port: 0, config })).rejects.toThrow(
      'startServer got the unknown options "config.plugin", "config.websocket". config takes port, storage, artifacts, plugins, audit.',
    );
  });

  test.each([
    {
      name: "storage",
      part: { storage: Object.assign({ adapter: "pglite", path: "memory://" }, { adaptor: "postgres" }) },
      message:
        'startServer got the unknown option "config.storage.adaptor". config.storage takes adapter, path.',
    },
    {
      name: "artifacts",
      part: { artifacts: Object.assign({ kind: "memory" }, { maxByte: 1 }) },
      message:
        'startServer got the unknown option "config.artifacts.maxByte". config.artifacts takes kind, basePath, s3Options, maxBytes.',
    },
    {
      name: "a plugin by name",
      part: { plugins: [{ name: "api-key-header-auth", option: { strict: true }, on: true }] },
      message:
        'plugin "api-key-header-auth" got the unknown keys "option", "on". An entry by name takes name and options',
    },
    {
      name: "a plugin by name, one key",
      part: { plugins: [{ name: "websocket", option: { path: "/ws" } }] },
      message: 'plugin "websocket" got the unknown key "option". An entry by name takes name and options',
    },
    {
      name: "a plugin by name, next to an undefined hook",
      part: {
        plugins: [{ name: "api-key-header-auth", setup: undefined, options: { strict: true } }],
      },
      message: 'plugin "api-key-header-auth" got the unknown key "setup". An entry by name takes name and options',
    },
  ])("a misspelled key in $name is refused", async ({ part, message }) => {
    const config = Object.assign(defaultServerConfig({}), part);

    await expect(startServer({ port: 0, config })).rejects.toThrow(message);
  });

  test("a misspelled key of artifacts.s3Options is refused", async () => {
    const s3Options = Object.assign({ bucket: "files" }, { regoin: "us-east-1" });

    // Nothing listens at this address, so a start that connects first fails with another error.
    const config = {
      ...defaultServerConfig({}),
      storage: { adapter: "postgres" as const, path: "postgres://127.0.0.1:1/none" },
      artifacts: { kind: "s3" as const, s3Options },
    };

    await expect(startServer({ port: 0, config })).rejects.toThrow(/regoin/u);
  });

  test("a config without storage starts with a db", async () => {
    const config = Object.assign(defaultServerConfig({}), {
      artifacts: { kind: "memory" },
      storage: undefined,
    });

    const db = await createPgliteDatabase();
    const running = await startServer({ port: 0, db, config, logger: () => {} });
    const response = await fetch(`${running.address}/health`);
    await running.close();
    await db.close?.();
    expect(response.status).toBe(200);
  });

  test("a wrong plugin is reported before the server connects to its database", async () => {
    const config = {
      ...defaultServerConfig({}),
      storage: { adapter: "postgres" as const, path: "postgres://127.0.0.1:1/none" },
      plugins: ["not-a-plugin"],
    };

    await expect(startServer({ port: 0, config })).rejects.toThrow("unknown plugin: not-a-plugin");
  });
});

describe("plugin subpaths via startServer()", () => {
  let server: RunningServer | undefined;

  afterEach(async () => {
    await server?.close();
    server = undefined;
  });

  test("requestLoggingPlugin() imported from subpath logs requests", async () => {
    const logs: string[] = [];
    server = await startServer({
      port: 0,
      logger: (m) => logs.push(m),
      config: {
        ...defaultServerConfig({}),
        plugins: [requestLoggingPlugin({ prefix: "[subpath-test]" })],
        port: 0,
      },
    });
    await fetch(`${server.address}/health`);
    expect(logs.some((l) => l.includes("[subpath-test]") && l.includes("GET /health"))).toBe(true);
  });

  test("healthMetaPlugin() imported from subpath serves /health/meta", async () => {
    server = await startServer({
      port: 0,
      logger: () => {},
      config: {
        ...defaultServerConfig({}),
        plugins: [healthMetaPlugin({ version: "subpath-1.0" })],
        port: 0,
      },
    });
    const res = await fetch(`${server.address}/health/meta`);
    expect(res.status).toBe(200);
    const body = (await res.json()) as { version: string; ok: boolean };
    expect(body.ok).toBe(true);
    expect(body.version).toBe("subpath-1.0");
  });

  test("apiKeyAuthPlugin() imported from subpath enforces the secret", async () => {
    const secret = "subpath-secret-xyz";
    server = await startServer({
      port: 0,
      logger: () => {},
      config: {
        ...defaultServerConfig({}),
        plugins: [apiKeyAuthPlugin({ envKey: "SUBPATH_KEY", strict: true })],
        port: 0,
      },
      env: { SUBPATH_KEY: secret },
    });

    // No key → 401
    const noKey = await fetch(`${server.address}/v1/orgs`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ name: "X" }),
    });
    expect(noKey.status).toBe(401);

    // Correct key → 200
    const withKey = await fetch(`${server.address}/v1/orgs`, {
      method: "POST",
      headers: { "content-type": "application/json", "x-api-key": secret },
      body: JSON.stringify({ name: "X" }),
    });
    expect(withKey.status).toBe(200);
  });

  test("apiKeyAuthPlugin() strict mode returns 503 when env var unset", async () => {
    server = await startServer({
      port: 0,
      logger: () => {},
      config: {
        ...defaultServerConfig({}),
        plugins: [apiKeyAuthPlugin({ envKey: "DEFINITELY_MISSING_KEY_123", strict: true })],
        port: 0,
      },
      env: {},
    });
    const res = await fetch(`${server.address}/v1/orgs`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ name: "X" }),
    });
    expect(res.status).toBe(503);
  });

  test("eventLoggerPlugin() imported from subpath captures domain events", async () => {
    const logs: string[] = [];
    server = await startServer({
      port: 0,
      logger: (m) => logs.push(m),
      config: {
        ...defaultServerConfig({}),
        plugins: [eventLoggerPlugin({ prefix: "[evt-subpath]" })],
        port: 0,
      },
    });
    await fetch(`${server.address}/v1/orgs`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ name: "EventOrg" }),
    });
    expect(logs.some((l) => l.includes("[evt-subpath]") && l.includes("org.created"))).toBe(true);
  });

  test("telegramBridgePlugin() imported from subpath mounts bridge routes", async () => {
    server = await startServer({
      port: 0,
      logger: () => {},
      config: {
        ...defaultServerConfig({}),
        plugins: [
          telegramBridgePlugin({
            publicBaseUrl: "https://ml.example.com",
            webhookSecretSigningKey: "subpath-telegram-secret",
            // Route mount check only; no Telegram API calls expected in this test.
            telegramApiBaseUrl: "http://127.0.0.1:1",
          }),
        ],
        port: 0,
      },
    });
    const res = await fetch(`${server.address}/v1/bridges/telegram/setups`);
    // Route exists and requires a principal.
    expect(res.status).toBe(401);
  });

  test("websocketPlugin() replaces config websocket flag: server accepts WS connections", async () => {
    server = await startServer({
      port: 0,
      logger: () => {},
      config: {
        ...defaultServerConfig({}),
        plugins: [websocketPlugin()],
        port: 0,
      },
    });

    // Bootstrap org + actor
    const orgRes = await fetch(`${server.address}/v1/orgs`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ name: "WsPluginOrg" }),
    });
    const { orgId } = (await orgRes.json()) as { orgId: string };
    const actorRes = await fetch(`${server.address}/v1/actors`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ orgId, actorType: "human", displayName: "Alice" }),
    });
    const { actorId } = (await actorRes.json()) as { actorId: string };
    const principal = { actorId, orgId, scopes: ["channel:create"], provider: "test" };

    const wsUrl = server.address.replace(/^http/, "ws");
    const ws = new NodeWebSocket(`${wsUrl}/v1/ws`, {
      headers: { "x-principal": JSON.stringify(principal) },
    });

    const welcome = await new Promise<{ type: string; actorId: string }>((resolve, reject) => {
      ws.once("open", () => {}); // connection opened
      ws.once("message", (raw) => {
        resolve(JSON.parse(raw.toString()) as { type: string; actorId: string });
      });
      ws.once("error", reject);
      setTimeout(() => reject(new Error("ws welcome timeout")), 3000);
    });

    expect(welcome.type).toBe("welcome");
    expect(welcome.actorId).toBe(actorId);
    ws.close();
  });

  test("websocketPlugin() is disposed cleanly on server.close()", async () => {
    server = await startServer({
      port: 0,
      logger: () => {},
      config: {
        ...defaultServerConfig({}),
        plugins: [websocketPlugin()],
        port: 0,
      },
    });
    // Should not throw
    await expect(server.close()).resolves.toBeUndefined();
    server = undefined; // already closed
  });

  test("all plugins can be combined in a single server with no conflicts", async () => {
    const logs: string[] = [];
    server = await startServer({
      port: 0,
      logger: (m) => logs.push(m),
      config: {
        ...defaultServerConfig({}),
        plugins: [
          requestLoggingPlugin({ prefix: "[combo]" }),
          healthMetaPlugin({ version: "combo-test" }),
          eventLoggerPlugin({ prefix: "[combo-evt]" }),
          webhookPlugin(),
          websocketPlugin(),
        ],
        port: 0,
      },
    });

    // Health meta works
    const meta = await fetch(`${server.address}/health/meta`);
    expect(meta.status).toBe(200);

    // Request logging fired
    expect(logs.some((l) => l.includes("[combo]") && l.includes("/health/meta"))).toBe(true);

    // Event logger fires on org creation
    await fetch(`${server.address}/v1/orgs`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ name: "ComboOrg" }),
    });
    expect(logs.some((l) => l.includes("[combo-evt]") && l.includes("org.created"))).toBe(true);
  });
});

// ─────────────────────────────────────────────────────────────────────────────

describe("string-based plugin names", () => {
  let server: RunningServer | undefined;
  afterEach(async () => {
    await server?.close();
    server = undefined;
  });

  test("'websocket' string name bootstraps the websocket plugin", async () => {
    server = await startServer({
      port: 0,
      logger: () => {},
      config: {
        ...defaultServerConfig({}),
        plugins: ["websocket"],
        port: 0,
      },
    });

    const orgRes = await fetch(`${server.address}/v1/orgs`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ name: "BcOrg" }),
    });
    const { orgId } = (await orgRes.json()) as { orgId: string };
    const actorRes = await fetch(`${server.address}/v1/actors`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ orgId, actorType: "human", displayName: "Bob" }),
    });
    const { actorId } = (await actorRes.json()) as { actorId: string };
    const principal = { actorId, orgId, scopes: [], provider: "test" };

    const wsUrl = server.address.replace(/^http/, "ws");
    const ws = new NodeWebSocket(`${wsUrl}/v1/ws`, {
      headers: { "x-principal": JSON.stringify(principal) },
    });
    const welcome = await new Promise<{ type: string }>((resolve, reject) => {
      ws.once("message", (raw) => resolve(JSON.parse(raw.toString()) as { type: string }));
      ws.once("error", reject);
      setTimeout(() => reject(new Error("ws timeout")), 3000);
    });
    expect(welcome.type).toBe("welcome");
    ws.close();
  });

  test("'api-key-header-auth' string name still enforces the key", async () => {
    server = await startServer({
      port: 0,
      logger: () => {},
      config: {
        ...defaultServerConfig({}),
        plugins: [{ name: "api-key-header-auth", options: { envKey: "BC_API_KEY" } }],
        port: 0,
      },
      env: { BC_API_KEY: "bc-secret" },
    });
    const res = await fetch(`${server.address}/v1/orgs`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ name: "X" }),
    });
    expect(res.status).toBe(401);
  });
});
