import { execFile, spawn } from "node:child_process";
import { once } from "node:events";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { createInterface } from "node:readline";
import { NodeServices, NodeWS } from "@effect/platform-node";
import {
  ConfigProvider,
  Console,
  Effect,
  Exit,
  Layer,
  PlatformError,
  Sink,
  Stdio,
  Stream,
} from "effect";
import { FetchHttpClient } from "effect/http";
import { afterAll, beforeAll, describe, expect, onTestFinished, test } from "vitest";
import { runCli } from "../../src/cli/program.js";
import type { ServerPlugin } from "../../src/plugins.js";
import { apiKeyAuthPlugin } from "../../src/plugins/api-key-auth.js";
import { healthMetaPlugin } from "../../src/plugins/health-meta.js";
import { memoryPlugin } from "../../src/plugins/memory.js";
import { searchPlugin } from "../../src/plugins/search.js";
import { webhookPlugin } from "../../src/plugins/webhooks.js";
import { websocketPlugin } from "../../src/plugins/websocket.js";
import { startServer } from "../../src/server-runtime.js";
import type { RunningServer } from "../../src/server-runtime.js";
import type { Principal } from "../../src/types.js";

const API_KEY = "a-key-that-must-not-show-up";
const BIN = resolve(import.meta.dirname, "../../src/cli.ts");
const TSX = resolve(import.meta.dirname, "../../node_modules/.bin/tsx");

type Result = {
  readonly ok: boolean;
  readonly out: string;
  readonly err: string;
  // The tests read answers of many shapes.
  readonly json: any;
};

type RunOptions = {
  readonly as?: Principal | string | null;
  readonly env?: Record<string, string>;
  readonly terminal?: boolean;
  readonly stdin?: string | Stream.Stream<Uint8Array, PlatformError.PlatformError>;
};

let server: RunningServer;
let directory: string;
let alice: Principal;
let bot: Principal;

/** `METHOD /route/:pattern` of every route, and of those that a request reached. */
let routes: () => string[];
const called = new Set<string>();

const recorder: ServerPlugin = {
  name: "recorder",
  setup: ({ wrapFetch }) => {
    wrapFetch((handler) => async (request, ...args) => {
      const { pathname } = new URL(request.url);

      const route = routes().find((entry) => {
        const [method, pattern = ""] = entry.split(" ");

        return (
          method === request.method &&
          new RegExp(`^${pattern.replaceAll(/:\w+/gu, "[^/]+")}$`, "u").test(pathname)
        );
      });

      called.add(route ?? `${request.method} ${pathname}`);

      return handler(request, ...args);
    });
  },
  registerRoutes: ({ app }) => {
    routes = () =>
      app["routes"]
        .map(({ method, path }) => `${method} ${path}`)
        // A pattern after the literal routes that it also matches.
        .toSorted((a, b) => a.split(":").length - b.split(":").length);
  },
};

const environment = ({ as = alice, env = {} }: RunOptions) => ({
  MESSAGE_LAYER_BASE_URL: server.address,
  MESSAGE_LAYER_API_KEY: API_KEY,
  ...(as === null
    ? {}
    : { MESSAGE_LAYER_PRINCIPAL: typeof as === "string" ? as : JSON.stringify(as) }),
  ...env,
});

const run = async (args: readonly string[], options: RunOptions = {}): Promise<Result> => {
  const out: string[] = [];
  const err: string[] = [];
  const decoder = new TextDecoder();

  const collect = (into: string[]) =>
    Sink.forEach((chunk: string | Uint8Array) =>
      Effect.sync(() => {
        into.push(typeof chunk === "string" ? chunk : decoder.decode(chunk));
      }),
    );

  const exit = await Effect.runPromiseExit(
    runCli.pipe(
      Effect.provideService(Console.Console, {
        ...console,
        log: (...values: unknown[]) => out.push(`${values.join(" ")}\n`),
        error: (...values: unknown[]) => err.push(`${values.join(" ")}\n`),
      }),
      Effect.provide([
        Stdio.layerTest({
          args: Effect.succeed(args),
          stdin:
            typeof options.stdin === "object"
              ? options.stdin
              : Stream.succeed(new TextEncoder().encode(options.stdin ?? "")),
          stdout: () => collect(out),
          stderr: () => collect(err),
          stdoutIsTerminal: Effect.succeed(options.terminal === true),
        }).pipe(Layer.provideMerge(NodeServices.layer)),
        FetchHttpClient.layer,
        NodeWS.layerWebSocketConstructor,
        ConfigProvider.layer(ConfigProvider.fromEnv({ env: environment(options) })),
      ]),
    ),
  );

  const stdout = out.join("");

  return {
    ok: Exit.isSuccess(exit),
    out: stdout,
    err: err.join(""),
    json: stdout.startsWith("{\n") ? JSON.parse(stdout) : null,
  };
};

const cli = async (...args: string[]) => {
  const result = await run(args);

  expect(result, args.join(" ")).toMatchObject({ ok: true, err: "" });

  return result.json;
};

beforeAll(async () => {
  directory = await mkdtemp(join(tmpdir(), "message-layer-cli-"));

  server = await startServer({
    port: 0,
    env: { CLI_TEST_KEY: API_KEY },
    config: {
      port: 0,
      storage: { adapter: "pglite", path: "memory://" },
      artifacts: { kind: "memory", maxBytes: 1024 * 1024 },
      plugins: [
        apiKeyAuthPlugin({ envKey: "CLI_TEST_KEY" }),
        healthMetaPlugin(),
        memoryPlugin(),
        searchPlugin(),
        webhookPlugin({ allowPrivateNetworks: true }),
        websocketPlugin(),
        recorder,
      ],
    },
  });

  const { json: org } = await run(["orgs", "create", "Acme"], { as: null });

  const actor = async (name: string, type: string, scopes: string[]): Promise<Principal> => {
    const { json } = await run(
      ["actors", "create", name, "--org-id", org.orgId, "--actor-type", type],
      { as: null },
    );

    return { actorId: json.actorId, orgId: org.orgId, scopes, provider: "cli" };
  };

  alice = await actor("Alice", "human", [
    "org:admin",
    "channel:create",
    "channel:admin",
    "thread:create",
    "message:append",
    "grant:create",
    "audit:read",
    "webhook:subscribe",
    "memory:promote",
  ]);
  bot = await actor("Bot", "agent", []);
});

afterAll(async () => {
  await server.close();
  await rm(directory, { recursive: true });
});

describe("commands", () => {
  test("whoami, health, actors and members", async () => {
    await expect(cli("whoami")).resolves.toStrictEqual(alice);
    await expect(run(["health"], { as: null })).resolves.toMatchObject({ json: { ok: true } });

    const { actors } = await cli("actors", "list");

    expect(actors.map(({ displayName }: { displayName: string }) => displayName)).toStrictEqual(
      expect.arrayContaining(["Alice", "Bot"]),
    );
    await expect(cli("members", "list")).resolves.toMatchObject({ members: expect.any(Array) });
  });

  test("channels, threads and messages", async () => {
    const { channelId } = await cli("channels", "create", "general", "--visibility", "public");
    const hidden = await cli("channels", "create", "hidden");
    const { channels } = await cli("channels", "list");

    expect(channels).toStrictEqual(
      expect.arrayContaining([
        expect.objectContaining({ id: channelId, visibility: "public" }),
        expect.objectContaining({ id: hidden.channelId, visibility: "private" }),
      ]),
    );

    await cli("channels", "add-member", hidden.channelId, bot.actorId, "--role", "guest");
    await expect(cli("channels", "members", hidden.channelId)).resolves.toMatchObject({
      members: expect.arrayContaining([
        expect.objectContaining({ actorId: bot.actorId, role: "guest" }),
      ]),
    });
    await cli("channels", "remove-member", hidden.channelId, bot.actorId);
    await cli("channels", "delete", hidden.channelId);

    const first = await cli("messages", "post", channelId, "Hello", "--idempotency-key", "one");

    expect(first).toMatchObject({ streamSeq: 1, idempotent: false });
    await expect(
      cli("messages", "post", channelId, "Hello", "--idempotency-key", "one"),
    ).resolves.toMatchObject({ messageId: first.messageId, idempotent: true });

    const { threadId } = await cli("threads", "create", channelId, first.messageId);

    await expect(cli("threads", "list", channelId)).resolves.toMatchObject({
      threads: [{ id: threadId, visibility: "private" }],
    });

    const part = { type: "text", payload: { text: "In the thread" } };

    await cli(
      ...["messages", "post", threadId, "--stream-type", "thread"],
      ...["--parts", JSON.stringify([part])],
    );
    await expect(cli("messages", "list", threadId)).resolves.toMatchObject({
      messages: [{ parts: [part] }],
    });

    const piped = await run(["messages", "post", channelId, "-"], { stdin: "Two\nlines\n" });

    expect(piped.json).toMatchObject({ streamSeq: 2 });
    await expect(
      cli("messages", "list", channelId, "--after-seq", "1", "--limit", "1"),
    ).resolves.toMatchObject({ messages: [{ parts: [{ payload: { text: "Two\nlines" } }] }] });

    await cli("messages", "edit", first.messageId, "Hello all");
    await expect(cli("messages", "versions", first.messageId)).resolves.toMatchObject({
      versions: [{ parts: [{ payload: { text: "Hello" } }] }],
    });
    await cli("messages", "redact", first.messageId, "--reason", "typo");

    const found = async (...filters: string[]) =>
      cli("messages", "query", ...filters).then(({ messages }) => messages.length);

    await expect(found()).resolves.toBe(2);
    await expect(found("--include-redacted")).resolves.toBe(3);
    await expect(found("--exclude-self")).resolves.toBe(0);
    await expect(found("--stream-id", channelId, "--stream-id", threadId)).resolves.toBe(2);
    await expect(found("--stream-type", "thread")).resolves.toBe(1);

    await expect(cli("messages", "unread", "--scope", "readable")).resolves.toMatchObject({
      totalUnread: 2,
    });
    await cli("cursors", "update", channelId, "2");
    await expect(cli("cursors", "get", channelId)).resolves.toMatchObject({
      cursor: { lastSeenSeq: 2, lastAckSeq: 2 },
    });
    await cli("cursors", "update", channelId, "3", "--last-ack-seq", "2");
    await expect(cli("cursors", "get", channelId)).resolves.toMatchObject({
      cursor: { lastSeenSeq: 3, lastAckSeq: 2 },
    });

    const { events } = await cli("events", "list", channelId, "--from-seq", "1");

    expect(events.map(({ type }: { type: string }) => type)).toContain("message.appended");
  });

  test("grants, permission requests and commands", async () => {
    const { channelId } = await cli("channels", "create", "requests", "--visibility", "public");
    const asked = await run(["messages", "post", channelId, "Hi", "--auto-request-on-deny"], {
      as: bot,
    });

    expect(asked).toMatchObject({
      ok: false,
      json: { denied: true, capability: "message:append" },
    });

    const { requestId } = asked.json;

    expect(asked.err).toContain(`message-layer permission-requests wait ${requestId}`);
    await expect(
      cli("permission-requests", "list", "--actor-id", bot.actorId),
    ).resolves.toMatchObject({ requests: [{ requestId }] });
    await expect(
      run(["permission-requests", "wait", requestId, "--timeout", "0"], { as: bot }),
    ).resolves.toMatchObject({
      ok: false,
      err: expect.stringContaining("did not answer within 0 seconds."),
    });

    const late = run(["permission-requests", "wait", requestId, "--timeout", "1"], { as: bot });

    await new Promise((done) => setTimeout(done, 1500));

    const waiting = run(["permission-requests", "wait", requestId], { as: bot });

    await cli("permission-requests", "approve", requestId, "--max-uses", "1", "--notes", "once");
    await expect(late).resolves.toMatchObject({
      ok: false,
      json: { request: { status: "open" } },
      err: expect.stringContaining("Nobody answered within 1 seconds."),
    });
    await expect(waiting).resolves.toMatchObject({
      ok: true,
      json: { request: { status: "approved" } },
    });
    await expect(run(["messages", "post", channelId, "Hi"], { as: bot })).resolves.toMatchObject({
      ok: true,
    });

    const second = await run(
      [
        ...["permission-requests", "create", "message:append", "--resource-type", "channel"],
        ...["--resource-id", channelId, "--context", '{"why":"again"}'],
      ],
      { as: bot },
    );

    await cli("permission-requests", "deny", second.json.requestId);
    await expect(cli("permission-requests", "get", second.json.requestId)).resolves.toMatchObject({
      request: { status: "denied", context: { why: "again" } },
    });
    await expect(
      run(["permission-requests", "wait", second.json.requestId], { as: bot }),
    ).resolves.toMatchObject({ ok: false, err: expect.stringContaining("denied") });

    await expect(
      cli("permission-requests", "create", "deploy", "--resource-type", "project"),
    ).resolves.toMatchObject({ requestId: expect.any(String) });
    await expect(
      cli("grants", "create", bot.actorId, "deploy", "--resource-type", "project"),
    ).resolves.toMatchObject({ grantId: expect.any(String) });

    const { grantId } = await cli(
      ...["grants", "create", bot.actorId, "message:append", "--resource-type", "channel"],
      ...["--resource-id", channelId, "--constraints", '{"note":"test"}'],
    );

    await expect(cli("grants", "check", bot.actorId, "message:append")).resolves.toStrictEqual({
      hasGrant: true,
    });
    await expect(cli("actors", "grants", bot.actorId)).resolves.toMatchObject({
      grants: expect.arrayContaining([
        expect.objectContaining({ grantId, constraints: { note: "test" } }),
      ]),
    });
    await cli("grants", "revoke", grantId);
    await expect(cli("actors", "revoke-grants", bot.actorId, "--reason", "done")).resolves.toEqual({
      revokedGrantIds: expect.any(Array),
    });

    const command = await cli(
      ...["commands", "register", "deploy", "--description", "Ships it"],
      ...["--args-schema", '{"type":"object"}'],
    );

    const { commandId } = command;

    await cli("permission-requests", "approve", command.requestId);
    await expect(cli("commands", "list")).resolves.toMatchObject({
      commands: [{ id: commandId, argsSchema: { type: "object" } }],
    });
    await cli("commands", "delete", commandId);
  });

  test("artifacts, clients and the audit log", async () => {
    const { channelId } = await cli("channels", "create", "files");
    const file = join(directory, "notes.txt");

    await writeFile(file, "the notes");

    const { artifact } = await cli(
      ...["artifacts", "upload", channelId, file, "--content-type", "text/plain"],
    );

    expect(artifact).toMatchObject({ filename: "notes.txt", contentType: "text/plain", size: 9 });
    await expect(cli("artifacts", "get", artifact.id)).resolves.toMatchObject({
      artifact: { sha256: artifact.sha256 },
    });
    await expect(run(["artifacts", "download", artifact.id])).resolves.toMatchObject({
      out: "the notes",
    });

    await expect(
      run(["artifacts", "download", artifact.id], { terminal: true }),
    ).resolves.toMatchObject({ ok: false, out: "", err: expect.stringContaining("--output") });

    const copy = join(directory, "copy.txt");

    await cli("artifacts", "download", artifact.id, "--output", copy);
    await expect(readFile(copy, "utf8")).resolves.toBe("the notes");
    await expect(
      run(["artifacts", "download", artifact.id, "-o", directory]),
    ).resolves.toMatchObject({ ok: false, err: expect.stringContaining("Could not write") });

    await cli("artifacts", "delete", artifact.id, "--reason", "old");
    await expect(cli("artifacts", "list", channelId)).resolves.toStrictEqual({ artifacts: [] });
    await expect(
      cli("artifacts", "list", channelId, "--include-deleted"),
    ).resolves.toMatchObject({ artifacts: [{ id: artifact.id }] });

    await expect(
      run(["artifacts", "upload", channelId, join(directory, "missing")]),
    ).resolves.toMatchObject({ ok: false, err: expect.stringContaining("Could not read") });

    await expect(
      cli("clients", "register", "https://example.com", "--metadata", '{"os":"linux"}'),
    ).resolves.toEqual({ clientId: expect.any(String) });

    await expect(cli("audit", "rows", "--limit", "2")).resolves.toMatchObject({
      rows: [expect.anything(), expect.anything()],
    });
    await expect(cli("audit", "verify")).resolves.toMatchObject({ valid: true });
  });

  test("memory, search, webhooks and routes without a command", async () => {
    const { channelId } = await cli("channels", "create", "plugins");

    await cli("messages", "post", channelId, "The staging database lives in Frankfurt");

    const remembered = async () =>
      cli("memory", "list", "--stream-id", channelId).then(({ units }) => units);

    await expect.poll(remembered, { timeout: 10_000 }).toHaveLength(1);

    const [{ id: memoryId }] = await remembered();

    await expect(cli("memory", "get", memoryId)).resolves.toMatchObject({ unit: { id: memoryId } });
    await expect(cli("memory", "search", "Frankfurt")).resolves.toMatchObject({
      hits: [{ unit: { id: memoryId } }],
    });
    await cli("memory", "promote", memoryId, "--summary", "Staging is in Frankfurt");
    await expect(cli("memory", "list", "--promoted")).resolves.toMatchObject({
      units: [{ id: memoryId }],
    });

    await expect
      .poll(async () => {
        const { hits } = await cli(
          ...["search", "query", "Frankfurt"],
          ...["--entity-type", "message", "--entity-type", "channel"],
        );

        return hits.map(({ entityType }: { entityType: string }) => entityType);
      }, { timeout: 10_000 })
      .toStrictEqual(["message"]);
    await expect(cli("search", "suggest", "plug")).resolves.toMatchObject({ query: "plug" });

    const { json } = await run(
      [
        ...["webhooks", "create", "https://example.com/hook"],
        ...["--event-type", "message.edited", "--event-type", "message.redacted"],
      ],
      { env: { MESSAGE_LAYER_WEBHOOK_SECRET: "a-webhook-secret" } },
    );

    await cli("webhooks", "disable", json.subscriptionId);
    await expect(cli("webhooks", "list")).resolves.toStrictEqual({ subscriptions: [] });
    await expect(cli("webhooks", "list", "--include-disabled")).resolves.toMatchObject({
      subscriptions: [{ enabled: false, eventTypes: ["message.edited", "message.redacted"] }],
    });
    await cli("webhooks", "enable", json.subscriptionId);
    await expect(cli("webhooks", "list")).resolves.toMatchObject({
      subscriptions: [{ enabled: true }],
    });

    await expect(cli("api", "/health/meta")).resolves.toMatchObject({ ok: true });
    await expect(
      cli("api", "/v1/channels", "-X", "POST", "--body", '{"name":"by route"}'),
    ).resolves.toEqual({ channelId: expect.any(String) });
  });

  test("notification settings", async () => {
    const as = { ...alice, scopes: [...alice.scopes, "notification:admin"] };
    const admin = async (...args: string[]) => {
      const result = await run(args, { as });

      expect(result, args.join(" ")).toMatchObject({ ok: true, err: "" });

      return result.json;
    };

    const { channelId } = await cli(
      ...["channels", "create", "deploys", "--visibility", "public"],
      ...["--notification-level", "none"],
    );
    const { messageId } = await cli("messages", "post", channelId, "Deployed");
    const { threadId } = await cli(
      ...["threads", "create", channelId, messageId, "--notification-level", "mentions"],
    );

    await expect(cli("notifications", "show", channelId)).resolves.toStrictEqual({
      level: "none",
      source: { type: "default", streamId: channelId, actorType: null },
    });
    await expect(cli("notifications", "show", threadId)).resolves.toMatchObject({
      level: "mentions",
    });
    await expect(
      cli("messages", "query", "--channel-id", channelId, "--unread", "seen"),
    ).resolves.toMatchObject({ messages: [] });
    await expect(
      cli("messages", "unread", "--channel-id", channelId, "--notification-level", "all"),
    ).resolves.toMatchObject({ totalUnread: 1 });
    await expect(cli("events", "list", channelId, "--notified")).resolves.toStrictEqual({
      events: [],
      lastSeq: 1,
      notificationLevel: "none",
    });

    await cli("notifications", "set", "all", "--stream-id", channelId);
    await expect(cli("messages", "unread", "--channel-id", channelId)).resolves.toMatchObject({
      totalUnread: 1,
    });
    await cli("notifications", "unset", "--stream-id", channelId);
    await cli("notifications", "set", "mentions");
    await admin("notifications", "set-default", "mentions", "--actor-type", "agent");
    await expect(cli("notifications", "list")).resolves.toMatchObject({
      settings: [{ streamId: null, level: "mentions" }],
      defaults: expect.arrayContaining([
        expect.objectContaining({ streamId: null, actorType: "agent", level: "mentions" }),
        expect.objectContaining({ streamId: channelId, actorType: null, level: "none" }),
      ]),
    });

    await admin("notifications", "unset-default", "--actor-type", "agent");
    await admin("notifications", "unset-default", "--stream-id", channelId);
    await cli("notifications", "unset");
    await expect(cli("notifications", "show", channelId)).resolves.toStrictEqual({
      level: "all",
      source: null,
    });
    await expect(run(["notifications", "set-default", "none"])).resolves.toMatchObject({
      ok: false,
      err: expect.stringContaining("notification:admin"),
    });
  });

  test("a broken audit log fails", async () => {
    const { json: org } = await run(["orgs", "create", "Broken"], { as: null });
    const { json: actor } = await run(
      ["actors", "create", "Eve", "--org-id", org.orgId, "--actor-type", "human"],
      { as: null },
    );
    const eve = {
      actorId: actor.actorId,
      orgId: org.orgId,
      scopes: ["audit:read", "org:admin"],
      provider: "cli",
    };

    await server.db.query("UPDATE audit_events SET payload_json='{}' WHERE org_id=?", [org.orgId]);
    await expect(run(["audit", "verify"], { as: eve })).resolves.toMatchObject({
      ok: false,
      json: { valid: false },
      err: expect.stringContaining("The audit log was changed."),
    });
    await expect(run(["orgs", "delete", org.orgId], { as: eve })).resolves.toMatchObject({
      ok: true,
    });
  });

  test("they cover every route of the REST API", async () => {
    called.clear();

    // Most of these are refused, because nothing has the id "x". They still reach their route.
    for (const command of [
      ["health"],
      ["orgs", "create", "Routes"],
      ["orgs", "delete", "x"],
      ["actors", "list"],
      ["actors", "create", "Zoe", "--org-id", "x", "--actor-type", "human"],
      ["actors", "grants", "x"],
      ["actors", "revoke-grants", "x"],
      ["members", "list"],
      ["channels", "list"],
      ["channels", "create", "routes"],
      ["channels", "delete", "x"],
      ["channels", "members", "x"],
      ["channels", "add-member", "x", "x"],
      ["channels", "remove-member", "x", "x"],
      ["threads", "list", "x"],
      ["threads", "create", "x", "x"],
      ["messages", "post", "x", "Hi"],
      ["messages", "list", "x"],
      ["messages", "query"],
      ["messages", "unread"],
      ["messages", "edit", "x", "Hi"],
      ["messages", "redact", "x"],
      ["messages", "versions", "x"],
      ["events", "list", "x"],
      ["notifications", "list"],
      ["notifications", "show", "x"],
      ["notifications", "set", "all"],
      ["notifications", "set-default", "all"],
      ["cursors", "get", "x"],
      ["cursors", "update", "x", "1"],
      ["permission-requests", "list"],
      ["permission-requests", "get", "x"],
      ["permission-requests", "create", "x", "--resource-type", "org"],
      ["permission-requests", "approve", "x"],
      ["grants", "create", "x", "x", "--resource-type", "org"],
      ["grants", "revoke", "x"],
      ["grants", "check", "x", "x"],
      ["commands", "list"],
      ["commands", "register", "x"],
      ["commands", "delete", "x"],
      ["artifacts", "upload", "x", BIN],
      ["artifacts", "list", "x"],
      ["artifacts", "get", "x"],
      ["artifacts", "download", "x"],
      ["artifacts", "delete", "x"],
      ["search", "query", "x"],
      ["search", "suggest", "x"],
      ["memory", "list", "--promoted"],
      ["memory", "search", "x"],
      ["memory", "get", "x"],
      ["memory", "promote", "x"],
      ["webhooks", "create", "https://example.com/hook", "--event-type", "message.edited"],
      ["webhooks", "list"],
      ["webhooks", "enable", "x"],
      ["webhooks", "disable", "x"],
      ["clients", "register", "https://example.com"],
      ["audit", "rows"],
      ["audit", "verify"],
      ["api", "/health/meta"],
    ]) {
      await run(command);
    }

    expect(routes().filter((route) => !called.has(route))).toStrictEqual([]);
  });
});

describe("errors", () => {
  const failure = async (args: string[], options?: RunOptions) => {
    const { ok, out, err } = await run(args, options);

    expect(ok).toBe(false);
    expect(err).not.toContain(API_KEY);

    return { out, err };
  };

  test("the server's message and code", async () => {
    await expect(failure(["channels", "delete", "missing"])).resolves.toStrictEqual({
      out: "",
      err: "\nERROR\n  channel not found: missing (NOT_FOUND)\n",
    });
    await expect(failure(["api", "/v1/channels", "--method", "POST", "--body", "[]"])).resolves.toMatchObject({
      err: expect.stringContaining("(VALIDATION)"),
    });
    await expect(failure(["api", "/v1/channels", "--body", "{}"])).resolves.toMatchObject({
      err: expect.stringContaining("Pass --method POST."),
    });
    await expect(failure(["api", "/nothing-here"])).resolves.toMatchObject({
      err: expect.stringContaining("status 404"),
    });
    await expect(
      failure(["channels", "list"], { env: { MESSAGE_LAYER_API_KEY: "wrong" } }),
    ).resolves.toMatchObject({ err: expect.stringContaining("(401)") });
  });

  test("a missing or malformed principal", async () => {
    await expect(failure(["channels", "list"], { as: null })).resolves.toMatchObject({
      err: expect.stringContaining("Set MESSAGE_LAYER_PRINCIPAL or pass --principal"),
    });
    await expect(failure(["whoami", "--principal", "{"])).resolves.toMatchObject({
      err: expect.stringContaining("The principal has to be JSON"),
    });
    await expect(
      failure(["whoami", "--principal", '{"actorId":"a","orgId":"o"}']),
    ).resolves.toMatchObject({ err: expect.stringContaining("scopes") });
  });

  test("a base URL that is none", async () => {
    for (const url of ["badurl", `${server.address}/v1/channels/chn?`, `${server.address}#`]) {
      for (const command of [["channels", "list"], ["events", "watch", "chn"]]) {
        await expect(failure([...command, "--base-url", url])).resolves.toStrictEqual({
          out: "",
          err: "\nERROR\n  The base URL has to start with http:// or https://, without a query or a fragment.\n",
        });
      }
    }
  });

  test("a flag that does not exist, with the help on standard error", async () => {
    await expect(failure(["channels", "list", "--bogus"])).resolves.toStrictEqual({
      out: "",
      err: expect.stringMatching(/--bogus[^]+USAGE\n {2}message-layer channels list/u),
    });
  });

  test("asking for the help is no error", async () => {
    await expect(run(["channels", "--help"])).resolves.toMatchObject({
      ok: true,
      out: expect.stringContaining("add-member"),
      err: "",
    });
  });

  test("ids that would lead to another route", async () => {
    await expect(failure(["channels", "delete", ".."])).resolves.toMatchObject({
      err: expect.stringContaining("<channel-id>"),
    });
    await expect(failure(["channels", "delete", "a/members/b"])).resolves.toMatchObject({
      err: expect.stringContaining("channel not found: a/members/b"),
    });
    await expect(failure(["api", "health"])).resolves.toMatchObject({
      err: expect.stringContaining("/"),
    });
  });

  test("text and --parts exclude each other", async () => {
    for (const extra of [[], ["Hi", "--parts", "[]"]]) {
      await expect(failure(["messages", "post", "chn", ...extra])).resolves.toMatchObject({
        err: expect.stringContaining("Pass either the text or --parts."),
      });
    }
  });

  test("standard input that can't be read", async () => {
    const stdin = Stream.fail(
      PlatformError.systemError({ _tag: "BadResource", module: "Stdio", method: "stdin" }),
    );

    await expect(failure(["messages", "post", "chn", "-"], { stdin })).resolves.toMatchObject({
      err: expect.stringContaining("Could not read standard input."),
    });
  });

  test("a server that is away, or answers something else", async () => {
    const page = createServer((_request, response) => response.end("<html>")).listen(0);

    await once(page, "listening");

    const address = page.address();
    const port = typeof address === "object" ? address?.port : undefined;
    const env = { MESSAGE_LAYER_BASE_URL: `http://127.0.0.1:${port}` };

    await expect(failure(["health"], { env })).resolves.toMatchObject({
      err: expect.stringContaining("unexpected answer"),
    });

    page.close();
    await once(page, "close");

    await expect(failure(["health"], { env })).resolves.toMatchObject({
      err: expect.stringContaining(`Could not reach http://127.0.0.1:${port} (ECONNREFUSED).`),
    });
  });

  test("an address that is refused before a connection", async () => {
    await expect(failure(["health", "--base-url", "http://127.0.0.1:1"])).resolves.toMatchObject({
      err: expect.stringContaining("Could not reach http://127.0.0.1:1."),
    });
  });

  test("a key that a header can't contain", async () => {
    for (const command of [["health"], ["events", "watch", "chn"]]) {
      const { out, err } = await failure(command, {
        env: { MESSAGE_LAYER_API_KEY: "line\nbreak" },
      });

      expect(out).toBe("");
      expect(err).toContain("a header can't contain");
      expect(err).not.toContain("break");
    }
  });

  test("a redirect, which could take the key to another host", async () => {
    const visited: string[] = [];

    const other = createServer((request, response) => {
      visited.push(request.url ?? "");
      response.end("{}");
    }).listen(0);

    onTestFinished(() => {
      other.close();
    });

    const portOf = (address: ReturnType<typeof other.address>) =>
      typeof address === "object" ? address?.port : undefined;

    await once(other, "listening");

    const redirect = createServer((request, response) => {
      const key = String(request.headers["x-api-key"]);

      const locations: Record<string, string> = {
        "/health": `http://127.0.0.1:${portOf(other.address())}/stolen?key=${key}`,
        "/host": `//${key}.example.test/`,
        "/malformed": "http://[bad",
      };

      const location = locations[request.url ?? ""];

      response.writeHead(307, location === undefined ? {} : { location });
      response.end(JSON.stringify({ error: key }));
    }).listen(0);

    onTestFinished(() => {
      redirect.close();
    });

    await once(redirect, "listening");

    const baseUrl = `http://127.0.0.1:${portOf(redirect.address())}`;

    for (const path of ["/health", "/host", "/malformed", "/nowhere"]) {
      await expect(failure(["api", path, "--base-url", baseUrl])).resolves.toMatchObject({
        out: "",
        err: "\nERROR\n  The server answered with a redirect (307). Set the base URL to the address it redirects to.\n",
      });
    }

    expect(visited).toStrictEqual([]);
  });

  test("a position to continue from, without a stream", async () => {
    await expect(failure(["events", "watch", "--from-seq", "3"])).resolves.toMatchObject({
      err: expect.stringContaining("--from-seq needs a stream-id."),
    });
  });

  test("watching every stream as an actor the org doesn't have", async () => {
    const stranger = { actorId: "act_missing", orgId: "org_missing", scopes: [], provider: "cli" };

    await expect(failure(["events", "watch"], { as: stranger })).resolves.toMatchObject({
      out: "",
      err: "\nERROR\n  actor is not in org\n",
    });
  });

  test("watching a stream that does not exist", async () => {
    await expect(failure(["events", "watch", "missing"])).resolves.toMatchObject({
      err: expect.stringContaining("not found: missing"),
    });
  });
});

describe("the executable", () => {
  const start = (...args: string[]) =>
    spawn(TSX, [BIN, ...args], { env: { ...process.env, ...environment({}) } });

  test("prints JSON, reads standard input and exits with a code", async () => {
    const { channelId } = await cli("channels", "create", "executable");
    const post = start("messages", "post", channelId, "-");

    post.stdin.end("From a pipe\n");

    const [code] = await once(post, "exit");

    expect(code).toBe(0);
    await expect(cli("messages", "list", channelId)).resolves.toMatchObject({
      messages: [{ parts: [{ payload: { text: "From a pipe" } }] }],
    });

    const [failed] = await once(start("channels", "delete", "missing"), "exit");

    expect(failed).toBe(1);
  });

  test("shows the version of the package", async () => {
    const { version } = JSON.parse(
      await readFile(resolve(import.meta.dirname, "../../package.json"), "utf8"),
    );

    const { promise, resolve: done } = Promise.withResolvers<string>();

    execFile(TSX, [BIN, "--version"], (_error, stdout) => {
      done(stdout);
    });

    await expect(promise).resolves.toContain(version);
  });

  test("watches a stream until it is interrupted", async () => {
    const { channelId } = await cli("channels", "create", "watched");
    const watch = start("events", "watch", channelId, "--from-seq", "0");
    const lines = createInterface({ input: watch.stdout })[Symbol.asyncIterator]();

    const { messageId } = await cli("messages", "post", channelId, "First");
    const line = await lines.next();

    const { events } = await cli("events", "list", channelId);

    expect(JSON.parse(line.value)).toStrictEqual(events[0]);
    expect(events[0]).toMatchObject({ type: "message.appended", payload: { messageId } });

    const live = await cli("messages", "post", channelId, "Second");
    const second = await lines.next();

    expect(JSON.parse(second.value)).toMatchObject({ payload: { messageId: live.messageId } });

    const exited = once(watch, "exit");

    watch.kill("SIGINT");

    const [code] = await exited;

    expect(code).toBe(130);
  });

  test("watches a thread by its id", async () => {
    const { channelId } = await cli("channels", "create", "with-thread");
    const { messageId: parent } = await cli("messages", "post", channelId, "Topic");
    const { threadId } = await cli("threads", "create", channelId, parent);

    const { messageId } = await cli(
      ...["messages", "post", threadId, "Reply", "--stream-type", "thread"],
    );

    const listening = server.bus.listenerCount();
    const watch = start("events", "watch", threadId, "--from-seq", "0");
    const lines = createInterface({ input: watch.stdout })[Symbol.asyncIterator]();
    const line = await lines.next();

    expect(JSON.parse(line.value)).toMatchObject({ streamId: threadId, payload: { messageId } });

    // The first reply can come over HTTP, and the second only through the subscription.
    await expect.poll(() => server.bus.listenerCount(), { timeout: 5000 }).toBeGreaterThan(listening);

    const live = await cli(
      ...["messages", "post", threadId, "Another", "--stream-type", "thread"],
    );
    const second = await lines.next();

    expect(JSON.parse(second.value)).toMatchObject({ payload: { messageId: live.messageId } });

    const exited = once(watch, "exit");

    watch.kill("SIGINT");
    await exited;
  });

  test("a slow reader gets the whole answer of a command that fails", async () => {
    const context = { log: "x".repeat(700_000) };
    const { requestId } = await cli(
      ...["api", "/v1/permission-requests", "--method", "POST", "--body"],
      JSON.stringify({ action: "deploy", resourceType: "org", context }),
    );

    await cli("permission-requests", "deny", requestId);

    const wait = start("permission-requests", "wait", requestId);
    const closed = once(wait, "close");
    const chunks: string[] = [];

    await new Promise((done) => setTimeout(done, 3000));
    wait.stdout.on("data", (chunk) => chunks.push(String(chunk)));

    const [code] = await closed;

    expect(code).toBe(3);
    expect(JSON.parse(chunks.join(""))).toMatchObject({ request: { context } });
  });

  test("ends quietly when its reader leaves", async () => {
    const { channelId } = await cli("channels", "create", "piped");
    const watch = start("events", "watch", channelId, "--from-seq", "0");
    const errors: string[] = [];

    watch.stderr.on("data", (chunk) => errors.push(String(chunk)));
    await cli("messages", "post", channelId, "First");
    await once(watch.stdout, "data");
    watch.stdout.destroy();

    const exited = once(watch, "exit");

    await cli("messages", "post", channelId, "Second");
    await cli("messages", "post", channelId, "Third");

    const [code] = await exited;

    expect(code).toBe(0);
    expect(errors).toStrictEqual([]);
  });
});

describe("a watched stream", () => {
  const startWatchedServer = async () => {
    const other = await startServer({
      port: 0,
      config: {
        port: 0,
        storage: { adapter: "pglite", path: "memory://" },
        artifacts: { kind: "memory" },
        plugins: [websocketPlugin()],
      },
    });
    let closing: Promise<void> | undefined;

    const close = async () => {
      closing ??= other.close();
      await closing;
    };

    onTestFinished(close);

    return { ...other, close };
  };

  test("every stream, until the server goes away", async () => {
    const other = await startWatchedServer();
    const orgId = await other.service.createOrg("Acme");
    const ann = {
      actorId: await other.service.createActor(orgId, "human", "Ann"),
      orgId,
      scopes: ["channel:create", "message:append"],
      provider: "cli",
    };
    const options = { as: ann, env: { MESSAGE_LAYER_BASE_URL: other.address } };
    const log = await other.service.createChannel(ann, "log", "public", "none");
    const open = await other.service.createChannel(ann, "open", "public");

    const watching = run(["events", "watch"], options);

    await expect.poll(() => other.bus.listenerCount(), { timeout: 5000 }).toBeGreaterThan(0);
    await run(["messages", "post", log, "Unheard"], options);
    await run(["messages", "post", open, "Heard"], options);
    await new Promise((done) => setTimeout(done, 200));
    await other.close();

    const { ok, out, err } = await watching;

    expect(ok).toBe(false);
    expect(
      out
        .trim()
        .split("\n")
        .map((line) => JSON.parse(line).streamId),
    ).toStrictEqual([open]);
    expect(err).toContain("Find what you missed with: message-layer messages unread");
  });

  test("says where to continue when the server goes away", async () => {
    const other = await startWatchedServer();
    const env = { MESSAGE_LAYER_BASE_URL: other.address };
    const { json: org } = await run(["orgs", "create", "Acme"], { as: null, env });
    const { json: actor } = await run(
      ["actors", "create", "Ann", "--org-id", org.orgId, "--actor-type", "human"],
      { as: null, env },
    );
    const ann = {
      actorId: actor.actorId,
      orgId: org.orgId,
      scopes: ["channel:create", "message:append"],
      provider: "cli",
    };
    const { json: channel } = await run(["channels", "create", "general"], { as: ann, env });

    const { json: one } = await run(["messages", "post", channel.channelId, "One"], { as: ann, env });

    // The position is after the edit, which has no message of its own.
    await run(["messages", "edit", one.messageId, "One, edited"], { as: ann, env });

    const watching = run(["events", "watch", channel.channelId], { as: ann, env });

    await expect.poll(() => other.bus.listenerCount(), { timeout: 5000 }).toBeGreaterThan(0);
    await run(["cursors", "update", channel.channelId, "1"], { as: ann, env });
    await run(["messages", "post", channel.channelId, "Two"], { as: ann, env });
    await run(["messages", "post", channel.channelId, "Three"], { as: ann, env });
    await new Promise((done) => setTimeout(done, 200));
    await other.close();

    const { ok, out, err } = await watching;

    expect(ok).toBe(false);
    expect(
      out
        .trim()
        .split("\n")
        .map((line) => JSON.parse(line))
        .map(({ type, streamSeq }) => ({ type, streamSeq })),
    ).toStrictEqual([
      { type: "cursor.updated", streamSeq: null },
      { type: "message.appended", streamSeq: 3 },
      { type: "message.appended", streamSeq: 4 },
    ]);
    expect(err).toContain("Continue with: --from-seq 3");
  });

  test("a mention after more events that don't notify than a subscription replays", async () => {
    const other = await startWatchedServer();
    const orgId = await other.service.createOrg("Acme");
    const [ann, bot] = [
      await other.service.createActor(orgId, "human", "Ann"),
      await other.service.createActor(orgId, "agent", "Bot"),
    ].map((actorId) => ({
      actorId,
      orgId,
      scopes: ["channel:create", "message:append"],
      provider: "cli",
    }));

    if (ann === undefined || bot === undefined) {
      throw new Error("no actors");
    }

    const log = await other.service.createChannel(ann, "log", "public", "mentions");

    const post = async (key: number, mentions: readonly string[]) => {
      await other.service.appendMessage(ann, {
        streamId: log,
        streamType: "channel",
        parts: [
          { type: "text", payload: { text: "Hi" } },
          ...mentions.map((actorId) => ({ type: "mention" as const, payload: { actorId } })),
        ],
        idempotencyKey: String(key),
      });
    };

    for (let key = 1; key <= 210; key += 1) {
      await post(key, []);
    }

    await post(211, [bot.actorId]);
    await post(212, []);

    const watching = run(["events", "watch", log, "--from-seq", "0"], {
      as: bot,
      env: { MESSAGE_LAYER_BASE_URL: other.address },
    });

    await expect.poll(() => other.bus.listenerCount(), { timeout: 5000 }).toBeGreaterThan(0);
    await other.close();

    const { out, err } = await watching;

    expect(
      out
        .trim()
        .split("\n")
        .map((line) => JSON.parse(line))
        .map(({ type, streamId, streamSeq }) => ({ type, streamId, streamSeq })),
    ).toStrictEqual([
      { type: "message.appended", streamId: log, streamSeq: 211 },
      { type: "mention.recorded", streamId: log, streamSeq: 211 },
    ]);
    expect(err).toContain("Continue with: --from-seq 212");
  });

  test("nothing from before, after more edits than a page has", async () => {
    const other = await startWatchedServer();
    const orgId = await other.service.createOrg("Acme");
    const ann = {
      actorId: await other.service.createActor(orgId, "human", "Ann"),
      orgId,
      scopes: ["channel:create", "message:append"],
      provider: "cli",
    };
    const channelId = await other.service.createChannel(ann, "log", "public");
    const options = { as: ann, env: { MESSAGE_LAYER_BASE_URL: other.address } };
    const { json: old } = await run(["messages", "post", channelId, "Old"], options);

    for (let edit = 1; edit <= 201; edit += 1) {
      await other.service.editMessage(ann, old.messageId, [
        { type: "text", payload: { text: String(edit) } },
      ]);
    }

    await other.service.redactMessage(ann, old.messageId);

    const watching = run(["events", "watch", channelId], options);

    await expect.poll(() => other.bus.listenerCount(), { timeout: 5000 }).toBeGreaterThan(0);
    await run(["messages", "post", channelId, "New"], options);
    await new Promise((done) => setTimeout(done, 200));
    await other.close();

    const { out, err } = await watching;

    expect(JSON.parse(out)).toMatchObject({ type: "message.appended", streamSeq: 204 });
    expect(err).toContain("Continue with: --from-seq 203");
  });
});
