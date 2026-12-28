import { afterEach, expect, test } from "vitest";
import { createPgliteDatabase, type SqlDatabase } from "../../src/db.js";
import { memoryPlugin } from "../../src/plugins/memory.js";
import { startServer, type RunningServer } from "../../src/server-runtime.js";
import type { Principal } from "../../src/types.js";

const cleanups: (() => Promise<void>)[] = [];

afterEach(async () => {
  for (const cleanup of cleanups.splice(0).toReversed()) await cleanup();
});

type Unit = { id: string; sourceMessageIds: string[] };
type Answer = { status: number; body: Record<string, unknown> & { units?: Unit[] } };

type Setup = {
  db: SqlDatabase;
  server: RunningServer;
  logs: string[];
  admin: Principal;
  member: Principal;
  stranger: Principal;
  publicId: string;
  privateId: string;
  say: (streamId: string, text: string, streamType?: "channel" | "thread") => Promise<string>;
  ask: (path: string, as?: Principal, init?: RequestInit) => Promise<Answer>;
};

const start = async (): Promise<Setup> => {
  const db = await createPgliteDatabase("memory://");
  const logs: string[] = [];
  const server = await startServer({
    port: 0,
    db,
    logger: (line) => logs.push(line),
    config: {
      port: 0,
      storage: { adapter: "pglite", path: "memory://" },
      artifacts: { kind: "memory" },
      plugins: [memoryPlugin()],
    },
  });
  cleanups.push(async () => {
    await server.close();
    await db.close?.();
  });

  const orgId = await server.service.createOrg("Acme");
  const otherOrgId = await server.service.createOrg("Other");
  const as = async (name: string, scopes: Principal["scopes"], org = orgId): Promise<Principal> => ({
    actorId: await server.service.createActor(org, "human", name),
    orgId,
    scopes,
    provider: "test",
  });
  const admin = await as("Ada", [
    "org:admin",
    "channel:create",
    "thread:create",
    "message:append",
    "message:redact",
    "memory:promote",
  ]);

  return {
    db,
    server,
    logs,
    admin,
    member: await as("Bob", []),
    // An actor of another org, in a principal that claims this one.
    stranger: await as("Eve", ["org:admin"], otherOrgId),
    publicId: await server.service.createChannel(admin, "general", "public"),
    privateId: await server.service.createChannel(admin, "secret", "private"),
    say: async (streamId, text, streamType = "channel") => {
      const { messageId } = await server.service.appendMessage(admin, {
        streamId,
        streamType,
        idempotencyKey: crypto.randomUUID(),
        parts: [
          { type: "mention", payload: { actorId: admin.actorId } },
          { type: "text", payload: { text } },
        ],
      });
      return messageId;
    },
    ask: async (path, principal, init = {}) => {
      const response = await fetch(`${server.address}/v1/memory${path}`, {
        ...init,
        headers: principal === undefined ? {} : { "x-principal": JSON.stringify(principal) },
      });
      return { status: response.status, body: (await response.json()) as Answer["body"] };
    },
  };
};

const idOfOnly = async ({ admin, ask }: Setup, streamId: string): Promise<string> => {
  const units = async () => (await ask(`?streamId=${streamId}`, admin)).body.units;
  await expect.poll(units).toHaveLength(1);
  return (await units())?.[0]?.id ?? "";
};

test("every route needs a principal", async () => {
  const { ask } = await start();
  for (const [path, method] of [["", "GET"], ["/search?q=lynx", "GET"], ["/m1", "GET"], ["/m1/promote", "POST"]] as const) {
    expect(await ask(path, undefined, { method })).toMatchObject({ status: 401 });
  }
});

test("lists the memories of a stream or the promoted ones, for those who may read them", async () => {
  const setup = await start();
  const { admin, ask, member, privateId, publicId, say, stranger } = setup;
  await say(privateId, "the lynx is a secret");
  await idOfOnly(setup, privateId);

  expect(await ask("", admin)).toMatchObject({ status: 400, body: { code: "VALIDATION" } });
  expect(await ask("?streamId=missing", admin)).toMatchObject({ status: 404, body: { code: "NOT_FOUND" } });
  expect(await ask(`?streamId=${privateId}`, member)).toMatchObject({ status: 403, body: { code: "PERMISSION_DENIED" } });
  expect(await ask("?promoted=true", stranger)).toMatchObject({ status: 403 });
  expect(await ask("?promoted=true", member)).toEqual({ status: 200, body: { units: [] } });
  expect(await ask(`?streamId=${privateId}&promoted=true`, admin)).toEqual({ status: 200, body: { units: [] } });
  expect(await ask(`?streamId=${publicId}`, member)).toEqual({ status: 200, body: { units: [] } });
});

test("search needs a query and an actor of the org", async () => {
  const { admin, ask, stranger } = await start();
  expect(await ask("/search", admin)).toMatchObject({ status: 400, body: { code: "VALIDATION" } });
  expect(await ask("/search?q=%00", admin)).toMatchObject({ status: 400 });
  expect(await ask("/search?q=lynx", stranger)).toMatchObject({ status: 403 });
  for (const limit of ["0", "x", "1000", "5"]) {
    expect(await ask(`/search?q=lynx&limit=${limit}`, admin)).toEqual({
      status: 200,
      body: { query: "lynx", hits: [], degraded: false },
    });
  }
});

test("a memory of a private thread is for its readers until it is promoted", async () => {
  const setup = await start();
  const { admin, ask, member, privateId, say, server, stranger } = setup;
  const parentId = await say(privateId, "the ocelot sleeps");
  const threadId = await server.service.createThread(admin, privateId, parentId, "private");
  await say(threadId, "the lynx hunts", "thread");
  const id = await idOfOnly(setup, threadId);
  const promote = async (memoryId: string, as: Principal, body?: string) =>
    ask(`/${memoryId}/promote`, as, { method: "POST", ...(body === undefined ? {} : { body }) });

  expect(await ask("/missing", admin)).toMatchObject({ status: 404 });
  expect(await ask(`/${id}`, member)).toMatchObject({ status: 403 });
  expect(await promote("missing", admin)).toMatchObject({ status: 404 });
  expect(await promote(id, admin, "{bad")).toMatchObject({ status: 400 });
  expect(await promote(id, member)).toMatchObject({ status: 403 });
  expect(await promote(id, stranger)).toMatchObject({ status: 403 });

  const promoted = { status: 200, body: { unit: { id, promoted: true, promotedByActorId: admin.actorId } } };
  expect(await promote(id, admin)).toMatchObject(promoted);
  expect(await promote(id, admin, `{"summary":"again"}`)).toMatchObject(promoted);
  expect(await ask(`/${id}`, member)).toMatchObject(promoted);
  expect(await ask(`/${id}`, stranger)).toMatchObject({ status: 403 });
  expect((await ask("?promoted=true", member)).body.units).toHaveLength(1);
  expect((await ask("/search?q=lynx", member)).body.hits).toHaveLength(1);
});

test("a memory that goes while it is promoted is not found", async () => {
  const setup = await start();
  const { admin, ask, db, publicId, say, server } = setup;
  await say(publicId, "the lynx sleeps");
  const id = await idOfOnly(setup, publicId);
  server.bus.subscribe(async (event) => {
    if (event.type === "memory.promoted") await db.query("DELETE FROM memory_units WHERE id = ?", [id]);
  });
  expect(await ask(`/${id}/promote`, admin, { method: "POST" })).toMatchObject({ status: 404 });
});

test("two messages with the same text back one memory, which goes with the last of them", async () => {
  const setup = await start();
  const { admin, ask, privateId, say, server } = setup;
  const first = await say(privateId, "the lynx sleeps");
  const second = await say(privateId, "the lynx sleeps");
  const sources = async () =>
    (await ask(`?streamId=${privateId}`, admin)).body.units?.map((unit) => unit.sourceMessageIds.toSorted());

  await expect.poll(sources).toEqual([[first, second].toSorted()]);
  await server.service.redactMessage(admin, first);
  await expect.poll(sources).toEqual([[second]]);
  await server.service.redactMessage(admin, second);
  await expect.poll(sources).toEqual([]);
});

test("a promoted memory takes no message that comes later, which gets a memory of its own", async () => {
  const setup = await start();
  const { admin, ask, member, privateId, say, server } = setup;
  const first = await say(privateId, "the lynx sleeps");
  const id = await idOfOnly(setup, privateId);
  await ask(`/${id}/promote`, admin, { method: "POST" });
  const second = await say(privateId, "the lynx sleeps");

  const sources = async (path: string, as: Principal) =>
    (await ask(path, as)).body.units?.map((unit) => unit.sourceMessageIds);
  await expect.poll(async () => sources(`?streamId=${privateId}`, admin)).toEqual([[first], [second]]);
  expect(await sources("?promoted=true", member)).toEqual([[first]]);
  expect((await ask("/search?q=lynx", member)).body.hits).toMatchObject([{ unit: { sourceMessageIds: [first] } }]);

  await server.service.redactMessage(admin, first);
  await expect.poll(async () => sources(`?streamId=${privateId}`, admin)).toEqual([[second]]);
  expect(await sources("?promoted=true", member)).toEqual([]);
});

test("texts that differ in case are two memories, so a redacted one is gone", async () => {
  const setup = await start();
  const { admin, ask, privateId, say, server } = setup;
  const first = await say(privateId, "Reference AbCxyz");
  await say(privateId, "reference abcxyz");
  const texts = async () => (await ask(`?streamId=${privateId}`, admin)).body.units?.map((unit) => unit.canonicalText);
  await expect.poll(texts).toEqual(["Reference AbCxyz", "reference abcxyz"]);
  await server.service.redactMessage(admin, first);
  await expect.poll(texts).toEqual(["reference abcxyz"]);
});

test("a database failure is reported without its details", async () => {
  const { admin, ask, db, logs } = await start();
  await db.query("ALTER TABLE memory_units RENAME TO moved");
  expect(await ask("?promoted=true", admin)).toEqual({
    status: 500,
    body: { error: "internal error", code: "ERROR" },
  });
  expect(logs).toContainEqual(expect.stringContaining("[memory] GET /v1/memory failed"));
});
