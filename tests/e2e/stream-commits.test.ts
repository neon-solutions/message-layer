import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, expect, test } from "vitest";
import { defaultServerConfig } from "../../src/config.js";
import type { RunningServer } from "../../src/server-runtime.js";
import { startServer } from "../../src/server-runtime.js";
import { InMemoryStorageAdapter, LocalFileSystemStorageAdapter } from "../../src/storage.js";
import type { StorageAdapter } from "../../src/storage.js";
import type { Principal } from "../../src/types.js";

/** Storage that is down for writes while `isDown`. */
class UnreliableStorage extends InMemoryStorageAdapter {
  public isDown = false;

  public override async put(...args: Parameters<InMemoryStorageAdapter["put"]>): Promise<void> {
    if (this.isDown) {
      throw new Error("storage is down");
    }

    await super.put(...args);
  }
}

let server: RunningServer | undefined;

afterEach(async () => {
  await server?.close();
  server = undefined;
});

type Plugin = "durable-streams" | "durable-streams-storage";

const openStreamIn = async <Storage extends StorageAdapter>(plugin: Plugin, storage: Storage) => {
  const running = await startServer({
    port: 0,
    logger: () => {},
    storage,
    config: {
      ...defaultServerConfig({}),
      storage: { adapter: "pglite", path: "memory://stream-commits" },
      plugins: [plugin],
    },
  });

  server = running;

  const { address, db, service } = running;
  const orgId = await service.createOrg("Streams");

  const agent: Principal = {
    actorId: await service.createActor(orgId, "agent", "writer"),
    orgId,
    scopes: ["channel:create", "grant:create", "message:append"],
    provider: "test",
  };

  const channel = await service.createChannel(agent, "output", "private");

  /** An agent that may write every stream of the org and isn't in the channel. */
  const grantWrite = async (): Promise<Principal> => {
    const actorId = await service.createActor(orgId, "agent", "guest");

    await service.createGrant(agent, actorId, "org", orgId, "durable_stream:write");

    return { actorId, orgId, scopes: [], provider: "test" };
  };

  const call = async (method: "GET" | "POST", path: string, body?: object, caller = agent) => {
    const response = await fetch(`${address}/v1/${plugin}${path}`, {
      method,
      headers: { "x-principal": JSON.stringify(caller), "content-type": "application/json" },
      ...(body === undefined ? {} : { body: JSON.stringify(body) }),
    });

    return { status: response.status, body: await response.json() };
  };

  const created = await call("POST", "", { targetStreamId: channel, targetStreamType: "channel" });
  const path = `/${created.body.durableStreamId}`;

  const append = async (text: string) => call("POST", `${path}/chunks`, { chunks: [{ text }] });

  const posted = async () => {
    const messages = await service.listMessages(agent, channel);

    return messages.map(({ parts }) => parts.map(({ payload }) => payload));
  };

  return { append, call, db, grantWrite, orgId, path, posted, storage };
};

const openStream = async (plugin: Plugin) => openStreamIn(plugin, new UnreliableStorage());

test.each(["commit", "close"])("a commit whose backup fails is finished by a %s", async (route) => {
  const { append, call, path, posted, storage } = await openStream("durable-streams");

  await append("all of it");
  storage.isDown = true;
  expect((await call("POST", `${path}/commit`)).status).toBe(500);

  const head = await call("GET", `${path}/head`);

  expect(head.body).toMatchObject({ status: "committed", backupKey: null });

  storage.isDown = false;
  const again = await call("POST", `${path}/${route}`);

  expect(again).toMatchObject({ status: 200, body: { status: "committed" } });
  expect(await storage.get(again.body.backupKey)).not.toBeNull();
  expect((await call("GET", `${path}/head`)).body).toMatchObject({
    backupKey: again.body.backupKey,
    committedMessageId: head.body.committedMessageId,
  });
  expect(await posted()).toEqual([[{ text: "all of it" }]]);
});

test.each([
  ["durable-streams", "/du/durable-stream-", ""],
  ["durable-streams-storage", "/dss/", "/manifest.json"],
] as const)("a close that %s can't back up is finished by the next close", async (plugin, before, after) => {
  const { append, call, grantWrite, orgId, path, storage } = await openStream(plugin);
  const key = `${orgId}${before}${path.slice(1)}${after}`;

  await append("a");
  storage.isDown = true;
  expect((await call("POST", `${path}/close`)).status).toBe(500);
  expect((await append("too late")).status).toBe(400);
  expect(await storage.get(key)).toBeNull();

  storage.isDown = false;
  const again = await call("POST", `${path}/close`);

  expect(again).toMatchObject({ status: 200, body: { status: "closed" } });

  const backup = await storage.get(key);

  expect(backup).not.toBeNull();
  expect(await call("POST", `${path}/close`, {}, await grantWrite())).toEqual(again);
  expect(await storage.get(key)).toEqual(backup);
});

test("a close replaces a manifest that misses chunks", async () => {
  const { append, call, orgId, path, storage } = await openStream("durable-streams-storage");
  const key = `${orgId}/dss${path}/manifest.json`;

  await append("a");
  await append("b");
  await storage.put(
    key,
    Buffer.from('{"chunkCount":1,"closedAt":"2026-12-01T00:00:00.000Z"}'),
    { contentType: "application/json" },
  );
  expect((await call("POST", `${path}/close`)).status).toBe(200);

  const manifest = await storage.get(key);

  expect(JSON.parse(String(manifest?.content))).toMatchObject({ chunkCount: 2, byteCount: 2 });
});

test("another close replaces a manifest that a crash left half written", async () => {
  const folder = await mkdtemp(join(tmpdir(), "stream-commits-"));

  try {
    const { append, call, orgId, path, storage } = await openStreamIn(
      "durable-streams-storage",
      new LocalFileSystemStorageAdapter(folder),
    );

    const key = `${orgId}/dss${path}/manifest.json`;

    await append("a");
    expect((await call("POST", `${path}/close`)).status).toBe(200);

    const manifest = await storage.get(key);

    for (const file of [key, `${key}.meta.json`]) {
      await writeFile(join(folder, file), "{");
      expect((await call("POST", `${path}/close`)).status).toBe(200);
      expect(await storage.get(key)).toEqual(manifest);
    }
  } finally {
    await rm(folder, { recursive: true });
  }
});

test("a close that the database refuses stores no manifest", async () => {
  const { append, call, db, orgId, path, storage } = await openStream("durable-streams-storage");

  await append("a");
  await db.query("ALTER TABLE dss_streams ADD CONSTRAINT stays_open CHECK (status <> 'closed')");
  expect((await call("POST", `${path}/close`)).status).toBe(500);
  expect(await storage.get(`${orgId}/dss${path}/manifest.json`)).toBeNull();
});

test("a commit refuses to post a text with a chunk missing", async () => {
  const { append, call, orgId, path, posted, storage } = await openStream(
    "durable-streams-storage",
  );

  await append("delete ");
  await append("nothing");

  const key = `${orgId}/dss${path}/chunk-0000000002`;

  await storage.delete(key);
  expect((await call("POST", `${path}/commit`)).status).toBe(500);
  expect(await posted()).toEqual([]);

  await storage.put(key, Buffer.from("nothing"), { contentType: "text/plain" });
  expect((await call("POST", `${path}/commit`)).status).toBe(200);
  expect(await posted()).toEqual([[{ text: "delete nothing" }]]);
});

test("a repeated commit doesn't tell a writer without access how long the text is", async () => {
  const { append, call, grantWrite, path } = await openStream("durable-streams-storage");
  const guest = await grantWrite();

  await append("secret answer");
  const { body } = await call("POST", `${path}/commit`);

  expect(body).toMatchObject({ chunkCount: 1, byteCount: 13 });
  expect((await call("GET", `${path}/head`, undefined, guest)).status).toBe(403);
  expect(await call("POST", `${path}/commit`, {}, guest)).toEqual({
    status: 200,
    body: {
      durableStreamId: path.slice(1),
      status: "committed",
      committedMessageId: body.committedMessageId,
    },
  });
});
