import { afterEach, expect, test } from "vitest";
import { defaultServerConfig } from "../../src/config.js";
import type { RunningServer } from "../../src/server-runtime.js";
import { startServer } from "../../src/server-runtime.js";
import { InMemoryStorageAdapter } from "../../src/storage.js";
import type { Principal } from "../../src/types.js";

/** Storage that is down for writes while `isDown`, and lists the keys of those that worked. */
class UnreliableStorage extends InMemoryStorageAdapter {
  public isDown = false;
  public readonly uploads: string[] = [];

  public override async put(...args: Parameters<InMemoryStorageAdapter["put"]>): Promise<void> {
    if (this.isDown) {
      throw new Error("storage is down");
    }

    await super.put(...args);
    this.uploads.push(args[0]);
  }
}

let server: RunningServer | undefined;

afterEach(async () => {
  await server?.close();
  server = undefined;
});

type Plugin = "durable-streams" | "durable-streams-storage";

const openStream = async (plugin: Plugin) => {
  const storage = new UnreliableStorage();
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
  ["durable-streams", "backupKey"],
  ["durable-streams-storage", "manifestKey"],
] as const)("a close that %s can't back up is finished by the next close", async (plugin, keyName) => {
  const { append, call, grantWrite, path, storage } = await openStream(plugin);

  await append("a");
  storage.isDown = true;
  expect((await call("POST", `${path}/close`)).status).toBe(500);
  expect((await append("too late")).status).toBe(400);
  expect((await call("GET", `${path}/head`)).body).toMatchObject({
    status: "closed",
    [keyName]: null,
  });

  storage.isDown = false;
  const again = await call("POST", `${path}/close`);
  const uploads = [...storage.uploads];

  expect(again).toMatchObject({ status: 200, body: { status: "closed" } });
  expect(again.body[keyName]).toBe(uploads.at(-1));
  expect(await call("POST", `${path}/close`, {}, await grantWrite())).toEqual(again);
  expect((await call("GET", `${path}/head`)).body[keyName]).toBe(again.body[keyName]);
  expect(storage.uploads).toEqual(uploads);
});

test("a manifest names the chunks in the order of the text", async () => {
  const { append, call, path, storage } = await openStream("durable-streams-storage");

  await append("a");
  await append("bc");

  const { body } = await call("POST", `${path}/close`);
  const manifest = JSON.parse(String((await storage.get(body.manifestKey))?.content));

  expect(manifest).toMatchObject({ chunkCount: 2, byteCount: 3 });

  const chunks = manifest.chunkKeys.map(async (key: string) => {
    const chunk = await storage.get(key);

    return String(chunk?.content);
  });

  expect(await Promise.all(chunks)).toEqual(["a", "bc"]);
});

test("a close that the database refuses stores no manifest", async () => {
  const { append, call, db, path, storage } = await openStream("durable-streams-storage");

  await append("a");
  await db.query("ALTER TABLE dss_streams ADD CONSTRAINT stays_open CHECK (status <> 'closed')");
  expect((await call("POST", `${path}/close`)).status).toBe(500);
  expect(storage.uploads).toEqual([expect.stringContaining("/chunk-")]);
});

test("a commit refuses to post a text with a chunk missing", async () => {
  const { append, call, path, posted, storage } = await openStream("durable-streams-storage");

  await append("delete ");
  await append("nothing");

  const [, key] = storage.uploads;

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
