import { afterEach, expect, test } from "vitest";
import { defaultServerConfig } from "../../src/config.js";
import type { RunningServer } from "../../src/server-runtime.js";
import { startServer } from "../../src/server-runtime.js";
import { InMemoryStorageAdapter } from "../../src/storage.js";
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

const openStream = async (plugin: "durable-streams" | "durable-streams-storage") => {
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

  const { address, service } = running;
  const orgId = await service.createOrg("Streams");

  const agent: Principal = {
    actorId: await service.createActor(orgId, "agent", "writer"),
    orgId,
    scopes: ["channel:create", "message:append"],
    provider: "test",
  };

  const channel = await service.createChannel(agent, "output", "public");

  const call = async (method: "GET" | "POST", path: string, body?: object) => {
    const response = await fetch(`${address}/v1/${plugin}${path}`, {
      method,
      headers: { "x-principal": JSON.stringify(agent), "content-type": "application/json" },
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

  return { append, call, orgId, path, posted, storage };
};

test("a commit whose backup fails is finished by the next commit", async () => {
  const { append, call, path, posted, storage } = await openStream("durable-streams");

  await append("all of it");
  storage.isDown = true;
  expect((await call("POST", `${path}/commit`)).status).toBe(500);

  const head = await call("GET", `${path}/head`);

  expect(head.body).toMatchObject({ status: "committed", backupKey: null });

  storage.isDown = false;
  const again = await call("POST", `${path}/commit`);

  expect(again).toMatchObject({
    status: 200,
    body: { status: "committed", committedMessageId: head.body.committedMessageId },
  });
  expect(await storage.get(again.body.backupKey)).not.toBeNull();
  expect((await call("GET", `${path}/head`)).body.backupKey).toBe(again.body.backupKey);
  expect(await posted()).toEqual([[{ text: "all of it" }]]);
});

test.each(["durable-streams", "durable-streams-storage"] as const)(
  "a close that %s can't back up leaves the stream open",
  async (plugin) => {
    const { append, call, path, storage } = await openStream(plugin);

    storage.isDown = true;
    expect((await call("POST", `${path}/close`)).status).toBe(500);
    storage.isDown = false;
    expect((await append("more")).status).toBe(200);
    expect(await call("POST", `${path}/close`)).toMatchObject({
      status: 200,
      body: { status: "closed" },
    });
  },
);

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
