import { Client } from "pg";
import { expect, test } from "vitest";
import { createPostgresDatabase } from "../../src/db.js";
import { memoryPlugin } from "../../src/plugins/memory.js";
import type { MemoryEngine } from "../../src/plugins/memory.js";
import { startServer, type RunningServer } from "../../src/server-runtime.js";
import type { Principal } from "../../src/types.js";

const url = process.env.POSTGRES_TEST_URL;

test("two servers that read the same messages while they change make each memory once", async () => {
  if (url === undefined || url.length === 0) {
    throw new Error("set POSTGRES_TEST_URL to an empty Postgres database (see CONTRIBUTING.md)");
  }

  const schema = `memory_${crypto.randomUUID().replaceAll("-", "")}`;
  const admin = new Client({ connectionString: url });
  await admin.connect();
  await admin.query(`CREATE SCHEMA ${schema}`);
  const own = new URL(url);
  own.searchParams.set("options", `-c search_path=${schema}`);
  const logs: string[] = [];
  const read: string[] = [];
  const engine: MemoryEngine = {
    id: "joining",
    batch: { maxMessages: 5, maxChars: 10_000, idleMs: 0 },
    derive: async (messages) => {
      read.push(...messages.map((message) => message.text));
      await new Promise((resolve) => setTimeout(resolve, 5));
      return [{ text: messages.map(({ text }) => text).join("|"), sourceMessageIds: messages.map(({ id }) => id) }];
    },
  };
  const servers: RunningServer[] = [];
  const start = async (plugins: Parameters<typeof memoryPlugin>[0] | null): Promise<RunningServer> => {
    const server = await startServer({
      port: 0,
      db: await createPostgresDatabase(own.href),
      logger: (line) => logs.push(line),
      config: {
        port: 0,
        storage: { adapter: "postgres", path: url },
        artifacts: { kind: "memory" },
        plugins: plugins === null ? [] : [memoryPlugin(plugins)],
      },
    });
    servers.push(server);
    return server;
  };

  try {
    // Creates the tables, which two servers can't do at once.
    const first = await start({ engine });
    await first.close();
    await first.db.close?.();
    servers.pop();
    const { service } = await start(null);
    const orgId = await service.createOrg("Acme");
    const principal: Principal = {
      actorId: await service.createActor(orgId, "human", "Ada"),
      orgId,
      scopes: ["channel:create", "message:append", "message:redact"],
      provider: "test",
    };
    const say = async (streamId: string, text: string): Promise<string> => {
      const { messageId } = await service.appendMessage(principal, {
        streamId,
        streamType: "channel",
        idempotencyKey: crypto.randomUUID(),
        parts: [{ type: "text", payload: { text } }],
      });
      return messageId;
    };
    const messages: string[] = [];
    for (const channel of Array.from({ length: 6 }, (_, i) => i)) {
      const streamId = await service.createChannel(principal, `channel-${channel}`, "public");
      for (const n of Array.from({ length: 20 }, (_, i) => i)) {
        messages.push(await say(streamId, `lynx ${channel}-${n}`));
      }
    }

    const [one, two] = await Promise.all([start({ engine }), start({ engine })]);
    const changed = messages.filter((_, i) => i % 10 === 0);
    await Promise.all(
      changed.map(async (id, i) => {
        const { service: writer } = i % 2 === 0 ? one : two;
        return i % 3 === 0
          ? writer.redactMessage(principal, id)
          : writer.editMessage(principal, id, [{ type: "text", payload: { text: `edited ${i}` } }]);
      }),
    );

    const db = await createPostgresDatabase(own.href);
    try {
      const waiting = async () => (await db.query("SELECT 1 FROM memory_messages WHERE waiting")).rows.length;
      await expect.poll(waiting, { timeout: 20_000 }).toBe(0);
      const { rows } = await db.query("SELECT canonical_text FROM memory_units");
      const texts = rows.flatMap((row) => String(row.canonical_text).split("|")).toSorted();
      const expected = messages.flatMap((_, i) => {
        if (i % 10 !== 0) return [`lynx ${Math.floor(i / 20)}-${i % 20}`];
        return (i / 10) % 3 === 0 ? [] : [`edited ${i / 10}`];
      });
      expect(texts).toEqual(expected.toSorted());
      // Batches with a changed message are read again, the others once.
      expect(read.length).toBeLessThan(messages.length * 2);
      expect(logs.filter((line) => line.includes("failed"))).toEqual([]);
    } finally {
      await db.close?.();
    }
  } finally {
    for (const server of servers) {
      await server.close();
      await server.db.close?.();
    }
    await admin.query(`DROP SCHEMA ${schema} CASCADE`);
    await admin.end();
  }
});
