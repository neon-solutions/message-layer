import { Client } from "pg";
import { expect, test } from "vitest";
import { createPostgresDatabase, type SqlDatabase } from "../../src/db.js";
import { memoryPlugin, sentenceMemory } from "../../src/plugins/memory.js";
import type { MemoryEngine } from "../../src/plugins/memory.js";
import { startServer, type RunningServer } from "../../src/server-runtime.js";
import type { Principal } from "../../src/types.js";
import { lockWaiters } from "../helpers/lock-waiters.js";

const url = process.env.POSTGRES_TEST_URL;

const ENGINE: Pick<MemoryEngine, "id" | "batch"> = {
  id: "joining",
  batch: { maxMessages: 5, maxChars: 10_000, idleMs: 0 },
};

type Setup = {
  db: SqlDatabase;
  logs: string[];
  start: (engine: MemoryEngine | null) => Promise<RunningServer>;
  service: RunningServer["service"];
  principal: Principal;
  /** Tells the memory of the server that `writer` belongs to, if it has one. */
  say: (streamId: string, text: string, writer?: Setup["service"]) => Promise<string>;
};

/** Runs in its own schema, whose tables are there. Two servers can't create those at once. */
const inSchema = async (run: (setup: Setup) => Promise<void>): Promise<void> => {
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
  const servers: RunningServer[] = [];
  const start: Setup["start"] = async (engine) => {
    const server = await startServer({
      port: 0,
      db: await createPostgresDatabase(own.href),
      logger: (line) => logs.push(line),
      config: {
        port: 0,
        storage: { adapter: "postgres", path: url },
        artifacts: { kind: "memory" },
        plugins: engine === null ? [] : [memoryPlugin({ engine })],
      },
    });
    servers.push(server);
    return server;
  };

  try {
    const first = await start({ ...ENGINE, derive: async () => [] });
    await first.close();
    await first.db.close?.();
    servers.pop();
    const { db, service } = await start(null);
    const orgId = await service.createOrg("Acme");
    const principal: Principal = {
      actorId: await service.createActor(orgId, "human", "Ada"),
      orgId,
      scopes: ["org:admin", "channel:create", "channel:admin", "message:append", "message:redact"],
      provider: "test",
    };
    const say: Setup["say"] = async (streamId, text, writer = service) => {
      const { messageId } = await writer.appendMessage(principal, {
        streamId,
        streamType: "channel",
        idempotencyKey: crypto.randomUUID(),
        parts: [{ type: "text", payload: { text } }],
      });
      return messageId;
    };
    await run({ db, logs, principal, say, service, start });
  } finally {
    for (const server of servers) {
      await server.close();
      await server.db.close?.();
    }
    await admin.query(`DROP SCHEMA ${schema} CASCADE`);
    await admin.end();
  }
};

const waiting = async (db: SqlDatabase): Promise<number> =>
  (await db.query("SELECT 1 FROM memory_messages WHERE waiting")).rows.length;

test("two servers that read the same messages while they change make each memory once", async () => {
  await inSchema(async ({ db, logs, principal, say, service, start }) => {
    const read: string[] = [];
    const engine: MemoryEngine = {
      ...ENGINE,
      derive: async (messages) => {
        read.push(...messages.map((message) => message.text));
        await new Promise((resolve) => setTimeout(resolve, 5));
        return [{ text: messages.map(({ text }) => text).join("|"), sourceMessageIds: messages.map(({ id }) => id) }];
      },
    };
    const messages: string[] = [];
    for (const channel of Array.from({ length: 6 }, (_, i) => i)) {
      const streamId = await service.createChannel(principal, `channel-${channel}`, "public");
      for (const n of Array.from({ length: 20 }, (_, i) => i)) {
        messages.push(await say(streamId, `lynx ${channel}-${n}`));
      }
    }

    const [one, two] = await Promise.all([start(engine), start(engine)]);
    const changed = messages.filter((_, i) => i % 10 === 0);
    await Promise.all(
      changed.map(async (id, i) => {
        const { service: writer } = i % 2 === 0 ? one : two;
        return i % 3 === 0
          ? writer.redactMessage(principal, id)
          : writer.editMessage(principal, id, [{ type: "text", payload: { text: `edited ${i}` } }]);
      }),
    );

    await expect.poll(async () => waiting(db), { timeout: 20_000 }).toBe(0);
    const texts = async (): Promise<string[]> =>
      (await db.query("SELECT canonical_text FROM memory_units")).rows
        .flatMap((row) => String(row.canonical_text).split("|"))
        .toSorted();
    const expected = messages.flatMap((_, i) => {
      if (i % 10 !== 0) return [`lynx ${Math.floor(i / 20)}-${i % 20}`];
      return (i / 10) % 3 === 0 ? [] : [`edited ${i / 10}`];
    });
    // Nothing waits either right before memory is told of the last change.
    await expect.poll(texts, { timeout: 20_000 }).toEqual(expected.toSorted());
    // Batches with a changed message are read again, the others once.
    expect(read.length).toBeLessThan(messages.length * 2);
    expect(logs.filter((line) => line.includes("failed"))).toEqual([]);
  });
});

test("reading messages doesn't wait for a transaction of core that holds them", async () => {
  await inSchema(async ({ db, principal, say, service, start }) => {
    const channel = await service.createChannel(principal, "general", "public");
    for (const text of ["lynx", "ocelot", "serval"]) await say(channel, text);
    const reading = Promise.withResolvers<void>();
    const held = Promise.withResolvers<void>();
    const { db: other } = await start({
      ...ENGINE,
      derive: async (messages, signal) => {
        reading.resolve();
        await held.promise;
        return sentenceMemory().derive(messages, signal);
      },
    });
    await reading.promise;

    await db.tx(async (tx) => {
      await tx.query("SELECT id FROM messages FOR UPDATE");
      held.resolve();
      await expect.poll(async () => waiting(other), { timeout: 5000 }).toBe(0);
    });
  });
});

const WAIT = { timeout: 5000 };

test("deleting an org doesn't deadlock with storing its memories", async () => {
  await inSchema(async ({ db, logs, principal, say, service, start }) => {
    const { service: remembering } = await start({
      ...ENGINE,
      derive: async (messages) =>
        messages.flatMap(({ id, text }) => text.split("|").map((part) => ({ text: part, sourceMessageIds: [id] }))),
    });
    const channel = await service.createChannel(principal, "general", "public");
    await say(channel, "lynx", remembering);
    const count = async (table: string): Promise<number> => (await db.query(`SELECT 1 FROM ${table}`)).rows.length;
    await expect.poll(async () => count("memory_units"), WAIT).toBe(1);

    let deleting: Promise<unknown> = Promise.resolve();
    await db.tx(async (tx) => {
      await tx.query("SELECT id FROM memory_units FOR UPDATE");
      // Changes the memory that is there, and adds one.
      await say(channel, "lynx|ocelot", remembering);
      await expect.poll(async () => lockWaiters(db), WAIT).toBe(1);
      deleting = service.deleteOrg(principal, principal.orgId);
      await expect.poll(async () => lockWaiters(db), WAIT).toBe(2);
    });
    await deleting;

    expect(await count("organizations")).toBe(0);
    await expect.poll(async () => count("memory_units"), WAIT).toBe(0);
    expect(logs.filter((line) => line.includes("failed"))).toEqual([]);
  });
});

test("deleting an org doesn't deadlock with taking back what was made from a redacted message", async () => {
  await inSchema(async ({ db, logs, principal, say, service, start }) => {
    const { service: remembering } = await start({ ...sentenceMemory(), id: ENGINE.id });
    const channel = await service.createChannel(principal, "general", "public");
    const messageId = await say(channel, "lynx", remembering);
    const units = async (): Promise<number> => (await db.query("SELECT 1 FROM memory_units")).rows.length;
    await expect.poll(units, WAIT).toBe(1);

    let deleting: Promise<unknown> = Promise.resolve();
    await db.tx(async (tx) => {
      const { rows: [holder] } = await tx.query(
        "SELECT pg_backend_pid() AS pid FROM memory_messages FOR UPDATE",
      );

      // The worker can still be checking for another batch. Its advisory lock waits behind
      // redaction too. Check that redaction waits on this row and deletion waits on redaction.
      const blocked = async () => {
        const { rows } = await db.query(
          `SELECT deletion.pid IS NOT NULL AS deleting
             FROM pg_stat_activity redaction
             LEFT JOIN pg_stat_activity deletion
               ON deletion.wait_event = 'transactionid'
              AND redaction.pid = ANY(pg_blocking_pids(deletion.pid))
            WHERE redaction.wait_event = 'transactionid'
              AND ? = ANY(pg_blocking_pids(redaction.pid))`,
          [Number(holder.pid)],
        );

        return rows;
      };

      await remembering.redactMessage(principal, messageId);
      await expect.poll(blocked, WAIT).toEqual([{ deleting: false }]);
      deleting = service.deleteOrg(principal, principal.orgId);
      await expect.poll(blocked, WAIT).toEqual([{ deleting: true }]);
    });
    await deleting;

    expect(await units()).toBe(0);
    expect(logs.filter((line) => line.includes("failed"))).toEqual([]);
  });
});
