import { afterEach, describe, expect, test, vi } from "vitest";
import { createPgliteDatabase, type SqlDatabase } from "../../src/db.js";
import { memoryPlugin, sentenceMemory } from "../../src/plugins/memory.js";
import type { MemoryEngine, MemoryMessage, MemoryPluginOptions } from "../../src/plugins/memory.js";
import { mastraMemory } from "../../src/plugins/memory/mastra.js";
import { lakebaseSearch, openAiEmbedder, postgresSearch, searchPlugin } from "../../src/plugins/search.js";
import type { SearchIndexFactory } from "../../src/plugins/search.js";
import { MessageLayerClient } from "../../src/sdk/index.js";
import { startServer, type RunningServer } from "../../src/server-runtime.js";
import { vector } from "../../src/storage/pglite.js";
import type { Principal } from "../../src/types.js";
import { startChatServer } from "../helpers/chat-server.js";
import { EMBEDDING_DIMENSIONS, startEmbeddingsServer } from "../helpers/embeddings-server.js";

const cleanups: (() => Promise<void>)[] = [];

afterEach(async () => {
  for (const cleanup of cleanups.splice(0).toReversed()) await cleanup();
});

const database = async (): Promise<SqlDatabase> => {
  const db = await createPgliteDatabase("memory://", { extensions: { vector } });
  cleanups.push(async () => db.close?.());
  return db;
};

type Setup = {
  server: RunningServer;
  client: MessageLayerClient;
  close: () => Promise<void>;
  logs: string[];
  principal: Principal;
  general: string;
  say: (text: string, streamId?: string) => Promise<string>;
  edit: (messageId: string, text: string) => Promise<void>;
  memories: () => Promise<string[]>;
  memoriesOf: (streamId: string) => Promise<string[]>;
};

/** `null` starts a server without memory. */
const start = async (db: SqlDatabase, options: MemoryPluginOptions | null, before?: Setup): Promise<Setup> => {
  const logs: string[] = [];
  const server = await startServer({
    port: 0,
    db,
    logger: (line) => logs.push(line),
    config: {
      port: 0,
      storage: { adapter: "pglite", path: "memory://" },
      artifacts: { kind: "memory" },
      plugins: options === null ? [] : [searchPlugin(), memoryPlugin(options)],
    },
  });
  let closed: Promise<void> | undefined;
  const close = async (): Promise<void> => (closed ??= server.close());
  cleanups.push(close);

  const orgId = before?.principal.orgId ?? (await server.service.createOrg("Acme"));
  const principal: Principal = before?.principal ?? {
    actorId: await server.service.createActor(orgId, "human", "Ada"),
    orgId,
    scopes: ["org:admin", "channel:create", "thread:create", "message:append", "message:redact", "memory:promote"],
    provider: "test",
  };
  const general = before?.general ?? (await server.service.createChannel(principal, "general", "public"));
  const client = new MessageLayerClient({ baseUrl: server.address, principal });

  const memoriesOf = async (streamId: string): Promise<string[]> =>
    (await client.listMemory(streamId)).map((unit) => unit.canonicalText).toSorted();

  return {
    server,
    client,
    close,
    logs,
    principal,
    general,
    say: async (text, streamId = general) => {
      const { messageId } = await server.service.appendMessage(principal, {
        streamId,
        streamType: "channel",
        idempotencyKey: crypto.randomUUID(),
        parts: [{ type: "text", payload: { text } }],
      });
      return messageId;
    },
    edit: async (messageId, text) => {
      await server.service.editMessage(principal, messageId, [{ type: "text", payload: { text } }]);
    },
    memories: async () => memoriesOf(general),
    memoriesOf,
  };
};

/** One memory per batch, with all of its messages as sources. */
const joining = (batch: Partial<MemoryEngine["batch"]> = {}): MemoryEngine & { batches: MemoryMessage[][] } => {
  const batches: MemoryMessage[][] = [];
  return {
    id: "joining",
    batches,
    batch: { maxMessages: 3, maxChars: 1000, idleMs: 60_000, ...batch },
    derive: async (messages) => {
      batches.push([...messages]);
      return [{ text: messages.map((message) => message.text).join(" + "), sourceMessageIds: messages.map(({ id }) => id) }];
    },
  };
};

describe("batches", () => {
  test("an engine gets the messages of a stream once there are enough, with their authors", async () => {
    const engine = joining();
    const { memories, memoriesOf, principal, say, server } = await start(await database(), { engine });
    const other = await server.service.createChannel(principal, "other", "public");
    await say("lynx");
    await say("puma", other);
    await say("ocelot");
    expect(engine.batches).toEqual([]);
    const last = await say("serval");

    await expect.poll(memories).toEqual(["lynx + ocelot + serval"]);
    expect(await memoriesOf(other)).toEqual([]);
    expect(engine.batches).toHaveLength(1);
    expect(engine.batches[0]?.at(-1)).toEqual({
      id: last,
      text: "serval",
      createdAt: expect.stringMatching(/^\d{4}-\d{2}-\d{2}T/u),
      author: { id: principal.actorId, name: "Ada", type: "human" },
    });
  });

  test("the keyword index of the memories is there", async () => {
    const db = await database();
    await start(db, {});
    const indexes = async () =>
      (await db.query("SELECT indexdef FROM pg_indexes WHERE tablename = 'memory_units'")).rows.map((row) => row.indexdef);
    await expect.poll(indexes).toContainEqual(expect.stringContaining("USING gin (search_text)"));
  });

  test("fewer messages are read once the newest is old enough", async () => {
    const { memories, say } = await start(await database(), { engine: joining({ idleMs: 2000 }) });
    await say("lynx");
    await say("ocelot");
    expect(await memories()).toEqual([]);
    await expect.poll(memories, { timeout: 10_000 }).toEqual(["lynx + ocelot"]);
  });

  test("a batch holds no more text than asked for, and cuts a longer message", async () => {
    const engine = joining({ maxMessages: 10, maxChars: 10 });
    const { memories, say } = await start(await database(), { engine });
    await say("a lynx");
    await say("an ocelot and a serval");
    await expect.poll(memories).toEqual(["a lynx", "an ocelot"]);
    expect(engine.batches.map((messages) => messages.map((message) => message.text))).toEqual([["a lynx"], ["an ocelot "]]);
  });

  test("messages without text are not passed on, and hold nothing up", async () => {
    const engine = joining({ maxMessages: 1 });
    const { general, memories, principal, say, server } = await start(await database(), { engine });
    await server.service.appendMessage(principal, {
      streamId: general,
      streamType: "channel",
      idempotencyKey: "call",
      parts: [{ type: "tool_call", payload: { name: "noop" } }],
    });
    await say("lynx");
    await expect.poll(memories).toEqual(["lynx"]);
    expect(engine.batches).toHaveLength(1);
  });

  test("a batch is full once it holds as much text as asked for", async () => {
    const { memories, say } = await start(await database(), { engine: joining({ maxMessages: 10, maxChars: 10 }) });
    await say("lynx");
    await say("ocelot");
    await expect.poll(memories).toEqual(["lynx + ocelot"]);
  });

  test("two servers that claim batches of a stream in the same millisecond keep both", async () => {
    vi.useFakeTimers({ toFake: ["Date"], now: Date.now() });
    cleanups.push(async () => void vi.useRealTimers());
    const db = await database();
    const off = await start(db, null);
    for (const text of ["lynx", "ocelot"]) await off.say(text);
    const slow = Promise.withResolvers<void>();
    const reading = Promise.withResolvers<void>();
    const batch = { maxMessages: 1, maxChars: 1000, idleMs: 0 };
    const waits: MemoryEngine = {
      ...sentenceMemory(),
      batch,
      derive: async (messages, signal) => {
        reading.resolve();
        await slow.promise;
        return sentenceMemory().derive(messages, signal);
      },
    };
    await start(db, { engine: waits }, off);
    await reading.promise;
    const two = await start(db, { engine: { ...sentenceMemory(), batch } }, off);
    await expect.poll(two.memories).toEqual(["ocelot"]);
    slow.resolve();
    await expect.poll(two.memories).toEqual(["lynx", "ocelot"]);
  });

  test("reads four streams at a time, and the others in turn", async () => {
    let reading = 0;
    const atOnce: number[] = [];
    const engine: MemoryEngine = {
      ...sentenceMemory(),
      derive: async (messages, signal) => {
        atOnce.push((reading += 1));
        await new Promise((resolve) => setTimeout(resolve, 100));
        reading -= 1;
        return sentenceMemory().derive(messages, signal);
      },
    };
    const db = await database();
    const off = await start(db, null);
    const streams = await Promise.all(
      Array.from({ length: 6 }, async (_, i) => off.server.service.createChannel(off.principal, `channel ${i}`, "public")),
    );
    for (const stream of streams) await off.say(`the lynx of ${stream}`, stream);

    const { memoriesOf } = await start(db, { engine }, off);
    for (const stream of streams) await expect.poll(async () => memoriesOf(stream)).toEqual([`the lynx of ${stream}`]);
    expect(Math.max(...atOnce)).toBe(4);
  });

  test("two servers on one database read each message once", async () => {
    const db = await database();
    const batches: string[] = [];
    const engine: MemoryEngine = {
      ...sentenceMemory(),
      derive: async (messages) => {
        batches.push(...messages.map((message) => message.text));
        await new Promise((resolve) => setTimeout(resolve, 100));
        return sentenceMemory().derive(messages, new AbortController().signal);
      },
    };
    const off = await start(db, null);
    const texts = Array.from({ length: 5 }, (_, i) => `lynx number ${i}`);
    for (const text of texts) await off.say(text);

    const [one] = await Promise.all([start(db, { engine }, off), start(db, { engine }, off)]);
    await expect.poll(one.memories).toEqual(texts);
    expect(batches.toSorted()).toEqual(texts);
  });
});

describe("messages that change", () => {
  test("redacting one message of a batch drops what was made from all, and the others are read again", async () => {
    const { client, memories, principal, server, say } = await start(await database(), { engine: joining({ maxMessages: 2 }) });
    const secret = await say("the lynx is called Pixel");
    await say("the ocelot sleeps");
    await expect.poll(memories).toEqual(["the lynx is called Pixel + the ocelot sleeps"]);
    await expect.poll(async () => (await client.search("Pixel", { entityTypes: ["memory"] })).hits).toHaveLength(1);

    await server.service.redactMessage(principal, secret);
    expect(await memories()).toEqual([]);
    await say("the puma hunts");
    await expect.poll(memories).toEqual(["the ocelot sleeps + the puma hunts"]);
    expect((await client.searchMemory("Pixel")).hits).toEqual([]);
    expect((await client.search("Pixel")).hits).toEqual([]);
    await expect
      .poll(async () => (await server.db.query("SELECT body FROM search_documents WHERE entity_type = 'memory'")).rows)
      .toEqual([{ body: "the ocelot sleeps + the puma hunts" }]);
  });

  test("redacting a message drops a text that was made from it twice", async () => {
    const engine: MemoryEngine = {
      id: "pairs",
      batch: { maxMessages: 3, maxChars: 1000, idleMs: 60_000 },
      derive: async (messages) => {
        const [first, second, third] = messages.map((message) => message.id);
        return first === undefined || second === undefined || third === undefined
          ? []
          : [[first, second], [second, third]].map((sourceMessageIds) => ({ text: "the code is 1234", sourceMessageIds }));
      },
    };
    const { client, general, memories, principal, say, server } = await start(await database(), { engine });
    await say("what is the code?");
    const secret = await say("1234");
    await say("thank you");
    await expect.poll(memories).toEqual(["the code is 1234"]);
    expect((await client.listMemory(general))[0]?.sourceMessageIds).toHaveLength(3);
    await server.service.redactMessage(principal, secret);
    expect(await memories()).toEqual([]);
    await expect.poll(async () => (await server.db.query("SELECT 1 FROM memory_units")).rows).toEqual([]);
    expect(await memories()).toEqual([]);
  });

  test("a message that is edited while the engine reads it is read again", async () => {
    const asked: { release: () => void }[] = [];
    const engine: MemoryEngine = {
      ...sentenceMemory(),
      derive: async (messages, signal) => {
        if (asked.length === 0) await new Promise<void>((release) => asked.push({ release }));
        return sentenceMemory().derive(messages, signal);
      },
    };
    const { edit, memories, say } = await start(await database(), { engine });
    const messageId = await say("the lynx sleeps");
    await expect.poll(() => asked).toHaveLength(1);
    await edit(messageId, "the lynx hunts");
    asked[0]?.release();
    await expect.poll(memories).toEqual(["the lynx hunts"]);
  });

  test("deleting a channel deletes its memories, the promoted ones too", async () => {
    const { client, general, principal, say, server } = await start(await database(), {});
    await say("the lynx is promoted");
    await say("the ocelot is not");
    await expect.poll(async () => client.listMemory(general)).toHaveLength(2);
    const [unit] = (await client.searchMemory("lynx")).hits;
    await client.promoteMemory(unit?.unit.id ?? "", "cats");
    await expect.poll(async () => client.listPromotedMemory()).toMatchObject([{ promotionSummary: "cats" }]);

    await server.service.deleteChannel(principal, general);
    expect(await client.listPromotedMemory()).toEqual([]);
    await expect.poll(async () => (await server.db.query("SELECT 1 FROM memory_units")).rows).toEqual([]);
    expect((await server.db.query("SELECT 1 FROM memory_messages")).rows).toEqual([]);
  });

  test("deleting an org deletes its memories, and their search documents", async () => {
    const { client, principal, say, server } = await start(await database(), {});
    await say("the lynx sleeps");
    await expect.poll(async () => (await client.search("lynx", { entityTypes: ["memory"] })).hits).toHaveLength(1);
    server.bus.publish({
      type: "audit.logged",
      payload: { kind: "other", channelId: principal.orgId },
      orgId: principal.orgId,
      streamId: null,
      streamSeq: null,
      eventId: "other",
      createdAt: new Date().toISOString(),
    });
    expect((await client.search("lynx", { entityTypes: ["memory"] })).hits).toHaveLength(1);

    await server.service.deleteOrg(principal, principal.orgId);
    for (const table of ["memory_units", "memory_messages", "search_documents"]) {
      await expect.poll(async () => (await server.db.query(`SELECT 1 FROM ${table}`)).rows).toEqual([]);
    }
  });

  test("what happened while memory was off is made up for when it starts", async () => {
    const db = await database();
    const first = await start(db, {});
    const [edited, redacted] = [await first.say("the lynx sleeps"), await first.say("the ocelot sleeps")];
    const doomed = await first.server.service.createChannel(first.principal, "doomed", "public");
    await first.say("the puma sleeps", doomed);
    await expect.poll(first.memories).toHaveLength(2);
    await expect.poll(async () => first.memoriesOf(doomed)).toHaveLength(1);
    await first.close();

    const off = await start(db, null, first);
    await off.edit(edited, "the lynx hunts");
    await off.server.service.redactMessage(off.principal, redacted);
    await off.server.service.deleteChannel(off.principal, doomed);
    await off.say("the serval is new");

    const second = await start(db, {}, first);
    await expect.poll(second.memories).toEqual(["the lynx hunts", "the serval is new"]);
    const { rows } = await db.query("SELECT canonical_text FROM memory_units ORDER BY canonical_text");
    expect(rows.map((row) => row.canonical_text)).toEqual(["the lynx hunts", "the serval is new"]);
    await expect
      .poll(async () => (await db.query("SELECT body FROM search_documents WHERE entity_type = 'memory' ORDER BY body")).rows)
      .toEqual([{ body: "the lynx hunts" }, { body: "the serval is new" }]);
  });
});

describe("telling the search plugin", () => {
  test("works while search starts", async () => {
    const db = await database();
    const off = await start(db, null);
    await off.say("the lynx sleeps");
    const searching = Promise.withResolvers<void>();
    const engine: MemoryEngine = {
      ...sentenceMemory(),
      derive: async (messages, signal) => {
        await searching.promise;
        return sentenceMemory().derive(messages, signal);
      },
    };
    const index: SearchIndexFactory = async (ctx) => {
      searching.resolve();
      await expect.poll(async () => (await db.query("SELECT 1 FROM memory_units")).rows).toHaveLength(1);
      return postgresSearch()(ctx);
    };
    const server = await startServer({
      port: 0,
      db,
      logger: () => undefined,
      config: {
        port: 0,
        storage: { adapter: "pglite", path: "memory://" },
        artifacts: { kind: "memory" },
        plugins: [memoryPlugin({ engine }), searchPlugin({ index })],
      },
    });
    cleanups.push(async () => server.close());
    const client = new MessageLayerClient({ baseUrl: server.address, principal: off.principal });
    await expect.poll(async () => (await client.search("lynx", { entityTypes: ["memory"] })).hits).toHaveLength(1);
  });

  test("stops for a search plugin that failed to start", async () => {
    const failing = await createPgliteDatabase("memory://");
    const logs: string[] = [];
    await expect(
      startServer({
        port: 0,
        db: failing,
        logger: (line) => logs.push(line),
        config: {
          port: 0,
          storage: { adapter: "pglite", path: "memory://" },
          artifacts: { kind: "memory" },
          plugins: [searchPlugin({ index: lakebaseSearch() }), memoryPlugin()],
        },
      }),
    ).rejects.toThrow("lakebase_text");
    await failing.close?.();

    const { client, say } = await start(await database(), {});
    await say("the lynx sleeps");
    await expect.poll(async () => (await client.search("lynx", { entityTypes: ["memory"] })).hits).toHaveLength(1);
    expect(logs.filter((line) => line.includes("failed"))).toEqual([]);
  });

  /** What the plugin reads back after it stored a memory. */
  const breakKeywords = async (db: SqlDatabase) => {
    await db.query(`CREATE FUNCTION break() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN NEW.keywords_json = 'no'; RETURN NEW; END $$`);
    await db.query("CREATE TRIGGER break BEFORE INSERT ON memory_units FOR EACH ROW EXECUTE FUNCTION break()");
  };
  const found = async (client: MessageLayerClient) => (await client.search("lynx", { entityTypes: ["memory"] })).hits;
  const FAILED = expect.stringContaining("[memory] update failed, trying again in 1 s");

  test("is tried again after a memory was stored", async () => {
    const db = await database();
    const { client, logs, say } = await start(db, {});
    await breakKeywords(db);
    await say("the lynx sleeps");
    await expect.poll(() => logs).toContainEqual(FAILED);
    await db.query("UPDATE memory_units SET keywords_json = '[]'");
    await expect.poll(async () => found(client), { timeout: 5000 }).toHaveLength(1);
  });

  test("is tried again after one of a memory's messages was redacted", async () => {
    const db = await database();
    const { client, logs, principal, say, server } = await start(db, {});
    const [redacted, kept] = [await say("the lynx sleeps"), await say("the lynx sleeps")];
    await expect.poll(async () => found(client)).toMatchObject([{ metadata: { sourceMessageIds: [redacted, kept] } }]);
    await db.query("UPDATE memory_units SET keywords_json = 'no'");
    await server.service.redactMessage(principal, redacted);
    await expect.poll(() => logs).toContainEqual(FAILED);
    await db.query("UPDATE memory_units SET keywords_json = '[]'");
    await expect.poll(async () => found(client), { timeout: 5000 }).toMatchObject([{ metadata: { sourceMessageIds: [kept] } }]);
  });
});

test("the first promotion of a memory counts", async () => {
  const { client, general, principal, say, server } = await start(await database(), {});
  await say("the lynx sleeps");
  await expect.poll(async () => client.listMemory(general)).toHaveLength(1);
  const [unit] = await client.listMemory(general);
  const memoryId = unit?.id ?? "";
  await server.service.recordMemoryPromotion(principal, { memoryId, sourceStreamId: general, sourceStreamType: "channel", summary: "first" });
  await server.service.recordMemoryPromotion(principal, { memoryId, sourceStreamId: general, sourceStreamType: "channel", summary: "second" });
  await say("the ocelot sleeps");
  await expect.poll(async () => client.listMemory(general)).toHaveLength(2);
  expect(await client.listPromotedMemory()).toMatchObject([{ promotionSummary: "first" }]);
});

describe("a promotion that is applied late", () => {
  const twice = async () => {
    const setup = await start(await database(), {});
    const { client, general, principal, say, server } = setup;
    const bob = { ...principal, actorId: await server.service.createActor(principal.orgId, "human", "Bob") };
    const approved = await say("the lynx sleeps");
    const { messageId: later } = await server.service.appendMessage(bob, {
      streamId: general,
      streamType: "channel",
      idempotencyKey: "bob",
      parts: [{ type: "text", payload: { text: "the lynx sleeps" } }],
    });
    await expect.poll(async () => (await client.listMemory(general))[0]?.sourceMessageIds).toEqual([approved, later]);
    const [unit] = await client.listMemory(general);
    const promote = async (changedSeq: number | null) =>
      server.service.recordMemoryPromotion(principal, {
        memoryId: unit?.id ?? "",
        sourceStreamId: general,
        sourceStreamType: "channel",
        sources: [{ messageId: approved, changedSeq }],
      });
    const units = async () =>
      (await client.listMemory(general)).map((one) => [one.promoted, one.sourceMessageIds, one.createdByActorId]);
    return { ...setup, approved, bob, later, promote, units };
  };

  test("holds for the messages that were approved, and another one is remembered on its own", async () => {
    const { approved, bob, client, later, principal, promote, units } = await twice();
    await promote(null);
    await expect.poll(async () => (await units()).length).toBe(2);
    // It has the author of its own message.
    expect(await units()).toEqual(
      expect.arrayContaining([[true, [approved], principal.actorId], [false, [later], bob.actorId]]),
    );
    await expect.poll(async () => (await client.search("lynx", { entityTypes: ["memory"] })).hits).toHaveLength(2);
  });

  test("leaves the other memories of a later message as they are", async () => {
    const engine: MemoryEngine = {
      ...sentenceMemory(),
      derive: async (messages) =>
        messages.flatMap(({ id, text }) => text.split("|").map((part) => ({ text: part, sourceMessageIds: [id] }))),
    };
    const { client, general, principal, say, server } = await start(await database(), { engine });
    const approved = await say("lynx");
    const later = await say("lynx|ocelot");
    const idOf = async (text: string) =>
      (await client.listMemory(general)).find((one) => one.canonicalText === text && one.sourceMessageIds.includes(later))?.id ?? "";
    await expect.poll(async () => idOf("ocelot")).not.toBe("");
    const [lynx, ocelot] = [await idOf("lynx"), await idOf("ocelot")];
    await client.promoteMemory(ocelot, "worth knowing");
    await expect.poll(async () => client.listPromotedMemory()).toHaveLength(1);
    await server.service.recordMemoryPromotion(principal, {
      memoryId: lynx,
      sourceStreamId: general,
      sourceStreamType: "channel",
      sources: [{ messageId: approved, changedSeq: null }],
    });

    await expect.poll(async () => client.listMemory(general)).toHaveLength(3);
    const promoted = (await client.listPromotedMemory()).map((one) => [one.id, one.sourceMessageIds, one.promotionSummary]);
    expect(promoted).toEqual([[ocelot, [later], "worth knowing"], [lynx, [approved], null]]);
  });

  test("doesn't hold for another version of an approved message", async () => {
    const { approved, client, general, later, promote } = await twice();
    const [before] = await client.listMemory(general);
    await promote(7);
    // Made again from the messages.
    await expect
      .poll(async () => (await client.listMemory(general)).filter((one) => one.id !== before?.id))
      .toMatchObject([{ promoted: false, sourceMessageIds: [approved, later] }]);
    expect(await client.listPromotedMemory()).toEqual([]);
  });
});

describe("while memory was off", () => {
  test("an edit of a message that had nothing to remember is read", async () => {
    const db = await database();
    const first = await start(db, {});
    const messageId = await first.say("ok");
    await expect.poll(async () => (await db.query("SELECT waiting FROM memory_messages")).rows).toEqual([{ waiting: false }]);
    await first.close();
    const off = await start(db, null, first);
    await off.edit(messageId, "the lynx sleeps");
    await off.close();
    const second = await start(db, {}, first);
    await expect.poll(second.memories).toEqual(["the lynx sleeps"]);
  });

  test("a redacted message that a crashed server had claimed no longer waits", async () => {
    const db = await database();
    const first = await start(db, { engine: joining() });
    const messageId = await first.say("the lynx sleeps");
    await expect.poll(async () => (await db.query("SELECT 1 FROM memory_messages")).rows).toHaveLength(1);
    await first.close();
    await db.query("UPDATE memory_messages SET claim_id = 'crashed', claimed_until = '2026-01-01T00:00:00.000Z'");
    const off = await start(db, null, first);
    await off.server.service.redactMessage(off.principal, messageId);
    await off.close();
    await start(db, { engine: joining() }, first);
    expect((await db.query("SELECT waiting, claim_id FROM memory_messages")).rows).toEqual([{ waiting: false, claim_id: null }]);
  });

  test("a redaction leaves what another message said too in the search results", async () => {
    const db = await database();
    const first = await start(db, {});
    const [redacted, kept] = [await first.say("the lynx sleeps"), await first.say("the lynx sleeps")];
    await expect.poll(async () => (await first.client.listMemory(first.general))[0]?.sourceMessageIds).toEqual([redacted, kept]);
    await first.close();
    const off = await start(db, null, first);
    await off.server.service.redactMessage(off.principal, redacted);
    await off.close();
    const second = await start(db, {}, first);
    await expect
      .poll(async () => (await second.client.search("lynx", { entityTypes: ["memory"] })).hits)
      .toMatchObject([{ metadata: { sourceMessageIds: [kept] } }]);
  });
});

test("an org that is deleted while memory is off leaves no memories", async () => {
  const db = await database();
  const first = await start(db, {});
  await first.say("the lynx sleeps");
  await expect.poll(first.memories).toEqual(["the lynx sleeps"]);
  await first.close();
  const off = await start(db, null, first);
  await off.server.service.deleteOrg(off.principal, off.principal.orgId);
  expect((await db.query("SELECT 1 FROM memory_units")).rows).toEqual([]);
});

describe("another engine", () => {
  test("a server with the engine from before stops reading", async () => {
    const db = await database();
    const before = await start(db, { engine: { ...sentenceMemory(), id: "before" } });
    const after = await start(db, { engine: joining({ maxMessages: 2 }) }, before);
    await before.say("the lynx sleeps");
    await after.say("the ocelot sleeps");
    await expect.poll(after.memories).toEqual(["the lynx sleeps + the ocelot sleeps"]);
  });

  test("a batch that the engine from before still reads is not stored", async () => {
    const db = await database();
    const reading = Promise.withResolvers<void>();
    const slow = Promise.withResolvers<void>();
    const engine: MemoryEngine = {
      ...sentenceMemory(),
      id: "before",
      derive: async (messages, signal) => {
        reading.resolve();
        await slow.promise;
        return sentenceMemory().derive(messages, signal);
      },
    };
    const before = await start(db, { engine });
    await before.say("the lynx sleeps");
    await reading.promise;
    const after = await start(db, { engine: joining({ maxMessages: 1 }) }, before);
    await expect.poll(after.memories).toEqual(["the lynx sleeps"]);
    const { rows } = await db.query("SELECT id FROM memory_units");
    slow.resolve();
    await after.say("the ocelot sleeps");
    await expect.poll(after.memories).toHaveLength(2);
    expect((await db.query("SELECT id FROM memory_units")).rows).toEqual(expect.arrayContaining(rows));
  });

  test("makes the memories again from the stored messages, and keeps the promoted ones", async () => {
    const db = await database();
    const first = await start(db, {});
    const lynx = await first.say("the lynx sleeps");
    await first.say("the ocelot sleeps");
    await expect.poll(first.memories).toHaveLength(2);
    const unit = (await first.client.listMemory(first.general)).find((one) => one.sourceMessageIds.includes(lynx));
    await first.client.promoteMemory(unit?.id ?? "");
    await expect.poll(async () => first.client.listPromotedMemory()).toHaveLength(1);
    await first.close();

    const second = await start(db, { engine: joining({ idleMs: 0 }) }, first);
    await expect.poll(second.memories).toEqual(["the lynx sleeps", "the lynx sleeps + the ocelot sleeps"]);
    await second.server.service.redactMessage(second.principal, lynx);
    await expect.poll(second.memories).toEqual(["the ocelot sleeps"]);
  });

  test("a promoted memory isn't made a second time", async () => {
    const db = await database();
    const first = await start(db, {});
    const promoted = await promotedWithTwo(first, "the lynx sleeps", "the lynx sleeps");
    await first.close();
    const second = await start(db, { engine: { ...sentenceMemory(), id: "sentences again" } }, first);
    await expect.poll(async () => sourcesOf(second)).toEqual([[promoted.first], [promoted.later]]);
    expect(await second.client.listPromotedMemory()).toMatchObject([{ sourceMessageIds: [promoted.first] }]);
  });
});

const sourcesOf = async ({ client, general }: Setup) =>
  (await client.listMemory(general)).map(({ sourceMessageIds }) => sourceMessageIds);

/** A memory that was promoted between two messages. */
const promotedWithTwo = async ({ client, general, memories, say }: Setup, text: string, laterText: string) => {
  const first = await say(text);
  await expect.poll(memories).toHaveLength(1);
  const [unit] = await client.listMemory(general);
  const memoryId = unit?.id ?? "";
  await client.promoteMemory(memoryId);
  await expect.poll(async () => client.listPromotedMemory()).toHaveLength(1);
  const later = await say(laterText);
  await expect.poll(memories).toHaveLength(2);
  return { first, later, memoryId };
};

describe("a promoted memory from before 0.5.3, which took later messages", () => {
  const before = async (db: SqlDatabase) => {
    const first = await start(db, {});
    const promoted = await promotedWithTwo(first, "the lynx sleeps", "The LYNX sleeps");
    await first.close();
    await db.query("DELETE FROM memory_engine");
    await db.query("DELETE FROM search_documents");
    await db.query("UPDATE memory_source_messages SET memory_id = ?, derivation_id = NULL", [promoted.memoryId]);
    await db.query(
      `UPDATE memory_source_messages s SET created_at = u.created_at FROM memory_units u
        WHERE u.id = s.memory_id AND s.message_id = ?`,
      [promoted.first],
    );
    return { ...promoted, setup: first };
  };
  const found = async ({ client }: Setup) =>
    (await client.search("lynx", { entityTypes: ["memory"] })).hits.map(({ metadata, promoted }) => [
      promoted,
      metadata.sourceMessageIds,
    ]);

  test("keeps the one it was made from", async () => {
    const db = await database();
    const { first, later, setup } = await before(db);
    const now = await start(db, {}, setup);
    await expect.poll(async () => sourcesOf(now)).toEqual([[first], [later]]);
    await expect.poll(async () => found(now)).toHaveLength(2);
    expect(await found(now)).toEqual(expect.arrayContaining([[true, [first]], [false, [later]]]));
  });

  test("goes if that one was redacted", async () => {
    const db = await database();
    const { first, later, setup } = await before(db);
    await db.query("DELETE FROM memory_source_messages WHERE message_id = ?", [first]);
    const off = await start(db, null, setup);
    await off.server.service.redactMessage(off.principal, first);
    await off.close();
    const now = await start(db, {}, setup);
    await expect.poll(now.memories).toEqual(["The LYNX sleeps"]);
    expect(await now.client.listPromotedMemory()).toEqual([]);
    await expect.poll(async () => found(now)).toEqual([[false, [later]]]);
  });

  test("shows no other in the search results while memory is off", async () => {
    const db = await database();
    const { first, setup } = await before(db);
    const server = await startServer({
      port: 0,
      db,
      logger: () => undefined,
      config: {
        port: 0,
        storage: { adapter: "pglite", path: "memory://" },
        artifacts: { kind: "memory" },
        plugins: [searchPlugin()],
      },
    });
    cleanups.push(async () => server.close());
    const client = new MessageLayerClient({ baseUrl: server.address, principal: setup.principal });
    expect(await found({ ...setup, client })).toEqual([[true, [first]]]);
  });
});

describe("an engine that fails", () => {
  test("a message that it can't read doesn't hold up the others", async () => {
    const engine: MemoryEngine = {
      ...sentenceMemory(),
      derive: async (messages, signal) => {
        if (messages.some((message) => message.text.includes("lynx"))) throw new Error("no lynx please");
        return sentenceMemory().derive(messages, signal);
      },
    };
    const db = await database();
    const off = await start(db, null);
    for (const text of ["one ocelot", "one lynx", "one serval", "one puma"]) await off.say(text);

    const { logs, memories } = await start(db, { engine }, off);
    await expect.poll(memories, { timeout: 5000 }).toEqual(["one ocelot", "one puma", "one serval"]);
    expect(logs).toContainEqual(expect.stringContaining("[memory] 4 messages failed, reading fewer: Error: no lynx please"));
    expect(logs).toContainEqual(expect.stringMatching(/\[memory\] reading stream \w+ failed, trying again in 1 s: Error: no lynx please/u));
  });

  test("a message that comes while another one fails is read after it", async () => {
    const reading = Promise.withResolvers<void>();
    const failing = Promise.withResolvers<never>();
    const engine: MemoryEngine = {
      ...sentenceMemory(),
      derive: async (messages, signal) => {
        if (messages.every((message) => message.text !== "one lynx")) return sentenceMemory().derive(messages, signal);
        reading.resolve();
        return failing.promise;
      },
    };
    const { memories, say, server } = await start(await database(), { engine });
    await say("one lynx");
    await reading.promise;
    await say("one ocelot");
    await expect.poll(async () => (await server.db.query("SELECT 1 FROM memory_messages")).rows).toHaveLength(2);
    failing.reject(new Error("no lynx please"));
    await expect.poll(memories, { timeout: 5000 }).toEqual(["one ocelot"]);
  });

  test("a memory without its source messages is refused", async () => {
    const engine: MemoryEngine = {
      ...sentenceMemory(),
      derive: async () => [{ text: "made up", sourceMessageIds: ["unknown"] }],
    };
    const { logs, memories, say } = await start(await database(), { engine });
    await say("lynx");
    await expect.poll(() => logs).toContainEqual(expect.stringContaining("without source messages of its batch"));
    expect(await memories()).toEqual([]);
  });

  test("stopping the server doesn't wait for an engine that never answers, and frees its messages", async () => {
    const db = await database();
    let asked = 0;
    const engine: MemoryEngine = {
      ...sentenceMemory(),
      derive: async () => {
        asked += 1;
        return Promise.withResolvers<never>().promise;
      },
    };
    const { close, logs, say } = await start(db, { engine });
    await say("lynx");
    await expect.poll(() => asked).toBe(1);
    await close();
    expect(logs.filter((line) => line.includes("[memory]"))).toEqual([]);
    const { rows } = await db.query("SELECT waiting, claimed_until FROM memory_messages");
    expect(rows).toEqual([{ waiting: true, claimed_until: null }]);
  });
});

describe("sentenceMemory", () => {
  test("keeps every sentence of a long message, and no filler", async () => {
    const { memories, say } = await start(await database(), {});
    await say("ok");
    await say("  a   short\nmessage. With two sentences. ");
    const long = Array.from({ length: 12 }, (_, i) => `Sentence number ${i + 10} says something about the lynx.`);
    await say(`${long.join(" ")} Ok`);
    await expect.poll(memories).toEqual([...long, "a short message. With two sentences."]);
  });

  test("a summary doesn't end in half an emoji", async () => {
    const { client, general, say } = await start(await database(), {});
    await say(`${"x".repeat(136)}🚗 fast`);
    await expect.poll(async () => (await client.listMemory(general)).map((unit) => unit.summary)).toEqual([`${"x".repeat(136)}…`]);
  });

  test("a memory has up to 16 keywords and a short summary", async () => {
    const { client, general, say } = await start(await database(), {});
    const words = Array.from({ length: 20 }, (_, i) => `keyword${i}`);
    await say(`${words.join(" and the ")} ${"padding ".repeat(5)}`);
    await expect.poll(async () => client.listMemory(general)).toHaveLength(1);
    const [unit] = await client.listMemory(general);
    expect(unit?.keywords).toEqual(words.slice(0, 16));
    expect(unit?.summary).toMatch(/^keyword0 and .{120,}…$/u);
  });
});

describe("mastraMemory", () => {
  test("makes a dated memory of each observation, from messages with the names of their authors", async () => {
    const chat = await startChatServer(
      () => `<observations>
Date: Dec 28, 2026
* 🔴 (10:00) Ada likes the lynx.
  * -> Pixel is its name.

* 🟡 The ocelot sleeps.
</observations>`,
    );
    cleanups.push(chat.close);
    const { client, general, principal, say, server } = await start(await database(), {
      engine: mastraMemory({
        model: { id: "custom/test-model", url: chat.baseUrl, apiKey: "test-key" },
        batch: { maxMessages: 2 },
      }),
    });
    const bot = { ...principal, actorId: await server.service.createActor(principal.orgId, "agent", "Bot") };
    const first = await say("I like the lynx");
    const { messageId: second } = await server.service.appendMessage(bot, {
      streamId: general,
      streamType: "channel",
      idempotencyKey: "bot",
      parts: [{ type: "text", payload: { text: "The ocelot sleeps" } }],
    });

    const units = async () => client.listMemory(general);
    await expect.poll(async () => (await units()).length, { timeout: 5000 }).toBe(2);
    expect((await units()).map((unit) => unit.canonicalText).toSorted()).toEqual([
      "Dec 28, 2026 10:00: Ada likes the lynx.\nPixel is its name.",
      "Dec 28, 2026: The ocelot sleeps.",
    ]);
    expect((await units()).map((unit) => unit.sourceMessageIds)).toEqual([
      [first, second],
      [first, second],
    ]);
    expect(chat.prompts).toHaveLength(1);
    expect(chat.prompts[0]).toMatch(/^User \(.*\): Ada: I like the lynx$/mu);
    expect(chat.prompts[0]).toMatch(/^Assistant.*: Bot: The ocelot sleeps$/mu);
  });

  test("doesn't log an answer that repeats itself", async () => {
    const line = "* The lynx sleeps again and again until the morning comes back to the hills.\n";
    const chat = await startChatServer(() => `<observations>\n${line.repeat(200)}</observations>`);
    cleanups.push(chat.close);
    const { logs, say } = await start(await database(), {
      engine: mastraMemory({
        model: { id: "custom/test-model", url: chat.baseUrl, apiKey: "test-key" },
        batch: { maxMessages: 1 },
      }),
    });
    await say("the lynx sleeps");
    await expect.poll(() => logs, { timeout: 5000 }).toContainEqual(expect.stringContaining("with the same text over and over"));
    expect(logs.filter((log) => log.includes("lynx"))).toEqual([]);
  });

  test("logs why the provider refused", async () => {
    const chat = await startChatServer(() => null);
    cleanups.push(chat.close);
    const { logs, say } = await start(await database(), {
      engine: mastraMemory({
        model: { id: "custom/test-model", url: chat.baseUrl, apiKey: "wrong" },
        batch: { maxMessages: 1 },
      }),
    });
    await say("the lynx sleeps");
    await expect.poll(() => logs, { timeout: 5000 }).toContainEqual(expect.stringContaining("Incorrect API key: HTTP 401"));
  });

  test("takes observations without a date, and none from a line before the first", async () => {
    const chat = await startChatServer(
      () => "<observations>\nNotes from the talk\n- The lynx sleeps.\n* (09:30) The puma hunts.\n</observations>",
    );
    cleanups.push(chat.close);
    const { memories, say } = await start(await database(), {
      engine: mastraMemory({
        model: { id: "custom/test-model", url: chat.baseUrl, apiKey: "test-key" },
        batch: { maxMessages: 1 },
      }),
    });
    await say("the lynx sleeps and the puma hunts");
    await expect.poll(memories, { timeout: 5000 }).toEqual(["09:30: The puma hunts.", "The lynx sleeps."]);
  });

  test("a new id for the model or the prompt is another engine", () => {
    expect(mastraMemory({ model: "openai/gpt-5-mini" }).id).toBe("mastra/observations");
    expect(mastraMemory({ model: "openai/gpt-5-mini", id: "mini-2" }).id).toBe("mastra/mini-2");
  });
});

describe("GET /v1/memory/search", () => {
  test("ranks in the database, with highlights, a limit, and a stream", async () => {
    const { client, principal, say, server } = await start(await database(), {});
    const other = await server.service.createChannel(principal, "other", "public");
    await say("the lynx sleeps next to the lynx");
    await say("many cats, and one lynx among all of the other cats that were seen there");
    await say("a lynx elsewhere", other);
    await expect.poll(async () => (await client.searchMemory("lynx")).hits).toHaveLength(3);

    const { degraded, hits, query } = await client.searchMemory("lynx", { limit: 2 });
    expect({ degraded, query }).toEqual({ degraded: false, query: "lynx" });
    expect(hits).toHaveLength(2);
    expect(hits[0]?.highlights.join()).toContain("lynx");
    const inOther = await client.searchMemory("lynx", { streamId: other });
    expect(inOther.hits.map((hit) => hit.unit.canonicalText)).toEqual(["a lynx elsewhere"]);
    expect((await client.searchMemory("lynx\0")).hits).toHaveLength(3);
  });

  test("finds by meaning with an embedder, and only what may be read", async () => {
    const provider = await startEmbeddingsServer();
    cleanups.push(provider.close);
    const { client, principal, say, server } = await start(await database(), {
      index: postgresSearch({
        embedder: openAiEmbedder({
          baseUrl: provider.baseUrl,
          apiKey: "test-key",
          model: "test-model",
          dimensions: EMBEDDING_DIMENSIONS,
        }),
      }),
    });
    const secret = await server.service.createChannel(principal, "secret", "private");
    await say("the automobile is parked outside");
    await say("the board buys an automobile", secret);
    await expect.poll(async () => (await client.searchMemory("car")).hits, { timeout: 3000 }).toHaveLength(2);

    const actorId = await server.service.createActor(principal.orgId, "human", "Out");
    const outsider = new MessageLayerClient({
      baseUrl: server.address,
      principal: { ...principal, actorId, scopes: [] },
    });
    const { hits } = await outsider.searchMemory("car");
    expect(hits.map((hit) => hit.unit.canonicalText)).toEqual(["the automobile is parked outside"]);
  });

  test("an index that ignores what a principal may read leaks nothing", async () => {
    const { client, principal, say, server } = await start(await database(), {
      index: async ({ db }) => ({
        search: async () => {
          const { rows } = await db.query("SELECT id FROM memory_units");
          const ids = [...rows.map((row) => String(row.id)), "gone"];
          return { documents: ids.map((documentId) => ({ documentId, score: 1 })), degraded: false };
        },
        documentsChanged: () => undefined,
        dispose: async () => undefined,
      }),
    });
    const secret = await server.service.createChannel(principal, "secret", "private");
    await say("open");
    await say("hidden", secret);
    await expect.poll(async () => (await client.searchMemory("any")).hits).toHaveLength(2);

    for (const orgId of [principal.orgId, await server.service.createOrg("Other")]) {
      const outsider: Principal = {
        orgId,
        actorId: await server.service.createActor(orgId, "human", "Out"),
        scopes: [],
        provider: "test",
      };
      const { hits } = await new MessageLayerClient({ baseUrl: server.address, principal: outsider }).searchMemory("any");
      expect(hits.map((hit) => hit.unit.canonicalText)).toEqual(orgId === principal.orgId ? ["open"] : []);
    }
  });
});
