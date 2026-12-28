import { afterEach, describe, expect, test } from "vitest";
import { createPgliteDatabase, type SqlDatabase } from "../../src/db.js";
import { EmbeddingRejectedError, lakebaseSearch, openAiEmbedder, postgresSearch, searchPlugin } from "../../src/plugins/search.js";
import type { Embedder, SearchIndexFactory } from "../../src/plugins/search.js";
import { createSqlSearchIndex } from "../../src/plugins/search/sql-index.js";
import { MessageLayerClient } from "../../src/sdk/index.js";
import { rebuiltDialect } from "../helpers/rebuilt-dialect.js";
import { startServer, type RunningServer } from "../../src/server-runtime.js";
import { vector } from "../../src/storage/pglite.js";
import type { Principal } from "../../src/types.js";
import { EMBEDDING_DIMENSIONS, startEmbeddingsServer, type EmbeddingsServer } from "../helpers/embeddings-server.js";

const cleanups: (() => Promise<void>)[] = [];

afterEach(async () => {
  for (const cleanup of cleanups.splice(0).toReversed()) await cleanup();
});

const embeddings = async (): Promise<EmbeddingsServer> => {
  const server = await startEmbeddingsServer();
  cleanups.push(server.close);
  return server;
};

const database = async (): Promise<SqlDatabase> => {
  const db = await createPgliteDatabase("memory://", { extensions: { vector } });
  cleanups.push(async () => db.close?.());
  return db;
};

const embedder = (server: EmbeddingsServer, options: Partial<Parameters<typeof openAiEmbedder>[0]> = {}): Embedder =>
  openAiEmbedder({
    baseUrl: server.baseUrl,
    apiKey: "test-key",
    model: "test-model",
    dimensions: EMBEDDING_DIMENSIONS,
    ...options,
  });

type Setup = {
  server: RunningServer;
  close: () => Promise<void>;
  logs: string[];
  settled: () => Promise<void>;
  principal: Principal;
  say: (text: string, streamId?: string) => Promise<string>;
  channel: (name: string, visibility?: "public" | "private") => Promise<string>;
  search: (q: string, as?: Principal, params?: Record<string, string>) => Promise<{ found: string[]; degraded: boolean }>;
};

const start = async (db: SqlDatabase, createIndex: SearchIndexFactory, orgId?: string): Promise<Setup> => {
  const logs: string[] = [];
  let settled = async (): Promise<void> => undefined;
  const server = await startServer({
    port: 0,
    db,
    logger: (line) => logs.push(line),
    config: {
      port: 0,
      storage: { adapter: "pglite", path: "memory://" },
      artifacts: { kind: "memory" },
      plugins: [
        searchPlugin({
          index: async (ctx) => {
            const index = await createIndex(ctx);
            settled = index.settled ?? settled;
            return index;
          },
        }),
      ],
    },
  });
  let closed: Promise<void> | undefined;
  const close = async (): Promise<void> => (closed ??= server.close());
  cleanups.push(close);

  const org = orgId ?? (await server.service.createOrg("Acme"));
  const principal: Principal = {
    actorId: await server.service.createActor(org, "human", "Ada"),
    orgId: org,
    scopes: ["channel:create", "channel:admin", "thread:create", "message:append"],
    provider: "test",
  };
  const channel: Setup["channel"] = async (name, visibility = "public") =>
    server.service.createChannel(principal, name, visibility);
  const general = await channel(`general-${logs.length}-${principal.actorId.slice(0, 6)}`);

  return {
    server,
    close,
    logs,
    settled: async () => settled(),
    principal,
    channel,
    say: async (text, streamId = general) => {
      const { messageId } = await server.service.appendMessage(principal, {
        streamId,
        streamType: "channel",
        idempotencyKey: crypto.randomUUID(),
        parts: [{ type: "text", payload: { text } }],
      });
      return messageId;
    },
    search: async (q, as = principal, params = {}) => {
      const response = await fetch(
        `${server.address}/v1/search?${new URLSearchParams({ q, entityTypes: "message", ...params })}`,
        { headers: { "x-principal": JSON.stringify(as) } },
      );
      expect(response.status).toBe(200);
      const body = (await response.json()) as { hits: { entityId: string }[]; degraded: boolean };
      return { found: body.hits.map((hit) => hit.entityId), degraded: body.degraded };
    },
  };
};

const vectorsOf = async (db: SqlDatabase) => {
  const { rows } = await db.query(
    `SELECT body, embedding IS NOT NULL AS embedded FROM search_documents
      WHERE entity_type = 'message' ORDER BY body`,
  );
  return Object.fromEntries(rows.map((row) => [row.body, row.embedded]));
};

describe("keyword search", () => {
  test("a rare word outweighs common ones, and a short message a long one", async () => {
    const { say, search } = await start(await database(), postgresSearch());
    await Promise.all(Array.from({ length: 8 }, async (_, i) => say(`deploy the release number ${i}`)));
    const rare = await say("the kestrel migration needs a deploy");
    const long = await say(`kestrel ${"and many other words about nothing in particular ".repeat(20)}`);

    await expect.poll(async () => (await search("deploy kestrel")).found.length).toBe(10);
    const { found, degraded } = await search("deploy kestrel");
    expect(found[0]).toBe(rare);
    expect(found.slice(0, 2)).toContain(long);
    expect(degraded).toBe(false);
  });

  test("finds every text part, words with quotes and backslashes, and only what is readable", async () => {
    const { channel, say, search, server, principal } = await start(await database(), postgresSearch());
    const secret = await channel("secret", "private");
    await say("zebra plans", secret);
    const { messageId } = await server.service.appendMessage(principal, {
      streamId: secret,
      streamType: "channel",
      idempotencyKey: "parts",
      parts: [
        { type: "text", payload: { text: "first part" } },
        { type: "text", payload: { text: "it's in C:\\temp\\o'brien" } },
      ],
    });
    await expect.poll(async () => (await search("o'brien")).found).toEqual([messageId]);
    expect((await search("C:\\temp\\o'brien")).found).toEqual([messageId]);
    expect((await search("the and of")).found).toEqual([]);

    const outsider = { ...principal, actorId: await server.service.createActor(principal.orgId, "human", "Out") };
    expect((await search("zebra", outsider)).found).toEqual([]);
    expect((await search("zebra")).found).toHaveLength(1);
  });

  test("finds messages with characters that Postgres can't store, also when it starts", async () => {
    const db = await database();
    const first = await start(db, postgresSearch());
    const nul = await first.say("a lynx\0\0 with NULs");
    const half = await first.say("a lynx \ud83d with half an emoji 🐈");
    const escaped = await first.say("a lynx in \\u0000 or \\\\ud83d as text");
    const all = [nul, half, escaped].toSorted();
    await expect.poll(async () => (await first.search("lynx")).found.toSorted()).toEqual(all);
    expect((await first.search("lynx\0")).found).toHaveLength(3);
    const bodies = async () =>
      (await db.query("SELECT body FROM search_documents WHERE entity_type = 'message' ORDER BY body")).rows.map(
        (row) => row.body,
      );
    const expected = [
      "a lynx   with NULs",
      "a lynx   with half an emoji 🐈",
      "a lynx in \\u0000 or \\\\ud83d as text",
    ].toSorted();
    expect((await bodies()).toSorted()).toEqual(expected);

    await first.close();
    await db.query("DELETE FROM search_documents");
    const again = await start(db, postgresSearch(), first.principal.orgId);
    expect((await again.search("lynx")).found.toSorted()).toEqual(all);
  });

  test("a thread is still found after an edit that leaves its title as it was", async () => {
    const { channel, principal, say, search, server } = await start(await database(), postgresSearch());
    const zoo = await channel("zoo");
    const long = `ocelot ${"x".repeat(100)}`;
    const messageId = await say(`${long} puffin`, zoo);
    const thread = await server.service.createThread(principal, zoo, messageId, "public");
    const threads = async () => (await search("ocelot", principal, { entityTypes: "thread" })).found;
    await expect.poll(threads).toEqual([thread]);

    await server.service.editMessage(principal, messageId, [{ type: "text", payload: { text: `${long} walrus` } }]);
    await expect.poll(async () => (await search("walrus")).found).toEqual([messageId]);
    await expect.poll(threads).toEqual([thread]);
  });

  test("deleting a channel removes its text from the index", async () => {
    const db = await database();
    const { channel, search, server, principal } = await start(db, postgresSearch());
    const doomed = await channel("doomed");
    const { messageId } = await server.service.appendMessage(principal, {
      streamId: doomed,
      streamType: "channel",
      idempotencyKey: "parent",
      parts: [{ type: "text", payload: { text: "narwhal sighting" } }],
    });
    const thread = await server.service.createThread(principal, doomed, messageId, "public");
    await server.service.appendMessage(principal, {
      streamId: thread,
      streamType: "thread",
      idempotencyKey: "reply",
      parts: [{ type: "text", payload: { text: "another narwhal" } }],
    });
    await expect.poll(async () => (await search("narwhal")).found).toHaveLength(2);

    await server.service.deleteChannel({ ...principal, scopes: [...principal.scopes, "org:admin"] }, doomed);
    await expect
      .poll(async () => (await db.query("SELECT 1 FROM search_documents WHERE body LIKE '%narwhal%'")).rows)
      .toEqual([]);
  });

  test("the SDK returns hits with highlights and whether search was degraded", async () => {
    const { say, search, server, principal } = await start(await database(), postgresSearch());
    await say(`${"filler words ".repeat(30)} the ocelot arrived ${"more filler ".repeat(30)}`);
    await expect.poll(async () => (await search("ocelot")).found).toHaveLength(1);

    const client = new MessageLayerClient({ baseUrl: server.address, principal });
    const result = await client.search("ocelot", { entityTypes: ["message"] });
    expect(result.degraded).toBe(false);
    expect(result.hits[0]?.highlights.join(" ")).toContain("ocelot arrived");
    expect(result.hits[0]?.snippet).toHaveLength(158);
  });
});

describe("requests", () => {
  test("refuses requests without a principal, a query, or an actor of the org", async () => {
    const { principal, server } = await start(await database(), postgresSearch());
    const other = await server.service.createActor(await server.service.createOrg("Other"), "human", "Out");
    const status = async (path: string, as?: Principal) =>
      (await fetch(`${server.address}${path}`, { headers: as ? { "x-principal": JSON.stringify(as) } : {} })).status;

    for (const path of ["/v1/search", "/v1/search/suggest"]) {
      expect(await status(`${path}?q=ada`)).toBe(401);
      expect(await status(path, principal)).toBe(400);
      expect(await status(`${path}?q=ada&limit=0`, principal)).toBe(400);
      expect(await status(`${path}?q=ada`, { ...principal, actorId: other })).toBe(403);
    }
  });

  test("filters by type, stream and actor type, and limits suggestions", async () => {
    const { channel, principal, say, search, server } = await start(await database(), postgresSearch());
    const bot = await server.service.createActor(principal.orgId, "agent", "Ada Bot");
    const quiet = await channel("quiet");
    await say("ada spoke");
    const there = await say("ada wrote", quiet);
    await expect.poll(async () => (await search("ada")).found).toHaveLength(2);

    expect((await search("ada", principal, { streamId: quiet })).found).toEqual([there]);
    await expect
      .poll(async () => (await search("ada", principal, { entityTypes: "actor, nonsense,", actorType: "agent" })).found)
      .toEqual([bot]);
    expect((await search("ada", principal, { entityTypes: "", actorType: "robot" })).found).toHaveLength(4);

    const client = new MessageLayerClient({ baseUrl: server.address, principal });
    expect((await client.searchSuggest("ada", { limit: 1 })).suggestions).toHaveLength(1);
    expect((await client.searchSuggest("bot")).suggestions).toEqual([
      { entityType: "actor", entityId: bot, label: "Ada Bot", actorType: "agent" },
    ]);
  });

  test("fails when it can't check who may read a hit", async () => {
    const { principal, say, server } = await start(await database(), async ({ db }) => ({
      search: async () => {
        const { rows } = await db.query("SELECT id FROM search_documents WHERE entity_type = 'message'");
        await db.query("ALTER TABLE channels RENAME TO lost");
        return { documents: rows.map((row) => ({ documentId: String(row.id), score: 1 })), degraded: false };
      },
      documentsChanged: () => undefined,
      dispose: async () => undefined,
    }));
    await say("open");
    await expect.poll(async () => (await server.db.query("SELECT 1 FROM search_documents WHERE body = 'open'")).rows).toHaveLength(1);
    const response = await fetch(`${server.address}/v1/search?q=open`, {
      headers: { "x-principal": JSON.stringify(principal) },
    });
    expect(response.status).toBe(500);
  });

  test("an index that ignores what a principal may read leaks nothing", async () => {
    const { channel, principal, say, search, server } = await start(await database(), async ({ db }) => ({
      search: async () => {
        const { rows } = await db.query("SELECT id FROM search_documents ORDER BY id");
        const ids = [...rows.map((row) => String(row.id)), "gone"];
        return { documents: ids.map((documentId) => ({ documentId, score: 1 })), degraded: false };
      },
      documentsChanged: () => undefined,
      dispose: async () => undefined,
    }));
    const secret = await channel("secret", "private");
    const [hidden, open] = [await say("hidden", secret), await say("open")];
    await expect.poll(async () => (await search("anything")).found).toEqual(expect.arrayContaining([hidden, open]));

    const outsider = { ...principal, actorId: await server.service.createActor(principal.orgId, "human", "Out") };
    const { found } = await search("anything", outsider);
    expect(found).toContain(open);
    expect(found).not.toContain(hidden);
    expect(found).not.toContain(secret);
  });
});

describe("hybrid search", () => {
  test("finds a message by meaning, and keeps private ones private", async () => {
    const provider = await embeddings();
    const db = await database();
    const { channel, principal, say, search, server, settled } = await start(
      db,
      postgresSearch({ embedder: embedder(provider, { queryPrefix: "Query: " }) }),
    );
    const secret = await channel("secret", "private");
    const [automobile, puppy, hidden] = [
      await say("the automobile is parked outside"),
      await say("our puppy sleeps"),
      await say("the board buys an automobile", secret),
    ];
    await expect.poll(async () => Object.values(await vectorsOf(db))).toEqual([true, true, true]);
    await settled();

    const mine = await search("car");
    expect(mine.degraded).toBe(false);
    expect(new Set(mine.found.slice(0, 2))).toEqual(new Set([automobile, hidden]));
    expect(mine.found.at(-1)).toBe(puppy);

    const outsider = { ...principal, actorId: await server.service.createActor(principal.orgId, "human", "Out") };
    expect((await search("car", outsider)).found).toEqual([automobile, puppy]);
    expect(provider.requests.at(-1)).toEqual({
      model: "test-model",
      input: ["Query: car"],
      authorization: "Bearer test-key",
    });
  });

  test("gives keyword results and says so while the provider is down, then catches up", async () => {
    const provider = await embeddings();
    provider.intercept = (input) => ({
      status: 429,
      body: JSON.stringify({ error: { code: "rate_limit_exceeded", message: `can't embed ${input.join()}` } }),
    });
    const db = await database();
    const { logs, say, search } = await start(db, postgresSearch({ embedder: embedder(provider) }));
    const automobile = await say("the automobile is parked outside");

    await expect.poll(async () => (await search("automobile")).found).toEqual([automobile]);
    expect(await search("car")).toEqual({ found: [], degraded: true });
    expect(logs).toContainEqual(expect.stringContaining("searched by keyword only"));
    await expect.poll(() => logs).toContainEqual(expect.stringContaining("indexing failed, trying again in 1 s"));
    expect(logs).toContainEqual(expect.stringContaining("HTTP 429 rate_limit_exceeded"));
    expect(logs.join()).not.toContain("automobile");

    const asked = () => provider.requests.filter((request) => request.input.includes("the automobile is parked outside")).length;
    const before = asked();
    await say("our puppy sleeps");
    await expect.poll(async () => (await search("puppy")).found).toHaveLength(1);
    expect(asked()).toBe(before);

    provider.intercept = () => undefined;
    await expect.poll(async () => (await search("car")).found[0], { timeout: 5000 }).toBe(automobile);
  });

  test("a text that the provider refuses is found by keyword, and doesn't hold up the others", async () => {
    const provider = await embeddings();
    provider.intercept = (input) =>
      input.some((text) => text.includes("forbidden")) ? { status: 400, body: "refused" } : undefined;
    const db = await database();
    const before = await start(db, postgresSearch());
    const forbidden = await before.say("a forbidden automobile");
    const automobile = await before.say("an automobile");
    await expect.poll(async () => (await before.search("automobile")).found).toHaveLength(2);

    const { logs, search } = await start(db, postgresSearch({ embedder: embedder(provider) }), before.principal.orgId);
    await expect.poll(async () => await vectorsOf(db)).toEqual({ "a forbidden automobile": false, "an automobile": true });
    await expect.poll(() => logs).toContainEqual(expect.stringContaining("is found by keyword only: embeddings request failed: HTTP 400"));
    expect((await search("car")).found).toEqual([automobile]);
    expect((await search("forbidden")).found).toContain(forbidden);
  });

  test("a vector that comes after its message was edited is not stored", async () => {
    const provider = await embeddings();
    const db = await database();
    const real = embedder(provider);
    const asked: { release: () => void }[] = [];
    const { principal, say, server } = await start(
      db,
      postgresSearch({
        embedder: {
          ...real,
          embed: async (texts, input, signal) => {
            if (asked.length > 0) throw new Error("down");
            await new Promise<void>((release) => asked.push({ release }));
            return real.embed(texts, input, signal);
          },
        },
      }),
    );
    const messageId = await say("an automobile");
    await expect.poll(() => asked).toHaveLength(1);
    await server.service.editMessage(principal, messageId, [{ type: "text", payload: { text: "a puppy" } }]);
    await expect.poll(async () => vectorsOf(db)).toEqual({ "a puppy": false });
    asked[0]?.release();

    await expect.poll(() => provider.requests).toHaveLength(1);
    await new Promise((resolve) => setTimeout(resolve, 100));
    expect(await vectorsOf(db)).toEqual({ "a puppy": false });
  });

  test("a message that a server without search redacts is neither ranked nor embedded", async () => {
    const provider = await embeddings();
    const db = await database();
    const before = await start(db, postgresSearch());
    const lynx = await before.say("lynx kestrel");
    const redacted = await before.say("kestrel kestrel");
    const other = await before.say("lynx juniper");
    await expect.poll(async () => (await before.search("kestrel")).found).toHaveLength(2);
    await expect.poll(async () => (await before.search("juniper")).found).toHaveLength(1);

    const scoreOf = async (q: string, address = before.server.address) => {
      const client = new MessageLayerClient({ baseUrl: address, principal: before.principal });
      const { hits } = await client.search(q, { entityTypes: ["message"] });
      return hits.map(({ entityId, score }) => ({ entityId, score }));
    };
    const writer = await startServer({
      port: 0,
      db,
      logger: () => undefined,
      config: {
        port: 0,
        storage: { adapter: "pglite", path: "memory://" },
        artifacts: { kind: "memory" },
        plugins: [],
      },
    });
    cleanups.push(writer.close);
    await writer.service.redactMessage({ ...before.principal, scopes: ["message:redact"] }, redacted);

    const [kestrel, juniper] = [await scoreOf("kestrel"), await scoreOf("juniper")];
    expect(kestrel).toEqual([{ entityId: lynx, score: juniper[0]?.score }]);
    expect(juniper).toEqual([{ entityId: other, score: expect.any(Number) }]);

    // Search removes the row when it starts, unless it can't.
    const { rows } = await db.query("SELECT body FROM search_documents WHERE body = 'kestrel kestrel'");
    expect(rows).toHaveLength(1);
    await db.query("CREATE RULE keep AS ON DELETE TO search_documents DO INSTEAD NOTHING");
    const hybrid = await start(db, postgresSearch({ embedder: embedder(provider) }), before.principal.orgId);
    await expect.poll(async () => vectorsOf(db)).toEqual({ "kestrel kestrel": false, "lynx juniper": true, "lynx kestrel": true });
    await hybrid.settled();
    expect(provider.requests.flatMap((request) => request.input)).not.toContain("kestrel kestrel");
  });

  test("a refused batch is split without more requests at once", async () => {
    const provider = await embeddings();
    const db = await database();
    const before = await start(db, postgresSearch());
    await Promise.all(Array.from({ length: 16 }, async (_, i) => before.say(`automobile ${i}`)));
    await expect.poll(async () => (await before.search("automobile")).found).toHaveLength(16);

    const real = embedder(provider);
    let [now, most] = [0, 0];
    const { settled } = await start(
      db,
      postgresSearch({
        embedder: {
          ...real,
          embed: async (texts, input, signal) => {
            now += 1;
            most = Math.max(most, now);
            try {
              if (texts.includes("automobile 7")) throw new EmbeddingRejectedError("no sevens");
              return await real.embed(texts, input, signal);
            } finally {
              now -= 1;
            }
          },
        },
      }),
      before.principal.orgId,
    );
    await settled();
    expect(Object.entries(await vectorsOf(db)).filter(([, embedded]) => embedded !== true)).toEqual([["automobile 7", false]]);
    expect(most).toBe(1);
  });

  test("another model embeds every document again, the same one none", async () => {
    const provider = await embeddings();
    const db = await database();
    const first = await start(db, postgresSearch({ embedder: embedder(provider) }));
    await first.say("the automobile is parked outside");
    await expect.poll(async () => Object.values(await vectorsOf(db))).toEqual([true]);
    await first.close();
    const documents = () => provider.requests.map((request) => `${request.model}: ${request.input.join()}`);
    expect(documents()).toEqual(["test-model: the automobile is parked outside"]);

    const reopened = await start(db, postgresSearch({ embedder: embedder(provider) }), first.principal.orgId);
    await reopened.settled();
    expect(documents()).toHaveLength(1);

    const other = await start(
      db,
      postgresSearch({ embedder: embedder(provider, { model: "other", batchSize: 1, maxInputChars: 14 }) }),
      first.principal.orgId,
    );
    await other.settled();
    expect(documents().slice(1)).toEqual(["other: the automobile"]);
    expect((await other.search("car")).found).toHaveLength(1);
  });

  test("a server with another model leaves the vectors of the new one alone, and searches by keyword", async () => {
    const provider = await embeddings();
    const db = await database();
    const before = await start(db, postgresSearch({ embedder: embedder(provider, { model: "old" }) }));
    const automobile = await before.say("an automobile");
    await expect.poll(async () => vectorsOf(db)).toEqual({ "an automobile": true });

    const real = embedder(provider);
    const shorter: Embedder = {
      ...real,
      dimensions: 1,
      embed: async (texts, input, signal) => (await real.embed(texts, input, signal)).map((vector) => vector.slice(0, 1)),
    };
    const after = await start(db, postgresSearch({ embedder: shorter }), before.principal.orgId);
    await expect.poll(async () => vectorsOf(db)).toEqual({ "an automobile": true });

    await before.say("our puppy sleeps");
    await expect.poll(async () => (await before.search("puppy")).found).toHaveLength(1);
    await before.settled();
    expect(await vectorsOf(db)).toEqual({ "an automobile": true, "our puppy sleeps": false });
    expect((await before.search("automobile")).found).toEqual([automobile]);
    expect(before.logs.join()).not.toContain("failed");

    await after.say("a kitten");
    await expect.poll(async () => vectorsOf(db)).toEqual({ "a kitten": true, "an automobile": true, "our puppy sleeps": true });
  });

  test("asks a model that can shorten its vectors for the dimensions", async () => {
    const provider = await embeddings();
    const signal = new AbortController().signal;
    await embedder(provider).embed(["lynx"], "document", signal);
    await embedder(provider, { requestDimensions: true }).embed(["lynx"], "document", signal);
    expect(provider.requests.map((request) => request.dimensions)).toEqual([undefined, EMBEDDING_DIMENSIONS]);
  });

  test("an embedder that never answers holds up neither a search nor a stop", async () => {
    const provider = await embeddings();
    const silent: Embedder = { ...embedder(provider), embed: async () => Promise.withResolvers<never>().promise };
    const { close, say, search } = await start(await database(), postgresSearch({ embedder: silent }));
    const messageId = await say("an automobile");
    await expect.poll(async () => await search("automobile"), { timeout: 8000 }).toEqual({ found: [messageId], degraded: true });
    await close();
  });

  test("stopping the server stops the embedding of a backlog", async () => {
    const provider = await embeddings();
    const db = await database();
    const before = await start(db, postgresSearch());
    await Promise.all(Array.from({ length: 12 }, async (_, i) => before.say(`automobile ${i}`)));
    await expect.poll(async () => (await before.search("automobile")).found).toHaveLength(12);

    const { close, logs } = await start(
      db,
      postgresSearch({
        embedder: {
          ...embedder(provider),
          batchSize: 1,
          embed: async (_texts, _input, signal) =>
            new Promise((_, reject) => {
              signal.addEventListener("abort", () => reject(new Error("aborted")));
            }),
        },
      }),
      before.principal.orgId,
    );
    await close();
    expect(logs.filter((line) => line.includes("indexing failed"))).toEqual([]);
  });

  test.each([
    ["{}", "unexpected embeddings response"],
    [JSON.stringify({ data: [] }), "expected 1 embeddings from test-model/4/6000, got 0"],
    [JSON.stringify({ data: [{ index: 0, embedding: [1] }] }), "expected embeddings with 4 dimensions from test-model/4/6000, got 1. Set `dimensions: 1`, or `requestDimensions: true`"],
  ])("reports a provider that answers %s", async (body, message) => {
    const provider = await embeddings();
    provider.intercept = () => ({ status: 200, body });
    const { logs, search } = await start(await database(), postgresSearch({ embedder: embedder(provider) }));

    expect(await search("car")).toEqual({ found: [], degraded: true });
    expect(logs).toContainEqual(expect.stringContaining(message));
  });
});

describe("index maintenance", () => {
  // PGlite can't rebuild an index concurrently. tests/postgres/search-index.test.ts has the case that works.
  test("a failed rebuild is reported and tried again", async () => {
    const db = await database();
    const { logs, say, search, settled } = await start(db, async (ctx) =>
      createSqlSearchIndex(ctx, rebuiltDialect, undefined),
    );
    const failures = () => logs.filter((line) => line.includes("[search] indexing failed, trying again in"));

    await say("lynx");
    await expect.poll(failures).not.toEqual([]);
    await expect.poll(() => failures().length, { timeout: 5000 }).toBeGreaterThan(1);
    expect(failures()[1]).toContain("trying again in 2 s");
    expect((await search("lynx")).found).toHaveLength(1);
  });

  test("the keyword index is rebuilt while the embeddings provider is down", async () => {
    const provider = await embeddings();
    provider.intercept = () => ({ status: 429, body: "slow down" });
    const db = await database();
    const rebuilds: string[] = [];
    const { say } = await start(db, async (ctx) =>
      createSqlSearchIndex(
        {
          ...ctx,
          db: {
            tx: async (work) => ctx.db.tx(work),
            query: async (sql, params) => {
              if (sql.startsWith("REINDEX")) rebuilds.push(sql);
              return ctx.db.query(sql.replace("CONCURRENTLY", ""), params);
            },
          },
        },
        { ...rebuiltDialect, vector: { ...rebuiltDialect.vector, index: { name: "idx_search_documents_vector", definition: "hnsw (embedding vector_cosine_ops)" } } },
        embedder(provider),
      ),
    );
    await say("lynx");
    await expect.poll(() => rebuilds.join(), { timeout: 5000 }).toContain("idx_search_documents_text");
  });

  test("tries again to remove a redacted message that couldn't be removed", async () => {
    const db = await database();
    const { channel, logs, principal, say, search, server } = await start(db, postgresSearch());
    const zoo = await channel("zoo");
    const messageId = await say("lynx", zoo);
    await server.service.createThread(principal, zoo, messageId, "public");
    const client = new MessageLayerClient({ baseUrl: server.address, principal });
    const titles = async () => (await client.searchSuggest("lynx")).suggestions.map((suggestion) => suggestion.label);
    await expect.poll(async () => (await search("lynx")).found).toEqual([messageId]);
    await expect.poll(titles).toEqual(["re: lynx"]);

    await db.query(`CREATE FUNCTION refuse() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'no'; END $$`);
    await db.query("CREATE TRIGGER refuse BEFORE DELETE ON search_documents FOR EACH ROW EXECUTE FUNCTION refuse()");
    await server.service.redactMessage(principal, messageId);
    await expect.poll(() => logs).toContainEqual(expect.stringContaining("[search] update failed, trying again in 1 s"));
    const rows = async () => (await db.query("SELECT 1 FROM search_documents WHERE body LIKE '%lynx%'")).rows;
    expect(await rows()).toHaveLength(2);
    expect((await search("lynx", principal, { entityTypes: "message,thread" })).found).toEqual([]);
    expect(await titles()).toEqual([]);
    const other = await say("lynx that is less relevant, since this message is a longer one");
    await expect.poll(async () => (await search("lynx", principal, { limit: "1" })).found).toEqual([other]);

    await db.query("DROP TRIGGER refuse ON search_documents");
    await expect.poll(rows, { timeout: 5000 }).toHaveLength(1);
  });

  test("a failed write is not tried again after the server stopped", async () => {
    const db = await database();
    const { close, logs, say } = await start(db, postgresSearch());
    const failures = () => logs.filter((line) => line.includes("[search] update failed"));
    await db.query(
      `CREATE FUNCTION refuse() RETURNS trigger LANGUAGE plpgsql AS $$
       BEGIN PERFORM pg_sleep(0.1); RAISE EXCEPTION 'no'; END $$`,
    );
    await db.query("CREATE TRIGGER refuse BEFORE INSERT ON search_documents FOR EACH ROW EXECUTE FUNCTION refuse()");
    await Promise.all(Array.from({ length: 5 }, async (_, i) => say(`lynx ${i}`)));
    await expect.poll(failures).not.toEqual([]);
    await close();
    const before = failures().length;
    expect(before).toBeLessThan(5);
    await new Promise((resolve) => setTimeout(resolve, 1200));
    expect(failures()).toHaveLength(before);
  });

  test("goes on with the next message after one couldn't be indexed", async () => {
    const db = await database();
    const { say, search } = await start(db, postgresSearch());
    const indexed = async (body: string) =>
      (await db.query("SELECT 1 FROM search_documents WHERE body = ?", [body])).rows.length;

    await db.query("ALTER TABLE search_documents ADD CONSTRAINT no_lynx CHECK (body <> 'lynx')");
    await say("lynx");
    const next = await say("ocelot");

    await expect.poll(async () => (await search("ocelot")).found).toEqual([next]);
    expect(await indexed("lynx")).toBe(0);
  });

  test("says which extension the database lacks", async () => {
    await expect(start(await database(), lakebaseSearch())).rejects.toThrow("lakebase_text");

    const withoutVector = await createPgliteDatabase("memory://");
    cleanups.push(async () => withoutVector.close?.());
    await expect(start(withoutVector, postgresSearch({ embedder: embedder(await embeddings()) }))).rejects.toThrow(
      'search with an embedder needs the Postgres extension "vector". On PGlite, use postgresSearch and pass `{ extensions: { vector } }`',
    );
  });
});
