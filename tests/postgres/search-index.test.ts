import { Client } from "pg";
import { expect, test } from "vitest";
import { createPostgresDatabase } from "../../src/db.js";
import type { SqlDatabase } from "../../src/db.js";
import { openAiEmbedder, postgresSearch, searchPlugin } from "../../src/plugins/search.js";
import type { SearchIndexFactory } from "../../src/plugins/search.js";
import { indexMessages, searchDocuments } from "../../src/plugins/search/documents.js";
import { setUpVectors } from "../../src/plugins/search/vectors.js";
import { createSqlSearchIndex } from "../../src/plugins/search/sql-index.js";
import { startServer } from "../../src/server-runtime.js";
import type { Principal } from "../../src/types.js";
import { rebuiltDialect } from "../helpers/rebuilt-dialect.js";

const url = process.env.POSTGRES_TEST_URL;

const lockWaiters = async (db: SqlDatabase): Promise<number> => {
  const { rows } = await db.query(
    "SELECT 1 FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND datname = current_database()",
  );
  return rows.length;
};

const withServer = async (
  createIndex: SearchIndexFactory,
  run: (setup: {
    say: (text: string) => Promise<void>;
    count: (q: string) => Promise<number>;
    file: () => Promise<unknown>;
    logs: string[];
    db: SqlDatabase;
  }) => Promise<void>,
): Promise<void> => {
  if (url === undefined || url.length === 0) {
    throw new Error("set POSTGRES_TEST_URL to an empty Postgres database (see CONTRIBUTING.md)");
  }

  // The other tests leave documents in the database, and this one counts them.
  const schema = `search_${crypto.randomUUID().replaceAll("-", "")}`;
  const admin = new Client({ connectionString: url });
  await admin.connect();
  await admin.query(`CREATE SCHEMA ${schema}`);
  const own = new URL(url);
  own.searchParams.set("options", `-c search_path=${schema}`);
  const db = await createPostgresDatabase(own.href);
  const logs: string[] = [];
  const server = await startServer({
    port: 0,
    db,
    logger: (line) => logs.push(line),
    config: {
      port: 0,
      storage: { adapter: "postgres", path: url },
      artifacts: { kind: "memory" },
      plugins: [searchPlugin({ index: createIndex })],
    },
  });

  try {
    const orgId = await server.service.createOrg("Acme");
    const principal: Principal = {
      actorId: await server.service.createActor(orgId, "human", "Ada"),
      orgId,
      scopes: ["channel:create", "message:append"],
      provider: "test",
    };
    const streamId = await server.service.createChannel(principal, "general", "public");

    await run({
      db,
      logs,
      say: async (text) => {
        await server.service.appendMessage(principal, {
          streamId,
          streamType: "channel",
          idempotencyKey: crypto.randomUUID(),
          parts: [{ type: "text", payload: { text } }],
        });
      },
      count: async (q) => {
        const response = await fetch(`${server.address}/v1/search?${new URLSearchParams({ q, entityTypes: "message" })}`, {
          headers: { "x-principal": JSON.stringify(principal) },
        });
        return ((await response.json()) as { hits: unknown[] }).hits.length;
      },
      file: async () =>
        (await db.query("SELECT relfilenode FROM pg_class WHERE oid = to_regclass('idx_search_documents_text')")).rows[0]
          ?.relfilenode,
    });
  } finally {
    await server.close();
    await db.close?.();
    await admin.query(`DROP SCHEMA ${schema} CASCADE`);
    await admin.end();
  }
};

test("search indexes and finds messages that arrive at once", async () => {
  await withServer(postgresSearch(), async ({ count, say }) => {
    await Promise.all(Array.from({ length: 10 }, async (_, i) => say(`lynx ${i}`)));
    await expect.poll(async () => count("lynx")).toBe(10);
  });
});

test("an index that keeps old statistics is rebuilt once the documents doubled", async () => {
  await withServer(
    async (ctx) => createSqlSearchIndex(ctx, rebuiltDialect, undefined),
    async ({ count, file, logs, say }) => {
      const before = await file();

      await Promise.all(Array.from({ length: 40 }, async (_, i) => say(`ocelot ${i}`)));
      await expect.poll(async () => count("ocelot")).toBe(20);
      await expect.poll(file, { timeout: 10_000 }).not.toBe(before);
      expect(logs.filter((line) => line.startsWith("[search]"))).toEqual([]);
    },
  );
});

test("a message that is edited while it is indexed gets a document of its new text", async () => {
  await withServer(postgresSearch(), async ({ count, db, say }) => {
    await say("lynx");
    await expect.poll(async () => count("lynx")).toBe(1);
    const { rows } = await db.query("SELECT entity_id FROM search_documents WHERE body = 'lynx'");
    const id = String(rows[0]?.entity_id);
    await db.query("DELETE FROM search_documents WHERE entity_id = ?", [id]);

    let indexing: Promise<void> | undefined;
    await db.tx(async (tx) => {
      await tx.query("UPDATE messages SET changed_seq = 7 WHERE id = ?", [id]);
      await tx.query(`UPDATE message_parts SET payload_json = '{"text":"ocelot"}' WHERE message_id = ?`, [id]);
      indexing = indexMessages(db, { id });
      await expect.poll(async () => lockWaiters(db)).toBe(1);
    });
    await indexing;

    const document = await db.query("SELECT body, source_changed_seq FROM search_documents WHERE entity_id = ?", [id]);
    expect(document.rows).toEqual([{ body: "ocelot", source_changed_seq: 7 }]);
  });
});

test("two servers that start at once with other models agree on the vectors", async () => {
  await withServer(postgresSearch(), async ({ db }) => {
    const model = (dimensions: number) =>
      openAiEmbedder({ baseUrl: "http://127.0.0.1:1", apiKey: "unused", model: "test-model", dimensions });
    const table = await searchDocuments(db);
    await setUpVectors(db, table, "vector", model(4));

    let starting: Promise<unknown> | undefined;
    await db.tx(async (tx) => {
      await tx.query("LOCK TABLE search_documents IN ROW EXCLUSIVE MODE");
      const first = setUpVectors(db, table, "vector", model(2));
      await expect.poll(async () => lockWaiters(db), { timeout: 5000 }).toBe(1);
      const second = setUpVectors(db, table, "vector", model(4));
      await expect.poll(async () => lockWaiters(db), { timeout: 5000 }).toBe(2);
      starting = Promise.all([first, second]);
    });
    await starting;

    const { rows } = await db.query(
      `SELECT format_type(a.atttypid, a.atttypmod) AS type, s.value AS state
         FROM pg_attribute a, search_index_state s
        WHERE a.attrelid = to_regclass('search_documents') AND a.attname = 'embedding' AND s.key = 'embedder of search_documents'`,
    );
    expect(rows).toEqual([{ type: "vector(4)", state: "test-model/4/6000 (4)" }]);
  });
});

test("two servers that start at once create the indexes once", async () => {
  await withServer(postgresSearch(), async ({ db, logs }) => {
    const index = "idx_search_documents_text";
    const table = await searchDocuments(db);
    for (const _ of Array.from({ length: 5 })) {
      await db.query(`DROP INDEX ${index}`);
      const [one, two] = await Promise.all(
        [1, 2].map(async () => postgresSearch()({ db, logger: (line) => logs.push(line), table })),
      );
      await Promise.all([one?.dispose(), two?.dispose()]);
      const { rows } = await db.query("SELECT 1 WHERE to_regclass(?) IS NOT NULL", [index]);
      expect(rows).toHaveLength(1);
    }
  });
});
