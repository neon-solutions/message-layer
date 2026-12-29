import { buffersRead, countQueries } from "@neon/verify";
import { Effect } from "effect";
import { buildUnreadSummarySql } from "../../src/core/messages-query-sql.js";
import { validateUnreadSummaryOptions } from "../../src/core/messages-query-validation.js";
import { Pool } from "pg";
import { expect, test } from "vitest";
import { createPostgresDatabaseFromPool } from "../../src/db.js";
import { MessageLayer } from "../../src/service.js";
import { bootstrapOrg } from "../helpers/harness.js";

test("writing a multipart message costs one insert per batch and preserves part order", async () => {
  const connectionString = process.env.POSTGRES_TEST_URL;
  if (!connectionString) throw new Error("set POSTGRES_TEST_URL to an empty Postgres database");
  const pool = new Pool({ connectionString });
  try {
    const service = new MessageLayer(await createPostgresDatabaseFromPool(pool));
    try {
      const { admin, orgId } = await bootstrapOrg(service);
      const streamId = await service.createChannel(admin, "parts", "public");
      const parts = Array.from({ length: 513 }, (_, i) => ({
        type: "text" as const,
        payload: { text: String(i) },
      }));
      const write = (count: number) => countQueries(pool, () => service.appendMessage(admin, {
        streamType: "channel",
        streamId,
        parts: parts.slice(0, count),
        idempotencyKey: String(count),
      }));
      const single = await write(1);
      expect(await write(64)).toBe(single);
      expect(await write(513)).toBe(single + 1);
      const messages = await service.listMessages(admin, streamId);
      expect(messages[2].parts).toEqual(parts.map((part, index) => ({ ...part, index })));
      expect((await service.verifyAuditChain(orgId)).valid).toBe(true);
    } finally {
      await service.dispose();
    }
  } finally {
    await pool.end();
  }
});

test("unread counts for one stream stay bounded as history and unrelated streams grow", async () => {
  const connectionString = process.env.POSTGRES_TEST_URL;
  if (!connectionString) throw new Error("set POSTGRES_TEST_URL to an empty Postgres database");
  const pool = new Pool({ connectionString });
  try {
    const service = new MessageLayer(await createPostgresDatabaseFromPool(pool));
    try {
      const { admin, orgId } = await bootstrapOrg(service);
      const streamId = await service.createChannel(admin, "history", "private");
      await service.updateCursor(admin, streamId, 0, 0);
      const options = await Effect.runPromise(validateUnreadSummaryOptions({ streamIds: [streamId] }));
      const { sql, params } = buildUnreadSummarySql(admin, options);
      let index = 0;
      const query = { text: sql.replaceAll("?", () => `$${++index}`), values: params };
      const reads = await buffersRead(pool, {
        query,
        sizes: [1_000, 20_000],
        seed: async (client, first, last) => {
          await client.query(
            `INSERT INTO messages(id,org_id,stream_id,stream_type,actor_id,stream_seq,idempotency_key,created_at)
             SELECT $2::text || n, $1, $2, 'channel', $3, n, n::text, '2026-01-01T00:00:00Z'
             FROM generate_series($4::int, $5::int) AS n`,
            [orgId, streamId, admin.actorId, first, last],
          );
          await client.query("UPDATE cursors SET last_seen_seq=$1 WHERE stream_id=$2", [last - 10, streamId]);
          expect((await client.query(query)).rows).toMatchObject([{ unread_count: 10, latest_seq: last }]);
        },
      });
      expect(reads[1].buffers).toBeLessThan(reads[0].buffers + 40);

      await service.appendMessage(admin, {
        streamType: "channel",
        streamId,
        parts: [{ type: "text", payload: { text: "unread" } }],
        idempotencyKey: "unread",
      });
      const streams = await buffersRead(pool, {
        query,
        sizes: [100, 10_000],
        seed: async (client, first, last) => {
          await client.query(
            `INSERT INTO channels(id,org_id,name,visibility,created_by_actor_id,created_at)
             SELECT $2::text || n, $1, n::text, 'public', $3, '2026-01-01T00:00:00Z'
             FROM generate_series($4::int, $5::int) AS n`,
            [orgId, streamId, admin.actorId, first, last],
          );
          expect((await client.query(query)).rows).toMatchObject([{ stream_id: streamId, unread_count: 1 }]);
        },
      });
      expect(streams[1].buffers).toBeLessThan(streams[0].buffers + 40);
    } finally {
      await service.dispose();
    }
  } finally {
    await pool.end();
  }
});
