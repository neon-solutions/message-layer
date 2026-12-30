import { buffersRead } from "@neon/verify";
import { Effect } from "effect";
import { Pool } from "pg";
import type { PoolClient } from "pg";
import { afterEach, beforeEach, expect, test } from "vitest";
import { buildUnreadSummarySql } from "../../src/core/messages-query-sql.js";
import { validateUnreadSummaryOptions } from "../../src/core/messages-query-validation.js";
import { buildNotifiedActorsSql } from "../../src/core/notifications-sql.js";
import type { SqlQuery } from "../../src/core/readable-streams-sql.js";
import { createPostgresDatabaseFromPool } from "../../src/db.js";
import { MessageLayer } from "../../src/service.js";
import type { UnreadSummaryOptions } from "../../src/types.js";
import { bootstrapOrg } from "../helpers/harness.js";

let pool: Pool;
let service: MessageLayer;

beforeEach(async () => {
  const connectionString = process.env.POSTGRES_TEST_URL ?? "";

  if (connectionString.length === 0) {
    throw new Error("set POSTGRES_TEST_URL to an empty Postgres database (see CONTRIBUTING.md)");
  }

  pool = new Pool({ connectionString });
  service = new MessageLayer(await createPostgresDatabaseFromPool(pool));
});

afterEach(async () => {
  await service.dispose();
  await pool.end();
});

const toPgQuery = ({ sql, params }: SqlQuery) => {
  let index = 0;

  return { text: sql.replaceAll("?", () => `$${++index}`), values: [...params] };
};

/** Other agents of the org, each with a setting for the org and one for the channel. */
const addActorsWithSettings = async (
  client: Pick<PoolClient, "query">,
  { orgId, streamId, first, last }: { orgId: string; streamId: string; first: number; last: number },
) => {
  await client.query(
    `INSERT INTO actors(id,org_id,type,display_name,created_at)
     SELECT $1::text || '_' || n, $1, 'agent', n::text, '2026-01-01T00:00:00Z'
     FROM generate_series($2::int, $3::int) AS n`,
    [orgId, first, last],
  );

  await client.query(
    `INSERT INTO notification_settings(org_id,stream_id,actor_id,level,updated_by_actor_id,updated_at)
     SELECT $1, scope, $1::text || '_' || n, 'none', $1, '2026-01-01T00:00:00Z'
     FROM generate_series($3::int, $4::int) AS n, unnest(ARRAY['', $2::text]) AS scope`,
    [orgId, streamId, first, last],
  );
};

test("deciding whether an event notifies one actor costs the same in an org with many", async () => {
  const { admin, orgId } = await bootstrapOrg(service);
  const streamId = await service.createChannel(admin, "deploys", "public", "none");

  await service.setNotificationLevel(admin, { level: "all", streamId });

  const query = toPgQuery(
    buildNotifiedActorsSql({
      orgId,
      streamId,
      addressed: [],
      actorIds: [admin.actorId],
      limit: undefined,
      notificationLevel: undefined,
    }),
  );

  const reads = await buffersRead(pool, {
    query,
    sizes: [100, 10_000],
    seed: async (client, first, last) => {
      await addActorsWithSettings(client, { orgId, streamId, first, last });
      expect((await client.query(query)).rows).toEqual([{ id: admin.actorId }]);
    },
  });

  expect(reads[1]?.buffers).toBeLessThan((reads[0]?.buffers ?? 0) + 40);
});

test("unread counts of one actor cost the same as other actors add settings", async () => {
  const { admin, orgId } = await bootstrapOrg(service);
  const streamId = await service.createChannel(admin, "deploys", "public", "none");

  await service.setNotificationLevel(admin, { level: "all" });

  await service.appendMessage(admin, {
    streamType: "channel",
    streamId,
    parts: [{ type: "text", payload: { text: "shipped" } }],
    idempotencyKey: "shipped",
  });

  const options = await Effect.runPromise(validateUnreadSummaryOptions({}));
  const query = toPgQuery(buildUnreadSummarySql(admin, options));

  const reads = await buffersRead(pool, {
    query,
    sizes: [100, 10_000],
    seed: async (client, first, last) => {
      await addActorsWithSettings(client, { orgId, streamId, first, last });

      expect((await client.query(query)).rows).toMatchObject([
        { stream_id: streamId, unread_count: 1 },
      ]);
    },
  });

  expect(reads[1]?.buffers).toBeLessThan((reads[0]?.buffers ?? 0) + 40);
});

test.each([
  { channel: "none", org: "none", byDefault: "none" },
  { channel: "none", org: "none", byDefault: undefined },
  { channel: "none", org: "all", byDefault: undefined },
  // Without own settings.
  { channel: null, org: null, byDefault: "none" },
] as const)(
  "finding out that nobody is notified takes no lookup for each reader: %o",
  async ({ channel, org, byDefault }) => {
    const { admin, orgId } = await bootstrapOrg(service);
    const streamId = await service.createChannel(admin, "deploys", "public", byDefault);

    await service.setNotificationLevel(admin, { level: "none", streamId });

    const query = toPgQuery(
      buildNotifiedActorsSql({
        orgId,
        streamId,
        addressed: [],
        actorIds: undefined,
        limit: 1,
        notificationLevel: undefined,
      }),
    );

    const reads = await buffersRead(pool, {
      query,
      sizes: [100, 10_000],
      seed: async (client, first, last) => {
        await addActorsWithSettings(client, { orgId, streamId, first, last });
        await client.query(
          `UPDATE notification_settings SET level = CASE stream_id WHEN '' THEN $2 ELSE $3 END
           WHERE org_id = $1 AND actor_id LIKE $1 || '_%' AND $2::text IS NOT NULL`,
          [orgId, org, channel],
        );
        await client.query(
          `DELETE FROM notification_settings
           WHERE org_id = $1 AND actor_id LIKE $1 || '_%' AND $2::text IS NULL`,
          [orgId, org],
        );
        expect((await client.query(query)).rows).toEqual([]);
      },
    });

    // A lookup reads several pages, so this many readers would take far more than one each.
    expect(reads[1]?.buffers).toBeLessThan(10_000);
  },
);

test("unread counts take no settings lookup for each thread", async () => {
  const { admin, orgId } = await bootstrapOrg(service);
  const streamId = await service.createChannel(admin, "general", "public");

  await addActorsWithSettings(pool, { orgId, streamId, first: 1, last: 1000 });

  const measure = async (options: UnreadSummaryOptions) => {
    const validated = await Effect.runPromise(validateUnreadSummaryOptions(options));

    const reads = await buffersRead(pool, {
      query: toPgQuery(buildUnreadSummarySql(admin, validated)),
      sizes: [100, 10_000],
      seed: async (client, first, last) => {
        await client.query(
          `INSERT INTO threads(id,org_id,channel_id,parent_message_id,visibility,created_by_actor_id,created_at)
           SELECT $1::text || '_' || n, $2, $1, $1 || n, 'public', $3, '2026-01-01T00:00:00Z'
           FROM generate_series($4::int, $5::int) AS n`,
          [streamId, orgId, admin.actorId, first, last],
        );
      },
    });

    return reads[1]?.buffers ?? 0;
  };

  // The level of the request takes the place of the settings, so nothing reads them.
  const withoutSettings = await measure({ notificationLevel: "all" });

  // A lookup reads at least one page, so one for each thread would add 10,000.
  await expect(measure({})).resolves.toBeLessThan(withoutSettings + 1000);
});
