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

type OtherActors = {
  readonly orgId: string;
  readonly streamId: string;
  readonly first: number;
  readonly last: number;
  /** Their settings for the org and the channel. Null adds none. */
  readonly levels?: { readonly org: string; readonly channel: string } | null;
};

/** Other agents of the org. */
const addActors = async (
  client: Pick<PoolClient, "query">,
  { orgId, streamId, first, last, levels = { org: "none", channel: "none" } }: OtherActors,
) => {
  await client.query(
    `INSERT INTO actors(id,org_id,type,display_name,created_at)
     SELECT $1::text || '_' || n, $1, 'agent', n::text, '2026-01-01T00:00:00Z'
     FROM generate_series($2::int, $3::int) AS n`,
    [orgId, first, last],
  );

  if (levels === null) {
    return;
  }

  await client.query(
    `INSERT INTO notification_settings(org_id,stream_id,actor_id,level,updated_by_actor_id,updated_at)
     SELECT $1, scope, $1::text || '_' || n, level, $1, '2026-01-01T00:00:00Z'
     FROM generate_series($3::int, $4::int) AS n, (VALUES ('', $5::text), ($2::text, $6::text)) AS own(scope, level)`,
    [orgId, streamId, first, last, levels.org, levels.channel],
  );
};

/**
 * How often a query looks into the settings, after `seed` and without keeping what that added. The
 * pages it reads would vary with the plan and with the dead rows of the tests before.
 */
const settingsLookups = async (query: SqlQuery, seed: (client: PoolClient) => Promise<void>) => {
  const client = await pool.connect();

  try {
    await client.query("BEGIN");
    await seed(client);

    const { text, values } = toPgQuery(query);
    const { rows } = await client.query({ text: `EXPLAIN (ANALYZE) ${text}`, values });

    const loops = rows.flatMap((row) => {
      const [, count] = /on notification_settings .*loops=(\d+)/u.exec(String(row["QUERY PLAN"])) ?? [];

      return count === undefined ? [] : [Number(count)];
    });

    expect(loops).not.toEqual([]);

    return loops.reduce((sum, count) => sum + count, 0);
  } finally {
    await client.query("ROLLBACK");
    client.release();
  }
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
      await addActors(client, { orgId, streamId, first, last });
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
      await addActors(client, { orgId, streamId, first, last });

      expect((await client.query(query)).rows).toMatchObject([
        { stream_id: streamId, unread_count: 1 },
      ]);
    },
  });

  expect(reads[1]?.buffers).toBeLessThan((reads[0]?.buffers ?? 0) + 40);
});

test.each([
  { levels: { channel: "none", org: "none" }, byDefault: "none" },
  { levels: { channel: "none", org: "none" }, byDefault: undefined },
  { levels: { channel: "none", org: "all" }, byDefault: undefined },
  { levels: null, byDefault: "none" },
] as const)(
  "finding out that nobody is notified takes no lookup for each reader: %o",
  async ({ levels, byDefault }) => {
    const { admin, orgId } = await bootstrapOrg(service);
    const streamId = await service.createChannel(admin, "deploys", "public", byDefault);

    await service.setNotificationLevel(admin, { level: "none", streamId });

    const query = buildNotifiedActorsSql({
      orgId,
      streamId,
      addressed: [],
      actorIds: undefined,
      limit: 1,
      notificationLevel: undefined,
    });

    const lookups = await settingsLookups(query, async (client) => {
      await addActors(client, { orgId, streamId, first: 1, last: 10_000, levels });
      expect((await client.query(toPgQuery(query))).rows).toEqual([]);
    });

    expect(lookups).toBeLessThan(10);
  },
);

test("unread counts take no settings lookup for each thread", async () => {
  const { admin, orgId } = await bootstrapOrg(service);
  const streamId = await service.createChannel(admin, "general", "public");

  await addActors(pool, { orgId, streamId, first: 1, last: 1000 });

  const options = await Effect.runPromise(validateUnreadSummaryOptions({}));

  const lookups = await settingsLookups(buildUnreadSummarySql(admin, options), async (client) => {
    await client.query(
      `INSERT INTO threads(id,org_id,channel_id,parent_message_id,visibility,created_by_actor_id,created_at)
       SELECT $1::text || '_' || n, $2, $1, $1 || n, 'public', $3, '2026-01-01T00:00:00Z'
       FROM generate_series(1, 10000) AS n`,
      [streamId, orgId, admin.actorId],
    );
  });

  expect(lookups).toBeLessThan(10);
});
