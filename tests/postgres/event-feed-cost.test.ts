import { buffersRead } from "@neon/verify";
import { Pool } from "pg";
import { afterEach, beforeEach, expect, test } from "vitest";
import { FEED_HEAD_SQL, FEED_ROWS_SQL } from "../../src/core/event-feed-page.js";
import { createPostgresDatabaseFromPool } from "../../src/db.js";
import { createMessageLayerMcpHandler } from "../../src/mcp/index.js";
import { MessageLayer } from "../../src/service.js";
import { bootstrapOrg } from "../helpers/harness.js";

const PROTOCOL_VERSION = "2026-07-28";

let pool: Pool;
let service: MessageLayer;

beforeEach(async () => {
  const connectionString = process.env.POSTGRES_TEST_URL ?? "";

  if (connectionString.length === 0) {
    throw new Error("set POSTGRES_TEST_URL to an empty Postgres database (see CONTRIBUTING.md)");
  }

  pool = new Pool({ connectionString, max: 10 });
  service = new MessageLayer(await createPostgresDatabaseFromPool(pool));
});

afterEach(async () => {
  await service.dispose();
  await pool.end();
});

const numbered = (sql: string): string => {
  let index = 0;

  return sql.replaceAll("?", () => `$${++index}`);
};

const INSERT_EVENTS = `INSERT INTO audit_events(id,org_id,event_type,payload_json,event_hash,created_at)
  SELECT $1::text || '_' || n, $1, 'message.appended', '{}', '', '2026-01-01T00:00:00Z'
  FROM generate_series($2::int, $3::int) AS n`;

test.each(["head", "rows"] as const)(
  "reading the %s of an idle org does not get slower as another org writes",
  async (name) => {
    const idle = await service.createOrg("Idle");
    const busy = await service.createOrg("Busy");

    // Postgres considers the primary key only for an org with a large share of the table.
    await pool.query(INSERT_EVENTS, [idle, 1, 50_000]);

    const query =
      name === "head"
        ? { text: numbered(FEED_HEAD_SQL), values: [idle] }
        : {
            text: numbered(FEED_ROWS_SQL),
            values: ["message.appended", idle, idle, `${idle}_50000`, 500],
          };

    const reads = await buffersRead(pool, {
      query,
      sizes: [100, 50_000],
      seed: async (client, first, last) => {
        await client.query(INSERT_EVENTS, [busy, first, last]);
      },
    });

    expect(reads[1]?.buffers).toBeLessThan((reads[0]?.buffers ?? 0) + 20);
  },
);

test("event reads leave connections of the pool to other requests", async () => {
  const { admin } = await bootstrapOrg(service);

  const mcp = createMessageLayerMcpHandler(service, {
    name: "test",
    resolvePrincipal: () => admin,
  });

  let busiest = 0;

  pool.on("acquire", () => {
    busiest = Math.max(busiest, pool.totalCount - pool.idleCount);
  });

  const poll = async (id: number): Promise<unknown> => {
    const response = await mcp.fetch(
      new Request(`http://localhost${mcp.path}`, {
        method: "POST",
        headers: {
          accept: "application/json, text/event-stream",
          "content-type": "application/json",
          "mcp-method": "events/poll",
          "mcp-name": "message.appended",
          "mcp-protocol-version": PROTOCOL_VERSION,
        },
        body: JSON.stringify({
          jsonrpc: "2.0",
          id,
          method: "events/poll",
          params: {
            name: "message.appended",
            arguments: {},
            cursor: null,
            _meta: {
              "io.modelcontextprotocol/protocolVersion": PROTOCOL_VERSION,
              "io.modelcontextprotocol/clientCapabilities": {
                extensions: { "io.modelcontextprotocol/events": {} },
              },
            },
          },
        }),
      }),
    );

    return response.json();
  };

  const answers = await Promise.all(Array.from({ length: 40 }, async (_, id) => poll(id)));

  expect(answers).toHaveLength(40);

  for (const answer of answers) {
    expect(answer).toMatchObject({ result: { events: [] } });
  }

  expect(busiest).toBe(4);
  await mcp.dispose();
});
