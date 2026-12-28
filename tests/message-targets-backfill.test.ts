import { randomBytes } from "node:crypto";
import { afterEach, beforeEach, expect, test } from "vitest";
import { createPgliteDatabase } from "../src/db.js";
import type { SqlDatabase } from "../src/db.js";
import { backfillMessageTargets } from "../src/message-targets-backfill.js";

// Parts that the current version refuses to append. Other messages are covered by
// tests/oracles/message-targets-start.oracle.test.ts.

let db: SqlDatabase;

beforeEach(async () => {
  db = await createPgliteDatabase();
  await db.query(
    `INSERT INTO messages(id,org_id,stream_id,stream_type,actor_id,stream_seq,idempotency_key,created_at)
     VALUES ('m1','org','channel','channel','author',1,'k1','2026-01-01T00:00:00.000Z')`,
  );
});

afterEach(async () => {
  await db.close?.();
});

const insertPart = async (index: number, type: string, payloadJson: string) =>
  db.query(
    "INSERT INTO message_parts(id,message_id,part_index,part_type,payload_json) VALUES (?,'m1',?,?,?)",
    [`p${index}`, index, type, payloadJson],
  );

const targets = async () => {
  const { rows } = await db.query(
    "SELECT id,target_actor_id,command_name FROM message_targets ORDER BY part_index",
  );

  return rows;
};

test("a part that names nothing gets an empty target", async () => {
  const payloads = [
    ["mention", "{}"],
    ["mention", '{"actorId":" "}'],
    ["mention", '{"actorId":7}'],
    ["mention", '{"actorId":"a\\u0000"}'],
    ["mention", "not json"],
    ["command", "{}"],
    ["command", '{"command":"bot:"}'],
    ["command", '{"command":"\\u0000"}'],
    ["command", `{"command":"deep","args":{"a":${"[".repeat(3000)}${"]".repeat(3000)}}}`],
    ["mention", '{"actorId":"bot"}'],
  ] as const;

  for (const [index, [type, payloadJson]] of payloads.entries()) {
    await insertPart(index, type, payloadJson);
  }

  await db.query(
    `INSERT INTO events(id,org_id,stream_id,event_type,payload_json,stream_seq,created_at)
     VALUES ('e1','org','channel','command.invoked','{"ownerActorId":"bot"}',1,'2026-01-01T00:00:00.000Z')`,
  );

  await backfillMessageTargets(db);

  const empty = payloads.slice(0, 8).map(([type], index) => ({
    id: `p${index}:${type}`,
    target_actor_id: null,
    command_name: null,
  }));

  expect(await targets()).toEqual([
    ...empty,
    { id: "p8:command", target_actor_id: null, command_name: "deep" },
    { id: "p9:mention", target_actor_id: "bot", command_name: null },
  ]);
});

test("only a name that no index entry can hold is left out", async () => {
  const names = [100, 2000, 2600, 2800, 9000, 100].map((length) =>
    randomBytes(length).toString("base64").slice(0, length),
  );

  for (const [index, command] of names.entries()) {
    await insertPart(index, "command", JSON.stringify({ command }));
  }

  await backfillMessageTargets(db);

  expect((await targets()).map((row) => row.command_name)).toEqual([
    names[0],
    names[1],
    names[2],
    null,
    null,
    names[5],
  ]);
});

test("a page holds 16 MiB of payloads, or one part that is larger", async () => {
  const megabytes = [7, 7, 7, 17, 1, 1];

  for (const [index, size] of megabytes.entries()) {
    const args = "x".repeat(size * 1024 * 1024);

    await insertPart(index, "command", JSON.stringify({ command: "deploy", args: { args } }));
  }

  const pages: number[] = [];

  await backfillMessageTargets({
    ...db,
    tx: async (fn) => db.tx(fn),
    query: async (sql, params) => {
      const result = await db.query(sql, params);

      if (sql.includes("page_bytes")) {
        pages.push(result.rows.length);
      }

      return result;
    },
  });

  expect(pages).toEqual([2, 1, 1, 2, 0]);
  expect(await targets()).toHaveLength(6);
});

test("a failure that isn't about a name is reported", async () => {
  await insertPart(0, "mention", '{"actorId":"bot"}');
  await db.query("ALTER TABLE message_targets RENAME COLUMN target_actor_id TO renamed");

  await expect(backfillMessageTargets(db)).rejects.toThrow("target_actor_id");
});

test("more parts than one page holds", async () => {
  await db.query(
    `INSERT INTO message_parts(id,message_id,part_index,part_type,payload_json)
     SELECT 'p' || n, 'm1', n, 'command', '{"command":"deploy"}' FROM GENERATE_SERIES(1, 1200) n`,
  );
  await db.query(
    `INSERT INTO events(id,org_id,stream_id,event_type,payload_json,stream_seq,created_at)
     SELECT 'e' || n, 'org', 'channel', 'command.invoked',
            '{"partIndex":' || n || ',"ownerActorId":"bot' || n || '"}', 1, '2026-01-01T00:00:00.000Z'
       FROM GENERATE_SERIES(1, 1200) n`,
  );

  await backfillMessageTargets(db);

  expect((await targets()).map((row) => row.target_actor_id)).toEqual(
    Array.from({ length: 1200 }, (_, index) => `bot${index + 1}`),
  );
});
