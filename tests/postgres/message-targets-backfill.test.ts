import { Client, Pool } from "pg";
import { afterAll, beforeAll, expect, test } from "vitest";
import { createPostgresDatabase, createPostgresDatabaseFromPool } from "../../src/db.js";
import type { SqlDatabase } from "../../src/db.js";
import { InProcessEventBus } from "../../src/event-bus.js";
import { backfillMessageTargets } from "../../src/message-targets-backfill.js";
import { MessageLayer } from "../../src/service.js";

let url: string;
let db: SqlDatabase;
let redactor: Client;
let observer: Client;

beforeAll(async () => {
  url = process.env.POSTGRES_TEST_URL ?? "";

  if (url.length === 0) {
    throw new Error("set POSTGRES_TEST_URL to an empty Postgres database (see CONTRIBUTING.md)");
  }

  db = await createPostgresDatabase(url);
  redactor = new Client({ connectionString: url });
  observer = new Client({ connectionString: url });
  await redactor.connect();
  await observer.connect();
});

afterAll(async () => {
  await redactor?.end();
  await observer?.end();
  await db?.close?.();
});

test.each([
  "read committed",
  "repeatable read",
])("a backfill during a redaction doesn't bring back the target (%s)", async (isolation) => {
  const other = await createPostgresDatabaseFromPool(
    new Pool({
      connectionString: url,
      options: `-c default_transaction_isolation=${isolation.replace(" ", "\\ ")}`,
    }),
    { closePool: true, initializeSchema: false },
  );

  const service = new MessageLayer(db, { bus: new InProcessEventBus() });
  const orgId = await service.createOrg("Redaction");
  const actorId = await service.createActor(orgId, "agent", "writer");
  const writer = { actorId, orgId, scopes: ["channel:create", "message:append"], provider: "test" };
  const streamId = await service.createChannel(writer, "general", "public");

  const appended = await service.appendMessage(writer, {
    streamId,
    streamType: "channel",
    parts: [{ type: "mention", payload: { actorId } }],
    idempotencyKey: "k1",
  });

  if (!("messageId" in appended)) {
    throw new Error("the append was denied");
  }

  await db.query("DELETE FROM message_targets WHERE org_id=?", [orgId]);

  // The writes of redactMessage, held open.
  const { rows } = await redactor.query<{ pid: number }>("SELECT pg_backend_pid() AS pid");
  await redactor.query("BEGIN");
  await redactor.query("SELECT 1 FROM organizations WHERE id=$1 FOR NO KEY UPDATE", [orgId]);
  await redactor.query("UPDATE messages SET redacted=1 WHERE id=$1", [appended.messageId]);
  await redactor.query("DELETE FROM message_parts WHERE message_id=$1", [appended.messageId]);
  await redactor.query("DELETE FROM message_targets WHERE message_id=$1", [appended.messageId]);

  const backfill = backfillMessageTargets(other);

  try {
    await expect
      .poll(async () => {
        const waiting = await observer.query(
          "SELECT 1 FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid))",
          [rows.at(0)?.pid],
        );

        return waiting.rowCount;
      })
      .toBe(1);
  } finally {
    await redactor.query("COMMIT");
    await backfill;
    await other.close?.();
  }

  const targets = await db.query("SELECT id FROM message_targets WHERE org_id=?", [orgId]);

  expect(targets.rows).toEqual([]);
});
