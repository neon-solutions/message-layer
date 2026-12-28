import { setTimeout } from "node:timers/promises";
import { Client, Pool } from "pg";
import { afterAll, beforeAll, describe, expect, test } from "vitest";
import { createPostgresDatabase, createPostgresDatabaseFromPool } from "../../src/db.js";
import type { DbClient, SqlDatabase } from "../../src/db.js";
import { InProcessEventBus } from "../../src/event-bus.js";
import { MessageLayer } from "../../src/service.js";
import type { Principal } from "../../src/types.js";

// A restart, a failover or a scale to zero closes the connections of the pool. `pg` reports each
// as an "error" event, and Node ends the process when nobody listens. Vitest fails the run then.

let url: string;
let observer: Client;
let holder: Client;

beforeAll(async () => {
  url = process.env.POSTGRES_TEST_URL ?? "";

  if (url.length === 0) {
    throw new Error("set POSTGRES_TEST_URL to an empty Postgres database (see CONTRIBUTING.md)");
  }

  observer = new Client({ connectionString: url });
  await observer.connect();
  holder = new Client({ connectionString: url });
  await holder.connect();
});

afterAll(async () => {
  await observer?.end();
  await holder?.end();
});

const backendOf = async (client: DbClient): Promise<number> => {
  const { rows } = await client.query("SELECT pg_backend_pid() AS pid");

  return Number(rows[0]?.pid);
};

const disconnect = async (pid: number): Promise<void> => {
  await observer.query("SELECT pg_terminate_backend($1)", [pid]);

  await expect
    .poll(async () => {
      const { rowCount } = await observer.query("SELECT 1 FROM pg_stat_activity WHERE pid=$1", [pid]);

      return rowCount;
    })
    .toBe(0);

  // The backend is gone before its last bytes reach this process.
  await setTimeout(50);
};

/** The backend that waits for the org that `holder` has locked. */
const waitingBackend = async (): Promise<number> => {
  const find = async () => {
    const { rows } = await observer.query<{ pid: number }>(
      `SELECT pid FROM pg_stat_activity
        WHERE wait_event_type='Lock' AND query LIKE '%FROM organizations%FOR NO KEY UPDATE%'`,
    );

    return rows.at(0)?.pid;
  };

  await expect.poll(find).toBeDefined();

  return Number(await find());
};

const createWorld = async (db: SqlDatabase) => {
  const service = new MessageLayer(db, { bus: new InProcessEventBus() });
  const orgId = await service.createOrg("Connections");
  const actorId = await service.createActor(orgId, "agent", "writer");

  const writer: Principal = {
    actorId,
    orgId,
    scopes: ["channel:create", "message:append", "audit:read"],
    provider: "test",
  };

  const channel = await service.createChannel(writer, "general", "public");

  const append = async (by: MessageLayer, idempotencyKey: string) =>
    by.appendMessage(writer, {
      streamId: channel,
      streamType: "channel",
      parts: [{ type: "text", payload: { text: idempotencyKey } }],
      idempotencyKey,
    });

  const stored = async (): Promise<string[]> => {
    const { rows } = await observer.query<{ idempotency_key: string }>(
      "SELECT idempotency_key FROM messages WHERE org_id=$1 ORDER BY stream_seq",
      [orgId],
    );

    return rows.map((row) => row.idempotency_key);
  };

  return { service, orgId, append, stored };
};

describe("a connection that Postgres closes", () => {
  test("while it is idle, is replaced", async () => {
    const db = await createPostgresDatabase(url);

    try {
      await disconnect(await backendOf(db));

      await expect(db.query("SELECT 1 AS one")).resolves.toMatchObject({ rows: [{ one: 1 }] });
    } finally {
      await db.close?.();
    }
  });

  test("between two statements of a transaction, fails that transaction only", async () => {
    const db = await createPostgresDatabase(url);

    try {
      await expect(
        db.tx(async (tx) => {
          await disconnect(await backendOf(tx));
          await tx.query("SELECT 1");
        }),
      ).rejects.toThrow();

      await expect(db.query("SELECT 1 AS one")).resolves.toMatchObject({ rows: [{ one: 1 }] });
    } finally {
      await db.close?.();
    }
  });

  test("while a write waits for its org, fails that write only", async () => {
    const db = await createPostgresDatabase(url);

    try {
      const { service, orgId, append, stored } = await createWorld(db);

      await holder.query("BEGIN");
      await holder.query("SELECT 1 FROM organizations WHERE id=$1 FOR UPDATE", [orgId]);

      const lost = expect(append(service, "lost")).rejects.toThrow();
      await disconnect(await waitingBackend());
      await holder.query("ROLLBACK");
      await lost;

      await append(service, "kept");
      expect(await stored()).toEqual(["kept"]);
    } finally {
      await holder.query("ROLLBACK");
      await db.close?.();
    }
  });
});

describe("a transaction that ran into the pool's query timeout", () => {
  // Postgres still runs the statement that the pool gave up on, and ROLLBACK waits behind it.
  const connectWithTimeout = async () =>
    createPostgresDatabaseFromPool(
      new Pool({ connectionString: url, max: 1, idleTimeoutMillis: 0, query_timeout: 300 }),
      { closePool: true },
    );

  test("doesn't keep its org", async () => {
    const db = await connectWithTimeout();
    const elsewhere = await createPostgresDatabase(url);

    try {
      const { service, orgId, append, stored } = await createWorld(db);

      await holder.query("BEGIN");
      await holder.query("SELECT 1 FROM organizations WHERE id=$1 FOR UPDATE", [orgId]);
      await expect(append(service, "timed-out")).rejects.toThrow();
      await holder.query("ROLLBACK");

      await append(new MessageLayer(elsewhere, { bus: new InProcessEventBus() }), "from-elsewhere");
      await append(service, "afterwards");
      expect(await stored()).toEqual(["from-elsewhere", "afterwards"]);
    } finally {
      await holder.query("ROLLBACK");
      await db.close?.();
      await elsewhere.close?.();
    }
  });

  test("isn't committed by the next transaction", async () => {
    const db = await connectWithTimeout();

    try {
      const { orgId } = await createWorld(db);

      await holder.query("BEGIN");
      await holder.query("SELECT 1 FROM organizations WHERE id=$1 FOR UPDATE", [orgId]);

      await expect(
        db.tx((tx) => tx.query("UPDATE organizations SET name='Failed' WHERE id=?", [orgId])),
      ).rejects.toThrow();

      await holder.query("ROLLBACK");
      await db.tx((tx) => tx.query("SELECT 1"));

      const { rows } = await observer.query("SELECT name FROM organizations WHERE id=$1", [orgId]);
      expect(rows).toEqual([{ name: "Connections" }]);
    } finally {
      await holder.query("ROLLBACK");
      await db.close?.();
    }
  });
});
