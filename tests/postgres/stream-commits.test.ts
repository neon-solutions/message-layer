import { randomUUID } from "node:crypto";
import { setTimeout } from "node:timers/promises";
import { assert, asyncProperty } from "fast-check";
import type { Observation } from "@tanstack/oracles";
import { Pool } from "pg";
import { afterAll, beforeAll, describe, expect, test } from "vitest";
import { createPostgresDatabase, createPostgresDatabaseFromPool } from "../../src/db.js";
import type { SqlDatabase } from "../../src/db.js";
import {
  checkStreams,
  HoldingStorage,
  MOUNTS,
  constructedHistories,
  createWriters,
  driveStreams,
  historyArb,
  initialState,
  openServers,
  requestPairs,
  requireString,
} from "../oracles/stream-commits.js";
import type { StreamHistory, StreamServers } from "../oracles/stream-commits.js";

// The law, model and driver of tests/oracles/stream-commits.oracle.test.ts on a real Postgres pool,
// where transactions overlap. The server decides which request wins, so no trace is replayed.

let url: string;
let db: SqlDatabase;
let servers: StreamServers;

beforeAll(async () => {
  url = process.env.POSTGRES_TEST_URL ?? "";

  if (url.length === 0) {
    throw new Error("set POSTGRES_TEST_URL to an empty Postgres database (see CONTRIBUTING.md)");
  }

  db = await createPostgresDatabase(url);
  servers = await openServers(db, cut);
});

afterAll(async () => {
  await servers?.close();
  await db?.close?.();
});

/** `pg` learns of it with the next statement of that transaction, as it does after a failover. */
const cut = async (): Promise<void> => {
  const { rows } = await db.query(
    `SELECT pid FROM pg_stat_activity
      WHERE datname=current_database() AND state='idle in transaction'`,
  );

  expect(rows).toHaveLength(1);
  // The next interrupted upload must find only its own connection.
  const stopped = await db.query("SELECT pg_terminate_backend(?, 5000) AS stopped", [
    Number(rows[0]?.pid),
  ]);

  expect(stopped.rows).toEqual([{ stopped: true }]);
};

const expectSerial = async (history: StreamHistory, on = servers): Promise<void> => {
  const trace: Observation[] = [];

  await driveStreams(async () => on)(history, (checkpoint, value) => {
    trace.push({ checkpoint, value });
  });

  expect(checkStreams(history, trace, initialState())).toEqual({ kind: "pass" });
};

describe("requests that overlap on a durable stream match some one-at-a-time order", () => {
  test.each(requestPairs)("$name", async ({ history }) => expectSerial(history));

  test.each(constructedHistories)("$name", async ({ build }) => {
    for (let attempt = 0; attempt < 20; attempt += 1) {
      await expectSerial(build());
    }
  });

  test("two interrupted closes release their connections before later appends", async () => {
    await expectSerial({
      store: "objects",
      rounds: [
        [{ kind: "append", chunks: 1 }],
        [
          { kind: "append", chunks: 1 },
          { kind: "lost", request: "close" },
          { kind: "lost", request: "close" },
          { kind: "append", chunks: 2 },
        ],
      ],
    });
  });

  test("generated histories", async () => {
    // A rerun of a race can pass, so shrinking a failure would discard it.
    await assert(asyncProperty(historyArb, async (history) => expectSerial(history)), { numRuns: 150, endOnFailure: true });
  }, 60_000);
});

test("a database whose transactions default to REPEATABLE READ changes nothing", async () => {
  const strict = new URL(url);

  strict.searchParams.set("options", "-c default_transaction_isolation=repeatable\\ read");

  const strictDb = await createPostgresDatabase(strict.href);
  const strictServers = await openServers(strictDb, cut);

  try {
    for (const { build } of constructedHistories) {
      for (let attempt = 0; attempt < 5; attempt += 1) {
        await expectSerial(build(), strictServers);
      }
    }
  } finally {
    await strictServers.close();
    await strictDb.close?.();
  }
});

/** Storage whose uploads start and then wait for `finish`. */
class SlowStorage extends HoldingStorage {
  public readonly started = Promise.withResolvers<undefined>();
  public readonly finish = Promise.withResolvers<undefined>();

  public override async put(...args: Parameters<HoldingStorage["put"]>): Promise<void> {
    this.started.resolve(undefined);
    await this.finish.promise;
    await super.put(...args);
  }
}

test("a commit that waits for an upload holds up nobody else in the org", async () => {
  const storage = new SlowStorage();
  const slow = await openServers(db, cut, storage);
  const [call] = slow.calls;

  try {
    const { owner, guest } = await createWriters(slow.service);
    const channel = await slow.service.createChannel(owner, "output", "public");

    const created = await call(owner, "POST", MOUNTS.objects, {
      targetStreamId: channel,
      targetStreamType: "channel",
    });

    const path = `${MOUNTS.objects}/${requireString(created, "durableStreamId")}`;
    const append = call(owner, "POST", `${path}/chunks`, { chunks: [{ text: "a" }] });

    await storage.started.promise;

    const denied = call(guest, "POST", `${path}/commit`, {});

    await expect
      .poll(async () => {
        const waiting = await db.query(
          "SELECT 1 FROM pg_locks WHERE NOT granted AND pid IN (SELECT pid FROM pg_stat_activity WHERE datname=current_database())",
        );

        return waiting.rows.length;
      })
      .toBeGreaterThan(0);

    // Would wait for ever behind a commit that holds the org.
    await slow.service.createChannel(owner, "another", "public");

    storage.finish.resolve(undefined);

    expect((await append).status).toBe(200);
    expect((await denied).status).toBe(403);
    expect((await call(owner, "POST", `${path}/commit`, {})).status).toBe(200);
  } finally {
    storage.finish.resolve(undefined);
    await slow.close();
  }
});

/** Storage that takes a while and counts the uploads of one object that overlap. */
class BackupLog extends HoldingStorage {
  /** The object name of every backup without its random end, which is one name per stream. */
  public readonly backups: string[] = [];

  public override async put(...args: Parameters<HoldingStorage["put"]>): Promise<void> {
    const [key] = args;

    if (!key.includes("/chunk-")) {
      this.backups.push(key.slice(0, -randomUUID().length));
    }

    // Long enough for the other requests to come in between.
    await setTimeout(20);
    await super.put(...args);
  }
}

const close = { kind: "close" } as const;

test.each(["rows", "objects"] as const)("requests at once store one backup of %s", async (store) => {
  const storage = new BackupLog();
  const counted = await openServers(db, cut, storage);

  try {
    for (let attempt = 0; attempt < 10; attempt += 1) {
      await expectSerial(
        {
          store,
          rounds: [
            [{ kind: "append", chunks: 2 }],
            [close, { kind: "commit", by: "owner", key: "default" }, close, close],
          ],
        },
        counted,
      );
    }

    expect(storage.backups).not.toEqual([]);
    expect(new Set(storage.backups).size).toBe(storage.backups.length);
  } finally {
    await counted.close();
  }
});

test("a commit can't overtake a close that has refused a chunk already", async () => {
  const pool = new Pool({ connectionString: url, max: 1 });
  const busyDb = await createPostgresDatabaseFromPool(pool, { closePool: true });
  const busy = await openServers(busyDb, cut, servers.storage);
  let isBusy = true;

  // Every statement of the close, and each step between its transactions, waits its turn.
  const keepBusy = async (): Promise<void> => {
    while (isBusy) {
      await busyDb.query("SELECT pg_sleep(0.05)");
    }
  };

  try {
    const { owner } = await createWriters(servers.service);
    const [call] = servers.calls;
    const channel = await servers.service.createChannel(owner, "output", "public");
    const target = { targetStreamId: channel, targetStreamType: "channel" };
    const created = await call(owner, "POST", MOUNTS.rows, target);
    const streamId = requireString(created, "durableStreamId");
    const path = `${MOUNTS.rows}/${streamId}`;
    const append = async () => call(owner, "POST", `${path}/chunks`, { chunks: [{ text: "a" }] });

    await append();

    const occupied = keepBusy();
    const closing = busy.calls[0](owner, "POST", `${path}/close`, {});

    await expect.poll(async () => (await append()).status, { interval: 1, timeout: 10_000 }).toBe(400);

    const committed = await call(owner, "POST", `${path}/commit`, {});
    const closed = await closing;

    isBusy = false;
    await occupied;

    const backup = await servers.storage.get(requireString(closed, "backupKey"));

    expect(committed.body.status).toBe("committed");
    expect(closed).toMatchObject({ status: 200, body: { status: "closed" } });
    expect(JSON.parse(String(backup?.content))).toMatchObject({ stream: { status: "closed" } });
  } finally {
    isBusy = false;
    await busy.close();
    await busyDb.close?.();
  }
});
