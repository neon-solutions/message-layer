import { assert, asyncProperty } from "fast-check";
import type { Observation } from "@tanstack/oracles";
import { afterAll, beforeAll, describe, expect, test } from "vitest";
import { createPostgresDatabase } from "../../src/db.js";
import type { SqlDatabase } from "../../src/db.js";
import { InMemoryStorageAdapter } from "../../src/storage.js";
import {
  checkStreams,
  MOUNTS,
  constructedHistories,
  createWriters,
  driveStreams,
  historyArb,
  initialState,
  openServers,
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
  servers = await openServers(db);
});

afterAll(async () => {
  await servers?.close();
  await db?.close?.();
});

const expectSerial = async (history: StreamHistory, on = servers): Promise<void> => {
  const trace: Observation[] = [];

  await driveStreams(async () => on)(history, (checkpoint, value) => {
    trace.push({ checkpoint, value });
  });

  expect(checkStreams(history, trace, initialState())).toEqual({ kind: "pass" });
};

describe("requests that overlap on a durable stream match some one-at-a-time order", () => {
  test.each(constructedHistories)("$name", async ({ build }) => {
    for (let attempt = 0; attempt < 20; attempt += 1) {
      await expectSerial(build());
    }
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
  const strictServers = await openServers(strictDb);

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
class SlowStorage extends InMemoryStorageAdapter {
  public readonly started = Promise.withResolvers<undefined>();
  public readonly finish = Promise.withResolvers<undefined>();

  public override async put(...args: Parameters<InMemoryStorageAdapter["put"]>): Promise<void> {
    this.started.resolve(undefined);
    await this.finish.promise;
    await super.put(...args);
  }
}

test("a commit that waits for an upload holds up nobody else in the org", async () => {
  const storage = new SlowStorage();
  const slow = await openServers(db, storage);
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
