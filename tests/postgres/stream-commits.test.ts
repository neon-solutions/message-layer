import { assert, asyncProperty } from "fast-check";
import type { Observation } from "@tanstack/oracles";
import { afterAll, beforeAll, describe, expect, test } from "vitest";
import { createPostgresDatabase } from "../../src/db.js";
import type { SqlDatabase } from "../../src/db.js";
import {
  checkStreams,
  constructedHistories,
  driveStreams,
  historyArb,
  initialState,
  openServers,
} from "../oracles/stream-commits.js";
import type { StreamHistory, StreamServers } from "../oracles/stream-commits.js";

// The law, model and driver of tests/oracles/stream-commits.oracle.test.ts on a real Postgres pool,
// where transactions overlap. The server decides which request wins, so no trace is replayed.

let db: SqlDatabase;
let servers: StreamServers;

beforeAll(async () => {
  const url = process.env.POSTGRES_TEST_URL;

  if (url === undefined || url.length === 0) {
    throw new Error("set POSTGRES_TEST_URL to an empty Postgres database (see CONTRIBUTING.md)");
  }

  db = await createPostgresDatabase(url);
  servers = await openServers(db);
});

afterAll(async () => {
  await servers?.close();
  await db?.close?.();
});

const expectSerial = async (history: StreamHistory): Promise<void> => {
  const trace: Observation[] = [];

  await driveStreams(async () => servers)(history, (checkpoint, value) => {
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
    await assert(asyncProperty(historyArb, expectSerial), { numRuns: 150, endOnFailure: true });
  }, 60_000);
});
