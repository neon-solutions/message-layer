import { assert, asyncProperty } from "fast-check";
import type { Observation } from "@tanstack/oracles";
import { afterAll, beforeAll, describe, expect, test } from "vitest";
import { createPostgresDatabase } from "../../src/db.js";
import type { SqlDatabase } from "../../src/db.js";
import {
  checkSerial,
  constructedHistories,
  driveSerialWrites,
  historyArb,
  initialState,
  writePairs,
} from "../oracles/serial-writes.js";
import type { WriteHistory } from "../oracles/serial-writes.js";

// The law, model and driver of tests/oracles/serial-writes.oracle.test.ts on a real Postgres pool,
// where transactions overlap. `oracleProperty` replays each history and requires an equal trace;
// here the server decides which writer wins, so the histories run without it.

let db: SqlDatabase;

beforeAll(async () => {
  const url = process.env.POSTGRES_TEST_URL;

  if (url === undefined || url.length === 0) {
    throw new Error("set POSTGRES_TEST_URL to an empty Postgres database (see CONTRIBUTING.md)");
  }

  db = await createPostgresDatabase(url);
});

afterAll(async () => {
  await db?.close?.();
});

const expectSerial = async (history: WriteHistory): Promise<void> => {
  const trace: Observation[] = [];

  await driveSerialWrites(async () => db)(history, (checkpoint, value) => {
    trace.push({ checkpoint, value });
  });

  expect(checkSerial("ml-serial-writes", history, trace, initialState())).toEqual({
    kind: "pass",
  });
};

describe("concurrent writes on Postgres match some one-at-a-time order", () => {
  test.each(writePairs)("$name", async ({ history }) => expectSerial(history));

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
