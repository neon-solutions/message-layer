/**
 * This oracle owns the end of a durable stream: which chunks its message and its backup have, and
 * that there is one message. It covers appends, closes and commits of `src/plugins/durable-streams`
 * and `src/plugins/durable-streams-storage`.
 *
 * ```ts
 * append("a") // → { offset: 1 }
 * commit() & append("b") // → "ab" in the channel, or "a" and a refused append
 * commit() & commit({ idempotencyKey: "retry" }) // → one message, named by both answers
 * commit() as a writer without message:append // → 403, and the stream still takes chunks
 * append("a") loses its connection, append("b"), the upload of "a" finishes // → "b"
 * ```
 *
 * The law: the answers to requests that one stream gets at the same time, and the stream, message
 * and backup they leave, are those of the same requests handled one after the other in some order.
 *
 * The model handles one request at a time. The check tries every order of a round, keeps the states
 * whose answers equal the observed ones, and requires one of them to equal what callers can read
 * after the round.
 *
 * PGlite runs one transaction at a time, so this file sees the overlaps of whole statements and
 * transactions. tests/postgres/stream-commits.test.ts runs the same histories on a Postgres pool.
 * Not here: who may write a stream (plugin-grants.oracle.test.ts), live reads and the SSE tail
 * (stream-tails.oracle.test.ts), and storage that fails.
 */
import type { Observation } from "@tanstack/oracles";
import { oracleProperty } from "@tanstack/oracles";
import { Predicate } from "effect";
import { afterAll } from "vitest";
import { createPgliteDatabase } from "../../src/db.js";
import type { SqlDatabase } from "../../src/db.js";
import {
  checkStreams,
  constructedHistories,
  declaredStates,
  driveStreams,
  historyArb,
  initialState,
  openServers,
  outcomesAt,
  reachedStates,
  requestPairs,
  settledAt,
} from "./stream-commits.js";
import type { SettledStream, StreamServers } from "./stream-commits.js";

const LAW = "ml-stream-commits";

/** PGlite has no connection to lose, so `cut` ends the open transaction and its later statements. */
const withLosableConnection = (
  db: SqlDatabase,
): { readonly db: SqlDatabase; readonly cut: () => Promise<void> } => {
  let end = (): void => undefined;

  return {
    cut: async () => {
      end();
    },
    db: {
      adapter: db.adapter,
      query: async (...args) => db.query(...args),
      acquireTxClient: async () => db.acquireTxClient(),
      close: async () => db.close?.(),
      tx: async (body) =>
        db.tx(async (tx) => {
          const connection = Promise.withResolvers<never>();
          const error = new Error("Connection terminated unexpectedly");
          let isLost = false;

          end = () => {
            isLost = true;
            connection.reject(error);
          };

          const query: SqlDatabase["query"] = async (...args) => {
            if (isLost) {
              throw error;
            }

            return tx.query(...args);
          };

          return Promise.race([connection.promise, body({ query })]);
        }),
    },
  };
};

let opened: Promise<{ db: SqlDatabase; servers: StreamServers }> | undefined;

const open = async (): Promise<StreamServers> => {
  opened ??= (async () => {
    const { db, cut } = withLosableConnection(await createPgliteDatabase());

    return { db, servers: await openServers(db, cut) };
  })();

  return (await opened).servers;
};

afterAll(async () => {
  const world = await opened;

  await world?.servers.close();
  await world?.db.close?.();
});

const corrupt =
  (checkpoint: string, change: (value: unknown) => unknown) =>
  (trace: readonly Observation[]): Observation[] =>
    trace.map((observation) =>
      observation.checkpoint === checkpoint
        ? { ...observation, value: change(observation.value) }
        : observation,
    );

const settledWith =
  (change: Partial<SettledStream>) =>
  (value: unknown): unknown =>
    Predicate.isObject(value) ? { ...value, ...change } : value;

oracleProperty({
  id: LAW,
  law: {
    statement:
      "For every set of appends, closes and commits sent to one durable stream at the same time, the answers and the stream, message and backup they leave are those of the same requests handled one after the other in some order. A request that loses its database connection during an upload changes nothing, whenever the upload finishes.",
    authority:
      "docs/spec/http-api.md (Durable Streams: chunks are appended atomically in order, a commit concatenates all chunks and marks the stream committed)",
    limits:
      "PGlite runs one transaction at a time; tests/postgres covers overlapping transactions. No live reads, no failing storage.",
  },
  owns: [
    "src/core/messages.ts#appendMessageFromOp",
    "src/plugins/durable-streams/store.ts#appendDurableChunksTx",
    "src/plugins/durable-streams/store.ts#closeDurableStream",
    "src/plugins/durable-streams/store.ts#commitDurableStream",
    "src/plugins/durable-streams-storage/store.ts#appendDssChunksTx",
    "src/plugins/durable-streams-storage/store.ts#closeDssStream",
    "src/plugins/durable-streams-storage/store.ts#commitDssStream",
  ],
  histories: {
    arbitrary: historyArb,
    runs: 40,
    fixedSeeds: [7, 2026],
    states: declaredStates,
    constructed: constructedHistories,
    fixed: requestPairs,
    bases: 1,
  },
  model: initialState,
  reached: reachedStates,
  driver: driveStreams(open),
  check: checkStreams,
  calibrations: [
    {
      name: "rejects a message without an accepted chunk",
      law: LAW,
      history: { constructed: "rows: a denied commit leaves the stream open" },
      corrupt: corrupt(settledAt(3), settledWith({ messages: ["[0.0.0][1.0.0][1.2.0]"] })),
    },
    {
      name: "rejects a second message",
      law: LAW,
      history: { constructed: "objects: two writers commit at once" },
      corrupt: corrupt(settledAt(1), settledWith({ messages: ["[0.0.0]", "[0.0.0]"] })),
    },
    {
      name: "rejects two commits that name different messages",
      law: LAW,
      history: { constructed: "rows: two writers commit at once" },
      corrupt: corrupt(outcomesAt(1), () => [
        "committed as message 1",
        "committed as message 2",
        "committed as message 1",
      ]),
    },
    {
      name: "rejects a committed stream that a close reopened for commits",
      law: LAW,
      history: { constructed: "objects: a close overlaps a commit" },
      corrupt: corrupt(settledAt(1), settledWith({ status: "closed" })),
    },
    {
      name: "rejects a backup without an accepted chunk",
      law: LAW,
      history: { constructed: "rows: chunks arrive during a close" },
      corrupt: corrupt(settledAt(1), settledWith({ backup: "closed: [0.0.0][0.0.0]" })),
    },
    {
      name: "rejects a denied commit that closes the stream",
      law: LAW,
      history: { constructed: "objects: a denied commit leaves the stream open" },
      corrupt: corrupt(settledAt(1), settledWith({ status: "closed" })),
    },
  ],
});
