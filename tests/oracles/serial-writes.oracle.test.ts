/**
 * This oracle owns the promise that concurrent writes to one org behave as if they ran one at a
 * time, checked on what each `MessageLayer` call returns and on the rows, events and audit chain
 * left once a round of calls has settled. It owns the write paths under `src/core`.
 *
 * ```ts
 * append(a) & append(b) // → one appended, one PermissionError, when one `maxUses: 1` use is left
 * append(a) & append(a) // → the same message twice, one with `idempotent: true`
 * redactMessage(m) & redactMessage(m) // → one `message.redacted` event
 * editMessage(m) & redactMessage(m) // → redacted, whichever came first
 * append(a) & deleteChannel(c) // → no message row left in `c`
 * verifyAuditChain(orgId) // → { valid: true } after any overlap
 * ```
 *
 * Why does a retry of an append need no use of its own, even when its twin took the last one?
 * A client that timed out sends the same key again while the first request is still running. The
 * grant is spent by then, so a check of the grant alone answers "denied" for a message that was
 * delivered. One at a time, the retry finds the message and gets it back.
 *
 * Three things depend on the order. A use is spent by the write it pays for. A `streamSeq` is the
 * position of an append, an edit or a redaction in the stream. Each audit row hashes the row before it.
 *
 * The law: for every set of writes sent to one org at the same time, the results the callers get
 * and the state they leave are those of the same writes run one after the other in some order.
 * docs/spec states the parts: "two concurrent consumers of a `maxUses: 1` grant can never both
 * succeed", "`streamSeq` is strictly monotonic and gap-free", "a repeat append with the same key
 * returns the original message", and an audit log "with hash-chained entries".
 *
 * The model (serial-writes.ts) applies one write to a small state. The check tries every order of
 * a round, keeps the states whose results equal the observed ones, and requires one of them to
 * equal the settled state; the next round starts from those. When several grants can pay, the
 * contract doesn't say which one does, so each is allowed. The seven constructed histories put the
 * overlaps in one round: a contended last use, a retry beside its original, writes and requests
 * for approval beside the deletion of their channel, the first appends to a stream, an edit beside the
 * redaction of its message, and each one-time write sent twice.
 *
 * PGlite runs one transaction at a time, so this file sees only checks made outside the
 * transaction. tests/postgres/serial-writes.test.ts runs the same histories, model and check on a
 * Postgres pool, where transactions overlap. Not in the histories: threads as append targets,
 * mentions and commands; revoking the capability an admin call relies on while that call waits,
 * which tests/postgres/withdrawn-authority.test.ts covers; expiry; and the order in which the
 * in-process bus delivers events.
 */
import type { Observation } from "@tanstack/oracles";
import { oracleProperty } from "@tanstack/oracles";
import { Predicate } from "effect";
import { afterAll } from "vitest";
import { createPgliteDatabase } from "../../src/db.js";
import type { SqlDatabase } from "../../src/db.js";
import {
  checkSerial,
  constructedHistories,
  declaredStates,
  decodeSettled,
  driveSerialWrites,
  historyArb,
  initialState,
  outcomesAt,
  reachedStates,
  settledAt,
  writePairs,
} from "./serial-writes.js";
import type { StreamView } from "./serial-writes.js";

let database: Promise<SqlDatabase> | undefined;

const openDatabase = async (): Promise<SqlDatabase> => {
  database ??= createPgliteDatabase();

  return database;
};

afterAll(async () => {
  await (await database)?.close?.();
});

const corrupt =
  (checkpoint: string, change: (value: unknown) => unknown) =>
  (trace: readonly Observation[]): Observation[] =>
    trace.map((observation) =>
      observation.checkpoint === checkpoint
        ? { ...observation, value: change(observation.value) }
        : observation,
    );

const inStream =
  (position: number, change: (stream: StreamView) => Partial<StreamView>) =>
  (value: unknown): unknown => {
    const settled = decodeSettled(value);

    return {
      ...settled,
      streams: settled.streams.map((stream, index) =>
        index === position ? { ...stream, ...change(stream) } : stream,
      ),
    };
  };

oracleProperty({
  id: "ml-serial-writes",
  law: {
    statement:
      "For every set of writes sent to one org at the same time, the results the callers get and the rows, stored contents, events and audit chain they leave are those of the same writes run one after the other in some order.",
    authority:
      "docs/spec/authorization.md (Grant consumption), docs/spec/concepts.md (Ordering guarantees, Idempotency), docs/spec/events.md (Gaps, Audit log)",
    limits:
      "PGlite runs one transaction at a time; tests/postgres covers overlapping transactions. No thread appends, mentions, commands in messages, expiry, or capability changes during an admin call.",
  },
  owns: [
    "src/core/messages.ts#appendMessageOp",
    "src/core/messages.ts#redactMessageOp",
    "src/core/messages-edit.ts#editMessageOp",
    "src/core/messages-edit.ts#writeEditInTx",
    "src/core/messages-write.ts#nextSeqTx",
    "src/core/messages-write.ts#findReplayedMessage",
    "src/core/messages-write.ts#requestCapabilityInTx",
    "src/core/messages-write.ts#insertMessageInTx",
    "src/core/messages-write.ts#appendMessageInTx",
    "src/core/channels-delete.ts#purgeChannelStreamTables",
    "src/core/channels-delete.ts#deleteChannelRowsInTx",
    "src/core/db.ts#runOrgTransaction",
  ],
  histories: {
    arbitrary: historyArb,
    runs: 40,
    fixedSeeds: [7, 2026],
    states: declaredStates,
    constructed: constructedHistories,
    fixed: writePairs,
    bases: 1,
  },
  model: initialState,
  reached: reachedStates,
  driver: driveSerialWrites(openDatabase),
  check: (history, trace, start) => checkSerial("ml-serial-writes", history, trace, start),
  calibrations: [
    {
      name: "rejects two appends paid by one use",
      law: "ml-serial-writes",
      history: { constructed: "four appends contend for one use across two channels" },
      corrupt: corrupt(outcomesAt(1), () => [
        "appended 2 r1.0",
        "appended 2 r1.1",
        "requested",
        "denied",
      ]),
    },
    {
      name: "rejects a retry that is denied",
      law: "ml-serial-writes",
      history: { constructed: "a retry overlaps the append that spends the last use" },
      corrupt: corrupt(outcomesAt(1), () => [
        "appended 2 r1.0",
        "denied",
        "replayed 2 r1.0",
        "appended 3 r1.3",
      ]),
    },
    {
      name: "rejects a retry that names another message",
      law: "ml-serial-writes",
      history: { constructed: "a retry overlaps the append that spends the last use" },
      corrupt: corrupt(outcomesAt(1), () => [
        "appended 2 r1.0",
        "replayed 2 r1.3",
        "replayed 2 r1.0",
        "appended 3 r1.3",
      ]),
    },
    {
      name: "rejects an open request for a deleted channel",
      law: "ml-serial-writes",
      history: { constructed: "refused appends ask for approval while their channel is deleted" },
      corrupt: corrupt(settledAt(1), inStream(1, () => ({ appendRequests: 1 }))),
    },
    {
      name: "rejects a forked audit chain",
      law: "ml-serial-writes",
      history: { constructed: "four appends contend for one use across two channels" },
      corrupt: corrupt(settledAt(1), (settled) =>
        Predicate.isObject(settled) ? { ...settled, auditChainValid: false } : settled,
      ),
    },
    {
      name: "rejects a stored content whose artifact is gone",
      law: "ml-serial-writes",
      history: { constructed: "every write to a channel overlaps its deletion" },
      corrupt: corrupt(settledAt(0), (settled) =>
        Predicate.isObject(settled) ? { ...settled, unmatchedBlobs: 1 } : settled,
      ),
    },
    {
      name: "rejects a row left in a deleted channel",
      law: "ml-serial-writes",
      history: { constructed: "every write to a channel overlaps its deletion" },
      corrupt: corrupt(settledAt(0), inStream(0, () => ({ threads: 1 }))),
    },
    {
      name: "rejects an edit that comes back after the redaction",
      law: "ml-serial-writes",
      history: { constructed: "an edit overlaps the redaction of its message and an append" },
      corrupt: corrupt(
        settledAt(1),
        inStream(0, ({ messages }) => ({
          messages: messages.map((line) => line.replace("seed: redacted", "seed: r1.0")),
        })),
      ),
    },
    {
      name: "rejects an edit and an append at the same position",
      law: "ml-serial-writes",
      history: { constructed: "an edit overlaps the redaction of its message and an append" },
      corrupt: corrupt(
        settledAt(2),
        inStream(1, () => ({
          history: ["appended 1", "edited 2", "edited 3", "appended 3"],
        })),
      ),
    },
    {
      name: "rejects a second redaction event for one message",
      law: "ml-serial-writes",
      history: { constructed: "each one-time write runs twice at once" },
      corrupt: corrupt(settledAt(1), inStream(0, () => ({ auditedRedactions: 2 }))),
    },
    {
      name: "rejects an event published twice and audited once",
      law: "ml-serial-writes",
      history: { constructed: "each one-time write runs twice at once" },
      corrupt: corrupt(settledAt(1), (settled) =>
        Predicate.isObject(settled)
          ? { ...settled, unevenlyPublished: ["message.redacted 2/1"] }
          : settled,
      ),
    },
    {
      name: "rejects a replay that names a message it didn't store",
      law: "ml-serial-writes",
      history: { constructed: "a retry overlaps the append that spends the last use" },
      corrupt: corrupt(
        settledAt(1),
        inStream(0, ({ messages }) => ({
          messages: messages.map((line) => line.replace("bot/k0 r1.0:", "bot/k0 unreported:")),
        })),
      ),
    },
  ],
});
