import type { Arbitrary } from "fast-check";
import { array, constant, constantFrom, oneof, record, string } from "fast-check";
import { differs, oracleProperty, pass } from "@tanstack/oracles";
import type { Observation } from "@tanstack/oracles";
import { Cause, Effect, Exit, Predicate } from "effect";
import { Pool } from "pg";
import { InProcessEventBus } from "../../src/event-bus.js";
import { MessageLayer } from "../../src/service.js";
import { createPostgresDatabaseFromPool } from "../../src/storage/postgres.js";
import {
  DurableStreamAccessDeniedError,
  DurableStreamTransportError,
  createNeonDurableStreamsClient,
  createNeonDurableStreamsTransport,
  migrateNeonDurableStreams,
} from "../../src/transports/neon-durable-streams.js";
import type { Principal } from "../../src/types.js";
import { startLocalPostgresServer } from "../helpers/pg-wire-pglite.js";

type StreamOp =
  | {
      readonly kind: "appendBatch";
      readonly channel: "pub" | "priv";
      readonly texts: readonly string[];
    }
  | {
      readonly kind: "read";
      readonly actor: "alice" | "bob" | "outsider";
      readonly channel: "pub" | "priv";
    }
  | { readonly kind: "edit"; readonly channel: "pub" | "priv" }
  | { readonly kind: "redact"; readonly channel: "pub" | "priv" }
  | { readonly kind: "addBobToPriv" }
  | { readonly kind: "removeBobFromPriv" }
  | { readonly kind: "deletePubChannel" };

type ReadStepOutcome = {
  readonly kind: "read";
  readonly opIndex: number;
  readonly actor: "alice" | "bob" | "outsider";
  readonly channel: "pub" | "priv";
  readonly status: number;
  readonly events: readonly string[];
};

type DeleteStepOutcome = {
  readonly kind: "delete";
  readonly opIndex: number;
  readonly remainingPaths: readonly string[];
};

type StepOutcome = ReadStepOutcome | DeleteStepOutcome;

const simulateModel = (ops: readonly StreamOp[]): readonly StepOutcome[] => {
  const history: Record<"pub" | "priv", string[]> = { pub: [], priv: [] };
  const visible: Record<"pub" | "priv", number[]> = { pub: [], priv: [] };
  const aliceReadUpTo: Record<"pub" | "priv", number> = { pub: 0, priv: 0 };
  let bobInPriv = false;
  let pubDeleted = false;
  const outcomes: StepOutcome[] = [];

  for (let i = 0; i < ops.length; i += 1) {
    const op = ops[i];
    const opIndex = i + 1;

    if (op === undefined) {
      continue;
    }

    if (op.kind === "appendBatch") {
      if (op.channel === "pub" && pubDeleted) {
        continue;
      }

      const stream = history[op.channel];

      for (const _text of op.texts) {
        const seq = stream.length + 1;
        visible[op.channel].push(seq);
        stream.push(`${seq} message.appended ${op.channel}:${seq}`);
      }
    } else if (op.kind === "edit" || op.kind === "redact") {
      const stream = history[op.channel];
      const ids = visible[op.channel];
      const target = op.kind === "edit" ? ids.at(-1) : ids.pop();

      if (target !== undefined) {
        const type = op.kind === "edit" ? "message.edited" : "message.redacted";

        stream.push(`${stream.length + 1} ${type} ${op.channel}:${target}`);
      }
    } else if (op.kind === "addBobToPriv") {
      bobInPriv = true;
    } else if (op.kind === "removeBobFromPriv") {
      bobInPriv = false;
    } else if (op.kind === "deletePubChannel") {
      if (!pubDeleted) {
        pubDeleted = true;
        outcomes.push({
          kind: "delete",
          opIndex,
          remainingPaths: [],
        });
      }
    } else {
      if (op.channel === "pub" && pubDeleted) {
        continue;
      }

      const canRead =
        op.actor === "alice" || (op.actor === "bob" && (op.channel === "pub" || bobInPriv));

      if (!canRead) {
        outcomes.push({
          kind: "read",
          opIndex,
          actor: op.actor,
          channel: op.channel,
          status: 403,
          events: [],
        });
      } else if (op.actor === "alice") {
        const events = history[op.channel].slice(aliceReadUpTo[op.channel]);

        aliceReadUpTo[op.channel] = history[op.channel].length;
        outcomes.push({
          kind: "read",
          opIndex,
          actor: op.actor,
          channel: op.channel,
          status: 200,
          events,
        });
      } else {
        const events = [...history[op.channel]];

        outcomes.push({
          kind: "read",
          opIndex,
          actor: op.actor,
          channel: op.channel,
          status: 200,
          events,
        });
      }
    }
  }

  return outcomes;
};

const isStepOutcome = (value: unknown): value is StepOutcome =>
  typeof value === "object" &&
  value !== null &&
  "kind" in value &&
  (value.kind === "read" || value.kind === "delete");

const corruptPrivacyTrace = (observations: readonly Observation[]): readonly Observation[] => {
  let mutated = false;

  return observations.map((obs) => {
    if (
      !mutated &&
      obs.checkpoint === "step" &&
      isStepOutcome(obs.value) &&
      obs.value.kind === "read" &&
      obs.value.status === 403
    ) {
      mutated = true;

      return {
        ...obs,
        value: { ...obs.value, status: 200, events: [`1 message.appended ${obs.value.channel}:1`] },
      };
    }

    return obs;
  });
};

const corruptOrderTrace = (observations: readonly Observation[]): readonly Observation[] => {
  let mutated = false;

  return observations.map((obs) => {
    if (
      !mutated &&
      obs.checkpoint === "step" &&
      isStepOutcome(obs.value) &&
      obs.value.kind === "read" &&
      obs.value.status === 200 &&
      obs.value.events.length > 0
    ) {
      mutated = true;

      const mutatedEvents =
        obs.value.events.length > 1
          ? [...obs.value.events.slice(1), ...obs.value.events.slice(0, 1)]
          : obs.value.events.slice(0, -1);

      return { ...obs, value: { ...obs.value, events: mutatedEvents } };
    }

    return obs;
  });
};

const corruptDeleteTrace = (observations: readonly Observation[]): readonly Observation[] => {
  let mutated = false;

  return observations.map((obs) => {
    if (
      !mutated &&
      obs.checkpoint === "step" &&
      isStepOutcome(obs.value) &&
      obs.value.kind === "delete"
    ) {
      mutated = true;

      return { ...obs, value: { ...obs.value, remainingPaths: ["streams/pub"] } };
    }

    return obs;
  });
};

const opArb: Arbitrary<StreamOp> = oneof(
  record({
    kind: constant("appendBatch" as const),
    channel: constantFrom("pub" as const, "priv" as const),
    texts: array(string({ minLength: 1, maxLength: 12 }), { minLength: 1, maxLength: 3 }),
  }),
  record({
    kind: constant("read" as const),
    actor: constantFrom("alice" as const, "bob" as const, "outsider" as const),
    channel: constantFrom("pub" as const, "priv" as const),
  }),
  record({
    kind: constantFrom("edit" as const, "redact" as const),
    channel: constantFrom("pub" as const, "priv" as const),
  }),
  record({ kind: constant("addBobToPriv" as const) }),
  record({ kind: constant("removeBobFromPriv" as const) }),
  record({ kind: constant("deletePubChannel" as const) }),
);

oracleProperty({
  id: "ml-neon-durable-streams",
  law: {
    statement:
      "Mirrored durable streams preserve per-stream FIFO order and message identity through edits, redactions and offset-resumed reads, " +
      "enforce dynamic private-channel membership and cross-org isolation with HTTP 403, and delete mirrored streams on channel deletion.",
    authority:
      "src/transports/neon-durable-streams/adapter.ts, src/transports/neon-durable-streams/mirror.ts, src/transports/neon-durable-streams/protocol.ts",
    limits:
      "Single-session PGlite over pg-wire (max: 1); tests mirror queue FIFO ordering, offset resumability, privacy, and deletion cleanup.",
  },
  owns: [
    "src/transports/neon-durable-streams/adapter.ts",
    "src/transports/neon-durable-streams/mirror.ts",
    "src/transports/neon-durable-streams/protocol.ts",
  ],
  histories: {
    arbitrary: array(opArb, { minLength: 3, maxLength: 12 }),
    runs: 4,
    fixedSeeds: [2026],
    states: [
      "resumed-offset-read",
      "redaction-after-edit",
      "empty-resume",
      "private-denied-403",
      "outsider-denied-403",
      "bob-granted-and-revoked",
      "deleted-channel-cleaned",
    ],
    constructed: [
      {
        name: "independent offsets survive idle reads and deletion of the other stream",
        enters: ["empty-resume", "resumed-offset-read", "deleted-channel-cleaned"],
        build: (): StreamOp[] => [
          { kind: "appendBatch", channel: "pub", texts: ["p1", "p2"] },
          { kind: "appendBatch", channel: "priv", texts: ["s1"] },
          { kind: "read", actor: "alice", channel: "pub" },
          { kind: "read", actor: "alice", channel: "priv" },
          { kind: "read", actor: "alice", channel: "pub" },
          { kind: "appendBatch", channel: "priv", texts: ["s2", "s3", "s4"] },
          { kind: "appendBatch", channel: "pub", texts: ["p3"] },
          { kind: "read", actor: "alice", channel: "pub" },
          { kind: "deletePubChannel" },
          { kind: "read", actor: "alice", channel: "priv" },
          { kind: "read", actor: "alice", channel: "priv" },
        ],
      },
      {
        name: "resume after edit, empty read, revoke, redact and restore access",
        enters: ["redaction-after-edit", "resumed-offset-read", "bob-granted-and-revoked"],
        build: (): StreamOp[] => [
          { kind: "appendBatch", channel: "priv", texts: ["a", "b"] },
          { kind: "addBobToPriv" },
          { kind: "read", actor: "alice", channel: "priv" },
          { kind: "edit", channel: "priv" },
          { kind: "read", actor: "alice", channel: "priv" },
          { kind: "read", actor: "alice", channel: "priv" },
          { kind: "removeBobFromPriv" },
          { kind: "redact", channel: "priv" },
          { kind: "read", actor: "bob", channel: "priv" },
          { kind: "addBobToPriv" },
          { kind: "read", actor: "bob", channel: "priv" },
          { kind: "read", actor: "alice", channel: "priv" },
        ],
      },
      {
        name: "fifo append batch, offset resumption, dynamic private membership grant/revoke, and outsider 403",
        enters: [
          "resumed-offset-read",
          "private-denied-403",
          "outsider-denied-403",
          "bob-granted-and-revoked",
        ],
        build: (): StreamOp[] => [
          { kind: "appendBatch", channel: "priv", texts: ["s1", "s2"] },
          { kind: "read", actor: "bob", channel: "priv" },
          { kind: "read", actor: "outsider", channel: "priv" },
          { kind: "read", actor: "alice", channel: "priv" },
          { kind: "addBobToPriv" },
          { kind: "appendBatch", channel: "priv", texts: ["s3"] },
          { kind: "read", actor: "bob", channel: "priv" },
          { kind: "read", actor: "alice", channel: "priv" },
          { kind: "removeBobFromPriv" },
          { kind: "read", actor: "bob", channel: "priv" },
        ],
      },
      {
        name: "channel deletion removes mirrored stream",
        enters: ["deleted-channel-cleaned"],
        build: (): StreamOp[] => [
          { kind: "appendBatch", channel: "pub", texts: ["hello"] },
          { kind: "appendBatch", channel: "priv", texts: ["secret"] },
          { kind: "read", actor: "alice", channel: "pub" },
          { kind: "deletePubChannel" },
          { kind: "read", actor: "alice", channel: "priv" },
        ],
      },
    ],
    bases: 1,
  },
  model: simulateModel,
  driver: async (ops, observe) => {
    const pgServer = await startLocalPostgresServer();
    const pool = new Pool({ connectionString: pgServer.connectionString, max: 1 });

    try {
      await Effect.runPromise(
        migrateNeonDurableStreams(pool, { schema: "ds_oracle", environmentId: "oracle-env" }),
      );

      const db = await createPostgresDatabaseFromPool(pool, {
        closePool: false,
        initializeSchema: true,
      });

      const bus = new InProcessEventBus();
      const service = new MessageLayer(db, { bus });

      const transport = createNeonDurableStreamsTransport({
        pool,
        service,
        bus,
        schema: "ds_oracle",
        environmentId: "oracle-env",
      });

      try {
        const org1 = await service.createOrg("Oracle Org 1");
        const org2 = await service.createOrg("Oracle Org 2");
        const aliceId = await service.createActor(org1, "human", "Alice");
        const bobId = await service.createActor(org1, "human", "Bob");
        const outsiderId = await service.createActor(org2, "human", "Outsider");

        const scopes = [
          "org:admin",
          "channel:create",
          "channel:admin",
          "message:append",
          "stream:read",
        ];

        const principals: Record<"alice" | "bob" | "outsider", Principal> = {
          alice: { orgId: org1, actorId: aliceId, scopes, provider: "oracle" },
          bob: { orgId: org1, actorId: bobId, scopes, provider: "oracle" },
          outsider: { orgId: org2, actorId: outsiderId, scopes, provider: "oracle" },
        };

        const channels = {
          pub: await service.createChannel(principals.alice, "pub", "public"),
          priv: await service.createChannel(principals.alice, "priv", "private"),
        };

        const clients = {
          alice: createNeonDurableStreamsClient({
            baseUrl: "http://oracle.local",
            fetch: transport.fetch,
            headers: { "x-principal": JSON.stringify(principals.alice) },
          }),
          bob: createNeonDurableStreamsClient({
            baseUrl: "http://oracle.local",
            fetch: transport.fetch,
            headers: { "x-principal": JSON.stringify(principals.bob) },
          }),
          outsider: createNeonDurableStreamsClient({
            baseUrl: "http://oracle.local",
            fetch: transport.fetch,
            headers: { "x-principal": JSON.stringify(principals.outsider) },
          }),
        };

        const savedOffsets: Record<"pub" | "priv", string | undefined> = {
          pub: undefined,
          priv: undefined,
        };

        const active = { pub: new Map<number, string>(), priv: new Map<number, string>() };
        const positions = new Map<string, string>();
        const edited = new Set<string>();
        let bobWasGranted = false;
        let pubDeleted = false;

        const write = async (
          op: Extract<StreamOp, { kind: "appendBatch" | "edit" | "redact" }>,
          opIndex: number,
        ) => {
          if (op.channel === "pub" && pubDeleted) {
            return;
          }

          if (op.kind === "appendBatch") {
            const appended = await Promise.all(
              op.texts.map(async (text, idx) =>
                service.appendMessage(principals.alice, {
                  streamType: "channel",
                  streamId: channels[op.channel],
                  idempotencyKey: `oracle-${opIndex}-${idx}`,
                  parts: [{ type: "text", payload: { text } }],
                }),
              ),
            );

            for (const item of appended) {
              active[op.channel].set(item.streamSeq, item.messageId);
              positions.set(item.messageId, `${op.channel}:${item.streamSeq}`);
            }
          } else {
            const ids = active[op.channel];
            const latest = Math.max(...ids.keys());
            const target = ids.get(latest);

            if (target === undefined) {
              return;
            }

            if (op.kind === "edit") {
              await service.editMessage(principals.alice, target, [
                { type: "text", payload: { text: `edited-${opIndex}` } },
              ]);
              edited.add(target);
            } else {
              await service.redactMessage(principals.alice, target);
              ids.delete(latest);

              if (edited.has(target)) {
                observe("reach", "redaction-after-edit");
              }
            }
          }
        };

        for (let i = 0; i < ops.length; i += 1) {
          const op = ops[i];
          const opIndex = i + 1;

          if (op === undefined) {
            continue;
          }

          if (op.kind === "appendBatch" || op.kind === "edit" || op.kind === "redact") {
            await write(op, opIndex);
          } else if (op.kind === "addBobToPriv") {
            await service.addChannelMember(principals.alice, channels.priv, bobId);
            bobWasGranted = true;
          } else if (op.kind === "removeBobFromPriv") {
            await service.removeChannelMember(principals.alice, channels.priv, bobId);

            if (bobWasGranted) {
              observe("reach", "bob-granted-and-revoked");
            }
          } else if (op.kind === "deletePubChannel") {
            if (!pubDeleted) {
              await service.deleteChannel(principals.alice, channels.pub);
              await transport.flush();
              pubDeleted = true;

              const remaining = await pool.query<{ path: string }>(
                "SELECT path FROM ds_oracle.paths WHERE active_stream_id IS NOT NULL AND path = $1",
                [`streams/${channels.pub}`],
              );

              observe("step", {
                kind: "delete",
                opIndex,
                remainingPaths: remaining.rows.map((row) => row.path),
              } satisfies DeleteStepOutcome);

              observe("reach", "deleted-channel-cleaned");
            }
          } else {
            if (op.channel === "pub" && pubDeleted) {
              continue;
            }

            await transport.flush();

            const streamId = channels[op.channel];
            const resumed = op.actor === "alice" && savedOffsets[op.channel] !== undefined;

            const exit = await Effect.runPromiseExit(
              clients[op.actor].readEvents(
                streamId,
                resumed ? { offset: savedOffsets[op.channel] } : undefined,
              ),
            );

            if (Exit.isFailure(exit)) {
              const err = Cause.squash(exit.cause);
              const status =
                err instanceof DurableStreamAccessDeniedError
                  ? err.status
                  : err instanceof DurableStreamTransportError && err.status !== undefined
                    ? err.status
                    : -1;

              observe("step", {
                kind: "read",
                opIndex,
                actor: op.actor,
                channel: op.channel,
                status,
                events: [],
              } satisfies ReadStepOutcome);

              if (status === 403) {
                observe(
                  "reach",
                  op.actor === "outsider" ? "outsider-denied-403" : "private-denied-403",
                );
              }
            } else {
              const events = exit.value.events
                .filter((event) => event.streamSeq !== null)
                .map(({ type, streamSeq, streamId: id, orgId, payload }) => {
                  if (id !== streamId || payload.streamId !== streamId || orgId !== org1) {
                    return "wrong stream or organization";
                  }

                  const messageId = Predicate.isString(payload.messageId) ? payload.messageId : "";

                  return `${streamSeq} ${type} ${positions.get(messageId)}`;
                });

              if (resumed) {
                observe("reach", events.length === 0 ? "empty-resume" : "resumed-offset-read");
              }

              if (op.actor === "alice" && exit.value.nextOffset !== null) {
                savedOffsets[op.channel] = exit.value.nextOffset;
              }

              observe("step", {
                kind: "read",
                opIndex,
                actor: op.actor,
                channel: op.channel,
                status: 200,
                events,
              } satisfies ReadStepOutcome);
            }
          }
        }
      } finally {
        await transport.close();
        await service.dispose();
      }
    } finally {
      await pool.end();
      await pgServer.close();
    }
  },
  check: (_plan, observations, expected) => {
    const actual = observations
      .filter((obs) => obs.checkpoint === "step")
      .map((obs) => obs.value);

    return differs("steps", "ml-neon-durable-streams", actual, expected) ?? pass;
  },
  calibrations: [
    {
      name: "rejects a private message ID at the same position in a public stream",
      law: "ml-neon-durable-streams",
      history: { constructed: "channel deletion removes mirrored stream" },
      corrupt: (trace) => trace.map((entry) => {
        const { value } = entry;

        if (!isStepOutcome(value) || value.kind !== "read" || value.channel !== "pub") {
          return entry;
        }

        const events = value.events.map((event) => event.replace("pub:1", "priv:1"));

        return { ...entry, value: { ...value, events } };
      }),
    },
    {
      name: "rejects a redaction linked to the wrong message",
      law: "ml-neon-durable-streams",
      history: { constructed: "resume after edit, empty read, revoke, redact and restore access" },
      corrupt: (trace) => trace.map((entry) => {
        const { value } = entry;

        if (!isStepOutcome(value) || value.kind !== "read") {
          return entry;
        }

        const events = value.events.map((event) =>
          event.replace("message.redacted priv:2", "message.redacted priv:1"),
        );

        return { ...entry, value: { ...value, events } };
      }),
    },
    {
      name: "catches unauthorized private-channel read returning 200",
      law: "ml-neon-durable-streams",
      history: {
        constructed:
          "fifo append batch, offset resumption, dynamic private membership grant/revoke, and outsider 403",
      },
      corrupt: corruptPrivacyTrace,
    },
    {
      name: "catches reordered or dropped mirrored events",
      law: "ml-neon-durable-streams",
      history: {
        constructed:
          "fifo append batch, offset resumption, dynamic private membership grant/revoke, and outsider 403",
      },
      corrupt: corruptOrderTrace,
    },
    {
      name: "catches deleted channel stream left behind in Postgres",
      law: "ml-neon-durable-streams",
      history: {
        constructed: "channel deletion removes mirrored stream",
      },
      corrupt: corruptDeleteTrace,
    },
  ],
});
