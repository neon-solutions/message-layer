import { differs, pass, violation } from "@tanstack/oracles";
import type { Observation, Verdict } from "@tanstack/oracles";
import { Schema } from "effect";
import type { Arbitrary } from "fast-check";
import { array, constant, constantFrom, oneof, record } from "fast-check";
import { defaultServerConfig } from "../../src/config.js";
import type { SqlDatabase } from "../../src/db.js";
import { InProcessEventBus } from "../../src/event-bus.js";
import { createApp } from "../../src/http.js";
import { durableStreamsStoragePlugin } from "../../src/plugins/durable-streams-storage.js";
import { durableStreamsPlugin } from "../../src/plugins/durable-streams.js";
import { applyPluginSchemas, applyPluginsToApp } from "../../src/plugins.js";
import { MessageLayer } from "../../src/service.js";
import { InMemoryStorageAdapter } from "../../src/storage.js";
import type { Principal } from "../../src/types.js";

const LAW = "ml-stream-commits";

/** `durable-streams` keeps chunks in rows, `durable-streams-storage` in stored objects. */
export type Store = "rows" | "objects";

/** The owner and the helper may write to the target channel. The guest may only write the stream. */
type Writer = "owner" | "helper" | "guest";

type StreamOp =
  | { readonly kind: "append"; readonly chunks: 1 | 2 }
  | { readonly kind: "close" }
  | { readonly kind: "commit"; readonly by: Writer; readonly key: "default" | "own" };

/** Rounds run one after the other; the requests inside one round run concurrently. */
export type StreamHistory = {
  readonly store: Store;
  readonly rounds: readonly (readonly StreamOp[])[];
};

const opArb: Arbitrary<StreamOp> = oneof(
  {
    weight: 5,
    arbitrary: record({
      kind: constant("append" as const),
      chunks: constantFrom<(1 | 2)[]>(1, 2),
    }),
  },
  { weight: 1, arbitrary: record({ kind: constant("close" as const) }) },
  {
    weight: 3,
    arbitrary: record({
      kind: constant("commit" as const),
      by: constantFrom<Writer[]>("owner", "helper", "guest"),
      key: constantFrom<("default" | "own")[]>("default", "own"),
    }),
  },
);

export const historyArb: Arbitrary<StreamHistory> = record({
  store: constantFrom<Store[]>("rows", "objects"),
  rounds: array(array(opArb, { minLength: 1, maxLength: 4 }), { minLength: 1, maxLength: 4 }),
});

// ---------------------------------------------------------------------------
// Model: one request at a time.
// ---------------------------------------------------------------------------

export type StreamState = {
  readonly status: "open" | "closed" | "committed";
  readonly chunks: readonly string[];
  readonly message: string | null;
  /** The backup's status and text, or the number of chunks where a manifest only counts them. */
  readonly backup: string | number | null;
};

export const initialState = (): StreamState => ({
  status: "open",
  chunks: [],
  message: null,
  backup: null,
});

type Step = { readonly outcome: string; readonly state: StreamState };

const chunkTexts = (label: string, count: number): string[] =>
  Array.from({ length: count }, (_, index) => `[${label}.${index}]`);

const backupOf = (
  store: Store,
  status: StreamState["status"],
  chunks: readonly string[],
): string | number => (store === "rows" ? `${status}: ${chunks.join("")}` : chunks.length);

const step = (store: Store, state: StreamState, op: StreamOp, label: string): Step => {
  switch (op.kind) {
    case "append": {
      if (state.status !== "open") {
        return { outcome: "refused", state };
      }

      const chunks = [...state.chunks, ...chunkTexts(label, op.chunks)];

      return { outcome: `appended up to ${chunks.length}`, state: { ...state, chunks } };
    }
    case "close": {
      const closed: StreamState =
        state.status === "open"
          ? { ...state, status: "closed", backup: backupOf(store, "closed", state.chunks) }
          : state;

      return { outcome: `${closed.status} with ${closed.chunks.length}`, state: closed };
    }
    case "commit": {
      if (state.message === null && op.by === "guest") {
        return { outcome: "denied", state };
      }

      return {
        outcome: "committed as message 1",
        state:
          state.message === null
            ? {
                ...state,
                status: "committed",
                message: state.chunks.join(""),
                backup:
                  store === "rows"
                    ? (state.backup ?? backupOf(store, "committed", state.chunks))
                    : state.backup,
              }
            : state,
      };
    }
  }
};

const opLabel = (round: number, position: number): string => `${round}.${position}`;

/** The states that some one-at-a-time order of the round reaches with these exact outcomes. */
const serialStates = (
  store: Store,
  from: readonly StreamState[],
  round: number,
  ops: readonly StreamOp[],
  outcomes: readonly string[],
): StreamState[] => {
  const visit = (state: StreamState, remaining: readonly number[]): StreamState[] =>
    remaining.length === 0
      ? [state]
      : remaining.flatMap((position) => {
          const op = ops[position];

          if (op === undefined) {
            return [];
          }

          const next = step(store, state, op, opLabel(round, position));

          return next.outcome === outcomes[position]
            ? visit(
                next.state,
                remaining.filter((other) => other !== position),
              )
            : [];
        });

  const reached = from.flatMap((state) => visit(state, [...ops.keys()]));

  return [...new Map(reached.map((state) => [JSON.stringify(state), state])).values()];
};

// ---------------------------------------------------------------------------
// Observations: what each caller got back, and what everyone can read after a round.
// ---------------------------------------------------------------------------

export type SettledStream = {
  readonly status: string;
  readonly count: number;
  readonly chunks: readonly string[];
  readonly messages: readonly string[];
  readonly backup: string | number | null;
};

const settledView = (state: StreamState): SettledStream => ({
  status: state.status,
  count: state.chunks.length,
  chunks: state.chunks,
  messages: state.message === null ? [] : [state.message],
  backup: state.backup,
});

export const outcomesAt = (round: number): string => `round ${round} outcomes`;
export const settledAt = (round: number): string => `round ${round} settled`;

const decodeOutcomes = Schema.decodeUnknownSync(Schema.Array(Schema.String));

const observed = (trace: readonly Observation[], checkpoint: string): unknown =>
  trace.find((observation) => observation.checkpoint === checkpoint)?.value;

export const checkStreams = (
  { store, rounds }: StreamHistory,
  trace: readonly Observation[],
  start: StreamState,
): Verdict => {
  let candidates: readonly StreamState[] = [start];

  for (const [round, ops] of rounds.entries()) {
    const outcomes = decodeOutcomes(observed(trace, outcomesAt(round)));
    const explained = serialStates(store, candidates, round, ops, outcomes);
    const [first] = explained;

    if (first === undefined) {
      return violation(
        outcomesAt(round),
        "no one-at-a-time order of the round returns these outcomes",
        LAW,
        { actual: outcomes, expected: ops },
      );
    }

    const settled = observed(trace, settledAt(round));

    const matching = explained.filter(
      (state) => differs(settledAt(round), LAW, settled, settledView(state)) === undefined,
    );

    if (matching.length === 0) {
      return violation(
        settledAt(round),
        "every order that returns these outcomes leaves another stream (expected shows one of them)",
        LAW,
        { actual: settled, expected: settledView(first) },
      );
    }

    candidates = matching;
  }

  return pass;
};

const OVERLAPS = {
  "chunks arrive during a commit": ({ appends, commits }) => appends > 0 && commits > 0,
  "two commits overlap": ({ commits }) => commits > 1,
  "a close overlaps a commit": ({ closes, commits }) => closes > 0 && commits > 0,
  "chunks arrive during a close": ({ appends, closes }) => appends > 0 && closes > 0,
  "chunks arrive during a denied commit": ({ appends, denials }) => appends > 0 && denials > 0,
} satisfies Record<
  string,
  (count: Record<"appends" | "closes" | "commits" | "denials", number>) => boolean
>;

const stores: readonly Store[] = ["rows", "objects"];

export const declaredStates = stores.flatMap((store) =>
  Object.keys(OVERLAPS).map((name) => `${store}: ${name}`),
);

/** Overlaps that start on an open stream. On a closed one, a race has nothing left to break. */
export const reachedStates = (
  { store, rounds }: StreamHistory,
  trace: readonly Observation[],
): Set<string> => {
  const reached = new Set<string>();

  for (const [round, ops] of rounds.entries()) {
    const outcomes = decodeOutcomes(observed(trace, outcomesAt(round)));

    const answered = (kind: StreamOp["kind"], outcome: string): number =>
      ops.filter((op, index) => op.kind === kind && outcomes[index]?.startsWith(outcome)).length;

    const count = {
      appends: answered("append", ""),
      closes: answered("close", ""),
      commits: answered("commit", "committed"),
      denials: answered("commit", "denied"),
    };

    for (const [name, isReached] of Object.entries(OVERLAPS)) {
      if (isReached(count)) {
        reached.add(`${store}: ${name}`);
      }
    }

    if (outcomes.some((outcome) => outcome.startsWith("c") || outcome === "refused")) {
      return reached;
    }
  }

  return reached;
};

const append = (chunks: 1 | 2 = 1): StreamOp => ({ kind: "append", chunks });
const close: StreamOp = { kind: "close" };

const commit = (by: Writer, key: "default" | "own" = "default"): StreamOp => ({
  kind: "commit",
  by,
  key,
});

const shapes = [
  {
    name: "chunks arrive during a commit",
    enters: ["chunks arrive during a commit"],
    rounds: [[append()], [append(2), commit("owner"), append(), append()], [append()]],
  },
  {
    name: "two writers commit at once",
    enters: ["two commits overlap"],
    rounds: [[append()], [commit("owner"), commit("helper"), commit("owner", "own")]],
  },
  {
    name: "a close overlaps a commit",
    enters: ["a close overlaps a commit"],
    rounds: [[append()], [close, commit("owner"), close], [commit("helper")]],
  },
  {
    name: "chunks arrive during a close",
    enters: ["chunks arrive during a close"],
    rounds: [[append()], [append(), close, append(2)], [commit("owner")]],
  },
  {
    name: "a denied commit leaves the stream open",
    enters: ["chunks arrive during a denied commit"],
    rounds: [[append()], [append(), commit("guest"), append()], [append()], [commit("owner")]],
  },
] satisfies readonly {
  readonly name: string;
  readonly enters: readonly (keyof typeof OVERLAPS)[];
  readonly rounds: StreamHistory["rounds"];
}[];

export const constructedHistories = stores.flatMap((store) =>
  shapes.map(({ name, enters, rounds }) => ({
    name: `${store}: ${name}`,
    enters: enters.map((state) => `${store}: ${state}`),
    build: (): StreamHistory => ({ store, rounds }),
  })),
);

// ---------------------------------------------------------------------------
// Driver
// ---------------------------------------------------------------------------

export const MOUNTS: Record<Store, string> = { rows: "/v1/durable-streams", objects: "/v1/dss" };

type Reply = { readonly status: number; readonly body: Readonly<Record<string, unknown>> };

type Call = (
  caller: Principal,
  method: "GET" | "POST",
  path: string,
  body?: object,
) => Promise<Reply>;

export type StreamServers = {
  readonly service: MessageLayer;
  readonly storage: InMemoryStorageAdapter;
  /** Two servers on one database. The requests of a round alternate between them. */
  readonly calls: readonly [Call, Call];
  readonly close: () => Promise<void>;
};

const openServer = async (db: SqlDatabase, storage: InMemoryStorageAdapter) => {
  const bus = new InProcessEventBus();
  const service = new MessageLayer(db, { bus, storage });
  const app = createApp(service);
  const plugins = [durableStreamsPlugin(), durableStreamsStoragePlugin({ mountPath: MOUNTS.objects })];

  await applyPluginSchemas(db, plugins);

  const config = defaultServerConfig({});

  await applyPluginsToApp({ app, db, service, bus, config, logger: () => {}, env: {} }, plugins);

  const call: Call = async (caller, method, path, body) => {
    const response = await app.fetch(
      new Request(`http://streams.test${path}`, {
        method,
        headers: { "x-principal": JSON.stringify(caller), "content-type": "application/json" },
        ...(body === undefined ? {} : { body: JSON.stringify(body) }),
      }),
    );

    return { status: response.status, body: await response.json() };
  };

  const close = async (): Promise<void> => {
    await app.dispose();
    await service.dispose();
  };

  return { service, call, close };
};

export const openServers = async (
  db: SqlDatabase,
  storage = new InMemoryStorageAdapter(),
): Promise<StreamServers> => {
  const first = await openServer(db, storage);
  const second = await openServer(db, storage);

  return {
    service: first.service,
    storage,
    calls: [first.call, second.call],
    close: async () => {
      await first.close();
      await second.close();
    },
  };
};

const ChunksSchema = Schema.Struct({ chunks: Schema.Array(Schema.Struct({ text: Schema.String })) });
const BackupSchema = Schema.Struct({
  stream: Schema.Struct({ status: Schema.String }),
  ...ChunksSchema.fields,
});
const ManifestSchema = Schema.Struct({ chunkCount: Schema.Finite });
const TextPayloadSchema = Schema.Struct({ text: Schema.String });

export const requireString = (reply: Reply, field: string): string => {
  const value = reply.body[field];

  if (typeof value !== "string") {
    throw new TypeError(`no ${field} in ${reply.status} ${JSON.stringify(reply.body)}`);
  }

  return value;
};

/** What the stored backup says, or `null` when there is none. */
const readBackup = async (
  { storage }: StreamServers,
  store: Store,
  orgId: string,
  streamId: string,
): Promise<string | number | null> => {
  const key =
    store === "rows"
      ? `${orgId}/du/durable-stream-${streamId}`
      : `${orgId}/dss/${streamId}/manifest.json`;

  const object = await storage.get(key);

  if (object === null) {
    return null;
  }

  const parsed: unknown = JSON.parse(object.content.toString("utf8"));

  if (store === "objects") {
    return Schema.decodeUnknownSync(ManifestSchema)(parsed).chunkCount;
  }

  const { stream, chunks } = Schema.decodeUnknownSync(BackupSchema)(parsed);

  return `${stream.status}: ${chunks.map(({ text }) => text).join("")}`;
};

export const createWriters = async (service: MessageLayer) => {
  const orgId = await service.createOrg("Streams");

  const writer = async (name: Writer, scopes: string[]): Promise<Principal> => ({
    actorId: await service.createActor(orgId, "agent", name),
    orgId,
    scopes,
    provider: "oracle",
  });

  const owner = await writer("owner", ["channel:create", "grant:create", "message:append"]);
  const helper = await writer("helper", ["message:append"]);
  const guest = await writer("guest", []);

  for (const { actorId } of [helper, guest]) {
    await service.createGrant(owner, actorId, "org", orgId, "durable_stream:write");
  }

  return { owner, helper, guest };
};

const outcomeOf = (op: StreamOp, reply: Reply, messageIds: readonly string[]): string => {
  const { status, body } = reply;

  if (status === 403 && op.kind === "commit") {
    return "denied";
  }

  if (status === 400 && op.kind === "append" && body.error === "stream is closed") {
    return "refused";
  }

  if (status !== 200) {
    return `${status} ${JSON.stringify(body)}`;
  }

  switch (op.kind) {
    case "append": {
      return `appended up to ${String(body.offset)}`;
    }
    case "close": {
      const hasBackup = "chunkCount" in body || typeof body.backupKey === "string";

      return hasBackup
        ? `${String(body.status)} with ${String(body.offset ?? body.chunkCount)}`
        : `${String(body.status)} without a backup`;
    }
    case "commit": {
      const position = messageIds.indexOf(requireString(reply, "committedMessageId")) + 1;

      return `${String(body.status)} as message ${position}`;
    }
  }
};

export const driveStreams =
  (open: () => Promise<StreamServers>) =>
  async (
    { store, rounds }: StreamHistory,
    observe: (checkpoint: string, value: unknown) => void,
  ): Promise<void> => {
    const servers = await open();
    const { service, calls } = servers;
    const [call] = calls;
    const writers = await createWriters(service);
    const { owner } = writers;
    const channel = await service.createChannel(owner, "output", "public");

    const created = await call(owner, "POST", MOUNTS[store], {
      targetStreamId: channel,
      targetStreamType: "channel",
    });

    const streamId = requireString(created, "durableStreamId");
    const path = `${MOUNTS[store]}/${streamId}`;

    const send = async (op: StreamOp, label: string, via: Call): Promise<Reply> => {
      switch (op.kind) {
        case "append": {
          const chunks = chunkTexts(label, op.chunks).map((text) => ({ text }));

          return via(owner, "POST", `${path}/chunks`, { chunks });
        }
        case "close": {
          return via(owner, "POST", `${path}/close`, {});
        }
        case "commit": {
          const body = op.key === "own" ? { idempotencyKey: `own-${label}` } : {};

          return via(writers[op.by], "POST", `${path}/commit`, body);
        }
      }
    };

    for (const [round, ops] of rounds.entries()) {
      const replies = await Promise.all(
        ops.map(async (op, position) =>
          send(op, opLabel(round, position), calls[position % 2 === 0 ? 0 : 1]),
        ),
      );

      const messages = await service.listMessages(owner, channel);
      const ids = messages.map(({ id }) => id);

      observe(
        outcomesAt(round),
        ops.map((op, position) => {
          const reply = replies[position];

          return reply === undefined ? "no reply" : outcomeOf(op, reply, ids);
        }),
      );

      const head = await call(owner, "GET", `${path}/head`);
      const read = await call(owner, "GET", `${path}/read`);

      const settled: SettledStream = {
        status: requireString(head, "status"),
        count: Number(head.body.offset ?? head.body.chunkCount),
        chunks: Schema.decodeUnknownSync(ChunksSchema)(read.body).chunks.map(({ text }) => text),
        messages: messages.map(({ parts }) =>
          parts.map(({ payload }) => Schema.decodeUnknownSync(TextPayloadSchema)(payload).text).join(),
        ),
        backup: await readBackup(servers, store, owner.orgId, streamId),
      };

      observe(settledAt(round), settled);
    }
  };
