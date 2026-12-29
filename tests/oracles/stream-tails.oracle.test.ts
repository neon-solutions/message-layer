/**
 * This oracle owns the live reads of a durable stream: `GET …/tail` and `GET …/read?live=true` of
 * `src/plugins/durable-streams` and `src/plugins/durable-streams-storage`.
 *
 * ```ts
 * tail() & append("a") // → chunks [a] as soon as the append is done
 * tail() & append("a") & close() // → chunks [a], eof
 * read({ live: true }) & append("a") // → [a] as soon as the append is done
 * ```
 *
 * A live reader looks for chunks and then waits for the next write. A write that lands between the
 * two wakes nobody: the reader sleeps through its timeout, 30 seconds by default, while the agent's
 * answer sits in the stream.
 *
 * The law: a reader that follows a stream until its end gets every accepted chunk once and in
 * order, then the end, and never needs its timeout for that.
 *
 * The server's timeout here is ten minutes, so a reader that misses a write is still waiting when
 * the driver gives up on it. A history starts some readers, lets a few statements pass, and then
 * sends its writes at once, which on PGlite interleaves with the readers' own statements. The
 * chunks of concurrent appends have no fixed order. The offsets returned to the writers determine
 * what both the live readers and a later read must see.
 *
 * Not here: a reader on another server than the writer. It learns of a write after its timeout.
 */
import { setImmediate } from "node:timers/promises";
import type { Observation, Verdict } from "@tanstack/oracles";
import { differs, oracleProperty, pass } from "@tanstack/oracles";
import { Predicate, Schema } from "effect";
import type { Arbitrary } from "fast-check";
import { array, constantFrom, record } from "fast-check";
import { afterAll } from "vitest";
import { defaultServerConfig } from "../../src/config.js";
import { createPgliteDatabase } from "../../src/db.js";
import { InProcessEventBus } from "../../src/event-bus.js";
import { createApp } from "../../src/http.js";
import { durableStreamsStoragePlugin } from "../../src/plugins/durable-streams-storage.js";
import { StreamWaiterRegistry } from "../../src/plugins/durable-streams/shared.js";
import { durableStreamsPlugin } from "../../src/plugins/durable-streams.js";
import { applyPluginSchemas, applyPluginsToApp } from "../../src/plugins.js";
import { MessageLayer } from "../../src/service.js";
import type { Principal } from "../../src/types.js";

const LAW = "ml-stream-tails";
const TEN_MINUTES = 600_000;
const PATIENCE_MS = 2000;

/** Enough to let the slowest reader look for chunks and start to wait. */
const LEADS = [0, 1, 2, 3, 4, 5, 6, 7, 8] as const;

const MOUNTS = { rows: "/v1/durable-streams", objects: "/v1/dss" } as const;

type Store = keyof typeof MOUNTS;
type Reader = "tail" | "read";
type Write = "append" | "close";

type History = {
  readonly store: Store;
  /** Each reader starts this many statements before the writes. */
  readonly readers: readonly { readonly via: Reader; readonly lead: number }[];
  /** Sent at the same time. The stream is closed after them in any case. */
  readonly writes: readonly Write[];
};

const historyArb: Arbitrary<History> = record({
  store: constantFrom<Store[]>("rows", "objects"),
  readers: array(record({ via: constantFrom<Reader[]>("tail", "read"), lead: constantFrom(...LEADS) }), {
    minLength: 1,
    maxLength: LEADS.length,
  }),
  writes: array(constantFrom<Write[]>("append", "append", "append", "close"), { maxLength: 4 }),
});

type World = {
  readonly get: (path: string, signal?: AbortSignal) => Promise<Response>;
  readonly post: (path: string, body?: object) => Promise<Response>;
  readonly statement: () => Promise<unknown>;
  readonly close: () => Promise<void>;
};

const openWorld = async (): Promise<World> => {
  const db = await createPgliteDatabase();
  const bus = new InProcessEventBus();
  const service = new MessageLayer(db, { bus });
  const app = createApp(service);

  const plugins = [
    durableStreamsPlugin({ longPollTimeoutMs: TEN_MINUTES }),
    durableStreamsStoragePlugin({ mountPath: MOUNTS.objects, longPollTimeoutMs: TEN_MINUTES }),
  ];

  const config = defaultServerConfig({});

  await applyPluginSchemas(db, plugins);
  await applyPluginsToApp({ app, db, service, bus, config, logger: () => {}, env: {} }, plugins);

  const orgId = await service.createOrg("Tails");

  const owner: Principal = {
    actorId: await service.createActor(orgId, "agent", "owner"),
    orgId,
    scopes: [],
    provider: "oracle",
  };

  const headers = { "x-principal": JSON.stringify(owner), "content-type": "application/json" };

  return {
    get: async (path, signal) =>
      app.fetch(new Request(`http://streams.test${path}`, { headers, signal: signal ?? null })),
    post: async (path, body = {}) =>
      app.fetch(
        new Request(`http://streams.test${path}`, {
          method: "POST",
          headers,
          body: JSON.stringify(body),
        }),
      ),
    statement: async () => db.query("SELECT 1"),
    close: async () => {
      await app.dispose();
      await service.dispose();
      await db.close?.();
    },
  };
};

let world: Promise<World> | undefined;

afterAll(async () => {
  await (await world)?.close();
});

const Chunk = Schema.Struct({ offset: Schema.Finite, text: Schema.String });
const chunkLabel = ({ offset, text }: typeof Chunk.Type): string => `${offset}: ${text}`;
const decode = {
  created: Schema.decodeUnknownSync(Schema.Struct({ durableStreamId: Schema.String })),
  appended: Schema.is(Schema.Struct({ offset: Schema.Finite })),
  refused: Schema.is(Schema.Struct({ error: Schema.String })),
  page: Schema.decodeUnknownSync(
    Schema.Struct({
      status: Schema.String,
      nextOffset: Schema.Finite,
      upToDate: Schema.Boolean,
      chunks: Schema.Array(Chunk),
    }),
  ),
  batch: Schema.decodeUnknownSync(
    Schema.Struct({ items: Schema.Array(Chunk) }),
  ),
};

/** Collects what one reader gets, until the end of the stream. */
type Follow = (world: World, path: string, got: string[], signal: AbortSignal) => Promise<void>;

const followTail: Follow = async ({ get }, path, got, signal) => {
  const response = await get(`${path}/tail`, signal);
  const decoder = new TextDecoder();

  if (response.body === null) {
    throw new TypeError(`no body in ${response.status}`);
  }

  let text = "";

  for await (const bytes of response.body) {
    text += decoder.decode(bytes, { stream: true });
    const events = text.split("\n\n");

    text = events.pop() ?? "";

    for (const event of events) {
      const [name, data] = event.split("\n").map((line) => line.slice(line.indexOf(" ") + 1));

      if (name === "chunks") {
        got.push(...decode.batch(JSON.parse(data ?? "")).items.map(chunkLabel));
      } else if (name !== "ready") {
        got.push(String(name));
      }
    }
  }
};

const followReads: Follow = async ({ get }, path, got, signal) => {
  let offset = 0;

  while (!signal.aborted) {
    const response = await get(`${path}/read?live=true&limit=2&offset=${offset}`, signal);
    const page = decode.page(await response.json());

    got.push(...page.chunks.map(chunkLabel));
    offset = page.nextOffset;

    if (page.status !== "open" && page.upToDate) {
      got.push("eof");

      return;
    }
  }
};

/** Waits until `isDone`, or gives up. */
const waitFor = async (isDone: () => boolean): Promise<void> => {
  const deadline = performance.now() + PATIENCE_MS;

  while (!isDone() && performance.now() < deadline) {
    await new Promise((resolve) => setTimeout(resolve, 1));
  }
};

const drive = async (
  { store, readers, writes }: History,
  observe: (checkpoint: string, value: unknown) => void,
): Promise<void> => {
  world ??= openWorld();

  const opened = await world;
  const { get, post, statement } = opened;
  const created = await post(MOUNTS[store]);
  const path = `${MOUNTS[store]}/${decode.created(await created.json()).durableStreamId}`;

  const waitStatements = async (count: number): Promise<void> => {
    for (let index = 0; index < count; index += 1) {
      await statement();
    }
  };

  const earliest = Math.max(...readers.map(({ lead }) => lead));
  const giveUp = new AbortController();
  const received = readers.map((): string[] => []);

  const followers = readers.map(async ({ via, lead }, index) => {
    await waitStatements(earliest - lead);

    const follow = via === "tail" ? followTail : followReads;

    await follow(opened, path, received[index] ?? [], giveUp.signal);
  });

  const following = Promise.all(followers);

  await waitStatements(earliest);

  try {
    const replies = await Promise.all(
      writes.map(async (write, index) => {
        if (write === "close") {
          const reply = await post(`${path}/close`);

          return reply.status === 200 ? "closed" : "failed";
        }

        const reply = await post(`${path}/chunks`, { chunks: [{ text: String(index) }] });
        const body: unknown = await reply.json();

        if (reply.status === 400 && decode.refused(body)) {
          return body.error;
        }

        return reply.status === 200 && decode.appended(body) ? body.offset : "failed";
      }),
    );

    observe("replies", replies);
    const count = replies.filter(Predicate.isNumber).length;

    // A second close could wake a reader that missed the first one.
    if (!writes.includes("close")) {
      await waitFor(() => received.every((got) => got.length >= count));
      observe("received", structuredClone(received));
      await post(`${path}/close`);
    }

    await waitFor(() => received.every((got) => got.includes("eof")));
    observe("ended", structuredClone(received));
    const response = await get(`${path}/read`);
    observe("stream", decode.page(await response.json()).chunks.map(chunkLabel));
  } finally {
    giveUp.abort();
    await following;
  }
};

const at = (trace: readonly Observation[], checkpoint: string): unknown =>
  trace.find((observation) => observation.checkpoint === checkpoint)?.value;

const decodeReplies = Schema.decodeUnknownSync(
  Schema.Array(Schema.Union([Schema.String, Schema.Finite])),
);

const check = ({ readers, writes }: History, trace: readonly Observation[]): Verdict => {
  const replies = decodeReplies(at(trace, "replies"));

  const accepted = replies
    .flatMap((reply, index) =>
      Predicate.isNumber(reply) ? [{ offset: reply, text: String(index) }] : [],
    )
    .toSorted((a, b) => a.offset - b.offset);

  const stream = accepted.map((chunk) => chunkLabel(chunk));
  const closed = writes.includes("close");

  const expected = writes.map((write, index) => {
    if (write === "close") {
      return "closed";
    }

    const position = accepted.findIndex(({ text }) => text === String(index));

    return position === -1 && closed ? "stream is closed" : position + 1;
  });

  return (
    differs("replies", LAW, replies, expected) ??
    differs("stream", LAW, at(trace, "stream"), stream) ??
    (closed ? undefined : differs("received", LAW, at(trace, "received"), readers.map(() => stream))) ??
    differs("ended", LAW, at(trace, "ended"), readers.map(() => [...stream, "eof"])) ??
    pass
  );
};

const WRITES = {
  "a chunk": ["append"],
  "chunks at once": ["append", "append", "append"],
  "chunks and two closes": ["append", "append", "close", "close"],
  "a chunk and the close": ["append", "close"],
  "the close": ["close"],
} as const satisfies Record<string, readonly Write[]>;

type Landing = keyof typeof WRITES;

const stores = ["rows", "objects"] as const;
const vias = ["tail", "read"] as const;

// Alternate the two live protocols across the nine leads for every triple of writes.
const operations = ["append", "close"] as const;

const triples = stores.flatMap((store) =>
  operations.flatMap((a) =>
    operations.flatMap((b) =>
      operations.map((c) => ({
        name: `${store}: ${a}, ${b}, ${c}`,
        history: {
          store,
          readers: LEADS.map((lead) => ({ via: lead % 2 === 0 ? "tail" : "read", lead })),
          writes: [a, b, c],
        } satisfies History,
      })),
    ),
  ),
);

const landingOf = (writes: readonly Write[]): Landing | null => {
  const appends = writes.filter((write) => write === "append").length;

  if (appends > 1 && writes.length - appends > 1) {
    return "chunks and two closes";
  }

  if (writes.includes("close")) {
    return appends > 0 ? "a chunk and the close" : "the close";
  }

  if (appends === 0) {
    return null;
  }

  return appends > 1 ? "chunks at once" : "a chunk";
};

const stateName = (store: Store, via: Reader, landing: Landing): string =>
  `${landing} during a ${via} of ${store}`;

const reached = ({ store, readers, writes }: History): Set<string> => {
  const landing = landingOf(writes);

  return new Set(landing === null ? [] : readers.map(({ via }) => stateName(store, via, landing)));
};

const landings = Object.keys(WRITES).filter((name): name is Landing => name in WRITES);

const constructed = stores.flatMap((store) =>
  vias.flatMap((via) =>
    landings.map((landing) => ({
      name: stateName(store, via, landing),
      enters: [stateName(store, via, landing)],
      build: (): History => ({
        store,
        readers: LEADS.map((lead) => ({ via, lead })),
        writes: WRITES[landing],
      }),
    })),
  ),
);

const firstReader =
  (checkpoint: string, change: (got: readonly string[]) => readonly string[]) =>
  (trace: readonly Observation[]): Observation[] =>
    trace.map((observation) =>
      observation.checkpoint === checkpoint && Array.isArray(observation.value)
        ? { ...observation, value: observation.value.with(0, change(observation.value[0])) }
        : observation,
    );

const WAKE = "ml-stream-wake";

oracleProperty({
  id: WAKE,
  law: {
    statement: "A write wakes every live reader of its stream, including readers still checking for chunks.",
    authority: "docs/spec/http-api.md (Durable Streams, live reads and tail)",
    limits: "One notification, two readers and an unrelated stream on one server.",
  },
  owns: [
    "src/plugins/durable-streams/shared.ts#StreamWaiterRegistry.listen",
    "src/plugins/durable-streams/shared.ts#StreamWaiterRegistry.notify",
  ],
  histories: {
    enumerated: ["before wait", "during wait"] as const,
    states: ["before wait", "during wait"],
  },
  label: (when) => when,
  model: () => [0, 1],
  driver: async (when, observe) => {
    const registry = new StreamWaiterRegistry();
    const cancel = new AbortController();
    const woke: number[] = [];

    const readers = ["active", "active", "other"].map((stream, index) =>
      registry.listen(stream, async (news) => {
        if (when === "before wait") {
          await setImmediate();
        }

        await news(TEN_MINUTES, cancel.signal);
        woke.push(index);
      }),
    );

    try {
      registry.notify("active");
      await setImmediate();
      observe("reach", when);
      observe("woke", woke.toSorted());
    } finally {
      cancel.abort();
      await Promise.all(readers);
    }
  },
  check: (_when, trace, expected) => differs("woke", WAKE, at(trace, "woke"), expected) ?? pass,
  calibrations: [{
    name: "rejects a missed wakeup during the initial read",
    law: WAKE,
    history: { enumerated: 0 },
    corrupt: (trace) => trace.map((item) => item.checkpoint === "woke" ? { ...item, value: [0] } : item),
  }],
});

oracleProperty({
  id: LAW,
  law: {
    statement:
      "A reader that follows a durable stream gets every accepted chunk once and in order, then the end, as soon as they are written.",
    authority:
      "docs/spec/http-api.md (Durable Streams: `live` waits for new chunks while the stream is open; `tail` is live chunk delivery that ends with `eof`)",
    limits: "Readers and writers on one server, and PGlite, which runs one statement at a time.",
  },
  owns: [
    "src/plugins/durable-streams/shared.ts#StreamWaiterRegistry.listen",
    "src/plugins/durable-streams/shared.ts#StreamWaiterRegistry.notify",
    "src/plugins/durable-streams/routes.ts#readStreamWithLiveWait",
    "src/plugins/durable-streams/routes.ts#handleTail",
    "src/plugins/durable-streams-storage/routes.ts#readDssWithLiveWait",
    "src/plugins/durable-streams-storage/routes.ts#handleTail",
  ],
  histories: {
    arbitrary: historyArb,
    runs: 25,
    fixedSeeds: [7, 2026],
    states: constructed.flatMap(({ enters }) => enters),
    constructed,
    fixed: triples,
    bases: 1,
  },
  model: () => null,
  reached,
  driver: drive,
  check,
  calibrations: [
    {
      name: "rejects a gap in the offsets returned to the writers",
      law: LAW,
      history: { constructed: "a chunk during a tail of rows" },
      corrupt: (trace) =>
        trace.map((observation) =>
          observation.checkpoint === "replies" ? { ...observation, value: [2] } : observation,
        ),
    },
    {
      name: "rejects a stream and live readers that all lost an acknowledged chunk",
      law: LAW,
      history: { constructed: "a chunk during a tail of rows" },
      corrupt: (trace) =>
        trace.map((observation) => {
          if (observation.checkpoint === "stream") {
            return { ...observation, value: [] };
          }

          if (observation.checkpoint === "replies") {
            return observation;
          }

          const got = observation.checkpoint === "ended" ? ["eof"] : [];

          return { ...observation, value: LEADS.map(() => got) };
        }),
    },
    {
      name: "rejects a tail that sleeps through a chunk",
      law: LAW,
      history: { constructed: "a chunk during a tail of rows" },
      corrupt: firstReader("received", () => []),
    },
    {
      name: "rejects an end before the last chunk",
      law: LAW,
      history: { constructed: "a chunk and the close during a tail of rows" },
      corrupt: firstReader("ended", () => ["eof"]),
    },
    {
      name: "rejects a chunk that is sent twice",
      law: LAW,
      history: { constructed: "chunks at once during a read of objects" },
      corrupt: firstReader("received", (got) => [...got, ...got.slice(-1)]),
    },
    {
      name: "rejects a reader that never learns of the end",
      law: LAW,
      history: { constructed: "the close during a read of objects" },
      corrupt: firstReader("ended", () => []),
    },
  ],
});
