/**
 * This oracle owns the order and completeness of what a WebSocket subscriber receives.
 *
 * ```ts
 * subscribe({ streamId, fromSeq: 1 }); // the replay is on its way …
 * append("third");                     // … when the next message commits
 * // event 2, subscribed, event 3
 * ```
 *
 * Which part of the server sends event 3? The replay reads the database, the live part listens to
 * the event bus, and an access check comes before every live event. Answers from the database take
 * their time, and one can overtake another.
 *
 * The law: a subscriber gets every event of the stream after `fromSeq` once, in the order it was
 * committed, and nothing after it has unsubscribed or lost access. A closed connection leaves no
 * listener behind. When it breaks, a client that tracks the last `streamSeq` never learns of the
 * event it missed.
 *
 * Edits and redactions take their own positions. An edit records only newly added mentions.
 * Retrying an append with the same key takes no position, even after an edit or redaction.
 *
 * The server's database is a real one whose answers the history can hold back and release in either
 * order, as a slow connection would. Writes go through a second service that is never held back, so
 * the model knows the committed order, and with it every frame the client gets and when.
 *
 * Events that wait when the client unsubscribes, loses access or hangs up may still arrive, but only
 * the first few of them and only before that. The model marks them as optional. Not here: who may
 * read a stream (privacy.oracle.test.ts), a client that gets its access back, a replay of more than
 * 200 events (websocket-edge-cases.test.ts), and events of another server process.
 */
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { setImmediate } from "node:timers/promises";
import type { Observation, Verdict } from "@tanstack/oracles";
import { differs, oracleProperty, pass } from "@tanstack/oracles";
import type { Arbitrary } from "fast-check";
import { array, boolean, constant, constantFrom, oneof, record } from "fast-check";
import { afterAll, describe, expect, it } from "vitest";
import { WebSocket } from "ws";
import { defaultServerConfig } from "../../src/config.js";
import { MessageLayerClient } from "../../src/sdk/index.js";
import { startServer } from "../../src/server-runtime.js";
import { bootstrapOrg } from "../helpers/harness.js";
import type { SqlDatabase } from "../../src/db.js";
import { connect } from "../../src/db.js";
import { InProcessEventBus } from "../../src/event-bus.js";
import { MessageLayer } from "../../src/service.js";
import type { MessagePart, Principal } from "../../src/types.js";
import { attachWebSocketServer } from "../../src/ws.js";

const LAW = "ml-websocket-delivery";

/** What waits: the replay before it is read, the replay's answer, or every answer. */
type Held = "replay" | "replay answer" | "all answers";

type Start = "start" | "previous" | "latest" | "next";

type Op =
  | { readonly op: "append"; readonly mention: boolean }
  | { readonly op: "edit"; readonly mention: boolean }
  | { readonly op: "retry" }
  /** Redacts the latest message that isn't. */
  | { readonly op: "redact" }
  /** From `next`, the client already knows of a message that isn't there yet. */
  | { readonly op: "subscribe"; readonly from: Start }
  | { readonly op: "unsubscribe" }
  | { readonly op: "lose access" }
  | { readonly op: "hold"; readonly what: Held }
  | { readonly op: "release"; readonly first: "oldest" | "newest" };

type History = {
  readonly ops: readonly Op[];
  /** Whether the client closes the connection while answers are still held back. */
  readonly hangsUp: boolean;
};

const appendArb = record({ op: constant("append" as const), mention: boolean() });

const historyArb: Arbitrary<History> = record({
  ops: array(
    oneof(
      appendArb,
      appendArb,
      appendArb,
      record({ op: constant("edit" as const), mention: boolean() }),
      record({ op: constant("retry" as const) }),
      record({ op: constant("redact" as const) }),
      record({
        op: constant("subscribe" as const),
        from: constantFrom<Start[]>("start", "previous", "latest", "next"),
      }),
      record({ op: constant("unsubscribe" as const) }),
      record({ op: constant("lose access" as const) }),
      record({
        op: constant("hold" as const),
        what: constantFrom<Held[]>("replay", "replay answer", "all answers"),
      }),
      record({
        op: constant("release" as const),
        first: constantFrom<("oldest" | "newest")[]>("oldest", "newest"),
      }),
    ),
    { minLength: 3, maxLength: 16 },
  ),
  hangsUp: boolean(),
});

/** `seq` is null for a change of the channel's members. */
type Committed = { readonly name: string; readonly seq: number | null };

/** The frames the client gets in order. It may get the first few of the `optional` ones. */
type Expected = string | { readonly optional: readonly string[] };

type Model = {
  readonly frames: readonly Expected[];
  /** Answers to a second subscribe. They depend on nothing else, so their position is free. */
  readonly refused: number;
  /** Whether the client's subscription waits for an answer that is held back. */
  readonly isWaiting: boolean;
};

type Subscription = {
  /** The last `seq` the client has, or will have after the replay. */
  fromSeq: number;
  /** What the client gets once the replay is answered, or null when it was. */
  replay: readonly string[] | "unread" | null;
  /** Whether the server knows that the client may read the stream. It listens from then on. */
  isListening: boolean;
  /** Events that wait for an answer. The client may read those from before it lost access. */
  waiting: (Committed & { readonly readable: boolean })[];
};

/** The server handles a subscribe or unsubscribe once the subscribe before it is answered. */
type Request = { readonly fromSeq: number } | "unsubscribe";

const createModel = () => {
  const committed: Committed[] = [];
  const frames: Expected[] = [];
  const requests: Request[] = [];
  let subscription: Subscription | null = null;
  let held: Held | null = null;
  let access = true;
  let refused = 0;

  const lastSeq = () => Math.max(0, ...committed.map(({ seq }) => seq ?? 0));

  /** Events without a `seq` are never replayed, and never known to the client already. */
  const after = (fromSeq: number, events: readonly Committed[]) =>
    events.filter(({ seq }) => seq === null || seq > fromSeq).map(({ name }) => name);

  const end = (...last: readonly string[]) => {
    if (subscription !== null) {
      const readable = subscription.waiting.filter((event) => event.readable);

      frames.push({ optional: after(subscription.fromSeq, readable) });
    }

    frames.push(...last);
    subscription = null;
  };

  const readReplay = (current: Subscription) => {
    const numbered = committed.filter(({ seq }) => seq !== null);
    const replayed = after(current.fromSeq, numbered);

    current.fromSeq = Math.max(current.fromSeq, lastSeq());
    current.replay = [...replayed, `subscribed ${current.fromSeq}`];
  };

  const finishReplay = () => {
    if (subscription?.replay === "unread") {
      if (!access) {
        frames.push("denied");
        subscription = null;

        return;
      }

      readReplay(subscription);
    }

    if (Array.isArray(subscription?.replay)) {
      frames.push(...subscription.replay);
      subscription.replay = null;
      subscription.isListening = true;
    }
  };

  const handle = (request: Request) => {
    if (request === "unsubscribe") {
      end("unsubscribed");
    } else if (subscription !== null) {
      refused += 1;
    } else if (access) {
      const isListening = held !== "all answers";

      subscription = { ...request, replay: "unread", isListening, waiting: [] };

      if (held === "replay answer") {
        readReplay(subscription);
      } else if (held === null) {
        finishReplay();
      }
    } else {
      frames.push("denied");
    }
  };

  const handleRequests = () => {
    while (!subscription?.replay) {
      const request = requests.shift();

      if (request === undefined) {
        return;
      }

      handle(request);
    }
  };

  const forward = () => {
    if (subscription === null || subscription.replay !== null || subscription.waiting.length === 0) {
      return;
    }

    if (access) {
      frames.push(...after(subscription.fromSeq, subscription.waiting));
      subscription.waiting = [];
    } else {
      end("denied", "unsubscribed");
    }
  };

  const commit = (...events: readonly Committed[]) => {
    committed.push(...events);

    if (subscription?.isListening) {
      subscription.waiting.push(...events.map((event) => ({ ...event, readable: access })));
    }

    if (held !== "all answers") {
      forward();
    }
  };

  return {
    lastSeq,
    commit,
    request: (request: Request) => {
      requests.push(request);
      handleRequests();
    },
    /** The removal is an event of the channel too, so the client learns of it at once. */
    loseAccess: () => {
      if (access) {
        access = false;
        commit({ name: "member.removed", seq: null });
      }
    },
    hold: (what: Held) => {
      held ??= what;
    },
    release: () => {
      held = null;
      finishReplay();
      handleRequests();
      forward();
    },
    hangUp: () => {
      if (!subscription?.replay) {
        end();
      }
    },
    result: (): Model => ({
      frames,
      refused,
      isWaiting: subscription !== null && (subscription.replay !== null || subscription.waiting.length > 0),
    }),
  };
};

const fromSeqOf = (from: Start, lastSeq: number): number => {
  if (from === "start") {
    return 0;
  }

  if (from === "previous") {
    return Math.max(0, lastSeq - 1);
  }

  return from === "latest" ? lastSeq : lastSeq + 1;
};

// Each surviving append contributes one current mention flag. An edit replaces the top one.
const writeEvents = (
  mentions: boolean[],
  op: Extract<Op, { op: "append" | "edit" }>,
  seq: number,
): Committed[] => {
  const previous = op.op === "edit" ? mentions.pop() : false;

  if (previous === undefined) {
    return [];
  }

  mentions.push(op.mention);

  const type = op.op === "edit" ? "message.edited" : "message.appended";
  const events = [{ name: `${seq} ${type}`, seq }];

  if (op.mention && !previous) {
    events.push({ name: `${seq} mention.recorded`, seq });
  }

  return events;
};

/** `hangsUp` is null for a history that is still going on. */
const modelAfter = (ops: readonly Op[], hangsUp: boolean | null): Model => {
  const model = createModel();
  const mentions: boolean[] = [];
  let access = true;

  for (const op of ops) {
    if (op.op === "append" || op.op === "edit") {
      model.commit(...writeEvents(mentions, op, model.lastSeq() + 1));
    } else if (op.op === "redact") {
      if (mentions.pop() !== undefined) {
        const seq = model.lastSeq() + 1;

        model.commit({ name: `${seq} message.redacted`, seq });
      }
    } else if (op.op === "hold") {
      model.hold(op.what);
    } else if (op.op === "release") {
      model.release();
    } else if (op.op === "lose access") {
      access = false;
      model.loseAccess();
    } else if (access && op.op !== "retry") {
      model.request(
        op.op === "unsubscribe" ? "unsubscribe" : { fromSeq: fromSeqOf(op.from, model.lastSeq()) },
      );
    }
  }

  if (hangsUp === true) {
    model.hangUp();
  } else if (hangsUp === false) {
    model.release();
  }

  return model.result();
};

const modelOf = ({ ops, hangsUp }: History): Model => modelAfter(ops, hangsUp);

const isFrames = (value: unknown): value is readonly string[] => Array.isArray(value);

/** Replay can break ties either way. After subscribed, live events follow publication order. */
const normalizeReplay = (frames: readonly string[]): string[] => {
  const ordered: string[] = [];
  let live = false;

  for (const frame of frames) {
    if (frame.startsWith("subscribed ")) {
      live = true;
    } else if (frame === "unsubscribed") {
      live = false;
    }

    const previous = ordered.at(-1);
    const [seq] = frame.split(" ");

    if (
      !live &&
      previous === `${seq} mention.recorded` &&
      (frame === `${seq} message.appended` || frame === `${seq} message.edited`)
    ) {
      ordered.splice(-1, 1, frame, previous);
    } else {
      ordered.push(frame);
    }
  }

  return ordered;
};

/** Leaves out the optional frames the client didn't get. */
const resolve = (expected: readonly Expected[], received: readonly string[]): string[] => {
  const frames: string[] = [];

  for (const part of expected) {
    if (typeof part === "string") {
      frames.push(part);
    } else {
      const start = frames.length;
      const missing = part.optional.findIndex((frame, index) => received[start + index] !== frame);

      frames.push(...(missing === -1 ? part.optional : part.optional.slice(0, missing)));
    }
  }

  return frames;
};

const check = (_: History, trace: readonly Observation[], model: Model): Verdict => {
  const at = (checkpoint: string) =>
    trace.find((observation) => observation.checkpoint === checkpoint)?.value;

  const frames = at("frames");
  const received = isFrames(frames) ? frames : [];
  const inOrder = normalizeReplay(received.filter((frame) => frame !== "refused"));

  return (
    differs("frames", LAW, inOrder, resolve(model.frames, inOrder)) ??
    differs(
      "refused subscribes",
      LAW,
      received.filter((frame) => frame === "refused").length,
      model.refused,
    ) ??
    differs("listeners of a closed connection", LAW, at("listeners"), 0) ??
    pass
  );
};

const reached = ({ ops, hangsUp }: History): Set<string> => {
  const states = new Set<string>();
  let held: Held | null = null;
  let live = false;
  let subscribing = false;
  let heldEvents = 0;
  let access = true;
  let lastSeq = 0;
  const mentions: boolean[] = [];
  let known = 0;

  for (const op of ops) {
    if (op.op === "hold") {
      held ??= op.what;
    } else if (op.op === "release") {
      if (heldEvents > 1 && op.first === "newest") {
        states.add("the newest of several access checks is answered first");
      }

      live ||= subscribing;
      subscribing = false;
      held = null;
      heldEvents = 0;
    } else if (op.op === "lose access") {
      if (heldEvents > 0) {
        states.add("access is lost while an event waits");
      }

      if (subscribing && access && held === "replay") {
        states.add("access is lost before the replay");
      } else if (subscribing && access && held === "replay answer") {
        states.add("access is lost during a replay");
      }

      access = false;
    } else if (!access) {
      continue;
    } else if (op.op === "subscribe") {
      if (subscribing) {
        states.add("second subscribe during a replay");
      } else if (!live) {
        subscribing = held !== null;
        live = held === null;
        known = fromSeqOf(op.from, lastSeq);

        if (op.from === "previous" && known > 0) {
          states.add("replay from one position behind");
        }
      }
    } else if (op.op === "unsubscribe") {
      if (subscribing) {
        states.add("unsubscribe during a replay");
      }

      if (heldEvents > 0) {
        states.add("unsubscribe while an event waits");
      }

      live = false;
      subscribing = false;
      heldEvents = 0;
    } else if (op.op === "retry") {
      if (lastSeq > 0 && live) {
        states.add("retry while subscribed");
      }
    } else if (op.op === "append" || mentions.length > 0) {
      if (op.op === "edit") {
        if (live && op.mention && mentions.at(-1) === true) {
          states.add("live edit keeps a mention");
        }

        mentions[mentions.length - 1] = op.mention;
      }

      const action = { append: "message", edit: "edit", redact: "redaction" }[op.op];

      if (subscribing && held === "replay answer") {
        states.add(`${action} during a replay`);
      } else if (subscribing && held === "replay") {
        states.add(`${action} before the replay`);
      }

      heldEvents += live && held === "all answers" ? 1 : 0;
      lastSeq += 1;

      if (op.op === "append") {
        mentions.push(op.mention);
      } else if (op.op === "redact") {
        mentions.pop();
      }

      if (live && op.op === "append" && lastSeq === known) {
        states.add("a message the client already knows");
      }
    }
  }

  if (hangsUp && subscribing) {
    states.add(held === "all answers" ? "connection closed during stream lookup" : "connection closed during a replay");
  }

  return states;
};

/** Passes everything on, unless it is told to hold it back. */
const createGate = (db: SqlDatabase) => {
  let holding: Held | null = null;
  const waiting: (() => void)[] = [];

  const waitWhile = async (isHeld: boolean) => {
    if (isHeld) {
      await new Promise<void>((resolve) => {
        waiting.push(resolve);
      });
    }
  };

  const isAnswerHeld = (isReplay: boolean) =>
    holding === "all answers" || (holding === "replay answer" && isReplay);

  const readsEvents = (sql: string) => /FROM events\b/u.test(sql);

  const slow: SqlDatabase = {
    adapter: db.adapter,
    tx: async (fn) => db.tx(fn),
    query: async (sql, params) => {
      await waitWhile(holding === "replay" && readsEvents(sql));

      const answer = await db.query(sql, params);

      await waitWhile(isAnswerHeld(readsEvents(sql)));

      return answer;
    },
    /** The replay is the only transaction. Holding an open one would hold up the writer as well. */
    acquireTxClient: async () => {
      await waitWhile(holding === "replay");

      const { client, release } = await db.acquireTxClient();
      let isReplay = false;

      return {
        client: {
          query: async (sql, params) => {
            isReplay ||= readsEvents(sql);

            return client.query(sql, params);
          },
        },
        release: async (discard) => {
          await release(discard);
          await waitWhile(isAnswerHeld(isReplay));
        },
      };
    },
  };

  return {
    slow,
    isHoldingBack: () => waiting.length > 0,
    hold: (what: Held) => {
      holding ??= what;
    },
    release: async (first: "oldest" | "newest", settle: () => Promise<void>) => {
      holding = null;

      while (waiting.length > 0) {
        (first === "oldest" ? waiting.shift() : waiting.pop())?.();
        await settle();
      }
    },
  };
};

const startWorld = async () => connect(`memory://ws-oracle-${Math.random()}`);

let database: ReturnType<typeof startWorld> | undefined;

afterAll(async () => {
  await (await database)?.close?.();
});

type ServerFrame = {
  readonly type: string;
  readonly error?: string;
  readonly code?: string;
  readonly lastSeq?: number;
  readonly streamId?: string;
  readonly event?: {
    readonly type: string;
    readonly streamSeq: number | null;
  };
};

const drive = async (
  { ops, hangsUp }: History,
  observe: (checkpoint: string, value: unknown) => void,
): Promise<void> => {
  database ??= startWorld();

  const db = await database;
  const bus = new InProcessEventBus();
  const writer = new MessageLayer(db, { bus });
  const gate = createGate(db);
  const reading = new MessageLayer(gate.slow, { bus });
  const http = createServer();
  const sockets = attachWebSocketServer(http, reading, bus, { logger: () => {} });
  const orgId = await writer.createOrg("Delivery");

  const principal = async (name: string, scopes: string[]): Promise<Principal> => ({
    actorId: await writer.createActor(orgId, "human", name),
    orgId,
    scopes,
    provider: "oracle",
  });

  const admin = await principal("admin", ["channel:create", "message:append"]);
  const reader = await principal("reader", []);
  const channel = await writer.createChannel(admin, "private", "private");

  await writer.addChannelMember(admin, channel, reader.actorId);
  await new Promise<void>((resolve) => {
    http.listen(0, "127.0.0.1", resolve);
  });

  const { port } = http.address() as AddressInfo;

  const client = new WebSocket(`ws://127.0.0.1:${port}/v1/ws`, {
    headers: { "x-principal": JSON.stringify(reader) },
  });

  const frames: string[] = [];
  const pongs: (() => void)[] = [];

  const read = ({ type, event, error, code, lastSeq, streamId }: ServerFrame): string | null => {
    if (type === "event" && event !== undefined) {
      return `${event.streamSeq} ${event.type}`;
    }

    if (type === "subscribed") {
      return streamId === channel ? `subscribed ${lastSeq}` : `subscribed to ${streamId}`;
    }

    if (type === "error") {
      if (error === "already subscribed") {
        return "refused";
      }

      return code === "PERMISSION_DENIED" ? "denied" : `error: ${error}`;
    }

    if (type === "unsubscribed") {
      return streamId === channel ? "unsubscribed" : `unsubscribed from ${streamId}`;
    }

    return null;
  };

  client.on("message", (raw: Buffer) => {
    const frame: ServerFrame = JSON.parse(raw.toString());

    if (frame.type === "pong") {
      pongs.shift()?.();

      return;
    }

    const known = read(frame);

    if (known !== null) {
      frames.push(known);
    }
  });

  await new Promise<void>((resolve, reject) => {
    client.once("open", resolve);
    client.once("error", reject);
  });

  const send = (frame: object) => {
    client.send(JSON.stringify(frame));
  };

  /** The database and the server answer in order, so a round of both flushes what came before. */
  const round = async () => {
    await db.query("SELECT 1");
    await setImmediate();

    if (client.readyState === client.OPEN) {
      await new Promise<void>((resolve) => {
        pongs.push(resolve);
        send({ type: "ping" });
      });
    }
  };

  /** Waits until several rounds bring nothing new. An access check takes a few queries. */
  const settle = async (): Promise<void> => {
    let quiet = 0;

    while (quiet < 8) {
      const before = frames.length;

      await round();
      quiet = frames.length === before ? quiet + 1 : 0;
    }
  };

  /** Waits for what the model expects first, so that a slow server doesn't look like a quiet one. */
  const settleAfter = async (done: readonly Op[]): Promise<void> => {
    const { frames: expected, refused, isWaiting } = modelAfter(done, null);
    const count = expected.filter((frame) => typeof frame === "string").length + refused;
    const isMissing = () => frames.length < count || (isWaiting && !gate.isHoldingBack());

    for (let rounds = 0; rounds < 200 && isMissing(); rounds += 1) {
      await round();
    }

    if (isWaiting && !gate.isHoldingBack()) {
      throw new Error("the server doesn't wait for what is held back");
    }

    await settle();
  };

  let access = true;
  let lastSeq = 0;
  const unredacted: string[] = [];

  const parts = (index: number, mention: boolean): MessagePart[] => {
    const text: MessagePart = { type: "text", payload: { text: `version ${index}` } };

    return mention ? [text, { type: "mention", payload: { actorId: admin.actorId } }] : [text];
  };

  const post = async (index: number, mention: boolean) =>
    writer.appendMessage(admin, {
      streamId: channel,
      streamType: "channel",
      parts: parts(index, mention),
      idempotencyKey: String(index),
    });

  let retry: (() => ReturnType<typeof post>) | undefined = undefined;

  try {
    for (const [index, op] of ops.entries()) {
      if (op.op === "hold") {
        gate.hold(op.what);
      } else if (op.op === "release") {
        await gate.release(op.first, settle);
      } else if (op.op === "lose access" && access) {
        access = false;
        await writer.removeChannelMember(admin, channel, reader.actorId);
      } else if (op.op === "append") {
        const appended = await post(index, op.mention);

        retry = async () => post(index, op.mention);
        lastSeq += 1;
        unredacted.push(appended.messageId);
      } else if (op.op === "retry") {
        await retry?.();
      } else if (op.op === "edit") {
        const target = unredacted.at(-1);

        if (target !== undefined) {
          await writer.editMessage(admin, target, parts(index, op.mention));
          lastSeq += 1;
        }
      } else if (op.op === "redact") {
        const target = unredacted.pop();

        if (target !== undefined) {
          lastSeq += 1;
          await writer.redactMessage(admin, target);
        }
      } else if (op.op === "subscribe" && access) {
        send({
          type: "subscribe",
          streamId: channel,
          streamType: "channel",
          fromSeq: fromSeqOf(op.from, lastSeq),
        });
      } else if (op.op === "unsubscribe" && access) {
        send({ type: "unsubscribe", streamId: channel });
      }

      await settleAfter(ops.slice(0, index + 1));
    }

    if (!hangsUp) {
      await gate.release("oldest", settle);
      await settle();
    }

    client.close();
    await Promise.all(
      [...sockets.wss.clients].map(
        async (socket) =>
          new Promise<void>((resolve) => {
            socket.once("close", () => {
              resolve();
            });
          }),
      ),
    );
    await gate.release("oldest", settle);
    await settle();
    observe("frames", frames);
    observe("listeners", bus.listenerCount());
  } finally {
    client.terminate();
    await sockets.close();
    await reading.dispose();
    await writer.dispose();
    await new Promise<void>((resolve) => {
      http.close(() => {
        resolve();
      });
    });
  }
};

const append: Op = { op: "append", mention: false };
const mention: Op = { op: "append", mention: true };
const subscribe: Op = { op: "subscribe", from: "start" };
const holdReplay: Op = { op: "hold", what: "replay" };
const holdAnswer: Op = { op: "hold", what: "replay answer" };
const holdAll: Op = { op: "hold", what: "all answers" };
const release: Op = { op: "release", first: "oldest" };

const history = (...ops: readonly Op[]): History => ({ ops, hangsUp: false });

const addMention: Op = { op: "edit", mention: true };
const retry: Op = { op: "retry" };

const constructed = [
  {
    name: "an edit before replay and another while the next replay waits",
    enters: ["edit before the replay", "edit during a replay"],
    build: (): History =>
      history(append, holdReplay, subscribe, { op: "edit", mention: false }, release, { op: "unsubscribe" },
        holdAnswer, { op: "subscribe", from: "latest" }, { op: "edit", mention: false }, release, { op: "redact" }),
  },
  {
    name: "edits add, keep, remove and restore a mention across replay and live delivery",
    enters: ["edit during a replay", "live edit keeps a mention", "retry while subscribed"],
    build: (): History =>
      history(
        append, holdAnswer, subscribe, addMention, retry, release, addMention,
        { op: "edit", mention: false }, addMention, { op: "redact" }, retry, mention,
      ),
  },
  {
    name: "resume after the append but before the edit",
    enters: ["replay from one position behind"],
    build: (): History =>
      history(
        subscribe, append, { op: "unsubscribe" }, addMention,
        { op: "subscribe", from: "previous" }, retry, append,
      ),
  },
  {
    name: "a message and a redaction commit before the replay is read",
    enters: ["message before the replay", "redaction before the replay"],
    build: (): History =>
      history(append, holdReplay, subscribe, { op: "redact" }, mention, release, append),
  },
  {
    name: "a message and a redaction commit during the replay",
    enters: ["message during a replay", "redaction during a replay"],
    build: (): History =>
      history(append, holdAnswer, subscribe, mention, { op: "redact" }, append, release),
  },
  {
    name: "the answers for three live messages come back in reverse",
    enters: ["the newest of several access checks is answered first"],
    build: (): History =>
      history(subscribe, holdAll, append, mention, { op: "redact" }, append, {
        op: "release",
        first: "newest",
      }),
  },
  {
    name: "a second subscribe during the replay",
    enters: ["second subscribe during a replay"],
    build: (): History => history(append, holdAnswer, subscribe, subscribe, release, mention),
  },
  {
    name: "an unsubscribe during the replay",
    enters: ["unsubscribe during a replay"],
    build: (): History =>
      history(append, holdAnswer, subscribe, { op: "unsubscribe" }, release, append),
  },
  {
    name: "access is lost after an unsubscribe that waits for the replay",
    enters: ["unsubscribe during a replay"],
    build: (): History =>
      history(holdAnswer, subscribe, { op: "unsubscribe" }, { op: "lose access" }, release),
  },
  {
    name: "an unsubscribe while an event waits for its check",
    enters: ["unsubscribe while an event waits"],
    build: (): History =>
      history(subscribe, holdAll, append, { op: "unsubscribe" }, release, append),
  },
  {
    name: "access is lost while an event waits for its check",
    enters: ["access is lost while an event waits"],
    build: (): History =>
      history(subscribe, append, holdAll, append, { op: "lose access" }, append, release),
  },
  {
    name: "access is lost during the replay",
    enters: ["access is lost during a replay"],
    build: (): History =>
      history(append, holdAnswer, subscribe, { op: "lose access" }, append, release),
  },
  {
    name: "access is lost before the replay is read",
    enters: ["access is lost before the replay"],
    build: (): History =>
      history(append, holdReplay, subscribe, { op: "lose access" }, append, release),
  },
  {
    name: "a subscriber that knows the next message",
    enters: ["a message the client already knows"],
    build: (): History => history(append, { op: "subscribe", from: "next" }, mention, append),
  },
  {
    name: "a connection that closes during stream lookup",
    enters: ["connection closed during stream lookup"],
    build: (): History => ({ ops: [append, holdAll, subscribe], hangsUp: true }),
  },
  {
    name: "a connection that closes during the replay",
    enters: ["connection closed during a replay"],
    build: (): History => ({ ops: [append, holdAnswer, subscribe], hangsUp: true }),
  },
];

const corrupt =
  (checkpoint: string, change: (value: unknown) => unknown) =>
  (trace: readonly Observation[]): Observation[] =>
    trace.map((observation) =>
      observation.checkpoint === checkpoint
        ? { ...observation, value: change(observation.value) }
        : observation,
    );

const changeFrames = (change: (frames: readonly string[]) => readonly string[]) =>
  corrupt("frames", (value) => (isFrames(value) ? change(value) : value));

oracleProperty({
  id: LAW,
  law: {
    statement:
      "A subscriber gets every event of the stream after `fromSeq` once and in the order it was committed, and nothing after it has unsubscribed or lost access.",
    authority: "docs/spec/events.md (Subscription semantics), website/docs/reference/websocket.mdx",
    limits:
      "One stream, one connection and one server process. Writes that don't overlap, replays of up to 200 events, and access that isn't given back.",
  },
  owns: ["src/ws.ts"],
  histories: {
    arbitrary: historyArb,
    runs: 40,
    fixedSeeds: [7, 2026],
    states: constructed.flatMap(({ enters }) => enters),
    constructed,
    bases: 1,
  },
  model: modelOf,
  reached,
  driver: drive,
  check,
  calibrations: [
    {
      name: "rejects a mention delivered before the live edit that added it during replay",
      law: LAW,
      history: { constructed: "edits add, keep, remove and restore a mention across replay and live delivery" },
      corrupt: changeFrames((frames) => frames.map((frame) => {
        if (frame === "2 message.edited") {
          return "2 mention.recorded";
        }

        return frame === "2 mention.recorded" ? "2 message.edited" : frame;
      })),
    },
    {
      name: "rejects a missing live edit after resubscription",
      law: LAW,
      history: { constructed: "an edit before replay and another while the next replay waits" },
      corrupt: changeFrames((frames) => frames.filter((frame) => frame !== "3 message.edited")),
    },
    {
      name: "rejects a missing mention at the resumed edit",
      law: LAW,
      history: { constructed: "resume after the append but before the edit" },
      corrupt: changeFrames((frames) => frames.filter((frame) => frame !== "2 mention.recorded")),
    },
    {
      name: "rejects new delivery of a retried append",
      law: LAW,
      history: { constructed: "resume after the append but before the edit" },
      corrupt: changeFrames((frames) => [...frames, "1 message.appended"]),
    },
    {
      name: "rejects an event that the replay had already",
      law: LAW,
      history: { constructed: "a message and a redaction commit before the replay is read" },
      corrupt: changeFrames((frames) =>
        frames.flatMap((frame) =>
          frame === "subscribed 3" ? [frame, "3 message.appended"] : [frame],
        ),
      ),
    },
    {
      name: "rejects a lost event",
      law: LAW,
      history: { constructed: "a second subscribe during the replay" },
      corrupt: changeFrames((frames) => frames.filter((frame) => frame !== "2 mention.recorded")),
    },
    {
      name: "rejects events out of order",
      law: LAW,
      history: { constructed: "the answers for three live messages come back in reverse" },
      corrupt: changeFrames((frames) => frames.toReversed()),
    },
    {
      name: "rejects a redaction that was lost during the replay",
      law: LAW,
      history: { constructed: "a message and a redaction commit during the replay" },
      corrupt: changeFrames((frames) => frames.filter((frame) => frame !== "3 message.redacted")),
    },
    {
      name: "rejects a redaction out of order",
      law: LAW,
      history: { constructed: "the answers for three live messages come back in reverse" },
      corrupt: changeFrames((frames) => [
        ...frames.filter((frame) => frame !== "3 message.redacted"),
        "3 message.redacted",
      ]),
    },
    {
      name: "rejects an event after the unsubscribe",
      law: LAW,
      history: { constructed: "an unsubscribe while an event waits for its check" },
      corrupt: changeFrames((frames) => [...frames, "2 message.appended"]),
    },
    {
      name: "rejects an unsubscribe without an answer",
      law: LAW,
      history: { constructed: "an unsubscribe during the replay" },
      corrupt: changeFrames((frames) => frames.filter((frame) => frame !== "unsubscribed")),
    },
    {
      name: "rejects an unsubscribe with two answers",
      law: LAW,
      history: { constructed: "an unsubscribe during the replay" },
      corrupt: changeFrames((frames) => [...frames, "unsubscribed"]),
    },
    {
      name: "rejects a message from after the loss of access",
      law: LAW,
      history: { constructed: "access is lost while an event waits for its check" },
      corrupt: changeFrames((frames) =>
        frames.flatMap((frame) => (frame === "denied" ? ["3 message.appended", frame] : [frame])),
      ),
    },
    {
      name: "rejects a listener that outlives its connection",
      law: LAW,
      history: { constructed: "a connection that closes during the replay" },
      corrupt: corrupt("listeners", () => 1),
    },
  ],
});

const checkSdkCatchup = async () => {
  const server = await startServer({ port: 0, config: { ...defaultServerConfig({}), plugins: [] } });
  const gate = createGate(server.db);
  const reading = new MessageLayer(gate.slow, { bus: server.bus });
  const sockets = attachWebSocketServer(server.httpServer, reading, server.bus);

  try {
    const { admin } = await bootstrapOrg(server.service);
    const client = new MessageLayerClient({ baseUrl: server.address, principal: admin });
    const { channelId } = await client.createChannel("catchup", "private");

    const post = async (idempotencyKey: string, mentionCount = 0) =>
      client.appendMessage({
        streamId: channelId,
        streamType: "channel",
        idempotencyKey,
        parts: [
          { type: "text", payload: { text: idempotencyKey } },
          ...Array.from({ length: mentionCount }, () => ({
            type: "mention" as const,
            payload: { actorId: admin.actorId },
          })),
        ],
      });

    await post("first", 198);
    await post("boundary", 1);
    await post("second page");

    const first = await client.listStreamEvents(channelId);

    expect(first).toHaveLength(201);
    expect(first.map(({ streamSeq }) => streamSeq)).toStrictEqual([...Array.from({ length: 199 }, () => 1), 2, 2]);

    const appends = first.flatMap(({ type, streamSeq }) => type === "message.appended" ? [streamSeq] : []);

    const mentions = first.flatMap(({ type, payload, streamSeq }) =>
      type === "mention.recorded" ? [JSON.stringify([streamSeq, payload.partIndex])] : [],
    );

    expect(appends).toStrictEqual([1, 2]);
    expect(new Set(mentions)).toStrictEqual(new Set([
      ...Array.from({ length: 198 }, (_, i) => JSON.stringify([1, i + 1])),
      JSON.stringify([2, 1]),
    ]));

    const second = await client.listStreamEvents(channelId, { fromSeq: first.at(-1)?.streamSeq ?? 0 });

    expect(second.map(({ streamSeq }) => streamSeq)).toStrictEqual([3]);

    await post("between transports");

    gate.hold("replay answer");
    const received: string[] = [];
    const errors: Error[] = [];

    const socket = client.subscribe(channelId, {
      fromSeq: second.at(-1)?.streamSeq ?? 0,
      onEvent: ({ type, streamSeq }) => {
        received.push(`${streamSeq} ${type}`);
      },
      onError: (error) => {
        errors.push(error);
      },
    });

    try {
      await expect.poll(gate.isHoldingBack).toBe(true);

      await post("while replay waits", 1);
      await gate.release("oldest", setImmediate);
      await post("live");

      await expect.poll(() => received.at(-1)).toBe("6 message.appended");
      expect(errors).toStrictEqual([]);

      return received;
    } finally {
      socket.close();
      await gate.release("oldest", setImmediate);
    }
  } finally {
    await sockets.close();
    await reading.dispose();
    await server.close();
  }
};

describe("SDK catch-up", () => {
  it("resumes after a shared position across HTTP pages and a live write during WS replay", async () => {
    const frames = await checkSdkCatchup();

    expect(frames).toStrictEqual([
      "4 message.appended",
      "5 message.appended",
      "5 mention.recorded",
      "6 message.appended",
    ]);
  });
});
