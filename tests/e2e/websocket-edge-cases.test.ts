import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { expect, test } from "vitest";
import { WebSocket } from "ws";
import type { SqlDatabase } from "../../src/db.js";
import { connect } from "../../src/db.js";
import type { EventBus } from "../../src/event-bus.js";
import { InProcessEventBus } from "../../src/event-bus.js";
import { MessageLayer } from "../../src/service.js";
import type { Principal } from "../../src/types.js";
import { attachWebSocketServer } from "../../src/ws.js";

const MENTIONS = 205;

type Frame = {
  readonly type: string;
  readonly error?: string;
  readonly event?: {
    readonly type: string;
    readonly streamSeq: number;
    readonly payload: { readonly partIndex?: number };
  };
};

const createWorld = async (name: string) => {
  const db = await connect(`memory://${name}`);
  const bus = new InProcessEventBus();
  const writer = new MessageLayer(db, { bus });
  const orgId = await writer.createOrg("Acme");

  const admin: Principal = {
    actorId: await writer.createActor(orgId, "human", "admin"),
    orgId,
    scopes: ["channel:create", "message:append"],
    provider: "test",
  };

  const channel = await writer.createChannel(admin, "general", "public");

  const append = async (idempotencyKey: string, mentions: number) =>
    writer.appendMessage(admin, {
      streamId: channel,
      streamType: "channel",
      parts: [
        { type: "text", payload: { text: "hi" } },
        ...Array.from({ length: mentions }, () => ({
          type: "mention" as const,
          payload: { actorId: admin.actorId },
        })),
      ],
      idempotencyKey,
    });

  return { db, bus, writer, admin, append, channel };
};

/** Connects a client, sends its frames, and hands it every frame until it is done. */
const converse = async (
  { db, bus, principal }: { db: SqlDatabase; bus: EventBus; principal: Principal },
  frames: readonly object[],
  onFrame: (frame: Frame, done: () => void) => Promise<void> | void,
): Promise<void> => {
  const http = createServer();
  const service = new MessageLayer(db, { bus });
  const sockets = attachWebSocketServer(http, service, bus, { logger: () => {} });

  await new Promise<void>((resolve) => {
    http.listen(0, "127.0.0.1", resolve);
  });

  const { port } = http.address() as AddressInfo;

  const client = new WebSocket(`ws://127.0.0.1:${port}/v1/ws`, {
    headers: { "x-principal": JSON.stringify(principal) },
  });

  try {
    await new Promise<void>((resolve, reject) => {
      client.once("error", reject);
      client.once("open", () => {
        for (const frame of frames) {
          client.send(JSON.stringify(frame));
        }
      });
      client.on("message", (raw: Buffer) => {
        Promise.resolve(onFrame(JSON.parse(raw.toString()), resolve)).catch(reject);
      });
    });
  } finally {
    client.terminate();
    await sockets.close();
    http.close();
  }
};

test("a message with more events than a replay page arrives whole and once", async () => {
  const { db, bus, admin, append, channel } = await createWorld("ws-replay-limit");

  // The message commits after the server listens to the channel and before it reads the replay.
  const slow: SqlDatabase = {
    adapter: db.adapter,
    tx: async (fn) => db.tx(fn),
    query: async (sql, params) => db.query(sql, params),
    acquireTxClient: async () => {
      await append("everyone", MENTIONS);

      return db.acquireTxClient();
    },
  };

  const received: string[] = [];
  let replayed = 0;

  await converse(
    { db: slow, bus, principal: admin },
    [{ type: "subscribe", streamId: channel, streamType: "channel" }],
    async ({ type, event }, done) => {
      if (type === "subscribed") {
        replayed = received.length;
        await append("the end", 0);
      } else if (event?.streamSeq === 2) {
        done();
      } else if (event !== undefined) {
        received.push(`${event.type} ${event.payload.partIndex ?? ""}`);
      }
    },
  );

  await db.close?.();

  expect(replayed).toBe(MENTIONS + 1);
  expect(received).toHaveLength(MENTIONS + 1);
  expect(new Set(received).size).toBe(MENTIONS + 1);
});

test("what happened while the client had no access stays out, even if it is back by now", async () => {
  const { db, bus, writer, admin } = await createWorld("ws-access-gap");
  const channel = await writer.createChannel(admin, "board", "private");

  const reader: Principal = {
    actorId: await writer.createActor(admin.orgId, "human", "reader"),
    orgId: admin.orgId,
    scopes: [],
    provider: "test",
  };

  const append = async (idempotencyKey: string) => {
    const appended = await writer.appendMessage(admin, {
      streamId: channel,
      streamType: "channel",
      parts: [{ type: "text", payload: { text: "hi" } }],
      idempotencyKey,
    });

    if (!("messageId" in appended)) {
      throw new Error("the append was denied");
    }

    return appended.messageId;
  };

  await writer.addChannelMember(admin, channel, reader.actorId);

  let release: (() => void) | undefined;
  let holdsNext = false;

  const slow: SqlDatabase = {
    adapter: db.adapter,
    tx: async (fn) => db.tx(fn),
    acquireTxClient: async () => db.acquireTxClient(),
    query: async (sql, params) => {
      const answer = await db.query(sql, params);

      if (holdsNext) {
        holdsNext = false;
        await new Promise<void>((resolve) => {
          release = resolve;
        });
      }

      return answer;
    },
  };

  let detached = 0;

  const counting: EventBus = {
    publish: (event) => {
      bus.publish(event);
    },
    subscribe: (listener, filter) => {
      const detach = bus.subscribe(listener, filter);

      return () => {
        detached += 1;
        detach();
      };
    },
  };

  const received: string[] = [];

  await converse(
    { db: slow, bus: counting, principal: reader },
    [{ type: "subscribe", streamId: channel, streamType: "channel" }],
    async (frame, done) => {
      received.push(frame.event?.type ?? frame.type);

      if (frame.type === "subscribed") {
        holdsNext = true;

        const messageId = await append("held");

        await writer.removeChannelMember(admin, channel, reader.actorId);
        await writer.redactMessage(admin, messageId, "not for the reader");
        await writer.addChannelMember(admin, channel, reader.actorId);
        await append("back");
        await expect.poll(() => bus.listenerCount()).toBe(0);
        release?.();
      } else if (frame.type === "unsubscribed" || received.length > 6) {
        done();
      }
    },
  );

  await db.close?.();

  expect(received).toEqual(["welcome", "subscribed", "message.appended", "error", "unsubscribed"]);
  expect(detached).toBe(1);
});

test("a subscribe with a value that can't be stored says what is wrong with it", async () => {
  const { db, bus, admin, channel } = await createWorld("ws-unstorable");
  const received: string[] = [];

  await converse(
    { db, bus, principal: admin },
    [
      { type: "subscribe", streamId: channel, fromSeq: 2_147_483_648 },
      { type: "subscribe", streamId: `${channel}\u0000` },
    ],
    (frame, done) => {
      received.push(frame.error ?? frame.type);

      if (received.length === 3) {
        done();
      }
    },
  );

  await db.close?.();

  expect(received.toSorted()).toEqual([
    "fromSeq must be an integer up to 2147483647",
    "text contains a character that can't be stored, such as U+0000",
    "welcome",
  ]);
});

test("a stream works again after the bus refused a listener", async () => {
  const { db, bus, admin, channel } = await createWorld("ws-busy-bus");
  let isBusy = true;

  const busyOnce: EventBus = {
    publish: (event) => {
      bus.publish(event);
    },
    subscribe: (listener, filter) => {
      if (isBusy) {
        isBusy = false;
        throw new Error("too many listeners");
      }

      return bus.subscribe(listener, filter);
    },
  };

  const subscribe = { type: "subscribe", streamId: channel, streamType: "channel" };
  const received: string[] = [];

  await converse({ db, bus: busyOnce, principal: admin }, [subscribe, subscribe], (frame, done) => {
    received.push(frame.error ?? frame.type);

    if (frame.type === "subscribed") {
      done();
    }
  });

  await db.close?.();

  expect(received).toEqual(["welcome", "internal error", "subscribed"]);
});

test("a client that hangs up while its access is checked leaves no listener", async () => {
  const { db, bus, admin } = await createWorld("ws-hang-up");
  const { promise: held, resolve: release } = Promise.withResolvers<void>();
  const { promise: checking, resolve: reached } = Promise.withResolvers<void>();

  const slow: SqlDatabase = {
    adapter: db.adapter,
    tx: async (fn) => db.tx(fn),
    acquireTxClient: async () => db.acquireTxClient(),
    query: async (sql, params) => {
      reached();
      await held;

      return db.query(sql, params);
    },
  };

  await converse(
    { db: slow, bus, principal: admin },
    [{ type: "subscribe", streamId: null }],
    async (_, done) => {
      await checking;
      done();
    },
  );

  release();
  // Two trips to the database, so the check that was held is over.
  await db.query("SELECT 1");
  await db.query("SELECT 1");

  expect(bus.listenerCount()).toBe(0);
  await db.close?.();
});
