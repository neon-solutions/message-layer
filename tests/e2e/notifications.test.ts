import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { once } from "node:events";
import { afterAll, beforeAll, beforeEach, describe, expect, onTestFinished, test } from "vitest";
import { WebSocket } from "ws";
import { webhookPlugin } from "../../src/plugins/webhooks.js";
import { websocketPlugin } from "../../src/plugins/websocket.js";
import { MessageLayerClient } from "../../src/sdk/index.js";
import type { SubscribeAllOptions, WebSocketEvent } from "../../src/sdk/index.js";
import { startServer } from "../../src/server-runtime.js";
import type { RunningServer } from "../../src/server-runtime.js";
import type { MessagePart, Principal } from "../../src/types.js";

let server: RunningServer;
let orgId: string;
let admin: Principal;
let agent: Principal;
let asAdmin: MessageLayerClient;
let asAgent: MessageLayerClient;

let keys = 0;

const clientOf = (principal: Principal) =>
  new MessageLayerClient({ baseUrl: server.address, principal });

const post = async (streamId: string, text: string, mentions: readonly Principal[] = []) => {
  keys += 1;

  const { streamType } = await server.service.describeStream(admin, streamId);

  return asAdmin.appendMessage({
    streamId,
    streamType,
    parts: [
      { type: "text", payload: { text } },
      ...mentions.map(({ actorId }): MessagePart => ({ type: "mention", payload: { actorId } })),
    ],
    idempotencyKey: `key-${keys}`,
  });
};

const request = async (method: string, path: string, body?: unknown, principal = agent) => {
  const response = await fetch(`${server.address}${path}`, {
    method,
    headers: { "content-type": "application/json", "x-principal": JSON.stringify(principal) },
    body: body === undefined ? undefined : JSON.stringify(body),
  });

  return { status: response.status, body: await response.json() };
};

/** Collects the messages a subscription gets. A test ends it with a message that has to arrive. */
const collect = (open: (options: SubscribeAllOptions) => { close: () => void }) => {
  const events: WebSocketEvent[] = [];
  const errors: string[] = [];

  const handle = open({
    onEvent: (event) => {
      if (event.type === "message.appended") {
        events.push(event);
      }
    },
    onError: (error) => {
      errors.push(error.message);
    },
  });

  onTestFinished(() => {
    handle.close();
  });

  const until = async (messageId: string) => {
    await expect
      .poll(() => events.map((event) => event.payload["messageId"]), { timeout: 5000 })
      .toContain(messageId);

    return events.map((event) => event.payload["messageId"]);
  };

  return { until, errors };
};

type Frame = {
  readonly type: string;
  readonly streamId?: string | null;
  readonly event?: WebSocketEvent;
};

/** The protocol itself, for what the SDK keeps to itself: when a subscription has started. */
const connect = async (principal: Principal) => {
  const frames: Frame[] = [];

  const socket = new WebSocket(`${server.address.replace("http", "ws")}/v1/ws`, {
    headers: { "x-principal": JSON.stringify(principal) },
  });

  onTestFinished(() => {
    socket.close();
  });
  socket.on("message", (data) => {
    frames.push(JSON.parse(String(data)));
  });
  await once(socket, "open");

  const heard = () =>
    frames.flatMap(({ event }) =>
      event?.type === "message.appended" ? [event.payload["messageId"]] : [],
    );

  return {
    heard,
    until: async (messageId: string) => {
      await expect.poll(heard, { timeout: 5000 }).toContain(messageId);

      return heard();
    },
    ask: async (frame: object, answer: object) => {
      const earlier = frames.length;

      socket.send(JSON.stringify(frame));
      await expect
        .poll(() => frames.slice(earlier), { timeout: 5000 })
        .toContainEqual(expect.objectContaining(answer));
    },
  };
};

const idOf = (result: Awaited<ReturnType<typeof post>>): string => {
  if (!("messageId" in result) || result.messageId === undefined) {
    throw new Error("the message was not appended");
  }

  return result.messageId;
};

beforeAll(async () => {
  server = await startServer({
    port: 0,
    logger: () => undefined,
    config: {
      port: 0,
      storage: { adapter: "pglite", path: "memory://" },
      artifacts: { kind: "memory", maxBytes: 1024 },
      plugins: [websocketPlugin(), webhookPlugin({ allowPrivateNetworks: true })],
    },
  });
});

afterAll(async () => {
  await server.close();
});

beforeEach(async () => {
  orgId = await server.service.createOrg("Acme");

  const actor = async (type: "agent" | "human", scopes: string[]): Promise<Principal> => ({
    actorId: await server.service.createActor(orgId, type, type),
    orgId,
    scopes,
    provider: "test",
  });

  admin = await actor("human", [
    "channel:create",
    "channel:admin",
    "thread:create",
    "message:append",
    "notification:admin",
  ]);
  agent = await actor("agent", ["webhook:subscribe"]);
  asAdmin = clientOf(admin);
  asAgent = clientOf(agent);
});

describe("settings over HTTP", () => {
  test("a fire-and-forget channel counts for nobody, until an agent opts in", async () => {
    const { channelId } = await asAdmin.createChannel("deploys", "public", "none");

    await post(channelId, "Deployed");

    await expect(asAgent.getNotificationLevel(channelId)).resolves.toStrictEqual({
      level: "none",
      source: { type: "default", streamId: channelId, actorType: null },
    });
    await expect(asAgent.getUnreadSummary()).resolves.toMatchObject({ totalUnread: 0 });
    await expect(asAgent.getUnreadSummary({ notificationLevel: "all" })).resolves.toMatchObject({
      totalUnread: 1,
    });
    await expect(asAgent.listMessages(channelId)).resolves.toMatchObject([
      { parts: [{ payload: { text: "Deployed" } }] },
    ]);

    await asAgent.setNotificationLevel("all", { streamId: channelId });

    await expect(asAgent.getUnreadSummary()).resolves.toMatchObject({ totalUnread: 1 });
    await expect(asAgent.listNotificationSettings()).resolves.toStrictEqual({
      settings: [{ streamId: channelId, level: "all", updatedAt: expect.any(String) }],
      defaults: [
        {
          streamId: channelId,
          actorType: null,
          level: "none",
          updatedByActorId: admin.actorId,
          updatedAt: expect.any(String),
        },
      ],
    });

    await asAgent.setNotificationLevel(null, { streamId: channelId });

    await expect(asAgent.getUnreadSummary()).resolves.toMatchObject({ totalUnread: 0 });
    await expect(asAgent.listNotificationSettings()).resolves.toMatchObject({ settings: [] });
  });

  test("a thread has its own default, and the lists show it", async () => {
    const { channelId } = await asAdmin.createChannel("general", "public");
    const messageId = idOf(await post(channelId, "Root"));
    const { threadId } = await asAdmin.createThread(channelId, messageId, "public", "mentions");

    await expect(asAgent.getNotificationLevel(threadId)).resolves.toMatchObject({
      level: "mentions",
    });
    await expect(asAgent.listThreads(channelId)).resolves.toMatchObject([
      { id: threadId, notificationLevel: "mentions" },
    ]);
    await expect(asAgent.listChannels()).resolves.toMatchObject([
      { id: channelId, notificationLevel: null },
    ]);
  });

  test("an admin sets the rule for every agent of the org", async () => {
    const { channelId } = await asAdmin.createChannel("general", "public");

    await asAdmin.setDefaultNotificationLevel("mentions", { actorType: "agent" });
    await post(channelId, "Hello");
    await post(channelId, "Look", [agent]);

    await expect(asAgent.getUnreadSummary()).resolves.toMatchObject({ totalUnread: 1 });
    await expect(asAdmin.getUnreadSummary()).resolves.toMatchObject({ totalUnread: 2 });
    await expect(asAgent.setDefaultNotificationLevel("all")).rejects.toMatchObject({ status: 403 });
    await expect(asAgent.queryMessages({ notificationLevel: "mentions" })).resolves.toMatchObject({
      messages: [{ parts: [{ payload: { text: "Look" } }, {}] }],
    });
  });

  test("a replay of what notifies continues past the events it left out", async () => {
    const { channelId } = await asAdmin.createChannel("general", "public", "mentions");

    await post(channelId, "Hello");
    await post(channelId, "Look", [agent]);
    await post(channelId, "Bye");

    const replay = await asAgent.listNotifiedEvents(channelId);

    expect(replay).toMatchObject({ lastSeq: 3, notificationLevel: "mentions" });
    expect(replay.events.map(({ type, streamSeq }) => [type, streamSeq])).toStrictEqual([
      ["message.appended", 2],
      ["mention.recorded", 2],
    ]);
    await expect(
      asAgent.listNotifiedEvents(channelId, { fromSeq: replay.lastSeq }),
    ).resolves.toMatchObject({ events: [], lastSeq: 3 });
    await expect(
      asAgent.listNotifiedEvents(channelId, { fromSeq: 2, notificationLevel: "all" }),
    ).resolves.toMatchObject({ events: [{ streamSeq: 3 }], notificationLevel: "all" });
    await expect(asAgent.listStreamEvents(channelId)).resolves.toHaveLength(4);
  });

  test("refuses what it does not know", async () => {
    const { channelId } = await asAdmin.createChannel("general", "public");

    for (const [method, path, body] of [
      ["PUT", "/v1/notifications/settings", { level: "loud" }],
      ["PUT", "/v1/notifications/settings", {}],
      ["PUT", "/v1/notifications/settings", { level: "all", actorId: admin.actorId }],
      ["PUT", "/v1/notifications/settings", { level: "all", streamId: "" }],
      ["PUT", "/v1/notifications/defaults", { level: "all", actorType: "robot" }],
      ["PUT", "/v1/notifications/defaults", { level: "all", channelId }],
      ["POST", "/v1/channels", { name: "x", notificationLevel: "loud" }],
      ["GET", "/v1/unread?notificationLevel=loud", undefined],
      ["GET", "/v1/messages?notificationLevel=loud", undefined],
      ["GET", `/v1/streams/${channelId}/subscribe?notified=maybe`, undefined],
      ["GET", `/v1/streams/${channelId}/subscribe?notified=true&notificationLevel=loud`, undefined],
      ["GET", `/v1/streams/${channelId}/subscribe?notificationLevel=all`, undefined],
    ] as const) {
      await expect(request(method, path, body, admin), `${method} ${path}`).resolves.toMatchObject({
        status: 400,
        body: { code: "VALIDATION" },
      });
    }

    // From JavaScript, a misspelled scope must not become the whole org.
    const misspelled = { streamId: undefined, streamID: channelId };

    await expect(asAgent.setNotificationLevel("none", misspelled)).rejects.toMatchObject({
      status: 400,
    });
    await expect(asAdmin.setDefaultNotificationLevel("none", misspelled)).rejects.toMatchObject({
      status: 400,
    });

    const { channelId: secret } = await asAdmin.createChannel("secret", "private");

    await expect(
      request("PUT", "/v1/notifications/settings", { level: "all", streamId: secret }),
    ).resolves.toMatchObject({ status: 403 });
    await expect(request("GET", `/v1/streams/${secret}/notifications`)).resolves.toMatchObject({
      status: 403,
    });
    await expect(request("GET", "/v1/streams/missing/notifications")).resolves.toMatchObject({
      status: 404,
    });
    await expect(fetch(`${server.address}/v1/notifications`)).resolves.toMatchObject({
      status: 401,
    });
  });
});

describe("the WebSocket", () => {
  test("one stream sends what the level lets through, or what the subscription asks for", async () => {
    const { channelId } = await asAdmin.createChannel("log", "public", "mentions");
    const plain = idOf(await post(channelId, "Before"));
    const look = idOf(await post(channelId, "Look", [agent]));

    const following = collect((options) => asAgent.subscribe(channelId, options));

    const everything = collect((options) =>
      asAgent.subscribe(channelId, { ...options, notificationLevel: "all" }),
    );

    await following.until(look);
    await everything.until(look);

    const later = idOf(await post(channelId, "After"));
    const again = idOf(await post(channelId, "Look again", [agent]));

    await expect(following.until(again)).resolves.toStrictEqual([look, again]);
    await expect(everything.until(again)).resolves.toStrictEqual([plain, look, later, again]);
  });

  test("a change of the settings holds from the next event", async () => {
    const { channelId } = await asAdmin.createChannel("log", "public", "none");
    const { ask, until } = await connect(agent);

    await ask(
      { type: "subscribe", streamId: channelId },
      { type: "subscribed", streamId: channelId, lastSeq: 0, notificationLevel: "none" },
    );
    await post(channelId, "Unheard");
    await asAgent.setNotificationLevel("all", { streamId: channelId });

    const heard = idOf(await post(channelId, "Heard"));

    await expect(until(heard)).resolves.toStrictEqual([heard]);
  });

  test("every stream at once sends what notifies, from what the actor can read", async () => {
    const [open, log, secret] = await Promise.all([
      asAdmin.createChannel("open", "public"),
      asAdmin.createChannel("log", "public", "none"),
      asAdmin.createChannel("secret", "private"),
    ]);

    const root = idOf(await post(open.channelId, "Root"));
    const { threadId } = await asAdmin.createThread(open.channelId, root, "public");
    const { ask, heard, until } = await connect(agent);

    await ask({ type: "subscribe", streamId: null }, { type: "subscribed", streamId: null });
    await post(secret.channelId, "Hidden");
    await post(log.channelId, "Unheard");

    const inThread = idOf(await post(threadId, "Reply"));

    // A channel that is new, and one the actor may read only now.
    const fresh = await asAdmin.createChannel("fresh", "public");
    const inFresh = idOf(await post(fresh.channelId, "First"));

    await server.service.addChannelMember(admin, secret.channelId, agent.actorId);

    const inSecret = idOf(await post(secret.channelId, "Shown"));

    await expect(until(inSecret)).resolves.toStrictEqual([inThread, inFresh, inSecret]);
    await ask(
      { type: "subscribe", streamId: null },
      { type: "error", error: "already subscribed", streamId: null },
    );
    await ask({ type: "unsubscribe", streamId: null }, { type: "unsubscribed", streamId: null });
    await post(open.channelId, "Too late");
    await ask({ type: "ping" }, { type: "pong" });
    expect(heard()).toHaveLength(3);
  });

  test("the SDK follows every stream, with a level of its own", async () => {
    const { channelId } = await asAdmin.createChannel("log", "public", "none");
    const all = collect((options) =>
      asAgent.subscribeAll({ ...options, notificationLevel: "all" }),
    );
    const own = collect((options) => asAgent.subscribeAll(options));
    const open = await asAdmin.createChannel("open", "public");

    // The sockets open in their own time, so this repeats until both have it.
    const probes: string[] = [];

    await expect
      .poll(
        async () => {
          const messageId = idOf(await post(open.channelId, "Probe"));

          probes.push(messageId);

          return Promise.all([all.until(messageId), own.until(messageId)]);
        },
        { timeout: 10_000 },
      )
      .toHaveLength(2);

    const quiet = idOf(await post(channelId, "Unheard"));
    const loud = idOf(await post(open.channelId, "Heard"));

    await expect(all.until(loud)).resolves.toContain(quiet);
    await expect(own.until(loud)).resolves.not.toContain(quiet);
  });

  test("refuses a position without a stream, and an actor of another org", async () => {
    const { ask } = await connect(agent);

    for (const extra of [{ fromSeq: 0 }, { streamType: "channel" }]) {
      await ask(
        { type: "subscribe", streamId: null, ...extra },
        { type: "error", error: "fromSeq and streamType need a streamId" },
      );
    }

    await ask(
      { type: "subscribe" },
      { type: "error", error: expect.stringContaining("streamId") },
    );
    await ask(
      { type: "subscribe", streamId: null, notificationLevel: "loud" },
      { type: "error", error: expect.stringContaining("notificationLevel") },
    );

    const stranger = await connect({
      ...agent,
      orgId: await server.service.createOrg("Other"),
    });

    await stranger.ask(
      { type: "subscribe", streamId: null },
      { type: "error", code: "PERMISSION_DENIED" },
    );
  });
});

/** A server that keeps `field` of the payload of each event it gets, after the path. */
const receiveWebhooks = async (field: string) => {
  const received: string[] = [];

  const sink = createServer((incoming, response) => {
    let body = "";

    incoming.on("data", (chunk) => {
      body += String(chunk);
    });
    incoming.on("end", () => {
      received.push(`${incoming.url} ${JSON.parse(body).event.payload[field]}`);
      response.end("{}");
    });
  }).listen(0, "127.0.0.1");

  await once(sink, "listening");
  onTestFinished(() => {
    sink.close();
  });

  return { received, address: `http://127.0.0.1:${(sink.address() as AddressInfo).port}` };
};

describe("webhooks", () => {
  test("keep the settings of others private", async () => {
    const { received, address } = await receiveWebhooks("kind");

    await asAgent.createWebhookSubscription({
      endpoint: `${address}/audit`,
      eventTypes: ["audit.logged"],
    });
    await asAdmin.setNotificationLevel("mentions");

    const { channelId } = await asAdmin.createChannel("secret", "private", "none");

    await server.service.deleteChannel(admin, channelId);
    await expect.poll(() => received, { timeout: 5000 }).toContain("/audit channel.deleted");
    expect(received).toStrictEqual(["/audit channel.deleted"]);
  });

  test("follow the settings of their actor, or a level of their own", async () => {
    const { received, address } = await receiveWebhooks("messageId");
    const eventTypes = ["message.appended"];

    await asAgent.createWebhookSubscription({ endpoint: `${address}/settings`, eventTypes });
    await asAgent.createWebhookSubscription({
      endpoint: `${address}/all`,
      eventTypes,
      notificationLevel: "all",
    });

    const { channelId } = await asAdmin.createChannel("log", "public", "none");
    const quiet = idOf(await post(channelId, "Unheard"));

    await asAgent.setNotificationLevel("mentions", { streamId: channelId });

    const look = idOf(await post(channelId, "Look", [agent]));

    await expect
      .poll(() => received.toSorted(), { timeout: 5000 })
      .toStrictEqual([`/all ${quiet}`, `/all ${look}`, `/settings ${look}`].toSorted());

    const subscriptions = await asAgent.listWebhookSubscriptions();

    expect(
      subscriptions.map(({ endpoint, notificationLevel }) => [endpoint, notificationLevel]),
    ).toStrictEqual(
      expect.arrayContaining([
        [`${address}/settings`, null],
        [`${address}/all`, "all"],
      ]),
    );
  });
});
