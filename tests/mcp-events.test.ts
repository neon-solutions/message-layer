import { Client, StreamableHTTPClientTransport } from "@modelcontextprotocol/client";
import { EventsClientExtension, EventsError } from "@modelcontextprotocol/client/ext/events";
import type {
  EventSubscription,
  PollEventsResult,
  SubscribeOptions,
} from "@modelcontextprotocol/client/ext/events";
import { afterEach, describe, expect, it, vi } from "vitest";
import { MessageLayer, createPgliteDatabase } from "../src/index.js";
import type { Principal } from "../src/index.js";
import { InProcessEventBus } from "../src/event-bus.js";
import type { MessagePart } from "../src/core/schemas.js";
import { createMessageLayerMcpHandler } from "../src/mcp/index.js";
import type { MessageLayerMcpHandler, MessageLayerMcpOptions } from "../src/mcp/index.js";

const EVENT_NAMES = [
  "message.appended",
  "message.edited",
  "message.redacted",
  "mention.recorded",
  "permission_request.created",
  "permission_request.resolved",
];

const EXTENSION_ID = "io.modelcontextprotocol/events";
const PROTOCOL_VERSION = "2026-07-28";

const cleanups: (() => Promise<void>)[] = [];

afterEach(async () => {
  while (cleanups.length > 0) {
    await cleanups.pop()?.();
  }
});

const setup = async (
  options: Pick<MessageLayerMcpOptions, "allowedOrigins" | "path"> = {},
  bus = new InProcessEventBus(),
) => {
  const db = await createPgliteDatabase("memory://");
  const service = new MessageLayer(db, { bus });
  const orgId = await service.createOrg("Acme");
  const tokens = new Map<string, Principal>();

  const addActor = async (name: string, scopes: string[] = []): Promise<Principal> => {
    const actorId = await service.createActor(orgId, "agent", name);
    const principal = { actorId, orgId, scopes, provider: "test" };

    tokens.set(name, principal);

    return principal;
  };

  const alice = await addActor("alice", [
    "channel:create",
    "channel:admin",
    "thread:create",
    "message:append",
    "grant:create",
  ]);

  const agent = await addActor("agent", ["message:append"]);

  const mcp = createMessageLayerMcpHandler(service, {
    ...options,
    name: "example-messages",
    resolvePrincipal: (request) =>
      tokens.get(request.headers.get("authorization")?.slice("Bearer ".length) ?? "") ?? null,
  });

  cleanups.push(async () => {
    await mcp.dispose();
    await service.dispose();
    await db.close?.();
  });

  return { db, bus, service, orgId, addActor, alice, agent, mcp };
};

const connect = async (mcp: MessageLayerMcpHandler, name: string) => {
  const events = new EventsClientExtension({ pollIntervalFloorMs: 50 });

  const client = new Client(
    { name: "test-client", version: "1.0.0" },
    { versionNegotiation: { mode: "auto" }, extensions: [events] },
  );

  await client.connect(
    new StreamableHTTPClientTransport(new URL(`http://localhost${mcp.path}`), {
      fetch: async (url, init) => mcp.fetch(new Request(url, init)),
      requestInit: { headers: { authorization: `Bearer ${name}` } },
    }),
  );

  cleanups.push(async () => client.close());

  return { client, events };
};

const subscribe = async (mcp: MessageLayerMcpHandler, name: string, options: SubscribeOptions) => {
  const { events } = await connect(mcp, name);

  return events.subscribe({ delivery: "push", ...options });
};

/** Resolves once every open stream waits for its next event. */
const untilWaiting = async (bus: InProcessEventBus, listeners: number) =>
  expect.poll(() => bus.listenerCount(), { timeout: 4000 }).toBe(listeners);

const next = async (subscription: EventSubscription) => {
  const { value, done } = await subscription[Symbol.asyncIterator]().next();

  if (done === true) {
    throw new Error("the subscription ended");
  }

  return value;
};

const text = (value: string): MessagePart => ({ type: "text", payload: { text: value } });

let keys = 0;

const post = async (
  service: MessageLayer,
  principal: Principal,
  streamId: string,
  ...parts: MessagePart[]
) => {
  keys += 1;

  const result = await service.appendMessage(principal, {
    streamId,
    streamType: await service
      .describeStream(principal, streamId)
      .then((stream) => stream.streamType),
    idempotencyKey: `key-${keys}`,
    parts,
  });

  if (!("messageId" in result)) {
    throw new Error("the message was not appended");
  }

  return result.messageId;
};

const eventsRequest = async (
  mcp: MessageLayerMcpHandler,
  method: string,
  params: Record<string, unknown>,
  headers: Record<string, string> = {},
  path: string = mcp.path,
) => {
  const response = await mcp.fetch(
    new Request(`http://localhost${path}`, {
      method: "POST",
      headers: {
        authorization: "Bearer agent",
        "content-type": "application/json",
        accept: "application/json, text/event-stream",
        "mcp-protocol-version": PROTOCOL_VERSION,
        "mcp-method": method,
        ...(typeof params.name === "string" ? { "mcp-name": params.name } : {}),
        ...headers,
      },
      body: JSON.stringify({
        jsonrpc: "2.0",
        id: 1,
        method,
        params: {
          ...params,
          _meta: {
            "io.modelcontextprotocol/protocolVersion": PROTOCOL_VERSION,
            "io.modelcontextprotocol/clientCapabilities": { extensions: { [EXTENSION_ID]: {} } },
          },
        },
      }),
    }),
  );

  const body = await response.text();

  return {
    status: response.status,
    body: body.length === 0 ? null : JSON.parse(body.replace(/^[\s\S]*?data: /u, "")),
  };
};

const poll = async (
  mcp: MessageLayerMcpHandler,
  params: Record<string, unknown>,
  actor = "agent",
): Promise<PollEventsResult> => {
  const { body } = await eventsRequest(
    mcp,
    "events/poll",
    { name: "message.appended", ...params },
    { authorization: `Bearer ${actor}` },
  );

  expect(body.error).toBeUndefined();

  return body.result;
};

const messageIds = (result: PollEventsResult) => result.events.map((event) => event.data.messageId);

describe("MCP events", () => {
  it("offers its event types to a client that negotiates the 2026-07-28 revision", async () => {
    const { mcp } = await setup();
    const { client, events } = await connect(mcp, "agent");
    const listed = await events.list();

    expect(events.supported).toBe(true);
    expect(listed.events.map((event) => event.name)).toStrictEqual(EVENT_NAMES);
    expect(listed.events.map((event) => event.delivery)).toStrictEqual(
      EVENT_NAMES.map(() => ["poll", "push"]),
    );
    expect(listed.events[0]?.inputSchema).toMatchObject({
      type: "object",
      properties: { streamId: { type: "string" }, includeOwn: { type: "boolean" } },
      additionalProperties: false,
    });

    const { tools } = await client.listTools();

    expect(tools).toHaveLength(17);
  });

  it("answers a client of an earlier revision that the methods do not exist", async () => {
    const { mcp } = await setup();
    const headers = new Headers({
      authorization: "Bearer agent",
      "content-type": "application/json",
      accept: "application/json, text/event-stream",
    });

    const send = async (method: string, params: Record<string, unknown>) =>
      mcp.fetch(
        new Request("http://localhost/mcp", {
          method: "POST",
          headers,
          body: JSON.stringify({ jsonrpc: "2.0", id: 1, method, params }),
        }),
      );

    const initialized = await send("initialize", {
      protocolVersion: "2025-11-25",
      capabilities: {},
      clientInfo: { name: "old", version: "1" },
    });

    headers.set("mcp-session-id", initialized.headers.get("mcp-session-id") ?? "");
    headers.set("mcp-protocol-version", "2025-11-25");

    const listed = await send("events/list", {});

    await expect(listed.text()).resolves.toContain("-32601");
  });

  it("requires the credentials and the origins that the tools require", async () => {
    const { mcp } = await setup({ allowedOrigins: ["https://app.example.com"] });
    const listFrom = async (headers: Record<string, string>) =>
      eventsRequest(mcp, "events/list", {}, headers).then(({ status }) => status);
    const toolsFrom = async (headers: Record<string, string>) =>
      eventsRequest(mcp, "tools/list", {}, headers).then(({ status }) => status);

    for (const statusOf of [listFrom, toolsFrom]) {
      await expect(statusOf({ authorization: "Bearer nobody" })).resolves.toBe(401);
      await expect(statusOf({ origin: "https://evil.example.com" })).resolves.toBe(403);
      await expect(statusOf({ origin: "https://app.example.com" })).resolves.toBe(200);
      await expect(statusOf({})).resolves.toBe(200);
    }
  });

  it("answers only on the path of the MCP server", async () => {
    const { mcp } = await setup({ path: "/custom" });

    const statusOf = async (path: string, method: string) =>
      eventsRequest(mcp, method, {}, {}, path).then(({ status }) => status);

    for (const method of ["events/list", "tools/list"]) {
      await expect(statusOf("/custom", method)).resolves.toBe(200);
      await expect(statusOf("/mcp", method)).resolves.toBe(404);
    }
  });

  it("rejects every origin without allowedOrigins", async () => {
    const { mcp } = await setup();
    const { status } = await eventsRequest(mcp, "events/list", {}, { origin: "http://localhost" });

    expect(status).toBe(403);
  });

  it("pushes the replies in a thread as they are written", async () => {
    const { bus, service, mcp, alice, agent } = await setup();
    const idle = bus.listenerCount();
    const channelId = await service.createChannel(alice, "general", "public");
    const parentMessageId = await post(service, agent, channelId, text("Which region?"));
    const threadId = await service.createThread(alice, channelId, parentMessageId, "public");
    const replies = await subscribe(mcp, "agent", {
      name: "message.appended",
      arguments: { streamId: threadId },
    });

    await untilWaiting(bus, idle + 1);

    const writtenAt = Date.now();

    await post(service, alice, channelId, text("Not in the thread"));
    await post(service, agent, threadId, text("The agent's own"));

    const messageId = await post(service, alice, threadId, text("Use us-east-1"), text("Thanks"));
    const reply = await next(replies);

    expect(Date.now() - writtenAt).toBeLessThan(3000);
    expect(reply).toMatchObject({ name: "message.appended", eventId: expect.any(String) });
    expect(reply.data).toStrictEqual({
      messageId,
      streamId: threadId,
      streamType: "thread",
      streamSeq: 2,
      channelId,
      parentMessageId,
      actorId: alice.actorId,
      preview: "Use us-east-1\nThanks",
    });

    await replies.cancel();
  });

  it("covers a channel's threads, and the subscriber's own messages when asked", async () => {
    const { service, mcp, alice, agent } = await setup();
    const channelId = await service.createChannel(alice, "general", "public");
    const otherId = await service.createChannel(alice, "other", "public");
    const { cursor } = await poll(mcp, { cursor: null });
    const first = await post(service, alice, channelId, text("Hello"));
    const threadId = await service.createThread(alice, channelId, first, "public");
    const reply = await post(service, agent, threadId, text("Hi"));
    const elsewhere = await post(service, alice, otherId, text("Elsewhere"));

    const read = async (args: Record<string, unknown>) =>
      poll(mcp, { cursor, arguments: args }).then(messageIds);

    await expect(read({})).resolves.toStrictEqual([first, elsewhere]);
    await expect(read({ streamId: channelId })).resolves.toStrictEqual([first]);
    await expect(read({ streamId: channelId, includeOwn: true })).resolves.toStrictEqual([
      first,
      reply,
    ]);
    await expect(read({ streamId: threadId, includeOwn: true })).resolves.toStrictEqual([reply]);
  });

  it("sends what the subscriber's settings let through, or what the subscription asks for", async () => {
    const { service, mcp, alice, agent } = await setup();
    const log = await service.createChannel(alice, "log", "public", "none");
    const { cursor } = await poll(mcp, { cursor: null });
    const plain = await post(service, alice, log, text("Deployed"));
    const look = await post(service, alice, log, text("Look"), {
      type: "mention",
      payload: { actorId: agent.actorId },
    });

    const read = async (args: Record<string, unknown> = {}, name = "message.appended") =>
      poll(mcp, { name, cursor, arguments: args }).then(messageIds);

    await expect(read()).resolves.toStrictEqual([]);
    await expect(read({}, "mention.recorded")).resolves.toStrictEqual([]);
    await expect(read({ notificationLevel: "all" })).resolves.toStrictEqual([plain, look]);
    await expect(read({ notificationLevel: "mentions" })).resolves.toStrictEqual([look]);

    await service.setNotificationLevel(agent, { level: "mentions", streamId: log });

    await expect(read()).resolves.toStrictEqual([look]);
    await expect(read({}, "mention.recorded")).resolves.toStrictEqual([look]);
    await expect(read({ notificationLevel: "none" })).resolves.toStrictEqual([]);
  });

  it("sends edits, redactions and mentions with the message as it is now", async () => {
    const { service, mcp, alice, agent, addActor } = await setup();
    const bob = await addActor("bob");
    const channelId = await service.createChannel(alice, "general", "public");
    const { cursor } = await poll(mcp, { cursor: null });

    const mention = ({ actorId }: Principal): MessagePart => ({
      type: "mention",
      payload: { actorId },
    });

    const edited = await post(service, alice, channelId, text("Draft"), mention(agent));
    const redacted = await post(service, alice, channelId, text("Secret"), mention(bob));

    await service.editMessage(alice, edited, [text("Final")]);
    await service.redactMessage(alice, redacted, "leaked");

    const read = async (name: string) =>
      poll(mcp, { name, cursor }).then((result) =>
        result.events.map(({ data }) => ({
          messageId: data.messageId,
          actorId: data.actorId,
          preview: data.preview,
        })),
      );

    const { actorId } = alice;

    await expect(read("message.appended")).resolves.toStrictEqual([
      { messageId: edited, actorId, preview: "Final" },
      { messageId: redacted, actorId, preview: null },
    ]);
    await expect(read("message.edited")).resolves.toStrictEqual([
      { messageId: edited, actorId, preview: "Final" },
    ]);
    await expect(read("message.redacted")).resolves.toStrictEqual([
      { messageId: redacted, actorId, preview: null },
    ]);
    await expect(read("mention.recorded")).resolves.toStrictEqual([
      { messageId: edited, actorId, preview: "Final" },
    ]);
  });

  it("sends one event for a message that mentions the subscriber twice", async () => {
    const { service, mcp, alice, agent } = await setup();
    const channelId = await service.createChannel(alice, "general", "public");
    const { cursor } = await poll(mcp, { cursor: null });
    const mention: MessagePart = { type: "mention", payload: { actorId: agent.actorId } };

    const first = await post(service, alice, channelId, mention, text("and again"), mention);
    const second = await post(service, alice, channelId, mention);

    const page = await poll(mcp, { name: "mention.recorded", cursor, maxEvents: 1 });
    const rest = await poll(mcp, { name: "mention.recorded", cursor: page.cursor });

    expect(messageIds(page)).toStrictEqual([first]);
    expect(messageIds(rest)).toStrictEqual([second]);
  });

  it("cuts a preview at 280 characters and accepts text it cannot read", async () => {
    const { service, mcp, alice } = await setup();
    const channelId = await service.createChannel(alice, "general", "public");
    const { cursor } = await poll(mcp, { cursor: null });

    await post(service, alice, channelId, text(`${"a".repeat(279)}😀 and more`));
    await post(service, alice, channelId, { type: "text", payload: { body: "no text" } });
    await post(service, alice, channelId, text("null character \u0000 inside"));

    const { events } = await poll(mcp, { cursor });

    expect(events.map((event) => event.data.preview)).toStrictEqual([
      "a".repeat(279),
      null,
      "null character \u0000 inside",
    ]);
  });

  it("sends only what the subscriber can read when the event is read", async () => {
    const { service, mcp, alice, agent } = await setup();
    const channelId = await service.createChannel(alice, "private", "private");
    const { cursor } = await poll(mcp, { cursor: null });
    const messageId = await post(service, alice, channelId, text("Members only"));
    const inChannel = { name: "message.appended", arguments: { streamId: channelId } };

    await expect(poll(mcp, { cursor }).then(messageIds)).resolves.toStrictEqual([]);
    await expect(subscribe(mcp, "agent", inChannel)).rejects.toMatchObject({ kind: "forbidden" });

    await service.addChannelMember(alice, channelId, agent.actorId);

    await expect(poll(mcp, { cursor }).then(messageIds)).resolves.toStrictEqual([messageId]);

    const subscription = await subscribe(mcp, "agent", inChannel);

    await service.removeChannelMember(alice, channelId, agent.actorId);
    await post(service, alice, channelId, text("After the removal"));

    const ended = await next(subscription).catch((error: unknown) => error);

    expect(ended).toBeInstanceOf(EventsError);
    expect(ended).toMatchObject({ kind: "forbidden" });
    await expect(poll(mcp, { cursor }).then(messageIds)).resolves.toStrictEqual([]);
  });

  it.each([
    { visibility: "public", seesChannel: true },
    { visibility: "private", seesChannel: false },
  ] as const)("sends a private thread in a $visibility channel only to its members", async (row) => {
    const { service, mcp, alice, agent } = await setup();
    const { cursor } = await poll(mcp, { cursor: null });
    const channelId = await service.createChannel(alice, "general", row.visibility);
    const parent = await post(service, alice, channelId, text("Parent"));
    const threadId = await service.createThread(alice, channelId, parent, "private");

    await post(service, alice, threadId, text("Between members"));

    const read = async () =>
      poll(mcp, { cursor }).then(({ events }) => events.map(({ data }) => data.streamId));

    const outside = row.seesChannel ? [channelId] : [];

    await expect(read()).resolves.toStrictEqual(outside);
    await service.addChannelMember(alice, channelId, agent.actorId);
    await expect(read()).resolves.toStrictEqual([channelId, threadId]);
    await service.removeChannelMember(alice, channelId, agent.actorId);
    await expect(read()).resolves.toStrictEqual(outside);
  });

  it("sends nothing to other organizations", async () => {
    const { service, mcp } = await setup();
    const { cursor } = await poll(mcp, { cursor: null });
    const orgId = await service.createOrg("Other");
    const actorId = await service.createActor(orgId, "human", "Mallory");
    const scopes = ["channel:create", "message:append"];
    const outsider = { actorId, orgId, scopes, provider: "test" };
    const elsewhere = await service.createChannel(outsider, "general", "public");

    await post(service, outsider, elsewhere, text("Another org"));
    await service.createPermissionRequest(outsider, "org:admin", "org", orgId);

    await expect(poll(mcp, { cursor }).then(messageIds)).resolves.toStrictEqual([]);

    const requests = await poll(mcp, { name: "permission_request.created", cursor }, "alice");

    expect(requests.events).toStrictEqual([]);
  });

  it("tells an approver about requests only while the grant lasts", async () => {
    const { service, mcp, alice, agent, orgId, addActor } = await setup();
    const approver = await addActor("approver");
    const { cursor } = await poll(mcp, { cursor: null });

    await service.createPermissionRequest(agent, "channel:create", "org", orgId);

    const count = async () =>
      poll(mcp, { name: "permission_request.created", cursor }, "approver").then(
        ({ events }) => events.length,
      );

    await expect(count()).resolves.toBe(0);

    const grantId = await service.createGrant(
      alice,
      approver.actorId,
      "org",
      orgId,
      "grant:create",
    );

    await expect(count()).resolves.toBe(1);
    await service.revokeGrant(alice, grantId);
    await expect(count()).resolves.toBe(0);
  });

  it("refuses a stream that does not exist and invalid arguments", async () => {
    const { mcp } = await setup();

    const refusal = async (args: Record<string, unknown>) =>
      eventsRequest(mcp, "events/poll", { name: "message.appended", arguments: args }).then(
        ({ body }) => body.error.code,
      );

    await expect(refusal({ streamId: "missing" })).resolves.toBe(-32_023);
    await expect(refusal({ streamId: "" })).resolves.toBe(-32_602);
    await expect(refusal({ streamId: "null \u0000 character" })).resolves.toBe(-32_602);
    await expect(refusal({ streamId: 7 })).resolves.toBe(-32_602);
    await expect(refusal({ includeOwn: "yes" })).resolves.toBe(-32_602);
    await expect(refusal({ streamID: "misspelled" })).resolves.toBe(-32_602);

    for (const maxEvents of [0, 1.5]) {
      const { body } = await eventsRequest(mcp, "events/poll", {
        name: "message.appended",
        maxEvents,
      });

      expect(body.error.code).toBe(-32_602);
    }
  });

  it("tells approvers about requests, and requesters about decisions", async () => {
    const { service, mcp, alice, agent, addActor } = await setup();

    await addActor("bystander");

    const requests = await subscribe(mcp, "alice", { name: "permission_request.created" });
    const decisions = await subscribe(mcp, "agent", { name: "permission_request.resolved" });

    const { cursor: before } = await poll(mcp, { cursor: null });

    const requestId = await service.createPermissionRequest(
      agent,
      "channel:create",
      "org",
      agent.orgId,
      { secret: "context" },
    );

    const request = {
      requestId,
      requesterActorId: agent.actorId,
      action: "channel:create",
      resourceType: "org",
      resourceId: agent.orgId,
    };

    await expect(next(requests).then(({ data }) => data)).resolves.toStrictEqual(request);

    const own = async (args: Record<string, boolean>) =>
      poll(mcp, { name: "permission_request.created", cursor: before, arguments: args }).then(
        (result) => result.events.map(({ data }) => data),
      );

    await expect(own({})).resolves.toStrictEqual([]);
    await expect(own({ includeOwn: true })).resolves.toStrictEqual([request]);

    const { grantId } = await service.resolvePermissionRequest(alice, requestId, true);

    await expect(next(decisions).then(({ data }) => data)).resolves.toStrictEqual({
      ...request,
      status: "approved",
      resolverActorId: alice.actorId,
      grantId,
    });

    for (const name of ["permission_request.created", "permission_request.resolved"]) {
      const params = { name, cursor: before, arguments: { includeOwn: true } };

      await expect(poll(mcp, params)).resolves.toMatchObject({ events: [{ data: { requestId } }] });
      await expect(poll(mcp, params, "bystander")).resolves.toMatchObject({ events: [] });
    }
  });

  it("resumes from a cursor, page by page", async () => {
    const { service, mcp, alice } = await setup();
    const channelId = await service.createChannel(alice, "general", "public");
    const { cursor } = await poll(mcp, { cursor: null });
    const ids: string[] = [];

    for (let index = 0; index < 5; index += 1) {
      ids.push(await post(service, alice, channelId, text(`Message ${index}`)));
    }

    const page = await poll(mcp, { cursor, maxEvents: 2 });

    expect(messageIds(page)).toStrictEqual(ids.slice(0, 2));
    expect(page.hasMore).toBe(true);

    const rest = await poll(mcp, { cursor: page.cursor });

    expect(messageIds(rest)).toStrictEqual(ids.slice(2));
    expect(rest.hasMore).toBe(false);
    await expect(poll(mcp, { cursor: rest.cursor })).resolves.toMatchObject({
      events: [],
      cursor: rest.cursor,
      truncated: false,
    });

    const replay = await subscribe(mcp, "agent", { name: "message.appended", cursor });
    const replayed = [];

    for (let index = 0; index < ids.length; index += 1) {
      replayed.push((await next(replay)).data.messageId);
    }

    expect(replayed).toStrictEqual(ids);
  });

  it("passes over more unrelated events than one read scans", async () => {
    const { db, service, orgId, mcp, alice } = await setup();
    const channelId = await service.createChannel(alice, "general", "public");
    const { cursor } = await poll(mcp, { cursor: null });

    await db.query(
      `INSERT INTO audit_events(id,org_id,event_type,payload_json,event_hash,created_at)
       SELECT 'filler-' || n, ?, 'audit.logged', '{}', 'hash', '2026-01-01T00:00:00.000Z'
       FROM generate_series(1, 600) n`,
      [orgId],
    );

    const messageId = await post(service, alice, channelId, text("At last"));
    const first = await poll(mcp, { cursor });

    expect(first).toMatchObject({ events: [], cursor: "filler-500", hasMore: true });
    await expect(poll(mcp, { cursor: first.cursor }).then(messageIds)).resolves.toStrictEqual([
      messageId,
    ]);

    const pushed = await subscribe(mcp, "agent", { name: "message.appended", cursor });

    await expect(next(pushed).then(({ data }) => data.messageId)).resolves.toBe(messageId);
  });

  it("starts from now, and says so, for a cursor of another org", async () => {
    const { db, service, mcp } = await setup();
    const { cursor: head } = await poll(mcp, { cursor: null });

    await service.createOrg("Other");

    const { rows } = await db.query("SELECT id FROM audit_events ORDER BY audit_seq DESC LIMIT 1");
    const foreign = rows[0]?.id;

    await expect(poll(mcp, { cursor: foreign })).resolves.toMatchObject({
      events: [],
      cursor: head,
      truncated: true,
    });
  });

  it("pushes what another process wrote to the same database", async () => {
    const { db, bus, mcp, service, alice } = await setup();
    const idle = bus.listenerCount();
    const otherProcess = new MessageLayer(db);
    const channelId = await service.createChannel(alice, "general", "public");
    const messages = await subscribe(mcp, "agent", { name: "message.appended" });

    await untilWaiting(bus, idle + 1);

    const messageId = await post(otherProcess, alice, channelId, text("From elsewhere"));

    await expect(next(messages).then(({ data }) => data.messageId)).resolves.toBe(messageId);
    await otherProcess.dispose();
  });

  it("pushes what another process wrote to a stream that skips old events", async () => {
    const { db, mcp, service, alice } = await setup();
    const otherProcess = new MessageLayer(db);
    const channelId = await service.createChannel(alice, "general", "public");
    const { cursor } = await poll(mcp, { cursor: null });
    const messages = await subscribe(mcp, "agent", {
      name: "message.appended",
      cursor,
      maxAgeMs: 100,
    });

    // Past the first read, so a later one has to find the message.
    await new Promise((resolve) => setTimeout(resolve, 1500));

    const messageId = await post(otherProcess, alice, channelId, text("From elsewhere"));

    await expect(next(messages).then(({ data }) => data.messageId)).resolves.toBe(messageId);
    await otherProcess.dispose();
  });

  it("keeps the cause of a failed read from the client", async () => {
    const { db, orgId, mcp } = await setup();

    await db.query("DELETE FROM audit_events WHERE org_id=?", [orgId]);

    const { body } = await eventsRequest(mcp, "events/poll", { name: "message.appended" });

    expect(body.error).toMatchObject({ code: -32_603, message: "unexpected error" });
  });

  it("logs what breaks a read of an open stream", async () => {
    class BrokenBus extends InProcessEventBus {
      override subscribe(): () => void {
        throw new Error("the bus is broken");
      }
    }

    const log = vi.spyOn(console, "log");

    cleanups.push(async () => log.mockRestore());

    const { mcp } = await setup({}, new BrokenBus());
    const messages = await subscribe(mcp, "agent", { name: "message.appended" });

    await expect
      .poll(() => log.mock.calls.flat().map(String).join("\n"), { timeout: 4000 })
      .toContain("the bus is broken");
    await messages.cancel();
  });

  it("stops listening for events once the client leaves", async () => {
    const { bus, mcp } = await setup();
    const listeners = () => bus.listenerCount();
    const before = listeners();
    const messages = await subscribe(mcp, "agent", { name: "message.appended" });

    await expect.poll(listeners, { timeout: 4000 }).toBeGreaterThan(before);
    await messages.cancel();
    await expect.poll(listeners, { timeout: 4000 }).toBe(before);
  });

  it("ends open streams when the handler is disposed", async () => {
    const { mcp } = await setup();

    const response = await mcp.fetch(
      new Request("http://localhost/mcp", {
        method: "POST",
        headers: {
          authorization: "Bearer agent",
          "content-type": "application/json",
          accept: "application/json, text/event-stream",
          "mcp-protocol-version": PROTOCOL_VERSION,
          "mcp-method": "events/stream",
          "mcp-name": "message.appended",
        },
        body: JSON.stringify({
          jsonrpc: "2.0",
          id: 1,
          method: "events/stream",
          params: {
            name: "message.appended",
            _meta: {
              "io.modelcontextprotocol/protocolVersion": PROTOCOL_VERSION,
              "io.modelcontextprotocol/clientCapabilities": { extensions: { [EXTENSION_ID]: {} } },
            },
          },
        }),
      }),
    );

    expect(response.status).toBe(200);
    await mcp.dispose();
    await expect(response.text().then(() => "ended", () => "ended")).resolves.toBe("ended");
  });
});
