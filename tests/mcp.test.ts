import { Effect, Latch, Result, Schema, flow } from "effect";
import { McpSchema } from "effect/ai";
import { afterEach, describe, expect, it } from "vitest";
import {
  DatabaseError,
  MessageLayer,
  PermissionDeniedError,
  ResourceNotFoundError,
  StorageError,
  TransportError,
  ValidationFailedError,
  createPgliteDatabase,
} from "../src/index.js";
import type { Principal, SqlDatabase } from "../src/index.js";
import { createMessageLayerMcpHandler } from "../src/mcp/index.js";
import type { JsonObject } from "../src/core/schemas.js";
import type { MessageLayerMcpHandler } from "../src/mcp/index.js";
import { McpToolError, mapDomainErrorToMcpToolError } from "../src/mcp/principal.js";
import { MessageLayerMcpToolkit } from "../src/mcp/tools.js";

const { tools } = MessageLayerMcpToolkit;

const decode = <A>(schema: Schema.Decoder<A>) =>
  flow(Schema.decodeUnknownResult(schema), Result.getOrThrow);

const decodeResponse = decode(Schema.fromJsonString(McpSchema.JsonRpcResponse.members[0]));

const parseJsonRpcPayload = async (response: Response) => {
  const contentType = response.headers.get("content-type") ?? "";
  const text = await response.text();

  if (contentType.includes("text/event-stream")) {
    const dataLine = text
      .split("\n")
      .map((line) => line.trim())
      .find((line) => line.startsWith("data:"));

    if (dataLine === undefined) {
      throw new Error(`No SSE data frame in response: ${text}`);
    }

    return decodeResponse(dataLine.slice("data:".length).trim());
  }

  return decodeResponse(text);
};

type RpcBody = Omit<McpSchema.JsonRpcRequest | McpSchema.JsonRpcNotification, "jsonrpc">;

const mcpPost = async (
  mcp: MessageLayerMcpHandler,
  body: RpcBody,
  extraHeaders: HeadersInit = {},
): Promise<Response> => {
  const headers = new Headers(extraHeaders);

  headers.set("content-type", "application/json");
  headers.set("accept", "application/json, text/event-stream");

  return mcp.fetch(
    new Request(`http://localhost${mcp.path}`, {
      method: "POST",
      headers,
      body: JSON.stringify({ jsonrpc: "2.0", ...body }),
    }),
  );
};

const initialize = async (
  mcp: MessageLayerMcpHandler,
  headers: HeadersInit,
  protocolVersion = "2025-11-25",
) => {
  const response = await mcpPost(
    mcp,
    {
      id: 1,
      method: "initialize",
      params: {
        protocolVersion,
        capabilities: {},
        clientInfo: { name: "test-client", version: "1.0.0" },
      },
    },
    headers,
  );

  expect(response.status).toBe(200);

  const payload = await parseJsonRpcPayload(response);
  const init = decode(McpSchema.InitializeResult)(payload.result);
  const sessionId = decode(Schema.NonEmptyString)(response.headers.get("mcp-session-id"));

  expect(init.protocolVersion).toBe(protocolVersion);

  const session = new Headers(headers);

  session.set("mcp-session-id", sessionId);
  session.set("mcp-protocol-version", protocolVersion);

  return session;
};

const callTool = async (
  mcp: MessageLayerMcpHandler,
  headers: Headers,
  id: number,
  input: { readonly name: string; readonly args?: JsonObject },
) => {
  const { name, args = {} } = input;
  const routing = new Headers(headers);
  const params = { name, arguments: args };
  const version = routing.get("mcp-protocol-version");

  const meta = {
    "io.modelcontextprotocol/protocolVersion": version,
    "io.modelcontextprotocol/clientCapabilities": {},
  };

  if (version === "2026-07-28") {
    routing.set("mcp-method", "tools/call");
    routing.set("mcp-name", name);
  }

  const response = await mcpPost(
    mcp,
    {
      id,
      method: "tools/call",
      params: version === "2026-07-28" ? { ...params, _meta: meta } : params,
    },
    routing,
  );

  expect(response.status).toBe(200);

  const payload = await parseJsonRpcPayload(response);

  expect(payload.id).toBe(id);

  return decode(McpSchema.CallToolResult)(payload.result);
};

const caller = (mcp: MessageLayerMcpHandler, headers: Headers) =>
  async <A>(
    id: number,
    tool: { readonly name: string; readonly successSchema: Schema.Decoder<A> },
    args: JsonObject = {},
  ) => {
    const response = await callTool(mcp, headers, id, { name: tool.name, args });

    expect(response.isError).not.toBe(true);

    return decode(tool.successSchema)(response.structuredContent);
  };

const textContent = (result: McpSchema.CallToolResult) =>
  decode(McpSchema.TextContent)(result.content[0]).text;

const toolError = (result: McpSchema.CallToolResult) => {
  expect(result.isError).toBe(true);

  return decode(Schema.fromJsonString(McpToolError))(textContent(result));
};

const protocolHeaders = async (mcp: MessageLayerMcpHandler, version: string) =>
  version === "2026-07-28"
    ? new Headers({ "mcp-protocol-version": version })
    : initialize(mcp, { authorization: "Bearer owner-token" }, version);

const pauseCommit = (db: SqlDatabase) => {
  const releaseCommit = Latch.makeUnsafe();
  const commitStarted = Latch.makeUnsafe();
  let paused = false;

  const wrappedDb: SqlDatabase = {
    adapter: db.adapter,
    query: async (sql, params) => db.query(sql, params),
    tx: async (fn) => db.tx(fn),
    acquireTxClient: async () => {
      const acquired = await db.acquireTxClient();

      return {
        ...acquired,
        client: {
          query: async (sql, params) => {
            const result = await acquired.client.query(sql, params);

            if (paused && sql.trim().toUpperCase() === "COMMIT") {
              paused = false;
              commitStarted.openUnsafe();
              await Effect.runPromise(releaseCommit.await);
            }

            return result;
          },
        },
      };
    },
  };

  return {
    wrappedDb,
    releaseCommit,
    commitStarted,
    pauseNextCommit: () => {
      paused = true;
    },
  };
};

describe("message-layer/mcp", () => {
  const cleanups: (() => Promise<void>)[] = [];

  afterEach(async () => {
    while (cleanups.length > 0) {
      const fn = cleanups.pop();

      if (fn !== undefined) {
        await fn();
      }
    }
  });

  const setup = async (requestScoped = false) => {
    const db: SqlDatabase = await createPgliteDatabase("memory://");
    const service = new MessageLayer(db);
    const orgId = await service.createOrg("Acme");
    const ownerId = await service.createActor(orgId, "human", "Alice");
    const agentId = await service.createActor(orgId, "agent", "External Agent");

    const owner: Principal = {
      actorId: ownerId,
      orgId,
      scopes: [
        "org:admin",
        "channel:create",
        "thread:create",
        "message:append",
        "grant:create",
        "permission:resolve",
      ],
      provider: "test",
    };

    const agent: Principal = {
      actorId: agentId,
      orgId,
      scopes: [],
      provider: "test-jwt",
    };

    const tokens = new Map<string, Principal>([
      ["owner-token", owner],
      ["agent-token", agent],
    ]);

    const mcp = createMessageLayerMcpHandler(service, {
      requestScoped,
      name: "example-messages",
      version: "0.2.0",
      instructions: "Example MCP server.",
      wwwAuthenticate: 'Bearer realm="example-messages"',
      resolvePrincipal: (request) => {
        const auth = request.headers.get("authorization");

        if (auth === null || !auth.startsWith("Bearer ")) {
          return null;
        }

        return tokens.get(auth.slice("Bearer ".length)) ?? null;
      },
    });

    cleanups.push(async () => {
      await mcp.dispose();
      await service.dispose();
      await db.close?.();
    });

    return { service, orgId, owner, agent, mcp };
  };

  it("rejects unauthenticated requests and ignores forged x-principal headers", async () => {
    const { mcp, owner, agent } = await setup();

    const noAuth = await mcpPost(mcp, {
      id: 1,
      method: "tools/list",
      params: {},
    });

    expect(noAuth.status).toBe(401);
    expect(noAuth.headers.get("www-authenticate")).toBe('Bearer realm="example-messages"');

    const headers = await initialize(mcp, {
      authorization: "Bearer agent-token",
      "x-principal": JSON.stringify(owner),
    });

    const result = await caller(mcp, headers)(2, tools.whoami);

    expect(result).toStrictEqual(agent);
  });

  it("omits www-authenticate when not configured", async () => {
    const db = await createPgliteDatabase("memory://");
    const service = new MessageLayer(db);

    const mcp = createMessageLayerMcpHandler(service, {
      resolvePrincipal: () => null,
    });

    cleanups.push(async () => {
      await mcp.dispose();
      await service.dispose();
      await db.close?.();
    });

    const res = await mcpPost(mcp, {
      id: 1,
      method: "tools/list",
      params: {},
    });

    expect(res.status).toBe(401);
    expect(res.headers.get("www-authenticate")).toBeNull();
  });

  it.each([
    { protocolVersion: "2025-03-26", requestScoped: false },
    { protocolVersion: "2025-06-18", requestScoped: false },
    { protocolVersion: "2025-11-25", requestScoped: false },
    { protocolVersion: "2026-07-28", requestScoped: false },
    { protocolVersion: "2026-07-28", requestScoped: true },
  ])("isolates concurrent callers under $protocolVersion with requestScoped=$requestScoped", async ({
    protocolVersion,
    requestScoped,
  }) => {
    const { service, mcp, owner } = await setup(requestScoped);
    const channelId = await service.createChannel(owner, "private", "private");
    const headers = await protocolHeaders(mcp, protocolVersion);

    const listChannels = async (id: number, authorization: string) => {
      const requestHeaders = new Headers(headers);

      requestHeaders.set("authorization", authorization);

      const result = await callTool(mcp, requestHeaders, id, { name: "list_channels" });

      expect(result.isError).not.toBe(true);

      return result;
    };

    const [ownerResponse, agentResponse] = await Promise.all([
      listChannels(2, "Bearer owner-token"),
      listChannels(3, "Bearer agent-token"),
    ]);

    const decodeChannels = decode(Schema.fromJsonString(tools.list_channels.successSchema));
    const ownerChannels = decodeChannels(textContent(ownerResponse));
    const agentChannels = decodeChannels(textContent(agentResponse));

    expect(ownerChannels.channels.map((channel) => channel.id)).toStrictEqual([channelId]);
    expect(agentChannels.channels).toStrictEqual([]);
    expect(JSON.stringify(agentResponse)).not.toContain(channelId);
  });

  it("serves full stateful MCP lifecycle and all message-layer tools", async () => {
    const { service, mcp, owner, agent } = await setup();
    const ownerHeaders = await initialize(mcp, { authorization: "Bearer owner-token" });
    const callOwner = caller(mcp, ownerHeaders);

    const listToolsRes = await mcpPost(
      mcp,
      { id: 2, method: "tools/list", params: {} },
      ownerHeaders,
    );

    const listToolsPayload = await parseJsonRpcPayload(listToolsRes);
    const { tools: listedTools } = decode(McpSchema.ListToolsResult)(listToolsPayload.result);
    const resolveTool = listedTools.find((tool) => tool.name === "resolve_permission_request");

    expect(listedTools).toHaveLength(17);
    expect(new Set(listedTools.map((tool) => tool.name))).toStrictEqual(new Set(Object.keys(tools)));
    expect(resolveTool?.annotations?.destructiveHint).toBe(true);
    await expect(callOwner(3, tools.whoami)).resolves.toStrictEqual(owner);

    const { members } = await callOwner(4, tools.list_members);

    expect(members).toHaveLength(2);

    const { channelId } = await callOwner(5, tools.create_channel, {
      name: "general",
      visibility: "private",
    });

    const alerts = await callOwner(6, tools.create_channel, { name: "alerts" });
    const { channels } = await callOwner(7, tools.list_channels);

    expect(channels).toHaveLength(2);
    expect(channels).toContainEqual(expect.objectContaining({ id: channelId, name: "general" }));
    expect(channels).toContainEqual(
      expect.objectContaining({ id: alerts.channelId, name: "alerts", visibility: "private" }),
    );

    const posted = await callOwner(8, tools.post_message, {
      streamId: channelId,
      text: "Check open items",
      metadata: { source: "cli" },
      idempotencyKey: "msg-1",
    });

    expect(posted.status).toBe("appended");
    expect(posted.streamSeq).toBe(1);

    const second = await callOwner(9, tools.post_message, {
      streamId: channelId,
      text: "Second message without metadata",
      idempotencyKey: "msg-2",
    });

    expect(second.status).toBe("appended");

    const { messages } = await callOwner(10, tools.list_messages, {
      streamId: channelId,
      streamType: "channel",
      afterSeq: 0,
      limit: 10,
    });

    expect(messages.map((message) => message.id)).toStrictEqual([posted.messageId, second.messageId]);
    await expect(callOwner(101, tools.edit_message, {
      messageId: messages[0].id,
      text: "Check closed items",
    })).resolves.toStrictEqual({ ok: true });
    await expect(callOwner(102, tools.redact_message, {
      messageId: messages[1].id,
      reason: "outdated",
    })).resolves.toStrictEqual({ ok: true });

    const changed = await callOwner(103, tools.list_messages, { streamId: channelId });

    expect(changed.messages[0].editedAt).toMatch(/.+/u);
    expect(changed.messages).toMatchObject([
      { parts: [{ payload: { text: "Check closed items" } }] },
      { redacted: true, editedAt: null, parts: [] },
    ]);

    const thread = { channelId, parentMessageId: messages[0].id };

    const { threadId } = await callOwner(11, tools.create_thread, {
      ...thread,
      visibility: "private",
    });

    const defaultThread = await callOwner(12, tools.create_thread, thread);
    const { threads } = await callOwner(13, tools.list_threads, { channelId });

    expect(threads.map((item) => item.id)).toContain(threadId);
    expect(threads).toContainEqual(
      expect.objectContaining({ id: defaultThread.threadId, visibility: "private" }),
    );

    const quiet = await callOwner(104, tools.create_channel, {
      name: "deploys",
      notificationLevel: "none",
    });

    await callOwner(105, tools.set_default_notification_level, {
      level: "mentions",
      streamId: threadId,
      actorType: "agent",
    });
    await callOwner(106, tools.set_notification_level, { level: "all", streamId: quiet.channelId });

    const settings = await callOwner(107, tools.get_notification_settings, {});

    expect(settings.settings).toMatchObject([{ streamId: quiet.channelId, level: "all" }]);
    expect(settings.defaults).toHaveLength(2);
    expect(settings.defaults).toContainEqual(
      expect.objectContaining({ streamId: quiet.channelId, actorType: null, level: "none" }),
    );
    expect(settings.defaults).toContainEqual(
      expect.objectContaining({ streamId: threadId, actorType: "agent", level: "mentions" }),
    );

    // Without the check, a misspelled argument changes the whole organization.
    for (const [index, name] of (
      ["set_notification_level", "set_default_notification_level"] as const
    ).entries()) {
      const refused = await callTool(mcp, ownerHeaders, 120 + index, {
        name,
        args: { level: "none", stream_id: quiet.channelId },
      });

      expect(refused.isError).toBe(true);
      expect(textContent(refused)).toContain("stream_id");
    }

    await expect(callOwner(122, tools.get_notification_settings, {})).resolves.toStrictEqual(
      settings,
    );
    await callOwner(108, tools.set_notification_level, { level: null, streamId: quiet.channelId });
    await expect(callOwner(109, tools.get_notification_settings, {})).resolves.toMatchObject({
      settings: [],
    });

    const cursor = { lastSeenSeq: 2, lastAckSeq: 2 };

    await expect(callOwner(14, tools.update_cursor, {
      streamId: channelId,
      ...cursor,
    })).resolves.toStrictEqual({ ok: true });
    await expect(callOwner(15, tools.get_cursor, { streamId: channelId })).resolves.toMatchObject({
      cursor,
    });

    const agentHeaders = await initialize(mcp, { authorization: "Bearer agent-token" });
    const callAgent = caller(mcp, agentHeaders);

    const deniedRead = await callTool(mcp, agentHeaders, 2, {
      name: "list_messages",
      args: { streamId: channelId },
    });

    expect(toolError(deniedRead).code).toBe("PERMISSION_DENIED");
    expect(toolError(deniedRead).detail).toContain("private");

    await service.addChannelMember(owner, channelId, agent.actorId, "member");

    const deniedPost = await callTool(mcp, agentHeaders, 30, {
      name: "post_message",
      args: { streamId: channelId, text: "Denied without grant", idempotencyKey: "agent-denied-1" },
    });

    expect(toolError(deniedPost)).toMatchObject({
      code: "PERMISSION_DENIED",
      capability: "message:append",
      resourceType: "channel",
      resourceId: channelId,
    });

    const pending = await callAgent(3, tools.post_message, {
      streamId: channelId,
      text: "Requesting permission to post",
      idempotencyKey: "agent-pending-1",
      autoRequestOnDeny: true,
    });

    const requestId = decode(Schema.NonEmptyString)(pending.requestId);

    const { requests } = await callOwner(16, tools.list_permission_requests, {
      actorId: agent.actorId,
    });

    expect(pending.status).toBe("pending_approval");
    expect(requests.map((request) => request.requestId)).toContain(requestId);

    const { result } = await callOwner(17, tools.resolve_permission_request, {
      requestId,
      approve: true,
      notes: "approved via MCP",
    });

    expect(result.status).toBe("approved");
    expect(result.grantId).toMatch(/.+/u);

    const approved = await callAgent(4, tools.post_message, {
      streamId: channelId,
      text: "Now authorized to post!",
      idempotencyKey: "agent-approved-1",
    });

    expect(approved.status).toBe("appended");
  });

  it("supports request-scoped stateless MCP 2026-07-28 mode", async () => {
    const db = await createPgliteDatabase("memory://");
    const service = new MessageLayer(db);
    const orgId = await service.createOrg("StatelessOrg");
    const actorId = await service.createActor(orgId, "human", "Alice");
    const principal: Principal = { actorId, orgId, scopes: ["org:admin"], provider: "test" };

    const mcp = createMessageLayerMcpHandler(service, {
      path: "/custom-mcp",
      requestScoped: true,
      resolvePrincipal: () => principal,
    });

    cleanups.push(async () => {
      await mcp.dispose();
      await service.dispose();
      await db.close?.();
    });

    expect(mcp.path).toBe("/custom-mcp");

    const headers = await protocolHeaders(mcp, "2026-07-28");

    await expect(caller(mcp, headers)(1, tools.whoami)).resolves.toStrictEqual(principal);
  });

  it("maps every domain error variant cleanly without leaking internal errors", () => {
    expect(
      mapDomainErrorToMcpToolError(
        PermissionDeniedError.make({
          message: "forbidden",
          capability: "message:append",
          resourceType: "channel",
          resourceId: "ch_1",
        }),
      ),
    ).toMatchObject({
      code: "PERMISSION_DENIED",
      detail: "forbidden",
      capability: "message:append",
      resourceType: "channel",
      resourceId: "ch_1",
    });

    expect(
      mapDomainErrorToMcpToolError(PermissionDeniedError.make({ message: "forbidden" })),
    ).toMatchObject({
      code: "PERMISSION_DENIED",
      detail: "forbidden",
    });

    expect(
      mapDomainErrorToMcpToolError(ResourceNotFoundError.make({ message: "missing" })),
    ).toMatchObject({ code: "NOT_FOUND", detail: "missing" });

    expect(
      mapDomainErrorToMcpToolError(ValidationFailedError.make({ message: "bad input" })),
    ).toMatchObject({ code: "VALIDATION", detail: "bad input" });

    expect(
      mapDomainErrorToMcpToolError(
        DatabaseError.make({ operation: "query", message: "secret pg detail" }),
      ),
    ).toMatchObject({ code: "INTERNAL", detail: "unexpected error" });

    expect(
      mapDomainErrorToMcpToolError(
        StorageError.make({ operation: "put", key: "k", message: "s3 secret" }),
      ),
    ).toMatchObject({ code: "INTERNAL", detail: "unexpected error" });

    expect(
      mapDomainErrorToMcpToolError(
        TransportError.make({ operation: "send", message: "socket detail" }),
      ),
    ).toMatchObject({ code: "INTERNAL", detail: "unexpected error" });
  });

  it("returns INTERNAL without leaking details when the database fails", async () => {
    const db = await createPgliteDatabase("memory://");
    const service = new MessageLayer(db);
    const orgId = await service.createOrg("BrokenDbOrg");
    const actorId = await service.createActor(orgId, "human", "Alice");
    const principal: Principal = { actorId, orgId, scopes: ["org:admin"], provider: "test" };

    const mcp = createMessageLayerMcpHandler(service, {
      requestScoped: true,
      resolvePrincipal: () => principal,
    });

    cleanups.push(async () => {
      await mcp.dispose();
      await service.dispose();
    });

    await db.close?.();

    const headers = await protocolHeaders(mcp, "2026-07-28");
    const result = await callTool(mcp, headers, 1, { name: "list_channels" });

    expect(toolError(result)).toMatchObject({ code: "INTERNAL", detail: "unexpected error" });
    expect(textContent(result)).not.toContain("PGlite");
  });

  it("publishes message.appended even when the client cancels mid-commit", async () => {
    const baseDb = await createPgliteDatabase("memory://");
    const { wrappedDb, commitStarted, releaseCommit, pauseNextCommit } = pauseCommit(baseDb);
    const service = new MessageLayer(wrappedDb);
    const orgId = await service.createOrg("CancelTestOrg");
    const actorId = await service.createActor(orgId, "human", "Alice");

    const principal: Principal = {
      actorId,
      orgId,
      scopes: ["org:admin", "channel:create", "message:append"],
      provider: "test",
    };

    const channelId = await service.createChannel(principal, "cancel-chan", "private");

    const publishedEvents: string[] = [];

    const unsubscribe = service.bus.subscribe((event) => {
      publishedEvents.push(event.type);
    });

    const mcp = createMessageLayerMcpHandler(service, {
      resolvePrincipal: () => principal,
    });

    cleanups.push(async () => {
      releaseCommit.openUnsafe();
      unsubscribe();
      await mcp.dispose();
      await service.dispose();
      await baseDb.close?.();
    });

    const sessionHeaders = await initialize(mcp, {});

    pauseNextCommit();

    const postPromise = mcpPost(
      mcp,
      {
        id: 42,
        method: "tools/call",
        params: {
          name: "post_message",
          arguments: {
            streamId: channelId,
            text: "Must still publish on cancel",
            idempotencyKey: "cancel-key-1",
          },
        },
      },
      sessionHeaders,
    );

    await Effect.runPromise(commitStarted.await);

    const cancellation = await mcpPost(
      mcp,
      {
        method: "notifications/cancelled",
        params: { requestId: 42, reason: "client cancelled" },
      },
      sessionHeaders,
    );

    releaseCommit.openUnsafe();
    await postPromise;

    const messages = await service.listMessages(principal, channelId);

    expect(cancellation.status).toBe(202);
    expect(messages).toHaveLength(1);
    expect(publishedEvents).toContain("message.appended");
  });
});
