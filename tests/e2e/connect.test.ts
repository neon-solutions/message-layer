/** Two real servers, each with its own database, sharing one channel over HTTP. */
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { afterEach, describe, expect, test } from "vitest";
import { defaultServerConfig } from "../../src/config.js";
import { createPgliteDatabase, type SqlDatabase } from "../../src/db.js";
import {
  createConnect,
  generateConnectKeyPair,
  migrateConnect,
  type Connect,
  type ConnectConnection,
  type ConnectKeyPair,
} from "../../src/plugins/connect.js";
import { digestOf, readPrivateKey, signDelivery } from "../../src/plugins/connect/signing.js";
import { acquireLease, findOrLink, rejectMessage } from "../../src/plugins/connect/store.js";
import { InMemoryStorageAdapter } from "../../src/storage.js";
import { S3StorageAdapter } from "../../src/storage/s3.js";
import { startServer, type RunningServer } from "../../src/server-runtime.js";
import { MessageLayer } from "../../src/service.js";
import type { MessagePart, MessageRecord, Principal, Visibility } from "../../src/types.js";
import { bootstrapOrg, principalFor } from "../helpers/harness.js";

const CONNECTION_ID = "acme-globex";
const cleanups: Array<() => Promise<void>> = [];

afterEach(async () => {
  for (const cleanup of cleanups.splice(0).reverse()) {
    await cleanup();
  }
});

type Side = {
  readonly name: string;
  readonly db: SqlDatabase;
  readonly service: MessageLayer;
  readonly admin: Principal;
  readonly orgId: string;
  readonly channelId: string;
  readonly port: number;
  readonly keys: ConnectKeyPair;
};

type Pair = { readonly acme: Side; readonly globex: Side };

async function freePort(): Promise<number> {
  const server = createServer();
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const { port } = server.address() as AddressInfo;
  await new Promise((resolve) => server.close(resolve));
  return port;
}

async function createSide(name: string, visibility: Visibility = "private"): Promise<Side> {
  const db = await createPgliteDatabase();
  const service = new MessageLayer(db);
  const { orgId, admin } = await bootstrapOrg(service, name);
  const channelId = await service.createChannel(admin, `ext-${name}`, visibility);
  cleanups.push(async () => db.close?.());
  return {
    name,
    db,
    service,
    admin,
    orgId,
    channelId,
    port: await freePort(),
    keys: generateConnectKeyPair(),
  };
}

async function createPair(visibility: Visibility = "private"): Promise<Pair> {
  return { acme: await createSide("acme", visibility), globex: await createSide("globex", visibility) };
}

function connectionTo(self: Side, peer: Side): ConnectConnection {
  return {
    id: CONNECTION_ID,
    channelId: self.channelId,
    peer: {
      name: peer.name,
      url: `http://127.0.0.1:${peer.port}/connect`,
      publicKey: peer.keys.publicKey,
    },
  };
}

async function start(
  self: Side,
  peer: Side,
  options: Record<string, number> = { retryIntervalMs: 100 },
): Promise<RunningServer> {
  const server = await startServer({
    db: self.db,
    port: self.port,
    logger: () => undefined,
    env: { CONNECT_PRIVATE_KEY: self.keys.privateKey },
    config: {
      ...defaultServerConfig({}),
      artifacts: { kind: "memory", maxBytes: 10_000_000 },
      plugins: [
        {
          name: "connect",
          options: { connections: [connectionTo(self, peer)], ...options },
        },
      ],
    },
  });
  cleanups.push(async () => server.close());
  return server;
}

async function post(
  server: RunningServer,
  as: Principal,
  streamId: string,
  parts: MessagePart[] | string,
  streamType: "channel" | "thread" = "channel",
): Promise<string> {
  const result = await server.service.appendMessage(as, {
    streamId,
    streamType,
    parts: typeof parts === "string" ? [{ type: "text", payload: { text: parts } }] : parts,
    idempotencyKey: crypto.randomUUID(),
  });
  if (result.denied) throw new Error("denied");
  return result.messageId;
}

const texts = (messages: readonly MessageRecord[]) =>
  messages.map((message) => message.parts.map((part) => part.payload.text ?? part.type).join("|"));

async function read(side: Side, streamId = side.channelId): Promise<MessageRecord[]> {
  return side.service.listMessages(side.admin, streamId, { limit: 500 });
}

const eventually = async (check: () => Promise<void>) =>
  expect.poll(async () => check().then(() => "ok", String), { timeout: 10_000, interval: 25 }).toBe("ok");

async function actorNames(side: Side): Promise<Map<string, string>> {
  const actors = await side.service.listActorSummaries(side.admin);
  return new Map(actors.map((actor) => [actor.actorId, actor.displayName]));
}

/** A Connect host with no server and no timer, like a serverless function. */
async function embed(
  self: Side,
  peer: Side,
  extra: { maxArtifactBytes?: number; timeoutMs?: number; logger?: (line: string) => void } = {},
): Promise<Connect> {
  await migrateConnect(self.db);
  return createConnect({
    db: self.db,
    service: self.service,
    privateKey: self.keys.privateKey,
    connections: [connectionTo(self, peer)],
    logger: () => undefined,
    ...extra,
  });
}

async function serve(side: Side, handler: (request: Request) => Promise<Response>): Promise<void> {
  const server = createServer(async (req, res) => {
    const chunks: Buffer[] = [];
    for await (const chunk of req) chunks.push(chunk as Buffer);
    const response = await handler(
      new Request(`http://127.0.0.1${req.url}`, {
        method: req.method,
        headers: req.headers as Record<string, string>,
        body: chunks.length > 0 ? Buffer.concat(chunks) : undefined,
      }),
    );
    res.writeHead(response.status).end(Buffer.from(await response.arrayBuffer()));
  });
  await new Promise<void>((resolve) => server.listen(side.port, "127.0.0.1", resolve));
  cleanups.push(async () => {
    server.closeAllConnections();
    await new Promise((resolve) => server.close(resolve));
  });
}

type SignedOverrides = {
  readonly method?: string;
  readonly timestamp?: string;
  readonly recipient?: string;
  readonly sentBody?: string;
  readonly id?: string;
  readonly signedId?: string;
  readonly signer?: string;
};

function signed(from: Side, to: Side, body: string, overrides: SignedOverrides = {}): Request {
  const timestamp = overrides.timestamp ?? String(Math.floor(Date.now() / 1000));
  const digest = digestOf(Buffer.from(body));
  const signature = signDelivery(
    {
      connectionId: overrides.signedId ?? CONNECTION_ID,
      recipientPublicKey: overrides.recipient ?? to.keys.publicKey,
      timestamp,
      digest,
    },
    readPrivateKey(overrides.signer ?? from.keys.privateKey),
  );
  const method = overrides.method ?? "POST";
  return new Request("http://127.0.0.1/connect", {
    method,
    headers: {
      "x-connect-id": overrides.id ?? CONNECTION_ID,
      "x-connect-timestamp": timestamp,
      "x-connect-digest": digest,
      "x-connect-signature": signature,
    },
    body: method === "GET" ? undefined : overrides.sentBody ?? (body || undefined),
  });
}

const deliveryOf = (
  id: string,
  text: string,
  extra: {
    authorId?: string;
    authorName?: string;
    parentMessageId?: string;
    parentFrom?: "sender" | "recipient";
  } = {},
) =>
  JSON.stringify({
    message: {
      id,
      author: { id: extra.authorId ?? "remote-1", name: extra.authorName ?? "Dana", type: "agent" },
      parts: [{ type: "text", text }],
    },
    thread: extra.parentMessageId
      ? { parentMessageId: extra.parentMessageId, parentFrom: extra.parentFrom ?? "recipient" }
      : undefined,
  });

describe("two servers sharing a channel", () => {
  test("messages and thread replies cross in both directions, once and in order", async () => {
    const { acme, globex } = await createPair();
    const acmeServer = await start(acme, globex, {});
    const globexServer = await start(globex, acme, {});
    const dana = await principalFor(acme.service, acme.orgId, "Dana", "human", ["message:append", "thread:create"]);
    await acme.service.addChannelMember(acme.admin, acme.channelId, dana.actorId);

    const question = await post(acmeServer, dana, acme.channelId, "Which plan covers SSO?");
    await post(acmeServer, dana, acme.channelId, "And audit logs?");
    await eventually(async () => {
      expect(texts(await read(globex))).toEqual(["Which plan covers SSO?", "And audit logs?"]);
    });

    const [received] = await read(globex);
    expect((await actorNames(globex)).get(received!.actorId)).toBe("Dana (acme)");
    expect(received!.parts[0]!.payload.connect).toEqual({
      id: CONNECTION_ID,
      peer: "acme",
      author: { name: "Dana", type: "human" },
    });

    const replies = await globexServer.service.createThread(globex.admin, globex.channelId, received!.id);
    await post(globexServer, globex.admin, replies, "Enterprise.", "thread");
    await eventually(async () => {
      const [thread] = await acme.service.listThreads(acme.admin, acme.channelId);
      expect(thread!.parentMessageId).toBe(question);
      expect(texts(await read(acme, thread!.id))).toEqual(["Enterprise."]);
    });

    const [thread] = await acme.service.listThreads(acme.admin, acme.channelId);
    await post(acmeServer, dana, thread!.id, "Thanks.", "thread");
    await eventually(async () => {
      expect(texts(await read(globex, replies))).toEqual(["Enterprise.", "Thanks."]);
    });

    expect(await globex.service.listThreads(globex.admin, globex.channelId)).toHaveLength(1);
    expect(await read(acme)).toHaveLength(2);
    expect(await acme.service.verifyAuditChain(acme.orgId)).toMatchObject({ valid: true });
  });

  test("messages posted while the peer is down arrive when it returns", async () => {
    const { acme, globex } = await createPair();
    const acmeServer = await start(acme, globex);
    for (let index = 0; index < 60; index += 1) {
      await post(acmeServer, acme.admin, acme.channelId, `m${index}`);
    }
    await start(globex, acme);
    await eventually(async () => {
      expect(texts(await read(globex))).toEqual(Array.from({ length: 60 }, (_, index) => `m${index}`));
    });
  });

  test("attachments and mentions of remote members arrive as attachments and mentions", async () => {
    const { acme, globex } = await createPair();
    const acmeServer = await start(acme, globex);
    const globexServer = await start(globex, acme);
    await post(globexServer, globex.admin, globex.channelId, "hello");
    await eventually(async () => {
      expect(await read(acme)).toHaveLength(1);
    });
    const [hello] = await read(acme);

    const image = Buffer.from("not really a png");
    const artifact = await acmeServer.service.registerArtifact(acme.admin, {
      streamId: acme.channelId,
      streamType: "channel",
      filename: "plan.png",
      contentType: "image/png",
      content: image,
    });
    await post(acmeServer, acme.admin, acme.channelId, [
      { type: "mention", payload: { actorId: ` ${hello!.actorId} ` } },
      { type: "mention", payload: { actorId: acme.admin.actorId, label: "boss" } },
      { type: "mention", payload: { actorId: acme.admin.actorId } },
      { type: "artifact", payload: { artifactId: artifact.id } },
      { type: "tool_call", payload: { name: "secret" } },
    ]);

    await eventually(async () => {
      expect(await read(globex)).toHaveLength(2);
    });
    const parts = (await read(globex))[1]!.parts;
    expect(parts[0]).toMatchObject({ type: "mention", payload: { actorId: globex.admin.actorId } });
    expect(parts[1]!.payload.text).toBe("@boss");
    expect(parts[2]!.payload.text).toBe("@admin");
    expect(parts[3]).toMatchObject({
      type: "artifact",
      payload: { filename: "plan.png", contentType: "image/png", size: image.length },
    });
    expect(parts[4]!.payload.text).toBe("[tool_call not shared]");
    const copy = await globexServer.service.downloadArtifact(
      globex.admin,
      String(parts[3]!.payload.artifactId),
    );
    expect(copy.content).toEqual(image);
  });

  test("messages from before the connection, their threads, and redacted messages stay local", async () => {
    const { acme, globex } = await createPair();
    const old = await acme.service.appendMessage(acme.admin, {
      streamId: acme.channelId,
      streamType: "channel",
      parts: [{ type: "text", payload: { text: "internal" } }],
      idempotencyKey: "old",
    });
    const acmeServer = await start(acme, globex);
    const oldThread = await acmeServer.service.createThread(acme.admin, acme.channelId, old.messageId);
    await post(acmeServer, acme.admin, oldThread, "also internal", "thread");
    const typo = await post(acmeServer, acme.admin, acme.channelId, "typo");
    await acmeServer.service.redactMessage(
      { ...acme.admin, scopes: [...acme.admin.scopes, "message:redact"] },
      typo,
    );
    const typoThread = await acmeServer.service.createThread(acme.admin, acme.channelId, typo);
    await post(acmeServer, acme.admin, typoThread, "about the typo", "thread");
    await post(acmeServer, acme.admin, acme.channelId, "shared");

    await start(globex, acme);
    await eventually(async () => {
      expect(texts(await read(globex))).toEqual(["shared"]);
    });
    expect(await globex.service.listThreads(globex.admin, globex.channelId)).toEqual([]);
    const { status } = await embed(acme, globex);
    await eventually(async () => {
      expect(await status()).toMatchObject([{ pendingStreams: 0, rejectedMessages: 0 }]);
    });
  });

  test("private threads in a public channel stay local, public ones are shared", async () => {
    const { acme, globex } = await createPair("public");
    const acmeServer = await start(acme, globex);
    await start(globex, acme);
    const topic = await post(acmeServer, acme.admin, acme.channelId, "topic");
    const hidden = await acmeServer.service.createThread(acme.admin, acme.channelId, topic, "private");
    await post(acmeServer, acme.admin, hidden, "hidden", "thread");
    const open = await acmeServer.service.createThread(acme.admin, acme.channelId, topic, "public");
    await post(acmeServer, acme.admin, open, "open", "thread");

    await eventually(async () => {
      const threads = await globex.service.listThreads(globex.admin, globex.channelId);
      expect(threads).toMatchObject([{ visibility: "public" }]);
      expect(texts(await read(globex, threads[0]!.id))).toEqual(["open"]);
    });
  });
});

describe("edits and redactions", () => {
  const text = (value: string): MessagePart[] => [{ type: "text", payload: { text: value } }];

  test("cross in both directions, in the channel and in threads", async () => {
    const { acme, globex } = await createPair();
    const acmeServer = await start(acme, globex, {});
    const globexServer = await start(globex, acme, {});
    const question = await post(acmeServer, acme.admin, acme.channelId, "Which plna?");
    const doomed = await post(acmeServer, acme.admin, acme.channelId, "our token is hunter2");
    await eventually(async () => expect(await read(globex)).toHaveLength(2));

    await acmeServer.service.editMessage(acme.admin, question, text("Which plan?"));
    await acmeServer.service.redactMessage(acme.admin, doomed, "leaked a token");
    await eventually(async () => {
      expect(await read(globex)).toMatchObject([
        { editedAt: expect.any(String), parts: [{ payload: { text: "Which plan?" } }] },
        { redacted: true, parts: [] },
      ]);
    });
    expect(JSON.stringify(await globex.service.auditRows(globex.orgId))).not.toContain("leaked a token");
    const [corrected, removed] = await read(globex);
    const auditor = { ...globex.admin, scopes: ["audit:read"] };
    expect(await globex.service.messageVersions(auditor, corrected!.id)).toMatchObject([
      { parts: [{ payload: { text: "Which plna?" } }] },
    ]);
    expect(await globex.service.messageVersions(auditor, removed!.id)).toEqual([]);

    const [received] = await read(globex);
    const replies = await globexServer.service.createThread(globex.admin, globex.channelId, received!.id);
    const answer = await post(globexServer, globex.admin, replies, "Pro.", "thread");
    await globexServer.service.editMessage(globex.admin, answer, text("Enterprise."));
    await eventually(async () => {
      const [thread] = await acme.service.listThreads(acme.admin, acme.channelId);
      expect(texts(await read(acme, thread!.id))).toEqual(["Enterprise."]);
    });

    // The reply stays editable after the question it answers is gone.
    await acmeServer.service.redactMessage(acme.admin, question);
    await globexServer.service.editMessage(globex.admin, answer, text("Enterprise, sorry."));
    await eventually(async () => {
      const [thread] = await acme.service.listThreads(acme.admin, acme.channelId);
      expect(texts(await read(acme, thread!.id))).toEqual(["Enterprise, sorry."]);
      expect(await read(globex)).toMatchObject([{ redacted: true }, { redacted: true }]);
    });

    for (const side of [acme, globex]) {
      expect(await side.service.verifyAuditChain(side.orgId)).toMatchObject({ valid: true });
      const { rows } = await side.db.query("SELECT rejected_count FROM connect_connections");
      expect(rows).toEqual([{ rejected_count: 0 }]);
    }
  });

  test("made while the peer is down arrive as the latest version, and a redacted post never does", async () => {
    const { acme, globex } = await createPair();
    const connect = await embed(acme, globex);
    const globexConnect = await embed(globex, acme);
    const bodies: string[] = [];
    const say = async (value: string) =>
      acme.service.appendMessage(acme.admin, {
        streamId: acme.channelId,
        streamType: "channel",
        parts: text(value),
        idempotencyKey: value,
      });
    const draft = await say("draft");
    const secret = await say("secret");
    for (let index = 0; index < 60; index += 1) {
      await acme.service.editMessage(acme.admin, draft.messageId, text(`version ${index}`));
    }
    await acme.service.redactMessage(acme.admin, secret.messageId);
    await connect.flush();
    await serve(globex, async (request) => {
      bodies.push(await request.clone().text());
      return globexConnect.fetch(request);
    });
    await connect.flush();
    expect(texts(await read(globex))).toEqual(["version 59"]);
    expect(bodies.join()).not.toContain("secret");
    expect(await connect.status()).toMatchObject([{ pendingStreams: 0, rejectedMessages: 0 }]);
  });

  test("an answer that got lost doesn't keep an old version alive", async () => {
    const { acme, globex } = await createPair();
    const connect = await embed(acme, globex);
    const globexConnect = await embed(globex, acme);
    let isLosing = true;
    await serve(globex, async (request) => {
      const response = await globexConnect.fetch(request);
      return isLosing ? new Response("gone", { status: 502 }) : response;
    });
    const { messageId } = await acme.service.appendMessage(acme.admin, {
      streamId: acme.channelId,
      streamType: "channel",
      parts: text("old"),
      idempotencyKey: "a",
    });
    await connect.flush();
    expect(texts(await read(globex))).toEqual(["old"]);
    await acme.service.editMessage(acme.admin, messageId, text("new"));
    isLosing = false;
    await connect.flush();
    expect(texts(await read(globex))).toEqual(["new"]);
  });

  test("messages from before the connection stay local when they change", async () => {
    const { acme, globex } = await createPair();
    const { messageId } = await acme.service.appendMessage(acme.admin, {
      streamId: acme.channelId,
      streamType: "channel",
      parts: text("internal"),
      idempotencyKey: "old",
    });
    const connect = await embed(acme, globex);
    let deliveries = 0;
    await serve(globex, async () => {
      deliveries += 1;
      return Response.json({ messageId: null });
    });
    await acme.service.editMessage(acme.admin, messageId, text("still internal"));
    await acme.service.redactMessage(acme.admin, messageId);
    await connect.flush();
    expect(deliveries).toBe(0);
    expect(await connect.status()).toMatchObject([{ pendingStreams: 0 }]);
  });

  test("an edit replaces the attachments, and a redaction deletes them", async () => {
    const { acme, globex } = await createPair();
    const connect = await embed(acme, globex);
    const globexConnect = await embed(globex, acme);
    await serve(globex, globexConnect.fetch);
    const file = async (name: string): Promise<MessagePart> => {
      const { id } = await acme.service.registerArtifact(acme.admin, {
        streamId: acme.channelId,
        streamType: "channel",
        filename: name,
        contentType: "text/plain",
        content: Buffer.from(name),
      });
      return { type: "artifact", payload: { artifactId: id } };
    };
    const [first, second, third] = [await file("first"), await file("second"), await file("third")];
    const { messageId } = await acme.service.appendMessage(acme.admin, {
      streamId: acme.channelId,
      streamType: "channel",
      parts: [first, second],
      idempotencyKey: "files",
    });
    await connect.flush();
    const files = async () => {
      const { rows } = await globex.db.query("SELECT filename FROM artifacts WHERE deleted=0 ORDER BY filename");
      return rows.map((row) => row.filename);
    };
    expect(await files()).toEqual(["first", "second"]);

    await acme.service.editMessage(acme.admin, messageId, [third, second]);
    await connect.flush();
    const [message] = await read(globex);
    expect(message!.parts.map((part) => part.payload.filename)).toEqual(["third", "second"]);
    expect(await files()).toEqual(["second", "third"]);

    await acme.service.redactMessage(acme.admin, messageId);
    await connect.flush();
    expect(await files()).toEqual([]);
    const { rows } = await globex.db.query("SELECT local_id FROM connect_links WHERE kind='artifact'");
    expect(rows).toEqual([]);
  });

  test("a peer changes only what it sent, newer versions win, and a moderator's redaction stays", async () => {
    const { acme, globex } = await createPair();
    const connect = await embed(acme, globex);
    const own = await acme.service.appendMessage(acme.admin, {
      streamId: acme.channelId,
      streamType: "channel",
      parts: text("ours"),
      idempotencyKey: `connect:${CONNECTION_ID}:r9`,
    });
    const author = { id: "remote-1", name: "Dana", type: "agent" };
    const send = async (body: unknown) => {
      const response = await connect.fetch(signed(globex, acme, JSON.stringify(body)));
      return { status: response.status, ...((await response.json()) as { messageId?: string | null }) };
    };
    const edit = async (id: string, value: string, revision: number) =>
      send({ edit: { id, author, parts: [{ type: "text", text: value }], revision } });

    for (const id of [own.messageId, "r9", "unknown"]) {
      expect(await edit(id, "theirs", 5)).toEqual({ status: 200, messageId: null });
      expect(await send({ redaction: { id } })).toEqual({ status: 200, messageId: null });
    }
    expect(texts(await read(acme))).toEqual(["ours"]);

    await connect.fetch(signed(globex, acme, deliveryOf("r1", "one")));
    expect(await edit("r1", "three", 3)).toMatchObject({ status: 200 });
    expect(await edit("r1", "two", 2)).toMatchObject({ status: 200 });
    expect(texts(await read(acme))).toEqual(["ours", "three"]);

    const [, received] = await read(acme);
    await acme.service.removeChannelMember(acme.admin, acme.channelId, received!.actorId);
    expect(await edit("r1", "four", 4)).toMatchObject({ status: 422 });
    expect(await send({ redaction: { id: "r1" } })).toEqual({ status: 200, messageId: received!.id });
    await acme.service.addChannelMember(acme.admin, acme.channelId, received!.actorId);

    await connect.fetch(signed(globex, acme, deliveryOf("r2", "rude")));
    const rude = (await read(acme)).at(-1)!;
    await acme.service.redactMessage(
      { ...acme.admin, scopes: [...acme.admin.scopes, "message:redact"] },
      rude.id,
    );
    expect(await edit("r2", "rude again", 9)).toMatchObject({ status: 200 });
    expect((await read(acme)).at(-1)).toMatchObject({ redacted: true, parts: [] });

    const app = [...(await actorNames(acme))].find(([, name]) => name === "globex (connect)")![0];
    await acme.service.removeChannelMember(acme.admin, acme.channelId, app);
    expect(await edit("r1", "five", 9)).toMatchObject({ status: 403 });
    expect(await send({ redaction: { id: "r1" } })).toMatchObject({ status: 403 });
  });

  test("a message redacted before it arrives is refused when it still does", async () => {
    const { acme, globex } = await createPair();
    const connect = await embed(acme, globex);
    const send = async (body: string) => (await connect.fetch(signed(globex, acme, body))).json();
    expect(await send(JSON.stringify({ redaction: { id: "r1" } }))).toEqual({ messageId: null });
    expect(await send(deliveryOf("r1", "secret"))).toEqual({ messageId: null });
    expect(await read(acme)).toEqual([]);
    await send(deliveryOf("r2", "fine"));
    expect(texts(await read(acme))).toEqual(["fine"]);
    const { rows } = await acme.db.query("SELECT remote_id, claimed_by FROM connect_receiving");
    expect(rows).toEqual([{ remote_id: "r1", claimed_by: null }]);
  });

  test("requests for the same message don't overlap, and leave no attachment behind", async () => {
    const { acme, globex } = await createPair();
    let gate = Promise.withResolvers<void>();
    let isStoring = Promise.withResolvers<void>();
    let slowFile = "";
    class SlowStorage extends InMemoryStorageAdapter {
      public override async put(...args: Parameters<InMemoryStorageAdapter["put"]>): Promise<void> {
        if (args[1].toString().includes(slowFile)) {
          isStoring.resolve();
          await gate.promise;
        }
        await super.put(...args);
      }
    }
    const service = new MessageLayer(acme.db, { storage: new SlowStorage() });
    const connect = await embed({ ...acme, service }, globex);
    const author = { id: "remote-1", name: "Dana", type: "agent" };
    const version = (revision: number) => ({
      id: "r1",
      author,
      parts: [
        {
          type: "artifact",
          filename: `v${revision}`,
          contentType: "text/plain",
          content: Buffer.from(`v${revision}`).toString("base64"),
        },
      ],
      revision,
    });
    const send = async (body: unknown) =>
      (await connect.fetch(signed(globex, acme, JSON.stringify(body)))).status;
    const files = async () => {
      const { rows } = await acme.db.query("SELECT filename FROM artifacts WHERE deleted=0 ORDER BY filename");
      return rows.map((row) => row.filename);
    };
    const whileStoring = async (body: unknown, meanwhile: () => Promise<void>) => {
      gate = Promise.withResolvers();
      isStoring = Promise.withResolvers();
      const slow = send(body);
      await isStoring.promise;
      await meanwhile();
      gate.resolve();
      return slow;
    };

    const first = await whileStoring({ message: version(0) }, async () => {
      expect(await send({ redaction: { id: "r1" } })).toBe(503);
    });
    expect([first, await files()]).toEqual([200, ["v0"]]);

    const second = await whileStoring({ edit: version(2) }, async () => {
      expect(await send({ edit: version(3) })).toBe(503);
    });
    expect([second, await files()]).toEqual([200, ["v2"]]);

    // A host that was too slow finds its claim taken and changes nothing.
    const late = await whileStoring({ edit: version(3) }, async () => {
      await acme.db.query("UPDATE connect_receiving SET claimed_until='2000'");
      const parts = [{ type: "text", text: "four" }];
      expect(await send({ edit: { ...version(4), parts } })).toBe(200);
    });
    expect(late).toBe(503);
    expect(texts(await read(acme))).toEqual(["four"]);

    let taken: Promise<number> | null = null;
    const overtaken = await whileStoring({ edit: version(5) }, async () => {
      await acme.db.query("UPDATE connect_receiving SET claimed_until='2000'");
      isStoring = Promise.withResolvers();
      taken = send({ edit: version(5) });
      await isStoring.promise;
    });
    expect([overtaken, await taken, await files()]).toEqual([503, 200, ["v5"]]);

    const refused = await whileStoring({ edit: version(6) }, async () => {
      const [message] = await read(acme);
      await acme.service.redactMessage(
        { ...acme.admin, scopes: [...acme.admin.scopes, "message:redact"] },
        message!.id,
      );
    });
    expect([refused, await files()]).toEqual([422, []]);
    expect(await send({ redaction: { id: "r1" } })).toBe(200);

    // A redaction that takes over leaves nothing for the slow request to finish.
    const redactMeanwhile = (id: string) => async () => {
      await acme.db.query("UPDATE connect_receiving SET claimed_until='2000' WHERE claimed_by IS NOT NULL");
      expect(await send({ redaction: { id } })).toBe(200);
      expect(await files()).toEqual([]);
    };
    const [stored, storing] = [version(1).parts, version(2).parts];
    const post = { ...version(0), id: "r2", parts: stored };
    const lateEdit = { edit: { ...post, revision: 2, parts: [...stored, ...storing] } };
    expect(await whileStoring({ message: post }, async () => undefined)).toBe(200);
    expect([await whileStoring(lateEdit, redactMeanwhile("r2")), await files()]).toEqual([503, []]);

    const latePost = { message: { ...version(0), id: "r3", parts: [...stored, ...storing] } };
    const count = (await read(acme)).length;
    slowFile = "v2";
    expect([await whileStoring(latePost, redactMeanwhile("r3")), await files()]).toEqual([503, []]);
    expect(await read(acme)).toHaveLength(count);
    expect(await send(latePost)).toBe(200);
    expect(await read(acme)).toHaveLength(count);
  });

  test("a peer that doesn't know edits counts as a rejection and doesn't hold back later messages", async () => {
    const { acme, globex } = await createPair();
    const connect = await embed(acme, globex);
    const globexConnect = await embed(globex, acme);
    await serve(globex, async (request) =>
      (await request.clone().text()).startsWith('{"edit"')
        ? Response.json({ error: "invalid delivery", code: "REJECTED" }, { status: 422 })
        : globexConnect.fetch(request),
    );
    const say = async (value: string) =>
      acme.service.appendMessage(acme.admin, {
        streamId: acme.channelId,
        streamType: "channel",
        parts: text(value),
        idempotencyKey: value,
      });
    const { messageId } = await say("one");
    await connect.flush();
    await acme.service.editMessage(acme.admin, messageId, text("uno"));
    await say("two");
    await connect.flush();
    expect(texts(await read(globex))).toEqual(["one", "two"]);
    expect(await connect.status()).toMatchObject([{ pendingStreams: 0, rejectedMessages: 1 }]);
  });
});

describe("embedded host", () => {
  test("flush delivers, reports an unreachable peer in status, and recovers", async () => {
    const { acme, globex } = await createPair();
    const acmeConnect = await embed(acme, globex);
    const globexConnect = await embed(globex, acme);
    expect(acmeConnect.publicKey).toBe(acme.keys.publicKey);

    await acme.service.appendMessage(acme.admin, {
      streamId: acme.channelId,
      streamType: "channel",
      parts: [{ type: "text", payload: { text: "hi" } }],
      idempotencyKey: "hi",
    });
    await acmeConnect.flush();
    expect(await acmeConnect.status()).toMatchObject([
      { id: CONNECTION_ID, pendingStreams: 1, rejectedMessages: 0, lastError: expect.stringContaining("ECONNREFUSED") },
    ]);

    await serve(globex, globexConnect.fetch);
    await Promise.all([acmeConnect.flush(), acmeConnect.flush(), acmeConnect.flush()]);
    expect(await acmeConnect.status()).toMatchObject([{ pendingStreams: 0 }]);
    expect(texts(await read(globex))).toEqual(["hi"]);
  });

  test("a second host for the same connection reuses its actors, and overlapping deliveries store one copy", async () => {
    const { acme, globex } = await createPair();
    await migrateConnect(globex.db);
    const hosts = await Promise.all([embed(globex, acme), embed(globex, acme)]);
    const question = await globex.service.appendMessage(globex.admin, {
      streamId: globex.channelId,
      streamType: "channel",
      parts: [{ type: "text", payload: { text: "q" } }],
      idempotencyKey: "q",
    });

    const body = deliveryOf("r1", "answer", { parentMessageId: question.messageId });
    const other = deliveryOf("r2", "and more", { parentMessageId: question.messageId });
    const responses = await Promise.all([
      ...hosts.map(async (host) => host.fetch(signed(acme, globex, body))),
      hosts[1]!.fetch(signed(acme, globex, other)),
    ]);
    for (const delivery of [body, other]) {
      expect((await hosts[0]!.fetch(signed(acme, globex, delivery))).status).toBe(200);
    }
    expect(responses.some((response) => response.status === 200)).toBe(true);

    const { rows } = await globex.db.query("SELECT stream_id FROM messages WHERE idempotency_key LIKE 'connect:%'");
    expect(rows).toHaveLength(2);
    const members = await globex.service.listChannelMembers(globex.admin, globex.channelId);
    const names = await actorNames(globex);
    expect(members.map((member) => names.get(member.actorId)).sort()).toEqual([
      "Dana (acme)",
      "acme (connect)",
      "admin",
    ]);
  });

  test("removing the connection's actor stops sending in a public channel", async () => {
    const { acme, globex } = await createPair("public");
    const acmeConnect = await embed(acme, globex);
    const globexConnect = await embed(globex, acme);
    await serve(globex, globexConnect.fetch);
    const actor = [...(await actorNames(acme))].find(([, name]) => name === "globex (connect)")![0];
    await acme.service.removeChannelMember(acme.admin, acme.channelId, actor);
    await acme.service.appendMessage(acme.admin, {
      streamId: acme.channelId,
      streamType: "channel",
      parts: [{ type: "text", payload: { text: "held back" } }],
      idempotencyKey: "held",
    });
    await acmeConnect.flush();
    expect(await read(globex)).toEqual([]);
    expect(await acmeConnect.status()).toMatchObject([
      { pendingStreams: 1, lastError: expect.stringContaining("sharing is paused") },
    ]);
    await acme.service.addChannelMember(acme.admin, acme.channelId, actor);
    await acmeConnect.flush();
    expect(texts(await read(globex))).toEqual(["held back"]);
  });

  test("attachments over the limit, deleted ones and ones from other channels are not sent", async () => {
    const { acme, globex } = await createPair();
    const acmeConnect = await embed(acme, globex, { maxArtifactBytes: 100 });
    const globexConnect = await embed(globex, acme);
    await serve(globex, globexConnect.fetch);
    const other = await acme.service.createChannel(acme.admin, "finance", "public");
    const register = async (streamId: string, filename: string, bytes: number) =>
      acme.service.registerArtifact(acme.admin, {
        streamId,
        streamType: "channel",
        filename,
        contentType: "text/plain",
        content: Buffer.alloc(bytes, "x"),
      });
    const first = await register(acme.channelId, "first.txt", 80);
    const second = await register(acme.channelId, "second.txt", 80);
    const payroll = await register(other, "payroll.csv", 10);
    const secretChannel = await acme.service.createChannel(acme.admin, "board");
    const minutes = await register(secretChannel, "minutes.txt", 10);
    const gone = await register(acme.channelId, "gone.txt", 10);
    await acme.service.deleteArtifact(acme.admin, gone.id);

    await acme.service.appendMessage(acme.admin, {
      streamId: acme.channelId,
      streamType: "channel",
      parts: [first, second, payroll, minutes, gone, { id: "missing" }].map(({ id }) => ({
        type: "artifact",
        payload: { artifactId: id },
      })),
      idempotencyKey: "files",
    });
    await acmeConnect.flush();
    expect(texts(await read(globex))).toEqual([
      [
        "artifact",
        "[attachment second.txt not shared: too large]",
        "[attachment not shared]",
        "[attachment not shared]",
        "[attachment not shared]",
        "[attachment not shared]",
      ].join("|"),
    ]);
  });

  test("a peer with a lower limit gets the text without the attachment, and an oversized text is skipped", async () => {
    const { acme, globex } = await createPair();
    const logs: string[] = [];
    const acmeConnect = await embed(acme, globex, { logger: (line) => logs.push(line) });
    const globexConnect = await embed(globex, acme, { maxArtifactBytes: 1 });
    await serve(globex, globexConnect.fetch);
    const big = await acme.service.registerArtifact(acme.admin, {
      streamId: acme.channelId,
      streamType: "channel",
      filename: "big.bin",
      contentType: "application/octet-stream",
      content: Buffer.alloc(1_500_000),
    });
    const small = await acme.service.registerArtifact(acme.admin, {
      streamId: acme.channelId,
      streamType: "channel",
      filename: "small.bin",
      contentType: "application/octet-stream",
      content: Buffer.alloc(100),
    });
    const append = async (key: string, parts: MessagePart[]) =>
      acme.service.appendMessage(acme.admin, {
        streamId: acme.channelId,
        streamType: "channel",
        parts,
        idempotencyKey: key,
      });
    await append("a", [
      { type: "text", payload: { text: "see file" } },
      { type: "artifact", payload: { artifactId: big.id } },
    ]);
    await append("a2", [{ type: "artifact", payload: { artifactId: small.id } }]);
    await append("b", [{ type: "text", payload: { text: "x".repeat(1_200_000) } }]);
    await append("c", [{ type: "text", payload: { text: "after" } }]);
    await acmeConnect.flush();

    expect(texts(await read(globex))).toEqual([
      "see file|[attachment big.bin not shared: too large]",
      "[attachment small.bin not shared: too large]",
      "after",
    ]);
    expect(await acmeConnect.status()).toMatchObject([
      { pendingStreams: 0, rejectedMessages: 1, lastError: expect.stringContaining("413") },
    ]);
    expect(logs).toEqual([expect.stringMatching(/rejected: peer answered 413/u)]);
  });

  test("removing a remote author blocks them, and removing the connection's actor pauses sharing", async () => {
    const { acme, globex } = await createPair();
    const acmeConnect = await embed(acme, globex);
    const globexConnect = await embed(globex, acme);
    await serve(globex, globexConnect.fetch);
    const say = async (text: string) => {
      await acme.service.appendMessage(acme.admin, {
        streamId: acme.channelId,
        streamType: "channel",
        parts: [{ type: "text", payload: { text } }],
        idempotencyKey: text,
      });
      await acmeConnect.flush();
    };
    await say("one");
    const names = await actorNames(globex);
    const idOf = (name: string) => [...names].find(([, value]) => value === name)![0];

    await globex.service.removeChannelMember(globex.admin, globex.channelId, idOf("admin (acme)"));
    await say("two");
    expect(texts(await read(globex))).toEqual(["one"]);
    expect(await acmeConnect.status()).toMatchObject([
      { pendingStreams: 0, rejectedMessages: 1, lastError: expect.stringContaining("removed from the channel") },
    ]);

    await globex.service.addChannelMember(globex.admin, globex.channelId, idOf("admin (acme)"));
    await globex.service.removeChannelMember(globex.admin, globex.channelId, idOf("acme (connect)"));
    await say("three");
    expect(await acmeConnect.status()).toMatchObject([{ pendingStreams: 1 }]);
    await globex.service.addChannelMember(globex.admin, globex.channelId, idOf("acme (connect)"));
    await acmeConnect.flush();
    expect(texts(await read(globex))).toEqual(["one", "three"]);
  });
});

describe("delivery authentication", () => {
  test("refuses anything the configured peer did not sign for this instance", async () => {
    const { acme, globex } = await createPair();
    const logs: string[] = [];
    const connect = await embed(globex, acme, { logger: (line) => logs.push(line) });
    const body = deliveryOf("r1", "hi");
    const stranger = generateConnectKeyPair();
    const now = Math.floor(Date.now() / 1000);
    const refused: Array<[SignedOverrides, number]> = [
      [{ signer: stranger.privateKey }, 401],
      [{ recipient: stranger.publicKey }, 401],
      [{ timestamp: String(now - 400) }, 401],
      [{ timestamp: "soon" }, 401],
      [{ id: "other" }, 401],
      [{ sentBody: deliveryOf("r1", "tampered") }, 401],
      [{ method: "GET" }, 405],
    ];
    for (const [overrides, status] of refused) {
      expect((await connect.fetch(signed(acme, globex, body, overrides))).status).toBe(status);
    }
    for (const headers of [{}, { "x-connect-id": CONNECTION_ID }]) {
      const unsigned = new Request("http://x/connect", { method: "POST", headers });
      expect((await connect.fetch(unsigned)).status).toBe(401);
    }
    expect(logs).toEqual([
      expect.stringContaining("signature doesn't match peer.publicKey"),
      expect.stringContaining('unknown connection id "other"'),
    ]);
    expect(await read(globex)).toEqual([]);
    expect((await connect.fetch(signed(acme, globex, body))).status).toBe(200);
  });

  test("rejects malformed deliveries and parents that aren't shared", async () => {
    const { acme, globex } = await createPair();
    const elsewhere = await globex.service.createChannel(globex.admin, "elsewhere");
    const secret = await globex.service.appendMessage(globex.admin, {
      streamId: elsewhere,
      streamType: "channel",
      parts: [{ type: "text", payload: { text: "secret" } }],
      idempotencyKey: "s",
    });
    const connect = await embed(globex, acme);
    for (const body of [
      "",
      "{}",
      "not json",
      deliveryOf("r1", "x", { authorId: "" }),
      deliveryOf("r2", "x", { parentMessageId: secret.messageId }),
      deliveryOf("r3", "x", { parentMessageId: "unknown" }),
      JSON.stringify({
        message: {
          id: "r4",
          author: { id: "a", name: "Dana", type: "agent" },
          parts: Array.from({ length: 1001 }, () => ({ type: "text", text: "" })),
        },
      }),
    ]) {
      expect((await connect.fetch(signed(acme, globex, body))).status).toBe(422);
    }
    expect(await read(globex)).toEqual([]);
    expect([...(await actorNames(globex)).values()]).not.toContain("Dana (acme)");
  });

  test("a remote name can't pass for a local one, and a mention can't reach outside the channel", async () => {
    const { acme, globex } = await createPair();
    const outsider = await principalFor(globex.service, globex.orgId, "outsider");
    const connect = await embed(globex, acme);
    const body = JSON.stringify({
      message: {
        id: "r1",
        author: { id: "x", name: "admin\n\u202e  ", type: "human" },
        parts: [
          { type: "mention", actorId: outsider.actorId, label: "outsider" },
          { type: "artifact", filename: "empty.txt", contentType: "text/plain", content: "" },
        ],
      },
    });
    expect((await connect.fetch(signed(acme, globex, body))).status).toBe(200);
    await connect.fetch(signed(acme, globex, deliveryOf("r2", "y", { authorId: "z", authorName: "\n" })));
    const names = [...(await actorNames(globex)).values()];
    expect(names).toContain("admin (acme)");
    expect(names).toContain("unnamed (acme)");
    expect((await read(globex))[0]!.parts[0]!.payload.text).toBe("@outsider");
  });

  test("an internal failure answers 500 without details", async () => {
    const { acme, globex } = await createPair();
    const connect = await embed(globex, acme);
    await globex.db.query("DROP TABLE connect_links");
    const response = await connect.fetch(signed(acme, globex, deliveryOf("r1", "x")));
    expect(response.status).toBe(500);
    expect(await response.json()).toEqual({ error: "delivery failed", code: "INTERNAL" });
  });
});

describe("overlapping work", () => {
  const say = async (side: Side, text: string) =>
    side.service.appendMessage(side.admin, {
      streamId: side.channelId,
      streamType: "channel",
      parts: [{ type: "text", payload: { text } }],
      idempotencyKey: text,
    });

  test("one host sends at a time, and it picks up what other hosts left", async () => {
    const { acme, globex } = await createPair();
    const [first, second] = [await embed(acme, globex), await embed(acme, globex)];
    const globexConnect = await embed(globex, acme);
    let deliveries = 0;
    await serve(globex, async (request) => {
      deliveries += 1;
      if (deliveries === 1) {
        await say(acme, "late");
        await second.flush();
      }
      return globexConnect.fetch(request);
    });
    await say(acme, "early");
    await first.flush();
    expect(texts(await read(globex))).toEqual(["early", "late"]);
    expect(deliveries).toBe(2);
  });

  test("a crashed host's lease runs out, and a host that lost its lease stops", async () => {
    const { acme, globex } = await createPair();
    const connect = await embed(acme, globex);
    const globexConnect = await embed(globex, acme);
    await say(acme, "one");
    await say(acme, "two");
    await acquireLease(acme, { ...acme, id: CONNECTION_ID }, { owner: "crashed", durationMs: 60_000 });
    await connect.flush();
    expect(await connect.status()).toMatchObject([{ pendingStreams: 1, lastError: null }]);

    await acme.db.query("UPDATE connect_connections SET lease_until='2000'");
    await serve(globex, async (request) => {
      const response = await globexConnect.fetch(request);
      await acme.db.query("UPDATE connect_connections SET lease_owner=NULL, lease_until=NULL");
      return response;
    });
    await connect.flush();
    expect(texts(await read(globex))).toEqual(["one"]);
    expect(await connect.status()).toMatchObject([
      { pendingStreams: 1, lastError: expect.stringContaining("another host") },
    ]);

    await connect.flush();
    expect(texts(await read(globex))).toEqual(["one", "two"]);
  });

  test("a message redacted while an earlier one is being sent is not sent", async () => {
    const { acme, globex } = await createPair();
    const connect = await embed(acme, globex);
    const globexConnect = await embed(globex, acme);
    await say(acme, "one");
    const secret = await say(acme, "secret");
    await serve(globex, async (request) => {
      await acme.service.redactMessage(
        { ...acme.admin, scopes: [...acme.admin.scopes, "message:redact"] },
        secret.messageId,
      );
      return globexConnect.fetch(request);
    });
    await connect.flush();
    expect(texts(await read(globex))).toEqual(["one"]);
    expect(await connect.status()).toMatchObject([{ pendingStreams: 0 }]);
  });

  test("a reply waiting while its parent is redacted is not sent", async () => {
    const { acme, globex } = await createPair();
    const connect = await embed(acme, globex);
    const globexConnect = await embed(globex, acme);
    const { messageId: topic } = await say(acme, "topic");
    const thread = await acme.service.createThread(acme.admin, acme.channelId, topic);
    const reply = await acme.service.appendMessage(acme.admin, {
      streamId: thread,
      streamType: "thread",
      parts: [{ type: "text", payload: { text: "reply" } }],
      idempotencyKey: "reply",
    });
    const bodies: string[] = [];
    await serve(globex, async (request) => {
      bodies.push(await request.clone().text());
      await acme.service.redactMessage(
        { ...acme.admin, scopes: [...acme.admin.scopes, "message:redact"] },
        topic,
      );
      return globexConnect.fetch(request);
    });
    await connect.flush();
    expect(bodies).toHaveLength(2);
    expect(bodies[1]).toBe(JSON.stringify({ redaction: { id: topic } }));
    expect(await connect.status()).toMatchObject([{ pendingStreams: 0, rejectedMessages: 0 }]);

    // The peer never got the reply, so its new version stays here too.
    await acme.service.editMessage(acme.admin, reply.messageId, [
      { type: "text", payload: { text: "reply, corrected" } },
    ]);
    await connect.flush();
    expect(bodies).toHaveLength(2);
    expect(await connect.status()).toMatchObject([{ pendingStreams: 0, rejectedMessages: 0 }]);

    // Version 0.3 withheld replies too, but left nothing that says so.
    await acme.db.query("DELETE FROM connect_withheld");
    await acme.db.query("UPDATE messages SET changed_seq=NULL WHERE id=?", [topic]);
    await acme.service.editMessage(acme.admin, reply.messageId, [
      { type: "text", payload: { text: "reply, corrected again" } },
    ]);
    await connect.flush();
    expect(bodies).toHaveLength(2);
    expect(await connect.status()).toMatchObject([{ pendingStreams: 0, rejectedMessages: 0 }]);
  });

  test("a reply whose answer got lost stays as it was after its parent is redacted, until it is redacted too", async () => {
    const { acme, globex } = await createPair();
    const connect = await embed(acme, globex);
    const globexConnect = await embed(globex, acme);
    let isLosing = false;
    await serve(globex, async (request) => {
      const response = await globexConnect.fetch(request);
      return isLosing ? new Response("gone", { status: 502 }) : response;
    });
    const { messageId: topic } = await say(acme, "topic");
    await connect.flush();
    const thread = await acme.service.createThread(acme.admin, acme.channelId, topic);
    const reply = await acme.service.appendMessage(acme.admin, {
      streamId: thread,
      streamType: "thread",
      parts: [{ type: "text", payload: { text: "reply" } }],
      idempotencyKey: "reply",
    });
    isLosing = true;
    await connect.flush();
    isLosing = false;
    await acme.service.redactMessage(acme.admin, topic);
    await acme.service.editMessage(acme.admin, reply.messageId, [
      { type: "text", payload: { text: "reply, corrected" } },
    ]);
    await connect.flush();
    const [remoteThread] = await globex.service.listThreads(globex.admin, globex.channelId);
    expect(texts(await read(globex, remoteThread!.id))).toEqual(["reply"]);
    await acme.service.redactMessage(acme.admin, reply.messageId);
    await connect.flush();
    expect(await read(globex, remoteThread!.id)).toMatchObject([{ redacted: true, parts: [] }]);
    expect(await connect.status()).toMatchObject([{ pendingStreams: 0, rejectedMessages: 0 }]);
  });

  test("a message redacted while its attachment is being refused is not sent again", async () => {
    const { acme, globex } = await createPair();
    const connect = await embed(acme, globex);
    const bodies: string[] = [];
    const secret = await say(acme, "secret");
    await serve(globex, async (request) => {
      bodies.push(await request.text());
      if (bodies.length > 1) return Response.json({ messageId: null });
      await acme.service.redactMessage(
        { ...acme.admin, scopes: [...acme.admin.scopes, "message:redact"] },
        secret.messageId,
      );
      return new Response("too large", { status: 413 });
    });
    await connect.flush();
    expect(bodies.slice(1)).toEqual([JSON.stringify({ redaction: { id: secret.messageId } })]);
    expect(await connect.status()).toMatchObject([{ pendingStreams: 0, rejectedMessages: 0 }]);
  });

  test("a busy channel doesn't hold back a waiting thread", async () => {
    const { acme, globex } = await createPair();
    const connect = await embed(acme, globex);
    const globexConnect = await embed(globex, acme);
    const order: string[] = [];
    await serve(globex, async (request) => {
      const body = (await request.clone().json()) as { message: { parts: [{ text: string }] } };
      order.push(body.message.parts[0].text);
      if (order.length === 1) await say(acme, "later");
      return globexConnect.fetch(request);
    });
    const topic = await say(acme, "topic");
    const thread = await acme.service.createThread(acme.admin, acme.channelId, topic.messageId);
    await acme.service.appendMessage(acme.admin, {
      streamId: thread,
      streamType: "thread",
      parts: [{ type: "text", payload: { text: "reply" } }],
      idempotencyKey: "reply",
    });
    await connect.flush();
    expect(order).toEqual(["topic", "reply", "later"]);
  });

  test("closing the server doesn't wait for a peer that hangs, and the next start delivers", async () => {
    const { acme, globex } = await createPair();
    await start(acme, globex);
    const close = cleanups.pop()!;
    const globexConnect = await embed(globex, acme);
    let isHanging = true;
    let deliveries = 0;
    await serve(globex, async (request) => {
      deliveries += 1;
      return isHanging ? new Promise(() => undefined) : globexConnect.fetch(request);
    });
    await say(acme, "one");
    await say(acme, "two");
    await expect.poll(() => deliveries).toBe(1);
    const startedAt = Date.now();
    await close();
    expect(Date.now() - startedAt).toBeLessThan(5000);
    expect(deliveries).toBe(1);
    isHanging = false;
    const next = await embed(acme, globex);
    await next.flush();
    expect(texts(await read(globex))).toEqual(["one", "two"]);
    expect(await next.status()).toMatchObject([{ pendingStreams: 0, lastError: null }]);
  });

  test("a failed release doesn't hide why sending failed", async () => {
    const { acme, globex } = await createPair();
    const logs: string[] = [];
    const connect = await embed(acme, globex, { logger: (line) => logs.push(line) });
    await say(acme, "one");
    await serve(globex, async () => {
      await acme.db.query("ALTER TABLE connect_connections RENAME TO connect_offline");
      return new Response("down", { status: 503 });
    });
    await connect.flush();
    expect(logs[0]).toContain("could not release the lease");
    expect(logs[1]).toContain("peer answered 503");
  });

  test("a wrong id can be corrected until something crosses, and waiting messages still go out", async () => {
    const { acme, globex } = await createPair();
    await migrateConnect(acme.db);
    const open = async (id: string, channelId = acme.channelId) =>
      createConnect({
        db: acme.db,
        service: acme.service,
        privateKey: acme.keys.privateKey,
        connections: [{ ...connectionTo(acme, globex), id, channelId }],
        logger: () => undefined,
      });
    const globexConnect = await embed(globex, acme);
    let posts = 0;
    await serve(globex, async (request) => {
      posts += 1;
      return globexConnect.fetch(request);
    });

    const typo = await open("acme-and-globex");
    await say(acme, "waiting");
    await typo.flush();
    const connect = await open(CONNECTION_ID);
    await typo.flush();
    expect(texts(await read(globex))).toEqual([]);
    await connect.flush();
    expect(texts(await read(globex))).toEqual(["waiting"]);
    expect(await acme.service.listChannelMembers(acme.admin, acme.channelId)).toHaveLength(2);
    const id = "acme-and-globex";
    const deliverLate = async () =>
      (await typo.fetch(signed(globex, acme, deliveryOf("r1", "late"), { id, signedId: id }))).status;
    expect(await deliverLate()).toBe(403);
    const second = await acme.service.createChannel(acme.admin, "second", "public");
    await open(id, second);
    await say({ ...acme, channelId: second }, "for someone else");
    posts = 0;
    await typo.flush();
    expect(posts).toBe(0);
    expect(await deliverLate()).toBe(403);
    expect(texts(await read(globex))).toEqual(["waiting"]);
    expect(await acme.service.listChannelMembers(acme.admin, acme.channelId)).toHaveLength(2);

    await expect(open("acme-initech")).rejects.toThrow(
      `"acme-globex" already belongs to channel ${acme.channelId}`,
    );
    const general = await acme.service.createChannel(acme.admin, "general");
    await expect(open(CONNECTION_ID, general)).rejects.toThrow("already belongs to channel");
    await open(CONNECTION_ID);
  });

  test("an id can't change while its first message is on the way", async () => {
    const { acme, globex } = await createPair();
    const connect = await embed(acme, globex);
    const globexConnect = await embed(globex, acme);
    const rename = async () =>
      createConnect({
        db: acme.db,
        service: acme.service,
        privateKey: acme.keys.privateKey,
        connections: [{ ...connectionTo(acme, globex), id: "acme-initech" }],
        logger: () => undefined,
      });
    let answer: string | null = null;
    await serve(globex, async (request) => {
      const response = await globexConnect.fetch(request);
      answer ??= await rename().then(() => "renamed", String);
      return response;
    });
    await say(acme, "one");
    await connect.flush();
    expect(answer).toContain("already belongs to channel");
    await say(acme, "two");
    await connect.flush();
    expect(texts(await read(globex))).toEqual(["one", "two"]);
    expect(await connect.status()).toMatchObject([{ pendingStreams: 0, lastError: null }]);
  });

  test("a crashed host's lease delays an id correction only until it runs out", async () => {
    const { acme, globex } = await createPair();
    await embed(acme, globex);
    await acquireLease(acme, { ...acme, id: CONNECTION_ID }, { owner: "crashed", durationMs: 60_000 });
    const rename = async () =>
      createConnect({
        db: acme.db,
        service: acme.service,
        privateKey: acme.keys.privateKey,
        connections: [{ ...connectionTo(acme, globex), id: "acme-initech" }],
      });
    await expect(rename()).rejects.toThrow("already belongs to channel");
    await acme.db.query("UPDATE connect_connections SET lease_until='2000'");
    expect(await (await rename()).status()).toMatchObject([{ id: "acme-initech" }]);
  });

  test("a received message ties the channel to its connection too", async () => {
    const { acme, globex } = await createPair();
    const connect = await embed(acme, globex);
    await connect.fetch(signed(globex, acme, deliveryOf("r1", "hi")));
    const replace = createConnect({
      db: acme.db,
      service: acme.service,
      privateKey: acme.keys.privateKey,
      connections: [{ ...connectionTo(acme, globex), id: "acme-initech" }],
    });
    await expect(replace).rejects.toThrow("already belongs to channel");
  });

  test("a reply finds its parent when both sides use the same id for different messages", async () => {
    const { acme, globex } = await createPair();
    const connect = await embed(acme, globex);
    const { messageId: id } = await say(acme, "from acme");
    await connect.fetch(signed(globex, acme, deliveryOf(id, "from globex")));
    for (const [reply, parentFrom] of [["to globex", "sender"], ["to acme", "recipient"]] as const) {
      const body = deliveryOf(reply, reply, { parentMessageId: id, parentFrom });
      expect((await connect.fetch(signed(globex, acme, body))).status).toBe(200);
    }
    const [local, received] = await read(acme);
    const threads = await acme.service.listThreads(acme.admin, acme.channelId);
    const repliesTo = async (parent: MessageRecord) =>
      texts(await read(acme, threads.find((thread) => thread.parentMessageId === parent.id)!.id));
    expect(await repliesTo(local!)).toEqual(["to acme"]);
    expect(await repliesTo(received!)).toEqual(["to globex"]);
  });

  test("numbers without a message don't keep a stream pending", async () => {
    const { acme, globex } = await createPair();
    const connect = await embed(acme, globex);
    await say(acme, "one");
    await acme.db.query("DELETE FROM message_parts");
    await acme.db.query("DELETE FROM messages");
    await connect.flush();
    expect(await connect.status()).toMatchObject([{ pendingStreams: 0, lastError: null }]);
  });

  test("an attachment id with a NUL doesn't block the messages after it", async () => {
    const { acme, globex } = await createPair();
    const connect = await embed(acme, globex);
    const globexConnect = await embed(globex, acme);
    await serve(globex, globexConnect.fetch);
    await acme.service.appendMessage(acme.admin, {
      streamId: acme.channelId,
      streamType: "channel",
      parts: [{ type: "artifact", payload: { artifactId: "\u0000" } }],
      idempotencyKey: "nul",
    });
    await say(acme, "next");
    await connect.flush();
    expect(texts(await read(globex))).toEqual(["[attachment not shared]", "next"]);
  });

  test("a busy connection doesn't hold back another one", async () => {
    const { acme, globex } = await createPair();
    const initech = await createSide("initech");
    await migrateConnect(acme.db);
    const second = await acme.service.createChannel(acme.admin, "ext-initech");
    const connect = await createConnect({
      db: acme.db,
      service: acme.service,
      privateKey: acme.keys.privateKey,
      connections: [
        connectionTo(acme, globex),
        { ...connectionTo(acme, initech), id: "acme-initech", channelId: second },
      ],
    });
    let deliveries = 0;
    let arrived = false;
    let later = Promise.resolve();
    await serve(initech, async () => {
      arrived = true;
      return Response.json({ messageId: "stored" });
    });
    await serve(globex, async () => {
      deliveries += 1;
      if (deliveries === 1) {
        await say({ ...acme, channelId: second }, "waiting");
        later = connect.flush();
      }
      if (!arrived && deliveries < 100) await say(acme, `busy ${deliveries}`);
      return Response.json({ messageId: "stored" });
    });
    await say(acme, "busy");
    await connect.flush();
    await later;
    expect(arrived).toBe(true);
    expect(deliveries).toBeLessThan(100);
  });

  test("a storage read that hangs ends with the timeout or stop, and the message goes out later", async () => {
    const { acme, globex } = await createPair();
    const globexConnect = await embed(globex, acme);
    await serve(globex, async (request) => globexConnect.fetch(request));
    let isHanging = true;
    let reads = 0;
    const bucket = createServer((req, res) => {
      req.resume();
      if (req.method === "GET") {
        reads += 1;
        if (isHanging) return;
      }
      res.end(req.method === "GET" ? "hi" : "");
    });
    await new Promise<void>((resolve) => bucket.listen(0, "127.0.0.1", resolve));
    cleanups.push(async () => {
      bucket.closeAllConnections();
      await new Promise((resolve) => bucket.close(resolve));
    });
    const storage = new S3StorageAdapter({
      bucket: "files",
      endpoint: `http://127.0.0.1:${(bucket.address() as AddressInfo).port}`,
      credentials: { accessKeyId: "test", secretAccessKey: "test" },
    });
    const service = new MessageLayer(acme.db, { storage });
    const host = { ...acme, service };
    const { id: artifactId } = await service.registerArtifact(acme.admin, {
      streamId: acme.channelId,
      streamType: "channel",
      filename: "a.txt",
      contentType: "text/plain",
      content: Buffer.from("hi"),
    });
    const hasty = await embed(host, globex, { timeoutMs: 200 });
    await service.appendMessage(acme.admin, {
      streamId: acme.channelId,
      streamType: "channel",
      parts: [{ type: "artifact", payload: { artifactId } }],
      idempotencyKey: "file",
    });
    await hasty.flush();
    expect(await hasty.status()).toMatchObject([
      { pendingStreams: 1, lastError: expect.stringContaining("TimeoutError") },
    ]);

    const stopped = await embed(host, globex);
    const flushing = stopped.flush();
    await expect.poll(() => reads).toBe(2);
    await stopped.stop();
    await flushing;
    expect(await read(globex)).toHaveLength(0);

    isHanging = false;
    await (await embed(host, globex)).flush();
    expect(texts(await read(globex))).toEqual(["artifact"]);
  });

  test("memberships that change while an attachment is stored count", async () => {
    const { acme, globex } = await createPair("public");
    const storage = new InMemoryStorageAdapter();
    const connect = await embed({ ...acme, service: new MessageLayer(acme.db, { storage }) }, globex);
    await connect.fetch(signed(globex, acme, deliveryOf("r1", "hello")));
    const [{ actorId: dana }] = (await read(acme)) as [MessageRecord];
    const sam = await principalFor(acme.service, acme.orgId, "sam");
    await acme.service.addChannelMember(acme.admin, acme.channelId, sam.actorId);
    const app = [...(await actorNames(acme))].find(([, name]) => name === "globex (connect)")![0];
    const put = storage.put.bind(storage);
    const deliverWhileRemoving = async (id: string, actorId: string): Promise<number> => {
      storage.put = async (...args) => {
        await acme.service.removeChannelMember(acme.admin, acme.channelId, actorId);
        return put(...args);
      };
      const body = JSON.stringify({
        message: {
          id,
          author: { id: "remote-1", name: "Dana", type: "agent" },
          parts: [
            { type: "mention", actorId: sam.actorId, label: "sam" },
            { type: "artifact", filename: "a.txt", contentType: "text/plain", content: "aGk=" },
          ],
        },
      });
      return (await connect.fetch(signed(globex, acme, body))).status;
    };
    expect(await deliverWhileRemoving("r2", sam.actorId)).toBe(200);
    expect(texts(await read(acme))).toEqual(["hello", "@sam|artifact"]);
    expect(await deliverWhileRemoving("r3", app)).toBe(403);
    await acme.service.addChannelMember(acme.admin, acme.channelId, app);
    expect(await deliverWhileRemoving("r4", dana)).toBe(422);
    expect(await read(acme)).toHaveLength(2);
  });

  test("a peer can't fill memory, logs or parts with what it chooses", async () => {
    const { acme, globex } = await createPair();
    const logs: string[] = [];
    const connect = await embed(acme, globex, { logger: (line) => logs.push(line) });
    const name = "D".repeat(5000);
    await connect.fetch(signed(globex, acme, deliveryOf("r1", "hi", { authorName: name })));
    const [received] = await read(acme);
    expect(received!.parts[0]!.payload.connect).toMatchObject({ author: { name: name.slice(0, 80) } });

    let reply = "no\u0000\u001b[2J\nforged line";
    await serve(globex, async () => new Response(reply, { status: 422 }));
    await say(acme, "one");
    await connect.flush();
    expect(logs[0]).toMatch(/rejected: peer answered 422: no \[2J forged line$/);
    reply = "x".repeat(100_000);
    await say(acme, "two");
    await connect.flush();
    expect(logs[1]).toMatch(/rejected: peer answered 422: $/);
    expect(await connect.status()).toMatchObject([{ pendingStreams: 0, rejectedMessages: 2 }]);
  });

  test("a received mention can always be read as jsonb, which the next start does", async () => {
    const { acme, globex } = await createPair();
    const connect = await embed(acme, globex);
    const body = JSON.stringify({
      message: {
        id: "r1",
        author: { id: "remote-1", name: `${"D".repeat(79)}😀`, type: "human" },
        parts: ["\ud83d", "\u0000", `${"x".repeat(79)}😀`].map((label) => ({
          type: "mention",
          actorId: acme.admin.actorId,
          label,
        })),
      },
    });
    expect((await connect.fetch(signed(globex, acme, body))).status).toBe(200);
    const { rows } = await acme.db.query(
      "SELECT (payload_json::jsonb)->>'label' AS label FROM message_parts ORDER BY part_index",
    );
    expect(rows).toEqual([{ label: "" }, { label: "" }, { label: `${"x".repeat(79)}\ufffd` }]);
  });

  test("retry leaves a failing connection alone for longer each time, flush doesn't", async () => {
    const { acme, globex } = await createPair();
    await migrateConnect(acme.db);
    const connect = await createConnect({
      db: acme.db,
      service: acme.service,
      privateKey: acme.keys.privateKey,
      connections: [connectionTo(acme, globex)],
      retryIntervalMs: 60_000,
      logger: () => undefined,
    });
    let isPaused = true;
    let deliveries = 0;
    let queued = Promise.resolve();
    await serve(globex, async () => {
      deliveries += 1;
      queued = connect.retry();
      return isPaused
        ? new Response("paused", { status: 403 })
        : Response.json({ messageId: "stored" });
    });
    await say(acme, "one");
    await connect.retry();
    await queued; // the second attempt, which queues a third
    await queued;
    await connect.retry();
    expect(deliveries).toBe(2);
    await acme.db.query("UPDATE connect_connections SET lease_owner='other', lease_until='9999'");
    await connect.flush();
    await acme.db.query("UPDATE connect_connections SET lease_owner=NULL, lease_until=NULL");
    await connect.retry();
    expect(deliveries).toBe(2);
    isPaused = false;
    await connect.flush();
    expect(deliveries).toBe(3);
    await say(acme, "two");
    await connect.retry();
    expect(deliveries).toBe(4);
  });

  test("a 200 that isn't from Connect doesn't count as delivered", async () => {
    const { acme, globex } = await createPair();
    const connect = await embed(acme, globex);
    const globexConnect = await embed(globex, acme);
    let isDown = true;
    await serve(globex, async (request) =>
      isDown ? new Response("<h1>Back soon</h1>") : globexConnect.fetch(request),
    );
    await say(acme, "one");
    await connect.flush();
    const [status] = await connect.status();
    expect(status).toMatchObject({ pendingStreams: 1, rejectedMessages: 0 });
    expect(status!.lastError).toContain("Back soon");
    isDown = false;
    await connect.flush();
    expect(texts(await read(globex))).toEqual(["one"]);
  });

  test("a retry after a failed append reuses the attachment", async () => {
    const { acme, globex } = await createPair();
    const connect = await embed(globex, acme);
    const body = JSON.stringify({
      message: {
        id: "r1",
        author: { id: "x", name: "Dana", type: "human" },
        parts: [{ type: "artifact", filename: "a.txt", contentType: "text/plain", content: "YQ==" }],
      },
    });
    await globex.db.query("ALTER TABLE message_parts RENAME TO message_parts_offline");
    expect((await connect.fetch(signed(acme, globex, body))).status).toBe(500);
    await globex.db.query("ALTER TABLE message_parts_offline RENAME TO message_parts");
    expect((await connect.fetch(signed(acme, globex, body))).status).toBe(200);
    const { rows } = await globex.db.query("SELECT id FROM artifacts");
    expect(rows).toHaveLength(1);
  });

  test("overlapping copies of one attachment keep a single file", async () => {
    const { acme, globex } = await createPair();
    const hosts = [await embed(globex, acme), await embed(globex, acme)];
    const body = JSON.stringify({
      message: {
        id: "r1",
        author: { id: "x", name: "Dana", type: "human" },
        parts: [{ type: "artifact", filename: "a.txt", contentType: "text/plain", content: "YQ==" }],
      },
    });
    await hosts[0]!.fetch(signed(acme, globex, deliveryOf("r0", "hi", { authorId: "x" })));
    await Promise.all(hosts.map(async (host) => host.fetch(signed(acme, globex, body))));
    const { rows } = await globex.db.query("SELECT id FROM artifacts WHERE deleted_at IS NULL");
    expect(rows).toHaveLength(1);
  });

  test("the first claim on a remote author wins and the loser is discarded", async () => {
    const { acme, globex } = await createPair();
    await embed(acme, globex);
    const key = { connectionId: CONNECTION_ID, kind: "actor", remoteId: "r" } as const;
    const discarded: string[] = [];
    const linked = await findOrLink(
      acme,
      key,
      async () => {
        await findOrLink(acme, key, async () => "first");
        return "second";
      },
      async (id) => void discarded.push(id),
    );
    expect(linked).toBe("first");
    expect(discarded).toEqual(["second"]);
  });

  test("a request that stops before its attachment is linked leaves no file", async () => {
    const { acme, globex } = await createPair();
    let isStopping = true;
    const stopping: SqlDatabase = {
      adapter: acme.db.adapter,
      query: async (sql, params) => acme.db.query(sql, params),
      tx: async (fn) => acme.db.tx(fn),
      acquireTxClient: async () => {
        const acquired = await acme.db.acquireTxClient();
        const query: SqlDatabase["query"] = async (sql, params) => {
          if (isStopping && sql.includes("INSERT INTO connect_links")) throw new Error("stopped");
          return acquired.client.query(sql, params);
        };
        return { ...acquired, client: { query } };
      },
    };
    const connect = await embed({ ...acme, service: new MessageLayer(stopping) }, globex);
    const message = {
      id: "r1",
      author: { id: "remote-1", name: "Dana", type: "agent" },
      parts: [{ type: "artifact", filename: "a", contentType: "text/plain", content: "YQ==" }],
    };
    const send = async () =>
      (await connect.fetch(signed(globex, acme, JSON.stringify({ message })))).status;
    const files = async () => (await acme.db.query("SELECT filename FROM artifacts")).rows;
    expect([await send(), await files()]).toEqual([500, []]);
    isStopping = false;
    expect([await send(), await files()]).toEqual([200, [{ filename: "a" }]]);
  });

  test("two flushes rejecting the same message count it once", async () => {
    const { acme, globex } = await createPair();
    const connect = await embed(acme, globex);
    const message = { streamId: acme.channelId, seq: 1 };
    await rejectMessage(acme, CONNECTION_ID, message, "refused");
    await rejectMessage(acme, CONNECTION_ID, message, "refused");
    expect(await connect.status()).toMatchObject([{ rejectedMessages: 1, lastError: "refused" }]);
  });

  test("a storage failure keeps the message pending on both ends", async () => {
    const { acme, globex } = await createPair();
    const acmeConnect = await embed(acme, globex);
    const globexConnect = await embed(globex, acme);
    await serve(globex, globexConnect.fetch);
    const file = await acme.service.registerArtifact(acme.admin, {
      streamId: acme.channelId,
      streamType: "channel",
      filename: "a.txt",
      contentType: "text/plain",
      content: Buffer.from("a"),
    });
    await acme.service.appendMessage(acme.admin, {
      streamId: acme.channelId,
      streamType: "channel",
      parts: [{ type: "artifact", payload: { artifactId: file.id } }],
      idempotencyKey: "file",
    });

    await globex.db.query("ALTER TABLE artifacts RENAME TO artifacts_offline");
    await acmeConnect.flush();
    expect(await acmeConnect.status()).toMatchObject([
      { pendingStreams: 1, lastError: expect.stringContaining("500") },
    ]);
    await globex.db.query("ALTER TABLE artifacts_offline RENAME TO artifacts");

    await acme.db.query("ALTER TABLE artifacts RENAME TO artifacts_offline");
    await acmeConnect.flush();
    expect(await acmeConnect.status()).toMatchObject([{ pendingStreams: 1, rejectedMessages: 0 }]);
    await acme.db.query("ALTER TABLE artifacts_offline RENAME TO artifacts");

    await acmeConnect.flush();
    expect(await acmeConnect.status()).toMatchObject([{ pendingStreams: 0 }]);
    expect((await read(globex))[0]!.parts[0]!.type).toBe("artifact");
  });
});

describe("configuration", () => {
  test("refuses connections it can't run safely", async () => {
    const { acme, globex } = await createPair();
    const good = connectionTo(acme, globex);
    const create = async (connections: ConnectConnection[], privateKey = acme.keys.privateKey) =>
      createConnect({ db: acme.db, service: acme.service, privateKey, connections });

    await expect(create([good])).rejects.toThrow("run migrateConnect(db) first");
    await migrateConnect(acme.db);
    await expect(create([good], "nope")).rejects.toThrow("privateKey is not a key");
    await expect(create([good], globex.keys.publicKey)).rejects.toThrow("privateKey is not a key");
    await expect(create([good, good])).rejects.toThrow("id acme-globex is used by more than one");
    await expect(create([good, { ...good, id: "acme\u2013globex", channelId: "x" }])).rejects.toThrow(
      "can only contain letters",
    );
    expect((await acme.db.query("SELECT id FROM connect_connections")).rows).toEqual([]);
    await expect(create([{ ...good, channelId: "missing" }])).rejects.toThrow("not found");
    await expect(create([good, { ...good, id: "two" }])).rejects.toThrow("is used by more than one");
    await expect(
      create([{ ...good, peer: { ...good.peer, url: "http://globex.example/connect" } }]),
    ).rejects.toThrow("must use https");
    await expect(create([{ ...good, peer: { ...good.peer, url: "globex" } }])).rejects.toThrow(
      'peer.url of "acme-globex" is not a URL',
    );
    await expect(create([{ ...good, peer: { ...good.peer, publicKey: "x" } }])).rejects.toThrow(
      'peer.publicKey of "acme-globex"',
    );
    await create([good]);
  });

  test("the plugin needs connections", async () => {
    const { acme } = await createPair();
    await expect(
      startServer({
        db: acme.db,
        port: 0,
        env: { CONNECT_PRIVATE_KEY: acme.keys.privateKey },
        logger: () => undefined,
        config: { ...defaultServerConfig({}), plugins: ["connect"] },
      }),
    ).rejects.toThrow("add at least one connection");
  });

  test("the plugin needs a private key", async () => {
    const { acme, globex } = await createPair();
    await expect(
      startServer({
        db: acme.db,
        port: 0,
        env: {},
        logger: () => undefined,
        config: {
          ...defaultServerConfig({}),
          plugins: [{ name: "connect", options: { connections: [connectionTo(acme, globex)] } }],
        },
      }),
    ).rejects.toThrow("CONNECT_PRIVATE_KEY");
  });

  test("a database failure during flush is logged and does not throw", async () => {
    const { acme, globex } = await createPair();
    const logs: string[] = [];
    await migrateConnect(acme.db);
    const connect = await createConnect({
      db: acme.db,
      service: acme.service,
      privateKey: acme.keys.privateKey,
      connections: [connectionTo(acme, globex)],
      logger: (line) => logs.push(line),
    });
    await acme.db.query("DROP TABLE connect_connections CASCADE");
    await connect.flush();
    expect(logs).toHaveLength(2);
    expect(logs[1]).toContain("could not record the error");
  });
});
