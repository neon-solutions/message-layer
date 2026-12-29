import { setTimeout } from "node:timers/promises";
import { race } from "@neon/verify";
import { Client, Pool } from "pg";
import { afterAll, beforeAll, describe, expect, it, test } from "vitest";
import { createPostgresDatabase, createPostgresDatabaseFromPool } from "../../src/db.js";
import type { SqlDatabase } from "../../src/db.js";
import { InProcessEventBus } from "../../src/event-bus.js";
import {
  MessageLayer,
  NotFoundError,
  PermissionError,
  ValidationError,
} from "../../src/service.js";
import type { MessagePart, Principal } from "../../src/types.js";

// Two writes queue for the org while a third connection holds it: first one that withdraws
// something, then one that relied on it. Postgres serves the queue in order, so the second write
// has to answer as if it had started after the first finished. The generated histories of
// serial-writes.test.ts leave the overlap to chance and don't change who may do what.

let db: SqlDatabase;
const pool = new Pool({ connectionString: process.env.POSTGRES_TEST_URL });
let service: MessageLayer;
/** Another server on the same database. One server sends one write per org at a time. */
let elsewhere: MessageLayer;

beforeAll(async () => {
  const url = process.env.POSTGRES_TEST_URL;

  if (url === undefined || url.length === 0) {
    throw new Error("set POSTGRES_TEST_URL to an empty Postgres database (see CONTRIBUTING.md)");
  }

  db = await createPostgresDatabaseFromPool(pool, { closePool: true });
  service = new MessageLayer(db, { bus: new InProcessEventBus() });
  elsewhere = new MessageLayer(db, { bus: new InProcessEventBus() });
});

afterAll(async () => {
  await db?.close?.();
});

type World = {
  readonly admin: Principal;
  /** Holds every capability as a grant, none as a scope. */
  readonly deputy: Principal;
  readonly member: Principal;
  /** A private channel with the three actors in it. */
  readonly channel: string;
  readonly message: string;
  readonly deputyMessage: string;
  readonly artifact: string;
  readonly grant: string;
  readonly command: { readonly commandId: string; readonly requestId: string };
  readonly request: string;
};

const DEPUTY_GRANTS = [
  ["org", "grant:create"],
  ["org", "memory:promote"],
  ["org", "channel:create"],
  ["channel", "channel:admin"],
  ["channel", "artifact:admin"],
  ["channel", "thread:create"],
  ["channel", "message:append"],
  ["channel", "message:redact"],
  ["channel", "command:invoke"],
] as const;

const append = async (
  by: Principal,
  channel: string,
  key: string,
  part: MessagePart,
  server = service,
) =>
  server.appendMessage(by, {
    streamId: channel,
    streamType: "channel",
    parts: [part],
    idempotencyKey: key,
  });

const text: MessagePart = { type: "text", payload: { text: "hello" } };

const createWorld = async (): Promise<World> => {
  const orgId = await service.createOrg("Authority");

  const principal = async (name: string, scopes: string[]): Promise<Principal> => ({
    actorId: await service.createActor(orgId, "agent", name),
    orgId,
    scopes,
    provider: "test",
  });

  const admin = await principal("admin", [
    "channel:create",
    "channel:admin",
    "grant:create",
    "message:append",
    "command:invoke",
  ]);

  const deputy = await principal("deputy", []);
  const member = await principal("member", []);
  const channel = await service.createChannel(admin, "ops", "private");

  await service.addChannelMember(admin, channel, deputy.actorId);
  await service.addChannelMember(admin, channel, member.actorId);

  for (const [resourceType, capability] of DEPUTY_GRANTS) {
    await service.createGrant(admin, deputy.actorId, resourceType, null, capability);
  }

  const seed = await append(admin, channel, "seed", text);
  const own = await append({ ...deputy, scopes: ["message:append"] }, channel, "seed", text);

  if (!("messageId" in seed) || !("messageId" in own)) {
    throw new Error("a seed message was denied");
  }

  const artifact = await service.registerArtifact(admin, {
    streamId: channel,
    streamType: "channel",
    filename: "seed.txt",
    contentType: "text/plain",
    content: Buffer.from("seed"),
  });

  const command = await service.registerCommand(member, { name: "deploy", channelId: channel });

  await service.resolvePermissionRequest(admin, command.requestId, true);

  return {
    admin,
    deputy,
    member,
    channel,
    message: seed.messageId,
    deputyMessage: own.messageId,
    artifact: artifact.id,
    grant: await service.createGrant(admin, member.actorId, "org", null, "channel:create"),
    command,
    request: await service.createPermissionRequest(member, "message:append", "channel", channel),
  };
};

const waitingForLock = async (): Promise<number> => {
  const { rows } = await db.query(
    "SELECT COUNT(*)::int AS n FROM pg_stat_activity WHERE datname=current_database() AND wait_event_type='Lock'",
  );

  return Number(rows.at(0)?.n);
};

const settledResult = async (call: Promise<unknown>): Promise<unknown> => {
  try {
    return await call;
  } catch (error) {
    return error;
  }
};

/** A time that no timestamp taken before this call shares. */
const nextMillisecond = async (): Promise<string> => {
  await setTimeout(2);

  return new Date().toISOString();
};

/** Runs `calls` while a third connection holds the org, which it releases once all of them wait. */
const whileHeld = async (
  orgId: string,
  calls: readonly (() => Promise<unknown>)[],
): Promise<{ readonly results: readonly unknown[]; readonly releasedAt: string }> => {
  const holder = await db.acquireTxClient();
  const pending: Promise<unknown>[] = [];
  let releasedAt = "";

  try {
    await holder.client.query("BEGIN");
    await holder.client.query("SELECT 1 FROM organizations WHERE id=? FOR NO KEY UPDATE", [orgId]);

    for (const call of calls) {
      let settled = false;

      pending.push(
        settledResult(call()).finally(() => {
          settled = true;
        }),
      );

      await expect
        .poll(async () => settled || (await waitingForLock()) === pending.length, { interval: 5 })
        .toBe(true);
    }

    releasedAt = await nextMillisecond();
  } finally {
    await holder.client.query("ROLLBACK");
    await holder.release();
  }

  return { results: await Promise.all(pending), releasedAt };
};

/** Runs `first`, then `second`, with `second` already past every check it makes before it queues. */
const inQueue = async (
  orgId: string,
  first: () => Promise<unknown>,
  second: () => Promise<unknown>,
): Promise<unknown> => {
  const { results } = await whileHeld(orgId, [first, second]);
  const [withdrawn, result] = results;

  expect(withdrawn).not.toBeInstanceOf(Error);

  return result;
};

type Case = {
  readonly name: string;
  readonly withdraw: (world: World) => Promise<unknown>;
  readonly write: (world: World) => Promise<unknown>;
  readonly refusal: typeof PermissionError | typeof NotFoundError | typeof ValidationError;
};

const revokeDeputy = async ({ admin, deputy }: World) =>
  elsewhere.revokeAllGrantsForActor(admin, deputy.actorId);

const revoked = (
  name: string,
  write: (world: World) => Promise<unknown>,
): Case => ({ name, withdraw: revokeDeputy, write, refusal: PermissionError });

const cases: readonly Case[] = [
  revoked("creating a grant", async ({ deputy }) =>
    service.createGrant(deputy, deputy.actorId, "channel", null, "message:append"),
  ),
  revoked("revoking a grant", async ({ deputy, grant }) => service.revokeGrant(deputy, grant)),
  revoked("revoking an actor", async ({ deputy, member }) =>
    service.revokeAllGrantsForActor(deputy, member.actorId),
  ),
  revoked("approving a request", async ({ deputy, request }) =>
    service.resolvePermissionRequest(deputy, request, true),
  ),
  revoked("deleting a command", async ({ deputy, command }) =>
    service.deleteCommand(deputy, command.commandId),
  ),
  revoked("creating a channel", async ({ deputy }) => service.createChannel(deputy, "new")),
  revoked("deleting a channel", async ({ deputy, channel }) =>
    service.deleteChannel(deputy, channel),
  ),
  revoked("adding a member", async ({ admin, deputy, channel }) =>
    service.addChannelMember(deputy, channel, admin.actorId),
  ),
  revoked("removing a member", async ({ deputy, member, channel }) =>
    service.removeChannelMember(deputy, channel, member.actorId),
  ),
  revoked("creating a thread", async ({ deputy, channel, message }) =>
    service.createThread(deputy, channel, message),
  ),
  revoked("deleting an artifact", async ({ deputy, artifact }) =>
    service.deleteArtifact(deputy, artifact),
  ),
  revoked("promoting a memory", async ({ deputy, channel }) =>
    service.recordMemoryPromotion(deputy, {
      memoryId: "m",
      sourceStreamId: channel,
      sourceStreamType: "channel",
    }),
  ),
  revoked("appending", async ({ deputy, channel }) => append(deputy, channel, "k", text)),
  revoked("editing", async ({ deputy, deputyMessage }) =>
    service.editMessage(deputy, deputyMessage, [
      { type: "text", payload: { text: "edited" } },
    ]),
  ),
  revoked("redacting", async ({ deputy, message }) => service.redactMessage(deputy, message)),
  {
    name: "mentioning an actor who left the private channel",
    withdraw: async ({ admin, member, channel }) =>
      elsewhere.removeChannelMember(admin, channel, member.actorId),
    write: async ({ admin, member, channel }) =>
      append(admin, channel, "k", { type: "mention", payload: { actorId: member.actorId } }),
    refusal: ValidationError,
  },
  {
    name: "resolving a request whose channel was deleted",
    withdraw: async ({ admin, channel }) => elsewhere.deleteChannel(admin, channel),
    write: async ({ admin, request }) => service.resolvePermissionRequest(admin, request, true),
    refusal: NotFoundError,
  },
  {
    name: "asking for approval in a channel that was deleted",
    withdraw: async ({ admin, channel }) => elsewhere.deleteChannel(admin, channel),
    write: async ({ member, channel }) =>
      service.appendMessage(member, {
        streamId: channel,
        streamType: "channel",
        parts: [text],
        idempotencyKey: "k",
        autoRequestOnDeny: true,
      }),
    refusal: NotFoundError,
  },
];

// Each server queues its own writes before Postgres sees them, so three calls need three servers.
const raceRetry = async (world: World, withdraw: () => Promise<unknown>) => {
  const { admin, deputy, channel } = world;
  const third = new MessageLayer(db, { bus: new InProcessEventBus() });

  try {
    const [first, , retry] = await race<unknown>(pool, {
      hold: async (client) =>
        client.query("SELECT 1 FROM organizations WHERE id=$1 FOR NO KEY UPDATE", [admin.orgId]),
      calls: [
        async () => append(deputy, channel, "queued", text),
        withdraw,
        async () => settledResult(append(deputy, channel, "queued", text, third)),
      ],
    });

    const messages = await service.listMessages(admin, channel);
    const receipt = { messageId: messages.find((m) => m.streamSeq === 3)?.id, streamSeq: 3 };
    const audit = await service.auditRows(admin.orgId);

    expect(messages).toHaveLength(3);
    expect(first).toStrictEqual({ ...receipt, idempotent: false });
    expect(audit.filter((event) => event.eventType === "message.appended")).toHaveLength(3);
    await expect(service.verifyAuditChain(admin.orgId)).resolves.toMatchObject({ valid: true });

    return { receipt, retry };
  } finally {
    await third.dispose();
  }
};

describe("a write queued behind the withdrawal of what it relied on", () => {
  it("returns the original receipt after the author's grant is revoked", async () => {
    const world = await createWorld();
    const { receipt, retry } = await raceRetry(world, async () => revokeDeputy(world));

    expect(retry).toStrictEqual({ ...receipt, idempotent: true });
    await expect(append(world.deputy, world.channel, "new", text)).rejects.toBeInstanceOf(
      PermissionError,
    );
  });

  it("denies a retry after the author leaves the private channel", async () => {
    const world = await createWorld();
    const { admin, channel, deputy } = world;

    const { retry } = await raceRetry(world, async () =>
      elsewhere.removeChannelMember(admin, channel, deputy.actorId),
    );

    expect(retry).toBeInstanceOf(PermissionError);
  });

  test.each(cases)("$name", async ({ withdraw, write, refusal }) => {
    const world = await createWorld();

    const result = await inQueue(
      world.admin.orgId,
      async () => withdraw(world),
      async () => write(world),
    );

    expect(result).toBeInstanceOf(refusal);
  });

  test("invoking a command that was deleted records no owner", async () => {
    const world = await createWorld();

    const result = await inQueue(
      world.admin.orgId,
      async () => elsewhere.deleteCommand(world.admin, world.command.commandId),
      async () =>
        append(world.admin, world.channel, "k", {
          type: "command",
          payload: { command: "deploy" },
        }),
    );

    expect(result).toMatchObject({ idempotent: false });

    const audit = await service.auditRows(world.admin.orgId);

    expect(audit.find((row) => row.eventType === "command.invoked")?.payload).toMatchObject({
      commandId: null,
      ownerActorId: null,
    });
  });

  test("a denied append leaves its request in the channel or nowhere", async () => {
    const world = await createWorld();

    // The denial first, then the deletion: the request it opened goes with the channel.
    const deleted = await inQueue(
      world.admin.orgId,
      async () =>
        elsewhere.appendMessage(world.member, {
          streamId: world.channel,
          streamType: "channel",
          parts: [text],
          idempotencyKey: "k",
          autoRequestOnDeny: true,
        }),
      async () => service.deleteChannel(world.admin, world.channel),
    );

    expect(deleted).toBeUndefined();
    expect(await service.listOpenPermissionRequests(world.admin)).toEqual([]);
  });
});

/** Every `*_at` value of the org's rows that lies in the given span. */
const stampsBetween = async (orgId: string, from: string, to: string): Promise<string[]> => {
  const { rows: columns } = await db.query(
    `SELECT s.table_name, s.column_name FROM information_schema.columns s
       JOIN information_schema.columns o ON o.table_name=s.table_name AND o.column_name='org_id'
      WHERE s.table_schema='public' AND o.table_schema='public' AND s.column_name LIKE '%\\_at'`,
  );

  const found = await Promise.all(
    columns.map(async ({ table_name: table, column_name: column }) => {
      const { rows } = await db.query(
        `SELECT 1 FROM ${String(table)} WHERE org_id=? AND ${String(column)}>=? AND ${String(column)}<?`,
        [orgId, from, to],
      );

      return rows.length > 0 ? [`${String(table)}.${String(column)}`] : [];
    }),
  );

  return found.flat();
};

test("a write that waited for its org is dated after the wait", async () => {
  const { admin, deputy, member, channel, message, artifact, grant, request } = await createWorld();
  const outsider = await service.createActor(admin.orgId, "agent", "outsider");

  const writes: Record<string, () => Promise<unknown>> = {
    createActor: async () => service.createActor(admin.orgId, "agent", "late"),
    createChannel: async () => service.createChannel(admin, "late"),
    addChannelMember: async () => service.addChannelMember(admin, channel, outsider),
    createThread: async () =>
      service.createThread({ ...admin, scopes: ["thread:create"] }, channel, message),
    append: async () => append(admin, channel, "late", text),
    updateCursor: async () => service.updateCursor(admin, channel, 1, 1),
    registerClient: async () => service.registerClient(admin, "https://client.example"),
    registerCommand: async () => service.registerCommand(member, { name: "late" }),
    createPermissionRequest: async () =>
      service.createPermissionRequest(member, "thread:create", "channel", channel),
    resolvePermissionRequest: async () => service.resolvePermissionRequest(admin, request, true),
    createGrant: async () =>
      service.createGrant(admin, member.actorId, "org", null, "memory:promote"),
    revokeGrant: async () => service.revokeGrant(admin, grant),
    revokeAllGrantsForActor: async () => service.revokeAllGrantsForActor(admin, deputy.actorId),
    deleteArtifact: async () => service.deleteArtifact(admin, artifact),
    editMessage: async () =>
      service.editMessage(admin, message, [{ type: "text", payload: { text: "late" } }]),
    redactMessage: async () => service.redactMessage(admin, message),
  };

  const early: string[] = [];

  for (const [name, write] of Object.entries(writes)) {
    const startedAt = await nextMillisecond();
    const { results, releasedAt } = await whileHeld(admin.orgId, [write]);

    expect(results[0]).not.toBeInstanceOf(Error);

    const stamps = await stampsBetween(admin.orgId, startedAt, releasedAt);

    early.push(...stamps.map((stamp) => `${name}: ${stamp}`));
  }

  expect(early).toEqual([]);
});

test("the audit chain stays valid when the server defaults to a snapshot per transaction", async () => {
  const url = new URL(process.env.POSTGRES_TEST_URL ?? "");

  url.searchParams.set("options", "-c default_transaction_isolation=repeatable\\ read");

  const snapshotDb = await createPostgresDatabase(url.href);

  try {
    const { rows } = await snapshotDb.query("SHOW default_transaction_isolation");

    expect(rows).toEqual([{ default_transaction_isolation: "repeatable read" }]);

    const world = await createWorld();

    const results = await Promise.all(
      Array.from({ length: 8 }, async (_, index) =>
        new MessageLayer(snapshotDb, { bus: new InProcessEventBus() }).registerClient(world.admin, `https://client.example/${index}`),
      ),
    );

    expect(results).toHaveLength(8);
    expect(await service.verifyAuditChain(world.admin.orgId)).toMatchObject({ valid: true });
  } finally {
    await snapshotDb.close?.();
  }
});

test("writes that wait for one org leave connections for the other orgs", async () => {
  const busy = await createWorld();
  const quiet = await createWorld();
  // More than the ten connections of a pool.
  const calls = Array.from({ length: 12 }, (_, index) => async () =>
    append(busy.admin, busy.channel, `busy-${index}`, text),
  );

  const holder = new Client({ connectionString: process.env.POSTGRES_TEST_URL });

  await holder.connect();

  try {
    await holder.query("BEGIN");
    await holder.query("SELECT 1 FROM organizations WHERE id=$1 FOR NO KEY UPDATE", [
      busy.admin.orgId,
    ]);

    const pending = calls.map(async (call) => call());

    await append(quiet.admin, quiet.channel, "quiet", text);
    expect(await service.listMessages(quiet.admin, quiet.channel)).toHaveLength(3);

    await holder.query("ROLLBACK");
    expect(await Promise.all(pending)).toHaveLength(calls.length);
  } finally {
    await holder.end();
  }
});
