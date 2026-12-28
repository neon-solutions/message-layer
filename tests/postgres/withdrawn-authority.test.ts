import { afterAll, beforeAll, describe, expect, test } from "vitest";
import { createPostgresDatabase } from "../../src/db.js";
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
let service: MessageLayer;

beforeAll(async () => {
  const url = process.env.POSTGRES_TEST_URL;

  if (url === undefined || url.length === 0) {
    throw new Error("set POSTGRES_TEST_URL to an empty Postgres database (see CONTRIBUTING.md)");
  }

  db = await createPostgresDatabase(url);
  service = new MessageLayer(db, { bus: new InProcessEventBus() });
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

const append = async (by: Principal, channel: string, key: string, part: MessagePart) =>
  service.appendMessage(by, {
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

  if (!("messageId" in seed)) {
    throw new Error("the seed message was denied");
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

/** Runs `first`, then `second`, with `second` already past every check it makes before it queues. */
const inQueue = async (
  orgId: string,
  first: () => Promise<unknown>,
  second: () => Promise<unknown>,
): Promise<unknown> => {
  const holder = await db.acquireTxClient();
  const calls: Promise<unknown>[] = [];

  try {
    await holder.client.query("BEGIN");
    await holder.client.query("SELECT 1 FROM organizations WHERE id=? FOR NO KEY UPDATE", [orgId]);

    for (const call of [first, second]) {
      let settled = false;

      calls.push(
        settledResult(call()).finally(() => {
          settled = true;
        }),
      );

      await expect
        .poll(async () => settled || (await waitingForLock()) === calls.length, { interval: 5 })
        .toBe(true);
    }
  } finally {
    await holder.client.query("ROLLBACK");
    await holder.release();
  }

  const [withdrawn, result] = await Promise.all(calls);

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
  service.revokeAllGrantsForActor(admin, deputy.actorId);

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
  revoked("redacting", async ({ deputy, message }) => service.redactMessage(deputy, message)),
  {
    name: "mentioning an actor who left the private channel",
    withdraw: async ({ admin, member, channel }) =>
      service.removeChannelMember(admin, channel, member.actorId),
    write: async ({ admin, member, channel }) =>
      append(admin, channel, "k", { type: "mention", payload: { actorId: member.actorId } }),
    refusal: ValidationError,
  },
  {
    name: "resolving a request whose channel was deleted",
    withdraw: async ({ admin, channel }) => service.deleteChannel(admin, channel),
    write: async ({ admin, request }) => service.resolvePermissionRequest(admin, request, true),
    refusal: NotFoundError,
  },
  {
    name: "asking for approval in a channel that was deleted",
    withdraw: async ({ admin, channel }) => service.deleteChannel(admin, channel),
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

describe("a write queued behind the withdrawal of what it relied on", () => {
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
      async () => service.deleteCommand(world.admin, world.command.commandId),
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
        service.appendMessage(world.member, {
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

test("the audit chain stays valid when the server defaults to a snapshot per transaction", async () => {
  const { rows } = await db.query("SELECT current_database() AS name");
  const name = String(rows.at(0)?.name);

  await db.query(`ALTER DATABASE "${name}" SET default_transaction_isolation='repeatable read'`);

  try {
    const fresh = await createPostgresDatabase(process.env.POSTGRES_TEST_URL ?? "");

    try {
      const world = await createWorld();
      const writer = new MessageLayer(fresh, { bus: new InProcessEventBus() });

      const results = await Promise.all(
        Array.from({ length: 8 }, async (_, index) =>
          writer.registerClient(world.admin, `https://client.example/${index}`),
        ),
      );

      expect(results).toHaveLength(8);
      expect(await service.verifyAuditChain(world.admin.orgId)).toMatchObject({ valid: true });
    } finally {
      await fresh.close?.();
    }
  } finally {
    await db.query(`ALTER DATABASE "${name}" RESET default_transaction_isolation`);
  }
});
