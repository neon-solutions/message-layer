import { randomUUID } from "node:crypto";
import { setTimeout } from "node:timers/promises";
import { Client } from "pg";
import { afterAll, beforeAll, expect, test } from "vitest";
import { createPostgresDatabase } from "../../src/db.js";
import type { SqlDatabase } from "../../src/db.js";
import {
  createConnect,
  generateConnectKeyPair,
  migrateConnect,
} from "../../src/plugins/connect.js";
import type { Connect } from "../../src/plugins/connect.js";
import { digestOf, readPrivateKey, signDelivery } from "../../src/plugins/connect/signing.js";
import { MessageLayer } from "../../src/service.js";
import type { Principal } from "../../src/types.js";

// A write that is already past its claim check waits for a lock while the claim runs out and the
// peer sends what happened next. That one has to answer at once, since the peer's retries would
// otherwise take every connection. PGlite runs one statement at a time, so only
// Postgres can show that overlap.

let db: SqlDatabase;
let service: MessageLayer;

const url = process.env.POSTGRES_TEST_URL ?? "";

beforeAll(async () => {
  if (url.length === 0) {
    throw new Error("set POSTGRES_TEST_URL to an empty Postgres database (see CONTRIBUTING.md)");
  }

  db = await createPostgresDatabase(url);
  service = new MessageLayer(db);
  await migrateConnect(db);
});

afterAll(async () => {
  await db?.close?.();
});

type World = {
  readonly admin: Principal;
  readonly channel: string;
  readonly send: (delivery: object) => Promise<number>;
};

const createWorld = async (): Promise<World> => {
  const orgId = await service.createOrg("Claims");

  const admin: Principal = {
    actorId: await service.createActor(orgId, "human", "admin"),
    orgId,
    scopes: ["channel:create", "channel:admin"],
    provider: "test",
  };

  const channel = await service.createChannel(admin, "shared", "private");
  const id = randomUUID();
  const own = generateConnectKeyPair();
  const peer = generateConnectKeyPair();

  const connect: Connect = await createConnect({
    db,
    service,
    privateKey: own.privateKey,
    connections: [
      {
        id,
        channelId: channel,
        peer: { name: "peer", url: "http://127.0.0.1:9/connect", publicKey: peer.publicKey },
      },
    ],
    logger: () => undefined,
  });

  const send = async (delivery: object): Promise<number> => {
    const body = JSON.stringify(delivery);
    const digest = digestOf(Buffer.from(body));
    const timestamp = String(Math.floor(Date.now() / 1000));

    const signature = signDelivery(
      { connectionId: id, recipientPublicKey: own.publicKey, timestamp, digest },
      readPrivateKey(peer.privateKey),
    );

    const response = await connect.fetch(
      new Request("http://127.0.0.1/connect", {
        method: "POST",
        headers: {
          "x-connect-id": id,
          "x-connect-timestamp": timestamp,
          "x-connect-digest": digest,
          "x-connect-signature": signature,
        },
        body,
      }),
    );

    return response.status;
  };

  return { admin, channel, send };
};

const version = (text: string, revision: number) => ({
  id: "m1",
  author: { id: "a1", name: "Dana", type: "agent" },
  parts: [{ type: "text", text }],
  revision,
});

const isWaiting = async (attemptsLeft = 500): Promise<void> => {
  const { rows } = await db.query(
    `SELECT COUNT(*)::int AS n FROM pg_stat_activity
      WHERE datname = current_database() AND wait_event_type = 'Lock'`,
  );

  if (rows[0]?.n === 0) {
    if (attemptsLeft === 0) {
      throw new Error("the slow request never waited for the lock");
    }

    await setTimeout(10);
    await isWaiting(attemptsLeft - 1);
  }
};

/** Holds the channel's position counter, which `slow` needs, until `next` is answered. */
const overlap = async (
  { channel, send }: World,
  slow: object,
  next: object,
): Promise<readonly number[]> => {
  const holder = new Client({ connectionString: url });

  await holder.connect();

  try {
    await holder.query("BEGIN");
    await holder.query("SELECT 1 FROM stream_counters WHERE stream_id=$1 FOR UPDATE", [channel]);

    const first = send(slow);

    await isWaiting();

    // As if the slow request had started more than a minute ago.
    const realNow = Date.now;
    const later = realNow() + 61_000;

    Date.now = () => later;

    const second = await send(next).finally(() => {
      Date.now = realNow;
    });

    await holder.query("COMMIT");

    return [await first, second];
  } finally {
    await holder.end();
  }
};

const texts = async ({ admin, channel }: World) =>
  (await service.listMessages(admin, channel)).map(({ redacted, parts }) => [
    redacted,
    parts.map(({ payload }) => payload.text),
  ]);

test("a redaction can't overtake a post that is being written, and finds it when it comes back", async () => {
  const world = await createWorld();

  await world.send({ message: { ...version("first", 0), id: "m0" } });

  expect(
    await overlap(world, { message: version("secret", 0) }, { redaction: { id: "m1" } }),
  ).toEqual([200, 503]);
  expect(await world.send({ redaction: { id: "m1" } })).toBe(200);
  expect(await texts(world)).toEqual([
    [false, ["first"]],
    [true, []],
  ]);
});

test("an edit can't overtake one that is being written, and the newer version stays", async () => {
  const world = await createWorld();

  await world.send({ message: version("one", 0) });

  expect(await overlap(world, { edit: version("two", 2) }, { edit: version("three", 3) })).toEqual([
    200, 503,
  ]);
  expect(await world.send({ edit: version("three", 3) })).toBe(200);
  expect(await world.send({ edit: version("two", 2) })).toBe(200);
  expect(await texts(world)).toEqual([[false, ["three"]]]);
});
