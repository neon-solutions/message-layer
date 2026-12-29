import { Effect } from "effect";
import { afterAll, beforeAll, expect, test } from "vitest";
import { EventFeedService } from "../../src/core/event-feed.js";
import { createPostgresDatabase } from "../../src/db.js";
import type { SqlDatabase } from "../../src/db.js";
import { MessageLayer } from "../../src/service.js";
import type { Principal } from "../../src/types.js";

const WRITES = 40;

let databases: SqlDatabase[];

beforeAll(async () => {
  const url = process.env.POSTGRES_TEST_URL ?? "";

  if (url.length === 0) {
    throw new Error("set POSTGRES_TEST_URL to an empty Postgres database (see CONTRIBUTING.md)");
  }

  databases = [await createPostgresDatabase(url), await createPostgresDatabase(url)];
});

afterAll(async () => {
  for (const db of databases ?? []) {
    await db.close?.();
  }
});

test("a reader that follows its cursor gets every event once while two processes write", async () => {
  const [first, second] = databases.map((db) => new MessageLayer(db));

  if (first === undefined || second === undefined) {
    throw new Error("expected two services");
  }

  const orgId = await first.createOrg("Acme");

  const principal = async (name: string): Promise<Principal> => ({
    actorId: await first.createActor(orgId, "agent", name),
    orgId,
    scopes: ["channel:create", "message:append"],
    provider: "test",
  });

  const writer = await principal("writer");
  const reader = await principal("reader");
  const channels = [
    await first.createChannel(writer, "one", "public"),
    await first.createChannel(writer, "two", "public"),
  ];

  const read = async (after: string | null) =>
    first.runEffect(
      Effect.flatMap(EventFeedService, (feed) =>
        feed.readMessages({
          principal: reader,
          eventType: "message.appended",
          streamId: undefined,
          after,
          limit: 3,
          includeOwn: false,
        }),
      ),
    );

  let { cursor } = await read(null);
  const seen: string[] = [];
  let writing = true;

  const written = Promise.all(
    Array.from({ length: WRITES }, async (_, index) => {
      const service = index % 2 === 0 ? first : second;

      const { messageId } = await service.appendMessage(writer, {
        streamId: channels[index % 4 < 2 ? 0 : 1] ?? "",
        streamType: "channel",
        idempotencyKey: `write-${index}`,
        parts: [{ type: "text", payload: { text: `Message ${index}` } }],
      });

      return messageId;
    }),
  ).finally(() => {
    writing = false;
  });

  for (;;) {
    // Read before the page, or a write after the page could end the loop too early.
    const last = !writing;
    const page = await read(cursor);

    seen.push(...page.events.map((event) => event.data.messageId));
    ({ cursor } = page);

    if (last && !page.hasMore) {
      break;
    }
  }

  expect(seen.toSorted()).toStrictEqual((await written).toSorted());
  await first.dispose();
  await second.dispose();
});
