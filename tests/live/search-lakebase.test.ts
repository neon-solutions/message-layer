import { expect, test } from "vitest";
import { createPostgresDatabase } from "../../src/db.js";
import { lakebaseSearch, openAiEmbedder, searchPlugin } from "../../src/plugins/search.js";
import { startServer } from "../../src/server-runtime.js";
import type { Principal } from "../../src/types.js";
import { EMBEDDING_DIMENSIONS, startEmbeddingsServer } from "../helpers/embeddings-server.js";
import { provisionNeonConnectionString } from "../helpers/neon-database.js";

test("Lakebase search ranks by keyword and by meaning, within what a principal may read", { timeout: 120_000 }, async () => {
  const url = await provisionNeonConnectionString();
  const db = await createPostgresDatabase(url);
  const provider = await startEmbeddingsServer();
  const logs: string[] = [];
  const server = await startServer({
    port: 0,
    db,
    logger: (line) => logs.push(line),
    config: {
      port: 0,
      storage: { adapter: "postgres", path: url },
      artifacts: { kind: "memory" },
      plugins: [
        searchPlugin({
          index: lakebaseSearch({
            embedder: openAiEmbedder({
              baseUrl: provider.baseUrl,
              apiKey: "test-key",
              model: "test-model",
              dimensions: EMBEDDING_DIMENSIONS,
            }),
          }),
        }),
      ],
    },
  });

  try {
    const orgId = await server.service.createOrg("Acme");
    const ada: Principal = {
      actorId: await server.service.createActor(orgId, "human", "Ada"),
      orgId,
      scopes: ["channel:create", "channel:admin", "message:append"],
      provider: "test",
    };
    const outsider: Principal = { ...ada, actorId: await server.service.createActor(orgId, "human", "Out") };
    const general = await server.service.createChannel(ada, "general", "public");
    const secret = await server.service.createChannel(ada, "secret", "private");
    const say = async (streamId: string, text: string): Promise<string> => {
      const { messageId } = await server.service.appendMessage(ada, {
        streamId,
        streamType: "channel",
        idempotencyKey: text,
        parts: [{ type: "text", payload: { text } }],
      });
      return messageId;
    };
    const find = async (q: string, principal: Principal): Promise<{ hits: string[]; degraded: boolean }> => {
      const response = await fetch(`${server.address}/v1/search?${new URLSearchParams({ q, entityTypes: "message" })}`, {
        headers: { "x-principal": JSON.stringify(principal) },
      });
      const body = (await response.json()) as { hits: { entityId: string }[]; degraded: boolean };
      return { hits: body.hits.map((hit) => hit.entityId), degraded: body.degraded };
    };

    await Promise.all(Array.from({ length: 12 }, async (_, i) => say(general, `deploy the release ${i}`)));
    const rare = await say(general, "the kestrel migration needs a deploy");
    const automobile = await say(general, "the automobile is parked outside");
    const hidden = await say(secret, "the board buys an automobile");

    const embedded = async () =>
      (await db.query("SELECT 1 FROM search_documents WHERE org_id = ? AND embedding IS NOT NULL", [orgId])).rows.length;
    await expect.poll(embedded, { timeout: 60_000, interval: 500 }).toBe(15);

    expect((await find("deploy kestrel", ada)).hits[0]).toBe(rare);

    const mine = await find("car", ada);
    expect(mine.degraded).toBe(false);
    expect(new Set(mine.hits.slice(0, 2))).toEqual(new Set([automobile, hidden]));

    const theirs = await find("car", outsider);
    expect(theirs.hits[0]).toBe(automobile);
    expect(theirs.hits).not.toContain(hidden);
    expect((await find("board", outsider)).hits).not.toContain(hidden);
    expect(logs.filter((line) => line.startsWith("[search]"))).toEqual([]);
  } finally {
    await server.close();
    await provider.close();
    await db.close?.();
  }
});
