import { setTimeout as delay } from "node:timers/promises";
import { differs, oracleProperty, pass } from "@tanstack/oracles";
import type { Observation } from "@tanstack/oracles";
import { Array as Arr, Order } from "effect";
import { aroundAll } from "vitest";
import { MessageLayerClient, MessageLayerHttpError } from "../../src/sdk/index.js";
import type { MemoryUnit, SearchHit } from "../../src/sdk/index.js";
import { startServer } from "../../src/server-runtime.js";

const LAW = "ml-memory-search-privacy";
const ROOT = "orchid indigo";
const REPLY = "orchid amber";
const PUBLIC = "orchid jade";
const EDIT = "orchid violet";

type Plan = {
  readonly promoteRoot: boolean;
  readonly before: boolean;
  readonly after: boolean;
  readonly change: "edit" | "redact";
};

// Exhaust the ways an identical message can arrive on either side of promotion.
const histories: Plan[] = [];

for (const before of [false, true]) {
  for (const after of [false, true]) {
    for (const change of ["edit", "redact"] as const) {
      histories.push({ promoteRoot: true, before, after, change });
    }
  }
}

for (const change of ["redact", "edit"] as const) {
  histories.push({ promoteRoot: false, before: false, after: false, change });
}

type Unit = {
  readonly text: string;
  readonly stream: string;
  readonly sources: readonly string[];
  readonly promoted: boolean;
};

const ordered = (units: readonly Unit[]) =>
  Arr.sortWith(units, (unit) => unit.sources.join(","), Order.String);

const publicUnit: Unit = { text: PUBLIC, stream: "public", sources: ["public"], promoted: false };
const replyUnit: Unit = { text: REPLY, stream: "thread", sources: ["reply"], promoted: false };

// A promotion shares the derived text and its approved source ids. The messages and thread title
// stay in the private channel.
const view = (units: readonly Unit[], title?: string, shared: readonly Unit[] = []) => {
  const memories = ordered([...units, ...shared]);

  const documents = memories.map(({ stream, text, promoted, sources }) =>
    `memory ${stream} ${text} ${promoted} ${sources.join(",")}`);

  for (const { text, stream, sources } of units) {
    for (const source of sources) {
      documents.push(`message ${stream} ${text} ${source}`);
    }
  }

  if (title !== undefined) {
    documents.push(`thread thread re: ${title}`);
  }

  return {
    memories,
    promoted: memories.filter((unit) => unit.promoted),
    documents: Arr.sort(documents, Order.String),
    suggestions: title === undefined ? [] : [`thread re: ${title}`],
  };
};

const readerView = (approved: readonly Unit[]) => view([publicUnit], undefined, approved);

const model = ({ promoteRoot, before, after, change }: Plan) => {
  const root: Unit = {
    text: ROOT, stream: "private", sources: before ? ["root", "early"] : ["root"], promoted: false,
  };

  const decision = { ...root, promoted: promoteRoot };
  const reply = { ...replyUnit, promoted: true };
  const later = after ? [{ ...root, sources: ["late"] }] : [];
  const retained = before ? [{ ...decision, sources: ["early"] }] : [];
  const edited = change === "edit" ? [{ ...root, text: EDIT, sources: ["root"] }] : [];

  return {
    initial: view([publicUnit, root, replyUnit], ROOT),
    hidden: readerView([]),
    promoted: view([publicUnit, decision, reply, ...later], ROOT),
    shared: readerView(promoteRoot ? [decision, reply] : [reply]),
    outsider: [403, 403, 403],
    nonmatch: [0, 0],
    changed: view([publicUnit, ...retained, ...later, ...edited, reply], change === "edit" ? EDIT : undefined),
    remaining: readerView([...retained, reply]),
    sourceList: ordered([...retained, ...later, ...edited]),
    originalId: before ? 200 : 404,
    deleted: view([publicUnit]),
    afterDelete: readerView([]),
    deletedIds: [404, 404],
  };
};

const start = async () =>
  startServer({
    port: 0,
    config: {
      port: 0,
      storage: { adapter: "pglite", path: "memory://" },
      artifacts: { kind: "memory" },
      plugins: ["memory", "search"],
    },
    logger: () => undefined,
  });

let running: ReturnType<typeof start> | undefined = undefined;

aroundAll(async (runSuite) => {
  try {
    await runSuite();
  } finally {
    const current = await running;
    await current?.close();
  }
});

const setup = async () => {
  running ??= start();
  const { service, address: baseUrl } = await running;
  const orgId = await service.createOrg("Oracle Org");
  const otherOrgId = await service.createOrg("Other Org");

  const client = (actorId: string, scopes: string[]) =>
    new MessageLayerClient({ baseUrl, principal: { actorId, orgId, scopes, provider: "oracle" } });

  const owner = client(await service.createActor(orgId, "human", "Owner"), [
    "org:admin", "channel:create", "channel:admin", "thread:create", "message:append",
    "message:redact", "memory:promote",
  ]);

  const reader = client(await service.createActor(orgId, "human", "Reader"), []);
  const outsider = client(await service.createActor(otherOrgId, "human", "Outsider"), ["org:admin"]);
  const { channelId: channel } = await owner.createChannel("decisions", "private");
  const { channelId: control } = await owner.createChannel("updates", "public");
  const labels = new Map([[channel, "private"], [control, "public"]]);
  const label = (id: string) => labels.get(id) ?? id;

  const append = async (streamId: string, key: string, text: string) => {
    const result = await owner.appendMessage({
      streamId,
      streamType: label(streamId) === "thread" ? "thread" : "channel",
      idempotencyKey: key,
      parts: [{ type: "text", payload: { text } }],
    });

    if (!result.ok) {
      throw new Error(`append denied for ${key}`);
    }

    labels.set(result.messageId, key);

    return result.messageId;
  };

  const unit = (memory: MemoryUnit): Unit => ({
    text: memory.canonicalText,
    stream: label(memory.sourceStreamId),
    sources: memory.sourceMessageIds.map(label),
    promoted: memory.promoted,
  });

  const document = (hit: SearchHit) => {
    const line = `${hit.entityType} ${label(hit.sourceStreamId ?? "")} ${hit.snippet}`;

    if (hit.entityType === "message") {
      return `${line} ${label(hit.entityId)}`;
    }

    if (hit.entityType === "memory") {
      const sources = hit.metadata.sourceMessageIds;
      const ids = Array.isArray(sources) ? sources.map((id) => label(String(id))).join(",") : "missing";

      return `${line} ${hit.promoted} ${ids}`;
    }

    return line;
  };

  const snapshot = async (sdk: MessageLayerClient) => {
    const [memory, promoted, search, suggest] = await Promise.all([
      sdk.searchMemory("orchid"),
      sdk.listPromotedMemory(),
      sdk.search("orchid"),
      sdk.searchSuggest("orchid"),
    ]);

    return {
      memories: ordered(memory.hits.map((hit) => unit(hit.unit))),
      promoted: ordered(promoted.map((memoryUnit) => unit(memoryUnit))),
      documents: Arr.sort(search.hits.map((hit) => document(hit)), Order.String),
      suggestions: Arr.sort(
        suggest.suggestions.map((s) => `${label(s.entityId)} ${s.label}`),
        Order.String,
      ),
    };
  };

  return { owner, reader, outsider, channel, control, labels, append, snapshot, unit };
};

// Derivation runs in a worker. Wait for the new source in the mixed index before comparing views.
const indexed = async (owner: MessageLayerClient, source: string, text: string) => {
  const deadline = Date.now() + 5000;

  do {
    const { hits } = await owner.search("orchid", { entityTypes: ["memory"] });

    const found = hits.find(({ snippet, metadata }) =>
      snippet === text && Array.isArray(metadata.sourceMessageIds) && metadata.sourceMessageIds.includes(source));

    if (found !== undefined) {
      return found.entityId;
    }

    await delay(10);
  } while (Date.now() < deadline);

  throw new Error(`Missing indexed memory for ${text}, source ${source}`);
};

const status = async (request: Promise<unknown>) => {
  try {
    await request;

    return 200;
  } catch (error) {
    if (error instanceof MessageLayerHttpError) {
      return error.status;
    }

    throw error;
  }
};

const corrupt = (checkpoint: string, value: Observation["value"]) => (trace: readonly Observation[]) =>
  trace.map((item) => item.checkpoint === checkpoint ? { ...item, value } : item);

oracleProperty({
  id: LAW,
  law: {
    statement:
      "Edits, redactions and channel deletion update memory, mixed search and thread suggestions. " +
      "Promotion shares only approved sources, including when identical text arrives later.",
    authority: "docs/spec/http-api.md (Memory, Search, channel deletion)",
    limits: "Sentence memory and keyword search on PGlite with one private thread and a public control.",
  },
  owns: [
    "src/plugins/memory/routes.ts", "src/plugins/memory/schemas.ts", "src/plugins/memory/messages.ts",
    "src/plugins/memory/promotion.ts", "src/plugins/search/routes.ts", "src/plugins/search/indexer.ts",
    "src/plugins/search/documents.ts",
  ],
  histories: {
    enumerated: histories,
    states: ["edit", "redact", "unpromoted sole source redacted", "shared sources", "later duplicate", "channel deleted"],
  },
  label: ({ promoteRoot, change, before, after }) =>
    promoteRoot
      ? `${change} with ${Number(before)} earlier and ${Number(after)} later duplicates`
      : `${change} an unpromoted sole source`,
  model,
  driver: async ({ promoteRoot, before, after, change }, observe) => {
    const { owner, reader, outsider, channel, control, labels, append, snapshot, unit } = await setup();
    const root = await append(channel, "root", ROOT);
    const { threadId } = await owner.createThread(channel, root, "private");
    labels.set(threadId, "thread");
    const reply = await append(threadId, "reply", REPLY);
    const controlId = await append(control, "public", PUBLIC);

    if (before) {
      await indexed(owner, await append(channel, "early", ROOT), ROOT);
      observe("reach", "shared sources");
    }

    const rootMemory = await indexed(owner, root, ROOT);
    const replyMemory = await indexed(owner, reply, REPLY);
    await indexed(owner, controlId, PUBLIC);
    observe("initial", await snapshot(owner));
    observe("hidden", await snapshot(reader));

    if (promoteRoot) {
      await owner.promoteMemory(rootMemory, "Approved decision");
    }

    await owner.promoteMemory(replyMemory, "Approved reply");

    if (after) {
      await indexed(owner, await append(channel, "late", ROOT), ROOT);
      observe("reach", "later duplicate");
    }

    observe("promoted", await snapshot(owner));
    observe("shared", await snapshot(reader));
    observe("outsider", await Promise.all([
      status(outsider.searchMemory("orchid")),
      status(outsider.search("orchid")),
      status(outsider.promoteMemory(rootMemory)),
    ]));
    const missingMemory = await reader.searchMemory("absentxyz");
    const missingSearch = await reader.search("absentxyz");
    observe("nonmatch", [missingMemory.hits.length, missingSearch.hits.length]);

    if (change === "edit") {
      await owner.editMessage(root, [{ type: "text", payload: { text: EDIT } }]);
      await indexed(owner, root, EDIT);
    } else {
      await owner.redactMessage(root);
      if (!promoteRoot && !before && !after) {
        observe("reach", "unpromoted sole source redacted");
      }
    }

    observe("reach", change);
    observe("changed", await snapshot(owner));
    observe("remaining", await snapshot(reader));
    const sourceList = await owner.listMemory(channel);
    observe("sourceList", ordered(sourceList.map((memory) => unit(memory))));
    observe("originalId", await status(owner.getMemory(rootMemory)));

    await owner.deleteChannel(channel);
    observe("reach", "channel deleted");
    observe("deleted", await snapshot(owner));
    observe("afterDelete", await snapshot(reader));
    observe("deletedIds", [await status(owner.getMemory(rootMemory)), await status(owner.getMemory(replyMemory))]);
  },
  check: (_plan, observations, expected) => {
    for (const [checkpoint, value] of Object.entries(expected)) {
      const actual = observations.find((item) => item.checkpoint === checkpoint)?.value;
      const difference = differs(checkpoint, LAW, actual, value);

      if (difference !== undefined) {
        return difference;
      }
    }

    return pass;
  },
  calibrations: [
    {
      name: "catches an outsider promoting a shared memory",
      law: LAW,
      history: { enumerated: 0 },
      corrupt: corrupt("outsider", [403, 403, 200]),
    },
    {
      name: "catches a redacted sole source in the stream list",
      law: LAW,
      history: { enumerated: 1 },
      corrupt: corrupt("sourceList", [{ text: ROOT, stream: "private", sources: ["root"], promoted: true }]),
    },
    {
      name: "catches an unpromoted memory retained after its sole source is redacted",
      law: LAW,
      history: { enumerated: "redact an unpromoted sole source" },
      corrupt: corrupt("sourceList", [{ text: ROOT, stream: "private", sources: ["root"], promoted: false }]),
    },
    {
      name: "catches a later duplicate inheriting promotion",
      law: LAW,
      history: { enumerated: 2 },
      corrupt: corrupt("originalId", 200),
    },
    {
      name: "catches a promoted reply retained after deleting its channel",
      law: LAW,
      history: { enumerated: 0 },
      corrupt: corrupt("deletedIds", [404, 200]),
    },
  ],
});
