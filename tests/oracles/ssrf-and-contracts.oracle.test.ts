import { setTimeout as delay } from "node:timers/promises";
import { constant, constantFrom, integer, oneof, record, tuple } from "fast-check";
import type { Arbitrary } from "fast-check";
import { differs, oracleProperty, pass } from "@tanstack/oracles";
import type { Observation } from "@tanstack/oracles";
import { Array as Arr, Order, Schema } from "effect";
import { aroundAll } from "vitest";
import {
  assertWebhookEndpointSafe,
  BlockedEndpointError,
  classifyBlockedIp,
} from "../../src/plugins/webhook-ssrf-guard.js";
import { startServer } from "../../src/server-runtime.js";
import type { Principal } from "../../src/types.js";
import { MessageLayerClient } from "../../src/sdk/index.js";

type Ipv4Octets = readonly [number, number, number, number];

type Ipv4Range = readonly [start: number, end: number];

const toIpv4Number = (octets: Ipv4Octets): number =>
  octets[0] * 16_777_216 + octets[1] * 65_536 + octets[2] * 256 + octets[3];

// Independent IANA Special-Purpose IPv4 ranges as inclusive 32-bit integer intervals.
const BLOCKED_IPV4_RANGES: readonly Ipv4Range[] = [
  [toIpv4Number([0, 0, 0, 0]), toIpv4Number([0, 255, 255, 255])],
  [toIpv4Number([10, 0, 0, 0]), toIpv4Number([10, 255, 255, 255])],
  [toIpv4Number([100, 64, 0, 0]), toIpv4Number([100, 127, 255, 255])],
  [toIpv4Number([127, 0, 0, 0]), toIpv4Number([127, 255, 255, 255])],
  [toIpv4Number([169, 254, 0, 0]), toIpv4Number([169, 254, 255, 255])],
  [toIpv4Number([172, 16, 0, 0]), toIpv4Number([172, 31, 255, 255])],
  [toIpv4Number([192, 0, 0, 0]), toIpv4Number([192, 0, 0, 255])],
  [toIpv4Number([192, 0, 2, 0]), toIpv4Number([192, 0, 2, 255])],
  [toIpv4Number([192, 168, 0, 0]), toIpv4Number([192, 168, 255, 255])],
  [toIpv4Number([198, 18, 0, 0]), toIpv4Number([198, 19, 255, 255])],
  [toIpv4Number([198, 51, 100, 0]), toIpv4Number([198, 51, 100, 255])],
  [toIpv4Number([203, 0, 113, 0]), toIpv4Number([203, 0, 113, 255])],
  [toIpv4Number([224, 0, 0, 0]), toIpv4Number([255, 255, 255, 255])],
];

const isBlockedIpv4Octets = (octets: Ipv4Octets): boolean => {
  const n = toIpv4Number(octets);

  return BLOCKED_IPV4_RANGES.some(([start, end]) => n >= start && n <= end);
};

type IpProbe =
  | { kind: "v4"; octets: Ipv4Octets }
  | { kind: "v4MappedUrl"; octets: Ipv4Octets }
  | { kind: "v6ExpandedLoopback" }
  | { kind: "v6ExpandedUnspecified" }
  | { kind: "v6To4"; octets: Ipv4Octets }
  | { kind: "nat64"; octets: Ipv4Octets }
  | { kind: "teredo" }
  | { kind: "publicV6" };

const octetArb = oneof(
  constantFrom(0, 1, 8, 10, 64, 100, 127, 169, 172, 192, 198, 203, 224, 240, 254, 255),
  integer({ min: 0, max: 255 }),
);

const octetsArb: Arbitrary<Ipv4Octets> = tuple(octetArb, octetArb, octetArb, octetArb);

const ipProbeArb: Arbitrary<IpProbe> = oneof(
  record({ kind: constant("v4" as const), octets: octetsArb }),
  record({ kind: constant("v4MappedUrl" as const), octets: octetsArb }),
  record({ kind: constant("v6ExpandedLoopback" as const) }),
  record({ kind: constant("v6ExpandedUnspecified" as const) }),
  record({ kind: constant("v6To4" as const), octets: octetsArb }),
  record({ kind: constant("nat64" as const), octets: octetsArb }),
  record({ kind: constant("teredo" as const) }),
  record({ kind: constant("publicV6" as const) }),
);

const probeModelBlocked = (probe: IpProbe): boolean => {
  switch (probe.kind) {
    case "v4":
    case "v4MappedUrl":
    case "v6To4":
    case "nat64": {
      return isBlockedIpv4Octets(probe.octets);
    }

    case "v6ExpandedLoopback":
    case "v6ExpandedUnspecified":
    case "teredo": {
      return true;
    }

    case "publicV6": {
      return false;
    }
  }
};

const probeToUrl = (probe: IpProbe): string => {
  switch (probe.kind) {
    case "v4": {
      return `http://${probe.octets.join(".")}/hook`;
    }

    case "v4MappedUrl": {
      return `http://[::ffff:${probe.octets.join(".")}]/hook`;
    }

    case "v6ExpandedLoopback": {
      return "http://[0:0:0:0:0:0:0:1]/hook";
    }

    case "v6ExpandedUnspecified": {
      return "http://[0:0:0:0:0:0:0:0]/hook";
    }

    case "v6To4": {
      const [a, b, c, d] = probe.octets;
      const hi = (a * 256 + b).toString(16);
      const lo = (c * 256 + d).toString(16);

      return `http://[2002:${hi}:${lo}::1]/hook`;
    }

    case "nat64": {
      return `http://[64:ff9b::${probe.octets.join(".")}]/hook`;
    }

    case "teredo": {
      return "http://[2001:0:4136:e378:8000:63bf:3fff:fdd2]/hook";
    }

    case "publicV6": {
      return "http://[2606:4700:4700::1111]/hook";
    }
  }
};

const recordProbeReach = (plan: IpProbe, markReach: (state: string) => void): void => {
  if (plan.kind === "v4MappedUrl" && plan.octets[0] === 169 && plan.octets[1] === 254) {
    markReach("v4-mapped-metadata-url");
  }

  if (plan.kind === "v6ExpandedLoopback") {
    markReach("expanded-v6-loopback");
  }

  if (plan.kind === "v6To4" && plan.octets[0] === 127) {
    markReach("v6to4-loopback");
  }

  if (plan.kind === "nat64" && plan.octets[0] === 169) {
    markReach("nat64-metadata");
  }

  if (plan.kind === "teredo") {
    markReach("teredo");
  }

  if (plan.kind === "publicV6") {
    markReach("public-v6");
  }
};

oracleProperty({
  id: "ml-ssrf-ip-classification",
  law: {
    statement:
      "For every IPv4 and IPv6 endpoint representation (including WHATWG URL hex-normalized IPv4-mapped IPv6, expanded loopback/unspecified, 6to4, NAT64, and Teredo), assertWebhookEndpointSafe and classifyBlockedIp block every non-globally-routable address and allow globally routable addresses.",
    authority: "src/plugins/webhook-ssrf-guard.ts, IANA Special-Purpose IPv4/IPv6 Address Registries",
    limits: "Covers IP literal classification and WHATWG URL normalization without live network calls.",
  },
  owns: ["src/plugins/webhook-ssrf-guard.ts"],
  histories: {
    arbitrary: ipProbeArb,
    runs: 80,
    fixedSeeds: [101, 2026],
    states: [
      "v4-mapped-metadata-url",
      "expanded-v6-loopback",
      "v6to4-loopback",
      "nat64-metadata",
      "teredo",
      "public-v6",
    ],
    constructed: [
      {
        name: "IPv4-mapped cloud metadata URL normalized to hex by WHATWG URL",
        enters: ["v4-mapped-metadata-url"],
        build: () => ({ kind: "v4MappedUrl", octets: [169, 254, 169, 254] }),
      },
      {
        name: "expanded IPv6 loopback",
        enters: ["expanded-v6-loopback"],
        build: () => ({ kind: "v6ExpandedLoopback" }),
      },
      {
        name: "6to4 embedding 127.0.0.1",
        enters: ["v6to4-loopback"],
        build: () => ({ kind: "v6To4", octets: [127, 0, 0, 1] }),
      },
      {
        name: "NAT64 embedding 169.254.169.254",
        enters: ["nat64-metadata"],
        build: () => ({ kind: "nat64", octets: [169, 254, 169, 254] }),
      },
      {
        name: "Teredo prefix",
        enters: ["teredo"],
        build: () => ({ kind: "teredo" }),
      },
      {
        name: "public IPv6 allowed",
        enters: ["public-v6"],
        build: () => ({ kind: "publicV6" }),
      },
    ],
    bases: 1,
  },
  model: (plan) => probeModelBlocked(plan),
  driver: async (plan, observe) => {
    recordProbeReach(plan, (state) => {
      observe("reach", state);
    });

    const url = probeToUrl(plan);
    let blocked = false;

    try {
      await assertWebhookEndpointSafe(url);
    } catch (error) {
      if (!(error instanceof BlockedEndpointError)) {
        throw error;
      }

      blocked = true;
    }

    const parsed = new URL(url);

    const host =
      parsed.hostname.startsWith("[") && parsed.hostname.endsWith("]")
        ? parsed.hostname.slice(1, -1)
        : parsed.hostname;

    const directBlocked = classifyBlockedIp(host) !== null;
    observe("blocked", { endpointBlocked: blocked, directBlocked });
  },
  check: (_plan, observations, expected) => {
    const actual = observations.find((o) => o.checkpoint === "blocked")?.value;

    return (
      differs("blocked", "ml-ssrf-ip-classification", actual, {
        endpointBlocked: expected,
        directBlocked: expected,
      }) ?? pass
    );
  },
  calibrations: [
    {
      name: "rejects bypassed IPv4-mapped metadata URL",
      law: "ml-ssrf-ip-classification",
      history: { constructed: "IPv4-mapped cloud metadata URL normalized to hex by WHATWG URL" },
      corrupt: (trace) =>
        trace.map((obs) =>
          obs.checkpoint === "blocked"
            ? { ...obs, value: { endpointBlocked: false, directBlocked: false } }
            : obs,
        ),
    },
  ],
});

const CONTRACT = "ml-http-sdk-contracts";
const QUERY = "zephyrium";

const cases = [
  { seen: 0, ack: 0, role: "human", valid: "AA==", bytes: [0], invalid: "%%%not-base64%%%" },
  { seen: 3, ack: 1, role: "agent", valid: "+/8=", bytes: [251, 255], invalid: "AA=A" },
  { seen: 42, ack: 0, role: "app", valid: "AAEC", bytes: [0, 1, 2], invalid: "AAA" },
  { seen: 2_147_483_646, ack: 1, role: "human", valid: "AA==", bytes: [0], invalid: "AAA" },
] as const;

type Contract = (typeof cases)[number];

const cursorResponse = Schema.decodeUnknownPromise(Schema.Struct({
  cursor: Schema.Struct({ lastSeenSeq: Schema.Finite, lastAckSeq: Schema.Finite }),
}));

const contractModel = ({ seen, ack, role, bytes }: Contract) => ({
  initialCursor: null,
  httpCursor: { lastSeenSeq: seen, lastAckSeq: ack },
  sdkCursor: [seen + 1, ack + 1],
  defaultAck: [seen, seen],
  otherStream: null,
  invalidBase64: 400,
  artifact: { status: 200, size: bytes.length, bytes, listed: ["valid.bin"] },
  actor: [`actor ${role} ${QUERY} ${role}`],
  suggestions: [`${QUERY} agent`, `${QUERY} app`, `${QUERY} human`],
  scoped: [`memory ${QUERY} east`, `message ${QUERY} east`],
  messages: [`message ${QUERY} east`, `message ${QUERY} west`],
  memory: [`${QUERY} east`],
  promoted: [`${QUERY} west`, "Published", true],
  limits: [1, 1, 1],
  response: [QUERY, false, QUERY, false],
});

const startContracts = async () =>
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

let contracts: ReturnType<typeof startContracts> | undefined = undefined;

aroundAll(async (runSuite) => {
  try {
    await runSuite();
  } finally {
    const current = await contracts;
    await current?.close();
  }
});

const setupContracts = async () => {
  contracts ??= startContracts();
  const { service, address: baseUrl } = await contracts;
  const orgId = await service.createOrg("ContractOrg");

  const principal: Principal = {
    actorId: await service.createActor(orgId, "human", `${QUERY} human`),
    orgId,
    scopes: ["channel:create", "message:append", "memory:promote"],
    provider: "oracle",
  };

  const sdk = new MessageLayerClient({ baseUrl, principal });
  await sdk.createActor({ orgId, displayName: `${QUERY} agent`, actorType: "agent" });
  await sdk.createActor({ orgId, displayName: `${QUERY} app`, actorType: "app" });
  const { channelId: east } = await sdk.createChannel("east");
  const { channelId: west } = await sdk.createChannel("west");

  const http = async (path: string, body?: Readonly<Record<string, string | number>>) =>
    fetch(`${baseUrl}/v1/${path}`, {
      method: body === undefined ? "GET" : "POST",
      headers: { "x-principal": JSON.stringify(principal), "content-type": "application/json" },
      body: body === undefined ? undefined : JSON.stringify(body),
    });

  return { sdk, east, west, http };
};

type Clients = Awaited<ReturnType<typeof setupContracts>>;

type Observe = (checkpoint: string, value: Observation["value"]) => void;

const cursors = async ({ sdk, east, west, http }: Clients, { seen, ack }: Contract, observe: Observe) => {
  observe("initialCursor", await sdk.getCursor(east));
  await sdk.updateCursor(east, seen, ack);
  const response = await http(`streams/${east}/cursor`);
  const result = await cursorResponse(await response.json());
  observe("httpCursor", result.cursor);
  observe("otherStream", await sdk.getCursor(west));

  const written = await http("cursors", { streamId: east, lastSeenSeq: seen + 1, lastAckSeq: ack + 1 });

  if (!written.ok) {
    throw new Error(`cursor write failed with ${written.status}`);
  }

  await written.text();
  const cursor = await sdk.getCursor(east);
  observe("sdkCursor", [cursor?.lastSeenSeq, cursor?.lastAckSeq]);

  await sdk.updateCursor(west, seen);
  const other = await sdk.getCursor(west);
  observe("defaultAck", [other?.lastSeenSeq, other?.lastAckSeq]);
};

const artifacts = async ({ sdk, east, http }: Clients, { valid, invalid }: Contract, observe: Observe) => {
  const target = { streamId: east, streamType: "channel", contentType: "application/octet-stream" } as const;
  const rejected = await http("artifacts", { ...target, filename: "bad.bin", contentBase64: invalid });
  observe("invalidBase64", rejected.status);
  await rejected.text();

  const saved = await sdk.registerArtifact({ ...target, filename: "valid.bin", content: valid });
  const content = await http(`artifacts/${saved.id}/content`);
  const listed = await sdk.listStreamArtifacts(east);
  observe("artifact", {
    status: content.status,
    size: saved.size,
    bytes: [...new Uint8Array(await content.arrayBuffer())],
    listed: listed.map((item) => item.filename),
  });
};

const publish = async (sdk: MessageLayerClient, streamId: string, direction: string) => {
  const message = await sdk.appendMessage({
    streamId,
    streamType: "channel",
    parts: [{ type: "text", payload: { text: `${QUERY} ${direction}` } }],
    idempotencyKey: direction,
  });

  if (!message.ok) {
    throw new Error(`append denied for ${direction}`);
  }

  const deadline = Date.now() + 5000;

  do {
    const units = await sdk.listMemory(streamId);
    const unit = units.find((entry) => entry.sourceMessageIds.includes(message.messageId));

    if (unit !== undefined) {
      return unit.id;
    }

    await delay(10);
  } while (Date.now() < deadline);

  throw new Error(`memory missing for ${direction}`);
};

const searches = async ({ sdk, east, west }: Clients, { role }: Contract, observe: Observe) => {
  await publish(sdk, east, "east");
  const memoryId = await publish(sdk, west, "west");
  await sdk.promoteMemory(memoryId, "Published");
  const promoted = await sdk.getMemory(memoryId);
  observe("promoted", [promoted.canonicalText, promoted.promotionSummary, promoted.promoted]);

  const actors = await sdk.search(QUERY, { entityTypes: ["actor"], actorType: role });
  observe("actor", actors.hits.map((hit) => `${hit.entityType} ${hit.actorType} ${hit.title}`));
  const suggest = await sdk.searchSuggest("ZePhYr");
  observe("suggestions", Arr.sort(suggest.suggestions.map((hit) => hit.label), Order.String));

  const scoped = await sdk.search(QUERY, { streamId: east });

  const scopedHits = scoped.hits.map((hit) =>
    hit.sourceStreamId === east ? `${hit.entityType} ${hit.snippet}` : "wrong stream");

  observe("scoped", Arr.sort(scopedHits, Order.String));
  const messages = await sdk.search(QUERY, { entityTypes: ["message"] });
  observe("messages", Arr.sort(messages.hits.map((hit) => `${hit.entityType} ${hit.snippet}`), Order.String));
  const memory = await sdk.searchMemory(QUERY, { streamId: east });
  observe("memory", memory.hits.map(({ unit }) =>
    unit.sourceStreamId === east ? unit.canonicalText : "wrong stream"));
  const limited = await sdk.search(QUERY, { limit: 1 });
  const oneMemory = await sdk.searchMemory(QUERY, { limit: 1 });
  const oneSuggestion = await sdk.searchSuggest(QUERY, { limit: 1 });
  observe("limits", [limited.hits.length, oneMemory.hits.length, oneSuggestion.suggestions.length]);
  observe("response", [scoped.query, scoped.degraded, memory.query, memory.degraded]);
};

const changeContract = (checkpoint: string, value: Observation["value"]) => (trace: readonly Observation[]) =>
  trace.map((item) => item.checkpoint === checkpoint ? { ...item, value } : item);

oracleProperty({
  id: CONTRACT,
  law: {
    statement:
      "SDK and HTTP exchange both cursor positions and binary artifacts. Search filters retain " +
      "matching entities and exclude other streams, entity types and actor types.",
    authority: "docs/spec/http-api.md (Cursors, Artifacts, Memory, Search), src/sdk/index.ts",
    limits: "Real HTTP server with PGlite, sentence memory and keyword search.",
  },
  owns: [
    "src/http/routes-messages.ts", "src/http/routes-resources.ts", "src/sdk/client-streams.ts",
    "src/sdk/client-governance.ts", "src/sdk/client-plugins.ts", "src/plugins/memory.ts", "src/plugins/search.ts",
  ],
  histories: { enumerated: cases, states: ["human", "agent", "app"] },
  label: ({ role, seen, ack }) => `${role} with ${seen} seen and ${ack} acknowledged`,
  model: contractModel,
  driver: async (plan, observe) => {
    const clients = await setupContracts();
    await cursors(clients, plan, observe);
    await artifacts(clients, plan, observe);
    await searches(clients, plan, observe);
    observe("reach", plan.role);
  },
  check: (_plan, observations, expected) => {
    for (const [checkpoint, value] of Object.entries(expected)) {
      const actual = observations.find((item) => item.checkpoint === checkpoint)?.value;
      const difference = differs(checkpoint, CONTRACT, actual, value);

      if (difference !== undefined) {
        return difference;
      }
    }

    return pass;
  },
  calibrations: [
    {
      name: "rejects bad base64 returning 200",
      law: CONTRACT,
      history: { enumerated: 0 },
      corrupt: changeContract("invalidBase64", 200),
    },
    {
      name: "rejects an acknowledgment overwritten by the seen position",
      law: CONTRACT,
      history: { enumerated: 1 },
      corrupt: changeContract("sdkCursor", [4, 4]),
    },
    {
      name: "rejects a filter that drops all matching documents",
      law: CONTRACT,
      history: { enumerated: 2 },
      corrupt: changeContract("scoped", []),
    },
    {
      name: "rejects another stream's promoted memory",
      law: CONTRACT,
      history: { enumerated: 0 },
      corrupt: changeContract("memory", [`${QUERY} east`, `${QUERY} west`]),
    },
  ],
});
