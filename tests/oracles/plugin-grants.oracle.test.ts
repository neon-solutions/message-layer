/**
 * This oracle owns how the plugins read a grant: `src/plugins/org-capability.ts`, and one route of
 * every plugin for each capability it asks for.
 *
 * ```ts
 * createGrant(admin, bot, "channel", general, "webhook:subscribe")
 * POST /v1/webhooks/subscriptions // as the bot → 403, the grant is for one channel
 * createGrant(admin, bot, "org", orgId, "webhook:subscribe")
 * POST /v1/webhooks/subscriptions // as the bot → 200
 * ```
 *
 * A plugin that looks for the capability and forgets the resource works in every demo, since nobody
 * hands out a grant to see it refused. The bot with a grant for one channel then receives the events
 * of the whole org.
 *
 * Each history gives a fresh actor some scopes and grants, revokes some of the grants, and then
 * tries the routes on things that somebody else made, because owners need no capability. A list
 * refuses by leaving those out. Read each stream as the grantee and as a peer before revocation,
 * then check all routes again with only the surviving grants.
 */
import type { Observation, Verdict } from "@tanstack/oracles";
import { differs, oracleProperty, pass } from "@tanstack/oracles";
import type { Arbitrary } from "fast-check";
import { array, boolean, constantFrom, record, uniqueArray } from "fast-check";
import { afterAll } from "vitest";
import { defaultServerConfig } from "../../src/config.js";
import { durableStreamsStoragePlugin } from "../../src/plugins/durable-streams-storage.js";
import { durableStreamsPlugin } from "../../src/plugins/durable-streams.js";
import { telegramBridgePlugin } from "../../src/plugins/telegram-bridge.js";
import { webhookPlugin } from "../../src/plugins/webhooks.js";
import type { RunningServer } from "../../src/server-runtime.js";
import { startServer } from "../../src/server-runtime.js";
import type { Principal } from "../../src/types.js";

const LAW = "ml-plugin-grants";

/** What the actor tries, and the capability it needs for that. */
const ROUTES = {
  "subscribe a webhook": "webhook:subscribe",
  "list somebody's webhook": "webhook:read",
  "disable somebody's webhook": "webhook:read",
  "read somebody's stream": "durable_stream:read",
  "write to somebody's stream": "durable_stream:write",
  "read somebody's stored stream": "durable_stream:read",
  "write to somebody's stored stream": "durable_stream:write",
  "set up somebody's Telegram bridge": "bridge:telegram:manage",
  "list somebody's Telegram bridge": "bridge:telegram:manage",
} as const;

/** Routes that need a grant even from a caller whose scopes name the capability. */
const GRANT_ONLY = new Set<string>([
  "read somebody's stored stream",
  "write to somebody's stored stream",
]);

type Route = keyof typeof ROUTES;
type Capability = (typeof ROUTES)[Route];

const routes = Object.keys(ROUTES).filter((name): name is Route => name in ROUTES);
const capabilities = [...new Set(Object.values(ROUTES))];

const RESOURCES = ["the org", "any org", "another org", "a channel", "any channel"] as const;

type Resource = (typeof RESOURCES)[number];

type Grant = {
  readonly capability: Capability;
  readonly resource: Resource;
  readonly isRevoked: boolean;
  readonly expiry: "past" | "future" | "none";
};

type History = { readonly scopes: readonly Capability[]; readonly grants: readonly Grant[] };

const historyArb: Arbitrary<History> = record({
  scopes: uniqueArray(constantFrom(...capabilities), { maxLength: 1 }),
  grants: array(
    record({
      capability: constantFrom(...capabilities),
      resource: constantFrom(...RESOURCES),
      isRevoked: boolean(),
      expiry: constantFrom("past" as const, "future" as const, "none" as const),
    }),
    { maxLength: 6 },
  ),
});

type Answers = Readonly<Record<string, "answered" | "refused">>;

const coversOrg = ({ resource, expiry }: Grant): boolean =>
  expiry !== "past" && (resource === "the org" || resource === "any org");

const modelOf = ({ scopes, grants }: History): Answers => {
  const isAllowed = (route: Route) =>
    (scopes.includes(ROUTES[route]) && !GRANT_ONLY.has(route)) ||
    grants.some((grant) => !grant.isRevoked && grant.capability === ROUTES[route] && coversOrg(grant));

  const readGrant = grants.some((grant) => grant.capability === "durable_stream:read" && coversOrg(grant));

  return {
    ...Object.fromEntries(routes.map((route) => [route, isAllowed(route) ? "answered" : "refused"])),
    "read before revocation": scopes.includes("durable_stream:read") || readGrant ? "answered" : "refused",
    "read storage before revocation": readGrant ? "answered" : "refused",
    "peer reads stream": "refused",
    "peer reads storage": "refused",
  };
};

const reached = ({ scopes, grants }: History): Set<string> => {
  const states = new Set<string>(scopes.map(() => "a scope"));

  for (const { capability, resource, isRevoked, expiry } of grants) {
    if (expiry === "past") {
      states.add("expired grant");
    } else if (expiry === "future") {
      states.add("future expiry");
    }

    if (isRevoked) {
      states.add("a revoked grant");
    } else if (expiry !== "past") {
      states.add(`${capability} for ${resource}`);
    }
  }

  return states;
};

const startWorld = async () =>
  startServer({
    port: 0,
    logger: () => {},
    config: {
      ...defaultServerConfig({}),
      storage: { adapter: "pglite", path: "memory://plugin-grants" },
      artifacts: { kind: "memory" },
      port: 0,
      plugins: [
        webhookPlugin({ allowPrivateNetworks: true }),
        durableStreamsPlugin(),
        durableStreamsStoragePlugin({ mountPath: "/v1/dss" }),
        telegramBridgePlugin({
          publicBaseUrl: "https://bridge.example.com",
          webhookSecretSigningKey: "oracle-signing-key",
        }),
      ],
    },
  });

let world: Promise<RunningServer> | undefined;

afterAll(async () => {
  await (await world)?.close();
});

type Reply = { readonly status: number; readonly body: Readonly<Record<string, unknown>> };

const drive = async (
  { scopes, grants }: History,
  observe: (checkpoint: string, value: unknown) => void,
): Promise<void> => {
  world ??= startWorld();

  const { address, db, service } = await world;
  const orgId = await service.createOrg("Grants");

  const principal = async (name: string, held: readonly string[]): Promise<Principal> => ({
    actorId: await service.createActor(orgId, "agent", name),
    orgId,
    scopes: [...held],
    provider: "oracle",
  });

  const owner = await principal("owner", [
    "channel:create",
    "grant:create",
    "webhook:subscribe",
  ]);

  const bot = await principal("bot", scopes);
  const peer = await principal("peer", []);

  const call = async (
    caller: Principal,
    method: "GET" | "POST" | "PATCH",
    path: string,
    body?: object,
  ): Promise<Reply> => {
    const response = await fetch(`${address}${path}`, {
      method,
      headers: { "x-principal": JSON.stringify(caller), "content-type": "application/json" },
      ...(body === undefined ? {} : { body: JSON.stringify(body) }),
    });

    return { status: response.status, body: await response.json() };
  };

  const create = async (path: string, body: object, id: string): Promise<string> => {
    const reply = await call(owner, "POST", path, body);
    const value = reply.body[id];

    if (typeof value !== "string") {
      throw new TypeError(`${path} answered ${reply.status} ${JSON.stringify(reply.body)}`);
    }

    return value;
  };

  const webhook = { endpoint: "http://127.0.0.1:9/", eventTypes: ["message.appended"] };
  const webhookId = await create("/v1/webhooks/subscriptions", webhook, "subscriptionId");
  const streamId = await create("/v1/durable-streams", {}, "durableStreamId");
  const storedId = await create("/v1/dss", {}, "durableStreamId");
  const channel = await service.createChannel(owner, "general", "public");

  const bridgeId = `bridge-${orgId}`;

  await db.query(
    `INSERT INTO telegram_bridge_setups(
       id,org_id,human_actor_id,channel_id,bot_token_encrypted,bot_id,status,
       auto_bind_on_first_message,webhook_secret_salt,created_at,updated_at
     ) VALUES (?,?,?,?,'token','1','pending_bind',1,'salt','2026-01-01','2026-01-01')`,
    [bridgeId, orgId, owner.actorId, channel],
  );

  const targets: Record<Resource, readonly [string, string | null]> = {
    "the org": ["org", orgId],
    "any org": ["org", null],
    "another org": ["org", "org_other"],
    "a channel": ["channel", channel],
    "any channel": ["channel", null],
  };

  const revoke: string[] = [];

  // The local clock is ahead for the expired grant and behind for the live one.
  const expiryTimes = {
    past: new Date(Date.now() + 60 * 60_000).toISOString().replace("Z", "+02:00"),
    future: new Date(Date.now() - 60 * 60_000).toISOString().replace("Z", "-02:00"),
    none: null,
  };

  for (const { capability, resource, isRevoked, expiry } of grants) {
    const [resourceType, resourceId] = targets[resource];

    const grantId = await service.createGrant(
      owner,
      bot.actorId,
      resourceType,
      resourceId,
      capability,
      expiryTimes[expiry],
    );

    if (isRevoked) {
      revoke.push(grantId);
    }
  }

  const before = {
    "read before revocation": await call(bot, "GET", `/v1/durable-streams/${streamId}/head`),
    "read storage before revocation": await call(bot, "GET", `/v1/dss/${storedId}/head`),
    "peer reads stream": await call(peer, "GET", `/v1/durable-streams/${streamId}/head`),
    "peer reads storage": await call(peer, "GET", `/v1/dss/${storedId}/head`),
  };

  for (const grantId of revoke) {
    await service.revokeGrant(owner, grantId);
  }

  /** A list always answers, so a refusal is one without the entry. */
  const list = async (path: string, entries: string, idOf: string, id: string): Promise<Reply> => {
    const reply = await call(bot, "GET", path);
    const listed = reply.body[entries];

    if (reply.status !== 200 || !Array.isArray(listed)) {
      throw new TypeError(`${path} answered ${reply.status} ${JSON.stringify(reply.body)}`);
    }

    return listed.some((entry) => entry[idOf] === id) ? reply : { ...reply, status: 403 };
  };

  const chunks = { chunks: [{ text: "hi" }] };

  /** Asks for an agent's bridge, which the plugin refuses after it has checked the capability. */
  const bridge = { humanActorId: owner.actorId, channelId: channel, botToken: "12345:oracle" };

  const replies: Record<Route | keyof typeof before, Reply> = {
    ...before,
    "subscribe a webhook": await call(bot, "POST", "/v1/webhooks/subscriptions", webhook),
    "list somebody's webhook": await list(
      "/v1/webhooks/subscriptions",
      "subscriptions",
      "id",
      webhookId,
    ),
    "disable somebody's webhook": await call(
      bot,
      "PATCH",
      `/v1/webhooks/subscriptions/${webhookId}`,
      { enabled: false },
    ),
    "read somebody's stream": await call(bot, "GET", `/v1/durable-streams/${streamId}/head`),
    "write to somebody's stream": await call(
      bot,
      "POST",
      `/v1/durable-streams/${streamId}/chunks`,
      chunks,
    ),
    "read somebody's stored stream": await call(bot, "GET", `/v1/dss/${storedId}/head`),
    "write to somebody's stored stream": await call(
      bot,
      "POST",
      `/v1/dss/${storedId}/chunks`,
      chunks,
    ),
    "set up somebody's Telegram bridge": await call(
      bot,
      "POST",
      "/v1/bridges/telegram/setups",
      bridge,
    ),
    "list somebody's Telegram bridge": await list(
      "/v1/bridges/telegram/setups",
      "setups",
      "setupId",
      bridgeId,
    ),
  };

  const answerOf = ({ status, body }: Reply): string => {
    if (status === 403) {
      return "refused";
    }

    const isAnswer = status === 200 || String(body.error).includes("must reference a human actor");

    return isAnswer ? "answered" : `${status} ${JSON.stringify(body)}`;
  };

  observe(
    "answers",
    Object.fromEntries(Object.entries(replies).map(([name, reply]) => [name, answerOf(reply)])),
  );
};

const check = (_: History, trace: readonly Observation[], model: Answers): Verdict =>
  differs(
    "answers",
    LAW,
    trace.find(({ checkpoint }) => checkpoint === "answers")?.value,
    model,
  ) ?? pass;

const granting = (resource: Resource, expiry: Grant["expiry"] = "none"): History => ({
  scopes: [],
  grants: capabilities.map((capability) => ({ capability, resource, isRevoked: false, expiry })),
});

const constructed = [
  {
    name: "a replacement read grant coexists with revoked stream grants",
    enters: ["a revoked grant", "durable_stream:read for the org", "a scope"],
    build: (): History => ({
      scopes: ["durable_stream:write"],
      grants: [
        { capability: "durable_stream:read", resource: "any org", isRevoked: true, expiry: "none" },
        { capability: "durable_stream:write", resource: "the org", isRevoked: true, expiry: "none" },
        { capability: "durable_stream:read", resource: "the org", isRevoked: false, expiry: "none" },
      ],
    }),
  },
  {
    name: "expired org grants with a positive timezone offset",
    enters: ["expired grant"],
    build: (): History => granting("the org", "past"),
  },
  {
    name: "revoking the only live read grant leaves an expired wildcard",
    enters: ["expired grant", "future expiry", "a revoked grant"],
    build: (): History => ({
      scopes: [],
      grants: [
        { capability: "durable_stream:read", resource: "any org", isRevoked: false, expiry: "past" },
        { capability: "durable_stream:read", resource: "the org", isRevoked: true, expiry: "future" },
      ],
    }),
  },
  {
    name: "a live wildcard survives revocation of the specific grant",
    enters: ["future expiry", "a revoked grant"],
    build: (): History => ({
      scopes: [],
      grants: [
        { capability: "durable_stream:read", resource: "the org", isRevoked: true, expiry: "none" },
        { capability: "durable_stream:read", resource: "any org", isRevoked: false, expiry: "future" },
      ],
    }),
  },
  ...RESOURCES.map((resource) => ({
    name: `every capability for ${resource}`,
    enters: capabilities.map((capability) => `${capability} for ${resource}`),
    build: (): History => granting(resource),
  })),
  {
    name: "a scope next to a revoked grant",
    enters: ["a scope", "a revoked grant"],
    build: (): History => ({
      scopes: ["durable_stream:write"],
      grants: [{ capability: "webhook:read", resource: "the org", isRevoked: true, expiry: "none" }],
    }),
  },
];

const answer =
  (route: Route, value: string) =>
  (trace: readonly Observation[]): Observation[] =>
    trace.map((observation) => ({
      ...observation,
      value: Object.assign({}, observation.value, { [route]: value }),
    }));

oracleProperty({
  id: LAW,
  law: {
    statement:
      "A plugin route that needs a capability answers a caller whose scopes name it or who has an active grant of it for the org, and refuses everyone else. Stored streams need a grant.",
    authority:
      "website/docs/concepts/permissions-and-privacy.mdx (host scopes, grants, built-in capabilities)",
    limits: "Unlimited uses and streams without a linked channel. The peer holds no scopes or grants.",
  },
  owns: ["src/plugins/org-capability.ts"],
  histories: {
    arbitrary: historyArb,
    runs: 25,
    fixedSeeds: [7, 2026],
    states: constructed.flatMap((history) => history.enters),
    constructed,
    bases: 1,
  },
  model: modelOf,
  reached,
  driver: drive,
  check,
  calibrations: [
    {
      name: "rejects access retained after the last live read grant is revoked",
      law: LAW,
      history: { constructed: "revoking the only live read grant leaves an expired wildcard" },
      corrupt: answer("read somebody's stored stream", "answered"),
    },
    {
      name: "rejects a grant for a channel that opens the org",
      law: LAW,
      history: { constructed: "every capability for a channel" },
      corrupt: answer("subscribe a webhook", "answered"),
    },
    {
      name: "rejects a grant for the org that opens nothing",
      law: LAW,
      history: { constructed: "every capability for the org" },
      corrupt: answer("set up somebody's Telegram bridge", "refused"),
    },
  ],
});
