/**
 * This oracle owns what the API makes of a value that Postgres can't store: a text with the
 * character U+0000, or a number beyond its 32-bit integers.
 *
 * ```ts
 * POST /v1/channels { name: "general" }                         // 200
 * POST /v1/channels { name: "gen\u0000eral" }                   // 400
 * GET  /v1/streams/:streamId/messages?afterSeq=2147483648       // 400
 * ```
 *
 * Both are valid JSON and valid query strings. Some fields only fail at the database boundary.
 * A `500` for them tells a client to try again, and it will get the same answer for ever.
 *
 * The law: a refused request returns `400 VALIDATION` and leaves the database unchanged.
 * Message payloads stored as JSON round-trip exactly. Cursor updates share one stream so
 * each attempt checks both sequence numbers left by the last accepted update.
 * The histories cover core routes with existing resource ids.
 */
import { isDeepStrictEqual } from "node:util";
import type { Observation, Verdict } from "@tanstack/oracles";
import { differs, oracleProperty, pass } from "@tanstack/oracles";
import { Schema } from "effect";
import type { Arbitrary } from "fast-check";
import { array, constantFrom, oneof, record } from "fast-check";
import { afterAll } from "vitest";
import { defaultServerConfig } from "../../src/config.js";
import type { SqlDatabase } from "../../src/db.js";
import type { RunningServer } from "../../src/server-runtime.js";
import { startServer } from "../../src/server-runtime.js";
import type { Principal } from "../../src/types.js";

const LAW = "ml-request-values";

type World = {
  readonly orgId: string;
  readonly actorId: string;
  readonly cursorStream: string;
  readonly channel: () => Promise<string>;
  readonly message: (streamId: string) => Promise<string>;
  readonly grant: () => Promise<string>;
  readonly permissionRequest: () => Promise<string>;
};

type Call = {
  readonly method: "GET" | "POST" | "DELETE";
  readonly path: string;
  readonly body?: object;
  readonly readBack?: { streamId: string; parts: readonly object[] };
};

/** Gives the value of a field: the ordinary one, or the bad one if it is this field's turn. */
type Fill = (field: string, ordinary: string | number) => string | number;

/** The same, encoded for a URL. */
type FillPath = (field: string, ordinary: string | number) => string;

type FieldKind = "text" | "json" | "number";

type Request = {
  readonly fields: Readonly<Record<string, FieldKind>>;
  readonly isRead?: true;
  readonly send: (world: World, fill: Fill, inPath: FillPath) => Promise<Call>;
};

const append = async (world: World, part: object, fill: Fill): Promise<Call> => {
  const streamId = await world.channel();
  const parts = [part];

  return {
    method: "POST",
    path: "/v1/messages",
    body: {
      streamId: fill("streamId", streamId),
      streamType: "channel",
      idempotencyKey: fill("idempotencyKey", "once"),
      parts,
    },
    readBack: { streamId, parts },
  };
};

const query = (route: "messages" | "unread"): Request => ({
  fields: {
    streamId: "text",
    channelId: "text",
    authorActorId: "text",
    excludeActorId: "text",
    mentionedActorId: "text",
    commandOwnerActorId: "text",
    targetActorId: "text",
    commandName: "text",
  },
  isRead: true,
  send: async (world, _, inPath) => {
    const channel = await world.channel();
    const params = [
      `streamId=${channel}`,
      `streamId=${inPath("streamId", channel)}`,
      `channelId=${inPath("channelId", channel)}`,
      `authorActorId=${inPath("authorActorId", world.actorId)}`,
      `excludeActorId=${inPath("excludeActorId", "other")}`,
      `mentionedActorId=${inPath("mentionedActorId", world.actorId)}`,
      `commandOwnerActorId=${inPath("commandOwnerActorId", world.actorId)}`,
      `targetActorId=${inPath("targetActorId", world.actorId)}`,
      `commandName=${inPath("commandName", "deploy")}`,
    ];

    return { method: "GET", path: `/v1/${route}?${params.join("&")}` };
  },
});

const REQUESTS: Readonly<Record<string, Request>> = {
  "create an org": {
    fields: { name: "text" },
    send: async (_, fill) => ({
      method: "POST",
      path: "/v1/orgs",
      body: { name: fill("name", "Acme") },
    }),
  },
  "create an actor": {
    fields: { orgId: "text", displayName: "text" },
    send: async ({ orgId }, fill) => ({
      method: "POST",
      path: "/v1/actors",
      body: {
        orgId: fill("orgId", orgId),
        actorType: "agent",
        displayName: fill("displayName", "Bot"),
      },
    }),
  },
  "create a channel": {
    fields: { name: "text" },
    send: async (_, fill) => ({
      method: "POST",
      path: "/v1/channels",
      body: { name: fill("name", "general") },
    }),
  },
  "start a thread": {
    fields: { channelId: "text", parentMessageId: "text" },
    send: async (world, fill) => {
      const channelId = await world.channel();

      return {
        method: "POST",
        path: "/v1/threads",
        body: {
          channelId: fill("channelId", channelId),
          parentMessageId: fill("parentMessageId", await world.message(channelId)),
        },
      };
    },
  },
  "post a text": {
    fields: { streamId: "text", idempotencyKey: "text", text: "json" },
    send: async (world, fill) =>
      append(world, { type: "text", payload: { text: fill("text", "hi") } }, fill),
  },
  "post a mention": {
    fields: { actorId: "text", label: "json" },
    send: async (world, fill) =>
      append(
        world,
        {
          type: "mention",
          payload: { actorId: fill("actorId", world.actorId), label: fill("label", "Ada") },
        },
        fill,
      ),
  },
  "post a command": {
    fields: { command: "text", args: "json" },
    send: async (world, fill) =>
      append(
        world,
        {
          type: "command",
          payload: { command: fill("command", "deploy"), args: { to: fill("args", "production") } },
        },
        fill,
      ),
  },
  "register a command": {
    fields: { name: "text", description: "text", argsSchema: "json", channelId: "text" },
    send: async (world, fill) => ({
      method: "POST",
      path: "/v1/commands",
      body: {
        name: fill("name", "deploy"),
        description: fill("description", "Deploys the app"),
        argsSchema: { title: fill("argsSchema", "Deploy") },
        channelId: fill("channelId", await world.channel()),
      },
    }),
  },
  "edit a message": {
    fields: { messageId: "text", text: "json", actorId: "text", label: "json" },
    send: async (world, fill, inPath) => {
      const streamId = await world.channel();
      const messageId = inPath("messageId", await world.message(streamId));
      const parts = [
        { type: "text", payload: { text: fill("text", "hi again") } },
        {
          type: "mention",
          payload: { actorId: fill("actorId", world.actorId), label: fill("label", "Ada") },
        },
      ];

      return {
        method: "POST",
        path: `/v1/messages/${messageId}/edit`,
        body: { parts },
        readBack: { streamId, parts },
      };
    },
  },
  "redact a message": {
    fields: { messageId: "text", reason: "text" },
    send: async (world, fill, inPath) => ({
      method: "POST",
      path: `/v1/messages/${inPath("messageId", await world.message(await world.channel()))}/redact`,
      body: { reason: fill("reason", "a secret") },
    }),
  },
  "move a cursor": {
    fields: { streamId: "text", lastSeenSeq: "number", lastAckSeq: "number" },
    send: async (world, fill) => ({
      method: "POST",
      path: "/v1/cursors",
      body: {
        streamId: fill("streamId", world.cursorStream),
        lastSeenSeq: fill("lastSeenSeq", 1),
        lastAckSeq: fill("lastAckSeq", 1),
      },
    }),
  },
  "ask for a permission": {
    fields: { action: "text", resourceType: "text", resourceId: "text", context: "json" },
    send: async (_, fill) => ({
      method: "POST",
      path: "/v1/permission-requests",
      body: {
        action: fill("action", "tool:execute:deploy"),
        resourceType: fill("resourceType", "org"),
        resourceId: fill("resourceId", "acme"),
        context: { why: fill("context", "a release") },
      },
    }),
  },
  "approve a permission": {
    fields: { requestId: "text", notes: "text", maxUses: "number" },
    send: async (world, fill, inPath) => ({
      method: "POST",
      path: `/v1/permission-requests/${inPath("requestId", await world.permissionRequest())}/resolve`,
      body: { approve: true, notes: fill("notes", "go"), maxUses: fill("maxUses", 1) },
    }),
  },
  "create a grant": {
    fields: {
      actorId: "text",
      resourceType: "text",
      resourceId: "text",
      capability: "text",
      constraints: "json",
      maxUses: "number",
    },
    send: async ({ actorId }, fill) => ({
      method: "POST",
      path: "/v1/grants",
      body: {
        actorId: fill("actorId", actorId),
        resourceType: fill("resourceType", "org"),
        resourceId: fill("resourceId", "acme"),
        capability: fill("capability", "tool:execute:deploy"),
        constraints: { only: fill("constraints", "staging") },
        maxUses: fill("maxUses", 1),
      },
    }),
  },
  "add a member": {
    fields: { channelId: "text", actorId: "text", role: "text" },
    send: async (world, fill, inPath) => ({
      method: "POST",
      path: `/v1/channels/${inPath("channelId", await world.channel())}/members`,
      body: { actorId: fill("actorId", world.actorId), role: fill("role", "member") },
    }),
  },
  "revoke every grant": {
    fields: { actorId: "text", reason: "text" },
    send: async (world, fill, inPath) => {
      await world.grant();

      return {
        method: "POST",
        path: `/v1/actors/${inPath("actorId", world.actorId)}/revoke-grants`,
        body: { reason: fill("reason", "a leak") },
      };
    },
  },
  "revoke a grant": {
    fields: { grantId: "text" },
    send: async (world, _, inPath) => ({
      method: "POST",
      path: `/v1/grants/${inPath("grantId", await world.grant())}/revoke`,
    }),
  },
  "register a client": {
    fields: { endpoint: "text", metadata: "json" },
    send: async (_, fill) => ({
      method: "POST",
      path: "/v1/clients",
      body: { endpoint: fill("endpoint", "phone"), metadata: { os: fill("metadata", "ios") } },
    }),
  },
  "upload an artifact": {
    fields: { streamId: "text", filename: "text", contentType: "text" },
    send: async (world, fill) => ({
      method: "POST",
      path: "/v1/artifacts",
      body: {
        streamId: fill("streamId", await world.channel()),
        streamType: "channel",
        filename: fill("filename", "report.txt"),
        contentType: fill("contentType", "text/plain"),
        contentBase64: "aGk=",
      },
    }),
  },
  "check a grant": {
    fields: { actorId: "text", capability: "text" },
    isRead: true,
    send: async ({ actorId }, _, inPath) => ({
      method: "GET",
      path: `/v1/grants/check?actorId=${inPath("actorId", actorId)}&capability=${inPath("capability", "x")}`,
    }),
  },
  "read a stream": {
    fields: { streamId: "text", afterSeq: "number" },
    isRead: true,
    send: async (world, _, inPath) => ({
      method: "GET",
      path: `/v1/streams/${inPath("streamId", await world.channel())}/messages?afterSeq=${inPath("afterSeq", 0)}`,
    }),
  },
  "follow a stream": {
    fields: { streamId: "text", fromSeq: "number" },
    isRead: true,
    send: async (world, _, inPath) => ({
      method: "GET",
      path: `/v1/streams/${inPath("streamId", await world.channel())}/subscribe?fromSeq=${inPath("fromSeq", 0)}`,
    }),
  },
  "go on with a search": {
    fields: { streamId: "text", streamSeq: "number" },
    isRead: true,
    send: async (world, fill) => {
      const cursor = {
        createdAt: "2026-01-01T00:00:00.000Z",
        streamId: fill("streamId", await world.channel()),
        streamSeq: fill("streamSeq", 1),
        order: "asc",
      };

      return {
        method: "GET",
        path: `/v1/messages?order=asc&cursor=${Buffer.from(JSON.stringify(cursor)).toString("base64url")}`,
      };
    },
  },
  "search messages": query("messages"),
  "summarize unread": query("unread"),
};

const VALUES = ["ordinary", "U+0000", "unpaired surrogate", "largest", "too large", "negative", "fraction"] as const;

type Value = (typeof VALUES)[number];

const VALUES_OF = {
  text: ["ordinary", "U+0000"],
  json: ["ordinary", "U+0000", "unpaired surrogate", "too large", "negative", "fraction"],
  number: ["ordinary", "largest", "too large", "negative", "fraction"],
} as const satisfies Record<FieldKind, readonly Value[]>;

const spell = (value: Value, ordinary: string | number): string | number =>
  ({
    ordinary,
    "U+0000": `${ordinary}\u0000`,
    "unpaired surrogate": `${ordinary}\uD800`,
    negative: -1,
    fraction: 1.5,
    largest: 2_147_483_647,
    "too large": 2_147_483_648,
  })[value];

const requestOf = (name: string): Request => {
  const request = REQUESTS[name];

  if (request === undefined) {
    throw new TypeError(`no request ${name}`);
  }

  return request;
};

type Attempt = { readonly request: string; readonly field: string; readonly value: Value };
type History = { readonly attempts: readonly Attempt[] };

const attemptsWith = (matches: (kind: FieldKind, value: Value) => boolean): Attempt[] =>
  Object.entries(REQUESTS).flatMap(([request, { fields }]) =>
    Object.entries(fields).flatMap(([field, kind]) =>
      VALUES_OF[kind]
        .filter((value) => matches(kind, value))
        .map((value) => ({ request, field, value })),
    ),
  );

const everyAttempt = attemptsWith(() => true);

const historyArb: Arbitrary<History> = record({
  attempts: array(
    oneof(
      ...everyAttempt.map((attempt) =>
        record({
          request: constantFrom(attempt.request),
          field: constantFrom(attempt.field),
          value: constantFrom(attempt.value),
        }),
      ),
    ),
    { minLength: 1, maxLength: everyAttempt.length },
  ),
});

type Cursor = { readonly lastSeenSeq: number; readonly lastAckSeq: number };

type Answer = {
  readonly status: string;
  readonly hasChanged: boolean;
  readonly cursor?: Cursor | null;
};

const answersTo = ({ attempts }: History): Answer[] => {
  let cursor: Cursor | null = null;

  return attempts.map(({ request, field, value }) => {
    const { fields, isRead } = requestOf(request);
    const isStorable = fields[field] === "json" || value === "ordinary" || value === "largest";

    const answer = isStorable
      ? { status: "accepted", hasChanged: isRead !== true }
      : { status: "400 VALIDATION", hasChanged: false };

    if (request !== "move a cursor") {
      return answer;
    }

    if (isStorable) {
      cursor = {
        lastSeenSeq: field === "lastSeenSeq" && value === "largest" ? 2_147_483_647 : 1,
        lastAckSeq: field === "lastAckSeq" && value === "largest" ? 2_147_483_647 : 1,
      };
    }

    return { ...answer, cursor };
  });
};

const reached = ({ attempts }: History): Set<string> =>
  new Set(attempts.map(({ request, field, value }) => `${request}: ${field} is ${value}`));

const LIST_TABLES = "SELECT table_name AS name FROM information_schema.tables WHERE table_schema='public' ORDER BY table_name";

/** One text that is different after any change to any row. */
const fingerprint = async (db: SqlDatabase): Promise<string> => {
  const { rows } = await db.query(LIST_TABLES);

  const hashes = rows.map(
    ({ name }) =>
      `(SELECT COALESCE(string_agg(md5(t::text), '' ORDER BY md5(t::text)), '') FROM ${name} t)`,
  );

  const answer = await db.query(`SELECT md5(concat_ws(',', ${hashes.join(", ")})) AS hash`);

  return String(answer.rows[0]?.hash);
};

const startWorld = async () =>
  startServer({
    port: 0,
    logger: () => {},
    config: {
      ...defaultServerConfig({}),
      storage: { adapter: "pglite", path: "memory://request-values" },
      artifacts: { kind: "memory" },
      port: 0,
      plugins: [],
    },
  });

let running: Promise<RunningServer> | undefined;

afterAll(async () => {
  await (await running)?.close();
});

const isFailure = Schema.is(Schema.Struct({ code: Schema.String }));

const statusOf = async (response: Response): Promise<string> => {
  try {
    const answer: unknown = await response.json();

    if (response.ok) {
      return "accepted";
    }

    return `${response.status} ${isFailure(answer) ? answer.code : "missing error code"}`;
  } catch (error) {
    if (error instanceof SyntaxError) {
      return `${response.status} invalid JSON`;
    }

    throw error;
  }
};

const drive = async (
  { attempts }: History,
  observe: (checkpoint: string, value: unknown) => void,
): Promise<void> => {
  running ??= startWorld();

  const { address, db, service } = await running;
  const orgId = await service.createOrg("Values");

  const caller: Principal = {
    actorId: await service.createActor(orgId, "human", "caller"),
    orgId,
    scopes: [
      "channel:create",
      "thread:create",
      "message:append",
      "message:redact",
      "command:invoke",
      "command:register",
      "grant:create",
    ],
    provider: "oracle",
  };

  const world: World = {
    orgId,
    actorId: caller.actorId,
    cursorStream: await service.createChannel(caller, "cursor", "public"),
    channel: async () => service.createChannel(caller, "general", "public"),
    message: async (streamId) => {
      const appended = await service.appendMessage(caller, {
        streamId,
        streamType: "channel",
        parts: [{ type: "text", payload: { text: "hi" } }],
        idempotencyKey: "first",
      });

      if (!("messageId" in appended)) {
        throw new TypeError("the append was refused");
      }

      return appended.messageId;
    },
    grant: async () => service.createGrant(caller, caller.actorId, "org", orgId, "x"),
    permissionRequest: async () =>
      service.createPermissionRequest(caller, "tool:execute:deploy", "org", orgId),
  };

  const answers: Answer[] = [];

  for (const { request, field, value } of attempts) {
    const fill = (name: string, ordinary: string | number) =>
      name === field ? spell(value, ordinary) : ordinary;

    const { method, path, body, readBack } = await requestOf(request).send(world, fill, (name, ordinary) =>
      encodeURIComponent(fill(name, ordinary)),
    );

    const before = await fingerprint(db);

    const response = await fetch(`${address}${path}`, {
      method,
      // Fingerprinting can outlast the server's keep-alive timeout between calls.
      headers: {
        "x-principal": JSON.stringify(caller),
        "content-type": "application/json",
        connection: "close",
      },
      ...(body === undefined ? {} : { body: JSON.stringify(body) }),
    });

    let status = await statusOf(response);

    if (response.ok && readBack !== undefined) {
      const messages = await service.listMessages(caller, readBack.streamId);
      const parts = messages.at(0)?.parts.map(({ type, payload }) => ({ type, payload }));

      if (messages.length !== 1 || !isDeepStrictEqual(parts, readBack.parts)) {
        status = "stored different parts";
      }
    }

    const answer = { status, hasChanged: (await fingerprint(db)) !== before };

    if (request === "move a cursor") {
      const stored = await service.getCursor(caller, world.cursorStream);

      const cursor = stored === null
        ? null
        : { lastSeenSeq: stored.lastSeenSeq, lastAckSeq: stored.lastAckSeq };

      answers.push({ ...answer, cursor });
    } else {
      answers.push(answer);
    }
  }

  observe("answers", answers);

  // Each fingerprint scans every table. Retire this history's isolated org
  // after its last observation so later histories do not rescan its rows.
  await service.deleteOrg({ ...caller, scopes: ["org:admin"] }, orgId);
};

const check = (_: History, trace: readonly Observation[], model: readonly Answer[]): Verdict =>
  differs(
    "answers",
    LAW,
    trace.find(({ checkpoint }) => checkpoint === "answers")?.value,
    model,
  ) ?? pass;

const namesOf = (attempts: readonly Attempt[]): string[] => [...reached({ attempts })];

const CURSOR = "an out-of-range cursor is followed by a valid update";

const cursorAttempts: Attempt[] = [
  { request: "move a cursor", field: "lastSeenSeq", value: "ordinary" },
  { request: "move a cursor", field: "lastSeenSeq", value: "too large" },
  { request: "move a cursor", field: "lastSeenSeq", value: "largest" },
  { request: "move a cursor", field: "lastSeenSeq", value: "negative" },
  { request: "move a cursor", field: "lastSeenSeq", value: "fraction" },
  { request: "move a cursor", field: "lastAckSeq", value: "too large" },
  { request: "move a cursor", field: "lastAckSeq", value: "largest" },
  { request: "move a cursor", field: "lastAckSeq", value: "negative" },
  { request: "move a cursor", field: "lastAckSeq", value: "fraction" },
  { request: "move a cursor", field: "lastAckSeq", value: "ordinary" },
];

const everyField = VALUES.map((value) => {
  const attempts = attemptsWith((_, tried) => tried === value);

  return {
    name: `every field with a value that is ${value}`,
    enters: namesOf(attempts),
    build: (): History => ({ attempts }),
  };
});

const replaceAnswer =
  (answer: Partial<Answer>, index = 0) =>
  (trace: readonly Observation[]): Observation[] =>
    trace.map((observation) => ({
      ...observation,
      value: Array.isArray(observation.value)
        ? observation.value.with(index, { ...observation.value[index], ...answer })
        : observation.value,
    }));

oracleProperty({
  id: LAW,
  law: {
    statement:
      "The API answers 400 VALIDATION to a value that Postgres can't store, and leaves the database as it was. It accepts both inside JSON, and numbers up to 2147483647.",
    authority: "docs/spec/errors.md (status codes)",
    limits: "Core routes over HTTP, with one bad field in each request.",
  },
  owns: ["src/core/db.ts", "src/core/utils.ts"],
  histories: {
    arbitrary: historyArb,
    runs: 15,
    fixedSeeds: [7, 2026],
    states: everyField.flatMap((history) => history.enters),
    constructed: [
      ...everyField,
      {
        name: CURSOR,
        enters: namesOf(cursorAttempts),
        build: (): History => ({ attempts: cursorAttempts }),
      },
    ],
    bases: 1,
  },
  model: answersTo,
  reached,
  driver: drive,
  check,
  calibrations: [
    {
      name: "rejects a refused update that lost the previous cursor",
      law: LAW,
      history: { constructed: CURSOR },
      corrupt: replaceAnswer({ cursor: null }, 1),
    },
    {
      name: "rejects an accepted update that kept the old sequence numbers",
      law: LAW,
      history: { constructed: CURSOR },
      corrupt: replaceAnswer({ cursor: { lastSeenSeq: 1, lastAckSeq: 1 } }, 2),
    },
    {
      name: "rejects a successful write that changed the payload",
      law: LAW,
      history: { constructed: "every field with a value that is unpaired surrogate" },
      corrupt: replaceAnswer({ status: "stored different parts" }),
    },
    {
      name: "rejects a 500 for a text with U+0000",
      law: LAW,
      history: { constructed: "every field with a value that is U+0000" },
      corrupt: replaceAnswer({ status: "500 ERROR" }),
    },
    {
      name: "rejects a refused request that left something behind",
      law: LAW,
      history: { constructed: "every field with a value that is U+0000" },
      corrupt: replaceAnswer({ hasChanged: true }),
    },
  ],
});
