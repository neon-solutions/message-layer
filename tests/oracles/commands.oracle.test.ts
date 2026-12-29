/**
 * This oracle owns the promise that a slash command answers from the approval of its own
 * registration until it is disabled, and only in the scope it was registered for. It owns the
 * command registry, the approval of `command:register` requests, and how a message resolves a name.
 *
 * ```ts
 * registerCommand(deploybot, { name: "deploy", channelId: ops }); // → pending, answers nowhere
 * resolvePermissionRequest(admin, requestId, true); // → active, `command.registered`
 * append(ops, "deploy"); // → commandId of deploybot's registration
 * append(general, "deploybot:deploy"); // → commandId null, `ops` is another scope
 * deleteCommand(deploybot, commandId); // → disabled, answers nowhere, for good
 * ```
 *
 * Why does it matter that approving a request can't bring back a deleted command? The owner
 * withdrew it, or its channel is gone. A command that answers again routes messages to an actor
 * that stopped listening, under an approval nobody expects to have an effect.
 *
 * A registration opens a permission request, and the request names the command in its context. Any
 * member can open a request with a context of their choice, so the context is a description for the
 * approver. The link the server wrote, from the registration to its request, says what an approval
 * activates. A name has a short form, `deploy`, and a long form that adds the display name of the
 * owner, `deploybot:deploy`. Display names are free text: two actors can share one, and one can
 * contain a colon.
 *
 * The law: a registration is active from the approval of the request it opened until it is denied,
 * deleted, or its channel is deleted. Listing and both name forms find the active registrations of
 * the org and of the channel asked about, and no others. docs/spec/http-api.md (Command Registry)
 * states the parts. When it breaks, an approval in one org changes a command in another, a deleted
 * command answers, or a message reaches a command of a private channel from outside it.
 *
 * The model keeps one row per registration: owner, scope, name, status, and whether its request is
 * open. It predicts the outcome of each call, then the listing and the resolution of every spelling
 * in a public channel, a thread of it, and a private channel.
 *
 * Two active commands can share a long form when their owners share a display name. The channel's
 * own command goes before the org's, then the oldest registration. The clock ticks on every read,
 * so no two registrations are equally old. Another org has an active `deploybot:deploy` throughout,
 * which nothing here may find. Not here: concurrent calls (serial-writes.ts), the privacy of a
 * listing by a former member, argument schemas, and a second deletion's event.
 */
import type { Observation, Verdict } from "@tanstack/oracles";
import { differs, oracleProperty, pass } from "@tanstack/oracles";
import type { Arbitrary } from "fast-check";
import { array, boolean, constant, constantFrom, oneof, record } from "fast-check";
import { afterAll } from "vitest";
import { createPgliteDatabase } from "../../src/db.js";
import type { SqlDatabase } from "../../src/db.js";
import { InProcessEventBus } from "../../src/event-bus.js";
import {
  MessageLayer,
  NotFoundError,
  PermissionError,
  ValidationError,
} from "../../src/service.js";
import type { DomainEvent, Principal } from "../../src/types.js";

const LAW = "ml-command-registry";

/** Owners 0 and 2 share a display name; the name of owner 1 contains the long form's separator. */
const OWNER_NAMES = ["deploybot", "ci:deploybot", "deploybot"] as const;
const COMMAND_NAMES = ["deploy", "status"] as const;

type OwnerIndex = 0 | 1 | 2;
type CommandName = (typeof COMMAND_NAMES)[number];
/** `0` is a public channel, `1` a private one, `null` the whole org. */
type Scope = 0 | 1 | null;
/** The nth `register` of the history. */
type Slot = 0 | 1 | 2 | 3;

type Deleter = "admin" | "owner" | "stranger" | "outsider";

type RegistryOp =
  | {
      readonly kind: "register";
      readonly owner: OwnerIndex;
      readonly scope: Scope;
      readonly name: CommandName;
    }
  | { readonly kind: "resolve"; readonly slot: Slot; readonly approve: boolean }
  | { readonly kind: "delete"; readonly slot: Slot; readonly by: Deleter }
  | {
      /** A request opened by hand whose context names the command of `slot`. */
      readonly kind: "forge";
      readonly slot: Slot;
      readonly from: "other org" | "same org";
      readonly approve: boolean;
    }
  | { readonly kind: "deleteChannel"; readonly channel: 0 | 1 };

type RegistryHistory = { readonly ops: readonly RegistryOp[] };

const slotArb = constantFrom<Slot[]>(0, 0, 1, 1, 2, 3);

const opArb: Arbitrary<RegistryOp> = oneof(
  {
    weight: 5,
    arbitrary: record({
      kind: constant("register" as const),
      owner: constantFrom<OwnerIndex[]>(0, 1, 2),
      scope: constantFrom<Scope[]>(null, 0, 1),
      name: constantFrom<CommandName[]>("deploy", "deploy", "deploy", "status"),
    }),
  },
  {
    weight: 6,
    arbitrary: record({
      kind: constant("resolve" as const),
      slot: slotArb,
      approve: constantFrom(true, true, true, false),
    }),
  },
  {
    weight: 2,
    arbitrary: record({
      kind: constant("delete" as const),
      slot: slotArb,
      by: constantFrom<Deleter[]>("admin", "owner", "stranger", "outsider"),
    }),
  },
  {
    weight: 1,
    arbitrary: record({
      kind: constant("forge" as const),
      slot: slotArb,
      from: constantFrom<("other org" | "same org")[]>("other org", "same org"),
      approve: boolean(),
    }),
  },
  {
    weight: 1,
    arbitrary: record({
      kind: constant("deleteChannel" as const),
      channel: constantFrom<(0 | 1)[]>(0, 1),
    }),
  },
);

const historyArb: Arbitrary<RegistryHistory> = record({
  ops: array(opArb, { minLength: 1, maxLength: 10 }),
});

// ---------------------------------------------------------------------------
// Model
// ---------------------------------------------------------------------------

type Registration = {
  readonly owner: OwnerIndex;
  readonly scope: Scope;
  readonly name: CommandName;
  readonly status: "active" | "disabled" | "pending" | "refused";
  /** Deleting a channel deletes the requests that name it. */
  readonly request: "deleted" | "open" | "approved" | "denied";
};

type Registry = {
  readonly registrations: readonly Registration[];
  readonly deletedChannels: readonly (0 | 1)[];
  readonly activations: readonly string[];
};

const EMPTY: Registry = { registrations: [], deletedChannels: [], activations: [] };

const isDeleted = (registry: Registry, scope: Scope): boolean =>
  scope !== null && registry.deletedChannels.includes(scope);

const withRegistration = (
  registry: Registry,
  slot: number,
  change: Partial<Registration>,
): Registry => ({
  ...registry,
  registrations: registry.registrations.map((registration, index) =>
    index === slot ? { ...registration, ...change } : registration,
  ),
});

const register = (
  registry: Registry,
  { owner, scope, name }: Extract<RegistryOp, { kind: "register" }>,
): { registry: Registry; outcome: string } => {
  const taken = registry.registrations.some(
    (other) =>
      other.owner === owner &&
      other.scope === scope &&
      other.name === name &&
      (other.status === "pending" || other.status === "active"),
  );

  const outcome = isDeleted(registry, scope) ? "missing" : taken ? "invalid" : "pending";
  const accepted = outcome === "pending";

  return {
    outcome,
    registry: {
      ...registry,
      registrations: [
        ...registry.registrations,
        { owner, scope, name, status: accepted ? "pending" : "refused", request: "open" },
      ],
    },
  };
};

const resolve = (
  registry: Registry,
  slot: Slot,
  approve: boolean,
): { registry: Registry; outcome: string } => {
  const registration = registry.registrations.at(slot);

  if (registration === undefined || registration.status === "refused") {
    return { registry, outcome: "no command" };
  }

  if (registration.request === "deleted") {
    return { registry, outcome: "missing" };
  }

  // An approval that can't activate anything is refused; the request can still be denied.
  if (registration.request !== "open" || (approve && registration.status !== "pending")) {
    return { registry, outcome: "invalid" };
  }

  if (approve) {
    const next = withRegistration(registry, slot, { status: "active", request: "approved" });

    return {
      registry: { ...next, activations: [...next.activations, activation(slot, registration)] },
      outcome: `approved command ${slot}`,
    };
  }

  return {
    registry: withRegistration(registry, slot, { status: "disabled", request: "denied" }),
    outcome: `denied command ${slot}`,
  };
};

const step = (registry: Registry, op: RegistryOp): { registry: Registry; outcome: string } => {
  switch (op.kind) {
    case "register": {
      return register(registry, op);
    }
    case "resolve": {
      return resolve(registry, op.slot, op.approve);
    }
    case "delete": {
      const registration = registry.registrations.at(op.slot);

      if (registration === undefined || registration.status === "refused") {
        return { registry, outcome: "no command" };
      }

      return op.by === "stranger" || op.by === "outsider"
        ? { registry, outcome: "denied" }
        : { registry: withRegistration(registry, op.slot, { status: "disabled" }), outcome: "done" };
    }
    case "forge": {
      const registration = registry.registrations.at(op.slot);

      return {
        registry,
        outcome:
          registration === undefined || registration.status === "refused"
            ? "no command"
            : `${op.approve ? "approved" : "denied"} nothing`,
      };
    }
    case "deleteChannel": {
      if (isDeleted(registry, op.channel)) {
        return { registry, outcome: "missing" };
      }

      return {
        outcome: "done",
        registry: {
          ...registry,
          deletedChannels: [...registry.deletedChannels, op.channel],
          registrations: registry.registrations.map((registration) =>
            registration.scope === op.channel && registration.status !== "refused"
              ? { ...registration, status: "disabled", request: "deleted" }
              : registration,
          ),
        },
      };
    }
  }
};

const PLACES = [
  { place: "public channel", scope: 0 },
  { place: "thread", scope: 0 },
  { place: "private channel", scope: 1 },
] as const;

type Spelling = {
  readonly spelling: string;
  readonly name: string;
  readonly owner: string | null;
};

const SPELLINGS: readonly Spelling[] = [
  ...COMMAND_NAMES.flatMap((name) => [
    { spelling: name, name, owner: null },
    ...[...new Set(OWNER_NAMES)].map((owner) => ({ spelling: `${owner}:${name}`, name, owner })),
  ]),
  { spelling: ":deploy", name: ":deploy", owner: null },
  { spelling: "deploybot:", name: "", owner: "deploybot" },
  { spelling: "ci:deploybot:", name: "deploybot:", owner: "ci" },
];

/** What `command.registered` says about the command that an approval activates. */
const activation = (
  slot: number,
  { name, owner, scope }: { readonly name: unknown; readonly owner: unknown; readonly scope: unknown },
): string => `command ${slot}: ${name} of owner ${owner} in ${scope === null ? "the org" : scope}`;

const activeSlots = (
  registry: Registry,
  accepts: (registration: Registration) => boolean,
): number[] =>
  registry.registrations.flatMap((registration, slot) =>
    registration.status === "active" && accepts(registration) ? [slot] : [],
  );

const answer = (
  registry: Registry,
  scope: 0 | 1,
  { name, owner }: Spelling,
): string => {
  if (isDeleted(registry, scope)) {
    return "missing";
  }

  if (name === "") {
    return "invalid";
  }

  const inScope = (wanted: Scope) =>
    activeSlots(
      registry,
      (registration) =>
        registration.scope === wanted &&
        registration.name === name &&
        (owner === null || OWNER_NAMES[registration.owner] === owner),
    );

  const own = inScope(scope);
  const found = own.length > 0 ? own : inScope(null);

  if (found.length === 0) {
    return "unregistered";
  }

  // Slots count registrations, so the first one found is the oldest.
  return owner === null && found.length > 1 ? "invalid" : `command ${found[0]}`;
};

const listings = (registry: Registry): Record<string, string> => {
  const listed = (scope: Scope): string =>
    isDeleted(registry, scope)
      ? "missing"
      : activeSlots(
          registry,
          (registration) => registration.scope === null || registration.scope === scope,
        ).join(",");

  return { org: listed(null), "public channel": listed(0), "private channel": listed(1) };
};

const played = (history: RegistryHistory) => {
  let registry = EMPTY;
  const calls = history.ops.map((op) => {
    const next = step(registry, op);
    ({ registry } = next);

    const stored = registry.registrations.flatMap(({ status, request }, slot) =>
      status === "refused" ? [] : [`${slot}: ${status}, request ${slot}: ${request}`],
    );

    return { outcome: next.outcome, stored };
  });

  return { registry, calls };
};

// ---------------------------------------------------------------------------
// Check
// ---------------------------------------------------------------------------

const outcomeAt = (index: number): string => `call ${index}`;
const answerAt = (place: string, spelling: string): string => `${spelling} in the ${place}`;

const observed = (trace: readonly Observation[], checkpoint: string): Observation | undefined =>
  trace.find((observation) => observation.checkpoint === checkpoint);

const check = (
  history: RegistryHistory,
  trace: readonly Observation[],
  { registry, calls }: ReturnType<typeof played>,
): Verdict => {
  const exact: readonly (readonly [string, unknown])[] = [
    ["setup", "ready"],
    ...calls.map((call, index) => [outcomeAt(index), call] as const),
    ["nonmember listing", isDeleted(registry, 1) ? "missing" : "denied"],
    ["resolution orgs match", true],
    ["activated commands", registry.activations],
    ["listings", listings(registry)],
    ...PLACES.flatMap(({ place, scope }) =>
      SPELLINGS.map(
        (candidate) =>
          [answerAt(place, candidate.spelling), answer(registry, scope, candidate)] as const,
      ),
    ),
  ];

  for (const [checkpoint, expected] of exact) {
    const seen = observed(trace, checkpoint);
    const difference = differs(checkpoint, LAW, seen?.value, expected);

    if (difference !== undefined) {
      return difference;
    }
  }

  return pass;
};

const reached = (history: RegistryHistory): Set<string> => {
  const states = new Set<string>();
  let registry = EMPTY;

  for (const op of history.ops) {
    const target = "slot" in op ? registry.registrations.at(op.slot) : undefined;

    if (
      op.kind === "resolve" &&
      op.approve &&
      target?.status === "disabled" &&
      (target.request === "open" || target.request === "deleted")
    ) {
      states.add(
        isDeleted(registry, target.scope)
          ? "approval after the channel was deleted"
          : "approval after the command was deleted",
      );
    }

    if (op.kind === "forge" && target !== undefined && target.status !== "refused") {
      states.add(`forged request from the ${op.from}`);
    }

    if (op.kind === "delete" && op.by === "outsider" && target?.status === "active") {
      states.add("another org's admin deletes an active command");
    }

    if (
      op.kind === "register" &&
      !isDeleted(registry, op.scope) &&
      registry.registrations.some((previous) =>
        previous.status === "disabled" && previous.owner === op.owner &&
        previous.name === op.name && previous.scope === op.scope
      )
    ) {
      states.add("name reused after disabling a command");
    }

    ({ registry } = step(registry, op));
  }

  const active = registry.registrations.filter(({ status }) => status === "active");

  if (active.some(({ scope }) => scope === 1) && !isDeleted(registry, 0)) {
    states.add("private command named from outside its channel");
  }

  if (active.some(({ owner }) => owner === 1)) {
    states.add("command whose owner's name contains a colon");
  }

  if (
    active.some(({ owner }) => owner === 0) !== active.some(({ owner }) => owner === 2)
  ) {
    states.add("command whose owner shares a display name");
  }

  if (
    active.some((command) =>
      active.some(
        (other) =>
          other.owner !== command.owner &&
          other.name === command.name &&
          other.scope === command.scope,
      ),
    )
  ) {
    states.add("short form with two owners");
  }

  if (
    active.some(
      (command) =>
        command.owner === 0 &&
        active.some(
          (other) =>
            other.owner === 2 && other.name === command.name && other.scope === command.scope,
        ),
    )
  ) {
    states.add("long form with two owners");
  }

  return states;
};

// ---------------------------------------------------------------------------
// Driver
// ---------------------------------------------------------------------------

let database: Promise<SqlDatabase> | undefined;

const openDatabase = async (): Promise<SqlDatabase> => {
  database ??= createPgliteDatabase();

  return database;
};

afterAll(async () => {
  await (await database)?.close?.();
});

const ADMIN_SCOPES = [
  "channel:create",
  "channel:admin",
  "grant:create",
  "message:append",
  "command:invoke",
  "thread:create",
];

type World = {
  readonly service: MessageLayer;
  readonly events: DomainEvent[];
  readonly admin: Principal;
  readonly outsider: Principal;
  readonly stranger: Principal;
  readonly owners: readonly Principal[];
  readonly channels: readonly [string, string];
  readonly thread: string;
  /** The nth `register` call; `null` when it was refused. */
  readonly registered: ({
    readonly commandId: string;
    readonly requestId: string;
    readonly owner: Principal;
  } | null)[];
};

const createWorld = async (): Promise<World> => {
  const bus = new InProcessEventBus();
  let ticks = 0;
  const service = new MessageLayer(await openDatabase(), {
    bus,
    now: () => new Date(Date.UTC(2026, 0, 1) + ticks++),
  });
  const events: DomainEvent[] = [];

  const orgId = await service.createOrg("Registry");
  const otherOrgId = await service.createOrg("Elsewhere");

  const principal = async (org: string, name: string, scopes: string[]): Promise<Principal> => ({
    actorId: await service.createActor(org, "app", name),
    orgId: org,
    scopes,
    provider: "oracle",
  });

  const admin = await principal(orgId, "admin", ADMIN_SCOPES);
  const outsider = await principal(otherOrgId, "admin", ADMIN_SCOPES);
  const stranger = await principal(orgId, "stranger", []);
  const owners: Principal[] = [];

  for (const name of OWNER_NAMES) {
    owners.push(await principal(orgId, name, []));
  }

  const general = await service.createChannel(admin, "general", "public");
  const ops = await service.createChannel(admin, "ops", "private");

  for (const member of owners) {
    await service.addChannelMember(admin, ops, member.actorId);
  }

  const seed = await service.appendMessage(admin, {
    streamId: general,
    streamType: "channel",
    parts: [{ type: "text", payload: { text: "seed" } }],
    idempotencyKey: "seed",
  });

  if (!("messageId" in seed)) {
    throw new Error("the seed message was denied");
  }

  const elsewhere = await service.registerCommand(
    await principal(otherOrgId, OWNER_NAMES[0], []),
    { name: COMMAND_NAMES[0] },
  );

  await service.resolvePermissionRequest(outsider, elsewhere.requestId, true);

  const thread = await service.createThread(admin, general, seed.messageId, "public");

  bus.subscribe((event) => {
    events.push(event);
  });

  return {
    service,
    events,
    admin,
    outsider,
    stranger,
    owners,
    channels: [general, ops],
    thread,
    registered: [],
  };
};

const refusal = (error: unknown): string => {
  if (error instanceof PermissionError) {
    return "denied";
  }

  if (error instanceof NotFoundError) {
    return "missing";
  }

  return error instanceof ValidationError ? "invalid" : `failed: ${String(error)}`;
};

const nameCommand = (world: World, commandId: unknown): string => {
  if (commandId === null) {
    return "nothing";
  }

  const slot = world.registered.findIndex((entry) => entry?.commandId === commandId);

  return slot === -1 ? "an unknown command" : `command ${slot}`;
};

const run = async (world: World, op: RegistryOp): Promise<string> => {
  const { service, admin } = world;

  switch (op.kind) {
    case "register": {
      const owner = world.owners.at(op.owner);

      if (owner === undefined) {
        throw new Error(`no owner ${op.owner}`);
      }

      const slot = world.registered.push(null) - 1;

      const { commandId, requestId } = await service.registerCommand(owner, {
        name: op.name,
        channelId: op.scope === null ? null : world.channels[op.scope],
      });

      world.registered[slot] = { commandId, requestId, owner };

      return "pending";
    }
    case "resolve": {
      const target = world.registered.at(op.slot);

      if (target === undefined || target === null) {
        return "no command";
      }

      const result = await service.resolvePermissionRequest(admin, target.requestId, op.approve);

      return `${result.status} ${nameCommand(world, result.commandId)}`;
    }
    case "delete": {
      const target = world.registered.at(op.slot);

      if (target === undefined || target === null) {
        return "no command";
      }

      const by = { admin, owner: target.owner, stranger: world.stranger, outsider: world.outsider }[op.by];

      await service.deleteCommand(by, target.commandId);

      return "done";
    }
    case "forge": {
      const target = world.registered.at(op.slot);

      if (target === undefined || target === null) {
        return "no command";
      }

      const [requester, approver] =
        op.from === "same org" ? [world.stranger, admin] : [world.outsider, world.outsider];

      const requestId = await service.createPermissionRequest(
        requester,
        "command:register",
        "org",
        requester.orgId,
        { kind: "command.register", commandId: target.commandId, name: "deploy", channelId: null },
      );

      const result = await service.resolvePermissionRequest(approver, requestId, op.approve);

      return `${result.status} ${nameCommand(world, result.commandId)}`;
    }
    case "deleteChannel": {
      await service.deleteChannel(admin, world.channels[op.channel]);

      return "done";
    }
  }
};

const attempt = async (call: () => Promise<string>): Promise<string> => {
  try {
    return await call();
  } catch (error) {
    return refusal(error);
  }
};

const invoke = async (
  world: World,
  place: (typeof PLACES)[number]["place"],
  spelling: string,
): Promise<string> => {
  const target = {
    "public channel": { streamId: world.channels[0], streamType: "channel" },
    thread: { streamId: world.thread, streamType: "thread" },
    "private channel": { streamId: world.channels[1], streamType: "channel" },
  } as const;

  const before = world.events.length;

  await world.service.appendMessage(world.admin, {
    ...target[place],
    parts: [{ type: "command", payload: { command: spelling } }],
    idempotencyKey: spelling,
  });

  const invoked = world.events.slice(before).filter(({ type }) => type === "command.invoked");
  const { commandId, ownerActorId } = invoked.at(0)?.payload ?? {};

  if (invoked.length !== 1) {
    return `${invoked.length} command.invoked events`;
  }

  if (commandId === null && ownerActorId === null) {
    return "unregistered";
  }

  const registration = world.registered.find((entry) => entry?.commandId === commandId);

  return registration?.owner.actorId === ownerActorId
    ? nameCommand(world, commandId)
    : `${nameCommand(world, commandId)} of another owner`;
};

const list = async (world: World, channelId?: string): Promise<string> => {
  const commands = await world.service.listCommands(world.admin, channelId);

  return commands
    .map(({ id }) => world.registered.findIndex((entry) => entry?.commandId === id))
    .toSorted((left, right) => left - right)
    .join(",");
};

const storedRegistrations = async (world: World): Promise<string[]> => {
  const db = await openDatabase();
  const { rows } = await db.query(
    `SELECT c.id, c.status, c.permission_request_id, r.status AS request_status
       FROM registered_commands c
       LEFT JOIN permission_requests r ON r.id=c.permission_request_id AND r.org_id=c.org_id
      WHERE c.org_id=? ORDER BY c.created_at`,
    [world.admin.orgId],
  );

  return rows.map((row) => {
    const slot = world.registered.findIndex((entry) => entry?.commandId === row.id);
    const request = world.registered.findIndex((entry) => entry?.requestId === row.permission_request_id);

    return `${slot}: ${row.status}, request ${request}: ${row.request_status ?? "deleted"}`;
  });
};

const drive = async (
  history: RegistryHistory,
  observe: (checkpoint: string, value: unknown) => void,
): Promise<void> => {
  let world: World;

  try {
    world = await createWorld();
    observe("setup", "ready");
  } catch (error) {
    observe("setup", refusal(error));

    return;
  }

  for (const [index, op] of history.ops.entries()) {
    const outcome = await attempt(() => run(world, op));

    observe(outcomeAt(index), { outcome, stored: await storedRegistrations(world) });
  }

  observe(
    "resolution orgs match",
    world.events.every(({ type, orgId, payload }) =>
      type !== "permission_request.resolved" || payload.orgId === orgId,
    ),
  );

  observe(
    "activated commands",
    world.events.flatMap(({ type, payload }) => {
      if (type !== "command.registered") {
        return [];
      }

      const channel = world.channels.findIndex((id) => id === payload.channelId);

      return [
        activation(
          world.registered.findIndex((entry) => entry?.commandId === payload.commandId),
          {
            name: payload.name,
            owner: world.owners.findIndex(({ actorId }) => actorId === payload.ownerActorId),
            scope: channel === -1 ? payload.channelId : channel,
          },
        ),
      ];
    }),
  );

  observe("nonmember listing", await attempt(async () => {
    await world.service.listCommands(world.stranger, world.channels[1]);

    return "listed";
  }));

  observe("listings", {
    org: await attempt(async () => list(world)),
    "public channel": await attempt(async () => list(world, world.channels[0])),
    "private channel": await attempt(async () => list(world, world.channels[1])),
  });

  for (const { place } of PLACES) {
    for (const { spelling } of SPELLINGS) {
      observe(answerAt(place, spelling), await attempt(async () => invoke(world, place, spelling)));
    }
  }
};

// ---------------------------------------------------------------------------
// Constructed histories
// ---------------------------------------------------------------------------

const registers = (owner: OwnerIndex, scope: Scope, name: CommandName = "deploy"): RegistryOp => ({
  kind: "register",
  owner,
  scope,
  name,
});

const approves = (slot: Slot): RegistryOp => ({ kind: "resolve", slot, approve: true });

const active = (slot: Slot, owner: OwnerIndex, scope: Scope): RegistryOp[] => [
  registers(owner, scope),
  approves(slot),
];

const constructed = [
  {
    name: "reusing a withdrawn name keeps both requests independent",
    enters: ["name reused after disabling a command"],
    build: (): RegistryHistory => ({
      ops: [
        registers(0, 1),
        { kind: "delete", slot: 0, by: "owner" },
        registers(0, 1),
        approves(0),
        approves(1),
        { kind: "resolve", slot: 0, approve: false },
        registers(0, 1),
      ],
    }),
  },
  {
    name: "the local admin removes the channel override after another org is refused",
    enters: ["another org's admin deletes an active command"],
    build: (): RegistryHistory => ({
      ops: [
        ...active(0, 0, null),
        ...active(1, 2, 0),
        { kind: "delete", slot: 1, by: "outsider" },
        { kind: "delete", slot: 1, by: "admin" },
      ],
    }),
  },
  {
    name: "a deleted command is approved afterwards",
    enters: ["approval after the command was deleted"],
    build: (): RegistryHistory => ({
      ops: [
        registers(0, null),
        { kind: "delete", slot: 0, by: "owner" },
        approves(0),
        { kind: "resolve", slot: 0, approve: false },
      ],
    }),
  },
  {
    name: "a command is approved after its channel is gone",
    enters: ["approval after the channel was deleted"],
    build: (): RegistryHistory => ({
      ops: [registers(0, 1), { kind: "deleteChannel", channel: 1 }, approves(0)],
    }),
  },
  {
    name: "another org approves and denies requests that name the command",
    enters: ["forged request from the other org"],
    build: (): RegistryHistory => ({
      ops: [
        registers(0, null),
        { kind: "forge", slot: 0, from: "other org", approve: true },
        approves(0),
        { kind: "forge", slot: 0, from: "other org", approve: false },
      ],
    }),
  },
  {
    name: "a member's request names a command that is waiting for approval",
    enters: ["forged request from the same org"],
    build: (): RegistryHistory => ({
      ops: [registers(0, null), { kind: "forge", slot: 0, from: "same org", approve: true }],
    }),
  },
  {
    name: "a private channel's command is named from the public one",
    enters: ["private command named from outside its channel"],
    build: (): RegistryHistory => ({ ops: active(0, 0, 1) }),
  },
  {
    name: "the owner's display name contains a colon",
    enters: ["command whose owner's name contains a colon"],
    build: (): RegistryHistory => ({ ops: active(0, 1, null) }),
  },
  {
    name: "only the second of two owners with one display name has the command",
    enters: ["command whose owner shares a display name"],
    build: (): RegistryHistory => ({ ops: active(0, 2, null) }),
  },
  {
    name: "two owners with one display name hold one name, and the younger one is approved first",
    enters: ["long form with two owners"],
    build: (): RegistryHistory => ({
      ops: [registers(2, null), registers(0, null), approves(1), approves(0)],
    }),
  },
  {
    name: "two owners hold one short name in the org and one of them in a channel",
    enters: ["short form with two owners"],
    build: (): RegistryHistory => ({
      ops: [...active(0, 0, null), ...active(1, 1, null), ...active(2, 1, 0)],
    }),
  },
];

const corrupt =
  (checkpoint: string, value: unknown) =>
  (trace: readonly Observation[]): Observation[] =>
    trace.map((observation) =>
      observation.checkpoint === checkpoint ? { ...observation, value } : observation,
    );

oracleProperty({
  id: LAW,
  law: {
    statement:
      "A registered command is active from the approval of the request it opened until it is denied, deleted, or its channel is deleted, and listings and names find exactly the active commands of the org and of the channel asked about.",
    authority:
      "docs/spec/http-api.md (Command Registry), docs/spec/events.md (Event types), website/docs/reference/permissions-and-commands.mdx (DELETE /v1/commands/:commandId)",
    limits:
      "One call at a time. No argument schemas or event of a second deletion.",
  },
  owns: [
    "src/core/commands.ts",
    "src/core/permission-requests-resolve.ts#resolveCommandRegisterRequest",
    "src/core/messages-parts.ts#parseCommandPart",
    "src/core/messages-parts.ts#splitCommand",
    "src/core/messages-parts.ts#commandCandidates",
    "src/core/messages-parts.ts#resolveCommand",
    "src/core/messages-parts.ts#resolveCommands",
  ],
  histories: {
    arbitrary: historyArb,
    runs: 40,
    fixedSeeds: [7, 2026],
    states: constructed.flatMap(({ enters }) => enters),
    constructed,
    bases: 1,
  },
  model: played,
  reached,
  driver: drive,
  check,
  calibrations: [
    {
      name: "rejects an approval that changes the withdrawn registration",
      law: LAW,
      history: { constructed: "reusing a withdrawn name keeps both requests independent" },
      corrupt: corrupt(outcomeAt(3), {
        outcome: "invalid",
        stored: ["0: active, request 0: approved", "1: pending, request 1: open"],
      }),
    },
    {
      name: "rejects a private listing for a nonmember",
      law: LAW,
      history: { constructed: "a private channel's command is named from the public one" },
      corrupt: corrupt("nonmember listing", "listed"),
    },
    {
      name: "rejects a deleted command that answers after its approval",
      law: LAW,
      history: { constructed: "a deleted command is approved afterwards" },
      corrupt: corrupt(answerAt("public channel", "deploy"), "command 0"),
    },
    {
      name: "rejects an event that activates another org's command",
      law: LAW,
      history: { constructed: "another org approves and denies requests that name the command" },
      corrupt: corrupt("activated commands", [
        "command 0: deploy of owner 0 in the org",
        "command 0: deploy of owner 0 in the org",
      ]),
    },
    {
      name: "rejects a private command that answers in the public channel",
      law: LAW,
      history: { constructed: "a private channel's command is named from the public one" },
      corrupt: corrupt(answerAt("thread", "deploybot:deploy"), "command 0"),
    },
    {
      name: "rejects a listing without an active command",
      law: LAW,
      history: { constructed: "the owner's display name contains a colon" },
      corrupt: corrupt("listings", { org: "", "public channel": "0", "private channel": "0" }),
    },
    {
      name: "rejects a long form that finds the younger of two registrations",
      law: LAW,
      history: {
        constructed:
          "two owners with one display name hold one name, and the younger one is approved first",
      },
      corrupt: corrupt(answerAt("public channel", "deploybot:deploy"), "command 1"),
    },
    {
      name: "rejects a short form that picks one of two owners",
      law: LAW,
      history: {
        constructed: "two owners hold one short name in the org and one of them in a channel",
      },
      corrupt: corrupt(answerAt("private channel", "deploy"), "command 0"),
    },
  ],
});
