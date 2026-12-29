/**
 * This oracle owns the price of a write: which writes spend a use of a grant, and how many. It owns
 * `src/core/grants-spend.ts` and every core write that asks for a capability.
 *
 * ```ts
 * createGrant(admin, deputy, "channel", null, "channel:admin", null, {}, 1) // `maxUses: 1`
 * addChannelMember(deputy, channel, member) // → done, the use is spent, `grant.revoked`
 * deleteChannel(deputy, channel) // → PermissionError
 * deleteChannel(deputy, ownChannel) // → done, a creator needs no grant
 * ```
 *
 * Why is the price a law of its own, when each write already checks for the grant? A check that
 * finds the grant and spends nothing looks right from the caller's side: the write succeeds, as it
 * should. Only the next write shows the difference. An "approve once" grant to administer a channel
 * then works until somebody revokes it.
 *
 * The law: a write that needs a capability spends exactly one use of one matching grant, and is
 * refused when none is left. A refused or failed write, a write on something the actor made, a
 * repeat of an append, and a write by a principal whose scope carries the capability spend nothing.
 * docs/spec/authorization.md states it as "Every capability-backed mutation consumes **exactly one
 * use** of a matching grant inside the same SQL transaction" and "Scopes bypass the counter
 * entirely", and promises a `grant.revoked` event with `autoRevoked: true` at the cap.
 *
 * The model is the table of writes below: for each one, the capabilities it needs. It holds the use
 * count of every grant and lists the counts that a write may leave. The contract doesn't say which
 * of several matching grants pays, or whether an artifact is paid by `artifact:register` or by
 * `message:append`, so the model accepts each. Retries and edits target the deputy's latest
 * grant-funded append. Without one, a scoped append prepares the target.
 *
 * Not covered: writes that overlap (serial-writes.oracle.test.ts), expiry and revocation
 * (authorization.oracle.test.ts), and the capabilities that plugins check.
 */
import { isDeepStrictEqual } from "node:util";
import { array, constantFrom, oneof, record } from "fast-check";
import type { Arbitrary } from "fast-check";
import type { Observation, Verdict } from "@tanstack/oracles";
import { oracleProperty, pass, violation } from "@tanstack/oracles";
import { Schema } from "effect";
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
import type { AppendMessageSuccess, MessagePart, Principal } from "../../src/types.js";

const LAW = "ml-grant-uses";

// ---------------------------------------------------------------------------
// The writes, what each one needs, and how it is sent.
// ---------------------------------------------------------------------------

const RESOURCE_TYPES = {
  "artifact:admin": "channel",
  "artifact:register": "channel",
  "channel:admin": "channel",
  "channel:create": "org",
  "command:invoke": "channel",
  "grant:create": "org",
  "memory:promote": "org",
  "message:append": "channel",
  "message:redact": "channel",
  "thread:create": "channel",
} as const;

type Capability = keyof typeof RESOURCE_TYPES;

const CAPABILITIES = [
  "artifact:admin",
  "artifact:register",
  "channel:admin",
  "channel:create",
  "command:invoke",
  "grant:create",
  "memory:promote",
  "message:append",
  "message:redact",
  "thread:create",
] as const satisfies readonly Capability[];

/**
 * `own`: on something the deputy made. `repeat`: with a key it already used. `failing`: with an
 * input that the write refuses. `scoped`: by a principal whose scopes are just enough. Of the
 * capabilities that a write accepts, they carry the last one, and a grant may have another.
 */
type Variant = "plain" | "own" | "repeat" | "failing" | "scoped" | "request" | "appendScope" | "commandScope";

type World = {
  readonly service: MessageLayer;
  readonly admin: Principal;
  readonly deputy: Principal;
  readonly member: Principal;
  readonly channel: string;
  readonly message: string;
  readonly thread: string;
  readonly paidAppends: (AppendMessageSuccess & { key: string })[];
  /** A different name for every write. */
  readonly fresh: string;
};

type Write = {
  readonly name: string;
  /** Each entry costs one use, of any one of the capabilities it lists. */
  readonly needs: readonly (readonly Capability[])[];
  /** Whether the target is a channel of its own, which only a grant for every channel covers. */
  readonly otherChannel?: true;
  readonly thread?: true;
  readonly free?: "own" | "repeat";
  /** Prepares the target, and returns the write that `by` sends. */
  readonly prepare: (world: World, variant: Variant) => Promise<(by: Principal) => Promise<unknown>>;
};

const MISSING = "missing";

const text: MessagePart = { type: "text", payload: { text: "hello" } };

const withScopes = (principal: Principal): Principal => ({
  ...principal,
  scopes: [...CAPABILITIES],
});

const withJustEnough = (principal: Principal, { needs }: Write): Principal => ({
  ...principal,
  scopes: needs.flatMap((alternatives) => alternatives.slice(-1)),
});

const append = async (
  { service, channel }: World,
  by: Principal,
  key: string,
  part: MessagePart = text,
) => {
  const result = await service.appendMessage(by, {
    streamId: channel,
    streamType: "channel",
    parts: [part],
    idempotencyKey: key,
  });

  if (!("messageId" in result)) {
    throw new Error("an append without autoRequestOnDeny opened a request");
  }

  return { ...result, key };
};

// Standalone retries and edits need a target even when the deputy has no grant.
const deputyMessage = async (world: World) =>
  world.paidAppends.at(-1) ?? await append(world, withScopes(world.deputy), world.fresh);

const register = async (
  { service, channel }: World,
  by: Principal,
  streamId: string = channel,
) =>
  service.registerArtifact(by, {
    streamId,
    streamType: "channel",
    filename: "note.txt",
    contentType: "text/plain",
    content: Buffer.from("note"),
  });

const maker = ({ admin, deputy }: World, variant: Variant): Principal =>
  variant === "own" ? withScopes(deputy) : admin;

const WRITES = [
  {
    name: "create a channel",
    needs: [["channel:create"]],
    prepare:
      async ({ service, fresh }, variant) =>
      async (by) =>
        service.createChannel(by, variant === "failing" ? "" : fresh),
  },
  {
    name: "create a thread",
    needs: [["thread:create"]],
    prepare:
      async ({ service, channel, message }, variant) =>
      async (by) =>
        service.createThread(by, channel, variant === "failing" ? MISSING : message),
  },
  {
    name: "append a message",
    needs: [["message:append"]],
    free: "repeat",
    prepare: async (world, variant) => {
      const original = variant === "repeat" ? await deputyMessage(world) : undefined;

      const part: MessagePart =
        variant === "failing" ? { type: "mention", payload: { actorId: MISSING } } : text;

      return async (by) => {
        const result = await append(world, by, original?.key ?? world.fresh, part);

        if (result.idempotent !== (original !== undefined)) {
          throw new Error("the idempotent flag disagrees with the append key");
        }

        if (
          original !== undefined &&
          (result.messageId !== original.messageId || result.streamSeq !== original.streamSeq)
        ) {
          throw new Error("a retry did not replay the original append");
        }

        if (variant === "plain") {
          world.paidAppends.push(result);
        }

        return result;
      };
    },
  },
  {
    name: "append to a thread",
    needs: [["message:append"]],
    thread: true,
    prepare: async ({ service, thread, fresh }, variant) => async (by) =>
      service.appendMessage(by, {
        streamType: "thread",
        streamId: thread,
        idempotencyKey: fresh,
        parts: [variant === "failing" ? { type: "mention", payload: { actorId: MISSING } } : text],
      }),
  },
  {
    name: "invoke a command",
    needs: [["message:append"], ["command:invoke"]],
    prepare: async ({ service, channel, fresh }, variant) => async (by) =>
      service.appendMessage(by, {
        streamType: "channel",
        streamId: channel,
        idempotencyKey: fresh,
        autoRequestOnDeny: variant === "request",
        parts: [{ type: "command", payload: { command: variant === "failing" ? "" : "deploy" } }],
      }),
  },
  {
    name: "redact a message",
    needs: [["message:redact"]],
    free: "own",
    prepare: async (world, variant) => {
      const { messageId: target } = await append(world, maker(world, variant), world.fresh);

      return async (by) =>
        world.service.redactMessage(by, variant === "failing" ? MISSING : target);
    },
  },
  {
    name: "edit a message",
    needs: [["message:append"]],
    prepare: async (world, variant) => {
      // Only the author may edit, so the target is always the deputy's.
      const { messageId: target } = await deputyMessage(world);
      const parts: MessagePart[] = [{ type: "text", payload: { text: `edited ${world.fresh}` } }];

      return async (by) =>
        world.service.editMessage(by, variant === "failing" ? MISSING : target, parts);
    },
  },
  {
    name: "register an artifact",
    needs: [["artifact:register", "message:append"]],
    prepare: async (world, variant) => async (by) =>
      register(world, by, variant === "failing" ? MISSING : world.channel),
  },
  {
    name: "delete an artifact",
    needs: [["artifact:admin"]],
    free: "own",
    prepare: async (world, variant) => {
      const { id } = await register(world, maker(world, variant));

      return async (by) => world.service.deleteArtifact(by, variant === "failing" ? MISSING : id);
    },
  },
  {
    name: "create a grant",
    needs: [["grant:create"]],
    prepare:
      async ({ service, member }, variant) =>
      async (by) =>
        service.createGrant(
          by,
          variant === "failing" ? MISSING : member.actorId,
          "org",
          null,
          "channel:create",
        ),
  },
  {
    name: "revoke a grant",
    needs: [["grant:create"]],
    prepare: async ({ service, admin, member }, variant) => {
      const grant = await service.createGrant(admin, member.actorId, "org", null, "channel:create");

      return async (by) => service.revokeGrant(by, variant === "failing" ? MISSING : grant);
    },
  },
  {
    name: "revoke an actor",
    needs: [["grant:create"]],
    prepare:
      async ({ service, member }, variant) =>
      async (by) =>
        service.revokeAllGrantsForActor(by, variant === "failing" ? MISSING : member.actorId),
  },
  {
    name: "resolve a request",
    needs: [["grant:create"]],
    prepare: async ({ service, member, channel }, variant) => {
      const request = await service.createPermissionRequest(
        member,
        "message:append",
        "channel",
        channel,
      );

      return async (by) =>
        service.resolvePermissionRequest(by, variant === "failing" ? MISSING : request, true);
    },
  },
  {
    name: "resolve a command's request",
    needs: [["grant:create"]],
    prepare: async ({ service, member, channel, fresh }, variant) => {
      const command = await service.registerCommand(member, { name: fresh, channelId: channel });

      // Approving a deleted command fails after the approval was paid for.
      if (variant === "failing") {
        await service.deleteCommand(member, command.commandId);
      }

      return async (by) => service.resolvePermissionRequest(by, command.requestId, true);
    },
  },
  {
    name: "delete a command",
    needs: [["grant:create", "channel:admin"]],
    free: "own",
    prepare: async (world, variant) => {
      const { commandId } = await world.service.registerCommand(maker(world, variant), {
        name: world.fresh,
        channelId: world.channel,
      });

      return async (by) =>
        world.service.deleteCommand(by, variant === "failing" ? MISSING : commandId);
    },
  },
  {
    name: "delete a channel",
    needs: [["channel:admin"]],
    otherChannel: true,
    free: "own",
    prepare: async (world, variant) => {
      const target = await world.service.createChannel(maker(world, variant), world.fresh, "public");

      return async (by) => world.service.deleteChannel(by, variant === "failing" ? MISSING : target);
    },
  },
  {
    name: "add a member",
    needs: [["channel:admin"]],
    prepare:
      async ({ service, channel, member }, variant) =>
      async (by) =>
        service.addChannelMember(by, channel, variant === "failing" ? MISSING : member.actorId),
  },
  {
    name: "remove a member",
    needs: [["channel:admin"]],
    free: "own",
    prepare:
      async ({ service, channel, member }, variant) =>
      async (by) =>
        service.removeChannelMember(
          by,
          variant === "failing" ? MISSING : channel,
          variant === "own" ? by.actorId : member.actorId,
        ),
  },
  {
    name: "promote a memory",
    needs: [["memory:promote"]],
    prepare:
      async ({ service, channel, fresh }, variant) =>
      async (by) =>
        service.recordMemoryPromotion(by, {
          memoryId: fresh,
          sourceStreamId: variant === "failing" ? MISSING : channel,
          sourceStreamType: "channel",
        }),
  },
] as const satisfies readonly Write[];

type WriteName = (typeof WRITES)[number]["name"];

const writeNamed = (name: WriteName): Write => {
  const write = WRITES.find((candidate) => candidate.name === name);

  if (write === undefined) {
    throw new Error(`no write is named ${name}`);
  }

  return write;
};

// ---------------------------------------------------------------------------
// Histories
// ---------------------------------------------------------------------------

type GrantSpec = {
  readonly capability: Capability;
  readonly maxUses: 1 | 2 | 6 | null;
  /** The channel or org the writes act on, every resource of the type, or an unrelated one. */
  readonly on: "target" | "any" | "elsewhere" | "thread" | "anyThread";
};

type WriteOp = { readonly write: WriteName; readonly variant: Variant };

type UsesHistory = { readonly grants: readonly GrantSpec[]; readonly ops: readonly WriteOp[] };

const WRITE_NAMES = WRITES.map(({ name }) => name);

const freeFor = (variant: "own" | "repeat"): WriteName[] =>
  WRITES.flatMap((write: Write & { readonly name: WriteName }) =>
    write.free === variant ? [write.name] : [],
  );

const opArb: Arbitrary<WriteOp> = oneof(
  {
    weight: 2,
    arbitrary: record({
      write: constantFrom("invoke a command" as const),
      variant: constantFrom("request" as const, "appendScope" as const, "commandScope" as const),
    }),
  },
  {
    weight: 4,
    arbitrary: record({
      write: constantFrom(...WRITE_NAMES),
      variant: constantFrom("plain" as const, "plain" as const, "failing" as const, "scoped" as const),
    }),
  },
  {
    weight: 1,
    arbitrary: record({
      write: constantFrom(...freeFor("own")),
      variant: constantFrom("own" as const),
    }),
  },
  {
    weight: 1,
    arbitrary: record({
      write: constantFrom(...freeFor("repeat")),
      variant: constantFrom("repeat" as const),
    }),
  },
);

const historyArb: Arbitrary<UsesHistory> = record({
  grants: array(
    oneof(
      record({
        capability: constantFrom("message:append" as const),
        maxUses: constantFrom(1 as const, 2 as const, null),
        on: constantFrom("thread" as const, "anyThread" as const, "target" as const),
      }),
      record({
        capability: constantFrom(...CAPABILITIES),
        maxUses: constantFrom(1 as const, 2 as const, 6 as const, null),
        on: constantFrom("target" as const, "any" as const, "elsewhere" as const),
      }),
    ),
    { maxLength: 5 },
  ),
  ops: array(opArb, { minLength: 1, maxLength: 7 }),
});

// ---------------------------------------------------------------------------
// Model: the use count of each grant.
// ---------------------------------------------------------------------------

type Uses = readonly number[];

const covers = (grant: GrantSpec, write: Write, capability: Capability): boolean =>
  grant.capability === capability &&
  (write.thread === true
    ? grant.on === "thread" || grant.on === "anyThread"
    : grant.on === "any" || (grant.on === "target" && write.otherChannel === undefined));

/** Every use count that paying for `write` may leave. Empty when the grants can't pay. */
const paid = (grants: readonly GrantSpec[], write: Write, before: Uses): readonly Uses[] =>
  write.needs.reduce<readonly Uses[]>(
    (states, alternatives) =>
      states.flatMap((uses) =>
        grants.flatMap((grant, index) => {
          const used = uses[index] ?? 0;

          return alternatives.some((capability) => covers(grant, write, capability)) &&
            (grant.maxUses === null || used < grant.maxUses)
            ? [uses.with(index, used + 1)]
            : [];
        }),
      ),
    [before],
  );

type Expected = { readonly outcome: "done" | "refused" | "requested"; readonly uses: readonly Uses[] };

const expectedOf = (grants: readonly GrantSpec[], op: WriteOp, before: Uses): Expected => {
  if (op.variant === "failing") {
    return { outcome: "refused", uses: [before] };
  }

  if (op.variant === "own" || op.variant === "repeat" || op.variant === "scoped") {
    return { outcome: "done", uses: [before] };
  }

  const write = writeNamed(op.write);

  const needs = write.needs.filter((alternatives) =>
    !(op.variant === "appendScope" && alternatives.includes("message:append")) &&
    !(op.variant === "commandScope" && alternatives.includes("command:invoke")),
  );

  const uses = paid(grants, { ...write, needs }, before);

  if (op.variant === "request" && uses.length === 0) {
    return { outcome: "requested", uses: [before] };
  }

  return uses.length === 0 ? { outcome: "refused", uses: [before] } : { outcome: "done", uses };
};

const usedUp = (grants: readonly GrantSpec[], uses: Uses): number[] =>
  grants.flatMap(({ maxUses }, index) => (maxUses === uses[index] ? [index] : []));

// ---------------------------------------------------------------------------
// Observations
// ---------------------------------------------------------------------------

const StepViewSchema = Schema.Struct({
  outcome: Schema.String,
  /** The use count of each grant, as stored. */
  uses: Schema.Array(Schema.Finite),
  /** The grants an admin still sees as effective, and those announced as used up by this write. */
  effective: Schema.Array(Schema.Finite),
  announced: Schema.Array(Schema.Finite),
  remaining: Schema.Finite.pipe(Schema.NullOr, Schema.Array),
  events: Schema.Array(Schema.String),
});

type StepView = typeof StepViewSchema.Type;

const decodeStep = Schema.decodeUnknownSync(StepViewSchema);
const stepAt = (index: number): string => `write ${index}`;

const stepsOf = (history: UsesHistory, trace: readonly Observation[]): readonly StepView[] =>
  history.ops.map((_, index) =>
    decodeStep(trace.find(({ checkpoint }) => checkpoint === stepAt(index))?.value),
  );

const same = (left: Uses, right: Uses): boolean => isDeepStrictEqual(left, right);

const expectedEvents = (
  grants: readonly GrantSpec[],
  op: WriteOp,
  before: Uses,
  outcome: Expected["outcome"],
): string[] => {
  if (outcome === "requested") {
    const canAppend = paid(grants, writeNamed("append a message"), before).length > 0;

    return [canAppend ? "request:command:invoke" : "request:message:append"];
  }

  if (outcome === "refused" || op.variant === "repeat") {
    return [];
  }

  if (op.write === "edit a message") {
    return ["message.edited"];
  }

  if (op.write === "invoke a command") {
    return ["message.appended", "command.invoked"];
  }

  return op.write === "append a message" || op.write === "append to a thread" ? ["message.appended"] : [];
};

const check = (history: UsesHistory, trace: readonly Observation[], start: Uses): Verdict => {
  const failure = trace.find(({ checkpoint }) => checkpoint === "grant failure");

  if (failure !== undefined) {
    return violation(failure.checkpoint, String(failure.value), LAW);
  }

  let before = start;

  for (const [index, step] of stepsOf(history, trace).entries()) {
    const op = history.ops[index];

    if (op === undefined) {
      break;
    }

    const expected = expectedOf(history.grants, op, before);
    const uses = expected.uses.find((candidate) => same(candidate, step.uses));
    const spentBefore = usedUp(history.grants, before);
    const counts = uses ?? expected.uses[0] ?? before;
    const spent = usedUp(history.grants, counts);

    const effective = history.grants.flatMap((_, grant) => (spent.includes(grant) ? [] : [grant]));

    const wanted: StepView = {
      outcome: expected.outcome,
      uses: counts,
      effective,
      remaining: effective.map((grant) => {
        const cap = history.grants[grant]?.maxUses ?? null;

        return cap === null ? null : cap - (counts[grant] ?? 0);
      }),
      events: expectedEvents(history.grants, op, before, expected.outcome),
      announced: spent.filter((grant) => !spentBefore.includes(grant)),
    };

    if (!isDeepStrictEqual(step, wanted)) {
      return violation(
        stepAt(index),
        `"${op.write}" (${op.variant}) has another price than the contract gives it`,
        LAW,
        { actual: step, expected: wanted },
      );
    }

    before = step.uses;
  }

  return pass;
};

// ---------------------------------------------------------------------------
// Reach
// ---------------------------------------------------------------------------

const pays = (name: WriteName): string => `${name}: paid`;

const isCommandRollback = (grants: readonly GrantSpec[], op: WriteOp, before: Uses, payable: boolean) =>
  op.variant === "plain" && op.write === "invoke a command" && !payable &&
  paid(grants, writeNamed("append a message"), before).length > 0;

const reached = (history: UsesHistory, trace: readonly Observation[]): Set<string> => {
  const states = new Set<string>();

  if (trace.some(({ checkpoint }) => checkpoint === "grant failure")) {
    return states;
  }

  let before: Uses = history.grants.map(() => 0);

  for (const [index, step] of stepsOf(history, trace).entries()) {
    const op = history.ops[index];

    if (op === undefined) {
      break;
    }

    const payable = paid(history.grants, writeNamed(op.write), before).length > 0;

    if (op.variant === "plain") {
      if (payable) {
        states.add(pays(op.write));
      } else if (usedUp(history.grants, before).length > 0) {
        states.add("write after the last use");
      }
    }

    if (op.variant === "request" && step.events.includes("request:command:invoke")) {
      states.add("append rolled back for command request");
    }

    if (isCommandRollback(history.grants, op, before, payable)) {
      states.add("append rolled back for command denial");
    }

    if (["appendScope", "commandScope"].includes(op.variant) && step.outcome === "done") {
      states.add(op.variant);
    }

    if (["own", "repeat", "failing", "scoped"].includes(op.variant) && payable) {
      states.add(`${op.variant} write while a grant could pay`);
    }

    before = step.uses;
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

const createWorld = async (service: MessageLayer): Promise<World> => {
  const orgId = await service.createOrg("Uses");

  const principal = async (name: string): Promise<Principal> => ({
    actorId: await service.createActor(orgId, "agent", name),
    orgId,
    scopes: [],
    provider: "oracle",
  });

  const admin = withScopes(await principal("admin"));
  const channel = await service.createChannel(admin, "main", "public");

  const world = {
    service,
    admin,
    deputy: await principal("deputy"),
    member: await principal("member"),
    channel,
    message: "",
    thread: "",
    fresh: "",
    paidAppends: [],
  };

  const { messageId: message } = await append(world, admin, "seed");
  const thread = await service.createThread(admin, channel, message, "public");

  return { ...world, message, thread };
};

const isRequest = Schema.is(Schema.Struct({
  denied: Schema.Literal(true),
  requestId: Schema.String,
  capability: Schema.String,
}));

const outcomeOf = async (write: () => Promise<unknown>): Promise<string> => {
  try {
    const result = await write();

    return isRequest(result) ? "requested" : "done";
  } catch (error) {
    return error instanceof PermissionError ||
      error instanceof NotFoundError ||
      error instanceof ValidationError
      ? "refused"
      : `failed: ${String(error)}`;
  }
};

type Observe = (checkpoint: string, value: unknown) => void;

const drive = async (history: UsesHistory, observe: Observe): Promise<void> => {
  const db = await openDatabase();
  const bus = new InProcessEventBus();
  const service = new MessageLayer(db, { bus });

  try {
    await sendWrites({ db, bus, service }, history, observe);
  } catch (error) {
    if (!(error instanceof PermissionError)) {
      throw error;
    }

    observe("grant failure", "an admin write was refused while preparing a grant or its target");
  } finally {
    await service.dispose();
  }
};

type Core = {
  readonly db: SqlDatabase;
  readonly bus: InProcessEventBus;
  readonly service: MessageLayer;
};

const callerFor = (deputy: Principal, write: Write, variant: Variant): Principal => {
  if (variant === "scoped") {
    return withJustEnough(deputy, write);
  }

  if (variant === "appendScope") {
    return { ...deputy, scopes: ["message:append"] };
  }

  if (variant === "commandScope") {
    return { ...deputy, scopes: ["command:invoke"] };
  }

  return deputy;
};

const sendWrites = async (
  { db, bus, service }: Core,
  history: UsesHistory,
  observe: Observe,
): Promise<void> => {
  const world = await createWorld(service);
  const grantIds: string[] = [];
  let announced: unknown[] = [];
  let events: string[] = [];
  let eventMessageId: unknown = undefined;

  bus.subscribe(({ type, payload, orgId }) => {
    if (type === "grant.revoked" && payload.orgId !== orgId) {
      observe("grant failure", "the revocation names a different org than its event");
    }

    if (type === "message.appended" || type === "message.edited" || type === "command.invoked") {
      events.push(type);
      eventMessageId = payload.messageId;
    } else if (type === "permission_request.created") {
      events.push(`request:${Schema.is(Schema.String)(payload.action) ? payload.action : "missing"}`);
    }

    if (type === "grant.revoked" && payload.autoRevoked === true) {
      announced.push(payload.grantId);
    }
  });

  const targets = {
    org: { target: world.admin.orgId, any: null, elsewhere: "elsewhere" },
    channel: { target: world.channel, any: null, elsewhere: "elsewhere" },
    thread: { thread: world.thread, anyThread: null },
  };

  for (const { capability, maxUses, on } of history.grants) {
    const type = on === "thread" || on === "anyThread" ? "thread" : RESOURCE_TYPES[capability];

    const resourceId = on === "thread" || on === "anyThread"
      ? targets.thread[on]
      : targets[RESOURCE_TYPES[capability]][on];

    grantIds.push(
      await service.createGrant(
        world.admin,
        world.deputy.actorId,
        type,
        resourceId,
        capability,
        null,
        {},
        maxUses,
      ),
    );
  }

  const positions = (ids: readonly unknown[]): number[] =>
    ids.map((id) => grantIds.findIndex((grantId) => grantId === id)).toSorted((a, b) => a - b);

  for (const [index, op] of history.ops.entries()) {
    const write = writeNamed(op.write);
    const send = await write.prepare({ ...world, fresh: `write-${index}` }, op.variant);

    announced = [];
    events = [];
    eventMessageId = undefined;

    const outcome = await outcomeOf(async () => send(callerFor(world.deputy, write, op.variant)));
    const original = world.paidAppends.at(-1);

    const targetsOriginal =
      op.write === "edit a message" || (op.write === "append a message" && op.variant === "plain");

    if (
      targetsOriginal &&
      original !== undefined &&
      outcome === "done" &&
      eventMessageId !== original.messageId
    ) {
      observe("grant failure", `write ${index} announced a different message`);
    }

    const { rows } = await db.query("SELECT id, uses_count FROM grants WHERE actor_id=?", [
      world.deputy.actorId,
    ]);

    const effective = await service.listActorEffectiveGrants(world.admin, world.deputy.actorId);

    observe(stepAt(index), {
      outcome,
      uses: grantIds.map((id) => Number(rows.find((row) => row.id === id)?.uses_count ?? -1)),
      effective: positions(effective.map(({ grantId }) => grantId)),
      announced: positions(announced),
      remaining: grantIds.flatMap((id) => {
        const grant = effective.find(({ grantId }) => grantId === id);

        return grant === undefined ? [] : [grant.remainingUses];
      }),
      events,
    });
  }
};

// ---------------------------------------------------------------------------
// Constructed histories
// ---------------------------------------------------------------------------

const grant = (capability: Capability, maxUses: GrantSpec["maxUses"]): GrantSpec => ({
  capability,
  maxUses,
  on: "any",
});

const plain = (...names: readonly WriteName[]): WriteOp[] =>
  names.map((write) => ({ write, variant: "plain" }));

const ROLLBACK = "missing command capability rolls back the last append use";

const RETRY = "a retry leaves the last use for an edit and still works afterwards";

const constructed = [
  {
    name: RETRY,
    enters: ["repeat write while a grant could pay", pays("edit a message"), "write after the last use"],
    build: (): UsesHistory => ({
      grants: [grant("message:append", 2)],
      ops: [
        ...plain("append a message"),
        { write: "append a message", variant: "repeat" },
        ...plain("edit a message"),
        { write: "append a message", variant: "repeat" },
        ...plain("append a message"),
      ],
    }),
  },
  {
    name: ROLLBACK,
    enters: ["append rolled back for command denial", "append rolled back for command request"],
    build: (): UsesHistory => ({
      grants: [{ capability: "message:append", maxUses: 1, on: "target" }],
      ops: [
        ...plain("invoke a command"),
        { write: "invoke a command", variant: "request" },
        ...plain("append a message"),
        { write: "invoke a command", variant: "request" },
      ],
    }),
  },
  {
    name: "a command spends only its unscoped capability",
    enters: ["appendScope", "commandScope"],
    build: (): UsesHistory => ({
      grants: [grant("message:append", 1), grant("command:invoke", 1)],
      ops: [
        { write: "invoke a command", variant: "appendScope" },
        { write: "invoke a command", variant: "commandScope" },
        ...plain("invoke a command"),
      ],
    }),
  },
  {
    name: "channel and thread grants pay only for their own stream type",
    enters: [pays("append to a thread"), pays("append a message")],
    build: (): UsesHistory => ({
      grants: [
        grant("message:append", 1),
        { capability: "message:append", maxUses: 1, on: "thread" },
        { capability: "message:append", maxUses: 1, on: "anyThread" },
      ],
      ops: plain("append a message", "append a message", "append to a thread", "append to a thread", "append to a thread"),
    }),
  },
  {
    name: "six uses of grant:create pay for six admin writes",
    enters: [
      "create a grant",
      "revoke a grant",
      "revoke an actor",
      "resolve a request",
      "resolve a command's request",
      "delete a command",
    ].map((write) => `${write}: paid`),
    build: (): UsesHistory => ({
      grants: [grant("grant:create", 6)],
      ops: plain(
        "create a grant",
        "revoke a grant",
        "revoke an actor",
        "resolve a request",
        "resolve a command's request",
        "delete a command",
        "create a grant",
      ),
    }),
  },
  {
    name: "each write on a channel spends its own approve-once grant",
    enters: [
      pays("add a member"),
      pays("remove a member"),
      pays("delete a channel"),
      "write after the last use",
    ],
    build: (): UsesHistory => ({
      grants: [
        { capability: "channel:admin", maxUses: 1, on: "target" },
        grant("channel:admin", 2),
      ],
      ops: plain("delete a channel", "add a member", "remove a member", "delete a channel"),
    }),
  },
  {
    name: "the last use of a grant deletes a channel",
    enters: [pays("delete a channel")],
    build: (): UsesHistory => ({
      grants: [grant("channel:admin", 1)],
      ops: plain("delete a channel", "delete a channel"),
    }),
  },
  {
    name: "writes to a stream spend one use each",
    enters: [
      pays("append a message"),
      pays("invoke a command"),
      pays("register an artifact"),
      pays("redact a message"),
      pays("create a thread"),
    ],
    build: (): UsesHistory => ({
      grants: [
        grant("message:append", 2),
        grant("command:invoke", 1),
        grant("artifact:register", 1),
        grant("message:redact", 1),
        grant("thread:create", 1),
      ],
      ops: plain(
        "append a message",
        "invoke a command",
        "register an artifact",
        "redact a message",
        "create a thread",
        "redact a message",
      ),
    }),
  },
  {
    name: "an edit spends one use",
    enters: [pays("edit a message")],
    build: (): UsesHistory => ({
      grants: [grant("message:append", 1)],
      ops: plain("edit a message", "edit a message"),
    }),
  },
  {
    name: "a promotion, an artifact's deletion and a channel spend one use each",
    enters: [pays("promote a memory"), pays("delete an artifact"), pays("create a channel")],
    build: (): UsesHistory => ({
      grants: [
        grant("memory:promote", 1),
        grant("artifact:admin", 1),
        grant("channel:create", 1),
      ],
      ops: plain(
        "promote a memory",
        "promote a memory",
        "delete an artifact",
        "delete an artifact",
        "create a channel",
        "create a channel",
      ),
    }),
  },
  {
    name: "writes on the deputy's own things are free",
    enters: ["own write while a grant could pay", "repeat write while a grant could pay"],
    build: (): UsesHistory => ({
      grants: [
        grant("channel:admin", 1),
        grant("artifact:admin", 1),
        grant("message:redact", 1),
        grant("message:append", 1),
      ],
      ops: [
        { write: "delete a channel", variant: "own" },
        { write: "remove a member", variant: "own" },
        { write: "delete a command", variant: "own" },
        { write: "delete an artifact", variant: "own" },
        { write: "redact a message", variant: "own" },
        { write: "append a message", variant: "repeat" },
      ],
    }),
  },
  {
    name: "a failed write and a scoped one leave the last use",
    enters: ["failing write while a grant could pay", "scoped write while a grant could pay"],
    build: (): UsesHistory => ({
      grants: [grant("grant:create", 1), grant("channel:admin", 1)],
      ops: [
        { write: "create a grant", variant: "failing" },
        { write: "resolve a command's request", variant: "failing" },
        { write: "add a member", variant: "failing" },
        { write: "revoke an actor", variant: "failing" },
        { write: "create a grant", variant: "scoped" },
        { write: "add a member", variant: "scoped" },
        ...plain("create a grant"),
      ],
    }),
  },
  {
    name: "a scope for one of two accepted capabilities leaves a grant for the other",
    enters: ["scoped write while a grant could pay"],
    build: (): UsesHistory => ({
      grants: [grant("grant:create", 1), grant("artifact:register", 1)],
      ops: [
        { write: "delete a command", variant: "scoped" },
        { write: "register an artifact", variant: "scoped" },
        ...plain("delete a command", "register an artifact"),
      ],
    }),
  },
  {
    name: "the other accepted capability pays when the first is missing",
    enters: [pays("delete a command"), pays("register an artifact"), "write after the last use"],
    build: (): UsesHistory => ({
      grants: [
        { capability: "channel:admin", maxUses: 1, on: "target" },
        { capability: "message:append", maxUses: 1, on: "target" },
      ],
      ops: plain(
        "delete a command",
        "register an artifact",
        "delete a command",
        "register an artifact",
      ),
    }),
  },
];

const corrupt =
  (checkpoint: string, change: Partial<StepView>) =>
  (trace: readonly Observation[]): Observation[] =>
    trace.map((observation) =>
      observation.checkpoint === checkpoint
        ? { ...observation, value: { ...decodeStep(observation.value), ...change } }
        : observation,
    );

const APPROVE_ONCE = "a promotion, an artifact's deletion and a channel spend one use each";

oracleProperty({
  id: LAW,
  law: {
    statement:
      "A write that needs a capability spends exactly one use of one matching grant and is refused when none is left; refused, failed, repeated and scoped writes, and writes on something the actor made, spend nothing.",
    authority:
      "docs/spec/authorization.md (Grant consumption), website/docs/concepts/permissions-and-privacy.mdx (Atomic grant consumption)",
    limits:
      "One write at a time. Any matching grant may pay. No expiry, explicit revocation or capabilities that plugins check.",
  },
  owns: [
    "src/core/grants-spend.ts",
    "src/core/grants-ops.ts#createGrantOp",
    "src/core/grants-ops.ts#revokeGrantOp",
    "src/core/grants-ops.ts#revokeAllGrantsForActorOp",
    "src/core/channels.ts#spendChannelAdminInTx",
    "src/core/channels.ts#deleteChannelOp",
    "src/core/channels.ts#addChannelMemberOp",
    "src/core/channels.ts#removeChannelMemberOp",
    "src/core/commands.ts#spendAdminGrantInTx",
    "src/core/messages-write.ts#consumeAppendGrantsInTx",
  ],
  histories: {
    arbitrary: historyArb,
    runs: 40,
    fixedSeeds: [7, 2026],
    states: constructed.flatMap(({ enters }) => enters),
    constructed,
    bases: 1,
  },
  model: (history: UsesHistory): Uses => history.grants.map(() => 0),
  reached,
  driver: drive,
  check,
  calibrations: [
    {
      name: "rejects a retry that spends the last use before the edit",
      law: LAW,
      history: { constructed: RETRY },
      corrupt: corrupt(stepAt(1), { uses: [2], effective: [], remaining: [], announced: [0] }),
    },
    {
      name: "rejects a second append event on a retry after the edit",
      law: LAW,
      history: { constructed: RETRY },
      corrupt: corrupt(stepAt(3), { events: ["message.appended"] }),
    },
    {
      name: "rejects an exhaustion event from a rolled-back append",
      law: LAW,
      history: { constructed: ROLLBACK },
      corrupt: corrupt(stepAt(1), { announced: [0] }),
    },
    {
      name: "rejects a command request for the wrong capability",
      law: LAW,
      history: { constructed: ROLLBACK },
      corrupt: corrupt(stepAt(1), { events: ["request:message:append"] }),
    },
    {
      name: "rejects a write that leaves the grant unspent",
      law: LAW,
      history: { constructed: APPROVE_ONCE },
      corrupt: corrupt(stepAt(0), { uses: [0, 0, 0], effective: [0, 1, 2], announced: [] }),
    },
    {
      name: "rejects a second write on one use",
      law: LAW,
      history: { constructed: APPROVE_ONCE },
      corrupt: corrupt(stepAt(1), { outcome: "done" }),
    },
    {
      name: "rejects a used-up grant that isn't announced",
      law: LAW,
      history: { constructed: APPROVE_ONCE },
      corrupt: corrupt(stepAt(2), { announced: [] }),
    },
    {
      name: "rejects a failed write that spends a use",
      law: LAW,
      history: { constructed: "a failed write and a scoped one leave the last use" },
      corrupt: corrupt(stepAt(0), { uses: [1, 0], effective: [1], announced: [0] }),
    },
    {
      name: "rejects a write that spends two grants",
      law: LAW,
      history: { constructed: "each write on a channel spends its own approve-once grant" },
      corrupt: corrupt(stepAt(1), { uses: [1, 2], effective: [], announced: [0, 1] }),
    },
  ],
});
