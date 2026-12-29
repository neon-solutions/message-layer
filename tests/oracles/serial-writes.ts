import { array, boolean, constant, constantFrom, oneof, record } from "fast-check";
import type { Arbitrary } from "fast-check";
import { differs, pass, violation } from "@tanstack/oracles";
import type { Observation, Verdict } from "@tanstack/oracles";
import { Schema } from "effect";
import type { SqlDatabase } from "../../src/db.js";
import { InProcessEventBus } from "../../src/event-bus.js";
import {
  MessageLayer,
  NotFoundError,
  PermissionError,
  ValidationError,
} from "../../src/service.js";
import { stableJson } from "../../src/core/utils.js";
import { InMemoryStorageAdapter } from "../../src/storage.js";
import type { AuditRow, DomainEvent, Principal } from "../../src/types.js";

/** `0` is the channel whose seed message the bot wrote; `1` is the one whose seed the admin wrote. */
export type StreamIndex = 0 | 1;

/** `2` starts without a message, so its first append also creates the stream's counter. */
export type AppendStream = StreamIndex | 2;

export type Author = "admin" | "bot";

export type Attachment = "artifact" | "cursor" | "member" | "thread";

export type WriteOp =
  | {
      readonly kind: "append";
      readonly by: Author;
      readonly stream: AppendStream;
      readonly key: "k0" | "k1";
      readonly autoRequest: boolean;
    }
  | {
      readonly kind: "grant";
      readonly capability: "message:append" | "message:redact";
      readonly stream: StreamIndex | null;
      readonly maxUses: 1 | 2 | null;
    }
  | { readonly kind: "revokeAll" }
  | { readonly kind: "redactSeed"; readonly stream: StreamIndex }
  | { readonly kind: "editSeed"; readonly by: Author; readonly stream: StreamIndex }
  | { readonly kind: "register"; readonly stream: 0 | null }
  | { readonly kind: "attach"; readonly what: Attachment; readonly stream: StreamIndex }
  | { readonly kind: "deleteArtifact"; readonly stream: StreamIndex }
  | { readonly kind: "deleteChannel"; readonly stream: StreamIndex };

/** Rounds run one after the other; the writes inside one round run concurrently. */
export type WriteHistory = { readonly rounds: readonly (readonly WriteOp[])[] };

const streamArb = constantFrom<StreamIndex[]>(0, 1);

const opArb: Arbitrary<WriteOp> = oneof(
  {
    weight: 8,
    arbitrary: record({
      kind: constant("append" as const),
      by: constantFrom<Author[]>("bot", "bot", "bot", "admin"),
      stream: constantFrom<AppendStream[]>(0, 0, 1, 1, 2),
      key: constantFrom<("k0" | "k1")[]>("k0", "k1"),
      autoRequest: boolean(),
    }),
  },
  {
    weight: 4,
    arbitrary: record({
      kind: constant("grant" as const),
      capability: constantFrom<("message:append" | "message:redact")[]>(
        "message:append",
        "message:append",
        "message:redact",
      ),
      stream: constantFrom<(StreamIndex | null)[]>(null, 0, 1),
      maxUses: constantFrom<(1 | 2 | null)[]>(1, 1, 2, null),
    }),
  },
  { weight: 1, arbitrary: record({ kind: constant("revokeAll" as const) }) },
  {
    weight: 2,
    arbitrary: record({ kind: constant("redactSeed" as const), stream: streamArb }),
  },
  {
    weight: 3,
    arbitrary: record({
      kind: constant("editSeed" as const),
      by: constantFrom<Author[]>("bot", "bot", "admin"),
      stream: streamArb,
    }),
  },
  {
    weight: 1,
    arbitrary: record({
      kind: constant("register" as const),
      stream: constantFrom<(0 | null)[]>(0, null),
    }),
  },
  {
    weight: 2,
    arbitrary: record({
      kind: constant("attach" as const),
      what: constantFrom<Attachment[]>("artifact", "cursor", "member", "thread"),
      stream: streamArb,
    }),
  },
  {
    weight: 1,
    arbitrary: record({ kind: constant("deleteArtifact" as const), stream: streamArb }),
  },
  {
    weight: 1,
    arbitrary: record({ kind: constant("deleteChannel" as const), stream: streamArb }),
  },
);

export const historyArb: Arbitrary<WriteHistory> = record({
  rounds: array(array(opArb, { minLength: 1, maxLength: 4 }), { minLength: 1, maxLength: 4 }),
});

// ---------------------------------------------------------------------------
// Model: one write at a time.
// ---------------------------------------------------------------------------

/** `label` names the append that wrote the message. It is also the text until an edit. */
type ModelMessage = {
  readonly seq: number;
  readonly author: Author;
  readonly key: string;
  readonly label: string;
  readonly text: string;
};

type ModelStream = {
  readonly alive: boolean;
  /** In `streamSeq` order; where there is a seed message, it is entry 0. */
  readonly messages: readonly ModelMessage[];
  readonly nextSeq: number;
  /** The stream's events, one per position: `appended 1`, `edited 2`, `redacted 3`. */
  readonly history: readonly string[];
  readonly appended: readonly number[];
  readonly edits: number;
  readonly redactions: number;
  readonly cursors: number;
  readonly members: number;
  readonly threads: number;
  readonly artifacts: number;
  readonly artifactDeletions: number;
  readonly deletions: number;
  /** Each pending command has one open request. */
  readonly pendingCommands: number;
  /** Open requests for `message:append`, and how many were ever opened. */
  readonly appendRequests: number;
  readonly appendRequestsOpened: number;
};

type ModelGrant = {
  readonly label: string;
  readonly capability: string;
  readonly stream: StreamIndex | null;
  readonly maxUses: number | null;
  readonly uses: number;
  readonly active: boolean;
  /** Deleting a channel removes the grants that name it. */
  readonly present: boolean;
  readonly revocations: number;
};

export type ModelState = {
  readonly streams: readonly [ModelStream, ModelStream, ModelStream];
  readonly grants: readonly ModelGrant[];
  readonly pendingOrgCommands: number;
};

type Step = { readonly outcome: string; readonly state: ModelState };

const EMPTY_STREAM: ModelStream = {
  alive: true,
  messages: [],
  nextSeq: 1,
  history: [],
  appended: [],
  edits: 0,
  redactions: 0,
  cursors: 0,
  members: 0,
  threads: 0,
  artifacts: 0,
  artifactDeletions: 0,
  deletions: 0,
  pendingCommands: 0,
  appendRequests: 0,
  appendRequestsOpened: 0,
};

const seededStream = (author: Author): ModelStream => ({
  ...EMPTY_STREAM,
  messages: [{ seq: 1, author, key: "seed", label: "seed", text: "seed" }],
  nextSeq: 2,
  history: ["appended 1"],
  appended: [1],
  artifacts: 1,
});

export const initialState = (): ModelState => ({
  streams: [seededStream("bot"), seededStream("admin"), EMPTY_STREAM],
  grants: [],
  pendingOrgCommands: 0,
});

const withStream = (
  state: ModelState,
  index: AppendStream,
  change: Partial<ModelStream>,
): ModelState => {
  const at = (position: AppendStream): ModelStream =>
    position === index ? { ...state.streams[position], ...change } : state.streams[position];

  return { ...state, streams: [at(0), at(1), at(2)] };
};

/**
 * Every way to spend one use. The contract does not say which of several
 * usable grants pays, so each of them is an allowed next state.
 */
const spend = (state: ModelState, capability: string, stream: AppendStream): ModelState[] =>
  state.grants.flatMap((grant, position) => {
    const usable =
      grant.present &&
      grant.active &&
      grant.capability === capability &&
      (grant.stream === null || grant.stream === stream) &&
      (grant.maxUses === null || grant.uses < grant.maxUses);

    if (!usable) {
      return [];
    }

    const uses = grant.uses + 1;
    const exhausted = grant.maxUses !== null && uses >= grant.maxUses;

    const spent: ModelGrant = {
      ...grant,
      uses,
      active: !exhausted,
      revocations: grant.revocations + (exhausted ? 1 : 0),
    };

    return [{ ...state, grants: state.grants.with(position, spent) }];
  });

const takePosition = (stream: ModelStream, what: string) => ({
  nextSeq: stream.nextSeq + 1,
  history: [...stream.history, `${what} ${stream.nextSeq}`],
});

const appendSteps = (
  state: ModelState,
  op: WriteOp & { readonly kind: "append" },
  label: string,
): Step[] => {
  const stream = state.streams[op.stream];

  const existing = stream.messages.find(
    ({ author, key }) => author === op.by && key === op.key,
  );

  if (!stream.alive) {
    return [{ outcome: "missing", state }];
  }

  if (existing !== undefined) {
    return [{ outcome: `replayed ${existing.seq} ${existing.label}`, state }];
  }

  const paid = op.by === "admin" ? [state] : spend(state, "message:append", op.stream);

  if (paid.length === 0) {
    return op.autoRequest
      ? [
          {
            outcome: "requested",
            state: withStream(state, op.stream, {
              appendRequests: stream.appendRequests + 1,
              appendRequestsOpened: stream.appendRequestsOpened + 1,
            }),
          },
        ]
      : [{ outcome: "denied", state }];
  }

  return paid.map((next) => ({
    outcome: `appended ${stream.nextSeq} ${label}`,
    state: withStream(next, op.stream, {
      messages: [
        ...stream.messages,
        { seq: stream.nextSeq, author: op.by, key: op.key, label, text: label },
      ],
      appended: [...stream.appended, stream.nextSeq],
      ...takePosition(stream, "appended"),
    }),
  }));
};

const redactSteps = (state: ModelState, index: StreamIndex): Step[] => {
  const stream = state.streams[index];

  if (stream.redactions > 0) {
    return [{ outcome: "done", state }];
  }

  // The bot wrote the seed of stream 0, and an author needs no grant.
  const paid = index === 0 ? [state] : spend(state, "message:redact", index);

  return paid.length === 0
    ? [{ outcome: "denied", state }]
    : paid.map((next) => ({
        outcome: "done",
        state: withStream(next, index, {
          redactions: 1,
          messages: stream.messages.map((message) =>
            message.key === "seed" ? { ...message, text: "redacted" } : message,
          ),
          ...takePosition(stream, "redacted"),
        }),
      }));
};

const editSteps = (
  state: ModelState,
  op: WriteOp & { readonly kind: "editSeed" },
  label: string,
): Step[] => {
  const stream = state.streams[op.stream];

  // Only the author may edit, and no grant changes that.
  if (op.by !== (op.stream === 0 ? "bot" : "admin")) {
    return [{ outcome: "denied", state }];
  }

  if (stream.redactions > 0) {
    return [{ outcome: "refused", state }];
  }

  const paid = op.by === "admin" ? [state] : spend(state, "message:append", op.stream);

  return paid.length === 0
    ? [{ outcome: "denied", state }]
    : paid.map((next) => ({
        outcome: "done",
        state: withStream(next, op.stream, {
          messages: stream.messages.map((message) =>
            message.key === "seed" ? { ...message, text: label } : message,
          ),
          edits: stream.edits + 1,
          ...takePosition(stream, "edited"),
        }),
      }));
};

const revokeAllStep = (state: ModelState): Step => {
  const live = state.grants.filter((grant) => grant.present && grant.active);

  return {
    outcome: ["revoked", ...live.map((grant) => grant.label).toSorted()].join(" "),
    state: {
      ...state,
      grants: state.grants.map((grant) =>
        live.includes(grant)
          ? { ...grant, active: false, revocations: grant.revocations + 1 }
          : grant,
      ),
    },
  };
};

const registerStep = (state: ModelState, index: 0 | null): Step => {
  const pending = index === null ? state.pendingOrgCommands : state.streams[index].pendingCommands;

  if (pending > 0) {
    return { outcome: "duplicate", state };
  }

  return {
    outcome: "done",
    state:
      index === null
        ? { ...state, pendingOrgCommands: 1 }
        : withStream(state, index, { pendingCommands: 1 }),
  };
};

const attachStep = (state: ModelState, what: Attachment, index: StreamIndex): Step => {
  const stream = state.streams[index];

  const change: Partial<ModelStream> = {
    artifact: { artifacts: stream.artifacts + 1 },
    cursor: { cursors: 1 },
    member: { members: 1 },
    thread: { threads: stream.threads + 1 },
  }[what];

  return { outcome: "done", state: withStream(state, index, change) };
};

const deleteChannelStep = (state: ModelState, index: StreamIndex): Step => ({
  outcome: "done",
  state: withStream(
    {
      ...state,
      grants: state.grants.map((grant) =>
        grant.stream === index ? { ...grant, present: false } : grant,
      ),
    },
    index,
    {
      alive: false,
      messages: [],
      history: [],
      cursors: 0,
      members: 0,
      threads: 0,
      artifacts: 0,
      pendingCommands: 0,
      appendRequests: 0,
      deletions: 1,
    },
  ),
});

const steps = (state: ModelState, op: WriteOp, label: string): Step[] => {
  if (op.kind === "append") {
    return appendSteps(state, op, label);
  }

  if (op.kind === "revokeAll") {
    return [revokeAllStep(state)];
  }

  if (op.kind === "grant") {
    const grant: ModelGrant = {
      label,
      capability: op.capability,
      stream: op.stream,
      maxUses: op.maxUses,
      uses: 0,
      active: true,
      present: true,
      revocations: 0,
    };

    return [{ outcome: "done", state: { ...state, grants: [...state.grants, grant] } }];
  }

  if (op.stream !== null && !state.streams[op.stream].alive) {
    return [{ outcome: "missing", state }];
  }

  switch (op.kind) {
    case "redactSeed": {
      return redactSteps(state, op.stream);
    }
    case "editSeed": {
      return editSteps(state, op, label);
    }
    case "register": {
      return [registerStep(state, op.stream)];
    }
    case "attach": {
      return [attachStep(state, op.what, op.stream)];
    }
    case "deleteArtifact": {
      return [
        { outcome: "done", state: withStream(state, op.stream, { artifactDeletions: 1 }) },
      ];
    }
    case "deleteChannel": {
      return [deleteChannelStep(state, op.stream)];
    }
  }
};

export const opLabel = (round: number, position: number): string => `r${round}.${position}`;

/** The states that some one-at-a-time order of the round reaches with these exact outcomes. */
const serialStates = (
  from: readonly ModelState[],
  round: number,
  ops: readonly WriteOp[],
  outcomes: readonly string[],
): ModelState[] => {
  const reached = new Map<string, ModelState>();
  const visited = new Set<string>();

  const visit = (state: ModelState, remaining: readonly number[]): void => {
    const visitKey = `${remaining.join(",")}|${JSON.stringify(state)}`;

    if (visited.has(visitKey)) {
      return;
    }

    visited.add(visitKey);

    if (remaining.length === 0) {
      reached.set(JSON.stringify(state), state);

      return;
    }

    for (const position of remaining) {
      const op = ops[position];

      if (op === undefined) {
        continue;
      }

      for (const next of steps(state, op, opLabel(round, position))) {
        if (next.outcome === outcomes[position]) {
          visit(
            next.state,
            remaining.filter((other) => other !== position),
          );
        }
      }
    }
  };

  for (const state of from) {
    visit(state, [...ops.keys()]);
  }

  return [...reached.values()];
};

// ---------------------------------------------------------------------------
// Observations: what a caller got back, and what the database holds after a round.
// ---------------------------------------------------------------------------

const StreamViewSchema = Schema.Struct({
  exists: Schema.Boolean,
  messages: Schema.Array(Schema.String),
  cursors: Schema.Finite,
  members: Schema.Finite,
  threads: Schema.Finite,
  artifacts: Schema.Finite,
  pendingCommands: Schema.Finite,
  commandRequests: Schema.Finite,
  appendRequests: Schema.Finite,
  auditedAppendRequests: Schema.Finite,
  history: Schema.Array(Schema.String),
  auditedAppends: Schema.Array(Schema.Finite),
  auditedEdits: Schema.Finite,
  auditedRedactions: Schema.Finite,
  auditedArtifactDeletions: Schema.Finite,
  auditedDeletions: Schema.Finite,
});

const SettledViewSchema = Schema.Struct({
  streams: Schema.Array(StreamViewSchema),
  grants: Schema.Array(Schema.String),
  pendingOrgCommands: Schema.Finite,
  orgCommandRequests: Schema.Finite,
  /** Events published more or less often than audited: `<type> <published>/<audited>`. */
  unevenlyPublished: Schema.Array(Schema.String),
  /** Stored contents without an artifact, and artifacts without a stored content. */
  unmatchedBlobs: Schema.Finite,
  auditChainValid: Schema.Boolean,
});

export type SettledView = typeof SettledViewSchema.Type;
export type StreamView = typeof StreamViewSchema.Type;

const streamView = (stream: ModelStream): StreamView => ({
  exists: stream.alive,
  messages: stream.messages.map(
    ({ seq, author, key, label, text }) => `${seq} ${author}/${key} ${label}: ${text}`,
  ),
  cursors: stream.cursors,
  members: stream.members,
  threads: stream.threads,
  artifacts: stream.artifacts,
  pendingCommands: stream.pendingCommands,
  commandRequests: stream.pendingCommands,
  appendRequests: stream.appendRequests,
  auditedAppendRequests: stream.appendRequestsOpened,
  history: stream.history,
  auditedAppends: stream.appended,
  auditedEdits: stream.edits,
  auditedRedactions: stream.redactions,
  auditedArtifactDeletions: stream.artifactDeletions,
  auditedDeletions: stream.deletions,
});

const grantLine = (grant: {
  readonly label: string;
  readonly present: boolean;
  readonly uses: number;
  readonly active: boolean;
  readonly revocations: number;
}): string =>
  grant.present
    ? `${grant.label}: ${grant.uses} used, ${grant.active ? "active" : "inactive"}, ${grant.revocations} revocations`
    : `${grant.label}: deleted, ${grant.revocations} revocations`;

const settledView = (state: ModelState): SettledView => ({
  streams: state.streams.map(streamView),
  grants: state.grants.map(grantLine).toSorted(),
  pendingOrgCommands: state.pendingOrgCommands,
  orgCommandRequests: state.pendingOrgCommands,
  unevenlyPublished: [],
  unmatchedBlobs: 0,
  auditChainValid: true,
});

const decodeOutcomes = Schema.decodeUnknownSync(Schema.Array(Schema.String));
export const decodeSettled = Schema.decodeUnknownSync(SettledViewSchema);

export const outcomesAt = (round: number): string => `round ${round} outcomes`;
export const settledAt = (round: number): string => `round ${round} settled`;

const observed = (trace: readonly Observation[], checkpoint: string): unknown =>
  trace.find((observation) => observation.checkpoint === checkpoint)?.value;

export const checkSerial = (
  law: string,
  history: WriteHistory,
  trace: readonly Observation[],
  start: ModelState,
): Verdict => {
  const setup = differs(SETUP, law, observed(trace, SETUP), "ready");

  if (setup !== undefined) {
    return setup;
  }

  let candidates: readonly ModelState[] = [start];

  for (const [round, ops] of history.rounds.entries()) {
    const outcomes = decodeOutcomes(observed(trace, outcomesAt(round)));
    const explained = serialStates(candidates, round, ops, outcomes);

    if (explained.length === 0) {
      const firstOrder = [...ops.entries()].reduce<{ state: ModelState; outcomes: string[] }>(
        (acc, [position, op]) => {
          const next = steps(acc.state, op, opLabel(round, position)).at(0);

          return next === undefined
            ? acc
            : { state: next.state, outcomes: [...acc.outcomes, next.outcome] };
        },
        { state: candidates.at(0) ?? start, outcomes: [] },
      );

      return violation(
        outcomesAt(round),
        "no one-at-a-time order of the round returns these outcomes (expected shows the order as written)",
        law,
        { actual: outcomes, expected: firstOrder.outcomes },
      );
    }

    const settled = decodeSettled(observed(trace, settledAt(round)));

    const matching = explained.filter(
      (state) => differs(settledAt(round), law, settled, settledView(state)) === undefined,
    );

    if (matching.length === 0) {
      const closest = explained.at(0) ?? start;

      return violation(
        settledAt(round),
        "every order that returns these outcomes leaves different rows (expected shows one of them)",
        law,
        { actual: settled, expected: settledView(closest) },
      );
    }

    candidates = matching;
  }

  return pass;
};

// ---------------------------------------------------------------------------
// Reach: the overlaps the law is about, read from the plan and its outcomes.
// ---------------------------------------------------------------------------

const countKind = (ops: readonly WriteOp[], kind: WriteOp["kind"], stream?: StreamIndex): number =>
  ops.filter(
    (op) => op.kind === kind && (stream === undefined || ("stream" in op && op.stream === stream)),
  ).length;

export const reachedStates = (
  history: WriteHistory,
  trace: readonly Observation[],
): Set<string> => {
  const reached = new Set<string>();

  if (observed(trace, SETUP) !== "ready") {
    return reached;
  }

  for (const [round, ops] of history.rounds.entries()) {
    const outcomes = decodeOutcomes(observed(trace, outcomesAt(round)));

    const appends = ops.flatMap((op, index) =>
      op.kind === "append" ? [{ op, outcome: outcomes[index] ?? "" }] : [],
    );

    const bot = appends.filter(({ op }) => op.by === "bot");

    const refused = bot.some(({ outcome }) => outcome === "denied" || outcome === "requested");

    if (refused && bot.some(({ outcome }) => outcome.startsWith("appended"))) {
      reached.add("last use contended");
    }

    const retried = appends.some(({ op, outcome }, index) =>
      appends.some(
        (other, otherIndex) =>
          index !== otherIndex &&
          outcome.startsWith("replayed") &&
          other.outcome.startsWith("appended") &&
          other.op.by === op.by &&
          other.op.key === op.key &&
          other.op.stream === op.stream,
      ),
    );

    if (retried) {
      reached.add("retry overlaps the original");
    }

    const replayFromEarlierRound = appends.some(({ op, outcome }) =>
      outcome.startsWith("replayed") && !appends.some((other) =>
        other.outcome.startsWith("appended") && other.op.by === op.by &&
        other.op.key === op.key && other.op.stream === op.stream,
      ),
    );

    if (replayFromEarlierRound && appends.some(({ outcome }) => outcome.startsWith("appended"))) {
      reached.add("a late retry overlaps a fresh append");
    }

    const first = appends.some(
      ({ op, outcome }) => op.stream === 2 && outcome.startsWith("appended 1 "),
    );

    if (first && appends.filter(({ op }) => op.stream === 2).length > 1) {
      reached.add("first appends to a stream overlap");
    }

    for (const stream of [0, 1] as const) {
      const deletes = countKind(ops, "deleteChannel", stream);

      if (deletes > 0 && ops.length > deletes) {
        reached.add("write overlaps the channel's deletion");
      }

      if (deletes > 0 && bot.some(({ op }) => op.stream === stream && op.autoRequest)) {
        reached.add("request for approval overlaps the channel's deletion");
      }

      if (deletes > 1) {
        reached.add("channel deleted twice at once");
      }

      if (countKind(ops, "redactSeed", stream) > 1) {
        reached.add("message redacted twice at once");
      }

      if (countKind(ops, "editSeed", stream) > 0 && countKind(ops, "redactSeed", stream) > 0) {
        reached.add("edit overlaps the message's redaction");
      }

      if (countKind(ops, "deleteArtifact", stream) > 1) {
        reached.add("artifact deleted twice at once");
      }
    }

    if (countKind(ops, "revokeAll") > 1) {
      reached.add("actor revoked twice at once");
    }

    const scopes = ops.flatMap((op) => (op.kind === "register" ? [op.stream] : []));

    if (new Set(scopes).size < scopes.length) {
      reached.add("command registered twice at once");
    }
  }

  return reached;
};

// ---------------------------------------------------------------------------
// Driver
// ---------------------------------------------------------------------------

/** The storage that both servers use, with the keys it holds. */
class ListedStorage extends InMemoryStorageAdapter {
  public readonly keys = new Set<string>();

  public override async put(...args: Parameters<InMemoryStorageAdapter["put"]>): Promise<void> {
    await super.put(...args);
    this.keys.add(args[0]);
  }

  public override async delete(key: string): Promise<void> {
    await super.delete(key);
    this.keys.delete(key);
  }
}

type World = {
  readonly service: MessageLayer;
  /** Two servers on one database. Calls of a round alternate between them. */
  readonly servers: readonly [MessageLayer, MessageLayer];
  readonly storage: ListedStorage;
  readonly admin: Principal;
  readonly bot: Principal;
  readonly channels: readonly [string, string, string];
  readonly seeds: readonly string[];
  readonly artifacts: readonly string[];
  readonly grantLabels: Map<string, string>;
  readonly messageLabels: Map<string, string>;
  readonly published: readonly DomainEvent[];
};

const messageIdOf = (result: Awaited<ReturnType<MessageLayer["appendMessage"]>>): string => {
  if (!("messageId" in result)) {
    throw new Error("the seed message was denied");
  }

  return result.messageId;
};

const createWorld = async (
  servers: World["servers"],
  storage: ListedStorage,
  published: readonly DomainEvent[],
): Promise<World> => {
  const [service] = servers;
  const orgId = await service.createOrg("Serial");
  const adminId = await service.createActor(orgId, "human", "admin");
  const botId = await service.createActor(orgId, "agent", "bot");

  const admin: Principal = {
    actorId: adminId,
    orgId,
    scopes: ["channel:create", "channel:admin", "grant:create", "message:append", "thread:create"],
    provider: "oracle",
  };

  const bot: Principal = { actorId: botId, orgId, scopes: [], provider: "oracle" };

  const seedChannel = async (name: string, author: Principal) => {
    const channelId = await service.createChannel(admin, name, "public");

    const seed = messageIdOf(
      await service.appendMessage(author, {
        streamId: channelId,
        streamType: "channel",
        parts: [{ type: "text", payload: { text: "seed" } }],
        idempotencyKey: "seed",
      }),
    );

    const artifact = await service.registerArtifact(admin, {
      streamId: channelId,
      streamType: "channel",
      filename: "seed.txt",
      contentType: "text/plain",
      content: Buffer.from("seed"),
    });

    return { channelId, seed, artifactId: artifact.id };
  };

  const first = await seedChannel("c0", { ...bot, scopes: ["message:append"] });
  const second = await seedChannel("c1", admin);

  return {
    service,
    servers,
    storage,
    admin,
    bot,
    channels: [
      first.channelId,
      second.channelId,
      await service.createChannel(admin, "c2", "public"),
    ],
    seeds: [first.seed, second.seed],
    artifacts: [first.artifactId, second.artifactId],
    grantLabels: new Map(),
    messageLabels: new Map([first.seed, second.seed].map((id) => [id, "seed"])),
    published,
  };
};

const attach = async (world: World, what: Attachment, stream: StreamIndex): Promise<void> => {
  const { service, admin, bot } = world;
  const channelId = world.channels[stream];

  switch (what) {
    case "artifact": {
      await service.registerArtifact(admin, {
        streamId: channelId,
        streamType: "channel",
        filename: "note.txt",
        contentType: "text/plain",
        content: Buffer.from("note"),
      });
      break;
    }
    case "cursor": {
      await service.updateCursor(bot, channelId, 1, 1);
      break;
    }
    case "member": {
      await service.addChannelMember(admin, channelId, bot.actorId);
      break;
    }
    case "thread": {
      await service.createThread(admin, channelId, world.seeds[stream] ?? "", "public");
      break;
    }
  }
};

const run = async (world: World, op: WriteOp, label: string): Promise<string> => {
  const { service, admin, bot } = world;

  switch (op.kind) {
    case "append": {
      const result = await service.appendMessage(op.by === "admin" ? admin : bot, {
        streamId: world.channels[op.stream],
        streamType: "channel",
        parts: [{ type: "text", payload: { text: label } }],
        idempotencyKey: op.key,
        autoRequestOnDeny: op.autoRequest,
      });

      if (!("messageId" in result)) {
        return "requested";
      }

      if (!result.idempotent) {
        world.messageLabels.set(result.messageId, label);
      }

      return `${result.idempotent ? "replayed" : "appended"} ${result.streamSeq} ${result.messageId}`;
    }

    case "grant": {
      const grantId = await service.createGrant(
        admin,
        bot.actorId,
        "channel",
        op.stream === null ? null : world.channels[op.stream],
        op.capability,
        null,
        {},
        op.maxUses,
      );

      world.grantLabels.set(grantId, label);

      return "done";
    }

    case "revokeAll": {
      const { revokedGrantIds } = await service.revokeAllGrantsForActor(admin, bot.actorId);

      // A grant made in the same round can be listed here before `createGrant` returns its id.
      return ["revoked", ...revokedGrantIds].join(" ");
    }

    case "redactSeed": {
      await service.redactMessage(bot, world.seeds[op.stream] ?? "");

      return "done";
    }
    case "editSeed": {
      await service.editMessage(op.by === "admin" ? admin : bot, world.seeds[op.stream] ?? "", [
        { type: "text", payload: { text: label } },
      ]);

      return "done";
    }
    case "register": {
      await service.registerCommand(bot, {
        name: "deploy",
        channelId: op.stream === null ? null : world.channels[op.stream],
      });

      return "done";
    }
    case "attach": {
      await attach(world, op.what, op.stream);

      return "done";
    }
    case "deleteArtifact": {
      await service.deleteArtifact(admin, world.artifacts[op.stream] ?? "");

      return "done";
    }
    case "deleteChannel": {
      await service.deleteChannel(admin, world.channels[op.stream]);

      return "done";
    }
  }
};

const refusal = (error: unknown): string => {
  if (error instanceof PermissionError) {
    return "denied";
  }

  if (error instanceof NotFoundError) {
    return "missing";
  }

  if (error instanceof ValidationError && error.message.includes("already registered")) {
    return "duplicate";
  }

  if (error instanceof ValidationError && error.message.includes("can't be edited")) {
    return "refused";
  }

  return `failed: ${String(error)}`;
};

const runRound = async (
  world: World,
  round: number,
  ops: readonly WriteOp[],
): Promise<string[]> => {
  const raw = await Promise.all(
    ops.map(async (op, position) => {
      try {
        const service = world.servers[position % 2 === 0 ? 0 : 1];

        return await run({ ...world, service }, op, opLabel(round, position));
      } catch (error) {
        return refusal(error);
      }
    }),
  );

  // A label is known once the call that made the row has returned, so ids are named afterwards.
  return raw.map((outcome) => {
    const [verb = "", ...words] = outcome.split(" ");

    if (verb === "revoked") {
      return [verb, ...words.map((id) => world.grantLabels.get(id) ?? id).toSorted()].join(" ");
    }

    return verb === "appended" || verb === "replayed"
      ? [verb, ...words.map((word) => world.messageLabels.get(word) ?? word)].join(" ")
      : outcome;
  });
};

const PayloadSchema = Schema.fromJsonString(Schema.Struct({ text: Schema.String }));
const decodePayload = Schema.decodeUnknownSync(PayloadSchema);
const textOf = (parts: unknown): string => decodePayload(parts).text;

const unevenEvents = (published: readonly DomainEvent[], audit: readonly AuditRow[]): string[] => {
  const sent = published.map(({ type, payload }) => `${type} ${stableJson(payload)}`);
  const kept = audit.map(({ eventType, payload }) => `${eventType} ${stableJson(payload)}`);

  return [...new Set([...sent, ...kept])]
    .map((event) => ({
      type: event.split(" ", 1).join(),
      sent: sent.filter((other) => other === event).length,
      kept: kept.filter((other) => other === event).length,
    }))
    .flatMap((event) =>
      event.sent === event.kept ? [] : [`${event.type} ${event.sent}/${event.kept}`],
    )
    .toSorted();
};

const readSettled = async (world: World): Promise<SettledView> => {
  const { db } = world.service;

  const count = async (sql: string, params: readonly string[]): Promise<number> => {
    const { rows } = await db.query(`SELECT COUNT(*)::int AS n ${sql}`, params);

    return Number(rows.at(0)?.n ?? 0);
  };

  const audit = await world.service.auditRows(world.admin.orgId);

  const openRequests = async (resourceId: string, action: string): Promise<number> =>
    count("FROM permission_requests WHERE resource_id=? AND action=? AND status='open'", [
      resourceId,
      action,
    ]);

  const audited = (eventType: string, field: string, id: string): number =>
    audit.filter((row) => row.eventType === eventType && row.payload[field] === id).length;

  const streams = await Promise.all(
    ([0, 1, 2] as const).map(async (index) => {
      const channelId = world.channels[index];

      const { rows } = await db.query(
        `SELECT id, stream_seq, actor_id, idempotency_key, redacted,
                (SELECT string_agg(payload_json, ' ' ORDER BY part_index) FROM message_parts WHERE message_id=messages.id) AS parts
           FROM messages WHERE stream_id=? ORDER BY stream_seq`,
        [channelId],
      );

      const history = await db.query(
        `SELECT event_type, stream_seq FROM events
          WHERE stream_id=? AND event_type LIKE 'message.%' ORDER BY stream_seq`,
        [channelId],
      );

      return {
        exists: (await count("FROM channels WHERE id=?", [channelId])) === 1,
        messages: rows.map(
          (row) =>
            `${row.stream_seq} ${row.actor_id === world.bot.actorId ? "bot" : "admin"}/${row.idempotency_key} ${world.messageLabels.get(String(row.id)) ?? "unreported"}: ${row.redacted === 1 ? "redacted" : textOf(row.parts)}`,
        ),
        cursors: await count("FROM cursors WHERE stream_id=?", [channelId]),
        members: await count("FROM memberships WHERE channel_id=? AND actor_id=?", [
          channelId,
          world.bot.actorId,
        ]),
        threads: await count("FROM threads WHERE channel_id=?", [channelId]),
        artifacts: await count("FROM artifacts WHERE stream_id=?", [channelId]),
        pendingCommands: await count(
          "FROM registered_commands WHERE channel_id=? AND status='pending'",
          [channelId],
        ),
        commandRequests: await openRequests(channelId, "command:register"),
        appendRequests: await openRequests(channelId, "message:append"),
        auditedAppendRequests: audited("permission_request.created", "resourceId", channelId),
        history: history.rows.map(
          (row) => `${String(row.event_type).replace("message.", "")} ${row.stream_seq}`,
        ),
        auditedAppends: audit.flatMap((row) =>
          row.eventType === "message.appended" && row.payload.streamId === channelId
            ? [Number(row.payload.streamSeq)]
            : [],
        ),
        // Only seed messages are edited. Each was appended at position 1.
        auditedEdits: audit.filter(({ eventType, payload }) =>
          eventType === "message.edited" && payload.messageId === world.seeds[index] &&
          payload.orgId === world.admin.orgId && payload.streamId === channelId &&
          payload.streamSeq === 1,
        ).length,
        auditedRedactions: audited("message.redacted", "messageId", world.seeds[index] ?? ""),
        auditedArtifactDeletions: audited(
          "artifact.deleted",
          "artifactId",
          world.artifacts[index] ?? "",
        ),
        auditedDeletions: audited("audit.logged", "channelId", channelId),
      };
    }),
  );

  const grantRows = await db.query("SELECT id, uses_count, active FROM grants WHERE org_id=?", [
    world.admin.orgId,
  ]);

  const grants = [...world.grantLabels].map(([grantId, label]) => {
    const row = grantRows.rows.find((candidate) => candidate.id === grantId);

    return grantLine({
      label,
      present: row !== undefined,
      uses: Number(row?.uses_count ?? 0),
      active: row?.active === 1,
      revocations: audited("grant.revoked", "grantId", grantId),
    });
  });

  const artifactRows = await db.query("SELECT storage_key FROM artifacts WHERE org_id=?", [
    world.admin.orgId,
  ]);

  const named = new Set(artifactRows.rows.map((row) => String(row.storage_key)));
  const { keys } = world.storage;

  return {
    streams,
    grants: grants.toSorted(),
    pendingOrgCommands: await count(
      "FROM registered_commands WHERE org_id=? AND channel_id IS NULL AND status='pending'",
      [world.admin.orgId],
    ),
    orgCommandRequests: await openRequests(world.admin.orgId, "command:register"),
    unevenlyPublished: unevenEvents(world.published, audit),
    unmatchedBlobs: [...named].filter((key) => !keys.has(key)).length +
      [...keys].filter((key) => !named.has(key)).length,
    auditChainValid: (await world.service.verifyAuditChain(world.admin.orgId)).valid,
  };
};

export const SETUP = "setup";

/**
 * Runs each history in a new org of one shared database. The setup uses the owned writes too, so
 * its failure is an observation: a broken append breaks the law, it doesn't break the driver.
 */
export const driveSerialWrites =
  (openDatabase: () => Promise<SqlDatabase>) =>
  async (
    history: WriteHistory,
    observe: (checkpoint: string, value: unknown) => void,
  ): Promise<void> => {
    const bus = new InProcessEventBus();
    const published: DomainEvent[] = [];
    const db = await openDatabase();
    const storage = new ListedStorage();
    const options = { bus, storage };
    const servers = [new MessageLayer(db, options), new MessageLayer(db, options)] as const;
    let world: World;

    bus.subscribe((event) => {
      published.push(event);
    });

    try {
      world = await createWorld(servers, storage, published);
      observe(SETUP, "ready");
    } catch (error) {
      observe(SETUP, refusal(error));

      return;
    }

    for (const [round, ops] of history.rounds.entries()) {
      observe(outcomesAt(round), await runRound(world, round, ops));
      observe(settledAt(round), await readSettled(world));
    }
  };

// ---------------------------------------------------------------------------
// Constructed histories
// ---------------------------------------------------------------------------

const append = (
  by: Author,
  stream: AppendStream,
  key: "k0" | "k1",
  autoRequest = false,
): WriteOp => ({ kind: "append", by, stream, key, autoRequest });

const grant = (
  maxUses: 1 | 2 | null,
  stream: StreamIndex | null = null,
  capability: "message:append" | "message:redact" = "message:append",
): WriteOp => ({ kind: "grant", capability, stream, maxUses });

const twice = (op: WriteOp): readonly WriteOp[] => [op, op];

// Every ordered pair on one channel with a single remaining use. Retrying k0 afterwards
// distinguishes a consumed grant from a delivered message and from a deleted stream.
const writes = [
  append("bot", 0, "k0"),
  append("bot", 0, "k1", true),
  { kind: "revokeAll" },
  { kind: "editSeed", stream: 0, by: "bot" },
  { kind: "redactSeed", stream: 0 },
  { kind: "deleteChannel", stream: 0 },
] satisfies WriteOp[];

const describeWrite = (op: WriteOp): string => op.kind === "append" ? op.key : op.kind;

export const writePairs = writes.flatMap((left) =>
  writes.map((right) => ({
    name: `one use: ${describeWrite(left)} and ${describeWrite(right)} then retry k0`,
    history: {
      rounds: [[grant(1, 0)], [left, right], [append("bot", 0, "k0")]],
    } satisfies WriteHistory,
  })),
);

export const constructedHistories = [
  {
    name: "a delayed retry shares its key with another author and another stream",
    enters: ["a late retry overlaps a fresh append"],
    build: (): WriteHistory => ({
      rounds: [
        [grant(2)],
        [append("bot", 0, "k0")],
        [append("bot", 0, "k0"), append("admin", 0, "k0"), append("bot", 1, "k0")],
        [append("bot", 1, "k0"), append("bot", 0, "k1"), append("bot", 0, "k0", true)],
      ],
    }),
  },
  {
    name: "four appends contend for one use across two channels",
    enters: ["last use contended"],
    build: (): WriteHistory => ({
      rounds: [
        [grant(1)],
        [
          append("bot", 0, "k0"),
          append("bot", 1, "k0"),
          append("bot", 0, "k1", true),
          append("bot", 1, "k1"),
        ],
      ],
    }),
  },
  {
    name: "a retry overlaps the append that spends the last use",
    enters: ["retry overlaps the original"],
    build: (): WriteHistory => ({
      rounds: [
        [grant(1)],
        [
          append("bot", 0, "k0"),
          append("bot", 0, "k0"),
          append("bot", 0, "k0", true),
          append("admin", 0, "k0"),
        ],
      ],
    }),
  },
  {
    name: "every write to a channel overlaps its deletion",
    enters: ["write overlaps the channel's deletion"],
    build: (): WriteHistory => ({
      rounds: [
        [
          { kind: "deleteChannel", stream: 0 },
          append("admin", 0, "k0"),
          { kind: "attach", what: "cursor", stream: 0 },
          { kind: "attach", what: "thread", stream: 0 },
        ],
        [
          { kind: "deleteChannel", stream: 1 },
          { kind: "attach", what: "artifact", stream: 1 },
          { kind: "attach", what: "member", stream: 1 },
          { kind: "redactSeed", stream: 1 },
        ],
      ],
    }),
  },
  {
    name: "refused appends ask for approval while their channel is deleted",
    enters: ["request for approval overlaps the channel's deletion"],
    build: (): WriteHistory => ({
      rounds: [
        [append("bot", 1, "k0", true)],
        [
          append("bot", 1, "k0", true),
          { kind: "deleteChannel", stream: 1 },
          append("bot", 1, "k1", true),
        ],
      ],
    }),
  },
  {
    name: "four first appends to an empty stream",
    enters: ["first appends to a stream overlap"],
    build: (): WriteHistory => ({
      rounds: [
        [grant(null)],
        [
          append("bot", 2, "k0"),
          append("admin", 2, "k0"),
          append("bot", 2, "k0"),
          append("bot", 2, "k1"),
        ],
      ],
    }),
  },
  {
    name: "an edit overlaps the redaction of its message and an append",
    enters: ["edit overlaps the message's redaction"],
    build: (): WriteHistory => ({
      rounds: [
        [grant(1)],
        [
          { kind: "editSeed", by: "bot", stream: 0 },
          { kind: "redactSeed", stream: 0 },
          append("bot", 0, "k0"),
          append("admin", 0, "k0"),
        ],
        [
          { kind: "editSeed", by: "admin", stream: 1 },
          { kind: "editSeed", by: "admin", stream: 1 },
          { kind: "editSeed", by: "bot", stream: 1 },
          append("admin", 1, "k0"),
        ],
      ],
    }),
  },
  {
    name: "each one-time write runs twice at once",
    enters: [
      "message redacted twice at once",
      "artifact deleted twice at once",
      "actor revoked twice at once",
      "command registered twice at once",
      "channel deleted twice at once",
    ],
    build: (): WriteHistory => ({
      rounds: [
        [grant(1, 1, "message:redact"), grant(null)],
        [
          ...twice({ kind: "redactSeed", stream: 0 }),
          ...twice({ kind: "redactSeed", stream: 1 }),
        ],
        [...twice({ kind: "deleteArtifact", stream: 0 }), ...twice({ kind: "revokeAll" })],
        [
          ...twice({ kind: "register", stream: null }),
          ...twice({ kind: "deleteChannel", stream: 0 }),
        ],
      ],
    }),
  },
];

export const declaredStates = constructedHistories.flatMap((history) => history.enters);
