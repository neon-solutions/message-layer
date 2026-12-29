import { array, constant, constantFrom, oneof, record } from "fast-check";
import type { Arbitrary } from "fast-check";
import { differs, oracleProperty, pass } from "@tanstack/oracles";
import type { Observation } from "@tanstack/oracles";
import { Result, Schema } from "effect";
import { afterAll } from "vitest";
import { createServiceHarness } from "../helpers/harness.js";
import { PermissionError, ValidationError } from "../../src/index.js";
import type { DomainEvent, JsonObject, MessageLayer, Principal } from "../../src/index.js";

type AuthStep =
  | {
      kind: "grant";
      grantee: "agentA" | "agentB";
      maxUses: number | null;
      expiryOffsetSec: number | null;
      tzFormat: "Z" | "+02:00";
    }
  | { kind: "append"; key: string }
  | { kind: "checkGrant" }
  | { kind: "decide"; approve: boolean; maxUses: number | null; expiry: "past" | "future" | "none" }
  | { kind: "revokeAll" }
  | { kind: "openAndConcurrentResolve" };

type AuthHistory = {
  steps: readonly AuthStep[];
};

const DecisionSchema = Schema.Struct({
  step: Schema.Finite,
  kind: Schema.Literal("decide"),
  initial: Schema.String,
  invalidLimit: Schema.String,
  afterInvalid: Schema.String,
  result: Schema.String,
  secondDecision: Schema.String,
  stored: Schema.String,
  linked: Schema.Boolean,
  effective: Schema.Boolean,
  events: Schema.Array(Schema.String),
});

type AuthStepObs =
  | typeof DecisionSchema.Type
  | { step: number; kind: "grant"; outcome: "ok" | "denied" }
  | { step: number; kind: "append"; outcome: "ok" | "idempotent" | "denied"; seq?: number }
  | { step: number; kind: "checkGrant"; hasGrant: boolean }
  | { step: number; kind: "revokeAll"; count: number }
  | { step: number; kind: "openAndConcurrentResolve"; successes: number; grantsCreated: number };

const AuthStepObsArraySchema = Schema.Array(
  Schema.Union([
    DecisionSchema,
    Schema.Struct({ step: Schema.Finite, kind: Schema.Literal("grant"), outcome: Schema.Literals(["ok", "denied"]) }),
    Schema.Struct({
      step: Schema.Finite,
      kind: Schema.Literal("append"),
      outcome: Schema.Literals(["ok", "idempotent", "denied"]),
      seq: Schema.optional(Schema.Finite),
    }),
    Schema.Struct({ step: Schema.Finite, kind: Schema.Literal("checkGrant"), hasGrant: Schema.Boolean }),
    Schema.Struct({ step: Schema.Finite, kind: Schema.Literal("revokeAll"), count: Schema.Finite }),
    Schema.Struct({
      step: Schema.Finite,
      kind: Schema.Literal("openAndConcurrentResolve"),
      successes: Schema.Finite,
      grantsCreated: Schema.Finite,
    }),
  ]),
);

const authStepArb: Arbitrary<AuthStep> = oneof(
  {
    weight: 2,
    arbitrary: record({
      kind: constant("decide" as const),
      approve: constantFrom(true, false),
      maxUses: constantFrom(null, 1, 2),
      expiry: constantFrom("past" as const, "future" as const, "none" as const),
    }),
  },
  {
    weight: 3,
    arbitrary: record({
      kind: constant("grant" as const),
      grantee: constantFrom("agentA" as const, "agentB" as const),
      maxUses: constantFrom(null, 1, 2),
      expiryOffsetSec: constantFrom(null, -60, 3600),
      tzFormat: constantFrom("Z" as const, "+02:00" as const),
    }),
  },
  {
    weight: 4,
    arbitrary: record({
      kind: constant("append" as const),
      key: constantFrom("k1", "k2"),
    }),
  },
  { weight: 2, arbitrary: record({ kind: constant("checkGrant" as const) }) },
  { weight: 1, arbitrary: record({ kind: constant("revokeAll" as const) }) },
  { weight: 1, arbitrary: record({ kind: constant("openAndConcurrentResolve" as const) }) },
);

const authHistoryArb: Arbitrary<AuthHistory> = record({
  steps: array(authStepArb, { minLength: 1, maxLength: 10 }),
});

type ModelGrant = {
  active: boolean;
  maxUses: number | null;
  usesCount: number;
  expired: boolean;
};

const isUsable = (grant: ModelGrant): boolean => {
  if (!grant.active) {
    return false;
  }

  if (grant.expired) {
    return false;
  }

  if (grant.maxUses !== null && grant.usesCount >= grant.maxUses) {
    return false;
  }

  return true;
};

const modelDecision = (
  grants: ModelGrant[],
  step: Extract<AuthStep, { kind: "decide" }>,
  index: number,
): AuthStepObs => {
  const status = step.approve ? "approved" : "denied";

  if (step.approve) {
    grants.push({ active: true, maxUses: step.maxUses, usesCount: 0, expired: step.expiry === "past" });
  }

  return {
    step: index,
    kind: "decide",
    initial: "open",
    invalidLimit: "validation",
    afterInvalid: "open",
    result: status,
    secondDecision: "validation",
    stored: status,
    linked: true,
    effective: step.approve && step.expiry !== "past",
    events: step.approve
      ? ["permission_request.created", "grant.created", "permission_request.resolved"]
      : ["permission_request.created", "permission_request.resolved"],
  };
};

const runAuthModel = (plan: AuthHistory): readonly AuthStepObs[] => {
  const grants: ModelGrant[] = [];
  const appendedKeys = new Map<string, number>();
  let nextSeq = 0;
  const out: AuthStepObs[] = [];

  for (let i = 0; i < plan.steps.length; i += 1) {
    const step = plan.steps.at(i);

    if (step === undefined) {
      continue;
    }

    switch (step.kind) {
      case "grant": {
        if (step.grantee === "agentB") {
          out.push({ step: i, kind: "grant", outcome: "denied" });
        } else {
          grants.push({
            active: true,
            maxUses: step.maxUses,
            usesCount: 0,
            expired: step.expiryOffsetSec !== null && step.expiryOffsetSec <= 0,
          });
          out.push({ step: i, kind: "grant", outcome: "ok" });
        }

        break;
      }

      case "append": {
        const existingSeq = appendedKeys.get(step.key);

        if (existingSeq !== undefined) {
          out.push({ step: i, kind: "append", outcome: "idempotent", seq: existingSeq });
          break;
        }

        const live = grants.find((grant) => isUsable(grant));

        if (live === undefined) {
          out.push({ step: i, kind: "append", outcome: "denied" });
          break;
        }

        live.usesCount += 1;

        if (live.maxUses !== null && live.usesCount >= live.maxUses) {
          live.active = false;
        }

        nextSeq += 1;
        appendedKeys.set(step.key, nextSeq);
        out.push({ step: i, kind: "append", outcome: "ok", seq: nextSeq });
        break;
      }

      case "checkGrant": {
        out.push({ step: i, kind: "checkGrant", hasGrant: grants.some((grant) => isUsable(grant)) });
        break;
      }

      case "revokeAll": {
        let count = 0;

        for (const g of grants) {
          if (g.active) {
            g.active = false;
            count += 1;
          }
        }

        out.push({ step: i, kind: "revokeAll", count });
        break;
      }

      case "decide": {
        out.push(modelDecision(grants, step, i));
        break;
      }

      case "openAndConcurrentResolve": {
        grants.push({ active: true, maxUses: 1, usesCount: 0, expired: false });
        out.push({ step: i, kind: "openAndConcurrentResolve", successes: 1, grantsCreated: 1 });
        break;
      }
    }
  }

  return out;
};

const formatExpiry = (offsetSec: number, tzFormat: "Z" | "+02:00"): string => {
  const targetMs = Date.now() + offsetSec * 1000;

  if (tzFormat === "Z") {
    return new Date(targetMs).toISOString();
  }

  // Format the exact same instant with a +02:00 offset so lexical UTC string comparison diverges.
  return new Date(targetMs + 2 * 60 * 60 * 1000).toISOString().replace("Z", "+02:00");
};

type AuthDriverContext = {
  service: MessageLayer;
  orgA: string;
  adminA: Principal;
  agentA: Principal;
  agentAId: string;
  agentBId: string;
  channelId: string;
  markReach: (state: string) => void;
  singleUseSpent: boolean;
};

const executeGrantStep = async (
  ctx: AuthDriverContext,
  step: Extract<AuthStep, { kind: "grant" }>,
  stepIndex: number,
): Promise<AuthStepObs> => {
  const targetActorId = step.grantee === "agentA" ? ctx.agentAId : ctx.agentBId;

  if (step.grantee === "agentB") {
    ctx.markReach("cross-org-grantee");
  }

  if (step.expiryOffsetSec !== null && step.expiryOffsetSec < 0 && step.tzFormat === "+02:00") {
    ctx.markReach("timezone-offset-expiry");
  }

  try {
    await ctx.service.createGrant(
      ctx.adminA,
      targetActorId,
      "channel",
      ctx.channelId,
      "message:append",
      step.expiryOffsetSec === null ? null : formatExpiry(step.expiryOffsetSec, step.tzFormat),
      {},
      step.maxUses,
    );

    return { step: stepIndex, kind: "grant", outcome: "ok" };
  } catch (error) {
    if (error instanceof PermissionError) {
      return { step: stepIndex, kind: "grant", outcome: "denied" };
    }

    throw error;
  }
};

const executeAppendStep = async (
  ctx: AuthDriverContext,
  step: Extract<AuthStep, { kind: "append" }>,
  stepIndex: number,
): Promise<AuthStepObs> => {
  try {
    const res = await ctx.service.appendMessage(ctx.agentA, {
      streamId: ctx.channelId,
      streamType: "channel",
      parts: [{ type: "text", payload: { text: `msg-${step.key}` } }],
      idempotencyKey: step.key,
    });

    if (!("streamSeq" in res)) {
      return { step: stepIndex, kind: "append", outcome: "denied" };
    }

    if (res.idempotent && ctx.singleUseSpent) {
      ctx.markReach("idempotent-replay-after-single-use-grant");
    }

    if (!res.idempotent) {
      ctx.singleUseSpent = true;
    }

    return {
      step: stepIndex,
      kind: "append",
      outcome: res.idempotent ? "idempotent" : "ok",
      seq: res.streamSeq,
    };
  } catch (error) {
    if (error instanceof PermissionError) {
      return { step: stepIndex, kind: "append", outcome: "denied" };
    }

    throw error;
  }
};

const executeConcurrentResolveStep = async (
  ctx: AuthDriverContext,
  stepIndex: number,
): Promise<AuthStepObs> => {
  ctx.markReach("concurrent-permission-resolution");

  const beforeRows = await ctx.service.db.query(
    "SELECT COUNT(*)::text AS cnt FROM grants WHERE org_id=?",
    [ctx.orgA],
  );

  const requestId = await ctx.service.createPermissionRequest(
    ctx.agentA,
    "message:append",
    "channel",
    ctx.channelId,
  );

  const results = await Promise.allSettled([
    ctx.service.resolvePermissionRequest(ctx.adminA, requestId, true, { maxUses: 1 }),
    ctx.service.resolvePermissionRequest(ctx.adminA, requestId, true, { maxUses: 1 }),
  ]);

  const successes = results.filter((r) => r.status === "fulfilled").length;

  const afterRows = await ctx.service.db.query(
    "SELECT COUNT(*)::text AS cnt FROM grants WHERE org_id=?",
    [ctx.orgA],
  );

  const beforeCount = Number(beforeRows.rows.at(0)?.cnt ?? 0);
  const afterCount = Number(afterRows.rows.at(0)?.cnt ?? 0);

  return {
    step: stepIndex,
    kind: "openAndConcurrentResolve",
    successes,
    grantsCreated: afterCount - beforeCount,
  };
};

const approvalTimes = {
  past: { input: "2000-01-01T01:00:00+02:00", utc: "1999-12-31T23:00:00.000Z" },
  future: { input: "2099-01-01T23:00:00-02:00", utc: "2099-01-02T01:00:00.000Z" },
  none: { input: null, utc: null },
};

const attemptDecision = async (resolve: () => Promise<{ status: string }>): Promise<string> => {
  try {
    const result = await resolve();

    return result.status;
  } catch (error) {
    if (error instanceof ValidationError) {
      return "validation";
    }

    throw error;
  }
};

const includesFields = (
  actual: JsonObject | undefined,
  fields: Readonly<Record<string, string | number | null>>,
): boolean => actual !== undefined && Object.entries(fields).every(([key, value]) => actual[key] === value);

const executeDecision = async (
  ctx: AuthDriverContext,
  step: Extract<AuthStep, { kind: "decide" }>,
  index: number,
): Promise<AuthStepObs> => {
  const { service, adminA, agentA, channelId } = ctx;
  const events: DomainEvent[] = [];

  const stop = service.bus.subscribe((event) => {
    events.push(event);
  }, { orgId: ctx.orgA });

  try {
    const requestId = await service.createPermissionRequest(
      agentA, "message:append", "channel", channelId, { purpose: index },
    );

    const readStatus = async () => {
      const request = await service.getPermissionRequest(agentA, requestId);
      const open = await service.listOpenPermissionRequests(adminA, agentA.actorId);

      if (request === null || request.context.purpose !== index) {
        return "missing request or context";
      }

      if (request.status === "open") {
        return open.length === 1 && open[0]?.requestId === requestId && request.grantId === null &&
          request.resolvedAt === null ? "open" : "inconsistent open request";
      }

      return open.length === 0 && request.resolvedAt !== null ? request.status : "inconsistent resolution";
    };

    const initial = await readStatus();

    const invalidLimit = await attemptDecision(async () =>
      service.resolvePermissionRequest(adminA, requestId, true, { maxUses: 0 }),
    );

    const afterInvalid = await readStatus();
    const time = approvalTimes[step.expiry];

    const result = await service.resolvePermissionRequest(adminA, requestId, step.approve, {
      expiresAt: time.input,
      maxUses: step.maxUses,
    });

    const secondDecision = await attemptDecision(async () =>
      service.resolvePermissionRequest(adminA, requestId, !step.approve),
    );

    const stored = await readStatus();
    const request = await service.getPermissionRequest(agentA, requestId);
    const effective = await service.listActorEffectiveGrants(adminA, agentA.actorId);

    const issued = effective.find(({ grantId }) => grantId === result.grantId);

    const created = events.find(({ type }) => type === "permission_request.created")?.payload;
    const grant = events.find(({ type }) => type === "grant.created")?.payload;
    const resolved = events.find(({ type }) => type === "permission_request.resolved")?.payload;

    const limits = { expiresAt: time.utc, maxUses: step.maxUses };
    const resource = { actorId: agentA.actorId, resourceType: "channel", resourceId: channelId };
    const issuedGrant = { ...limits, ...resource, capability: "message:append", grantId: result.grantId };

    const linked = request?.grantId === result.grantId &&
      includesFields(created, { ...resource, requestId, action: "message:append" }) &&
      includesFields(resolved, {
        ...limits, requestId, resolverActorId: adminA.actorId, status: result.status, grantId: result.grantId,
      });

    const matchesGrant = step.approve
      ? result.grantId !== null && includesFields(grant, issuedGrant)
      : result.grantId === null && grant === undefined;

    const matchesListing = issued === undefined || includesFields(issued, {
      ...issuedGrant, usesCount: 0, remainingUses: step.maxUses,
    });

    ctx.markReach(step.approve ? "request-approved" : "request-denied");

    return {
      step: index,
      kind: "decide",
      initial,
      invalidLimit,
      afterInvalid,
      result: result.status,
      secondDecision,
      stored,
      linked: linked && matchesGrant && matchesListing,
      effective: issued !== undefined,
      events: events.map(({ type }) => type),
    };
  } finally {
    stop();
  }
};

const executeAuthStep = async (
  ctx: AuthDriverContext,
  step: AuthStep,
  stepIndex: number,
): Promise<AuthStepObs> => {
  switch (step.kind) {
    case "decide": {
      return executeDecision(ctx, step, stepIndex);
    }

    case "grant": {
      return executeGrantStep(ctx, step, stepIndex);
    }

    case "append": {
      return executeAppendStep(ctx, step, stepIndex);
    }

    case "checkGrant": {
      const hasGrant = await ctx.service.checkGrant(ctx.orgA, ctx.agentAId, "message:append");

      if (!hasGrant && ctx.singleUseSpent) {
        ctx.markReach("check-grant-after-exhaustion");
      }

      return { step: stepIndex, kind: "checkGrant", hasGrant };
    }

    case "revokeAll": {
      const res = await ctx.service.revokeAllGrantsForActor(ctx.adminA, ctx.agentAId, "oracle");

      return { step: stepIndex, kind: "revokeAll", count: res.revokedGrantIds.length };
    }

    case "openAndConcurrentResolve": {
      return executeConcurrentResolveStep(ctx, stepIndex);
    }
  }
};

const corruptAuthOutcomes = (trace: readonly Observation[]): Observation[] =>
  trace.map((obs) => {
    if (obs.checkpoint !== "outcomes") {
      return obs;
    }

    const parsed = Schema.decodeUnknownResult(AuthStepObsArraySchema)(obs.value);

    if (Result.isFailure(parsed)) {
      return obs;
    }

    const updated = parsed.success.map((row) =>
      row.kind === "checkGrant"
        ? { step: row.step, kind: row.kind, hasGrant: true }
        : row,
    );

    return { ...obs, value: updated };
  });

// A fresh pair of orgs isolates each history on the same PGlite instance.
let harness: ReturnType<typeof createServiceHarness> | undefined = undefined;

afterAll(async () => {
  const world = await harness;

  await world?.service.dispose();
  await world?.close();
});

oracleProperty({
  id: "ml-grants-and-permissions",
  law: {
    statement:
      "For every grant, message append, idempotent retry, checkGrant, revokeAll, and concurrent permission resolution sequence: cross-org grantees are rejected; expiresAt honors timezone offsets; idempotent retries succeed without consuming a grant even after a maxUses=1 grant is exhausted; checkGrant returns false once exhausted; invalid limits leave the request open, only approval emits a linked grant, and concurrent permission request resolution succeeds at most once and mints at most one grant.",
    authority: "docs/spec/authorization.md, docs/spec/errors.md",
    limits: "In-process PGlite driver; covers core grant lifecycle, expiry, exhaustion, idempotency, and concurrent resolution.",
  },
  owns: ["src/service.ts"],
  histories: {
    arbitrary: authHistoryArb,
    runs: 12,
    fixedSeeds: [42, 99],
    states: [
      "idempotent-replay-after-single-use-grant",
      "check-grant-after-exhaustion",
      "timezone-offset-expiry",
      "cross-org-grantee",
      "concurrent-permission-resolution",
      "request-approved",
      "request-denied",
    ],
    constructed: [
      {
        name: "a denied request stays closed and a new approval pays for two messages",
        enters: ["request-approved", "request-denied"],
        build: () => ({
          steps: [
            { kind: "decide", approve: false, maxUses: null, expiry: "none" },
            { kind: "append", key: "k1" },
            { kind: "decide", approve: true, maxUses: 2, expiry: "future" },
            { kind: "append", key: "k1" },
            { kind: "append", key: "k1" },
            { kind: "checkGrant" },
            { kind: "append", key: "k2" },
            { kind: "checkGrant" },
          ],
        }),
      },
      {
        name: "an expired approval stays recorded through bulk revocation",
        enters: ["request-approved"],
        build: () => ({
          steps: [
            { kind: "decide", approve: true, maxUses: 1, expiry: "past" },
            { kind: "checkGrant" },
            { kind: "append", key: "k1" },
            { kind: "decide", approve: true, maxUses: null, expiry: "none" },
            { kind: "append", key: "k1" },
            { kind: "revokeAll" },
            { kind: "revokeAll" },
            { kind: "append", key: "k2" },
          ],
        }),
      },
      {
        name: "idempotent replay succeeds after single-use grant is exhausted",
        enters: ["idempotent-replay-after-single-use-grant", "check-grant-after-exhaustion"],
        build: () => ({
          steps: [
            { kind: "grant", grantee: "agentA", maxUses: 1, expiryOffsetSec: null, tzFormat: "Z" },
            { kind: "append", key: "k1" },
            { kind: "checkGrant" },
            { kind: "append", key: "k1" },
            { kind: "append", key: "k2" },
          ],
        }),
      },
      {
        name: "a retry after revocation leaves the replacement grant for a fresh key",
        enters: ["idempotent-replay-after-single-use-grant", "check-grant-after-exhaustion"],
        build: (): AuthHistory => ({
          steps: [
            { kind: "grant", grantee: "agentA", maxUses: 1, expiryOffsetSec: null, tzFormat: "Z" },
            { kind: "append", key: "k1" },
            { kind: "revokeAll" },
            { kind: "checkGrant" },
            { kind: "append", key: "k1" },
            { kind: "openAndConcurrentResolve" },
            { kind: "append", key: "k1" },
            { kind: "checkGrant" },
            { kind: "append", key: "k2" },
            { kind: "checkGrant" },
          ],
        }),
      },
      {
        name: "expired grant with +02:00 timezone offset is treated as expired",
        enters: ["timezone-offset-expiry"],
        build: () => ({
          steps: [
            { kind: "grant", grantee: "agentA", maxUses: null, expiryOffsetSec: -60, tzFormat: "+02:00" },
            { kind: "checkGrant" },
            { kind: "append", key: "k1" },
          ],
        }),
      },
      {
        name: "cross-org grantee is rejected",
        enters: ["cross-org-grantee"],
        build: () => ({
          steps: [{ kind: "grant", grantee: "agentB", maxUses: 1, expiryOffsetSec: null, tzFormat: "Z" }],
        }),
      },
      {
        name: "concurrent permission resolution mints exactly one grant",
        enters: ["concurrent-permission-resolution"],
        build: () => ({
          steps: [{ kind: "openAndConcurrentResolve" }],
        }),
      },
    ],
    bases: 1,
  },
  model: (plan) => runAuthModel(plan),
  driver: async (plan, observe) => {
    harness ??= createServiceHarness();

    const { service } = await harness;

    const orgA = await service.createOrg("OrgA");
    const orgB = await service.createOrg("OrgB");
    const adminAId = await service.createActor(orgA, "human", "adminA");
    const agentAId = await service.createActor(orgA, "agent", "agentA");
    const agentBId = await service.createActor(orgB, "agent", "agentB");

    const adminA: Principal = {
      actorId: adminAId,
      orgId: orgA,
      scopes: ["grant:create", "channel:create", "channel:admin", "message:append"],
      provider: "oracle",
    };

    const agentA: Principal = {
      actorId: agentAId,
      orgId: orgA,
      scopes: [],
      provider: "oracle",
    };

    const channelId = await service.createChannel(adminA, "work", "public");

    const ctx: AuthDriverContext = {
      service,
      orgA,
      adminA,
      agentA,
      agentAId,
      agentBId,
      channelId,
      markReach: (state) => {
        observe("reach", state);
      },
      singleUseSpent: false,
    };

    const observed: AuthStepObs[] = [];

    for (let i = 0; i < plan.steps.length; i += 1) {
      const step = plan.steps.at(i);

      if (step !== undefined) {
        observed.push(await executeAuthStep(ctx, step, i));
      }
    }

    observe("outcomes", observed);
  },
  check: (_plan, observations, expected) => {
    const actual = observations.find((o) => o.checkpoint === "outcomes")?.value;

    return differs("outcomes", "ml-grants-and-permissions", actual, expected) ?? pass;
  },
  calibrations: [
    {
      name: "rejects a grant event on denial",
      law: "ml-grants-and-permissions",
      history: { constructed: "a denied request stays closed and a new approval pays for two messages" },
      corrupt: (trace) => trace.map((obs) => {
        if (obs.checkpoint !== "outcomes") {
          return obs;
        }

        const steps = Schema.decodeUnknownResult(AuthStepObsArraySchema)(obs.value);

        if (Result.isFailure(steps)) {
          return obs;
        }

        const first = steps.success.at(0);

        if (first?.kind !== "decide") {
          return obs;
        }

        const denied = { ...first, events: [...first.events, "grant.created"] };

        return { ...obs, value: [denied, ...steps.success.slice(1)] };
      }),
    },
    {
      name: "rejects exhausted grant still reporting hasGrant=true",
      law: "ml-grants-and-permissions",
      history: { constructed: "idempotent replay succeeds after single-use grant is exhausted" },
      corrupt: corruptAuthOutcomes,
    },
  ],
});
