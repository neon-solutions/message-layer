import { Effect, Predicate, Schema } from "effect";
import type { RuntimeClockIdApi } from "./clock-id.js";
import type { DatabaseApi, SqlTransaction } from "./db.js";
import type { EventBusApi, EventEmitterApi } from "./events.js";
import type { GrantApi } from "./grants.js";
import type { PrivacyApi } from "./privacy.js";
import { PermissionRequestStatusSchema } from "./schemas.js";
import type { PermissionRequestStatus, Principal } from "./schemas.js";
import type { ApprovalOptions, DomainEvent, PermissionRequestContext } from "./types.js";
import { normalizeGrantLimits } from "./utils.js";

export const FullRequestRowSchema = Schema.Struct({
  id: Schema.String,
  actor_id: Schema.String,
  action: Schema.String,
  resource_type: Schema.String,
  resource_id: Schema.NullOr(Schema.String),
  status: PermissionRequestStatusSchema,
  request_context_json: Schema.String,
  created_at: Schema.String,
  resolved_at: Schema.NullOr(Schema.String),
  grant_id: Schema.NullOr(Schema.String),
});

export type RequestDeps = {
  readonly db: DatabaseApi;
  readonly clockId: RuntimeClockIdApi;
  readonly bus: EventBusApi;
  readonly emitter: EventEmitterApi;
  readonly privacy: PrivacyApi;
  readonly grants: GrantApi;
};

export type ResolvePermissionRequestResult = {
  readonly status: PermissionRequestStatus;
  readonly grantId: string | null;
  readonly commandId: string | null;
};

type ResolvedRequest = {
  readonly result: ResolvePermissionRequestResult;
  readonly events: readonly DomainEvent[];
};

/** Approves or denies a `command:register` request that `tx` has read as open. */
export const resolveCommandRegisterRequest = Effect.fn(
  "permission_requests.resolve_command_register",
)(function* (
  deps: RequestDeps,
  tx: SqlTransaction,
  input: {
    readonly principal: Principal;
    readonly requestId: string;
    readonly approve: boolean;
    readonly notes: string;
    readonly context: PermissionRequestContext;
  },
) {
  const status: PermissionRequestStatus = input.approve ? "approved" : "denied";
  const commandId = Predicate.isString(input.context.commandId) ? input.context.commandId : null;
  const now = yield* deps.clockId.nowIso;

  yield* tx.query(
    "UPDATE permission_requests SET status=?,resolution_notes=?,resolver_actor_id=?,resolved_at=? WHERE id=? AND org_id=?",
    [status, input.notes, input.principal.actorId, now, input.requestId, input.principal.orgId],
  );

  if (commandId !== null) {
    yield* tx.query("UPDATE registered_commands SET status=? WHERE id=?", [
      input.approve ? "active" : "disabled",
      commandId,
    ]);
  }

  const resolvedEvent = yield* deps.emitter.emit(tx, {
    orgId: input.principal.orgId,
    eventType: "permission_request.resolved",
    payload: {
      orgId: input.principal.orgId,
      requestId: input.requestId,
      status,
      grantId: null,
      commandId,
      resolverActorId: input.principal.actorId,
    },
  });

  const result: ResolvePermissionRequestResult = { status, grantId: null, commandId };

  if (!input.approve || commandId === null) {
    return { result, events: [resolvedEvent] } satisfies ResolvedRequest;
  }

  const registeredEvent = yield* deps.emitter.emit(tx, {
    orgId: input.principal.orgId,
    eventType: "command.registered",
    payload: {
      orgId: input.principal.orgId,
      commandId,
      requestId: input.requestId,
      name: input.context.name ?? null,
      channelId: input.context.channelId ?? null,
      ownerActorId: input.context.ownerActorId ?? null,
      resolverActorId: input.principal.actorId,
    },
  });

  return { result, events: [resolvedEvent, registeredEvent] } satisfies ResolvedRequest;
});

/** Approves or denies a request for a grant that `tx` has read as open. */
export const resolveStandardRequest = Effect.fn("permission_requests.resolve_standard")(function* (
  deps: RequestDeps,
  tx: SqlTransaction,
  input: {
    readonly principal: Principal;
    readonly requestId: string;
    readonly approve: boolean;
    readonly notes: string;
    readonly options: ApprovalOptions;
    readonly req: typeof FullRequestRowSchema.Type;
  },
) {
  const status: PermissionRequestStatus = input.approve ? "approved" : "denied";

  const limits = yield* normalizeGrantLimits({
    expiresAt: input.options.expiresAt ?? null,
    maxUses: input.options.maxUses ?? null,
  });

  const newGrantId = input.approve ? yield* deps.clockId.nextId : null;
  const now = yield* deps.clockId.nowIso;

  yield* tx.query(
    "UPDATE permission_requests SET status=?,resolution_notes=?,resolver_actor_id=?,grant_id=?,resolved_at=? WHERE id=? AND org_id=?",
    [
      status,
      input.notes,
      input.principal.actorId,
      newGrantId,
      now,
      input.requestId,
      input.principal.orgId,
    ],
  );

  const events: DomainEvent[] = [];

  if (newGrantId !== null) {
    const grantCreatedEvent = yield* deps.grants.insertGrantInTx(tx, {
      grantId: newGrantId,
      orgId: input.principal.orgId,
      actorId: input.req.actor_id,
      resourceType: input.req.resource_type,
      resourceId: input.req.resource_id,
      capability: input.req.action,
      expiresAt: limits.normalizedExpiresAt,
      constraints: {},
      maxUses: limits.maxUses,
      createdByActorId: input.principal.actorId,
      createdAt: now,
    });

    events.push(grantCreatedEvent);
  }

  const resolvedEvent = yield* deps.emitter.emit(tx, {
    orgId: input.principal.orgId,
    eventType: "permission_request.resolved",
    payload: {
      orgId: input.principal.orgId,
      requestId: input.requestId,
      status,
      grantId: newGrantId,
      commandId: null,
      expiresAt: limits.normalizedExpiresAt,
      maxUses: limits.maxUses,
      resolverActorId: input.principal.actorId,
    },
  });

  events.push(resolvedEvent);

  return {
    result: { status, grantId: newGrantId, commandId: null },
    events,
  } satisfies ResolvedRequest;
});
