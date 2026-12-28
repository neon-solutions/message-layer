import { Effect, Schema } from "effect";
import type { RuntimeClockIdApi } from "./clock-id.js";
import type { DatabaseApi, SqlTransaction } from "./db.js";
import { ValidationFailedError } from "./errors.js";
import type { EventBusApi, EventEmitterApi } from "./events.js";
import type { GrantApi } from "./grants.js";
import type { PrivacyApi } from "./privacy.js";
import { PermissionRequestStatusSchema, RegisteredCommandStatusSchema } from "./schemas.js";
import type { PermissionRequestStatus, Principal } from "./schemas.js";
import type { ApprovalOptions, DomainEvent } from "./types.js";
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

const RegistrationRowSchema = Schema.Struct({
  id: Schema.String,
  name: Schema.String,
  channel_id: Schema.NullOr(Schema.String),
  owner_actor_id: Schema.String,
  status: RegisteredCommandStatusSchema,
});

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
  },
) {
  const status: PermissionRequestStatus = input.approve ? "approved" : "denied";

  // The registration records the one request that decides it. The request's own context is what its
  // author wrote.
  const registration = yield* tx.queryRowOne(
    "SELECT id,name,channel_id,owner_actor_id,status FROM registered_commands WHERE org_id=? AND permission_request_id=?",
    [input.principal.orgId, input.requestId],
    RegistrationRowSchema,
  );

  if (input.approve && registration?.status === "disabled") {
    return yield* ValidationFailedError.make({
      message: `command '${registration.name}' was deleted before its approval; deny the request to close it`,
    });
  }

  const commandId = registration?.id ?? null;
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

  if (!input.approve || registration === null) {
    return { result, events: [resolvedEvent] } satisfies ResolvedRequest;
  }

  const registeredEvent = yield* deps.emitter.emit(tx, {
    orgId: input.principal.orgId,
    eventType: "command.registered",
    payload: {
      orgId: input.principal.orgId,
      commandId,
      requestId: input.requestId,
      name: registration.name,
      channelId: registration.channel_id,
      ownerActorId: registration.owner_actor_id,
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
