import { Effect, Schema } from "effect";
import type { SqlTransaction } from "./db.js";
import { PermissionDeniedError } from "./errors.js";
import type { DatabaseError, ValidationFailedError } from "./errors.js";
import type { ConsumeGrantResult, GrantDeps, GrantLookupInput } from "./grants-ops.js";
import type { Principal } from "./schemas.js";

const ConsumedGrantRowSchema = Schema.Struct({
  id: Schema.String,
  org_id: Schema.String,
  max_uses: Schema.NullOr(Schema.Finite),
  uses_count: Schema.Finite,
});

const IdRowSchema = Schema.Struct({ id: Schema.String });

const holdsScope = ({ principal, capability }: GrantLookupInput): boolean =>
  principal.scopes.includes(capability);

type ConsumedGrantRow = typeof ConsumedGrantRowSchema.Type;

/** Adds one use to the oldest matching grant. Returns null when no grant has one left. */
const useGrantInTxOp = (deps: GrantDeps) =>
  Effect.fn("grants.use_in_tx")(function* (tx: SqlTransaction, input: GrantLookupInput) {
    const now = yield* deps.clockId.nowIso;

    const updated = yield* tx.queryRows(
      `UPDATE grants
         SET uses_count = uses_count + 1
       WHERE id = (
         SELECT id FROM grants
          WHERE org_id=? AND actor_id=? AND capability=? AND resource_type=? AND active=1
            AND (resource_id IS NULL OR resource_id=?)
            AND (expires_at IS NULL OR expires_at>?)
            AND (max_uses IS NULL OR uses_count < max_uses)
          ORDER BY created_at ASC
          LIMIT 1
       )
       RETURNING id, org_id, max_uses, uses_count`,
      [
        input.principal.orgId,
        input.principal.actorId,
        input.capability,
        input.resourceType,
        input.resourceId,
        now,
      ],
      ConsumedGrantRowSchema,
    );

    return updated.at(0) ?? null;
  });

/** Revokes a grant that spent its last use, unless the write it paid for has revoked it. */
export const revokeUsedUpInTxOp = (deps: GrantDeps) =>
  Effect.fn("grants.revoke_used_up_in_tx")(function* (
    tx: SqlTransaction,
    grant: ConsumedGrantRow | null,
  ) {
    if (grant === null || grant.max_uses === null || grant.uses_count < grant.max_uses) {
      return [];
    }

    const now = yield* deps.clockId.nowIso;

    const revoked = yield* tx.queryRows(
      "UPDATE grants SET active=0, revoked_at=?, revocation_reason=? WHERE id=? AND active=1 RETURNING id",
      [now, "max_uses exhausted", grant.id],
      IdRowSchema,
    );

    return yield* Effect.forEach(
      revoked,
      ({ id }) =>
        deps.emitter.emit(tx, {
          orgId: grant.org_id,
          eventType: "grant.revoked",
          payload: {
            orgId: grant.org_id,
            grantId: id,
            reason: "max_uses exhausted",
            autoRevoked: true,
          },
        }),
      { concurrency: 1 },
    );
  });

export const consumeGrantInTxOp = (deps: GrantDeps) => {
  const useGrantInTx = useGrantInTxOp(deps);
  const revokeUsedUpInTx = revokeUsedUpInTxOp(deps);

  return Effect.fn("grants.consume_in_tx")(function* (tx: SqlTransaction, input: GrantLookupInput) {
    if (holdsScope(input)) {
      return { consumed: true, grantId: null, viaScope: true, events: [] } satisfies ConsumeGrantResult;
    }

    const used = yield* useGrantInTx(tx, input);
    const events = yield* revokeUsedUpInTx(tx, used);

    return {
      consumed: used !== null,
      grantId: used?.id ?? null,
      viaScope: false,
      events,
    } satisfies ConsumeGrantResult;
  });
};

export const missingGrant = ({ capability, resourceType, resourceId }: GrantLookupInput) =>
  PermissionDeniedError.make({
    message: `missing ${capability}`,
    capability,
    resourceType,
    resourceId,
  });

/** Pays with one use of a grant. Returns null when a scope covers `input`. */
export const payInTxOp = (deps: GrantDeps) => {
  const useGrantInTx = useGrantInTxOp(deps);

  return Effect.fn("grants.pay_in_tx")(function* (tx: SqlTransaction, input: GrantLookupInput) {
    if (holdsScope(input)) {
      return null;
    }

    const used = yield* useGrantInTx(tx, input);

    if (used === null) {
      return yield* missingGrant(input);
    }

    return used;
  });
};

type GrantConsumer = {
  readonly consumeGrantInTx: (
    tx: SqlTransaction,
    input: GrantLookupInput,
  ) => Effect.Effect<ConsumeGrantResult, DatabaseError | ValidationFailedError>;
};

/**
 * Spends one use of a grant for any of `accepted` on the write in `tx`, or denies it. A scope for
 * one of them costs nothing. Returns the events of a used-up grant.
 */
export const spendGrantInTx = Effect.fn("grants.spend_in_tx")(function* (
  grants: GrantConsumer,
  tx: SqlTransaction,
  ...accepted: readonly [GrantLookupInput, ...GrantLookupInput[]]
) {
  const scoped = accepted.find((input) => holdsScope(input));

  for (const input of scoped === undefined ? accepted : [scoped]) {
    const { consumed, events } = yield* grants.consumeGrantInTx(tx, input);

    if (consumed) {
      return events;
    }
  }

  return yield* missingGrant(accepted[0]);
});

/** The capability to manage the grants and permission requests of the principal's org. */
export const grantCreateOf = (principal: Principal): GrantLookupInput => ({
  principal,
  capability: "grant:create",
  resourceType: "org",
  resourceId: principal.orgId,
});
