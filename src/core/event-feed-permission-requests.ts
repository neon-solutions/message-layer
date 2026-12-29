import { Effect, Schema } from "effect";
import type { SqlReader } from "./db.js";
import { readPage } from "./event-feed-page.js";
import type { FeedDeps, FeedEvent, FeedPosition } from "./event-feed-page.js";

const RequestRowSchema = Schema.Struct({
  id: Schema.String,
  actor_id: Schema.String,
  action: Schema.String,
  resource_type: Schema.String,
  resource_id: Schema.NullOr(Schema.String),
});

type RequestRow = typeof RequestRowSchema.Type;

export type PermissionRequestFeedData = {
  readonly requestId: string;
  readonly requesterActorId: string;
  readonly action: string;
  readonly resourceType: string;
  readonly resourceId: string | null;
};

export type PermissionResolutionFeedData = PermissionRequestFeedData & {
  readonly status: "approved" | "denied";
  readonly resolverActorId: string;
  readonly grantId: string | null;
};

const CreatedPayloadSchema = Schema.Struct({
  requestId: Schema.String,
  actorId: Schema.String,
});

const ResolvedPayloadSchema = Schema.Struct({
  requestId: Schema.String,
  status: Schema.Literals(["approved", "denied"]),
  resolverActorId: Schema.String,
  grantId: Schema.NullOr(Schema.String),
});

const toRequestData = (row: RequestRow): PermissionRequestFeedData => ({
  requestId: row.id,
  requesterActorId: row.actor_id,
  action: row.action,
  resourceType: row.resource_type,
  resourceId: row.resource_id,
});

type VisibleInput<Payload, Data> = {
  readonly deps: FeedDeps;
  readonly tx: SqlReader;
  readonly position: FeedPosition;
  readonly causedBy: (payload: Payload) => string;
  readonly toData: (payload: Payload, request: PermissionRequestFeedData) => Data;
};

/** An actor sees its own requests, and all of the org's with `grant:create`, as in the request list. */
const selectVisible = <Payload extends { readonly requestId: string }, Data>(
  input: VisibleInput<Payload, Data>,
) =>
  Effect.fn("event_feed.select_visible_requests")(function* (
    events: readonly FeedEvent<Payload>[],
  ) {
    const { principal, includeOwn } = input.position;

    const candidates = events.filter(
      (event) => includeOwn || input.causedBy(event.data) !== principal.actorId,
    );

    if (candidates.length === 0) {
      return [];
    }

    const seesAll = yield* input.deps.grants.hasGrant(
      {
        principal,
        capability: "grant:create",
        resourceType: "org",
        resourceId: principal.orgId,
      },
      input.tx,
    );

    const rows = yield* input.tx.queryRows(
      `SELECT id,actor_id,action,resource_type,resource_id FROM permission_requests
       WHERE org_id=? AND id IN (${candidates.map(() => "?").join(",")})`,
      [principal.orgId, ...candidates.map((event) => event.data.requestId)],
      RequestRowSchema,
    );

    const requests = new Map(
      rows
        .filter((row) => seesAll || row.actor_id === principal.actorId)
        .map((row) => [row.id, toRequestData(row)]),
    );

    return candidates.flatMap(({ id, createdAt, data }): FeedEvent<Data>[] => {
      const request = requests.get(data.requestId);

      return request === undefined ? [] : [{ id, createdAt, data: input.toData(data, request) }];
    });
  });

export const readCreatedRequestsOp = (deps: FeedDeps) =>
  Effect.fn("event_feed.read_created_requests")(function* (position: FeedPosition) {
    return yield* deps.db.snapshot((tx) =>
      deps.privacy.assertOrgActor(position.principal, tx).pipe(
        Effect.andThen(
          readPage(tx, position, {
            eventType: "permission_request.created",
            payload: CreatedPayloadSchema,
            select: selectVisible({
              deps,
              tx,
              position,
              causedBy: (payload: typeof CreatedPayloadSchema.Type) => payload.actorId,
              toData: (_, request) => request,
            }),
          }),
        ),
      ),
    );
  });

export const readResolvedRequestsOp = (deps: FeedDeps) =>
  Effect.fn("event_feed.read_resolved_requests")(function* (position: FeedPosition) {
    return yield* deps.db.snapshot((tx) =>
      deps.privacy.assertOrgActor(position.principal, tx).pipe(
        Effect.andThen(
          readPage(tx, position, {
            eventType: "permission_request.resolved",
            payload: ResolvedPayloadSchema,
            select: selectVisible({
              deps,
              tx,
              position,
              causedBy: (payload: typeof ResolvedPayloadSchema.Type) => payload.resolverActorId,
              toData: (payload, request): PermissionResolutionFeedData => ({
                ...request,
                status: payload.status,
                resolverActorId: payload.resolverActorId,
                grantId: payload.grantId,
              }),
            }),
          }),
        ),
      ),
    );
  });
