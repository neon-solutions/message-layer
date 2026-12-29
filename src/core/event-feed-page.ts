import { Effect, Schema } from "effect";
import type { DatabaseApi, SqlReader } from "./db.js";
import { DatabaseError } from "./errors.js";
import type { GrantApi } from "./grants.js";
import type { PrivacyApi } from "./privacy.js";
import type { EventType, Principal } from "./schemas.js";

/** The audit rows one page reads at most, so a stale cursor can't make a single read unbounded. */
export const FEED_SCAN_LIMIT = 500;

export type FeedDeps = {
  readonly db: DatabaseApi;
  readonly privacy: PrivacyApi;
  readonly grants: GrantApi;
};

export type FeedPosition = {
  readonly principal: Principal;
  /** The id of the last event read, or `null` to start from now. */
  readonly after: string | null;
  readonly limit: number;
  /** Whether to include the events the principal caused. */
  readonly includeOwn: boolean;
};

export type FeedEvent<Data> = {
  readonly id: string;
  readonly createdAt: string;
  readonly data: Data;
};

export type FeedPage<Data> = {
  readonly events: readonly FeedEvent<Data>[];
  readonly cursor: string;
  readonly hasMore: boolean;
  /** The cursor is unknown to the org, so the page starts from now and events may be missing. */
  readonly truncated: boolean;
};

/*
 * Both queries sort by org and match it with ANY to make Postgres read them from `idx_audit_org`.
 * With `org_id=?` it may walk the primary key instead, past every newer row of the other orgs.
 */
export const FEED_HEAD_SQL = `SELECT id FROM audit_events
   WHERE org_id = ANY(ARRAY[?]) ORDER BY org_id DESC, audit_seq DESC LIMIT 1`;

export const FEED_ROWS_SQL = `SELECT id,created_at,CASE WHEN event_type=? THEN payload_json END AS payload
   FROM audit_events
   WHERE org_id = ANY(ARRAY[?])
     AND audit_seq > (SELECT audit_seq FROM audit_events WHERE org_id=? AND id=?)
   ORDER BY org_id, audit_seq LIMIT ?`;

const HeadRowSchema = Schema.Struct({ id: Schema.String });

const readHead = Effect.fn("event_feed.read_head")(function* (tx: SqlReader, orgId: string) {
  const head = yield* tx.queryRowOne(FEED_HEAD_SQL, [orgId], HeadRowSchema);

  if (head === null) {
    return yield* DatabaseError.make({
      operation: "event_feed.read_head",
      message: "org has no audit events",
    });
  }

  return head.id;
});

type PageInput<Payload, Encoded, Data, E> = {
  readonly eventType: EventType;
  readonly payload: Schema.Codec<Payload, Encoded>;
  /** Keeps the events the principal may see. */
  readonly select: (
    events: readonly FeedEvent<Payload>[],
  ) => Effect.Effect<readonly FeedEvent<Data>[], E>;
};

/**
 * One page of an org's events of one type. The audit log is its source because writes of one org
 * commit in `audit_seq` order, so a cursor never passes an event that commits later.
 */
export const readPage = Effect.fn("event_feed.read_page")(function* <Payload, Encoded, Data, E>(
  tx: SqlReader,
  position: FeedPosition,
  input: PageInput<Payload, Encoded, Data, E>,
) {
  const { after, limit } = position;
  const { orgId } = position.principal;

  const known =
    after === null
      ? null
      : yield* tx.queryOne("SELECT 1 FROM audit_events WHERE org_id=? AND id=?", [orgId, after]);

  if (after === null || known === null) {
    const cursor = yield* readHead(tx, orgId);

    return { events: [], cursor, hasMore: false, truncated: after !== null };
  }

  const rows = yield* tx.queryRows(
    FEED_ROWS_SQL,
    [input.eventType, orgId, orgId, after, FEED_SCAN_LIMIT],
    Schema.Struct({
      id: Schema.String,
      created_at: Schema.String,
      payload: input.payload.pipe(Schema.fromJsonString, Schema.NullOr),
    }),
  );

  const visible = yield* input.select(
    rows.flatMap(({ id, created_at: createdAt, payload }) =>
      payload === null ? [] : [{ id, createdAt, data: payload }],
    ),
  );

  const events = visible.slice(0, limit);
  const cut = visible.length > limit;
  const last = cut ? events.at(-1) : rows.at(-1);

  return {
    events,
    cursor: last?.id ?? after,
    hasMore: cut || rows.length === FEED_SCAN_LIMIT,
    truncated: false,
  };
});
