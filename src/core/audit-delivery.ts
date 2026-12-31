import { randomUUID } from "node:crypto";
import {
  Cause,
  Clock,
  Context,
  Effect,
  Exit,
  Latch,
  Layer,
  Option,
  Predicate,
  Schedule,
  Schema,
  Semaphore,
} from "effect";
import { requireSinkNames } from "../audit/sinks.js";
import type { AuditOptions, AuditSink } from "../audit/sinks.js";
import { AuditEventRowSchema, toAuditRow } from "./audit.js";
import { DatabaseService } from "./db.js";
import type { DatabaseApi } from "./db.js";

class SinkFailed extends Schema.TaggedError<SinkFailed, { readonly brand: unique symbol }>()(
  "SinkFailed",
  { orgId: Schema.String, cause: Schema.Defect() },
) {}

/** Another server sends to the sink, or took over from this one. */
class SinkBusy extends Schema.TaggedError<SinkBusy, { readonly brand: unique symbol }>()(
  "SinkBusy",
  {},
) {}

const BATCH = 100;

/** With this many timeouts, a batch has one entry. */
const MOST_TIMEOUTS = 8;

/** A sink that takes this many batches in a row gets larger ones, as it does after an outage. */
const WRITES_UNTIL_LARGER = 10;

/** Longer than a write can take, so that only a server that stopped loses its lease. */
const LEASE_MS = 3 * 60_000;

const ORGS_AT_ONCE = 4;

const retries = Schedule.min([Schedule.exponential("1 second"), Schedule.spaced("1 minute")]);

// The drivers disagree about the type of a BIGINT, so the queries return it as text.
const PositionSchema = Schema.Struct({ seq: Schema.FiniteFromString });
const LeaseSchema = Schema.Struct({ ...PositionSchema.fields, timeouts: Schema.Finite });
const BehindSchema = Schema.Struct({ id: Schema.String, newest: Schema.FiniteFromString });
const EntrySchema = Schema.Struct({ ...AuditEventRowSchema.fields, ...PositionSchema.fields });

const isoIn = (ms: number) =>
  Effect.map(Clock.currentTimeMillis, (now) => new Date(now + ms).toISOString());

/** A sink with a shorter limit of its own fails with the same error, as `AbortSignal.timeout` does. */
const isTooSlow = (failure: { readonly cause?: unknown }): boolean =>
  Predicate.hasProperty(failure.cause, "name") && failure.cause.name === "TimeoutError";

type Lease = {
  readonly id: string;
  readonly sink: string;
  readonly orgId: string;
  /** The last entry that the sink has. */
  readonly position: number;
  /** It halves the batch each time, and the write that comes now counts as one until its end. */
  timeouts: number;
};

/**
 * Makes this the only server that sends these entries. The write counts as too slow until its end,
 * because a host can stop the server before that.
 */
const takeLease = Effect.fn("audit_delivery.take_lease")(function* (
  db: DatabaseApi,
  sink: string,
  orgId: string,
) {
  const id = randomUUID();

  const taken = yield* db.queryRowOne(
    `INSERT INTO audit_sink_positions AS p (sink, org_id, audit_seq, lease, leased_until, timeouts)
     VALUES (?,?,0,?,?,1)
     ON CONFLICT (sink, org_id) DO UPDATE
       SET lease = excluded.lease, leased_until = excluded.leased_until,
         timeouts = LEAST(p.timeouts + 1, ?::integer)
       WHERE p.lease IS NULL OR p.leased_until < ?
     RETURNING audit_seq::text AS seq, timeouts`,
    [sink, orgId, id, yield* isoIn(LEASE_MS), MOST_TIMEOUTS, yield* isoIn(0)],
    LeaseSchema,
  );

  return taken === null
    ? yield* SinkBusy.make({})
    : { id, sink, orgId, position: taken.seq, timeouts: taken.timeouts };
});

const savePosition = Effect.fn("audit_delivery.save_position")(function* (
  db: DatabaseApi,
  lease: Lease,
) {
  const saved = yield* db.query(
    `UPDATE audit_sink_positions SET audit_seq=?, leased_until=?, timeouts=?
     WHERE sink=? AND org_id=? AND lease=? RETURNING audit_seq`,
    [
      lease.position,
      yield* isoIn(LEASE_MS),
      // When the host stops during the next write, that one had only the rest of the time. It comes
      // first the next time, and counts then.
      lease.timeouts - 1,
      lease.sink,
      lease.orgId,
      lease.id,
    ],
  );

  // A host can stop a server for longer than its lease and then let it go on.
  if (saved.length === 0) {
    return yield* SinkBusy.make({});
  }
});

/** What the database keeps as `timeouts`, or null for what it has. */
const timeoutsAfter = (
  exit: Exit.Exit<void, { readonly cause?: unknown }>,
  { timeouts }: Lease,
): number | null =>
  Exit.match(exit, {
    onSuccess: () => 0,
    onFailure: (cause) =>
      Option.match(Cause.findErrorOption(cause), {
        // The host stopped, so nobody knows how long the write would have taken.
        onNone: () => null,
        onSome: (failure) => (isTooSlow(failure) ? timeouts : timeouts - 1),
      }),
  });

const releaseLease = Effect.fn("audit_delivery.release_lease")(function* (
  db: DatabaseApi,
  lease: Lease,
  exit: Exit.Exit<void, { readonly cause?: unknown }>,
) {
  yield* db.query(
    `UPDATE audit_sink_positions
     SET lease=NULL, leased_until=?, timeouts=COALESCE(?::integer, timeouts)
     WHERE sink=? AND org_id=? AND lease=?`,
    [yield* isoIn(0), timeoutsAfter(exit, lease), lease.sink, lease.orgId, lease.id],
  );
});

const nextEntries = Effect.fn("audit_delivery.next_entries")(function* (
  db: DatabaseApi,
  { orgId, position, timeouts }: Lease,
  newest: number,
) {
  const rows = yield* db.queryRows(
    `SELECT id,event_type,payload_json,prev_hash,event_hash,created_at,audit_seq::text AS seq
     FROM audit_events WHERE org_id=? AND audit_seq > ? AND audit_seq <= ? ORDER BY audit_seq LIMIT ?`,
    [orgId, position, newest, Math.ceil(BATCH / 2 ** (timeouts - 1))],
    EntrySchema,
  );

  return rows.map((row) => Object.assign(toAuditRow(row), { orgId, seq: row.seq }));
});

/**
 * Sends the entries up to `newest`. Without this end, an org that never stops writing would keep the
 * others from the sink.
 */
const catchUp = Effect.fn("audit_delivery.catch_up")(function* (
  db: DatabaseApi,
  sink: AuditSink,
  lease: Lease,
  newest: number,
) {
  let { position } = lease;

  for (let writes = 1; ; writes += 1) {
    const events = yield* nextEntries(db, { ...lease, position }, newest);
    const last = events.at(-1);

    if (last === undefined) {
      return;
    }

    const rejection = yield* Effect.tryPromise({
      try: async (signal) => sink.write(events, { signal }),
      catch: (cause) => SinkFailed.make({ orgId: lease.orgId, cause }),
    }).pipe(
      Effect.timeoutOrElse({
        duration: "2 minutes",
        orElse: () =>
          SinkFailed.make({
            orgId: lease.orgId,
            cause: new DOMException("It took over two minutes", "TimeoutError"),
          }),
      }),
    );

    // A sink in JavaScript can return `null` too.
    if (rejection) {
      yield* Effect.logError(
        `The audit sink ${sink.name} refused ${rejection.rejected} of the entries after ${position} up to ${last.seq} of ${lease.orgId}: ${rejection.reason}`,
      );
    }

    position = last.seq;

    if (writes % WRITES_UNTIL_LARGER === 0) {
      lease.timeouts = Math.max(1, lease.timeouts - 1);
    }

    yield* savePosition(db, { ...lease, position });
  }
});

/** Whether the sink has everything that was in the log at the start. */
const drain = Effect.fn("audit_delivery.drain")(function* (
  db: DatabaseApi,
  sink: AuditSink,
) {
  const behind = yield* db.queryRows(
    `SELECT o.id, (SELECT MAX(audit_seq) FROM audit_events WHERE org_id = o.id)::text AS newest
     FROM organizations o
     LEFT JOIN audit_sink_positions p ON p.sink = ? AND p.org_id = o.id
     WHERE EXISTS (SELECT 1 FROM audit_events a
       WHERE a.org_id = o.id AND a.audit_seq > COALESCE(p.audit_seq, 0))
     -- A host that stops after each request gets no further than the first ones that hang, so the
     -- one that waits longest comes first.
     ORDER BY COALESCE(p.leased_until, (SELECT created_at FROM audit_events
       WHERE org_id = o.id ORDER BY audit_seq LIMIT 1))`,
    [sink.name],
    BehindSchema,
  );

  const [, unfinished] = yield* Effect.partition(
    behind,
    ({ id, newest }) =>
      Effect.acquireUseRelease(
        takeLease(db, sink.name, id),
        (lease) => catchUp(db, sink, lease, newest),
        (lease, exit) => releaseLease(db, lease, exit),
      ),
    { concurrency: ORGS_AT_ONCE },
  );

  const failures = unfinished.filter((error) => !Predicate.isTagged(error, "SinkBusy"));

  if (failures.length > 0) {
    yield* Effect.logError(
      `The audit sink ${sink.name} did not take the entries of ${failures.length} orgs. The server tries it again.`,
      failures[0],
    );
  }

  return unfinished.length === 0;
});

/**
 * Copies the audit log to the sinks. It reads the entries from the database and stores how far each
 * sink is, so a sink that was down and a server that stopped lose nothing. Writes of one org commit
 * in the order of `audit_seq`, and a position is only for one org, so no entry can appear behind it.
 */
export class AuditDeliveryService extends Context.Service<
  AuditDeliveryService,
  {
    /** Sends what the sinks do not have yet and waits for one attempt. */
    readonly deliver: Effect.Effect<void>;
  }
>()("message-layer/core/audit-delivery/AuditDeliveryService") {
  static readonly make = (sinks: readonly AuditSink[]) =>
    Effect.gen(function* () {
      const db = yield* DatabaseService;

      const startWorker = Effect.fnUntraced(function* (sink: AuditSink) {
        // Open, because an earlier server can have stopped before it sent everything.
        const hasEntries = yield* Latch.make(true);
        const turn = yield* Semaphore.make(1);

        const inTurn = drain(db, sink).pipe(
          Effect.catch((error) =>
            Effect.as(Effect.logError("Reading the audit log for a sink failed", error), false),
          ),
          // It would end the worker, and nothing would show that.
          Effect.catchDefect((defect) =>
            Effect.as(Effect.logError("Sending the audit log to a sink broke", defect), false),
          ),
          Semaphore.withPermit(turn),
        );

        yield* Effect.acquireRelease(
          Effect.sync(() =>
            db.onWrite(() => {
              hasEntries.openUnsafe();
            }),
          ),
          (unsubscribe) => Effect.sync(unsubscribe),
        );

        yield* hasEntries.await.pipe(
          // More entries come with the first one, and one request can take them all.
          Effect.andThen(Effect.sleep("1 second")),
          Effect.andThen(hasEntries.close),
          Effect.andThen(Effect.repeat(inTurn, { until: (isDone) => isDone, schedule: retries })),
          Effect.forever,
          Effect.forkScoped,
        );

        return { inTurn };
      });

      const workers = yield* Effect.forEach(sinks, startWorker, { concurrency: 1 });

      return {
        deliver: Effect.forEach(workers, ({ inTurn }) => inTurn, {
          concurrency: "unbounded",
          discard: true,
        }).pipe(Effect.withSpan("audit_delivery.deliver")),
      };
    });

  static readonly layer = (
    options?: AuditOptions,
  ): Layer.Layer<AuditDeliveryService, never, DatabaseService> => {
    const sinks = options?.sinks ?? [];

    requireSinkNames(sinks);

    return Layer.effect(this, this.make(sinks));
  };
}
