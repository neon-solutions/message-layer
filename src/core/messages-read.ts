import { Effect, Schema } from "effect";
import type { RuntimeClockIdApi } from "./clock-id.js";
import type { DatabaseApi } from "./db.js";
import { ValidationFailedError } from "./errors.js";
import type { EventBusApi, EventEmitterApi } from "./events.js";
import type { GrantApi } from "./grants.js";
import { PARTS_JSON_SQL, PartsJsonSchema, toRecordParts } from "./messages-parts-read.js";
import type { PermissionRequestApi } from "./permission-requests.js";
import { decodeStreamType } from "./privacy.js";
import type { PrivacyApi } from "./privacy.js";
import { EventTypeSchema } from "./schemas.js";
import type { Principal, StreamType } from "./schemas.js";
import type { CursorRecord, DomainEvent, MessageRecord } from "./types.js";
import { parseJsonRecord, requireStorableInteger } from "./utils.js";

export const DEFAULT_LIST_LIMIT = 50;
export const MAX_LIST_LIMIT = 500;

const ListedMessageRowSchema = Schema.Struct({
  id: Schema.String,
  stream_seq: Schema.Finite,
  actor_id: Schema.String,
  created_at: Schema.String,
  redacted: Schema.Finite,
  redacted_at: Schema.NullOr(Schema.String),
  edited_at: Schema.NullOr(Schema.String),
  parts_json: PartsJsonSchema,
});

const SubscribedEventRowSchema = Schema.Struct({
  event_type: EventTypeSchema,
  payload_json: Schema.String,
  stream_seq: Schema.NullOr(Schema.Finite),
  created_at: Schema.String,
});

const CursorRowSchema = Schema.Struct({
  last_seen_seq: Schema.Finite,
  last_ack_seq: Schema.Finite,
  updated_at: Schema.String,
});

export type MessageDeps = {
  readonly db: DatabaseApi;
  readonly clockId: RuntimeClockIdApi;
  readonly bus: EventBusApi;
  readonly emitter: EventEmitterApi;
  readonly privacy: PrivacyApi;
  readonly grants: GrantApi;
  readonly requests: PermissionRequestApi;
};

export const listMessagesOp = (deps: MessageDeps) =>
  Effect.fn("messages.list")(function* (
    principal: Principal,
    streamId: string,
    options: {
      readonly streamType?: StreamType;
      readonly afterSeq?: number;
      readonly limit?: number;
    } = {},
  ) {
    yield* deps.privacy.assertOrgActor(principal);

    const streamType =
      options.streamType === undefined
        ? yield* deps.privacy.inferStreamType(streamId)
        : yield* decodeStreamType(options.streamType);

    yield* deps.privacy.assertStreamReadable(principal, streamId, streamType);

    const afterSeq = yield* requireStorableInteger("afterSeq", options.afterSeq ?? 0);
    const limit = Math.min(Math.max(options.limit ?? DEFAULT_LIST_LIMIT, 1), MAX_LIST_LIMIT);

    const rows = yield* deps.db.queryRows(
      `SELECT id,stream_seq,actor_id,created_at,redacted,redacted_at,edited_at,${PARTS_JSON_SQL}
       FROM messages m WHERE org_id=? AND stream_id=? AND stream_seq>? ORDER BY stream_seq ASC LIMIT ?`,
      [principal.orgId, streamId, afterSeq, limit],
      ListedMessageRowSchema,
    );

    return rows.map(
      (row) =>
        ({
          id: row.id,
          streamSeq: row.stream_seq,
          actorId: row.actor_id,
          createdAt: row.created_at,
          redacted: row.redacted === 1,
          redactedAt: row.redacted_at,
          editedAt: row.edited_at,
          parts: toRecordParts(row.parts_json),
        }) satisfies MessageRecord,
    );
  });

export const subscribeOp = (deps: MessageDeps) =>
  Effect.fn("messages.subscribe")(function* (
    principal: Principal,
    streamId: string,
    options: {
      readonly streamType?: StreamType;
      readonly fromSeq?: number;
      readonly limit?: number;
    } = {},
  ) {
    const fromSeq = yield* requireStorableInteger("fromSeq", options.fromSeq ?? 0);
    const limit = Math.min(Math.max(options.limit ?? 200, 1), MAX_LIST_LIMIT * 2);

    // One snapshot, or the events could be newer than the access check.
    const rows = yield* deps.db.snapshot((tx) =>
      Effect.gen(function* () {
        yield* deps.privacy.assertOrgActor(principal, tx);

        const streamType =
          options.streamType === undefined
            ? yield* deps.privacy.inferStreamType(streamId, tx)
            : yield* decodeStreamType(options.streamType);

        yield* deps.privacy.assertStreamReadable(principal, streamId, streamType, tx);

        // Events of one write share a position, so a page that ended between them would lose the rest.
        return yield* tx.queryRows(
          `SELECT event_type,payload_json,stream_seq,created_at FROM events
           WHERE org_id=? AND stream_id=? AND stream_seq>?
             AND stream_seq <= (
               SELECT MAX(page.stream_seq) FROM (
                 SELECT stream_seq FROM events
                  WHERE org_id=? AND stream_id=? AND stream_seq>?
                  ORDER BY stream_seq LIMIT ?
               ) page
             )
           ORDER BY stream_seq ASC, created_at ASC`,
          [principal.orgId, streamId, fromSeq, principal.orgId, streamId, fromSeq, limit],
          SubscribedEventRowSchema,
        );
      }),
    );

    return rows.map((row): DomainEvent => ({
      type: row.event_type,
      payload: parseJsonRecord(row.payload_json),
      orgId: principal.orgId,
      streamId,
      streamSeq: row.stream_seq,
      createdAt: row.created_at,
    }));
  });

export const updateCursorOp = (deps: MessageDeps) =>
  Effect.fn("messages.update_cursor")(function* (
    principal: Principal,
    streamId: string,
    lastSeenSeq: number,
    lastAckSeq: number,
  ) {
    yield* deps.privacy.assertOrgActor(principal);

    if (!Number.isFinite(lastSeenSeq) || lastSeenSeq < 0) {
      return yield* ValidationFailedError.make({ message: "lastSeenSeq must be >= 0" });
    }

    if (!Number.isFinite(lastAckSeq) || lastAckSeq < 0) {
      return yield* ValidationFailedError.make({ message: "lastAckSeq must be >= 0" });
    }

    yield* requireStorableInteger("lastSeenSeq", lastSeenSeq);
    yield* requireStorableInteger("lastAckSeq", lastAckSeq);

    const cursorId = yield* deps.clockId.nextId;

    const event = yield* deps.db.orgTx(principal.orgId, (tx) =>
      Effect.gen(function* () {
        const now = yield* deps.clockId.nowIso;

        const streamType = yield* deps.privacy.inferStreamType(streamId, tx);

        yield* deps.privacy.assertStreamReadable(principal, streamId, streamType, tx);

        yield* tx.query(
          `INSERT INTO cursors(id,org_id,actor_id,stream_id,last_seen_seq,last_ack_seq,updated_at)
           VALUES (?,?,?,?,?,?,?)
           ON CONFLICT (org_id,actor_id,stream_id)
           DO UPDATE SET last_seen_seq=EXCLUDED.last_seen_seq,last_ack_seq=EXCLUDED.last_ack_seq,updated_at=EXCLUDED.updated_at`,
          [cursorId, principal.orgId, principal.actorId, streamId, lastSeenSeq, lastAckSeq, now],
        );

        return yield* deps.emitter.emit(tx, {
          orgId: principal.orgId,
          streamId,
          eventType: "cursor.updated",
          payload: {
            orgId: principal.orgId,
            actorId: principal.actorId,
            streamId,
            lastSeenSeq,
            lastAckSeq,
          },
        });
      }),
    );

    yield* deps.bus.publish(event);
  });

export const getCursorOp = (deps: MessageDeps) =>
  Effect.fn("messages.get_cursor")(function* (principal: Principal, streamId: string) {
    yield* deps.privacy.assertOrgActor(principal);

    const streamType = yield* deps.privacy.inferStreamType(streamId);

    yield* deps.privacy.assertStreamReadable(principal, streamId, streamType);

    const row = yield* deps.db.queryRowOne(
      "SELECT last_seen_seq,last_ack_seq,updated_at FROM cursors WHERE org_id=? AND actor_id=? AND stream_id=?",
      [principal.orgId, principal.actorId, streamId],
      CursorRowSchema,
    );

    if (row === null) {
      return null;
    }

    return {
      lastSeenSeq: row.last_seen_seq,
      lastAckSeq: row.last_ack_seq,
      updatedAt: row.updated_at,
    } satisfies CursorRecord;
  });
