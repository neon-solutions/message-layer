import { Effect, Schema } from "effect";
import type { RuntimeClockIdApi } from "./clock-id.js";
import type { DatabaseApi, SqlTransaction } from "./db.js";
import { ResourceNotFoundError, ValidationFailedError } from "./errors.js";
import type { EventBusApi, EventEmitterApi } from "./events.js";
import type { GrantApi } from "./grants.js";
import { spendGrantInTx } from "./grants-spend.js";
import { decodeNotificationLevel } from "./notifications-input.js";
import { storeCreationDefaultInTx } from "./notifications.js";
import { decodeVisibility } from "./privacy.js";
import type { PrivacyApi } from "./privacy.js";
import { NotificationLevelSchema, VisibilitySchema } from "./schemas.js";
import type { NotificationLevel, Principal, Visibility } from "./schemas.js";
import type { BlobStorageApi } from "./storage.js";
import type { ChannelMemberSummary, ChannelSummary, ThreadSummary } from "./types.js";

const ChannelMemberRowSchema = Schema.Struct({
  actor_id: Schema.String,
  role: Schema.String,
  created_at: Schema.String,
});

const ChannelSummaryRowSchema = Schema.Struct({
  id: Schema.String,
  name: Schema.String,
  visibility: VisibilitySchema,
  notification_level: Schema.NullOr(NotificationLevelSchema),
  created_by_actor_id: Schema.String,
  created_at: Schema.String,
});

const ThreadSummaryRowSchema = Schema.Struct({
  id: Schema.String,
  parent_message_id: Schema.String,
  visibility: VisibilitySchema,
  notification_level: Schema.NullOr(NotificationLevelSchema),
  created_by_actor_id: Schema.String,
  created_at: Schema.String,
});

const ParentMessageRowSchema = Schema.Struct({
  id: Schema.String,
  stream_id: Schema.String,
});

export type ChannelDeps = {
  readonly db: DatabaseApi;
  readonly clockId: RuntimeClockIdApi;
  readonly bus: EventBusApi;
  readonly emitter: EventEmitterApi;
  readonly storage: BlobStorageApi;
  readonly privacy: PrivacyApi;
  readonly grants: GrantApi;
};

const validateThreadParent = Effect.fn("channels.validate_thread_parent")(function* (
  tx: SqlTransaction,
  principal: Principal,
  channelId: string,
  parentMessageId: string,
) {
  const parent = yield* tx.queryRowOne(
    "SELECT id, stream_id FROM messages WHERE id=? AND org_id=?",
    [parentMessageId, principal.orgId],
    ParentMessageRowSchema,
  );

  if (parent === null) {
    return yield* ResourceNotFoundError.make({
      message: `parentMessageId not found: ${parentMessageId}`,
    });
  }

  if (parent.stream_id !== channelId) {
    return yield* ValidationFailedError.make({
      message: "parentMessageId does not belong to channelId",
    });
  }
});

export const createThreadOp = (deps: ChannelDeps) =>
  // oxlint-disable-next-line max-params, anti-slop-martinfowler/long-parameter-list -- the parameters of the facade
  Effect.fn("channels.create_thread")(function* (
    principal: Principal,
    channelId: string,
    parentMessageId: string,
    visibility?: Visibility,
    notificationLevel?: NotificationLevel | null,
  ) {
    yield* deps.privacy.assertOrgActor(principal);

    const validatedVis = yield* decodeVisibility(visibility ?? "private");
    const level = yield* decodeNotificationLevel(notificationLevel);
    const threadId = yield* deps.clockId.nextId;

    const events = yield* deps.db.orgTx(principal.orgId, (tx) =>
      Effect.gen(function* () {
        const now = yield* deps.clockId.nowIso;

        const channel = yield* deps.privacy.assertStreamReadable(
          principal,
          channelId,
          "channel",
          tx,
        );

        if (channel.visibility === "private" && validatedVis === "public") {
          return yield* ValidationFailedError.make({
            message: "cannot create a public thread inside a private channel",
          });
        }

        yield* validateThreadParent(tx, principal, channelId, parentMessageId);

        const spent = yield* spendGrantInTx(deps.grants, tx, {
          principal,
          capability: "thread:create",
          resourceType: "channel",
          resourceId: channelId,
        });

        yield* tx.query(
          "INSERT INTO threads(id,org_id,channel_id,parent_message_id,visibility,created_by_actor_id,created_at) VALUES (?,?,?,?,?,?,?)",
          [threadId, principal.orgId, channelId, parentMessageId, validatedVis, principal.actorId, now],
        );

        const setting = yield* storeCreationDefaultInTx(deps, tx, {
          principal,
          streamId: threadId,
          level,
        });

        const created = yield* deps.emitter.emit(tx, {
          orgId: principal.orgId,
          streamId: threadId,
          eventType: "thread.created",
          payload: {
            orgId: principal.orgId,
            threadId,
            channelId,
            parentMessageId,
            visibility: validatedVis,
            notificationLevel: level,
            createdByActorId: principal.actorId,
          },
        });

        return [...spent, ...setting, created];
      }),
    );

    yield* deps.bus.publishAll(events);

    return threadId;
  });

export const listChannelMembersOp = (deps: ChannelDeps) =>
  Effect.fn("channels.list_members")(function* (principal: Principal, channelId: string) {
    yield* deps.privacy.assertOrgActor(principal);
    yield* deps.privacy.assertStreamReadable(principal, channelId, "channel");

    const rows = yield* deps.db.queryRows(
      "SELECT actor_id, role, created_at FROM memberships WHERE org_id=? AND channel_id=? ORDER BY created_at ASC",
      [principal.orgId, channelId],
      ChannelMemberRowSchema,
    );

    return rows.map((row): ChannelMemberSummary => ({
      actorId: row.actor_id,
      role: row.role,
      createdAt: row.created_at,
    }));
  });

/** The default for every type of actor, of the stream that `alias` names. */
const defaultLevelJoin = (alias: string): string =>
  `LEFT JOIN notification_settings ns
     ON ns.org_id=${alias}.org_id AND ns.stream_id=${alias}.id AND ns.actor_id='' AND ns.actor_type=''`;

export const listChannelsOp = (deps: ChannelDeps) =>
  Effect.fn("channels.list")(function* (principal: Principal) {
    yield* deps.privacy.assertOrgActor(principal);

    const rows = yield* deps.db.queryRows(
      `SELECT c.id,c.name,c.visibility,ns.level AS notification_level,c.created_by_actor_id,c.created_at
       FROM channels c ${defaultLevelJoin("c")}
       WHERE c.org_id=? AND (
         c.visibility='public'
         OR EXISTS(SELECT 1 FROM memberships m WHERE m.channel_id=c.id AND m.actor_id=?)
       )
       ORDER BY c.created_at ASC`,
      [principal.orgId, principal.actorId],
      ChannelSummaryRowSchema,
    );

    return rows.map((row): ChannelSummary => ({
      id: row.id,
      name: row.name,
      visibility: row.visibility,
      notificationLevel: row.notification_level,
      createdByActorId: row.created_by_actor_id,
      createdAt: row.created_at,
    }));
  });

export const listThreadsOp = (deps: ChannelDeps) =>
  Effect.fn("channels.list_threads")(function* (principal: Principal, channelId: string) {
    yield* deps.privacy.assertOrgActor(principal);

    // One snapshot, or the threads could be newer than the access check.
    const rows = yield* deps.db.snapshot((tx) =>
      Effect.gen(function* () {
        yield* deps.privacy.assertStreamReadable(principal, channelId, "channel", tx);

        const isMember = yield* deps.privacy.isChannelMember(
          principal.orgId,
          principal.actorId,
          channelId,
          tx,
        );

        // Hide private threads inside public channels from non-members.
        return yield* tx.queryRows(
          `SELECT t.id,t.parent_message_id,t.visibility,ns.level AS notification_level,t.created_by_actor_id,t.created_at
           FROM threads t ${defaultLevelJoin("t")}
           WHERE t.org_id=? AND t.channel_id=? ${isMember ? "" : "AND t.visibility='public'"}
           ORDER BY t.created_at ASC`,
          [principal.orgId, channelId],
          ThreadSummaryRowSchema,
        );
      }),
    );

    return rows.map((row): ThreadSummary => ({
      id: row.id,
      parentMessageId: row.parent_message_id,
      visibility: row.visibility,
      notificationLevel: row.notification_level,
      createdByActorId: row.created_by_actor_id,
      createdAt: row.created_at,
    }));
  });
