import { Context, Effect, Layer, Schema } from "effect";
import { RuntimeClockId } from "./clock-id.js";
import type { RuntimeClockIdApi } from "./clock-id.js";
import { DatabaseService } from "./db.js";
import type { DatabaseApi, SqlReader, SqlTransaction } from "./db.js";
import { PermissionDeniedError, ResourceNotFoundError } from "./errors.js";
import type { DatabaseError, ValidationFailedError } from "./errors.js";
import { EventBusService, EventEmitterService } from "./events.js";
import type { EventBusApi, EventEmitterApi } from "./events.js";
import { GrantService } from "./grants.js";
import type { GrantApi } from "./grants.js";
import type { GrantLookupInput } from "./grants-ops.js";
import { spendGrantInTx } from "./grants-spend.js";
import {
  decodeStrictInput,
  NotifiedActorsOptionsSchema,
  SetDefaultNotificationLevelInputSchema,
  SetNotificationLevelInputSchema,
} from "./notifications-input.js";
import type {
  NotifiedActorsOptions,
  SetDefaultNotificationLevelInput,
  SetNotificationLevelInput,
} from "./notifications-input.js";
import { addressedActors } from "./notifications-match.js";
import { buildNotifiedActorsSql, decidingSettingSql } from "./notifications-sql.js";
import { PrivacyService } from "./privacy.js";
import type { PrivacyApi } from "./privacy.js";
import { buildReadableStreamsCte } from "./readable-streams-sql.js";
import { ActorTypeSchema, NotificationLevelSchema } from "./schemas.js";
import type { ActorType, NotificationLevel, Principal } from "./schemas.js";
import type {
  DomainEvent,
  EffectiveNotificationLevel,
  NotificationSettings,
} from "./types.js";

type NotificationDeps = {
  readonly db: DatabaseApi;
  readonly clockId: RuntimeClockIdApi;
  readonly bus: EventBusApi;
  readonly emitter: EventEmitterApi;
  readonly privacy: PrivacyApi;
  readonly grants: GrantApi;
};

/** The `kind` of the `audit.logged` event of a change. */
export const NOTIFICATION_SETTINGS_UPDATED = "notification_settings.updated";


/** The table stores "any" as an empty string, which a unique key compares like a value. */
const ANY = "";
const orNull = <A extends string>(value: "" | A): A | null => (value === ANY ? null : value);

const StoredActorTypeSchema = Schema.Literals([ANY, ...ActorTypeSchema.literals]);

const SettingRowSchema = Schema.Struct({
  stream_id: Schema.String,
  actor_id: Schema.String,
  actor_type: StoredActorTypeSchema,
  level: NotificationLevelSchema,
  updated_by_actor_id: Schema.String,
  updated_at: Schema.String,
});

const DecidingRowSchema = Schema.Struct({
  stream_id: Schema.String,
  actor_id: Schema.String,
  actor_type: StoredActorTypeSchema,
  level: NotificationLevelSchema,
});

const IdRowSchema = Schema.Struct({ id: Schema.String });
const StreamIdRowSchema = Schema.Struct({ stream_id: Schema.String });

type StoredSetting = {
  readonly principal: Principal;
  readonly level: NotificationLevel | null;
  readonly streamId: string | null;
  /** The actor of its own setting, or null for a default. */
  readonly actorId: string | null;
  readonly actorType: ActorType | null;
};

/** Writes the row. Returns the event of the change, and none when nothing changed. */
const storeSettingInTx = (
  deps: Pick<NotificationDeps, "clockId" | "emitter">,
  tx: SqlTransaction,
  { principal, level, streamId, actorId, actorType }: StoredSetting,
) =>
  Effect.gen(function* () {
    const { orgId } = principal;
    const key = [orgId, streamId ?? ANY, actorId ?? ANY, actorType ?? ANY];
    const now = yield* deps.clockId.nowIso;

    const changed =
      level === null
        ? yield* tx.queryRows(
            `DELETE FROM notification_settings
             WHERE org_id=? AND stream_id=? AND actor_id=? AND actor_type=? RETURNING stream_id`,
            key,
            StreamIdRowSchema,
          )
        : yield* tx.queryRows(
            `INSERT INTO notification_settings(org_id,stream_id,actor_id,actor_type,level,updated_by_actor_id,updated_at)
             VALUES (?,?,?,?,?,?,?)
             ON CONFLICT (org_id,stream_id,actor_id,actor_type) DO UPDATE
               SET level=EXCLUDED.level,updated_by_actor_id=EXCLUDED.updated_by_actor_id,updated_at=EXCLUDED.updated_at
               WHERE notification_settings.level<>EXCLUDED.level
             RETURNING stream_id`,
            [...key, level, principal.actorId, now],
            StreamIdRowSchema,
          );

    if (changed.length === 0) {
      return [];
    }

    const event = yield* deps.emitter.emit(tx, {
      orgId,
      eventType: "audit.logged",
      payload: {
        kind: NOTIFICATION_SETTINGS_UPDATED,
        orgId,
        streamId,
        actorId,
        actorType,
        level,
        updatedByActorId: principal.actorId,
      },
    });

    return [event];
  });

/** The default of a channel or thread that is created in the same transaction. */
export const storeCreationDefaultInTx = (
  deps: Pick<NotificationDeps, "clockId" | "emitter">,
  tx: SqlTransaction,
  input: {
    readonly principal: Principal;
    readonly streamId: string;
    readonly level: NotificationLevel | null;
  },
) =>
  input.level === null
    ? Effect.succeed([])
    : storeSettingInTx(deps, tx, { ...input, actorId: null, actorType: null });

const setNotificationLevelOp = (deps: NotificationDeps) =>
  Effect.fn("notifications.set_level")(function* (
    principal: Principal,
    input: SetNotificationLevelInput,
  ) {
    yield* deps.privacy.assertOrgActor(principal);

    const { level, streamId } = yield* decodeStrictInput(SetNotificationLevelInputSchema, input);

    const events = yield* deps.db.orgTx(principal.orgId, (tx) =>
      Effect.gen(function* () {
        if (streamId !== undefined) {
          const streamType = yield* deps.privacy.inferStreamType(streamId, tx);

          yield* deps.privacy.assertStreamReadable(principal, streamId, streamType, tx);
        }

        return yield* storeSettingInTx(deps, tx, {
          principal,
          level,
          streamId: streamId ?? null,
          actorId: principal.actorId,
          actorType: null,
        });
      }),
    );

    yield* deps.bus.publishAll(events);
  });

const notificationAdminOf = (principal: Principal): GrantLookupInput => ({
  principal,
  capability: "notification:admin",
  resourceType: "org",
  resourceId: principal.orgId,
});

/** The channel whose admins may change the default of a stream, and whether the principal is a creator. */
const loadStreamOwnership = (
  deps: NotificationDeps,
  tx: SqlTransaction,
  principal: Principal,
  streamId: string,
) =>
  Effect.gen(function* () {
    const thread = yield* deps.privacy.loadThread(streamId, tx);
    const channel = yield* deps.privacy.loadChannel(thread?.channelId ?? streamId, tx);

    if (channel === null) {
      return yield* ResourceNotFoundError.make({ message: `stream not found: ${streamId}` });
    }

    if (channel.orgId !== principal.orgId) {
      return yield* PermissionDeniedError.make({ message: "stream not in principal org" });
    }

    if (![channel.createdByActorId, thread?.createdByActorId].includes(principal.actorId)) {
      return { channelId: channel.id, isCreator: false };
    }

    // A creator who lost access has no say in what the others are notified of.
    const isCreator = yield* deps.privacy
      .assertStreamReadable(principal, streamId, thread === null ? "channel" : "thread", tx)
      .pipe(
        Effect.as(true),
        Effect.catchTag("PermissionDeniedError", () => Effect.succeed(false)),
      );

    return { channelId: channel.id, isCreator };
  });

const spendDefaultAdminInTx = (
  deps: NotificationDeps,
  tx: SqlTransaction,
  principal: Principal,
  streamId: string | undefined,
) =>
  Effect.gen(function* () {
    if (streamId === undefined) {
      return yield* spendGrantInTx(deps.grants, tx, notificationAdminOf(principal));
    }

    const { channelId, isCreator } = yield* loadStreamOwnership(deps, tx, principal, streamId);

    if (isCreator) {
      return [];
    }

    return yield* spendGrantInTx(
      deps.grants,
      tx,
      {
        principal,
        capability: "channel:admin",
        resourceType: "channel",
        resourceId: channelId,
      },
      notificationAdminOf(principal),
    );
  });

const setDefaultNotificationLevelOp = (deps: NotificationDeps) =>
  Effect.fn("notifications.set_default_level")(function* (
    principal: Principal,
    input: SetDefaultNotificationLevelInput,
  ) {
    yield* deps.privacy.assertOrgActor(principal);

    const { level, streamId, actorType } = yield* decodeStrictInput(
      SetDefaultNotificationLevelInputSchema,
      input,
    );

    const events = yield* deps.db.orgTx(principal.orgId, (tx) =>
      Effect.gen(function* () {
        const spent = yield* spendDefaultAdminInTx(deps, tx, principal, streamId);

        const stored = yield* storeSettingInTx(deps, tx, {
          principal,
          level,
          streamId: streamId ?? null,
          actorId: null,
          actorType: actorType ?? null,
        });

        return [...spent, ...stored];
      }),
    );

    yield* deps.bus.publishAll(events);
  });

const listNotificationSettingsOp = (deps: NotificationDeps) =>
  Effect.fn("notifications.list_settings")(function* (principal: Principal) {
    yield* deps.privacy.assertOrgActor(principal);

    const readable = buildReadableStreamsCte(principal, "readable");

    const rows = yield* deps.db.queryRows(
      `WITH ${readable.sql}
       SELECT ns.stream_id,ns.actor_id,ns.actor_type,ns.level,ns.updated_by_actor_id,ns.updated_at
       FROM notification_settings ns
       WHERE ns.org_id=? AND ns.actor_id IN (?,'')
         AND (ns.stream_id='' OR ns.stream_id IN (SELECT rs.stream_id FROM readable_streams rs))
       ORDER BY ns.stream_id,ns.actor_type`,
      [...readable.params, principal.orgId, principal.actorId],
      SettingRowSchema,
    );

    return {
      settings: rows.filter((row) => row.actor_id !== ANY).map((row) => ({
        streamId: orNull(row.stream_id),
        level: row.level,
        updatedAt: row.updated_at,
      })),
      defaults: rows.filter((row) => row.actor_id === ANY).map((row) => ({
        streamId: orNull(row.stream_id),
        actorType: orNull(row.actor_type),
        level: row.level,
        updatedByActorId: row.updated_by_actor_id,
        updatedAt: row.updated_at,
      })),
    } satisfies NotificationSettings;
  });

const DECIDING_SETTING_SQL = decidingSettingSql("ns.stream_id,ns.actor_id,ns.actor_type,ns.level", {
  orgId: "me.org_id",
  actorId: "me.id",
  actorType: "me.type",
  streamId: "me.stream_id",
  channelId: "me.channel_id",
});

/** The level of an actor in a stream it can read. */
export const readEffectiveLevel = Effect.fn("notifications.read_effective_level")(function* (
  reader: SqlReader,
  target: { readonly actorId: string; readonly streamId: string; readonly channelId: string },
) {
  const row = yield* reader.queryRowOne(
    `SELECT setting.* FROM (
       SELECT id,org_id,type,?::text AS stream_id,?::text AS channel_id FROM actors WHERE id=?
     ) me
     CROSS JOIN LATERAL (${DECIDING_SETTING_SQL}) setting`,
    [target.streamId, target.channelId, target.actorId],
    DecidingRowSchema,
  );

  if (row === null) {
    return { level: "all", source: null } satisfies EffectiveNotificationLevel;
  }

  return {
    level: row.level,
    source: {
      type: row.actor_id === ANY ? "default" : "setting",
      streamId: orNull(row.stream_id),
      actorType: orNull(row.actor_type),
    },
  } satisfies EffectiveNotificationLevel;
});

const getNotificationLevelOp = (deps: NotificationDeps) =>
  Effect.fn("notifications.get_level")(function* (principal: Principal, streamId: string) {
    yield* deps.privacy.assertOrgActor(principal);

    // One snapshot, or the setting could be newer than the access check.
    return yield* deps.db.snapshot((tx) =>
      Effect.gen(function* () {
        const streamType = yield* deps.privacy.inferStreamType(streamId, tx);

        const { channelId } = yield* deps.privacy.assertStreamReadable(
          principal,
          streamId,
          streamType,
          tx,
        );

        return yield* readEffectiveLevel(tx, {
          actorId: principal.actorId,
          streamId,
          channelId,
        });
      }),
    );
  });

const listNotifiedActorsOp = (deps: NotificationDeps) =>
  Effect.fn("notifications.list_notified_actors")(function* (
    event: DomainEvent,
    options: NotifiedActorsOptions = {},
  ) {
    const { actorIds, limit, notificationLevel } = yield* decodeStrictInput(
      NotifiedActorsOptionsSchema,
      options,
    );

    if (event.streamId === null) {
      return [];
    }

    const { sql, params } = buildNotifiedActorsSql({
      orgId: event.orgId,
      streamId: event.streamId,
      addressed: addressedActors(event.payload),
      actorIds,
      limit,
      notificationLevel,
    });

    const rows = yield* deps.db.queryRows(sql, params, IdRowSchema);

    return rows.map((row) => row.id);
  });

type NotificationError =
  | PermissionDeniedError
  | ResourceNotFoundError
  | ValidationFailedError
  | DatabaseError;

export type NotificationApi = {
  readonly setNotificationLevel: (
    principal: Principal,
    input: SetNotificationLevelInput,
  ) => Effect.Effect<void, NotificationError>;
  readonly setDefaultNotificationLevel: (
    principal: Principal,
    input: SetDefaultNotificationLevelInput,
  ) => Effect.Effect<void, NotificationError>;
  readonly listNotificationSettings: (
    principal: Principal,
  ) => Effect.Effect<
    NotificationSettings,
    PermissionDeniedError | ValidationFailedError | DatabaseError
  >;
  readonly getNotificationLevel: (
    principal: Principal,
    streamId: string,
  ) => Effect.Effect<EffectiveNotificationLevel, NotificationError>;
  readonly listNotifiedActors: (
    event: DomainEvent,
    options?: NotifiedActorsOptions,
  ) => Effect.Effect<readonly string[], ValidationFailedError | DatabaseError>;
};

export class NotificationService extends Context.Service<NotificationService, NotificationApi>()(
  "message-layer/core/notifications/NotificationService",
) {
  static readonly make = Effect.gen(function* () {
    const db = yield* DatabaseService;
    const clockId = yield* RuntimeClockId;
    const bus = yield* EventBusService;
    const emitter = yield* EventEmitterService;
    const privacy = yield* PrivacyService;
    const grants = yield* GrantService;
    const deps = { db, clockId, bus, emitter, privacy, grants };

    return {
      setNotificationLevel: setNotificationLevelOp(deps),
      setDefaultNotificationLevel: setDefaultNotificationLevelOp(deps),
      listNotificationSettings: listNotificationSettingsOp(deps),
      getNotificationLevel: getNotificationLevelOp(deps),
      listNotifiedActors: listNotifiedActorsOp(deps),
    };
  });

  static readonly layer: Layer.Layer<
    NotificationService,
    never,
    | DatabaseService
    | RuntimeClockId
    | EventBusService
    | EventEmitterService
    | PrivacyService
    | GrantService
  > = Layer.effect(this, this.make);
}
