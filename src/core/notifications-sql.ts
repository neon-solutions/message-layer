import type { SqlValue } from "../db.js";
import { channelReadableSql, threadReadableSql } from "./readable-streams-sql.js";
import type { SqlQuery } from "./readable-streams-sql.js";
import type { NotificationLevel } from "./schemas.js";

/** SQL expressions of the enclosing query that name one actor and one stream. */
type SettingScope = {
  readonly orgId: string;
  readonly actorId: string;
  readonly actorType: string;
  readonly streamId: string;
  readonly channelId: string;
};

/** The actor `me` in the readable stream `rs`. */
export const READER_IN_STREAM: SettingScope = {
  orgId: "me.org_id",
  actorId: "me.id",
  actorType: "me.type",
  streamId: "rs.stream_id",
  channelId: "rs.channel_id",
};

/**
 * The row that decides for an actor in a stream. Its own setting goes before a default, whatever
 * their scopes. Then the thread goes before its channel and the org, and a default for the actor's
 * type before one for every type.
 */
export const decidingSettingSql = (columns: string, scope: SettingScope): string =>
  `SELECT ${columns} FROM notification_settings ns
   WHERE ns.org_id = ${scope.orgId}
     AND ns.stream_id IN (${scope.streamId}, ${scope.channelId}, '')
     AND ns.actor_id IN (${scope.actorId}, '')
     AND ns.actor_type IN (${scope.actorType}, '')
   ORDER BY ns.actor_id = '', ns.stream_id = '', ns.stream_id <> ${scope.streamId}, ns.actor_type = ''
   LIMIT 1`;

/** Without a row, an actor is notified of everything. */
const levelSql = (scope: SettingScope): string =>
  `COALESCE((${decidingSettingSql("ns.level", scope)}), 'all')`;

/**
 * The same, or the level that a request asks for in place of the settings. Its parameter goes where
 * the expression goes.
 */
export const levelOrOverrideSql = (
  scope: SettingScope,
  override: NotificationLevel | undefined,
): SqlQuery =>
  override === undefined ? { sql: levelSql(scope), params: [] } : { sql: "?::text", params: [override] };

const READERS_SQL = `readers AS (
  SELECT a.id, a.org_id, a.type, c.id AS stream_id, c.id AS channel_id
  FROM channels c
  INNER JOIN actors a ON a.org_id = c.org_id
  WHERE c.id = ? AND c.org_id = ? AND ${channelReadableSql("a.id")}
  UNION ALL
  SELECT a.id, a.org_id, a.type, t.id AS stream_id, t.channel_id
  FROM threads t
  INNER JOIN channels c ON c.id = t.channel_id AND c.org_id = t.org_id
  INNER JOIN actors a ON a.org_id = t.org_id
  WHERE t.id = ? AND t.org_id = ? AND ${threadReadableSql("a.id")}
)`;

const isAnyOf = (column: string, values: readonly string[]): string =>
  values.length === 0 ? "FALSE" : `${column} IN (${values.map(() => "?").join(",")})`;

type NotifiedActorsQuery = {
  readonly orgId: string;
  readonly streamId: string;
  /** The actors that the event addresses, for the level `mentions`. */
  readonly addressed: readonly string[];
  readonly actorIds: readonly string[] | undefined;
  readonly limit: number | undefined;
  /** Goes before the settings. */
  readonly notificationLevel: NotificationLevel | undefined;
};

export const buildNotifiedActorsSql = (query: NotifiedActorsQuery): SqlQuery => {
  const { orgId, streamId, addressed, actorIds, limit, notificationLevel } = query;

  const level = levelOrOverrideSql(
    {
      orgId: "r.org_id",
      actorId: "r.id",
      actorType: "r.type",
      streamId: "r.stream_id",
      channelId: "r.channel_id",
    },
    notificationLevel,
  );

  const params: SqlValue[] = [streamId, orgId, streamId, orgId, ...level.params, ...addressed];

  let sql = `WITH ${READERS_SQL}
SELECT r.id FROM readers r
WHERE CASE ${level.sql} WHEN 'all' THEN TRUE WHEN 'mentions' THEN ${isAnyOf("r.id", addressed)} ELSE FALSE END`;

  if (actorIds !== undefined) {
    sql += ` AND ${isAnyOf("r.id", actorIds)}`;
    params.push(...actorIds);
  }

  if (limit !== undefined) {
    sql += " LIMIT ?";
    params.push(limit);
  }

  return { sql, params };
};
