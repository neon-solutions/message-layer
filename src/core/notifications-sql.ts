import type { SqlValue } from "../db.js";
import { channelReadableSql, threadReadableSql } from "./readable-streams-sql.js";
import type { SqlQuery } from "./readable-streams-sql.js";
import { ActorTypeSchema, NotificationLevelSchema } from "./schemas.js";
import type { NotificationLevel, Principal } from "./schemas.js";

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

/**
 * The same for one actor in many streams. Reads its rows once, since a lookup for each stream adds
 * up over thousands of threads. `join` goes to the readable streams `rs`, and `sql` is the level.
 */
export const levelOfActorSql = (principal: Principal): SqlQuery & {
  readonly cte: string;
  readonly join: string;
} => ({
  cte: `actor_levels AS MATERIALIZED (
  SELECT ns.stream_id,
         MAX(ns.level) FILTER (WHERE ns.actor_id <> '') AS own,
         COALESCE(
           MAX(ns.level) FILTER (WHERE ns.actor_id = '' AND ns.actor_type <> ''),
           MAX(ns.level) FILTER (WHERE ns.actor_id = '' AND ns.actor_type = '')
         ) AS fallback
  FROM notification_settings ns
  WHERE ns.org_id = ? AND ns.actor_id IN (?, '')
    AND ns.actor_type IN ((SELECT type FROM actors WHERE id = ?), '')
  GROUP BY ns.stream_id
)`,
  params: [principal.orgId, principal.actorId, principal.actorId],
  join: `LEFT JOIN actor_levels in_stream ON in_stream.stream_id = rs.stream_id
  LEFT JOIN actor_levels in_channel ON in_channel.stream_id = rs.channel_id
  LEFT JOIN actor_levels in_org ON in_org.stream_id = ''`,
  sql: "COALESCE(in_stream.own, in_channel.own, in_org.own, in_stream.fallback, in_channel.fallback, in_org.fallback, 'all')",
});

const READERS_SQL = `readers AS (
  SELECT a.id, a.type
  FROM channels c
  INNER JOIN actors a ON a.org_id = c.org_id
  WHERE c.id = ? AND c.org_id = ? AND ${channelReadableSql("a.id")}
  UNION ALL
  SELECT a.id, a.type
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

const ACTOR_TYPES_SQL = ActorTypeSchema.literals.map((type) => `('${type}')`).join(",");

/**
 * The level of each reader `r`. Reads the settings of all readers at once, since a lookup for each
 * adds up over thousands.
 *
 * `IN` in a `CASE` is always a hash lookup. For a join, Postgres can compare every reader with
 * every setting while it has no statistics. `type_levels` is materialized, or it could look the
 * default of a type up again for every reader.
 */
const levelsOfReadersSql = ({
  orgId,
  streamId,
  actorIds,
}: NotifiedActorsQuery): SqlQuery & { readonly ctes: string } => {
  const named = actorIds ?? [];

  const ownLevels = NotificationLevelSchema.literals.map(
    (level) => `WHEN r.id IN (SELECT actor_id FROM own_levels WHERE level = '${level}') THEN '${level}'`,
  );

  return {
    ctes: `, stream AS (
  SELECT org_id, id AS stream_id, id AS channel_id FROM channels WHERE id = ? AND org_id = ?
  UNION ALL
  SELECT org_id, id AS stream_id, channel_id FROM threads WHERE id = ? AND org_id = ?
), own_levels AS (
  SELECT DISTINCT ON (ns.actor_id) ns.actor_id, ns.level
  FROM stream s
  INNER JOIN notification_settings ns
    ON ns.org_id = s.org_id AND ns.stream_id IN (s.stream_id, s.channel_id, '')
  WHERE ${actorIds === undefined ? "ns.actor_id <> ''" : isAnyOf("ns.actor_id", actorIds)}
  ORDER BY ns.actor_id, ns.stream_id = '', ns.stream_id <> s.stream_id
), type_levels AS MATERIALIZED (
  SELECT types.type, ${levelSql({
      orgId: "s.org_id",
      actorId: "''",
      actorType: "types.type",
      streamId: "s.stream_id",
      channelId: "s.channel_id",
    })} AS level
  FROM stream s CROSS JOIN (VALUES ${ACTOR_TYPES_SQL}) types(type)
)`,
    params: [streamId, orgId, streamId, orgId, ...named],
    sql: `CASE ${ownLevels.join(" ")} ELSE (SELECT level FROM type_levels WHERE type = r.type) END`,
  };
};

export const buildNotifiedActorsSql = (query: NotifiedActorsQuery): SqlQuery => {
  const { orgId, streamId, addressed, actorIds, limit, notificationLevel } = query;
  const params: SqlValue[] = [streamId, orgId, streamId, orgId];
  let level = { ctes: "", sql: "?::text" };

  if (notificationLevel === undefined) {
    const levels = levelsOfReadersSql(query);

    level = levels;
    params.push(...levels.params);
  } else {
    params.push(notificationLevel);
  }

  let sql = `WITH ${READERS_SQL}${level.ctes}
SELECT r.id FROM readers r
WHERE CASE ${level.sql} WHEN 'all' THEN TRUE WHEN 'mentions' THEN ${isAnyOf("r.id", addressed)} ELSE FALSE END`;

  params.push(...addressed);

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
