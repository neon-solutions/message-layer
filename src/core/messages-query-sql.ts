import { PARTS_JSON_SQL } from "./messages-parts-read.js";
import type { SqlValue } from "../db.js";
import type {
  ValidatedMessageQueryFilter,
  ValidatedQueryMessagesOptions,
  ValidatedUnreadSummaryOptions,
} from "./messages-query-validation.js";
import { levelOfActorSql } from "./notifications-sql.js";
import { buildReadableStreamsCte } from "./readable-streams-sql.js";
import type { SqlQuery } from "./readable-streams-sql.js";
import type { Principal, UnreadWatermark } from "./schemas.js";

type WhereBuild = {
  readonly clauses: string[];
  readonly params: SqlValue[];
};

const watermarkColumn = (unread: UnreadWatermark): string =>
  unread === "ack" ? "cur.last_ack_seq" : "cur.last_seen_seq";

const pushStreamPredicates = (
  filter: ValidatedMessageQueryFilter,
  clauses: string[],
  params: SqlValue[],
): void => {
  if (filter.streamIds !== undefined) {
    clauses.push(`rs.stream_id IN (${filter.streamIds.map(() => "?").join(",")})`);
    params.push(...filter.streamIds);
  }

  if (filter.channelId !== undefined) {
    clauses.push("rs.channel_id = ?");
    params.push(filter.channelId);
  }

  if (filter.streamTypes !== undefined) {
    clauses.push(`rs.stream_type IN (${filter.streamTypes.map(() => "?").join(",")})`);
    params.push(...filter.streamTypes);
  }
};

const pushAuthorPredicates = (
  principal: Principal,
  filter: ValidatedMessageQueryFilter,
  clauses: string[],
  params: SqlValue[],
): void => {
  if (filter.authorActorId !== undefined) {
    clauses.push("m.actor_id = ?");
    params.push(filter.authorActorId);
  }

  if (filter.excludeActorId !== undefined) {
    clauses.push("m.actor_id <> ?");
    params.push(filter.excludeActorId);
  }

  if (filter.excludeSelf) {
    clauses.push("m.actor_id <> ?");
    params.push(principal.actorId);
  }
};

const pushTimePredicates = (
  filter: ValidatedMessageQueryFilter,
  clauses: string[],
  params: SqlValue[],
): void => {
  if (filter.since !== undefined) {
    clauses.push("m.created_at >= ?");
    params.push(filter.since);
  }

  if (filter.until !== undefined) {
    clauses.push("m.created_at <= ?");
    params.push(filter.until);
  }
};

const pushTargetPredicates = (
  filter: ValidatedMessageQueryFilter,
  clauses: string[],
  params: SqlValue[],
): void => {
  if (filter.partTypes !== undefined) {
    const placeholders = filter.partTypes.map(() => "?").join(",");

    clauses.push(
      `EXISTS (SELECT 1 FROM message_parts mp WHERE mp.message_id = m.id AND mp.part_type IN (${placeholders}))`,
    );
    params.push(...filter.partTypes);
  }

  if (filter.mentionedActorId !== undefined) {
    clauses.push(
      "EXISTS (SELECT 1 FROM message_targets mt WHERE mt.org_id = m.org_id AND mt.message_id = m.id AND mt.target_kind = 'mention' AND mt.target_actor_id = ?)",
    );
    params.push(filter.mentionedActorId);
  }

  if (filter.commandOwnerActorId !== undefined || filter.commandName !== undefined) {
    const subClauses = [
      "mt.org_id = m.org_id",
      "mt.message_id = m.id",
      "mt.target_kind = 'command'",
    ];

    if (filter.commandOwnerActorId !== undefined) {
      subClauses.push("mt.target_actor_id = ?");
      params.push(filter.commandOwnerActorId);
    }

    if (filter.commandName !== undefined) {
      subClauses.push("mt.command_name = ?");
      params.push(filter.commandName);
    }

    clauses.push(`EXISTS (SELECT 1 FROM message_targets mt WHERE ${subClauses.join(" AND ")})`);
  }

  if (filter.targetActorId !== undefined) {
    clauses.push(
      "EXISTS (SELECT 1 FROM message_targets mt WHERE mt.org_id = m.org_id AND mt.message_id = m.id AND mt.target_actor_id = ?)",
    );
    params.push(filter.targetActorId);
  }
};

const buildWhereClauses = (
  principal: Principal,
  filter: ValidatedMessageQueryFilter,
  unread: UnreadWatermark | undefined,
): WhereBuild => {
  const clauses: string[] = ["m.org_id = ?"];
  const params: SqlValue[] = [principal.orgId];

  if (!filter.includeRedacted) {
    clauses.push("m.redacted = 0");
  }

  if (unread !== undefined) {
    clauses.push(`m.stream_seq > COALESCE(${watermarkColumn(unread)}, 0)`);
  }

  pushAuthorPredicates(principal, filter, clauses, params);
  pushTimePredicates(filter, clauses, params);
  pushTargetPredicates(filter, clauses, params);

  return { clauses, params };
};

/**
 * The streams the query is about, each with the principal's notification level. Materialized, or
 * Postgres would work the level out again for every place that reads it.
 */
const buildLeveledStreamsCte = (
  principal: Principal,
  options: ValidatedMessageQueryFilter,
): SqlQuery => {
  const readable = buildReadableStreamsCte(principal, options.scope);
  const streams: WhereBuild = { clauses: ["TRUE"], params: [] };

  pushStreamPredicates(options, streams.clauses, streams.params);

  const leveled = (level: string, joins: string): string => `leveled_streams AS MATERIALIZED (
  SELECT rs.stream_id, rs.stream_type, rs.channel_id, ${level} AS level
  FROM readable_streams rs
  ${joins}
  WHERE ${streams.clauses.join(" AND ")}
)`;

  if (options.notificationLevel !== undefined) {
    return {
      sql: `${readable.sql},\n${leveled("?::text", "")}`,
      params: [...readable.params, options.notificationLevel, ...streams.params],
    };
  }

  const own = levelOfActorSql(principal);

  return {
    sql: `${readable.sql},\n${own.cte},\n${leveled(own.sql, own.join)}`,
    params: [...readable.params, ...own.params, ...streams.params],
  };
};

/** Whether the level of the stream `rs` notifies the principal of the message `m`. */
const pushLevelPredicate = (principal: Principal, where: WhereBuild): void => {
  where.clauses.push(
    `(rs.level = 'all' OR (rs.level = 'mentions' AND EXISTS (SELECT 1 FROM message_targets mt WHERE mt.org_id = m.org_id AND mt.message_id = m.id AND mt.target_actor_id = ?)))`,
  );
  where.params.push(principal.actorId);
};

export const buildQueryMessagesSql = (
  principal: Principal,
  options: ValidatedQueryMessagesOptions,
): SqlQuery => {
  const where = buildWhereClauses(principal, options, options.unread);
  const byLevel = options.unread !== undefined || options.notificationLevel !== undefined;

  const cte = byLevel
    ? buildLeveledStreamsCte(principal, options)
    : buildReadableStreamsCte(principal, options.scope);

  if (byLevel) {
    pushLevelPredicate(principal, where);
  } else {
    pushStreamPredicates(options, where.clauses, where.params);
  }

  const params: SqlValue[] = [...cte.params];

  const cursorJoin =
    options.unread === undefined
      ? ""
      : "\nLEFT JOIN cursors cur ON cur.org_id = m.org_id AND cur.actor_id = ? AND cur.stream_id = m.stream_id";

  if (options.unread !== undefined) {
    params.push(principal.actorId);
  }

  params.push(...where.params);

  const allClauses = [...where.clauses];

  if (options.cursor !== undefined) {
    const op = options.order === "asc" ? ">" : "<";

    allClauses.push(`(m.created_at, m.stream_id, m.stream_seq) ${op} (?, ?, ?)`);
    params.push(options.cursor.createdAt, options.cursor.streamId, options.cursor.streamSeq);
  }

  const direction = options.order === "asc" ? "ASC" : "DESC";

  params.push(options.limit + 1);

  const sql = `WITH ${cte.sql}
SELECT m.id, m.stream_id, rs.stream_type, rs.channel_id, m.stream_seq, m.actor_id, m.created_at, m.redacted, m.redacted_at, m.edited_at,
  ${PARTS_JSON_SQL}
FROM messages m
INNER JOIN ${byLevel ? "leveled_streams" : "readable_streams"} rs ON rs.stream_id = m.stream_id${cursorJoin}
WHERE ${allClauses.join(" AND ")}
ORDER BY m.created_at ${direction}, m.stream_id ${direction}, m.stream_seq ${direction}
LIMIT ?`;

  return { sql, params };
};

export const buildUnreadSummarySql = (
  principal: Principal,
  options: ValidatedUnreadSummaryOptions,
): SqlQuery => {
  const cte = buildLeveledStreamsCte(principal, options);
  const where = buildWhereClauses(principal, options, options.unread);
  const col = watermarkColumn(options.unread);

  pushLevelPredicate(principal, where);

  const params: SqlValue[] = [
    ...cte.params,
    principal.orgId,
    principal.actorId,
    ...where.params,
    options.limit,
  ];

  const sql = `WITH ${cte.sql},
per_stream AS (
  SELECT rs.stream_id,
         rs.stream_type,
         rs.channel_id,
         COALESCE(${col}, 0)::int AS cursor_seq,
         unread.*
  FROM leveled_streams rs
  LEFT JOIN cursors cur ON cur.org_id = ? AND cur.actor_id = ? AND cur.stream_id = rs.stream_id
  CROSS JOIN LATERAL (
    SELECT COUNT(*)::int AS unread_count,
           MAX(m.stream_seq)::int AS latest_seq,
           MAX(m.created_at) AS latest_created_at
    FROM messages m
    WHERE m.stream_id = rs.stream_id AND ${where.clauses.join(" AND ")}
    HAVING COUNT(*) > 0
  ) unread
  WHERE rs.level <> 'none'
)
SELECT stream_id,
       stream_type,
       channel_id,
       cursor_seq,
       unread_count,
       latest_seq,
       latest_created_at,
       SUM(unread_count) OVER ()::int AS total_unread,
       COUNT(*) OVER ()::int AS total_streams
FROM per_stream
ORDER BY latest_created_at DESC, stream_id ASC
LIMIT ?`;

  return { sql, params };
};
