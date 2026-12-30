import type { SqlValue } from "../db.js";
import type { MessageQueryScope, Principal } from "./schemas.js";

export type SqlQuery = {
  readonly sql: string;
  readonly params: SqlValue[];
};

const channelMemberSql = (actor: string): string =>
  `EXISTS (SELECT 1 FROM memberships mem WHERE mem.org_id = c.org_id AND mem.actor_id = ${actor} AND mem.channel_id = c.id)`;

const threadMemberSql = (actor: string): string =>
  `EXISTS (SELECT 1 FROM memberships mem WHERE mem.org_id = t.org_id AND mem.actor_id = ${actor} AND mem.channel_id = t.channel_id)`;

/** Whether the actor that the SQL expression names can read the channel `c`. */
export const channelReadableSql = (actor: string): string =>
  `(c.visibility = 'public' OR ${channelMemberSql(actor)})`;

/** The same for the thread `t` in the channel `c`. */
export const threadReadableSql = (actor: string): string =>
  `((t.visibility = 'public' AND c.visibility = 'public') OR ${threadMemberSql(actor)})`;

export const buildReadableStreamsCte = (principal: Principal, scope: MessageQueryScope): SqlQuery => {
  const channelAccess = (scope === "member" ? channelMemberSql : channelReadableSql)("?");
  const threadAccess = (scope === "member" ? threadMemberSql : threadReadableSql)("?");

  const sql = `readable_streams AS (
  SELECT c.id AS stream_id, 'channel'::text AS stream_type, c.id AS channel_id
  FROM channels c
  WHERE c.org_id = ? AND ${channelAccess}
  UNION ALL
  SELECT t.id AS stream_id, 'thread'::text AS stream_type, t.channel_id AS channel_id
  FROM threads t
  INNER JOIN channels c ON c.id = t.channel_id AND c.org_id = t.org_id
  WHERE t.org_id = ? AND ${threadAccess}
)`;

  return {
    sql,
    params: [principal.orgId, principal.actorId, principal.orgId, principal.actorId],
  };
};
