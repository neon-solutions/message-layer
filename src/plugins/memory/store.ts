import type { DbClient, SqlValue } from "../../db.js";
import type { PluginRuntimeContext } from "../../plugins.js";
import { PermissionError } from "../../types.js";
import type { Principal } from "../../types.js";
import { decodeSqlRows } from "../sql-decode.js";
import { MemoryRowSchema, isCurrentMemory, mapRow } from "./schemas.js";
import type { MemoryUnit } from "./schemas.js";

/** The memories `u` that `condition` holds for, without those whose messages changed. */
const loadUnits = async (
  db: DbClient,
  condition: string,
  params: readonly SqlValue[],
): Promise<MemoryUnit[]> => {
  const { rows } = await db.query(
    `SELECT u.*, CAST((SELECT json_agg(s.message_id ORDER BY s.created_at, s.message_id)
                         FROM memory_source_messages s WHERE s.memory_id = u.id) AS TEXT) AS source_message_ids
       FROM memory_units u WHERE ${isCurrentMemory("u.id")} AND ${condition}`,
    params,
  );

  return decodeSqlRows(MemoryRowSchema, rows, "memory_units").map((row) => mapRow(row));
};

export const listMemoriesOfStream = async (
  db: DbClient,
  orgId: string,
  streamId: string,
): Promise<MemoryUnit[]> =>
  loadUnits(db, "u.org_id=? AND u.source_stream_id=? ORDER BY u.created_at, u.id", [orgId, streamId]);

export const listPromotedMemories = async (db: DbClient, orgId: string): Promise<MemoryUnit[]> =>
  loadUnits(db, "u.org_id=? AND u.promoted=1 ORDER BY u.promoted_at, u.id", [orgId]);

export const loadMemories = async (
  db: DbClient,
  memoryIds: readonly string[],
): Promise<MemoryUnit[]> =>
  loadUnits(db, "u.id IN (SELECT jsonb_array_elements_text(CAST(? AS JSONB)))", [
    JSON.stringify(memoryIds),
  ]);

export const loadMemoryById = async (
  db: DbClient,
  orgId: string,
  memoryId: string,
): Promise<MemoryUnit | null> => {
  const [unit] = await loadMemories(db, [memoryId]);

  return unit === undefined || unit.orgId !== orgId ? null : unit;
};

export const assertActorInOrg = async (
  ctx: PluginRuntimeContext,
  principal: Principal,
): Promise<void> => {
  const row = await ctx.service.db.query("SELECT 1 FROM actors WHERE id=? AND org_id=?", [
    principal.actorId,
    principal.orgId,
  ]);

  if (row.rows.length === 0) {
    throw new PermissionError("actor is not in org");
  }
};
