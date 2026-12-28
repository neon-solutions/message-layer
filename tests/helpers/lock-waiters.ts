import type { SqlDatabase } from "../../src/db.js";

export const lockWaiters = async (db: SqlDatabase): Promise<number> => {
  const { rows } = await db.query(
    "SELECT 1 FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND datname = current_database()",
  );
  return rows.length;
};
