export { createPgliteDatabase } from "../db.js";

/** pgvector, from the version of PGlite that `createPgliteDatabase` runs. */
export { vector } from "@electric-sql/pglite/vector";

export type { PgliteDatabaseOptions } from "../db.js";

export type PgliteStorageDescriptor = {
  readonly adapter: "pglite";
  readonly path: string;
};

export const pglite = (path = "memory://default"): PgliteStorageDescriptor => ({
  adapter: "pglite",
  path,
});
