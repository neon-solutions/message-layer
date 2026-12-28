import type { Pool, PoolClient } from "pg";

const ignoreLoss = (): void => {
  // The next query on the connection fails and reports the loss.
};

const listenToClient = (client: PoolClient): void => {
  if (!client.listeners("error").includes(ignoreLoss)) {
    client.on("error", ignoreLoss);
  }
};

/**
 * The pool listens to its idle connections only, so one that is lost while it is in use would end
 * the process. "acquire" fires before the pool stops listening. The listener stays on a caller's
 * pool and covers its other users too.
 */
export const listenToBusyConnections = (pool: Pool): void => {
  if (!pool.listeners("acquire").includes(listenToClient)) {
    pool.on("acquire", listenToClient);
  }
};
