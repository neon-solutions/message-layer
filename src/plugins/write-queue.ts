import type { PluginLogger } from "../plugins.js";
import { createRetry } from "./retry.js";
import type { Retry } from "./retry.js";

export type WriteQueue = {
  /**
   * Runs `write` after the ones before it, and again later if it fails. So it has to take its source
   * as it is by then, or it undoes what came after it.
   */
  readonly enqueue: (write: () => Promise<void>) => Promise<void>;
  /** Waits for the writes that were enqueued, and drops the ones to try again. */
  readonly stop: () => Promise<void>;
};

export const createWriteQueue = (name: string, logger: PluginLogger): WriteQueue => {
  const retries = new Set<Retry>();
  let stopped = false;
  let queue: Promise<void> = Promise.resolve();

  const run = async (write: () => Promise<void>, retry: Retry): Promise<void> => {
    try {
      await write();
      retries.delete(retry);
    } catch (error) {
      if (stopped) {
        return;
      }

      retries.add(retry);

      const seconds = retry.later(() => void add(write, retry));

      logger(`[${name}] update failed, trying again in ${seconds} s: ${String(error)}`);
    }
  };

  const add = async (write: () => Promise<void>, retry: Retry): Promise<void> => {
    queue = queue.then(async () => run(write, retry));
    await queue;
  };

  return {
    async enqueue(write) {
      await add(write, createRetry());
    },
    async stop() {
      stopped = true;

      for (const retry of retries) {
        retry.stop();
      }

      await queue;
    },
  };
};
