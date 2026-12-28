const FIRST_MS = 1000;
const LONGEST_MS = 60_000;

/** Runs something again after it failed, and waits longer after each failure in a row. */
export type Retry = {
  readonly waiting: () => boolean;
  /** Returns how many seconds from now `run` starts. */
  readonly later: (run: () => void) => number;
  readonly succeeded: () => void;
  readonly stop: () => void;
};

export const createRetry = (): Retry => {
  let delayMs = FIRST_MS;
  let timer: NodeJS.Timeout | undefined = undefined;

  return {
    waiting: () => timer !== undefined,
    later(run) {
      const waitMs = delayMs;

      delayMs = Math.min(delayMs * 2, LONGEST_MS);
      timer = setTimeout(() => {
        timer = undefined;
        run();
      }, waitMs).unref();

      return waitMs / 1000;
    },
    succeeded() {
      delayMs = FIRST_MS;
    },
    stop() {
      clearTimeout(timer);
    },
  };
};
