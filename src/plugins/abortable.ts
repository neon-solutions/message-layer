/** Rejects once `signal` aborts, also if `run` doesn't heed it. */
export const abortable = async <T>(
  signal: AbortSignal,
  run: () => Promise<T>,
): Promise<T> => {
  signal.throwIfAborted();

  const aborted = Promise.withResolvers<never>();

  const abort = (): void => {
    aborted.reject(signal.reason);
  };

  signal.addEventListener("abort", abort, { once: true });

  // In a function of its own, since `run` may also throw at once.
  const running = async (): Promise<T> => run();

  try {
    return await Promise.race([running(), aborted.promise]);
  } finally {
    signal.removeEventListener("abort", abort);
  }
};
