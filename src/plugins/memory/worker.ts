import { Effect, Schema, Semaphore } from "effect";
import type { SqlDatabase } from "../../db.js";
import type { PluginLogger, PluginRuntimeContext } from "../../plugins.js";
import { abortable } from "../abortable.js";
import { createRetry } from "../retry.js";
import type { Retry } from "../retry.js";
import type { DerivedMemory, MemoryEngine } from "./engine.js";
import { claimBatch, releaseBatch, storeMemories } from "./messages.js";
import type { Batch } from "./messages.js";

const CONCURRENT_BATCHES = 4;
const DERIVE_TIMEOUT_MS = 5 * 60_000;

export type MemoryWorker = {
  /** Call after messages of a stream started to wait. Doesn't wait for the work that starts. */
  readonly wake: (streamId: string) => void;
  readonly stop: () => Promise<void>;
};

type Lane = {
  running: Promise<void> | undefined;
  woken: boolean;
  timer: NodeJS.Timeout | undefined;
  /** How many messages to read at once. Less than a batch after one failed. */
  maxMessages: number;
  readonly retry: Retry;
};

type Reader = {
  readonly db: SqlDatabase;
  readonly runtime: PluginRuntimeContext["service"]["runtime"];
  readonly engine: MemoryEngine;
  readonly logger: PluginLogger;
  readonly onStored: (memoryIds: readonly string[]) => void;
};

const derive = async (
  engine: MemoryEngine,
  batch: Batch,
  stopped: AbortSignal,
): Promise<readonly DerivedMemory[]> => {
  if (batch.messages.length === 0) {
    return [];
  }

  const signal = AbortSignal.any([stopped, AbortSignal.timeout(DERIVE_TIMEOUT_MS)]);

  return abortable(signal, async () => engine.derive(batch.messages, signal));
};

/** Returns how long to wait for the next batch of the stream, or null if none is left. */
const readBatch = async (
  { db, engine, logger, onStored }: Reader,
  streamId: string,
  lane: Lane,
  stopped: AbortSignal,
): Promise<number | null> => {
  stopped.throwIfAborted();

  const next = await claimBatch(db, streamId, {
    id: engine.id,
    batch: { ...engine.batch, maxMessages: lane.maxMessages },
  });

  if (next.kind !== "batch") {
    return next.kind === "wait" ? next.ms : null;
  }

  const { batch } = next;

  try {
    const stored = await storeMemories(db, engine.id, batch, await derive(engine, batch, stopped));

    // Null if a message or the engine changed meanwhile. The next batch has the new text.
    if (stored === null) {
      await releaseBatch(db, batch);
    } else {
      onStored(stored);
    }

    lane.maxMessages = Math.min(lane.maxMessages * 2, engine.batch.maxMessages);
  } catch (error) {
    // One message can fail the whole batch, so look for it half by half. Alone it keeps its claim,
    // which lets the others go first.
    if (batch.read.length === 1 && !stopped.aborted) {
      throw error;
    }

    await releaseBatch(db, batch);
    stopped.throwIfAborted();
    lane.maxMessages = Math.ceil(batch.read.length / 2);
    logger(`[memory] ${batch.read.length} messages failed, reading fewer: ${String(error)}`);
  }

  return 0;
};

class MemoryBatchError extends Schema.TaggedError<
  MemoryBatchError,
  { readonly brand: unique symbol }
>()("MemoryBatchError", { cause: Schema.Unknown }) {}

/** Makes the waiting messages into memories, one batch of a stream after the other. */
export const createMemoryWorker = (reader: Reader): MemoryWorker => {
  const lanes = new Map<string, Lane>();
  const stopped = new AbortController();
  // Streams take turns by batch, so a long one doesn't hold up the others.
  const slots = Semaphore.makeUnsafe(CONCURRENT_BATCHES);

  const readStream = Effect.fn("memory.read_stream")(function* (streamId: string, lane: Lane) {
    const nextBatch = Effect.suspend(() => {
      lane.woken = false;

      return slots.withPermit(
        Effect.tryPromise({
          try: async () => readBatch(reader, streamId, lane, stopped.signal),
          catch: (cause) => MemoryBatchError.make({ cause }),
        }),
      );
    });

    const waitMs = yield* nextBatch.pipe(Effect.repeat({ while: (delay) => delay === 0 }));

    if (waitMs !== null && !stopped.signal.aborted) {
      lane.timer = setTimeout(() => {
        wake(streamId);
      }, waitMs).unref();
    }

    lane.retry.succeeded();
  });

  const run = (streamId: string, lane: Lane) =>
    readStream(streamId, lane).pipe(
      Effect.catchTag("MemoryBatchError", ({ cause }) =>
        Effect.sync(() => {
          if (stopped.signal.aborted) {
            return;
          }

          const seconds = lane.retry.later(() => {
            wake(streamId);
          });

          reader.logger(`[memory] reading stream ${streamId} failed, trying again in ${seconds} s: ${String(cause)}`);
        }),
      ),
      Effect.ensuring(
        Effect.sync(() => {
          lane.running = undefined;

          if (lane.woken) {
            wake(streamId);
          } else if (lane.timer === undefined && !lane.retry.waiting()) {
            lanes.delete(streamId);
          }
        }),
      ),
    );

  const wake = (streamId: string): void => {
    const lane = lanes.get(streamId) ?? {
      running: undefined,
      woken: false,
      timer: undefined,
      maxMessages: reader.engine.batch.maxMessages,
      retry: createRetry(),
    };

    lanes.set(streamId, lane);
    lane.woken = true;
    clearTimeout(lane.timer);
    lane.timer = undefined;

    if (!lane.retry.waiting() && !stopped.signal.aborted) {
      lane.running ??= reader.runtime.runPromise(run(streamId, lane));
    }
  };

  return {
    wake,
    async stop() {
      stopped.abort();

      for (const lane of lanes.values()) {
        clearTimeout(lane.timer);
        lane.retry.stop();
      }

      await Promise.all([...lanes.values()].map(async (lane) => lane.running));
    },
  };
};
