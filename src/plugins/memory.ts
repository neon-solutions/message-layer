import { perServer } from "./per-server.js";
import { Effect, Exit, Predicate, Scope } from "effect";
import type { PluginRuntimeContext, ServerPlugin } from "../plugins.js";
import type { DomainEvent } from "../types.js";
import { deletedStreams } from "./deleted-streams.js";
import type { MemoryEngine } from "./memory/engine.js";
import {
  addMessage,
  catchUp,
  forgetMessage,
  forgetStreams,
  listWaitingStreams,
} from "./memory/messages.js";
import type { Forgotten } from "./memory/messages.js";
import { applyPromotion } from "./memory/promotion.js";
import { registerMemoryRoutes } from "./memory/routes.js";
import { MEMORY_SCHEMA, MEMORY_UNITS, notifyProviders } from "./memory/schemas.js";
import { sentenceMemory } from "./memory/sentences.js";
import { loadMemories } from "./memory/store.js";
import { createMemoryWorker } from "./memory/worker.js";
import { postgresSearch } from "./search/postgres.js";
import type { SearchIndexFactory } from "./search/search-index.js";
import { createWriteQueue } from "./write-queue.js";

export { registerMemoryIndexProvider } from "./memory/schemas.js";

export { sentenceMemory } from "./memory/sentences.js";

export type { DerivedMemory, MemoryEngine, MemoryMessage } from "./memory/engine.js";

export type {
  MemoryIndexEvent,
  MemoryIndexProvider,
  MemoryUnit,
} from "./memory/schemas.js";

export type { StreamType } from "../types.js";

export type MemoryPluginOptions = {
  /** Turns messages into memories. Default: `sentenceMemory()`, which needs no model. */
  readonly engine?: MemoryEngine;
  /** What finds and ranks memories. Default: `postgresSearch()`, keyword search on any Postgres. */
  readonly index?: SearchIndexFactory;
};

const deleted = async (memoryIds: readonly string[]): Promise<void> => {
  if (memoryIds.length > 0) {
    await notifyProviders({ kind: "delete", memoryIds });
  }
};

const start = Effect.fn("memory.start")(function* (
  ctx: PluginRuntimeContext,
  { engine = sentenceMemory(), index: createIndex = postgresSearch() }: MemoryPluginOptions,
) {
  const { bus, db, logger } = ctx;
  const missed = yield* Effect.promise(async () => catchUp(db, engine.id));

  const index = yield* Effect.acquireRelease(
    Effect.promise(async () => createIndex({ db, logger, table: MEMORY_UNITS })),
    (active) => Effect.promise(async () => active.dispose()),
  );

  const writes = createWriteQueue("memory", logger);

  const changed = async (memoryIds: readonly string[]): Promise<void> => {
    index.documentsChanged();

    const units = await loadMemories(db, memoryIds);

    await Promise.all(units.map(async (unit) => notifyProviders({ kind: "upsert", unit })));
  };

  /** On its own, since what changed them is done, and trying that again would tell nobody. */
  const tellChanged = (memoryIds: readonly string[]): void => {
    void writes.enqueue(async () => changed(memoryIds));
  };

  const worker = createMemoryWorker({
    db,
    runtime: ctx.service.runtime,
    engine,
    logger,
    onStored: tellChanged,
  });

  yield* Effect.addFinalizer(() => Effect.promise(async () => worker.stop()));
  yield* Effect.addFinalizer(() => Effect.promise(async () => writes.stop()));

  const forgot = async (streamId: string, forgotten: Forgotten): Promise<void> => {
    await deleted(forgotten.deleted);
    tellChanged(forgotten.kept);
    worker.wake(streamId);
  };

  const apply = async (event: DomainEvent): Promise<void> => {
    const { streamId, type } = event;
    const { messageId } = event.payload;

    if (type === "audit.logged") {
      await deleted(await forgetStreams(db, event.orgId, deletedStreams(event)));
    } else if (type === "memory.promoted" && streamId !== null) {
      await forgot(streamId, await applyPromotion(db, event));
    } else if (streamId !== null && Predicate.isString(messageId)) {
      if (type === "message.appended") {
        await addMessage(db, messageId);
        worker.wake(streamId);
      } else if (type === "message.edited" || type === "message.redacted") {
        await forgot(streamId, await forgetMessage(db, event.orgId, streamId, messageId));
      }
    }
  };

  registerMemoryRoutes(ctx, index);
  index.documentsChanged();
  yield* Effect.promise(async () => deleted(missed.deleted));
  yield* Effect.promise(async () => changed(missed.kept));

  yield* Effect.acquireRelease(
    Effect.sync(() => bus.subscribe(async (event) => writes.enqueue(async () => apply(event)))),
    (unsubscribe) => Effect.sync(unsubscribe),
  );

  const waiting = yield* Effect.promise(async () => listWaitingStreams(db));

  for (const streamId of waiting) {
    worker.wake(streamId);
  }
});

const makePlugin = (options: MemoryPluginOptions = {}): ServerPlugin => {
  let release: (() => Promise<void>) | undefined = undefined;

  return {
    name: "memory",
    schemaSql: { name: "memory", sql: MEMORY_SCHEMA },

    async setup(ctx) {
      const scope = Scope.makeUnsafe();
      const { runtime } = ctx.service;

      await runtime.runPromise(
        start(ctx, options).pipe(
          Scope.provide(scope),
          Effect.onError((cause) => Scope.close(scope, Exit.failCause(cause))),
        ),
      );

      release = async () => runtime.runPromise(Scope.close(scope, Exit.void));
    },

    async dispose() {
      const close = release;

      release = undefined;
      await close?.();
    },
  };
};

export const memoryPlugin = perServer(makePlugin);
