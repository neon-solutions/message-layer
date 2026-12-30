import { Cause, Exit, ManagedRuntime, Option } from "effect";
import type { Effect, Layer } from "effect";
import type { SqlDatabase } from "../db.js";
import { InProcessEventBus } from "../event-bus.js";
import type { EventBus } from "../event-bus.js";
import { DEFAULT_ARTIFACT_MAX_BYTES, InMemoryStorageAdapter } from "../storage.js";
import type { StorageAdapter } from "../storage.js";
import { toBoundaryError } from "./errors.js";
import type { MessageLayerDomainError } from "./errors.js";
import { buildMessageLayerLive } from "./layer.js";
import type { MessageLayerServices } from "./layer.js";
import type { MessageLayerOptions } from "./types.js";

/** Runs the services of a message layer for callers with promises. */
export class MessageLayerRuntime {
  public readonly db: SqlDatabase;

  public readonly bus: EventBus;

  public readonly storage: StorageAdapter;

  public readonly maxArtifactBytes: number;

  public readonly layer: Layer.Layer<MessageLayerServices>;

  public readonly runtime: ManagedRuntime.ManagedRuntime<MessageLayerServices, never>;

  constructor(db: SqlDatabase, options: MessageLayerOptions = {}) {
    this.db = db;
    this.bus = options.bus ?? new InProcessEventBus();
    this.storage = options.storage ?? new InMemoryStorageAdapter();
    this.maxArtifactBytes = options.maxArtifactBytes ?? DEFAULT_ARTIFACT_MAX_BYTES;
    this.layer = buildMessageLayerLive(db, {
      bus: this.bus,
      storage: this.storage,
      maxArtifactBytes: this.maxArtifactBytes,
      now: options.now,
      id: options.id,
    });
    this.runtime = ManagedRuntime.make(this.layer);
  }

  public async dispose(): Promise<void> {
    await this.runtime.dispose();
  }

  public async runEffect<A>(
    effect: Effect.Effect<A, MessageLayerDomainError, MessageLayerServices>,
  ): Promise<A> {
    const exit = await this.runtime.runPromiseExit(effect);

    if (Exit.isSuccess(exit)) {
      return exit.value;
    }

    const typed = Cause.findErrorOption(exit.cause);

    if (Option.isSome(typed)) {
      throw toBoundaryError(typed.value);
    }

    const defect = Cause.squash(exit.cause);

    throw defect instanceof Error ? defect : new Error(String(defect));
  }
}
