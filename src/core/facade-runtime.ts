import { Cause, Effect, Exit, ManagedRuntime, Option } from "effect";
import type { Layer } from "effect";
import { requireSinkNames } from "../audit/sinks.js";
import type { SqlDatabase } from "../db.js";
import { InProcessEventBus } from "../event-bus.js";
import type { EventBus } from "../event-bus.js";
import { DEFAULT_ARTIFACT_MAX_BYTES, InMemoryStorageAdapter } from "../storage.js";
import type { StorageAdapter } from "../storage.js";
import { AuditDeliveryService } from "./audit-delivery.js";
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
    requireSinkNames(options.audit?.sinks ?? []);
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
      audit: options.audit,
    });
    this.runtime = ManagedRuntime.make(this.layer);
  }

  /**
   * Sends the entries that the audit sinks don't have yet. A running server does it on its own. Hosts
   * that stop between requests call it on a schedule.
   */
  public async deliverAudit(): Promise<void> {
    await this.runEffect(Effect.flatMap(AuditDeliveryService, (svc) => svc.deliver));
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
