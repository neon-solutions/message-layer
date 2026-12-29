import type { DomainEvent, EventType } from "./types.js";

export type EventListener = (event: DomainEvent) => void | Promise<void>;

export type EventBusFilter = {
  readonly orgId?: string;
  readonly streamId?: string | null;
  readonly types?: readonly EventType[];
};

export type EventBus = {
  readonly publish: (event: DomainEvent) => void;
  readonly subscribe: (listener: EventListener, filter?: EventBusFilter) => () => void;
};

const matchesFilter = (filter: EventBusFilter | undefined, event: DomainEvent): boolean => {
  if (filter === undefined) {
    return true;
  }

  if (filter.orgId !== undefined && filter.orgId.length > 0 && filter.orgId !== event.orgId) {
    return false;
  }

  if (filter.streamId !== undefined && filter.streamId !== event.streamId) {
    return false;
  }

  if (filter.types !== undefined && !filter.types.includes(event.type)) {
    return false;
  }

  return true;
};

type Subscription = {
  readonly fn: EventListener;
  readonly filter: EventBusFilter | undefined;
  readonly order: number;
};

/**
 * In-process pub/sub bus. Listener errors are isolated and logged so a misbehaving
 * subscriber (e.g. a plugin hook) never disrupts domain mutations or other listeners.
 */
export class InProcessEventBus implements EventBus {
  private readonly listeners = new Set<Subscription>();
  private readonly byStream = new Map<string | null | undefined, Set<Subscription>>();
  private nextOrder = 0;
  private readonly logger: (message: string) => void;

  constructor(logger: (message: string) => void = () => undefined) {
    this.logger = logger;
  }

  private async runAsyncListener(promise: Promise<void>): Promise<void> {
    try {
      await promise;
    } catch (error) {
      const msg = error instanceof Error ? error.message : String(error);

      this.logger(`[event-bus] listener error: ${msg}`);
    }
  }

  private *mergeListeners(
    plugins: ReadonlySet<Subscription> | undefined,
    local: ReadonlySet<Subscription> | undefined,
  ): Iterable<Subscription> {
    const next = this.nextOrder;

    // Plugins and stream listeners run in registration order. A callback may
    // unsubscribe another listener or register a new one during this publish.
    const globalListeners = plugins ?? [];
    const streamListeners = local ?? [];
    const current = [...globalListeners, ...streamListeners].toSorted((a, b) => a.order - b.order);

    for (const entry of current) {
      if (this.listeners.has(entry)) {
        yield entry;
      }
    }

    if (this.nextOrder !== next) {
      for (const entry of this.listeners) {
        if (entry.order >= next) {
          yield entry;
        }
      }
    }
  }

  publish(event: DomainEvent): void {
    const plugins = this.byStream.get(undefined);
    const local = this.byStream.get(event.streamId);

    // With most listeners on this stream, a direct scan costs less than a merge.
    const listeners =
      (plugins?.size ?? 0) + (local?.size ?? 0) >= this.listeners.size / 2
        ? this.listeners
        : this.mergeListeners(plugins, local);

    for (const entry of listeners) {
      if (!matchesFilter(entry.filter, event)) {
        continue;
      }

      try {
        const out = entry.fn(event);

        if (out instanceof Promise) {
          void this.runAsyncListener(out);
        }
      } catch (error) {
        const msg = error instanceof Error ? error.message : String(error);

        this.logger(`[event-bus] listener error: ${msg}`);
      }
    }
  }

  subscribe(listener: EventListener, filter?: EventBusFilter): () => void {
    const entry = { fn: listener, filter, order: this.nextOrder };
    const key = filter?.streamId;
    const bucket = this.byStream.get(key) ?? new Set<Subscription>();

    this.nextOrder += 1;
    this.listeners.add(entry);
    bucket.add(entry);
    this.byStream.set(key, bucket);

    return () => {
      if (this.listeners.delete(entry)) {
        bucket.delete(entry);

        if (bucket.size === 0) {
          this.byStream.delete(key);
        }
      }
    };
  }

  listenerCount(): number {
    return this.listeners.size;
  }
}
