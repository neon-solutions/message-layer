import type { ActorType } from "../../core/schemas.js";

export type MemoryMessage = {
  readonly id: string;
  readonly text: string;
  /** ISO 8601. */
  readonly createdAt: string;
  readonly author: { readonly id: string; readonly name: string; readonly type: ActorType };
};

export type DerivedMemory = {
  readonly text: string;
  /**
   * Each message that the text may repeat something of, at least one. When one of them is edited,
   * redacted or deleted, the memory goes too.
   */
  readonly sourceMessageIds: readonly string[];
};

/** Turns messages of one channel or thread, oldest first, into memories. The plugin stores them. */
export type MemoryEngine = {
  /** Names how memories are made. With another id, all are made again from the stored messages. */
  readonly id: string;
  /**
   * How many messages one `derive` call gets. Messages wait until there are `maxMessages` or
   * `maxChars` of them, or until the newest is `idleMs` old. A longer message is cut.
   */
  readonly batch: {
    readonly maxMessages: number;
    readonly maxChars: number;
    readonly idleMs: number;
  };
  /** What it throws is logged and tried again, so keep the text of messages out of the error. */
  readonly derive: (
    messages: readonly MemoryMessage[],
    signal: AbortSignal,
  ) => Promise<readonly DerivedMemory[]>;
};
