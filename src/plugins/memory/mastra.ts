import { randomUUID } from "node:crypto";
import { InMemoryDB, InMemoryMemory } from "@mastra/core/storage";
import { ObservationalMemory } from "@mastra/memory/processors";
import type { ObservationalMemoryConfig } from "@mastra/memory/processors";
import type { DerivedMemory, MemoryEngine, MemoryMessage } from "./engine.js";

export type MastraMemoryOptions = {
  /** Any Mastra model, such as `"openai/gpt-5-mini"` or `{ id, url, apiKey }`. */
  readonly model: Exclude<ObservationalMemoryConfig["model"], undefined>;
  /** Names the model and prompt. A new name makes the memories again. Default: `"observations"`. */
  readonly id?: string;
  readonly batch?: Partial<MemoryEngine["batch"]>;
};

const INSTRUCTION = `Several people and agents talk in this conversation. Each message starts with the name of
its author. Write who said, wants or did something by that name instead of "User" or "Assistant".
Each observation is read alone, without the others, so name what it is about.`;

/** `Date: May 30, 2023`, which holds for the observations below it. */
const DATE = /^\s*Date:\s*(?<date>.+?)\s*$/u;

/** `* 🔴 (17:31) Ada graduated in Business Administration.` */
const OBSERVATION = /^[*-]\s*(?:[\p{Extended_Pictographic}\uFE0F]+\s*)?(?:\((?<time>\d{1,2}:\d{2})\)\s*)?(?<text>.+)$/u;

/** One text per observation, with its date and with the lines that belong to it. */
export const splitObservations = (group: string): string[] => {
  const observations: string[] = [];
  let date = "";

  for (const line of group.split("\n")) {
    const last = observations.at(-1);

    if (DATE.test(line)) {
      date = line.replace(DATE, "$<date>");
    } else if (OBSERVATION.test(line)) {
      const when = `${date} ${line.replace(OBSERVATION, "$<time>")}`.trim();
      const text = line.replace(OBSERVATION, "$<text>");

      observations.push(when.length > 0 ? `${when}: ${text}` : text);
    } else if (last !== undefined && line.trim().length > 0) {
      observations.splice(-1, 1, `${last}\n${line.replace(/^[\s*>-]+/u, "")}`);
    }
  }

  return observations;
};

const toMastraMessage = (threadId: string, resourceId: string, message: MemoryMessage) => {
  // Mastra puts messages of the same minute right after each other.
  const text = `${message.author.name}: ${message.text}\n`;

  return {
    id: message.id,
    threadId,
    resourceId,
    role: message.author.type === "human" ? ("user" as const) : ("assistant" as const),
    createdAt: new Date(message.createdAt),
    content: { format: 2 as const, parts: [{ type: "text" as const, text }], content: text },
  };
};

/**
 * Mastra's Observational Memory: a model writes down what is worth keeping of a conversation as
 * dated observations. Needs `@mastra/core` and `@mastra/memory`.
 */
export const mastraMemory = (options: MastraMemoryOptions): MemoryEngine => ({
  id: `mastra/${options.id ?? "observations"}`,
  batch: { maxMessages: 50, maxChars: 24_000, idleMs: 10 * 60_000, ...options.batch },

  async derive(messages, signal) {
    const threadId = randomUUID();
    const resourceId = threadId;
    const storage = new InMemoryMemory({ db: new InMemoryDB() });
    const memories: DerivedMemory[] = [];
    const sourceMessageIds = messages.map((message) => message.id);

    const observer = new ObservationalMemory({
      storage,
      model: options.model,
      // Reports each group of observations below.
      retrieval: { vector: true },
      observation: { instruction: INSTRUCTION, bufferTokens: false },
      // A reflection would mix what came from different messages.
      reflection: { observationTokens: Number.MAX_SAFE_INTEGER },
      onIndexObservations: async ({ text }) => {
        memories.push(
          ...splitObservations(text).map((observation) => ({ text: observation, sourceMessageIds })),
        );
      },
    });

    const now = new Date();

    await storage.saveThread({
      thread: { id: threadId, resourceId, title: "", createdAt: now, updatedAt: now, metadata: {} },
    });
    // Otherwise Mastra writes times in the time zone of the server.
    await storage.initializeObservationalMemory({
      threadId,
      resourceId,
      scope: "thread",
      config: {},
      observedTimezone: "UTC",
    });

    try {
      await observer.observe({
        threadId,
        resourceId,
        messages: messages.map((message) => toMastraMessage(threadId, resourceId, message)),
        force: true,
        abortSignal: signal,
      });
    } catch (error) {
      // This one quotes the answer, so it can't be the cause either: the plugin logs what is thrown.
      if (error instanceof Error && error.message.includes("degenerate output")) {
        // oxlint-disable-next-line preserve-caught-error
        throw new Error("the model of mastraMemory answered with the same text over and over, twice");
      }

      throw error;
    }

    return memories;
  },
});
