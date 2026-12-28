import type { MemoryEngine } from "./engine.js";

const FILLER_PHRASES = new Set([
  "ok", "okay", "thanks", "thank you", "ty", "lol", "haha", "hey", "hi",
  "hello", "yes", "no", "yeah", "yep", "nope", "got it", "cool", "+1", "lgtm",
]);

const isFiller = (text: string): boolean =>
  text.length <= 2 || FILLER_PHRASES.has(text.toLowerCase());

/** A short message as it is, a long one by sentence. */
const split = (text: string): string[] => {
  const normalized = text.replaceAll(/\s+/gu, " ").trim();

  return normalized.length <= 280 ? [normalized] : normalized.split(/(?<=[.!?])\s+/gu);
};

/** Remembers what was written, word for word. No model is involved. */
export const sentenceMemory = (): MemoryEngine => ({
  id: "sentences",
  batch: { maxMessages: 200, maxChars: 1_000_000, idleMs: 0 },
  derive: async (messages) =>
    messages.flatMap((message) =>
      split(message.text)
        .filter((text) => !isFiller(text))
        .map((text) => ({ text, sourceMessageIds: [message.id] })),
    ),
});
