/** Null when it is longer than `maxBytes`. The rest isn't read then. */
export const readBody = async (
  body: AsyncIterable<Uint8Array> | null,
  maxBytes: number,
): Promise<Buffer | null> => {
  const chunks: Uint8Array[] = [];
  let size = 0;

  for await (const chunk of body ?? []) {
    size += chunk.byteLength;

    if (size > maxBytes) {
      return null;
    }

    chunks.push(chunk);
  }

  return Buffer.concat(chunks);
};

/**
 * One line without control characters, for names, logs and status. The cut can split an emoji: core
 * casts mentions to jsonb at startup, and Postgres refuses half of one there.
 */
export const toLine = (value: string, maxLength: number): string =>
  value
    .replaceAll(/[\p{C}\s]+/gu, " ")
    .trim()
    .slice(0, maxLength)
    .toWellFormed();
