/** Maps items one at a time, in order. */
export const mapInOrder = async <T, R>(
  items: readonly T[],
  fn: (item: T) => Promise<R>,
): Promise<R[]> => {
  const results: R[] = [];

  await items.reduce<Promise<void>>(async (previous, item) => {
    await previous;
    results.push(await fn(item));
  }, Promise.resolve());

  return results;
};
