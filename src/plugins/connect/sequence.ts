export const mapInOrder = async <T, R>(
  items: readonly T[],
  fn: (item: T, index: number) => Promise<R>,
): Promise<R[]> => {
  const results: R[] = [];

  await items.reduce<Promise<void>>(async (previous, item, index) => {
    await previous;
    results.push(await fn(item, index));
  }, Promise.resolve());

  return results;
};
