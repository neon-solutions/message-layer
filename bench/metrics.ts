/** Whether all of `gold` is in the first `k` of `ranked`. */
export const recallAll = (ranked: readonly string[], gold: ReadonlySet<string>, k: number): number => {
  const top = new Set(ranked.slice(0, k));

  return [...gold].every((id) => top.has(id)) ? 1 : 0;
};

/** Whether any of `gold` is in the first `k` of `ranked`. */
export const recallAny = (ranked: readonly string[], gold: ReadonlySet<string>, k: number): number =>
  ranked.slice(0, k).some((id) => gold.has(id)) ? 1 : 0;

export const ndcg = (ranked: readonly string[], gold: ReadonlySet<string>, k: number): number => {
  const discount = (rank: number): number => 1 / Math.log2(rank + 2);
  const dcg = ranked.slice(0, k).reduce((sum, id, rank) => sum + (gold.has(id) ? discount(rank) : 0), 0);
  const ideal = Array.from({ length: Math.min(gold.size, k) }, (_, rank) => discount(rank));

  return dcg / ideal.reduce((sum, value) => sum + value, 0);
};

export const mean = (values: readonly number[]): number =>
  values.reduce((sum, value) => sum + value, 0) / values.length;

export const percentile = (values: readonly number[], p: number): number =>
  values.toSorted((a, b) => a - b).at(Math.min(values.length - 1, Math.floor(values.length * p))) ?? 0;
