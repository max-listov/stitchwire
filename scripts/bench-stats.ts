/** The middle of a set of samples, by its length. Refuses an empty set and a non-finite value:
 *  a missing measurement must fail the benchmark, never sort into the middle as NaN. */
export function median(values: readonly number[]): number {
  if (values.length === 0) throw new Error('median of no samples');
  if (!values.every(Number.isFinite))
    throw new Error('median over a missing or non-finite sample');
  const sorted = [...values].sort((a, b) => a - b);
  const middle = Math.floor(sorted.length / 2);
  // An odd set has one middle; an even one has two, and the median is their mean.
  const central = sorted.slice(sorted.length % 2 === 1 ? middle : middle - 1, middle + 1);
  return central.reduce((sum, value) => sum + value, 0) / central.length;
}
