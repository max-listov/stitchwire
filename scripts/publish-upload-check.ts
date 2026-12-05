/**
 * Verify uploaded GitHub release assets against the sealed candidate manifest with bounded
 * concurrency so verifying 14+ assets avoids serial round-trips without losing fail-closed checks.
 */
export type PublishedDigestResult = { digest: string } | { problem: string };

const DEFAULT_VERIFY_CONCURRENCY = 6;

export async function verifyUploadedAssets(
  names: readonly string[],
  expected: ReadonlyMap<string, string>,
  fetchDigest: (name: string) => Promise<PublishedDigestResult>,
  concurrency = DEFAULT_VERIFY_CONCURRENCY,
): Promise<void> {
  // Refuse any unlisted asset before starting network downloads.
  for (const name of names) {
    if (!expected.has(name)) {
      throw new Error(`unexpected release asset: ${name}`);
    }
  }
  if (names.length === 0) return;

  const limit = Math.max(1, Math.min(Math.floor(concurrency), names.length));
  let cursor = 0;
  let failure: Error | undefined;

  const workers = Array.from({ length: limit }, async () => {
    while (failure === undefined) {
      const index = cursor;
      cursor += 1;
      const name = names[index];
      if (name === undefined) return;
      try {
        const result = await fetchDigest(name);
        if ('problem' in result) {
          failure ??= new Error(`${name}: ${result.problem}`);
          return;
        }
        if (expected.get(name) !== result.digest) {
          failure ??= new Error(`uploaded ${name} differs from candidate`);
          return;
        }
      } catch (error) {
        failure ??= error instanceof Error ? error : new Error(String(error));
        return;
      }
    }
  });

  await Promise.all(workers);
  if (failure !== undefined) throw failure;
}
