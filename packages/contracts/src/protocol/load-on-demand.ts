/**
 * Cache a lazy module import at an explicit operation boundary so heavy optional modules
 * (such as `socket.io`, `@socket.io/bun-engine`, CLI commands, or file-transfer helpers)
 * load only when first needed and at most once.
 */
export function loadOnDemand<T>(load: () => Promise<T>): () => Promise<T> {
  let pending: Promise<T> | undefined;
  return () => {
    pending ??= load().catch((error: unknown) => {
      pending = undefined;
      throw error;
    });
    return pending;
  };
}
