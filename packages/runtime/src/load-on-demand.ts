/**
 * A module loaded when an operation first needs it. Kept for what is slow to load and not needed by
 * every command: `socket.io` takes 75-146 ms to import and `@socket.io/bun-engine` 10-14 ms, against
 * 200-300 ms for a whole `stitchwire --version`, and only a broker ever opens that socket.
 */
export function loadOnDemand<T>(load: () => Promise<T>): () => Promise<T> {
  return load;
}
