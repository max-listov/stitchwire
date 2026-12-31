export type UnixEndpointStat = {
  uid: number;
  gid: number;
  mode: number;
  isSocket(): boolean;
  isDirectory(): boolean;
};

/**
 * Verifies that both the target Unix socket and its parent directory belong to the current user
 * and forbid world access (and group access outside the user's primary group).
 */
export function isPrivateUnixEndpoint(
  socket: UnixEndpointStat,
  directory: UnixEndpointStat,
  identity = { uid: process.getuid?.(), gid: process.getgid?.() },
): boolean {
  return (
    identity.uid !== undefined &&
    identity.gid !== undefined &&
    socket.isSocket() &&
    directory.isDirectory() &&
    socket.uid === identity.uid &&
    directory.uid === identity.uid &&
    ((socket.mode & 0o070) === 0 || socket.gid === identity.gid) &&
    ((directory.mode & 0o070) === 0 || directory.gid === identity.gid) &&
    (socket.mode & 0o007) === 0 &&
    (directory.mode & 0o007) === 0
  );
}
