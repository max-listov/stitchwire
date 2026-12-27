import { io, type ManagerOptions, type SocketOptions } from 'socket.io-client';
import { laneParser } from './lane-parser.ts';
import { laneTls } from './pinned.ts';

/** Wire owns the packet codec; StitchKit owns connection lifecycle and contract validation. */
export async function loadLanePeer(certificate?: string) {
  return {
    io: (url: string, options: Partial<ManagerOptions & SocketOptions>) =>
      io(url, { ...options, ...laneTls(certificate), parser: laneParser }),
  };
}
