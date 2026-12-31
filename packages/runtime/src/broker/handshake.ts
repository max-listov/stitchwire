import type { z } from 'zod';
import type { DeviceRefusalReason } from '../../../contracts/src/device/contracts.ts';
import { nowIso } from '../../../contracts/src/protocol/identity.ts';
import {
  DEFAULT_WIRE_PROTOCOL_WINDOW,
  formatProtocolMismatchDetail,
  isProtocolVersionSupported,
  type ProtocolWindow,
} from '../../../contracts/src/protocol/protocol-version.ts';
import type { HandshakeSchema } from '../../../contracts/src/protocol/rpc.ts';
import { RELEASE_VERSION } from '../release-version.ts';
import type { Audit } from './audit.ts';
import type { WireIdentity } from './contracts.ts';
import { lookupPeerCountry } from './country.ts';
import type { DeviceRegistry } from './devices.ts';
import { canonicalAddress, type Registry } from './registry.ts';

/**
 * Nodes refused for their version, and the build each one brought.
 *
 * Bounded by the registered roster: a node id that is not registered never reaches the version
 * check, so this cannot grow past the fleet's own size. Entries are dropped the moment that node
 * connects successfully — a rollout that finished should leave no trace of the minute it took.
 */
export type StrandedNodes = Map<string, { version: string; at: string }>;

/**
 * The admission gate, as the framework's typed handshake: a socket that fails it never reaches the
 * contract layer, and the accepted identity lands in `socket.data` TYPED — no handler re-derives who
 * it is talking to from casts. Refusals are audited here because this is the only place that still
 * knows why.
 */
export function admitNode(
  registry: Registry,
  devices: DeviceRegistry,
  audit: Audit,
  stranded: StrandedNodes,
  /** The broker listens on loopback, behind the proxy that terminates TLS (`peerAddress`). */
  listensOnLoopback: boolean,
  /** Supported wire protocol window (`[min, current]`); injectable for `N` / `N-1` tests. */
  protocolWindow: ProtocolWindow = DEFAULT_WIRE_PROTOCOL_WINDOW,
  /** Effective broker release version; defaults to `RELEASE_VERSION` (injectable for mixed-release tests). */
  brokerVersion: string = RELEASE_VERSION,
  /** Offline IP-to-country lookup run once on admitted nodes; never exposed with the raw IP. */
  lookupCountry: (address: string | null) => Promise<string | null> = lookupPeerCountry,
): (
  parsed: z.infer<typeof HandshakeSchema>,
  context: { handshake: PeerHandshake },
) => Promise<WireIdentity | null> {
  return async (parsed, { handshake }) => {
    if (parsed.device !== undefined) {
      const turnAway = (reason: DeviceRefusalReason, detail: string): WireIdentity => {
        audit.write({ kind: 'connect-refused', nodeId: parsed.nodeId, detail });
        return { kind: 'refused-device', reason };
      };
      // Before the key: an invitation is spent only by a device that can stay.
      if (!isProtocolVersionSupported(parsed.protocolVersion, protocolWindow))
        return turnAway(
          'protocol',
          formatProtocolMismatchDetail(
            parsed.version,
            parsed.protocolVersion,
            brokerVersion,
            protocolWindow,
          ),
        );
      const admission = devices.admit(parsed.nodeId, parsed.token, parsed.device);
      return admission.ok
        ? {
            kind: 'device',
            nodeId: parsed.nodeId,
            version: parsed.version,
            protocolVersion: parsed.protocolVersion,
          }
        : turnAway(admission.reason, admission.detail);
    }
    const address = peerAddress(
      handshake.address,
      handshake.headers['x-forwarded-for'],
      listensOnLoopback,
    );
    const authentication = registry.authenticate(parsed.nodeId, parsed.token, address);
    if (!authentication.ok) {
      audit.write({
        kind: 'connect-refused',
        nodeId: parsed.nodeId,
        detail: authentication.detail,
      });
      return null;
    }
    // Protocol version governs wire admission (`N` / `N-1` rolling window); release version is
    // recorded on the connection so operators still see lagging builds on `/health` and `doctor`.
    if (!isProtocolVersionSupported(parsed.protocolVersion, protocolWindow)) {
      audit.write({
        kind: 'connect-refused',
        nodeId: parsed.nodeId,
        detail: formatProtocolMismatchDetail(
          parsed.version,
          parsed.protocolVersion,
          brokerVersion,
          protocolWindow,
        ),
      });
      // A refused handshake is the only observation of the build an incompatible node brought.
      stranded.set(parsed.nodeId, { version: parsed.version, at: nowIso() });
      return null;
    }
    stranded.delete(parsed.nodeId);
    const country = await lookupCountry(address);
    return {
      kind: 'node',
      nodeId: parsed.nodeId,
      serves: parsed.serves,
      version: parsed.version,
      protocolVersion: parsed.protocolVersion,
      country,
    };
  };
}

/** What the handshake gate reads of the connection besides its payload. */
export interface PeerHandshake {
  address: string | undefined;
  headers: Record<string, string | string[] | undefined>;
}

/** An address or listen host that only this machine can reach. */
export function isLoopbackHost(host: string): boolean {
  const value = canonicalAddress(host);
  return (
    value === 'localhost' ||
    value === '::1' ||
    /^127\.\d{1,3}\.\d{1,3}\.\d{1,3}$/.test(value)
  );
}

/**
 * Where a connection came from, as this broker can stand behind it.
 *
 * A peer on another machine is its own socket address, and anything it wrote in a header is ignored.
 * A peer on this machine is the reverse proxy in front of the broker — or a process with this
 * machine's authority — and the connection is attributed to the right-most `X-Forwarded-For` entry,
 * the one that proxy appended itself; every entry left of it was written by whoever opened the
 * connection and proves nothing. When the runtime does not report the socket address, a broker that
 * listens on loopback still knows the peer is local; one that listens elsewhere cannot tell, and the
 * origin is unknown (null). A local peer that forwarded nothing is unknown too — never the loopback
 * address, which would make every connection through a silent proxy look like this machine.
 */
export function peerAddress(
  socketAddress: string | undefined,
  forwardedFor: string | string[] | undefined,
  listensOnLoopback: boolean,
): string | null {
  const known =
    socketAddress === undefined || socketAddress.trim() === ''
      ? null
      : canonicalAddress(socketAddress);
  const local = known === null ? listensOnLoopback : isLoopbackHost(known);
  if (!local) return known;
  const header = Array.isArray(forwardedFor)
    ? forwardedFor.join(',')
    : (forwardedFor ?? '');
  const last = header
    .split(',')
    .map((entry) => entry.trim())
    .filter((entry) => entry !== '')
    .at(-1);
  return last === undefined ? null : canonicalAddress(last);
}
