import { constants } from 'node:crypto';
import tls, { type TLSSocket, type Server as TlsServer } from 'node:tls';
import {
  type DirectEndpoint,
  MAX_DIRECT_ENDPOINTS,
} from '../../../contracts/src/protocol/direct.ts';
import type { NodeId } from '../../../contracts/src/protocol/identity.ts';
import type { Audit } from '../broker/audit.ts';
import type { NodeConfig } from '../config/node.ts';
import { wireLogger } from '../logger.ts';
import { DIRECT_HANDSHAKE_TIMEOUT_MS } from './connection.ts';
import type { DirectIdentity } from './identity.ts';
import { type LocalInterface, resolveDirectBindHosts } from './network.ts';

/** Cap on concurrent unauthenticated inbound sockets awaiting TLS + `direct:hello`. */
const MAX_UNAUTHENTICATED_DIRECT_SOCKETS = 16;

export interface BoundDirectServer {
  readonly server: TlsServer;
  readonly endpoint: DirectEndpoint;
}

interface DirectTlsListenerOptions {
  readonly host: string;
  readonly port: number;
  readonly nodeId: NodeId;
  readonly identity: DirectIdentity;
  readonly handshakeTimeoutMs?: number;
  readonly audit?: Audit;
  readonly countUnauthenticated: () => number;
  readonly onRawSocketOpened: () => () => void;
  readonly onSecureSocket: (socket: TLSSocket) => void;
}

/**
 * Starts one mutual-TLS 1.3 direct listener bound to a single private LAN interface, enforcing
 * the pre-auth socket cap, pre-TLS ClientHello timeout, and `SSL_OP_NO_TICKET`.
 */
async function startDirectTlsListener(
  options: DirectTlsListenerOptions,
): Promise<{ readonly server: TlsServer; readonly endpoint: DirectEndpoint | null }> {
  const server = tls.createServer(
    {
      key: options.identity.key,
      cert: options.identity.cert,
      requestCert: true,
      rejectUnauthorized: false,
      // Disable TLS session tickets so every reconnect executes full CertificateVerify.
      secureOptions: constants.SSL_OP_NO_TICKET,
    },
    (socket) => options.onSecureSocket(socket),
  );

  server.on('connection', (rawSocket) => {
    if (options.countUnauthenticated() >= MAX_UNAUTHENTICATED_DIRECT_SOCKETS) {
      options.audit?.write({
        kind: 'direct-connect-refused',
        node: options.nodeId,
        remoteAddress: rawSocket.remoteAddress ?? 'unknown',
        reason: 'capacity',
        certPrefix: null,
        detail: 'unauthenticated direct socket cap reached',
      });
      rawSocket.destroy();
      return;
    }
    const release = options.onRawSocketOpened();
    // Destroy stalled pre-TLS TCP clients that never complete ClientHello within handshake timeout.
    rawSocket.setTimeout(
      options.handshakeTimeoutMs ?? DIRECT_HANDSHAKE_TIMEOUT_MS,
      () => {
        rawSocket.destroy();
      },
    );
    rawSocket.once('close', release);
  });

  server.on('tlsClientError', (error, socket) => {
    options.audit?.write({
      kind: 'direct-connect-refused',
      node: options.nodeId,
      remoteAddress: socket.remoteAddress ?? 'unknown',
      reason: 'protocol-error',
      certPrefix: null,
      detail: error.message,
    });
  });

  const endpoint = await new Promise<DirectEndpoint | null>((resolve, reject) => {
    const onError = (err: Error): void => {
      server.off('listening', onListening);
      reject(err);
    };
    const onListening = (): void => {
      server.off('error', onError);
      const addr = server.address();
      if (addr !== null && typeof addr === 'object') {
        resolve({ host: addr.address, port: addr.port });
      } else {
        resolve(null);
      }
    };
    server.once('error', onError);
    server.once('listening', onListening);
    server.listen(options.port, options.host);
  });

  return { server, endpoint };
}

/**
 * Reconciles active direct TLS listeners against the current private LAN interfaces: opens
 * listeners for newly appeared hosts, closes departed hosts, and caps at `MAX_DIRECT_ENDPOINTS`.
 */
export async function reconcileDirectListeners(options: {
  readonly config: NodeConfig;
  readonly interfaces: readonly LocalInterface[];
  readonly boundServers: Map<string, BoundDirectServer>;
  readonly identity: DirectIdentity;
  readonly initial: boolean;
  readonly isStopped: () => boolean;
  readonly handshakeTimeoutMs?: number;
  readonly audit?: Audit;
  readonly countUnauthenticated: () => number;
  readonly onRawSocketOpened: () => () => void;
  readonly onSecureSocket: (socket: TLSSocket) => void;
}): Promise<{ readonly changed: boolean; readonly listening: DirectEndpoint[] }> {
  const { config, boundServers } = options;
  const desiredHosts = resolveDirectBindHosts(
    config.direct.bind,
    config.direct.allowLoopback,
    options.interfaces,
  ).slice(0, MAX_DIRECT_ENDPOINTS);
  const desiredSet = new Set(desiredHosts);
  let changed = false;

  for (const [host, bound] of [...boundServers.entries()]) {
    if (desiredSet.has(host)) continue;
    boundServers.delete(host);
    changed = true;
    // The port is free at once. `close` reports only after the last connection ends, and one over an
    // address that is gone may never end: waiting here would keep the next address from opening.
    bound.server.close();
  }

  for (const host of desiredHosts) {
    if (boundServers.has(host) || options.isStopped()) continue;
    try {
      const { server, endpoint } = await startDirectTlsListener({
        host,
        port: config.direct.port,
        nodeId: config.nodeId,
        identity: options.identity,
        handshakeTimeoutMs: options.handshakeTimeoutMs,
        audit: options.audit,
        countUnauthenticated: options.countUnauthenticated,
        onRawSocketOpened: options.onRawSocketOpened,
        onSecureSocket: options.onSecureSocket,
      });
      if (options.isStopped()) {
        server.close();
        break;
      }
      if (endpoint !== null) {
        boundServers.set(host, { server, endpoint });
        changed = true;
      } else {
        server.close();
      }
    } catch (error) {
      if (options.initial && config.direct.bind !== 'lan') throw error;
      wireLogger.warn('[wire:direct] skipped unavailable direct bind host', {
        node: config.nodeId,
        host,
        port: config.direct.port,
        error,
      });
    }
  }

  const listening = [...boundServers.values()]
    .map((entry) => entry.endpoint)
    .slice(0, MAX_DIRECT_ENDPOINTS);
  return { changed, listening };
}
