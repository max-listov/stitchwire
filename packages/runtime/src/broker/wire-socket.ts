import { bindRealtimeServer, createSocketIOServer } from 'stitchkit/server';
import { loadOnDemand } from '../../../contracts/src/protocol/load-on-demand.ts';
import {
  DEFAULT_WIRE_PROTOCOL_WINDOW,
  type ProtocolWindow,
} from '../../../contracts/src/protocol/protocol-version.ts';
import { HandshakeSchema } from '../../../contracts/src/protocol/rpc.ts';
import { wireContract } from '../../../contracts/src/realtime-contract.ts';
import type { BrokerConfig } from '../config/broker.ts';
import { wireLogger } from '../logger.ts';
import { LANE_FRAME_HEADER_BYTES } from '../transport/lane-codec.ts';
import { createLaneParser } from '../transport/lane-parser.ts';
import type { Audit } from './audit.ts';
import type { DeviceRegistry } from './devices.ts';
import { admitNode, isLoopbackHost, type StrandedNodes } from './handshake.ts';
import type { Registry } from './registry.ts';

/**
 * Per-connection unsent byte ceiling for slow broker peers (64 MiB), matching the broker's
 * per-caller admission (`maxServiceCallsPerCaller = 64` × 1 MiB response ceiling) while bounding
 * memory per slow connection. Exceeding it cuts the connection off at once, so the peer sees code
 * 1006 and connects again instead of missing frames it never hears of.
 */
const BROKER_UNSENT_LIMIT_BYTES = 64 * 1024 * 1024;

/**
 * The broker's socket: who may connect (the handshake admits only registered nodes), how large a
 * frame may be, and what happens to a payload that breaks its contract. Everything a node can say
 * is then typed by `wireContract`; routing the decisions is the connection's business.
 */
export async function openWireSocket(
  config: BrokerConfig,
  registry: Registry,
  devices: DeviceRegistry,
  stranded: StrandedNodes,
  audit: Audit,
  protocolWindow: ProtocolWindow = DEFAULT_WIRE_PROTOCOL_WINDOW,
  brokerVersion?: string,
) {
  const unsentExceeded = new Set<string>();
  const socket = await createSocketIOServer({
    /** The standalone artifact carries the Socket.IO peers it loads at runtime. */
    peers: {
      // load-on-demand: 75-146 ms to import, and only a broker opens this socket
      server: loadOnDemand(() => import('socket.io')),
      // load-on-demand: 10-14 ms to import, and only a broker opens this socket
      bunEngine: loadOnDemand(() => import('@socket.io/bun-engine')),
    },
    // No browser ever opens this socket — every client is a CLI process on a machine we own — so
    // there is no origin to allow. An empty list is the honest expression of that, not a gap.
    cors: { origin: [] },
    serverOptions: {
      // For the same reason nobody asks this port for the client a browser would load.
      serveClient: false,
      // Socket.IO defaults to a 1 MB frame. A legitimate answer — a long transcript — is bigger than
      // that, and the default failure mode is a dropped connection rather than an error, so the limit
      // is lifted on both ends and the truncation decision is made explicitly by the executor instead.
      maxHttpBufferSize: config.admission.maxFrameBytes + LANE_FRAME_HEADER_BYTES,
      parser: createLaneParser(config.admission.maxFrameBytes),
    },
    unsent: {
      limitBytes: BROKER_UNSENT_LIMIT_BYTES,
      onExceeded: (event) => {
        if (event.socketId !== undefined) unsentExceeded.add(event.socketId);
        wireLogger.warn('[wire] disconnected slow node on unsent byte limit', {
          node:
            event.identity !== undefined && 'nodeId' in event.identity
              ? event.identity.nodeId
              : null,
          socketId: event.socketId ?? null,
          transport: event.transport,
          unsentBytes: event.unsentBytes,
          limitBytes: event.limitBytes,
        });
      },
    },
    handshake: {
      schema: HandshakeSchema,
      verify: admitNode(
        registry,
        devices,
        audit,
        stranded,
        isLoopbackHost(config.host),
        protocolWindow,
        brokerVersion,
      ),
    },
  });

  const realtime = bindRealtimeServer(wireContract, socket, {
    onRejected: (event) => {
      // A payload that fails its own schema is a version mismatch or a forgery attempt. Either way
      // it is worth a line: silently dropping it is how a fleet-wide skew stays invisible for days.
      wireLogger.error('[wire] realtime event rejected', {
        direction: event.direction,
        event: event.event,
        error: event.error,
      });
      audit.write({
        kind: 'protocol-rejected',
        direction: event.direction,
        event: String(event.event),
      });
    },
  });
  return { socket, realtime, unsentExceeded };
}
