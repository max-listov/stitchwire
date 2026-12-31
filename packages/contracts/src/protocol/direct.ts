import { z } from 'zod';
import { FleetSerialSchema } from '../fleet/identity.ts';
import { MAX_NODES } from './bounds.ts';
import { NodeIdSchema } from './identity.ts';
import { lazySchema } from './lazy-schema.ts';
import { Sha256Schema } from './paths.ts';

/** Maximum private LAN endpoints one node may announce to a broker or cache for a peer. */
export const MAX_DIRECT_ENDPOINTS = 8;

/**
 * SHA-256 hex digest of a node's permanent DER-encoded X.509 certificate (`createOwnCertificate`).
 * Used as the sole peer identity pin on direct LAN mTLS connections.
 */
export const DirectCertSha256Schema = lazySchema(() => Sha256Schema);

/** One private listening address (`host:port`) advertised as an untrusted routing hint. */
export const DirectEndpointSchema = lazySchema(() =>
  z
    .object({
      host: z.string().min(2).max(64),
      port: z.number().int().min(1).max(65_535),
    })
    .strict(),
);
export type DirectEndpoint = z.infer<typeof DirectEndpointSchema>;

/** Inner node -> broker: private LAN endpoints currently listened on for direct mTLS peers. */
export const DirectAnnounceSchema = lazySchema(() =>
  z
    .object({
      endpoints: z.array(DirectEndpointSchema).max(MAX_DIRECT_ENDPOINTS),
    })
    .strict(),
);

/** Broker -> protocol-2 inner nodes: current direct routing hints for one or more inner nodes. */
export const DirectPeerHintsSchema = lazySchema(() =>
  z
    .object({
      peers: z
        .record(NodeIdSchema, z.array(DirectEndpointSchema).max(MAX_DIRECT_ENDPOINTS))
        .refine((peers) => Object.keys(peers).length <= MAX_NODES, {
          message: `direct hints carry at most ${MAX_NODES} peers`,
        }),
    })
    .strict(),
);
export type DirectPeerHints = z.infer<typeof DirectPeerHintsSchema>;

/** Direct mTLS peer -> peer: mandatory bidirectional greeting before the lane becomes ready. */
export const DirectHelloSchema = lazySchema(() =>
  z
    .object({
      protocolVersion: z.literal(2),
      nodeId: NodeIdSchema,
      fleetSerial: FleetSerialSchema.nullable(),
      serves: z.boolean(),
    })
    .strict(),
);
export type DirectHello = z.infer<typeof DirectHelloSchema>;

/** Direct mTLS liveness probe sent after idle silence or during active in-flight work. */
export const DirectPingSchema = lazySchema(() =>
  z
    .object({
      id: z.string().min(1).max(64),
    })
    .strict(),
);

export const DirectPongSchema = lazySchema(() =>
  z
    .object({
      id: z.string().min(1).max(64),
    })
    .strict(),
);

/** One peer's direct-lane state as reported by `stitchwire status`. */
export const DirectPeerStatusSchema = lazySchema(() =>
  z
    .object({
      nodeId: NodeIdSchema,
      state: z.enum(['ready', 'connecting', 'idle', 'backoff']),
      endpoint: DirectEndpointSchema.nullable(),
      source: z.enum(['broker', 'cache', 'mdns', 'inbound']).nullable(),
      rttMs: z.number().nonnegative().nullable(),
      fleetSerial: FleetSerialSchema.nullable(),
      lastError: z.string().max(256).nullable(),
    })
    .strict(),
);
export type DirectPeerStatus = z.infer<typeof DirectPeerStatusSchema>;

/** Direct LAN listener and peer summary embedded in `LocalStatus` when direct mode is enabled. */
export const DirectStatusSchema = lazySchema(() =>
  z
    .object({
      enabled: z.boolean(),
      listening: z.array(DirectEndpointSchema).max(MAX_DIRECT_ENDPOINTS),
      certSha256: DirectCertSha256Schema.nullable(),
      peers: z.array(DirectPeerStatusSchema).max(MAX_NODES),
    })
    .strict(),
);
export type DirectStatus = z.infer<typeof DirectStatusSchema>;
