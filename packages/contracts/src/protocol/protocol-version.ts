import { z } from 'zod';

/**
 * Wire protocol version spoken between brokers and agents on the transport lane.
 *
 * Incremented ONLY when an incompatible wire contract change is introduced — ordinary releases
 * keep the same `WIRE_PROTOCOL_VERSION` so brokers and agents roll independently without a
 * fleet-wide disconnect window.
 */
export const WIRE_PROTOCOL_VERSION = 1;

/**
 * Lowest wire protocol version this broker still admits alongside `WIRE_PROTOCOL_VERSION`.
 *
 * When a breaking wire change bumps `WIRE_PROTOCOL_VERSION` from `N-1` to `N`, a transition
 * broker may hold `MIN_SUPPORTED_WIRE_PROTOCOL_VERSION = N-1` for one rolling release window.
 */
const MIN_SUPPORTED_WIRE_PROTOCOL_VERSION = 1;

export const ProtocolWindowSchema = z
  .strictObject({
    current: z.number().int().min(1).max(1_000_000),
    min: z.number().int().min(1).max(1_000_000),
  })
  .refine((window) => window.min <= window.current, {
    message: 'protocol window min must not exceed current',
  });
export type ProtocolWindow = z.infer<typeof ProtocolWindowSchema>;

/** Forward-compatible reader for `/health.protocol`: strips additive fields from newer brokers. */
export const ProtocolWindowReaderSchema = z
  .object({
    current: z.number().int().min(1).max(1_000_000),
    min: z.number().int().min(1).max(1_000_000),
  })
  .strip()
  .refine((window) => window.min <= window.current, {
    message: 'protocol window min must not exceed current',
  });

export const DEFAULT_WIRE_PROTOCOL_WINDOW: ProtocolWindow = {
  min: MIN_SUPPORTED_WIRE_PROTOCOL_VERSION,
  current: WIRE_PROTOCOL_VERSION,
};

/**
 * Sent point-to-point by the broker immediately after admitting a node so the agent learns the
 * broker's actual release version and protocol without assuming `brokerVersion === ownVersion`.
 */
export const BrokerWelcomeSchema = z.strictObject({
  brokerVersion: z.string().min(1).max(64),
  protocolVersion: z.number().int().min(1).max(1_000_000),
});
export type BrokerWelcome = z.infer<typeof BrokerWelcomeSchema>;

export function isProtocolVersionSupported(
  protocolVersion: number | undefined,
  window: ProtocolWindow = DEFAULT_WIRE_PROTOCOL_WINDOW,
): protocolVersion is number {
  return (
    protocolVersion !== undefined &&
    Number.isInteger(protocolVersion) &&
    protocolVersion >= window.min &&
    protocolVersion <= window.current
  );
}

/**
 * Canonical refusal detail written to broker audit when a node's protocol version falls outside
 * the broker's admitted window (including unversioned legacy handshakes).
 */
export function formatProtocolMismatchDetail(
  nodeVersion: string,
  nodeProtocol: number | undefined,
  brokerVersion: string,
  window: ProtocolWindow = DEFAULT_WIRE_PROTOCOL_WINDOW,
): string {
  const peerProtocol = nodeProtocol === undefined ? 'unversioned' : String(nodeProtocol);
  const range =
    window.min === window.current
      ? `${window.current}`
      : `${window.min}..${window.current}`;
  return `node runs ${nodeVersion} (protocol ${peerProtocol}), this broker runs ${brokerVersion} (protocol ${range})`;
}

/** Matches any `formatProtocolMismatchDetail` string for the named node and broker releases. */
export function isProtocolMismatchDetail(
  detail: string,
  nodeVersion: string,
  brokerVersion: string,
): boolean {
  const escapedNode = nodeVersion.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
  const escapedBroker = brokerVersion.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
  return new RegExp(
    `^node runs ${escapedNode} \\(protocol (?:unversioned|\\d+)\\), this broker runs ${escapedBroker} \\(protocol \\d+(?:\\.\\.\\d+)?\\)$`,
  ).test(detail);
}
