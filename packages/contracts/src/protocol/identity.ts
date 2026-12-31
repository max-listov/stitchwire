import { z } from 'zod';
import { lazySchema } from './lazy-schema.ts';

/** A lowercase slug of at most 32 characters: how nodes, lanes and signing keys are named. */
export const SLUG_PATTERN = /^[a-z0-9][a-z0-9-]{0,31}$/;

export const NodeIdSchema = lazySchema(() =>
  z.string().regex(SLUG_PATTERN, 'node id must be a lowercase slug (alpha, worker-1)'),
);
export type NodeId = z.infer<typeof NodeIdSchema>;

/**
 * Which side of the fleet's trust boundary a node's machine stands on.
 *
 * An `inner` node runs on a machine only the fleet's operator can enter: it sees the roster and
 * presence, and calls whatever its grants allow. An `outer` node runs on a machine other people can
 * enter too: it publishes its own topics and answers the calls inner nodes are granted, and it learns
 * nothing about the rest of the fleet and calls nobody. The zone is the operator's statement about
 * the machine; nothing a node sends can change it.
 */
export const NodeZoneSchema = lazySchema(() => z.enum(['inner', 'outer']));
export type NodeZone = z.infer<typeof NodeZoneSchema>;

/** A literal IPv4 or IPv6 address — the one fact about a connection its peer cannot copy with a file. */
export const IpAddressSchema = lazySchema(() => z.union([z.ipv4(), z.ipv6()]));
export type IpAddress = z.infer<typeof IpAddressSchema>;

/** Distinct literal IP addresses binding a node credential on brokers. */
export const IpAddressesSchema = lazySchema(() =>
  z
    .array(IpAddressSchema)
    .min(1)
    .max(16)
    .refine(
      (values) => new Set(values).size === values.length,
      'addresses must be unique',
    ),
);

/** Brokers one node dials at most: each is a lane it authenticates on and keeps connected. */
export const MAX_NODE_BROKERS = 8;

/** A command a node declares and a broker grant names: one slug-like name, never a pattern. */
export const CommandNameSchema = lazySchema(() =>
  z
    .string()
    .min(1)
    .max(128)
    .regex(
      /^[a-z0-9][a-z0-9._-]*$/,
      'a command is named by a lowercase slug (a-z, 0-9, ".", "_", "-"), never a pattern',
    ),
);

/** Wall-clock label only, not a cross-host latency measurement. */
export function nowIso(): string {
  return new Date().toISOString();
}
