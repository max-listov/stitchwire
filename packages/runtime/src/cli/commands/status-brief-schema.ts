import { ProductBuildSchema, ProductServerSchema } from 'stitchkit/products';
import { z } from 'zod';
import { SEMVER } from '../../../../contracts/src/protocol/release.ts';

export const UpdateCeilingSchema = z.strictObject({
  /** The highest release this machine may be upgraded to now. */
  maxVersion: z.string().regex(SEMVER),
  reason: z.string().min(1),
});

export const BrokerReadingSchema = z.strictObject({
  lane: z.string(),
  /** Null when the broker did not answer or did not state a release this scheme can rank. */
  version: z.string().nullable(),
  /** Why `version` is null; absent when the broker answered. */
  error: z.string().optional(),
});

export const DaemonReadingSchema = z.strictObject({
  role: z.enum(['node', 'broker']),
  running: z.boolean(),
  /** The release the process runs, which differs from `version` until it restarts; null when stopped. */
  version: z.string().nullable(),
  /** Whether a node holds a lane to a broker; null for a broker and for a stopped node. */
  connected: z.boolean().nullable(),
});

export const BriefStatusSchema = z.strictObject({
  tool: z.literal('stitchwire'),
  /** The installed files. */
  version: z.string(),
  /** The running process; of two that differ, the one still behind. Null when none states a release. */
  daemonVersion: z.string().regex(SEMVER).nullable(),
  configured: z.boolean(),
  /** `running` only when every configured half answers. */
  daemonState: z.enum(['running', 'stopped', 'unconfigured', 'not-applicable']),
  /** Null when nothing limits an upgrade: a machine that is neither a node nor a broker yet. */
  update: UpdateCeilingSchema.nullable(),
  /** Whether these files came from a signed release or a working tree. */
  build: ProductBuildSchema,
  /** Brokers configured for this node: address and key presence, never the token itself. */
  servers: z.array(ProductServerSchema),
  /** One-sentence reason when unconfigured or when a configuration file cannot be read. */
  problem: z.string().min(1).optional(),
  /** The configured halves of the wire on this machine and what each process answered. */
  daemons: z.array(DaemonReadingSchema),
  /** What each of the node's brokers answered, in configuration order. */
  brokers: z.array(BrokerReadingSchema),
});

export type BriefStatus = z.infer<typeof BriefStatusSchema>;
export type BrokerReading = z.infer<typeof BrokerReadingSchema>;
export type DaemonReading = z.infer<typeof DaemonReadingSchema>;
