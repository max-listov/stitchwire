import { z } from 'zod';
import { BrokerHealthContractSchema } from '../protocol/broker-health.ts';
import { SLUG_PATTERN } from '../protocol/identity.ts';
import { lazySchema } from '../protocol/lazy-schema.ts';

/*
 * A broker's whole health snapshot, read through the local agent over its own authenticated lane.
 * A broker gives the snapshot over HTTP only to a reader on its own machine; an application elsewhere
 * reads it here, with the agent's credential, and never holds that credential itself.
 */

const LaneIdSchema = lazySchema(() => z.string().regex(SLUG_PATTERN));

/** Which broker lane to ask, by the id this node's configuration gives it. */
export const LocalBrokerHealthRequestSchema = lazySchema(() =>
  z.strictObject({ lane: LaneIdSchema }),
);
export type LocalBrokerHealthRequest = z.infer<typeof LocalBrokerHealthRequestSchema>;

/**
 * Why there is no snapshot:
 *
 *   unknown-lane   this node's configuration names no such broker
 *   offline        the lane is not connected
 *   refused        the broker refused this node (an outer node is never given the fleet)
 *   failed         the lane did not answer in time or answered with something unreadable
 */
export const LocalBrokerHealthUnavailableReasonSchema = lazySchema(() =>
  z.enum(['unknown-lane', 'offline', 'refused', 'failed']),
);
export type LocalBrokerHealthUnavailableReason = z.infer<
  typeof LocalBrokerHealthUnavailableReasonSchema
>;

export const LocalBrokerHealthSchema = lazySchema(() =>
  z.discriminatedUnion('status', [
    z.strictObject({
      status: z.literal('read'),
      lane: LaneIdSchema,
      health: BrokerHealthContractSchema,
    }),
    z.strictObject({
      status: z.literal('unavailable'),
      lane: LaneIdSchema,
      reason: LocalBrokerHealthUnavailableReasonSchema,
      detail: z.string().max(512).nullable(),
    }),
  ]),
);
export type LocalBrokerHealth = z.infer<typeof LocalBrokerHealthSchema>;
