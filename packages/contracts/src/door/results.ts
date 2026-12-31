import { z } from 'zod';
import {
  EVENT_GAP_BOOT_MESSAGE,
  EVENT_GAP_RANGE_MESSAGE,
  EventAckSchema,
  EventGapFields,
  EventPayloadFields,
  eventGapBootTransitionIsExact,
  eventGapRangeIsOrdered,
  TopicNameSchema,
} from '../protocol/event.ts';
import { FailureSchema, RefusalFields } from '../protocol/failure.ts';
import { lazySchema } from '../protocol/lazy-schema.ts';
import { ResultFields, resultRefinement } from '../protocol/result.ts';
import {
  StreamChunkFields,
  StreamEndFields,
  StreamErrorFields,
} from '../protocol/stream.ts';
import { LocalVersionSchema } from './common.ts';
import { LocalEventSubscriptionStateSchema } from './event-lifecycle.ts';

/** A finished call, as the door reports it: the wire's result and the door version. */
export const LocalResultSchema = lazySchema(() =>
  z
    .object({ v: LocalVersionSchema, ...ResultFields })
    .strict()
    .superRefine(resultRefinement),
);
export type LocalResult = z.infer<typeof LocalResultSchema>;

export const LocalStreamChunkSchema = lazySchema(() =>
  z.object({ v: LocalVersionSchema, ...StreamChunkFields }).strict(),
);
export const LocalStreamEndSchema = lazySchema(() =>
  z.object({ v: LocalVersionSchema, ...StreamEndFields }).strict(),
);
export const LocalStreamErrorSchema = lazySchema(() =>
  z.object({ v: LocalVersionSchema, ...StreamErrorFields }).strict(),
);

export const LocalStreamEventSchema = lazySchema(() =>
  z.union([LocalStreamChunkSchema, LocalStreamEndSchema, LocalStreamErrorSchema]),
);
export type LocalStreamEvent = z.infer<typeof LocalStreamEventSchema>;

export const LocalEventFrameSchema = lazySchema(() =>
  z
    .object({ v: LocalVersionSchema, subscriptionId: z.uuid(), ...EventPayloadFields })
    .strict(),
);

/**
 * The door's gap: the wire's fields plus the door version, and the SAME two invariants.
 *
 * Derived, not copied: a gap built on the node, where nothing else validates it, could otherwise
 * reach a consumer with an inverted range or a `boot-change` carrying no successor.
 */
export const LocalEventGapSchema = lazySchema(() =>
  z
    .object({ v: LocalVersionSchema, ...EventGapFields })
    .strict()
    .refine(eventGapRangeIsOrdered, { message: EVENT_GAP_RANGE_MESSAGE })
    .refine(eventGapBootTransitionIsExact, { message: EVENT_GAP_BOOT_MESSAGE }),
);

export const LocalEventErrorSchema = lazySchema(() =>
  z
    .object({
      v: LocalVersionSchema,
      subscriptionId: z.uuid().nullable(),
      topic: TopicNameSchema,
      from: z.literal('broker'),
      failure: FailureSchema,
      ...RefusalFields,
      detail: z.string().max(4_096),
    })
    .strict(),
);

export const LocalEventDeliverySchema = lazySchema(() =>
  z.union([
    LocalEventSubscriptionStateSchema,
    LocalEventFrameSchema,
    LocalEventGapSchema,
    LocalEventErrorSchema,
  ]),
);
export type LocalEventDelivery = z.infer<typeof LocalEventDeliverySchema>;

/** Count of local subscriber queues that accepted vs dropped locally dispatched event frames. */
export const LocalEventDeliveryCountsSchema = lazySchema(() =>
  z
    .object({
      accepted: z.number().int().min(0),
      dropped: z.number().int().min(0),
    })
    .strict(),
);
export type LocalEventDeliveryCounts = z.infer<typeof LocalEventDeliveryCountsSchema>;

/**
 * The local door's publish answer: the wire `EventAck` plus additive local subscriber delivery
 * counts when the node reports offline local delivery outcomes. Wire `EventAckSchema` itself stays
 * strict and untouched so broker-to-node acks never carry node-local queue counts.
 */
export const LocalEventPublishResultSchema = lazySchema(() =>
  EventAckSchema.safeExtend({
    localDelivery: LocalEventDeliveryCountsSchema.optional(),
  }),
);
export type LocalEventPublishResult = z.infer<typeof LocalEventPublishResultSchema>;
