import { z } from 'zod';
import { lazySchema } from './lazy-schema.ts';

export const StreamTerminalReasonSchema = lazySchema(() =>
  z.enum([
    'completed',
    'cancelled',
    'timeout',
    'limit',
    'slow-consumer',
    'disconnect',
    'unsupported',
    'error',
  ]),
);
export type StreamTerminalReason = z.infer<typeof StreamTerminalReasonSchema>;

/** Non-completed stream terminal reasons carried by `ServiceFailureOutcome.streamEndReason`. */
export const NonCompletedStreamTerminalReasonSchema = lazySchema(() =>
  StreamTerminalReasonSchema.exclude(['completed']),
);
export type NonCompletedStreamTerminalReason = z.infer<
  typeof NonCompletedStreamTerminalReasonSchema
>;
