import type { EndpointStreamDescriptor } from 'stitchkit';
import { z } from 'zod';
import { defineContract } from '../define-contract.ts';
import { DOOR_MAX_FRAME_BYTES } from '../protocol/bounds.ts';
import { DOOR_ROUTE_SPEC } from './paths.ts';
import {
  LOCAL_PUBLISH_ENVELOPE_BYTES,
  LOCAL_STREAM_ENVELOPE_BYTES,
  LOCAL_SUBSCRIBE_ENVELOPE_BYTES,
} from './request-bounds.ts';
import {
  LocalEventPublishSchema,
  LocalEventSubscribeSchema,
  LocalStreamRequestSchema,
} from './requests.ts';
import {
  LocalEventDeliverySchema,
  LocalEventErrorSchema,
  LocalEventPublishResultSchema,
  LocalStreamEndSchema,
  LocalStreamErrorSchema,
  LocalStreamEventSchema,
} from './results.ts';
import {
  LocalStateEndSchema,
  LocalStateFrameSchema,
  LocalStateRequestSchema,
} from './state.ts';

/** Wire owns its frames; Kit owns framing, bounded parsing and terminal lifetime. */
function itemStream<T>(
  item: z.ZodType<T>,
  terminal: z.ZodType,
  maxFrameBytes = DOOR_MAX_FRAME_BYTES,
): EndpointStreamDescriptor<z.ZodType<T>> {
  return {
    item,
    terminal,
    format: 'ndjson',
    framing: 'item',
    completion: 'terminal',
    finalLine: 'require-newline',
    maxFrameBytes,
  };
}

export const streamDoorContract = defineContract(
  { prefix: DOOR_ROUTE_SPEC.stream.prefix, scope: 'public' },
  {
    stream: {
      method: 'POST',
      path: DOOR_ROUTE_SPEC.stream.paths.stream,
      desc: 'Bounded command stream',
      input: LocalStreamRequestSchema,
      maxJsonBodyBytes: LOCAL_STREAM_ENVELOPE_BYTES,
      stream: itemStream(
        LocalStreamEventSchema,
        z.union([LocalStreamEndSchema, LocalStreamErrorSchema]),
      ),
    },
  },
);
export const eventDoorContract = defineContract(
  { prefix: DOOR_ROUTE_SPEC.events.prefix, scope: 'public' },
  {
    /**
     * Publishing is described by the contract like every other door endpoint: `maxJsonBodyBytes`
     * is its byte ceiling, and the body reader and the refusal come with it.
     */
    publish: {
      method: 'POST',
      path: DOOR_ROUTE_SPEC.events.paths.publish,
      desc: 'Publish one bounded event on a declared topic',
      input: LocalEventPublishSchema,
      output: LocalEventPublishResultSchema,
      maxJsonBodyBytes: LOCAL_PUBLISH_ENVELOPE_BYTES,
    },
    subscribe: {
      method: 'POST',
      path: DOOR_ROUTE_SPEC.events.paths.subscribe,
      desc: 'Quiet live events with explicit gaps',
      input: LocalEventSubscribeSchema,
      maxJsonBodyBytes: LOCAL_SUBSCRIBE_ENVELOPE_BYTES,
      stream: itemStream(LocalEventDeliverySchema, LocalEventErrorSchema),
    },
  },
);

export const stateDoorContract = defineContract(
  { prefix: DOOR_ROUTE_SPEC.stream.prefix, scope: 'public' },
  {
    state: {
      method: 'POST',
      path: DOOR_ROUTE_SPEC.stream.paths.state,
      desc: 'Push stream of local door state snapshots on actual state changes',
      input: LocalStateRequestSchema,
      maxJsonBodyBytes: 1_024,
      stream: itemStream(LocalStateFrameSchema, LocalStateEndSchema),
    },
  },
);
