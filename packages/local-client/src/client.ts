import type { z } from 'zod';
import { LocalBrokerHealthRequestSchema } from '../../contracts/src/door/broker-health.ts';
import {
  LocalDeviceInviteRequestSchema,
  LocalDeviceInviteSchema,
  LocalDeviceListRequestSchema,
  LocalDeviceListSchema,
  LocalDeviceRevokeRequestSchema,
  LocalDeviceRevokeSchema,
} from '../../contracts/src/door/devices.ts';
import {
  LocalCallSchema,
  LocalEventPublishSchema,
  LocalEventSubscribeSchema,
  LocalStreamRequestSchema,
} from '../../contracts/src/door/requests.ts';
import { PEER_TIMEOUT_MS, PeerRequestSchema } from '../../contracts/src/peer-contract.ts';
import {
  MAX_STREAM_TIMEOUT_MS,
  MAX_STREAM_TOTAL_BYTES,
} from '../../contracts/src/protocol/bounds.ts';
import {
  type ServiceCall,
  ServiceCallSchema,
} from '../../contracts/src/service/contracts.ts';
import type { ServiceClientTrace } from '../../contracts/src/service/diagnostics.ts';
import { DEFAULT_BROKER_HEALTH_MAX_BYTES } from './broker-health.ts';
import { BrokerHealthResultSchema } from './contracts.ts';
import { DOOR } from './door-paths.ts';
import { localError, WireClientError } from './errors.ts';
import { eventSequence } from './event-sequence.ts';
import { createFeed, type WireFeed } from './feed.ts';
import { createFollow, type FollowItem, type FollowOptions } from './follow.ts';
import {
  createFollowState,
  type FollowStateItem,
  type FollowStateOptions,
} from './follow-state.ts';
import { ClientSession } from './operation.ts';
import {
  ClientOptionsSchema,
  COMMAND_RESULT_GRACE_MS,
  type RequestOptions,
  requestInput,
  STREAM_TERMINAL_GRACE_MS,
  type WireClientOptions,
} from './options.ts';
import {
  CallResultSchema,
  type EventFlowItem,
  type EventItem,
  PeerResultSchema,
  PublishResultSchema,
  readEventItem,
  readStreamItem,
  ServiceResultReaderSchema,
  StatusResultSchema,
  type StreamItem,
} from './readers.ts';
import { emitTrace } from './trace.ts';
import { unary } from './unary.ts';

export type CallRequest = z.input<typeof LocalCallSchema>;
export type StreamRequest = z.input<typeof LocalStreamRequestSchema>;
export type PublishRequest = z.input<typeof LocalEventPublishSchema>;
export type SubscribeRequest = z.input<typeof LocalEventSubscribeSchema>;
export type PeerRequest = z.input<typeof PeerRequestSchema>;
export type BrokerHealthRequest = z.input<typeof LocalBrokerHealthRequestSchema>;
export type DeviceInviteRequest = z.input<typeof LocalDeviceInviteRequestSchema>;
export type DeviceListRequest = z.input<typeof LocalDeviceListRequestSchema>;
export type DeviceRevokeRequest = z.input<typeof LocalDeviceRevokeRequestSchema>;
export interface ServiceRequestOptions extends RequestOptions {
  /** Called before validation/admission/dispatch so an outer deadline can retain correlation. */
  onTrace?: (trace: ServiceClientTrace) => void;
}

type DefaultTimeoutMode = 'client' | 'node';

function createWireClientWithTimeoutMode(
  options: WireClientOptions,
  defaultTimeout: DefaultTimeoutMode,
) {
  const config = requestInput(ClientOptionsSchema, options);
  const session = new ClientSession(config);
  /**
   * The feed's item type follows the option that produces the extra frames.
   *
   * Three signatures rather than one conditional type, because the conditional forms all get one of
   * the five cases wrong, and the wrong one is the dangerous direction. Measured before writing
   * this: with `subscribe<T extends SubscribeRequest>`, `T['lifecycle']` on a request that OMITS
   * the key resolves through the constraint to `boolean | undefined`, so the common case never
   * narrows at all; and a form keyed on `T extends { lifecycle: true }` narrows a variable of type
   * `boolean`, which is the type lying about what can arrive at runtime.
   *
   * Overloads answer all five: absent and literal `false` narrow, literal `true` widens, and both
   * "a boolean whose value is unknown here" and "a whole SubscribeRequest value" fall through to
   * the last signature and widen. Narrow only where it is provable; widen wherever it is not.
   */
  function subscribe(
    input: SubscribeRequest & { lifecycle: true },
    options?: RequestOptions,
  ): WireFeed<EventItem>;
  function subscribe(
    input: SubscribeRequest & { lifecycle?: false },
    options?: RequestOptions,
  ): WireFeed<EventFlowItem>;
  function subscribe(
    input: SubscribeRequest,
    options?: RequestOptions,
  ): WireFeed<EventItem>;
  function subscribe(
    input: SubscribeRequest,
    options: RequestOptions = {},
  ): WireFeed<EventItem> {
    const request = requestInput(LocalEventSubscribeSchema, input);
    const sequence = eventSequence(request.topic, request.resume);
    const lifecycle = request.lifecycle === true;
    return createFeed(
      session,
      DOOR.subscribe,
      request,
      (value) => {
        const item = sequence(readEventItem(value));
        /**
         * Makes the narrowed type true by CONSTRUCTION rather than by agreement with the server.
         * Three layers already gate these frames on the request, so this refuses nothing a healthy
         * peer sends; what it removes is the one way the narrow type could become a lie — a frame
         * the caller never asked for, delivered anyway, into code that no longer has a branch for
         * it. A protocol violation is not a data condition, so it refuses rather than drops.
         */
        if (!lifecycle && item.kind === 'subscription') {
          throw new WireClientError(
            'invalid-response',
            'Wire sent a subscription lifecycle frame to a feed that did not request one',
            'unknown',
          );
        }
        return item;
      },
      (item) => item.kind === 'error',
      options.signal,
      undefined,
      lifecycle
        ? (item) =>
            item.kind === 'subscription' && item.frame.subscriptionState === 'ready'
        : undefined,
    );
  }
  return {
    async invokeService(input: ServiceCall, options: ServiceRequestOptions = {}) {
      const traceId = input.traceId ?? crypto.randomUUID();
      emitTrace(options.onTrace, { traceId, phase: 'start' });
      let result: z.output<typeof ServiceResultReaderSchema>;
      try {
        const parsed = requestInput(ServiceCallSchema, { ...input, traceId });
        result = await unary(
          session,
          DOOR.invokeService,
          parsed,
          ServiceResultReaderSchema,
          {
            traceId,
            timeoutMs: parsed.timeoutMs,
            signal: options.signal,
            versioned: true,
          },
        );
      } catch (error) {
        const failure = localError(error, 'not-sent');
        // Every `start` gets its `result`: a caller pairing the two sees a call that ended, not one
        // still open, and how it was cancelled when the door said so.
        const origin = failure.metadata.cancellationOrigin;
        emitTrace(options.onTrace, {
          traceId,
          phase: 'result',
          ...(origin === undefined ? {} : { cancellationOrigin: origin }),
        });
        throw new WireClientError(failure.code, failure.message, failure.delivery, {
          ...failure.metadata,
          traceId,
        });
      }
      emitTrace(options.onTrace, {
        traceId,
        phase: 'result',
        diagnostics: result.outcome.diagnostics,
        ...(result.outcome.status === 'failure'
          ? { cancellationOrigin: result.outcome.cancellationOrigin }
          : {}),
      });
      return { ...result, traceId };
    },
    call(input: CallRequest, options: RequestOptions = {}) {
      const parsed = requestInput(LocalCallSchema, input);
      const deferToNode = defaultTimeout === 'node' && parsed.timeoutMs === undefined;
      const { timeoutMs: explicitTimeoutMs, ...withoutTimeout } = parsed;
      const timeoutMs = deferToNode ? undefined : (explicitTimeoutMs ?? config.timeoutMs);
      const request =
        timeoutMs === undefined ? withoutTimeout : { ...withoutTimeout, timeoutMs };
      // When deferring to the local agent's `defaultTimeoutMs` (bounded by `MAX_STREAM_TIMEOUT_MS`
      // in `NodeConfigSchema`), the local door backstop must sit past the maximum legal node
      // default plus result grace so a node configured above 30s is not cut off by the CLI client
      // even when connecting solely via `STITCHWIRE_AGENT_SOCKET` without `node.json`.
      return unary(session, DOOR.call, request, CallResultSchema, {
        timeoutMs: (timeoutMs ?? MAX_STREAM_TIMEOUT_MS) + COMMAND_RESULT_GRACE_MS,
        signal: options.signal,
        versioned: true,
      });
    },
    status(options: RequestOptions = {}) {
      return unary(session, DOOR.status, undefined, StatusResultSchema, {
        timeoutMs: config.openTimeoutMs,
        signal: options.signal,
        versioned: true,
      });
    },
    /**
     * Push-based stream of local door state snapshots: emits the current state on connect and a
     * new complete snapshot only when agent state changes, reconnecting automatically across agent
     * restarts with explicit `door-unavailable` notifications while the door is away.
     *
     * Peer departure (`nodes[].online === false` or empty `nodes[].lanes`) is an advisory hint,
     * never a fencing or takeover right: a partitioned or sleeping machine can still be alive.
     * Leaving one broker lane shrinks `nodes[].lanes` without marking the peer offline while
     * another lane still sees it. Broker restarts are distinguished from peer departures by the
     * lane transitioning through `connected: false` / `presence: 'disconnected'` and returning
     * with a newer `observingSince` and `departure: null`.
     */
    followState(options: FollowStateOptions = {}): WireFeed<FollowStateItem> {
      return createFollowState(session, options);
    },
    peerObservation(input: PeerRequest, options: RequestOptions = {}) {
      return unary(
        session,
        DOOR.peerObservation,
        requestInput(PeerRequestSchema, input),
        PeerResultSchema,
        {
          timeoutMs: PEER_TIMEOUT_MS + config.openTimeoutMs,
          signal: options.signal,
          versioned: true,
        },
      );
    },
    /**
     * A broker's whole health snapshot, read by the local agent over its own lane to that broker.
     * A broker answers `/health` in full only on its own machine; this is how an application
     * elsewhere reads the roster without holding a node credential.
     */
    brokerHealth(input: BrokerHealthRequest, options: RequestOptions = {}) {
      return unary(
        session,
        DOOR.brokerHealth,
        requestInput(LocalBrokerHealthRequestSchema, input),
        BrokerHealthResultSchema,
        {
          timeoutMs: config.timeoutMs,
          signal: options.signal,
          versioned: false,
          maxBytes: DEFAULT_BROKER_HEALTH_MAX_BYTES,
        },
      );
    },
    /**
     * The phones and tablets that may call this machine. Each belongs to one broker of its node, and
     * the declaration of a service says what a device may do in it. Any machine a device may call
     * lists it and may revoke it.
     */
    devices: {
      /** A one-time invitation; `link` is the text of the QR code to show, and a secret until used. */
      invite(input: DeviceInviteRequest = {}, options: RequestOptions = {}) {
        return unary(
          session,
          DOOR.inviteDevice,
          requestInput(LocalDeviceInviteRequestSchema, input),
          LocalDeviceInviteSchema,
          { timeoutMs: config.timeoutMs, signal: options.signal, versioned: false },
        );
      },
      /** The devices of every lane, or of the one named: then no other broker is waited for. */
      list(input: DeviceListRequest = {}, options: RequestOptions = {}) {
        const { lane } = requestInput(LocalDeviceListRequestSchema, input);
        const query = lane === undefined ? '' : `?${new URLSearchParams({ lane })}`;
        return unary(
          session,
          `${DOOR.listDevices}${query}`,
          undefined,
          LocalDeviceListSchema,
          { timeoutMs: config.timeoutMs, signal: options.signal, versioned: false },
        );
      },
      /** Ends the device's connection now and refuses its key from then on. */
      revoke(input: DeviceRevokeRequest, options: RequestOptions = {}) {
        return unary(
          session,
          DOOR.revokeDevice,
          requestInput(LocalDeviceRevokeRequestSchema, input),
          LocalDeviceRevokeSchema,
          { timeoutMs: config.timeoutMs, signal: options.signal, versioned: false },
        );
      },
    },
    publish(input: PublishRequest, options: RequestOptions = {}) {
      return unary(
        session,
        DOOR.publish,
        requestInput(LocalEventPublishSchema, input),
        PublishResultSchema,
        {
          timeoutMs: config.timeoutMs,
          signal: options.signal,
          versioned: false,
          maxBytes: 16 * 1024,
        },
      );
    },
    stream(input: StreamRequest, options: RequestOptions = {}) {
      const parsed = requestInput(LocalStreamRequestSchema, input);
      const deferToNode = defaultTimeout === 'node' && parsed.timeoutMs === undefined;
      const { timeoutMs: explicitTimeoutMs, ...withoutTimeout } = parsed;
      const timeoutMs = deferToNode ? undefined : (explicitTimeoutMs ?? config.timeoutMs);
      const request =
        timeoutMs === undefined ? withoutTimeout : { ...withoutTimeout, timeoutMs };
      // When deferring to the local agent's `defaultTimeoutMs` (bounded by `MAX_STREAM_TIMEOUT_MS`
      // in `NodeConfigSchema`), the local stream backstop sits past the maximum legal node default
      // plus terminal grace so the agent's own timeout terminal arrives first.
      const durationMs = (timeoutMs ?? MAX_STREAM_TIMEOUT_MS) + STREAM_TERMINAL_GRACE_MS;
      let streamId: string | undefined;
      let nextSeq = 0;
      let bytes = 0;
      let receivedChunk = false;
      return createFeed(
        session,
        DOOR.stream,
        request,
        (value): StreamItem => {
          const item = readStreamItem(value);
          streamId ??= item.frame.streamId;
          if (streamId !== item.frame.streamId)
            throw new WireClientError(
              'invalid-response',
              'Wire stream identity changed',
              'unknown',
            );
          if (item.kind === 'chunk') {
            receivedChunk = true;
            if (item.frame.from !== parsed.to || item.frame.seq !== nextSeq++)
              throw new WireClientError(
                'invalid-response',
                'Wire stream source or sequence changed',
                'unknown',
              );
            bytes += item.data.byteLength;
            if (bytes > MAX_STREAM_TOTAL_BYTES)
              throw new WireClientError(
                'limit',
                'Wire stream exceeds total byte limit',
                'unknown',
              );
          }
          if (
            item.kind === 'end' &&
            (item.frame.from !== parsed.to || item.frame.lastSeq !== nextSeq - 1)
          ) {
            throw new WireClientError(
              'invalid-response',
              'Wire stream terminal sequence is inconsistent',
              'unknown',
            );
          }
          // Once any chunk arrived, the producer has already executed: never allow a subsequent
          // error frame to report `delivery: 'not-dispatched'`.
          if (item.kind === 'error' && receivedChunk) {
            return { kind: 'error', frame: { ...item.frame, delivery: 'unknown' } };
          }
          return item;
        },
        (item) => item.kind === 'end' || item.kind === 'error',
        options.signal,
        durationMs,
      );
    },
    subscribe,
    /**
     * `subscribe` that comes back by itself: it opens the topic again after every end, says how it
     * stands and what was lost in between. It resumes nothing, and the owner's state is read elsewhere.
     */
    follow(
      input: Pick<SubscribeRequest, 'topic'>,
      options: FollowOptions = {},
    ): WireFeed<FollowItem> {
      const { topic } = requestInput(LocalEventSubscribeSchema, input);
      return createFollow(
        (signal) => subscribe({ topic, lifecycle: true }, { signal }),
        options,
      );
    },
    close() {
      session.close();
    },
    [Symbol.dispose]() {
      session.close();
    },
  };
}

/** Borrows the local agent's identity; never launches a daemon or connects to a broker. */
export function createWireClient(options: WireClientOptions) {
  return createWireClientWithTimeoutMode(options, 'client');
}
export type WireClient = ReturnType<typeof createWireClient>;

/**
 * Internal CLI factory that omits `timeoutMs` on `/wire/call` and `/wire/stream` when the caller
 * passed none, so the running agent applies its configured `defaultTimeoutMs`. Not re-exported
 * from `@stitchwire/client`.
 */
export function createNodeDefaultWireClient(
  options: Omit<WireClientOptions, 'timeoutMs'>,
): WireClient {
  return createWireClientWithTimeoutMode(options, 'node');
}
