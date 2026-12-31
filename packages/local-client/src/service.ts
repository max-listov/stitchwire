import { readBoundedBody } from 'stitchkit/streams';
import { z } from 'zod';
import { classifyWireFailure } from '../../contracts/src/failure-classification.ts';
import { TRANSPORT_CAUSES } from '../../contracts/src/protocol/failure.ts';
import { NodeIdSchema } from '../../contracts/src/protocol/identity.ts';
import { lazySchema } from '../../contracts/src/protocol/lazy-schema.ts';
import { serviceOperationTimeout } from '../../contracts/src/service/budgets.ts';
import {
  type ServiceOutcome,
  ServiceRequestPayloadSchema,
} from '../../contracts/src/service/contracts.ts';
import {
  SERVICE_TRACE_HEADER,
  type ServiceClientTrace,
} from '../../contracts/src/service/diagnostics.ts';
import {
  type ServiceDescriptor,
  ServiceDescriptorSchema,
} from '../../contracts/src/service/policy-schema.ts';
import type { WireClient } from './client.ts';
import { WireClientError } from './errors.ts';
import { declaredLengthExceeds } from './http.ts';
import type { StreamItem } from './readers.ts';
import { emitTrace } from './trace.ts';

export class WireServiceError extends Error {
  /**
   * Own data property set to `false` only on unary `createServiceFetch` failures that are both
   * `permanent` and `not-dispatched`, so StitchKit clients stop retrying immediately without
   * suppressing stream reconnection or transient read retries.
   */
  declare readonly retryable?: false;
  constructor(
    readonly outcome: Extract<ServiceOutcome, { status: 'failure' }>,
    readonly traceId?: string,
    options?: { readonly retryable?: false },
  ) {
    super(`Wire service ${outcome.code}`);
    this.name = 'WireServiceError';
    if (options?.retryable === false) {
      // Must be an own data property (not a prototype getter): StitchKit checks
      // `Object.getOwnPropertyDescriptor(error, 'retryable')?.value === false`.
      Object.defineProperty(this, 'retryable', {
        value: false,
        enumerable: true,
        configurable: false,
        writable: false,
      });
    }
  }
  get delivery() {
    return this.outcome.delivery;
  }
  get transportCause() {
    return this.outcome.transportCause ?? null;
  }
  get refusal() {
    return this.outcome.refusal;
  }
  get detail() {
    return this.outcome.detail ?? null;
  }
  get cancellationOrigin() {
    return this.outcome.cancellationOrigin;
  }
  get diagnostics() {
    return this.outcome.diagnostics;
  }
  get streamEndReason() {
    return this.outcome.streamEndReason;
  }
  get plannedEnd() {
    return this.outcome.plannedEnd === true;
  }
}

/**
 * The `result` that closes a unary call's `start` when no outcome was received: the request body was
 * refused, or the client threw. A caller that pairs the two sees a call that ended, not one still open.
 * What is known of how it ended rides with it.
 */
function endedWithoutOutcome(traceId: string, error: unknown): ServiceClientTrace {
  const diagnostics = error instanceof WireServiceError ? error.diagnostics : undefined;
  const origin =
    error instanceof WireServiceError
      ? error.cancellationOrigin
      : error instanceof WireClientError
        ? error.metadata.cancellationOrigin
        : undefined;
  return {
    traceId,
    phase: 'result',
    ...(diagnostics === undefined ? {} : { diagnostics }),
    ...(origin === undefined ? {} : { cancellationOrigin: origin }),
  };
}

function unaryServiceError(
  outcome: Extract<ServiceOutcome, { status: 'failure' }>,
  traceId?: string,
): WireServiceError {
  const classified = classifyWireFailure(outcome);
  const refusesRepeat =
    classified?.permanence === 'permanent' && classified.delivery === 'not-dispatched';
  return new WireServiceError(
    outcome,
    traceId,
    refusesRepeat ? { retryable: false } : undefined,
  );
}

function invalidRequest(detail: string, retryable?: false): WireServiceError {
  return new WireServiceError(
    {
      status: 'failure',
      code: 'invalid-request',
      delivery: 'not-dispatched',
      retryAfterMs: null,
      transportCause: null,
      refusal: 'request',
      detail,
    },
    undefined,
    retryable === false ? { retryable: false } : undefined,
  );
}

function cancelledRequest(): WireServiceError {
  return new WireServiceError({
    status: 'failure',
    code: 'cancelled',
    cancellationOrigin: 'caller-abort',
    delivery: 'not-dispatched',
    retryAfterMs: null,
    transportCause: null,
    refusal: 'none',
    detail: 'service request body consumption was cancelled',
  });
}

async function readRequestText(request: Request, maxBytes: number): Promise<string> {
  if (declaredLengthExceeds(request.headers, maxBytes))
    throw invalidRequest('service request body exceeds its declared byte limit');
  const bytes = await readBoundedBody(request.body, {
    maxBytes,
    signal: request.signal,
    limitError: () =>
      invalidRequest('service request body exceeds its declared byte limit'),
    abortError: cancelledRequest,
  });
  if (request.body === null) return '{}';
  try {
    return new TextDecoder('utf-8', { fatal: true }).decode(bytes);
  } catch {
    throw invalidRequest('service request body is not UTF-8');
  }
}

function streamFailure(
  item: Exclude<StreamItem, { kind: 'chunk' }>,
  dispatched = false,
): Extract<ServiceOutcome, { status: 'failure' }> {
  if (item.kind === 'end') {
    const code =
      item.frame.reason === 'cancelled'
        ? 'cancelled'
        : item.frame.reason === 'timeout'
          ? 'timeout'
          : item.frame.reason === 'unsupported'
            ? 'unsupported'
            : item.frame.reason === 'limit'
              ? 'invalid-response'
              : 'unavailable';
    return {
      status: 'failure',
      code,
      delivery: 'unknown',
      retryAfterMs: null,
      transportCause: null,
      refusal: 'none',
      detail: `service stream ended with ${item.frame.reason}`,
      ...(item.frame.reason === 'completed'
        ? {}
        : { streamEndReason: item.frame.reason }),
      ...(item.frame.planned === true ? { plannedEnd: true as const } : {}),
    };
  }
  const { frame } = item;
  // Any non-capacity stream `limit` error (post-dispatch producer responseBytes ceiling or
  // mid-flight broker chunk/byte ceiling, even on chunk 0) happens after the owner ran.
  if (frame.reason === 'limit' && frame.refusal !== 'capacity') {
    return {
      status: 'failure',
      code: 'invalid-response',
      delivery: 'unknown',
      retryAfterMs: null,
      transportCause: null,
      refusal: 'none',
      detail: frame.detail,
      streamEndReason: 'limit',
    };
  }
  const code =
    frame.refusal === 'capacity'
      ? 'capacity'
      : frame.refusal === 'request'
        ? 'invalid-request'
        : frame.failure === 'offline'
          ? 'offline'
          : frame.failure === 'denied'
            ? 'denied'
            : frame.failure === 'timeout'
              ? 'timeout'
              : frame.failure === 'cancelled'
                ? 'cancelled'
                : frame.failure === 'rejected'
                  ? 'invalid-request'
                  : 'unavailable';
  // Only `not-dispatched` when no chunk arrived AND either the local agent certified pre-dispatch
  // refusal (`frame.delivery === 'not-dispatched'`) or, for older agents that omit `delivery`,
  // `reason === 'unsupported'` / a pre-dispatch `transportCause` proves the stream never opened.
  const notDispatched =
    !dispatched &&
    !(frame.failure === 'rejected' && frame.reason === 'limit') &&
    (frame.delivery === 'not-dispatched' ||
      (frame.delivery === undefined &&
        (frame.reason === 'unsupported' ||
          (frame.transportCause != null &&
            TRANSPORT_CAUSES[frame.transportCause].delivery === 'not-dispatched'))));
  return {
    status: 'failure',
    code,
    delivery: notDispatched ? 'not-dispatched' : 'unknown',
    retryAfterMs: frame.retryAfterMs,
    transportCause: frame.transportCause ?? null,
    refusal: frame.refusal,
    detail: frame.detail,
  };
}
const BindingSchema = lazySchema(() =>
  z.strictObject({
    to: NodeIdSchema,
    baseUrl: z.url(),
    descriptor: ServiceDescriptorSchema,
    revision: z.enum(['exact', 'any']).default('exact'),
  }),
);

/**
 * Virtual owner URLs select declared operations; never a network fetch or an endpoint discovery.
 *
 * `revision: 'any'` asks the target for the service as it stands there, so machines updated at
 * different times go on answering each other. The caller then reads answers tolerantly; an operation
 * the target does not have is still refused.
 */
export function createServiceFetch(
  client: Pick<WireClient, 'invokeService' | 'stream'>,
  binding: {
    to: string;
    baseUrl: string;
    descriptor: ServiceDescriptor;
    /** Which revision may answer: the one of `descriptor` (default), or whichever the target serves. */
    revision?: 'exact' | 'any';
    onTrace?: (trace: ServiceClientTrace) => void;
  },
): (input: string | Request | URL, init?: RequestInit) => Promise<Response> {
  if (typeof client.invokeService !== 'function' || typeof client.stream !== 'function')
    throw new TypeError(
      'Wire service adapter requires invokeService and stream capabilities',
    );
  const { onTrace, ...definition } = binding;
  const config = BindingSchema.parse(definition);
  const origin = new URL(config.baseUrl).origin;
  const revision =
    config.revision === 'any' ? {} : { revision: config.descriptor.revision };
  return async (input, init) => {
    const request =
      input instanceof Request
        ? init === undefined
          ? input
          : new Request(input, init)
        : new Request(String(input), init);
    const url = new URL(request.url);
    const operation = config.descriptor.operations.find(
      (entry) => url.pathname === entry.path,
    );
    if (
      url.origin !== origin ||
      url.search ||
      url.hash ||
      url.username ||
      url.password ||
      request.method !== 'POST' ||
      !operation
    )
      throw invalidRequest(
        'request does not match a declared virtual service operation',
        operation?.response.kind === 'stream' ? undefined : false,
      );
    const traceId = crypto.randomUUID();
    if (operation.response.kind === 'unary')
      emitTrace(onTrace, { traceId, phase: 'start' });
    let body: string;
    try {
      body = await readRequestText(request, operation.limits.requestBytes);
      if (!ServiceRequestPayloadSchema.safeParse(body).success)
        throw invalidRequest('service request body is not a JSON document');
    } catch (error) {
      if (operation.response.kind === 'unary') {
        emitTrace(onTrace, endedWithoutOutcome(traceId, error));
        if (error instanceof WireServiceError)
          throw unaryServiceError(error.outcome, traceId);
      }
      throw error;
    }
    if (operation.response.kind === 'stream') {
      const feed = client.stream(
        {
          to: config.to,
          source: {
            kind: 'service',
            service: config.descriptor.service,
            ...revision,
            operation: operation.id,
            payload: body,
          },
          timeoutMs: serviceOperationTimeout(operation),
        },
        { signal: request.signal },
      );
      // Tracks whether at least one response fragment already arrived so a later error frame
      // cannot downgrade delivery back to `not-dispatched`.
      let receivedChunk = false;
      return new Response(
        new ReadableStream<Uint8Array>(
          {
            async pull(controller) {
              try {
                const next = await feed.next();
                if (next.done) {
                  controller.close();
                  return;
                }
                if (next.value.kind === 'chunk') {
                  receivedChunk = true;
                  controller.enqueue(next.value.data);
                  return;
                }
                if (
                  next.value.kind === 'end' &&
                  next.value.frame.reason === 'completed'
                ) {
                  controller.close();
                  return;
                }
                controller.error(
                  new WireServiceError(streamFailure(next.value, receivedChunk)),
                );
              } catch (error) {
                controller.error(error);
              }
            },
            cancel() {
              feed.close();
            },
          },
          { highWaterMark: 0 },
        ),
        { status: 200, headers: { 'content-type': 'application/x-ndjson' } },
      );
    }
    const { outcome } = await client
      .invokeService(
        {
          traceId,
          to: config.to,
          service: config.descriptor.service,
          ...revision,
          operation: operation.id,
          payload: body,
          timeoutMs: operation.limits.timeoutMs,
        },
        { signal: request.signal },
      )
      .catch((error: unknown) => {
        emitTrace(onTrace, endedWithoutOutcome(traceId, error));
        throw error;
      });
    emitTrace(onTrace, {
      traceId,
      phase: 'result',
      diagnostics: outcome.diagnostics,
      ...(outcome.status === 'failure'
        ? { cancellationOrigin: outcome.cancellationOrigin }
        : {}),
    });
    if (outcome.status === 'failure') throw unaryServiceError(outcome, traceId);
    // An operation without a result answers 204, and a response of that status may hold no body.
    const empty = outcome.payload === '';
    return new Response(empty ? null : outcome.payload, {
      status: outcome.httpStatus,
      headers: {
        ...(empty ? {} : { 'content-type': 'application/json' }),
        [SERVICE_TRACE_HEADER]: traceId,
      },
    });
  };
}
