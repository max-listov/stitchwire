import { lstat } from 'node:fs/promises';
import { dirname } from 'node:path';
import { createUnixClientTransport } from 'stitchkit/server';
import { z } from 'zod';
import type { ServiceIngressRefusal } from '../../../contracts/src/door/status.ts';
import { nowIso } from '../../../contracts/src/protocol/identity.ts';
import type { ServiceIngress } from '../../../contracts/src/service/contracts.ts';
import { SERVICE_TRACE_HEADER } from '../../../contracts/src/service/diagnostics.ts';
import type { ServiceBinding } from '../../../contracts/src/service/policy-schema.ts';
import { wireLogger } from '../logger.ts';
import { isPrivateUnixEndpoint } from './socket-privacy.ts';

/**
 * Exact `createServiceIngress` refusal detail returned when `ServiceIngressSchema.safeParse`
 * rejects an envelope — including published `@stitchwire/client <= 0.41.0` rejecting `callerProcess`.
 * Because schema parsing runs before the service's handler, retrying without `callerProcess`
 * has zero side effects even for `write` operations.
 */
const LEGACY_INGRESS_REFUSAL_DETAIL = 'service envelope is not a version 1 ingress';

const ACCEPTED_PROBE_DETAILS = new Set([
  'service is not served here',
  'service revision is not served here',
  'operation is not declared',
]);

const MAX_REFUSAL_DETAIL_CHARS = 256;
/** Probe timeout for pre-install compatibility checks against local Unix sockets. */
const DEFAULT_PROBE_TIMEOUT_MS = 2_000;
/** Upper bound on a probe response body; genuine ingress refusals are < 200 bytes. */
const MAX_PROBE_RESPONSE_BYTES = 8_192;

const OwnerInvalidRequestSchema = z.object({
  error: z.literal('invalid-request'),
  detail: z.string().optional(),
});

/**
 * Recognizes an HTTP 400 `invalid-request` refusal returned by an owner service's ingress.
 * Never throws on non-JSON or arbitrary handler payloads.
 */
export function parseOwnerInvalidRequest(
  httpStatus: number,
  bodyText: string,
): { readonly detail: string } | null {
  if (httpStatus !== 400) return null;
  let parsedJson: unknown;
  try {
    parsedJson = JSON.parse(bodyText);
  } catch {
    return null;
  }
  const parsed = OwnerInvalidRequestSchema.safeParse(parsedJson);
  if (!parsed.success) return null;
  const rawDetail = parsed.data.detail?.trim();
  const detail =
    rawDetail !== undefined && rawDetail.length > 0
      ? rawDetail.slice(0, MAX_REFUSAL_DETAIL_CHARS)
      : 'invalid-request';
  return { detail };
}

/** Whether an HTTP 400 response is the exact strict-v1 ingress schema refusal for `callerProcess`. */
function isLegacyCallerProcessRefusal(httpStatus: number, bodyText: string): boolean {
  return (
    parseOwnerInvalidRequest(httpStatus, bodyText)?.detail ===
    LEGACY_INGRESS_REFUSAL_DETAIL
  );
}

interface TrackedRefusal extends ServiceIngressRefusal {
  readonly socketPath: string;
  readonly socketKey: string;
}

/**
 * Tracks per-socket-generation `callerProcess` compatibility and recent owner `400 invalid-request`
 * refusals for `ServiceExecutor`.
 *
 * Keyed by `(socketPath, dev:ino:ctime)` so restarting an upgraded service on a new Unix socket clears
 * the legacy fallback automatically without restarting the StitchWire agent.
 */
export class ServiceIngressCompatibility {
  private readonly legacySockets = new Map<string, string>();
  private readonly refusals = new Map<string, TrackedRefusal>();

  /** Clears stale legacy fallback when another socket file stands at the path after a service restart/upgrade. */
  observeSocket(socketPath: string, socketKey: string): void {
    const previous = this.legacySockets.get(socketPath);
    if (previous !== undefined && previous !== socketKey) {
      this.legacySockets.delete(socketPath);
      for (const [service, entry] of this.refusals) {
        if (entry.socketPath === socketPath && entry.legacyFallback === true) {
          this.refusals.delete(service);
        }
      }
    }
  }

  /** Whether this live socket generation already refused `callerProcess` as a v1-only ingress. */
  isLegacy(socketPath: string, socketKey: string): boolean {
    return this.legacySockets.get(socketPath) === socketKey;
  }

  /**
   * Records that this socket generation rejected `callerProcess` and fell back to v1-only ingress.
   * Returns `true` on the first refusal for this socket generation so callers can log once.
   */
  recordLegacyFallback(service: string, socketPath: string, socketKey: string): boolean {
    const firstTime = this.legacySockets.get(socketPath) !== socketKey;
    this.legacySockets.set(socketPath, socketKey);
    const existing = this.refusals.get(service);
    const count =
      existing !== undefined &&
      existing.legacyFallback === true &&
      existing.socketKey === socketKey
        ? existing.count + 1
        : 1;
    this.refusals.set(service, {
      service,
      at: nowIso(),
      count,
      detail: LEGACY_INGRESS_REFUSAL_DETAIL,
      legacyFallback: true,
      socketPath,
      socketKey,
    });
    return firstTime;
  }

  /** Records an unrecovered owner `400 invalid-request` refusal surfaced in `/status` and `doctor`. */
  recordRefusal(
    service: string,
    socketPath: string,
    socketKey: string,
    detail: string,
  ): void {
    const existing = this.refusals.get(service);
    const count =
      existing !== undefined &&
      existing.legacyFallback !== true &&
      existing.detail === detail
        ? existing.count + 1
        : 1;
    this.refusals.set(service, {
      service,
      at: nowIso(),
      count,
      detail: detail.slice(0, MAX_REFUSAL_DETAIL_CHARS),
      socketPath,
      socketKey,
    });
  }

  /** Clears an unrecovered refusal once the service accepts a call cleanly. */
  recordAccepted(service: string, socketPath: string, socketKey: string): void {
    const existing = this.refusals.get(service);
    if (existing === undefined) return;
    if (existing.legacyFallback === true && this.isLegacy(socketPath, socketKey)) return;
    this.refusals.delete(service);
  }

  /** Drops compatibility state for a retired socket path. */
  retireSocket(socketPath: string): void {
    this.legacySockets.delete(socketPath);
    for (const [service, entry] of this.refusals) {
      if (entry.socketPath === socketPath && entry.legacyFallback === true) {
        this.refusals.delete(service);
      }
    }
  }

  /** Drops all cached compatibility state when service policy changes. */
  clearAll(): void {
    this.legacySockets.clear();
    this.refusals.clear();
  }

  /** Sorted snapshot of active ingress refusals and legacy-compatibility fallbacks. */
  snapshot(): ServiceIngressRefusal[] {
    return [...this.refusals.values()]
      .sort((left, right) => left.service.localeCompare(right.service))
      .map(({ service, at, count, detail, legacyFallback }) => ({
        service,
        at,
        count,
        detail,
        ...(legacyFallback === true ? { legacyFallback: true } : {}),
      }));
  }
}

/** Upper bound for inspecting an HTTP 400 body from a stream open before handing off. */
const MAX_STREAM_REFUSAL_INSPECT_BYTES = 8_192;

async function readBoundedResponseBytes(
  response: Response,
  limitBytes: number,
): Promise<{ readonly bytes: Uint8Array<ArrayBuffer>; readonly truncated: boolean }> {
  const reader = response.body?.getReader();
  if (reader === undefined) return { bytes: new Uint8Array(), truncated: false };
  const chunks: Uint8Array[] = [];
  let total = 0;
  try {
    while (true) {
      const { done, value } = await reader.read();
      if (done) break;
      if (total + value.byteLength > limitBytes) {
        // tolerates: cancelling an oversized 400 response body is best-effort cleanup
        await reader.cancel().catch(() => {
          /* best-effort stream cancel after 400 inspect limit */
        });
        return { bytes: Buffer.concat(chunks), truncated: true };
      }
      chunks.push(value);
      total += value.byteLength;
    }
    return { bytes: Buffer.concat(chunks), truncated: false };
  } finally {
    reader.releaseLock();
  }
}

/**
 * Dispatches one owner `/invoke` POST with automatic side-effect-free fallback for published
 * `@stitchwire/client <= 0.41.0` services that reject `callerProcess`, and records any
 * unrecovered owner `400 invalid-request` refusal for agent logs and `/status`.
 */
export async function dispatchOwnerIngress(input: {
  readonly fetch: (url: string, init: RequestInit) => Promise<Response>;
  readonly compat: ServiceIngressCompatibility;
  readonly binding: Pick<ServiceBinding, 'service' | 'socketPath' | 'endpointPath'>;
  readonly socketGeneration: string;
  readonly ingress: ServiceIngress;
  readonly call: {
    readonly id: string;
    readonly traceId?: string | undefined;
    readonly service: string;
    readonly operation: string;
  };
  readonly responseKind: 'unary' | 'stream';
  readonly maxResponseBytes: number;
  readonly signal: AbortSignal;
}): Promise<Response> {
  const {
    fetch: ownerFetch,
    compat,
    binding,
    socketGeneration,
    ingress,
    call,
    responseKind,
    maxResponseBytes,
    signal,
  } = input;
  const inspectLimit =
    responseKind === 'stream' ? MAX_STREAM_REFUSAL_INSPECT_BYTES : maxResponseBytes;
  const send = (omitCallerProcess: boolean): Promise<Response> => {
    const body = omitCallerProcess
      ? (() => {
          const { callerProcess: _omitted, ...legacy } = ingress;
          return legacy;
        })()
      : ingress;
    return ownerFetch(`http://owner.invalid${binding.endpointPath}`, {
      method: 'POST',
      body: JSON.stringify(body),
      headers: {
        'content-type': 'application/json',
        [SERVICE_TRACE_HEADER]: call.traceId ?? call.id,
      },
      redirect: 'error',
      signal,
    });
  };
  const inspect400 = async (res: Response): Promise<Response> => {
    const { bytes, truncated } = await readBoundedResponseBytes(res, inspectLimit);
    const text = truncated ? '' : new TextDecoder('utf-8').decode(bytes);
    const refusal = truncated ? null : parseOwnerInvalidRequest(400, text);
    if (refusal !== null) {
      compat.recordRefusal(
        call.service,
        binding.socketPath,
        socketGeneration,
        refusal.detail,
      );
      wireLogger.warn('[wire:service] owner refused request (400 invalid-request)', {
        service: call.service,
        operation: call.operation,
        id: call.id,
        detail: refusal.detail,
      });
    }
    return new Response(bytes, { status: res.status, headers: res.headers });
  };

  const hasCallerProcess = ingress.callerProcess !== undefined;
  const startedLegacy =
    hasCallerProcess && compat.isLegacy(binding.socketPath, socketGeneration);
  let response = await send(startedLegacy);

  if (response.status === 400) {
    if (hasCallerProcess && !startedLegacy) {
      const { bytes, truncated } = await readBoundedResponseBytes(response, inspectLimit);
      const text = truncated ? '' : new TextDecoder('utf-8').decode(bytes);
      if (!truncated && isLegacyCallerProcessRefusal(400, text)) {
        // Strict v1 ingress rejects `callerProcess` during schema validation before calling the
        // owner's handler, so retrying once without `callerProcess` has zero side effects.
        const firstTime = compat.recordLegacyFallback(
          call.service,
          binding.socketPath,
          socketGeneration,
        );
        if (firstTime) {
          wireLogger.warn(
            '[wire:service] owner ingress refused callerProcess; retrying without callerProcess until service updates',
            { service: call.service, socketPath: binding.socketPath },
          );
        }
        signal.throwIfAborted();
        response = await send(true);
        if (response.status === 400) response = await inspect400(response);
      } else {
        const refusal = truncated ? null : parseOwnerInvalidRequest(400, text);
        if (refusal !== null) {
          compat.recordRefusal(
            call.service,
            binding.socketPath,
            socketGeneration,
            refusal.detail,
          );
          wireLogger.warn('[wire:service] owner refused request (400 invalid-request)', {
            service: call.service,
            operation: call.operation,
            id: call.id,
            detail: refusal.detail,
          });
        }
        response = new Response(bytes, {
          status: response.status,
          headers: response.headers,
        });
      }
    } else {
      response = await inspect400(response);
    }
  }

  if (response.status >= 200 && response.status < 300) {
    compat.recordAccepted(call.service, binding.socketPath, socketGeneration);
  }
  return response;
}

export type ServiceIngressProbeResult =
  | { readonly state: 'compatible'; readonly detail: string }
  | { readonly state: 'legacy'; readonly detail: string }
  | { readonly state: 'unreachable'; readonly detail: string }
  | { readonly state: 'unknown'; readonly detail: string };

/**
 * Probes one local service binding without invoking any operation handler.
 *
 * Sends a valid version-1 envelope carrying `callerProcess` for a deliberately non-matching
 * service ID (`probe.ingress`). Every `createServiceIngress` implementation (TypeScript and Rust)
 * validates the envelope schema before checking `call.service !== descriptor.service`:
 * - A client supporting `callerProcess` passes schema validation and answers `400`
 *   `"service is not served here"` -> `compatible`.
 * - A published `<= 0.41.0` client fails strict schema validation and answers `400`
 *   `"service envelope is not a version 1 ingress"` -> `legacy`.
 */
export async function probeServiceIngress(
  binding: Pick<ServiceBinding, 'service' | 'socketPath' | 'endpointPath'>,
  options: { readonly timeoutMs?: number } = {},
): Promise<ServiceIngressProbeResult> {
  const timeoutMs = options.timeoutMs ?? DEFAULT_PROBE_TIMEOUT_MS;
  try {
    const [socket, directory] = await Promise.all([
      lstat(binding.socketPath),
      lstat(dirname(binding.socketPath)),
    ]);
    if (!isPrivateUnixEndpoint(socket, directory)) {
      return {
        state: 'unreachable',
        detail: `socket ${binding.socketPath} is not a private Unix socket owned by this user`,
      };
    }
  } catch (error) {
    return {
      state: 'unreachable',
      detail: `socket ${binding.socketPath} cannot be inspected: ${error instanceof Error ? error.message : String(error)}`,
    };
  }

  const probeService =
    binding.service === 'probe.ingress' ? 'probe.ingress.other' : 'probe.ingress';
  const body = JSON.stringify({
    v: 1,
    id: '00000000-0000-4000-8000-000000000000',
    caller: 'probe',
    callerProcess: {
      pid: 1,
      uid: 0,
      pidVersion: null,
      executable: null,
      name: null,
    },
    service: probeService,
    revision: 'probe',
    operation: 'probe',
    payload: '{}',
  });

  const transport = createUnixClientTransport({
    socketPath: binding.socketPath,
    maxRequestBytes: Buffer.byteLength(body) + 128,
    maxResponseBytes: MAX_PROBE_RESPONSE_BYTES,
    headersTimeoutMs: timeoutMs,
  });
  try {
    const response = await transport.fetch(
      `http://owner.invalid${binding.endpointPath}`,
      {
        method: 'POST',
        body,
        headers: { 'content-type': 'application/json' },
        redirect: 'error',
        signal: AbortSignal.timeout(timeoutMs),
      },
    );
    const text = await response.text();
    const refusal = parseOwnerInvalidRequest(response.status, text);
    if (refusal !== null) {
      if (refusal.detail === LEGACY_INGRESS_REFUSAL_DETAIL) {
        return {
          state: 'legacy',
          detail:
            'rejects callerProcess (v1 ingress only — update @stitchwire/client; agent will omit callerProcess meanwhile)',
        };
      }
      if (ACCEPTED_PROBE_DETAILS.has(refusal.detail)) {
        return { state: 'compatible', detail: 'accepts callerProcess' };
      }
      return {
        state: 'unknown',
        detail: `unexpected 400 invalid-request detail during probe: ${refusal.detail}`,
      };
    }
    return {
      state: 'unknown',
      detail: `unexpected HTTP ${response.status} answer from ${binding.socketPath}`,
    };
  } catch (error) {
    return {
      state: 'unreachable',
      detail: `could not probe ${binding.socketPath}: ${error instanceof Error ? error.message : String(error)}`,
    };
  } finally {
    // tolerates: probe transport close after reading/failing the probe is best-effort cleanup
    await transport.close().catch(() => {
      /* best-effort probe transport cleanup */
    });
  }
}
