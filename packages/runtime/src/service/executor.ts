import { lstat } from 'node:fs/promises';
import { dirname } from 'node:path';
import {
  type BoundedOperationLease,
  createBoundedAdmission,
} from 'stitchkit/application';
import {
  createUnixClientTransport,
  type UnixClientTransport,
  type UnixClientTransportConfig,
  UnixClientTransportError,
} from 'stitchkit/server';
import type { ServiceIngressRefusal } from '../../../contracts/src/door/status.ts';
import { jsonEnvelopeBytes } from '../../../contracts/src/protocol/json-bounds.ts';
import {
  SERVICE_MAX_INFLIGHT,
  type ServiceOutcome,
  ServiceOutcomeSchema,
  type ServiceRoute,
  serviceFailure,
} from '../../../contracts/src/service/contracts.ts';
import type { ServicePolicy } from '../../../contracts/src/service/policy-schema.ts';
import { socketIdentity } from '../config/identity.ts';
import { sortedDeep } from '../json.ts';
import { wireLogger } from '../logger.ts';
import { serviceAbortOrigin } from './cancellation.ts';
import { ServiceDescriptorStore } from './descriptor-store.ts';
import { ServiceDispatchBudget } from './dispatch-budget.ts';
import { dispatchOwnerIngress, ServiceIngressCompatibility } from './ingress-compat.ts';
import { resolveService, type ServiceResolution } from './policy.ts';
import { SocketCeiling } from './socket-ceiling.ts';
import { isPrivateUnixEndpoint } from './socket-privacy.ts';
import { TargetServiceTrace, type TraceService } from './trace.ts';
import { UnixTransportPool } from './transport-pool.ts';

type AcceptedResolution = Extract<ServiceResolution, { accepted: true }>;
export type ServiceDispatch =
  | { accepted: false; outcome: ServiceOutcome }
  | {
      accepted: true;
      response: Response;
      resolved: AcceptedResolution;
      timedOut(): boolean;
      lifetimeExpired(): boolean;
      close(): Promise<void>;
    };

function policyFingerprint(policy: ServicePolicy): string {
  // The constructor may receive a larger node-services object. Only executor-owned policy
  // fields define an edition; descriptor path lists/namespaces are another owner's metadata.
  return JSON.stringify(
    sortedDeep({
      bindings: policy.bindings,
      grants: policy.grants,
      devices: policy.devices ?? [],
    }),
  );
}

/**
 * Transport header-wait backstop placed strictly past the longest `ServiceDispatchBudget` opening
 * deadline (`<= binding.limits.timeoutMs`) so a boundary call settles deterministically as
 * `timeout` with `cancellationOrigin: 'executor-deadline'` rather than racing two equal timers.
 */
const OWNER_HEADERS_BACKSTOP_GRACE_MS = 5_000;

const isOverLimit = (error: unknown): boolean =>
  error instanceof UnixClientTransportError && error.code === 'UNIX_RESPONSE_TOO_LARGE';

/** Names the limit to a device; see `exceeded` of the outcome for why to nobody else. */
const overLimit = (
  call: { device?: true | undefined },
  outcome: ServiceOutcome,
): ServiceOutcome =>
  call.device === true &&
  outcome.status === 'failure' &&
  outcome.code === 'invalid-response'
    ? { ...outcome, exceeded: 'response' }
    : outcome;

/** One process-wide executor shared by unary calls and service-stream producer adapters. */
export class ServiceExecutor {
  private readonly shutdown = new AbortController();
  private readonly active = new Set<Promise<ServiceOutcome>>();
  private readonly activeOpens = new Set<Promise<ServiceDispatch>>();
  private policyEdition = 0;
  private policyFingerprint: string;
  /**
   * Separate per-socket concurrency ceilings for unary RPCs and long-lived streams so open
   * streams (up to `MAX_STREAM_TIMEOUT_MS`) never starve unary calls on the same owner socket,
   * and unary bursts never block stream opens.
   */
  private readonly unarySockets = new SocketCeiling();
  private readonly streamSockets = new SocketCeiling();
  /**
   * The identity of each bound socket path, resolved once per policy edition: the path walk is not
   * per call. A socket directory re-pointed under a running policy keeps the identity it had until
   * the next policy; calls still connect by the path, only the count of the ceiling is that old.
   */
  private readonly socketKeys = new Map<string, string>();
  private readonly ingressCompat = new ServiceIngressCompatibility();
  private readonly transportPool: UnixTransportPool;
  private readonly unaryAdmission = createBoundedAdmission({
    policy: { global: { maxConcurrent: SERVICE_MAX_INFLIGHT } },
  });
  private readonly streamAdmission = createBoundedAdmission({
    policy: { global: { maxConcurrent: SERVICE_MAX_INFLIGHT } },
  });

  constructor(
    private policy: ServicePolicy,
    private readonly nodeId: string,
    readonly descriptors = new ServiceDescriptorStore(),
    private readonly trace?: TraceService,
    private readonly isDeviceRevoked?: (device: string) => boolean,
  ) {
    this.policyFingerprint = policyFingerprint(policy);
    this.transportPool = new UnixTransportPool((config) => this.createTransport(config));
  }

  protected createTransport(config: UnixClientTransportConfig): UnixClientTransport {
    return createUnixClientTransport(config);
  }

  /** Returns the currently active service policy (including owner-declared descriptors). */
  currentPolicy(): ServicePolicy {
    return this.policy;
  }

  /** Returns active local ingress refusals and legacy-v1 compatibility notices for `/status`. */
  ingressRefusals(): ServiceIngressRefusal[] {
    return this.ingressCompat.snapshot();
  }

  /** Serve by these bindings and grants from the next call on: owners declare services while it runs. */
  replacePolicy(policy: ServicePolicy): void {
    const fingerprint = policyFingerprint(policy);
    // Startup declaration refresh can reproduce the running tables while the first call loads
    // its descriptor. Only a real policy replacement invalidates that in-flight preflight.
    if (fingerprint === this.policyFingerprint) return;
    this.policyFingerprint = fingerprint;
    this.policy = policy;
    this.socketKeys.clear();
    this.ingressCompat.clearAll();
    this.policyEdition++;
    // Retire pooled transports without closing in-flight unary calls or active streams; new calls
    // under the incremented edition open fresh transports while retired ones close as they drain.
    this.transportPool.retireAll();
  }

  execute(
    call: ServiceRoute,
    signal: AbortSignal,
    lane?: string,
  ): Promise<ServiceOutcome> {
    const trace = new TargetServiceTrace(call, this.trace, lane);
    trace.mark('target-received');
    const pending = this.executeUnary(
      call,
      AbortSignal.any([signal, this.shutdown.signal]),
      trace,
    )
      .then((outcome) => trace.finish(outcome))
      .finally(() => this.active.delete(pending));
    this.active.add(pending);
    return pending;
  }

  async drain(): Promise<void> {
    this.unaryAdmission.stopAdmission();
    this.streamAdmission.stopAdmission();
    this.shutdown.abort('agent-shutdown');
    await Promise.allSettled([...this.active, ...this.activeOpens]);
    await this.transportPool.closeAll();
  }

  private async executeUnary(
    call: ServiceRoute,
    signal: AbortSignal,
    trace: TargetServiceTrace,
  ): Promise<ServiceOutcome> {
    const dispatched = await this.dispatch(call, signal, 'unary', trace);
    if (!dispatched.accepted) return dispatched.outcome;
    try {
      trace.mark('body-start');
      const bytes = await dispatched.response.arrayBuffer();
      trace.mark('body-end');
      const payload = new TextDecoder('utf-8', { fatal: true }).decode(bytes);
      const parsed = ServiceOutcomeSchema.safeParse({
        status: 'response',
        delivery: 'received',
        httpStatus: dispatched.response.status,
        payload,
      });
      return parsed.success ? parsed.data : serviceFailure('invalid-response', 'unknown');
    } catch (error) {
      if (!signal.aborted && !dispatched.timedOut())
        wireLogger.error('[wire:service] owner response failed', {
          service: call.service,
          id: call.id,
          error,
        });
      // An owner that restarts in the middle of its answer lost a connection; it did not answer wrongly.
      const torn = error instanceof UnixClientTransportError && !isOverLimit(error);
      const outcome = serviceFailure(
        dispatched.timedOut()
          ? 'timeout'
          : signal.aborted
            ? 'cancelled'
            : torn
              ? 'unavailable'
              : 'invalid-response',
        'unknown',
        null,
        'none',
        undefined,
        dispatched.timedOut()
          ? 'executor-deadline'
          : signal.aborted
            ? serviceAbortOrigin(signal)
            : undefined,
      );
      return isOverLimit(error) ? overLimit(call, outcome) : outcome;
    } finally {
      await dispatched.close();
    }
  }

  openStream(call: ServiceRoute, signal: AbortSignal): Promise<ServiceDispatch> {
    const pending = this.dispatch(
      call,
      AbortSignal.any([signal, this.shutdown.signal]),
      'stream',
    ).finally(() => this.activeOpens.delete(pending));
    this.activeOpens.add(pending);
    return pending;
  }

  private async dispatch(
    call: ServiceRoute,
    signal: AbortSignal,
    responseKind: 'unary' | 'stream',
    trace?: TargetServiceTrace,
  ): Promise<ServiceDispatch> {
    if (signal.aborted)
      return {
        accepted: false,
        outcome: serviceFailure(
          'cancelled',
          'not-dispatched',
          null,
          'none',
          undefined,
          serviceAbortOrigin(signal),
        ),
      };
    if (call.device === true && this.isDeviceRevoked?.(call.from) === true)
      return {
        accepted: false,
        outcome: serviceFailure('denied', 'not-dispatched', null, 'policy'),
      };
    const policy = this.policy;
    const edition = this.policyEdition;
    const binding = policy.bindings.find((entry) => entry.service === call.service);
    if (!binding) return { accepted: false, outcome: serviceFailure('unsupported') };
    const budget = new ServiceDispatchBudget(
      signal,
      responseKind === 'stream' ? binding.limits.timeoutMs : call.timeoutMs,
    );
    const controller = budget.controller;
    let lease: BoundedOperationLease | undefined;
    let releaseTransport: (() => void) | undefined;
    let dispatched = false;
    let handedOff = false;
    let closed = false;
    const close = async (): Promise<void> => {
      if (closed) return;
      closed = true;
      // Abort this call's signal to cancel any active request/stream on the pooled transport
      // without closing the shared transport instance itself; releasing the last slot on a retired
      // transport closes it cleanly now.
      budget.close();
      releaseTransport?.();
      lease?.release();
    };
    try {
      trace?.mark('descriptor-start');
      const loaded = await budget.wait(this.descriptors.load(binding, controller.signal));
      trace?.mark('descriptor-end');
      controller.signal.throwIfAborted();
      if (loaded.state !== 'loaded') {
        wireLogger.error('[wire:service] owner descriptor unavailable', {
          service: call.service,
          state: loaded.state,
          detail: loaded.detail,
        });
        return {
          accepted: false,
          outcome: serviceFailure(
            loaded.state === 'invalid' ? 'invalid-response' : 'unavailable',
          ),
        };
      }
      if (edition !== this.policyEdition)
        return { accepted: false, outcome: serviceFailure('unavailable') };
      const resolved = resolveService(policy, this.nodeId, call, loaded.descriptor);
      if (!resolved.accepted)
        return { accepted: false, outcome: serviceFailure(resolved.code) };
      if (resolved.operation.response.kind !== responseKind)
        return { accepted: false, outcome: serviceFailure('invalid-request') };
      // Stream opening/header wait stays bounded by unary `binding.limits.timeoutMs` and
      // `operation.limits.timeoutMs` (<= SERVICE_MAX_TIMEOUT_MS), even when stream lifetime is minutes.
      const openingTimeoutMs =
        responseKind === 'stream'
          ? Math.min(
              resolved.binding.limits.timeoutMs,
              resolved.operation.limits.timeoutMs,
            )
          : resolved.limits.timeoutMs;
      budget.opening(openingTimeoutMs);
      controller.signal.throwIfAborted();
      // Descriptor editions and limits may change while earlier operations still hold capacity.
      // The owner socket is the resource; the current ceiling applies to every new acquisition.
      const { socketPath } = resolved.binding;
      const budgetKey = this.socketKeys.get(socketPath) ?? socketIdentity(socketPath);
      this.socketKeys.set(socketPath, budgetKey);
      const socketCeiling =
        responseKind === 'stream' ? this.streamSockets : this.unarySockets;
      const executorAdmission =
        responseKind === 'stream' ? this.streamAdmission : this.unaryAdmission;
      const freeSocket = socketCeiling.acquire(budgetKey, resolved.limits.maxInflight);
      if (freeSocket === null)
        return { accepted: false, outcome: serviceFailure('capacity') };
      const admitted = executorAdmission.acquire();
      if (admitted.outcome === 'refused') {
        freeSocket();
        return { accepted: false, outcome: serviceFailure('capacity') };
      }
      let released = false;
      lease = {
        get released() {
          return released;
        },
        release: () => {
          if (released) return;
          released = true;
          freeSocket();
          admitted.lease.release();
        },
      };
      trace?.mark('admitted');
      trace?.mark('endpoint-start');
      let socket: Awaited<ReturnType<typeof lstat>>;
      let directory: Awaited<ReturnType<typeof lstat>>;
      try {
        [socket, directory] = await budget.wait(
          Promise.all([
            lstat(resolved.binding.socketPath),
            lstat(dirname(resolved.binding.socketPath)),
          ]),
        );
      } catch (error) {
        if (!signal.aborted && !budget.timedOut) {
          this.transportPool.retireSocket(resolved.binding.socketPath, false);
        }
        throw error;
      }
      budget.opening(openingTimeoutMs);
      controller.signal.throwIfAborted();
      if (edition !== this.policyEdition)
        return { accepted: false, outcome: serviceFailure('unavailable') };
      if (!isPrivateUnixEndpoint(socket, directory)) {
        this.transportPool.retireSocket(resolved.binding.socketPath, true);
        this.ingressCompat.retireSocket(resolved.binding.socketPath);
        await close();
        return { accepted: false, outcome: serviceFailure('denied') };
      }
      this.transportPool.observeSocket(resolved.binding.socketPath, socket);
      // Linux gives a new socket the inode number of the one just removed: the time tells them apart.
      const socketGeneration = `${socket.dev}:${socket.ino}:${socket.ctimeMs}`;
      this.ingressCompat.observeSocket(resolved.binding.socketPath, socketGeneration);
      trace?.mark('endpoint-end');
      const maxRequestBytes = jsonEnvelopeBytes(resolved.limits.requestBytes);
      // Binding timeout plus grace acts as the transport-level header backstop; per-call opening
      // and stream deadlines remain enforced first by `ServiceDispatchBudget` via `AbortSignal`.
      const headersTimeoutMs =
        resolved.binding.limits.timeoutMs + OWNER_HEADERS_BACKSTOP_GRACE_MS;
      const acquired = this.transportPool.acquire(
        resolved.binding.socketPath,
        edition,
        responseKind === 'stream'
          ? {
              responseKind: 'stream',
              maxRequestBytes,
              headersTimeoutMs,
            }
          : {
              responseKind: 'unary',
              maxRequestBytes,
              maxResponseBytes: resolved.limits.responseBytes,
              headersTimeoutMs,
            },
      );
      releaseTransport = acquired.release;
      dispatched = true;
      trace?.mark('http-start');
      const response = await dispatchOwnerIngress({
        fetch: acquired.fetch,
        compat: this.ingressCompat,
        binding: resolved.binding,
        socketGeneration,
        ingress: resolved.ingress,
        call,
        responseKind,
        maxResponseBytes: resolved.limits.responseBytes,
        signal: controller.signal,
      });
      trace?.mark('http-headers');
      budget.opening(openingTimeoutMs);
      controller.signal.throwIfAborted();
      if (edition !== this.policyEdition) {
        // Re-check policy after async owner headers arrive so a grant revoked while the call or
        // stream was opening never hands back an authorized response. Delivery stays `unknown`
        // because the HTTP request already left this executor.
        const rechecked = resolveService(
          this.policy,
          this.nodeId,
          call,
          loaded.descriptor,
        );
        if (!rechecked.accepted) {
          // tolerates: cancelling a revoked owner response body is best-effort cleanup
          void response.body?.cancel().catch(() => {
            /* best-effort body cancel on revoked dispatch */
          });
          return {
            accepted: false,
            outcome: serviceFailure(
              rechecked.code,
              'unknown',
              null,
              rechecked.code === 'denied' ? 'policy' : 'none',
            ),
          };
        }
      }
      if (responseKind === 'stream') {
        // After HTTP headers arrive, switch from opening timeout to the resolved stream lifetime
        // (up to `MAX_STREAM_TIMEOUT_MS`, bounded by binding `streamLimits.lifetimeMs` or `limits.timeoutMs`).
        budget.lifetime(resolved.limits.timeoutMs);
      }
      controller.signal.throwIfAborted();
      handedOff = true;
      return {
        accepted: true,
        response,
        resolved,
        timedOut: () => budget.timedOut,
        lifetimeExpired: () => budget.lifetimeExpired,
        close,
      };
    } catch (error) {
      if (error instanceof UnixClientTransportError) {
        if (error.code === 'UNIX_TARGET_REFUSED') {
          this.transportPool.retireSocket(binding.socketPath, true);
          this.ingressCompat.retireSocket(binding.socketPath);
        } else if (error.code === 'UNIX_CONNECT_FAILED') {
          this.transportPool.retireSocket(binding.socketPath, false);
          this.ingressCompat.retireSocket(binding.socketPath);
        }
      }
      if (!signal.aborted && !budget.timedOut)
        wireLogger.error('[wire:service] owner I/O failed', {
          service: call.service,
          id: call.id,
          error,
        });
      const delivery =
        error instanceof UnixClientTransportError && error.delivery === 'not-dispatched'
          ? 'not-dispatched'
          : dispatched
            ? 'unknown'
            : 'not-dispatched';
      await close();
      const targetRefused =
        error instanceof UnixClientTransportError && error.code === 'UNIX_TARGET_REFUSED';
      const code = budget.timedOut
        ? 'timeout'
        : signal.aborted
          ? 'cancelled'
          : targetRefused
            ? 'denied'
            : isOverLimit(error)
              ? 'invalid-response'
              : 'unavailable';
      const outcome = serviceFailure(
        code,
        delivery,
        null,
        code === 'denied' ? 'policy' : 'none',
        undefined,
        budget.timedOut
          ? 'executor-deadline'
          : signal.aborted
            ? serviceAbortOrigin(signal)
            : undefined,
      );
      return {
        accepted: false,
        outcome: isOverLimit(error) ? overLimit(call, outcome) : outcome,
      };
    } finally {
      if (!handedOff) await close();
    }
  }
}
