import { createBoundedAdmission } from 'stitchkit/application';
import type { DevicePermission } from '../../../contracts/src/device/contracts.ts';
import type { TransportCause } from '../../../contracts/src/protocol/failure.ts';
import { WIRE_PROTOCOL_VERSION } from '../../../contracts/src/protocol/protocol-version.ts';
import {
  SERVICE_MAX_INFLIGHT,
  type ServiceResult,
  type ServiceRoute,
  serviceFailure,
} from '../../../contracts/src/service/contracts.ts';
import {
  CallerServiceCancellationSchema,
  type ServiceCancellationOrigin,
} from '../../../contracts/src/service/diagnostics.ts';
import type { ServiceGrant } from '../../../contracts/src/service/policy-schema.ts';
import type { ServiceAudit, ServiceAuditFacts } from './audit-schema.ts';
import { authorizeServiceRoute } from './policy.ts';

interface Pending {
  caller: string;
  target: string;
  call: ServiceRoute;
  settle(result: ServiceResult): void;
}
/** Where a service router's calls, results and cancellations go, and where its journal entries are written. */
export interface ServiceSink {
  target(node: string): string | undefined;
  /** Wire protocol version of the currently serving socket for `node`, when known. */
  targetProtocol?(node: string): number | undefined;
  invoke(socket: string, call: ServiceRoute): void;
  result(socket: string, result: ServiceResult): void;
  cancel(socket: string, id: string, to: string, origin: ServiceCancellationOrigin): void;
  audit(
    call: ServiceRoute,
    phase: ServiceAudit['phase'],
    outcome: ServiceAudit['outcome'],
    facts: ServiceAuditFacts,
  ): void;
}

/** Default broker-wide and per-caller ceilings when `ServiceRouter` is built without explicit admission. */
const DEFAULT_MAX_SERVICE_CALLS_TOTAL = 256;
const DEFAULT_MAX_SERVICE_CALLS_PER_CALLER = 64;

export interface ServiceRouterAdmission {
  readonly maxServiceCallsTotal?: number;
  readonly maxServiceCallsPerCaller?: number;
  readonly declaredNodes?: number;
}

export class ServiceRouter {
  private readonly pending = new Map<string, Pending>();
  private readonly admission;
  constructor(
    /** Read on every call: nodes declare grants for their owners' services while the broker runs. */
    private readonly grants: () => readonly ServiceGrant[],
    private readonly io: ServiceSink,
    /** Why this caller may call no service at all (an outer node), or null; read before any grant. */
    private readonly callerRefusal: (node: string) => string | null,
    admission?: ServiceRouterAdmission,
    /** The nodes a device may call; undefined for a caller that is not a paired device. */
    private readonly deviceNodes: (
      caller: string,
    ) => readonly string[] | undefined = () => undefined,
    /** Optional permission set restricting a paired device; undefined when unrestricted. */
    private readonly devicePermissions: (
      caller: string,
    ) => readonly DevicePermission[] | undefined = () => undefined,
  ) {
    // Keyed admission sizes `maxKeys` to the authenticated roster (`declaredNodes`) so large fleets
    // do not reject distinct callers on key-table capacity while staying strictly bounded.
    this.admission = createBoundedAdmission({
      policy: {
        global: {
          maxConcurrent:
            admission?.maxServiceCallsTotal ?? DEFAULT_MAX_SERVICE_CALLS_TOTAL,
        },
        perKey: {
          maxConcurrent:
            admission?.maxServiceCallsPerCaller ?? DEFAULT_MAX_SERVICE_CALLS_PER_CALLER,
          maxKeys: Math.max(1, admission?.declaredNodes ?? SERVICE_MAX_INFLIGHT),
        },
      },
    });
  }
  call(caller: string, node: string, input: ServiceRoute): void {
    const started = performance.now();
    const facts = (
      responseBytes: number | null,
      delivery: ServiceAudit['delivery'],
      transportCause: TransportCause | null = null,
    ) => ({
      ms: performance.now() - started,
      requestBytes: Buffer.byteLength(input.payload),
      responseBytes,
      delivery,
      transportCause,
    });
    const reject = (
      code: Parameters<typeof serviceFailure>[0],
      transportCause: Parameters<typeof serviceFailure>[2] = null,
      cancellationOrigin?: ServiceCancellationOrigin,
    ) => {
      this.io.audit({ ...input, from: node }, 'result', code, {
        ...facts(null, 'not-dispatched', transportCause),
        ...(cancellationOrigin === undefined ? {} : { cancellationOrigin }),
      });
      this.io.result(caller, {
        id: input.id,
        from: input.to,
        outcome: serviceFailure(
          code,
          'not-dispatched',
          transportCause,
          undefined,
          undefined,
          cancellationOrigin,
        ),
      });
    };
    if (input.from !== node || this.pending.has(input.id)) {
      reject('denied');
      return;
    }
    const outer = this.callerRefusal(node);
    if (outer !== null) {
      this.io.audit(
        { ...input, from: node },
        'result',
        'denied',
        facts(null, 'not-dispatched'),
      );
      this.io.result(caller, {
        id: input.id,
        from: input.to,
        outcome: serviceFailure('denied', 'not-dispatched', null, 'policy', outer),
      });
      return;
    }
    // Which services a device may call is for each node it calls, by the declarations of their owners;
    // here it is held to its list of nodes, and one outside it is refused like one that does not exist.
    // A node that says it is a device, the reverse, or any caller supplying `devicePermissions` is refused.
    if (input.devicePermissions !== undefined) {
      reject('denied');
      return;
    }
    const nodes = this.deviceNodes(node);
    if (
      (nodes !== undefined) !== (input.device === true) ||
      (nodes !== undefined && input.callerProcess !== undefined)
    ) {
      reject('denied');
      return;
    }
    const permissions = nodes === undefined ? undefined : this.devicePermissions(node);
    const call =
      nodes === undefined
        ? authorizeServiceRoute(this.grants(), input)
        : nodes.includes(input.to)
          ? permissions === undefined
            ? input
            : { ...input, devicePermissions: [...permissions] }
          : null;
    if (!call) {
      reject('denied');
      return;
    }
    const target = this.io.target(call.to);
    if (!target) {
      reject('offline', 'target-offline');
      return;
    }
    // Fail closed if a restricted device targets a protocol-1 node that cannot enforce `devicePermissions`.
    if (
      call.devicePermissions !== undefined &&
      this.io.targetProtocol !== undefined &&
      (this.io.targetProtocol(call.to) ?? 1) < WIRE_PROTOCOL_VERSION
    ) {
      reject('denied');
      return;
    }
    const admitted = this.admission.acquire(node);
    if (admitted.outcome === 'refused') {
      reject('capacity');
      return;
    }
    const timeoutMs = Math.floor(call.timeoutMs - (performance.now() - started));
    if (timeoutMs <= 0) {
      admitted.lease.release();
      reject('timeout', null, 'broker-deadline');
      return;
    }
    const settle = (result: ServiceResult) => {
      if (!this.pending.delete(call.id)) return;
      clearTimeout(timer);
      admitted.lease.release();
      this.io.audit(
        call,
        'result',
        result.outcome.status === 'failure' ? result.outcome.code : 'received',
        {
          ...facts(
            result.outcome.status === 'failure'
              ? null
              : Buffer.byteLength(result.outcome.payload),
            result.outcome.status === 'failure' ? result.outcome.delivery : 'delivered',
            result.outcome.status === 'failure'
              ? (result.outcome.transportCause ?? null)
              : null,
          ),
          ...(result.outcome.status === 'failure' &&
          result.outcome.cancellationOrigin !== undefined
            ? { cancellationOrigin: result.outcome.cancellationOrigin }
            : {}),
        },
      );
      this.io.result(caller, result);
    };
    const timer = setTimeout(() => {
      this.io.cancel(target, call.id, call.to, 'broker-deadline');
      settle({
        id: call.id,
        from: call.to,
        outcome: serviceFailure(
          'timeout',
          'unknown',
          null,
          'none',
          undefined,
          'broker-deadline',
        ),
      });
    }, timeoutMs);
    this.pending.set(call.id, { caller, target, call, settle });
    this.io.audit(call, 'dispatch', 'admitted', facts(null, null));
    this.io.invoke(target, { ...call, timeoutMs });
  }
  result(socket: string, result: ServiceResult): void {
    const entry = this.pending.get(result.id);
    if (entry?.target === socket && result.from === entry.call.to) entry.settle(result);
  }
  cancel(socket: string, id: string, origin: ServiceCancellationOrigin): void {
    if (!CallerServiceCancellationSchema.safeParse(origin).success) return;
    this.cancelPending(socket, id, origin);
  }
  private cancelPending(
    socket: string,
    id: string,
    origin: ServiceCancellationOrigin,
  ): void {
    const entry = this.pending.get(id);
    if (entry?.caller !== socket) return;
    this.io.cancel(entry.target, id, entry.call.to, origin);
    entry.settle({
      id,
      from: entry.call.to,
      outcome: serviceFailure('cancelled', 'unknown', null, 'none', undefined, origin),
    });
  }
  disconnect(socket: string): void {
    for (const [id, entry] of this.pending) {
      if (entry.caller === socket) this.cancelPending(socket, id, 'caller-disconnect');
      else if (entry.target === socket)
        entry.settle({
          id,
          from: entry.call.to,
          outcome: serviceFailure(
            'unavailable',
            'unknown',
            'lane-lost-after-dispatch',
            'none',
            undefined,
            'target-disconnect',
          ),
        });
    }
  }
  stop(): void {
    this.admission.stopAdmission();
    for (const entry of this.pending.values())
      this.cancelPending(entry.caller, entry.call.id, 'broker-shutdown');
  }
}
