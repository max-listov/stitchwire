import { utf8ByteLength } from '../../../contracts/src/protocol/payload.ts';
import { serviceOperationTimeout } from '../../../contracts/src/service/budgets.ts';
import type {
  ServiceIngress,
  ServiceRoute,
} from '../../../contracts/src/service/contracts.ts';
import type {
  ServiceBinding,
  ServiceDescriptor,
  ServiceGrant,
  ServicePolicy,
} from '../../../contracts/src/service/policy-schema.ts';

const EMPTY_GRANTS: readonly ServiceGrant[] = Object.freeze([]);

/**
 * Injective length-prefixed composite key for `(caller, target, service)` so arbitrary characters
 * in identifiers can never collide across segment boundaries.
 */
function grantRouteKey(caller: string, target: string, service: string): string {
  return `${caller.length}:${caller}|${target.length}:${target}|${service.length}:${service}`;
}

/**
 * Lazily constructed per-grant-table lookup index keyed by the `ServiceGrant[]` array reference.
 * Reuses O(1) buckets across repeated authorizations against the same grant table and lets garbage
 * collection reclaim indexes once a replaced table is no longer referenced.
 */
const grantIndex = new WeakMap<
  readonly ServiceGrant[],
  Map<string, readonly ServiceGrant[]>
>();

function indexFor(grants: readonly ServiceGrant[]): Map<string, readonly ServiceGrant[]> {
  let byRoute = grantIndex.get(grants);
  if (byRoute !== undefined) return byRoute;
  const built = new Map<string, ServiceGrant[]>();
  for (const grant of grants) {
    const key = grantRouteKey(grant.caller, grant.target, grant.service);
    const bucket = built.get(key);
    if (bucket === undefined) built.set(key, [grant]);
    else bucket.push(grant);
  }
  byRoute = built;
  grantIndex.set(grants, byRoute);
  return byRoute;
}

/** The grants that name this caller, this target and this service: all that can admit the call. */
function grantsOf(
  grants: readonly ServiceGrant[],
  call: ServiceRoute,
): readonly ServiceGrant[] {
  if (grants.length === 0) return EMPTY_GRANTS;
  return (
    indexFor(grants).get(grantRouteKey(call.from, call.to, call.service)) ?? EMPTY_GRANTS
  );
}

/** The broker knows exact operation grants but does not receive local socket paths or domain DTOs. */
export function authorizeServiceRoute(
  grants: readonly ServiceGrant[],
  call: ServiceRoute,
): ServiceRoute | null {
  for (const grant of grantsOf(grants, call)) {
    if (grant.scope.kind === 'service-read' || grant.scope.operation === call.operation)
      return call;
  }
  return null;
}

export type ServiceResolution =
  | { accepted: false; code: 'denied' | 'unsupported' | 'invalid-request' }
  | {
      accepted: true;
      binding: ServiceBinding;
      operation: ServiceDescriptor['operations'][number];
      effect: string;
      limits: {
        requestBytes: number;
        responseBytes: number;
        timeoutMs: number;
        maxInflight: number;
      };
      ingress: ServiceIngress;
    };

/** Call and policy are parsed at ingress/config boundaries. This resolver has no I/O, timers,
 * admission leases or fallback; it cannot grant execution merely by recognizing a service. */
export function resolveService(
  policy: ServicePolicy,
  nodeId: string,
  call: ServiceRoute,
  descriptor: ServiceDescriptor,
): ServiceResolution {
  if (call.to !== nodeId) return { accepted: false, code: 'denied' };
  const binding = policy.bindings.find((item) => item.service === call.service);
  if (
    !binding ||
    descriptor.service !== binding.service ||
    descriptor.revision !== call.revision
  )
    return { accepted: false, code: 'unsupported' };
  const operation = descriptor.operations.find((item) => item.id === call.operation);
  if (!operation) return { accepted: false, code: 'unsupported' };
  const matching = grantsOf(policy.grants, call);
  const exact = matching.some(
    (grant) =>
      grant.scope.kind === 'operation' && grant.scope.operation === call.operation,
  );
  const serviceRead = matching.some((grant) => grant.scope.kind === 'service-read');
  if (!exact && !(serviceRead && operation.effect === 'read'))
    return { accepted: false, code: 'denied' };
  const isStream = operation.response.kind === 'stream';
  // Streaming operations consult optional `binding.streamLimits` when configured so multi-megabyte
  // or multi-minute streams are decoupled from unary `binding.limits`; unary calls always use unary limits.
  const bindingResponseBytes = isStream
    ? (binding.streamLimits?.responseBytes ?? binding.limits.responseBytes)
    : binding.limits.responseBytes;
  const bindingTimeoutMs = isStream
    ? (binding.streamLimits?.lifetimeMs ?? binding.limits.timeoutMs)
    : binding.limits.timeoutMs;
  const limits = {
    requestBytes: Math.min(binding.limits.requestBytes, operation.limits.requestBytes),
    responseBytes: Math.min(bindingResponseBytes, operation.limits.responseBytes),
    timeoutMs: Math.min(bindingTimeoutMs, serviceOperationTimeout(operation)),
    maxInflight: Math.min(binding.maxInflight, descriptor.maxInflight),
  };
  if (
    call.timeoutMs > limits.timeoutMs ||
    utf8ByteLength(call.payload) > limits.requestBytes
  )
    return { accepted: false, code: 'invalid-request' };
  return {
    accepted: true,
    binding,
    operation,
    effect: operation.effect,
    limits: { ...limits, timeoutMs: call.timeoutMs },
    ingress: {
      v: 1,
      id: call.id,
      caller: call.from,
      service: call.service,
      revision: call.revision,
      operation: call.operation,
      payload: call.payload,
    },
  };
}
