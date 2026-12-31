import { utf8ByteLength } from '../../../contracts/src/protocol/payload.ts';
import { serviceOperationTimeout } from '../../../contracts/src/service/budgets.ts';
import type {
  ServiceIngress,
  ServiceRoute,
} from '../../../contracts/src/service/contracts.ts';
import type {
  ServiceBinding,
  ServiceDescriptor,
  ServiceEffect,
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

/** Whether `policy` admits a device call/stream to `(service, operation, effect)` under optional `devicePermissions`. */
function deviceScopeAdmits(
  policy: ServicePolicy,
  service: string,
  operation: string,
  effect: ServiceEffect | undefined,
  devicePermissions: readonly string[] | undefined,
): boolean {
  return (policy.devices ?? []).some((entry) => {
    if (entry.service !== service) return false;
    const scopeMatches =
      entry.scope.kind === 'operation'
        ? entry.scope.operation === operation
        : effect === undefined || effect === 'read';
    if (!scopeMatches) return false;
    if (devicePermissions === undefined) return true;
    const needed =
      entry.scope.permission ?? (entry.scope.kind === 'service-read' ? 'read' : effect);
    return needed !== undefined && devicePermissions.includes(needed);
  });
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

/** Whether `policy` still holds a binding and grant admitting an active service stream. */
export function isServiceStreamStillAuthorized(
  policy: ServicePolicy,
  nodeId: string,
  open: {
    from: string;
    to: string;
    device?: true | undefined;
    devicePermissions?: readonly string[] | undefined;
    effect?: ServiceEffect | undefined;
    source: { kind: 'service'; service: string; operation: string };
  },
): boolean {
  if (open.to !== nodeId) return false;
  if (!policy.bindings.some((item) => item.service === open.source.service)) return false;
  if (open.device === true) {
    return deviceScopeAdmits(
      policy,
      open.source.service,
      open.source.operation,
      open.effect,
      open.devicePermissions,
    );
  }
  if (open.devicePermissions !== undefined) return false;
  return (
    authorizeServiceRoute(policy.grants, {
      id: '00000000-0000-4000-8000-000000000000',
      from: open.from,
      to: open.to,
      service: open.source.service,
      operation: open.source.operation,
      payload: '{}',
      timeoutMs: 1,
    }) !== null
  );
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
    // Left out, the call is served by the revision that stands (`ServiceCallSchema`).
    (call.revision !== undefined && descriptor.revision !== call.revision)
  )
    return { accepted: false, code: 'unsupported' };
  const operation = descriptor.operations.find((item) => item.id === call.operation);
  if (!operation) return { accepted: false, code: 'unsupported' };
  if (call.device === true) {
    if (
      !deviceScopeAdmits(
        policy,
        call.service,
        call.operation,
        operation.effect,
        call.devicePermissions,
      )
    )
      return { accepted: false, code: 'denied' };
  } else {
    if (call.devicePermissions !== undefined) return { accepted: false, code: 'denied' };
    const scopes = grantsOf(policy.grants, call).map((grant) => grant.scope);
    const exact = scopes.some(
      (scope) => scope.kind === 'operation' && scope.operation === call.operation,
    );
    const serviceRead = scopes.some((scope) => scope.kind === 'service-read');
    if (!exact && !(serviceRead && operation.effect === 'read'))
      return { accepted: false, code: 'denied' };
  }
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
  // Without a revision the caller may know other limits, so a longer wait is shortened, not refused.
  const timeoutMs =
    call.device === true || call.revision === undefined
      ? Math.min(call.timeoutMs, limits.timeoutMs)
      : call.timeoutMs;
  if (timeoutMs > limits.timeoutMs || utf8ByteLength(call.payload) > limits.requestBytes)
    return { accepted: false, code: 'invalid-request' };
  return {
    accepted: true,
    binding,
    operation,
    effect: operation.effect,
    limits: { ...limits, timeoutMs },
    ingress: {
      v: 1,
      id: call.id,
      caller: call.from,
      ...(call.device === true ? { device: true as const } : {}),
      ...(call.callerProcess === undefined ? {} : { callerProcess: call.callerProcess }),
      service: call.service,
      revision: descriptor.revision,
      operation: call.operation,
      payload: call.payload,
    },
  };
}
