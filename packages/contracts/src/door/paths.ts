/**
 * The single source of truth for local Unix door prefixes and endpoint paths.
 *
 * Both the StitchKit door contracts (`localContract`, `streamDoorContract`, `eventDoorContract`,
 * `serviceContract`) and the lightweight local client import from here, so moving a prefix or
 * endpoint path moves both sides together without forcing the client to import `defineContract`.
 */
export const DOOR_ROUTE_SPEC = {
  local: {
    prefix: 'wire',
    paths: {
      peerObservation: '/peer-observation',
      call: '/call',
      status: '/status',
      brokerHealth: '/broker-health',
      inviteDevice: '/devices/invite',
      listDevices: '/devices',
      revokeDevice: '/devices/revoke',
    },
  },
  stream: {
    prefix: 'wire',
    paths: {
      stream: '/stream',
      state: '/state',
    },
  },
  events: {
    prefix: 'wire/events',
    paths: {
      publish: '/publish',
      subscribe: '/subscribe',
    },
  },
  service: {
    prefix: 'wire',
    paths: {
      invokeService: '/services/invoke',
    },
  },
} as const;

function composeDoorPath(prefix: string, path: string): string {
  const clean = prefix.replace(/^\/+|\/+$/g, '');
  return clean === '' ? path : `/${clean}${path}`;
}

export const DOOR = {
  call: composeDoorPath(DOOR_ROUTE_SPEC.local.prefix, DOOR_ROUTE_SPEC.local.paths.call),
  status: composeDoorPath(
    DOOR_ROUTE_SPEC.local.prefix,
    DOOR_ROUTE_SPEC.local.paths.status,
  ),
  peerObservation: composeDoorPath(
    DOOR_ROUTE_SPEC.local.prefix,
    DOOR_ROUTE_SPEC.local.paths.peerObservation,
  ),
  brokerHealth: composeDoorPath(
    DOOR_ROUTE_SPEC.local.prefix,
    DOOR_ROUTE_SPEC.local.paths.brokerHealth,
  ),
  inviteDevice: composeDoorPath(
    DOOR_ROUTE_SPEC.local.prefix,
    DOOR_ROUTE_SPEC.local.paths.inviteDevice,
  ),
  listDevices: composeDoorPath(
    DOOR_ROUTE_SPEC.local.prefix,
    DOOR_ROUTE_SPEC.local.paths.listDevices,
  ),
  revokeDevice: composeDoorPath(
    DOOR_ROUTE_SPEC.local.prefix,
    DOOR_ROUTE_SPEC.local.paths.revokeDevice,
  ),
  stream: composeDoorPath(
    DOOR_ROUTE_SPEC.stream.prefix,
    DOOR_ROUTE_SPEC.stream.paths.stream,
  ),
  state: composeDoorPath(
    DOOR_ROUTE_SPEC.stream.prefix,
    DOOR_ROUTE_SPEC.stream.paths.state,
  ),
  publish: composeDoorPath(
    DOOR_ROUTE_SPEC.events.prefix,
    DOOR_ROUTE_SPEC.events.paths.publish,
  ),
  subscribe: composeDoorPath(
    DOOR_ROUTE_SPEC.events.prefix,
    DOOR_ROUTE_SPEC.events.paths.subscribe,
  ),
  invokeService: composeDoorPath(
    DOOR_ROUTE_SPEC.service.prefix,
    DOOR_ROUTE_SPEC.service.paths.invokeService,
  ),
} as const;

/**
 * The composed path of a door endpoint, read from the contract that defines it.
 *
 * `defineContract` computes `prefix + path` when it registers a typed handler, but does not hand
 * that string back. A raw route, a client and a document that each restate the composition by hand
 * diverge silently the moment a prefix changes: the type checker sees string literals that are
 * individually valid. Deriving the path here keeps the contract the only place the composition
 * exists.
 */
export function doorPath<T extends Record<string, { path: string }>>(
  contract: { meta: { prefix: string }; endpoints: T },
  endpoint: keyof T & string,
): string {
  const definition = contract.endpoints[endpoint];
  if (definition === undefined) throw new Error(`unknown door endpoint: ${endpoint}`);
  return composeDoorPath(contract.meta.prefix, definition.path);
}
