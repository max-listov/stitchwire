import { MAX_DECLARED_SERVICES } from '../../../contracts/src/service/declaration.ts';
import type { NodeConfig } from '../config/node.ts';
import { sortedDeep } from '../json.ts';

function canonicalJson(value: unknown): string {
  return JSON.stringify(sortedDeep(value));
}

/**
 * Strips ONLY the fields that `Agent.update` explicitly applies in place so every other field —
 * including any future field added to `NodeConfig`, `services`, `events`, `events.namespaces`, or
 * `ssh` — stays in the compared residue and forces a full restart rather than being silently ignored.
 */
function stripNodeLiveFields(config: NodeConfig): unknown {
  const {
    services,
    events,
    defaultTimeoutMs: _defaultTimeoutMs,
    ssh,
    direct,
    ...rest
  } = config;
  const {
    bindings: _bindings,
    grants: _grants,
    namespaces: _serviceNamespaces,
    descriptors: _serviceDescriptors,
    dropInDir: _serviceDropInDir,
    ...staticServices
  } = services;
  const {
    publish: _publish,
    subscribe: _subscribe,
    namespaces: eventNamespaces,
    descriptors: _eventDescriptors,
    dropInDir: _eventDropInDir,
    ...staticEvents
  } = events;
  const {
    publish: _eventPublishNamespaces,
    subscribe: _eventSubscribeNamespaces,
    ...staticEventNamespaces
  } = eventNamespaces;
  const {
    enabled: _enabled,
    allowCallers: _allowCallers,
    maxLifetimeMs: _maxLifetimeMs,
    idleTimeoutMs: _idleTimeoutMs,
    ...staticSsh
  } = ssh;
  const { peers: _directPeers, sshCallers: _directSshCallers, ...staticDirect } = direct;
  return {
    ...rest,
    services: staticServices,
    events: { ...staticEvents, namespaces: staticEventNamespaces },
    ssh: staticSsh,
    direct: staticDirect,
  };
}

/** Total per-service key slots needed by `streamExecutionAdmission` for `config`. */
export function requiredServiceStreamKeys(
  config: Pick<NodeConfig, 'services'>,
  serviceDropInActive: boolean,
): number {
  const declaredSlots = serviceDropInActive
    ? MAX_DECLARED_SERVICES
    : config.services.descriptors.length;
  return config.services.bindings.length + declaredSlots;
}

/**
 * Whether `next` differs from `current` solely in fields the running agent can swap in place
 * without closing `agent.sock` or broker lanes.
 *
 * Fields that may change in place: `services` (`descriptors`, `dropInDir`, `bindings`, `grants`,
 * `namespaces`), `events` (`descriptors`, `dropInDir`, `publish`, `subscribe`, `namespaces`),
 * `ssh` (`enabled`, `allowCallers`, `maxLifetimeMs`, `idleTimeoutMs`), and `defaultTimeoutMs`.
 * Every other field (including any future field) requires full replacement.
 *
 * If the new configuration requires more per-service stream admission keys than the pool reserved
 * at startup (for example, enabling a previously disabled `services.d/` drop-in directory or adding
 * descriptors when drop-in was `null`), returns `false` so a full replacement resizes the pool.
 */
export function canUpdateNodeInPlace(
  current: NodeConfig,
  next: NodeConfig,
  reservedServiceKeys: number,
  nextServiceDropInActive: boolean,
): boolean {
  if (requiredServiceStreamKeys(next, nextServiceDropInActive) > reservedServiceKeys) {
    return false;
  }
  return (
    canonicalJson(stripNodeLiveFields(current)) ===
    canonicalJson(stripNodeLiveFields(next))
  );
}
