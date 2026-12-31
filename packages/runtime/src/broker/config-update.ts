import type { BrokerConfig } from '../config/broker.ts';
import { sortedDeep } from '../json.ts';

/** Result of attempting to apply a validated configuration without restarting the half. */
export type InPlaceUpdateResult = 'applied' | 'restart';

function canonicalJson(value: unknown): string {
  return JSON.stringify(sortedDeep(value));
}

/**
 * Strips ONLY the fields that `BrokerHandle.update` explicitly applies in place so every other
 * field — including any future field added to `BrokerConfig` or `nodes[*]` — stays in the
 * compared residue and forces a full restart rather than being silently ignored.
 */
function stripBrokerLiveFields(config: BrokerConfig): unknown {
  const {
    capabilities: _capabilities,
    commandGrants: _commandGrants,
    sshGrants: _sshGrants,
    serviceGrants: _serviceGrants,
    serviceNamespaces: _serviceNamespaces,
    topics: _topics,
    topicNamespaces: _topicNamespaces,
    admission,
    revokedTokenSha256s,
    nodes,
    ...rest
  } = config;
  const {
    maxStreamBytes: _maxStreamBytes,
    maxStreamWindowBytes: _maxStreamWindowBytes,
    ...staticAdmission
  } = admission;
  return {
    ...rest,
    admission: staticAdmission,
    revokedTokenSha256s: [...revokedTokenSha256s].sort(),
    nodes: [...nodes]
      .sort((left, right) => left.id.localeCompare(right.id))
      .map((node) => {
        const { zone: _zone, note: _note, tokenSha256s, addresses, ...nodeRest } = node;
        return {
          ...nodeRest,
          tokenSha256s: [...tokenSha256s].sort(),
          addresses: addresses === undefined ? null : [...addresses].sort(),
        };
      }),
  };
}

/**
 * Whether `next` differs from `current` solely in policy/table fields that the running broker can
 * swap in place without closing WebSocket lanes or dropping unaffected SSH/stream/event sessions.
 *
 * Fields that may change in place: `capabilities`, `commandGrants`, `sshGrants`, `serviceGrants`,
 * `serviceNamespaces`, `topics`, `topicNamespaces`, `admission.maxStreamBytes`,
 * `admission.maxStreamWindowBytes`, and `nodes[*].zone` / `nodes[*].note` for the existing roster.
 * Every other field (including any future field) requires full replacement.
 */
export function canUpdateBrokerInPlace(
  current: BrokerConfig,
  next: BrokerConfig,
): boolean {
  return (
    canonicalJson(stripBrokerLiveFields(current)) ===
    canonicalJson(stripBrokerLiveFields(next))
  );
}
