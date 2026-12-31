import { ownEntry } from '../json.ts';
/**
 * Who is registered, who is connected, and who may call whom.
 *
 * The two questions are deliberately separate. Authentication says "this socket is really `alpha`";
 * authorisation says "`alpha` may call `worker`". Collapsing them is how a valid credential turns into
 * blanket reach across the whole fleet.
 */

import { secretsEqual } from 'stitchkit/server';
import type { DirectEndpoint } from '../../../contracts/src/protocol/direct.ts';
import type { NodeId, NodeZone } from '../../../contracts/src/protocol/identity.ts';
import { nowIso } from '../../../contracts/src/protocol/identity.ts';
import type {
  Departure,
  DepartureKind,
  Presence,
} from '../../../contracts/src/protocol/presence.ts';
import type { BrokerConfig, CapabilityOperation } from '../config/broker.ts';
import { sha256 } from '../config/io.ts';

interface Connection {
  /** Socket.IO puts every socket in a room named by its own id, so this doubles as the
   *  one-connection address that contract-validated `to()` needs. */
  socketId: string;
  nodeId: NodeId;
  serves: boolean;
  version: string;
  protocolVersion?: number;
  since: string;
  /** Offline ISO 3166-1 alpha-2 country observed at admission, or `null` when unknown/private. */
  country?: string | null;
}

/**
 * Read the transport's reason, and refuse to over-read it.
 *
 * The mapping is a closed list because the classification is a promise: `announced` means the node
 * said goodbye, and nothing else may claim that. Everything unrecognised — a socket.io version with
 * new wording, a reason we have never seen — becomes `lost`, which is the value that promises the
 * least. Defaulting the other way would let an unexplained absence read as an explained one, which
 * is the failure this whole field exists to remove.
 */
export function classifyDeparture(reason: string): DepartureKind {
  if (
    reason === 'client namespace disconnect' ||
    reason === 'server namespace disconnect'
  )
    return 'announced';
  if (reason === 'server shutting down' || reason === 'forced server close')
    return 'broker-restart';
  return 'lost';
}

/**
 * The one form an address takes here. A dual-stack socket reports an IPv4 peer as `::ffff:a.b.c.d`;
 * compared as written, the same machine would match a roster entry on one listener and not another.
 */
export function canonicalAddress(address: string): string {
  const trimmed = address.trim().toLowerCase();
  return trimmed.startsWith('::ffff:') && trimmed.includes('.')
    ? trimmed.slice('::ffff:'.length)
    : trimmed;
}

/** Presence fields owned directly by the connection registry, before release standing is folded in. */
export type RegistryPresence = Omit<Presence, 'behind' | 'versionSeenAt'>;

/** Why a credential was not admitted, for the journal; the peer only ever learns that it was not. */
export type Authentication = { ok: true } | { ok: false; detail: string };

interface KnownNode {
  digests: string[];
  zone: NodeZone | null;
  addresses: ReadonlySet<string> | null;
}

export interface PreparedRegistryPolicy {
  readonly capabilities: BrokerConfig['capabilities'];
  readonly commandGrants: BrokerConfig['commandGrants'];
  readonly sshGrants: BrokerConfig['sshGrants'];
  readonly zones: ReadonlyMap<NodeId, NodeZone | null>;
  readonly zonesChanged: readonly NodeId[];
  readonly becameOuter: readonly NodeId[];
  readonly becameInner: readonly NodeId[];
}

export class Registry {
  private readonly known: Map<NodeId, KnownNode>;
  private readonly revoked: readonly string[];
  private capabilities: BrokerConfig['capabilities'];
  private commandGrants: BrokerConfig['commandGrants'];
  private sshGrants: BrokerConfig['sshGrants'];
  private readonly sockets = new Map<string, Connection>();
  /** Per-node socket index kept in lockstep with `sockets` so routing and presence scan only one
   *  node's connections instead of the whole connected fleet. */
  private readonly byNode = new Map<NodeId, Map<string, Connection>>();
  /** The last departure per node, kept for nodes that are currently offline AND for ones that
   *  came back: "it flapped an hour ago" is information a live row should not hide. */
  private readonly departures = new Map<NodeId, Departure>();
  /** The last observed country per node, preserved while offline until reconnect or broker restart. */
  private readonly lastCountries = new Map<NodeId, string | null>();
  /** Ephemeral LAN direct mTLS routing hints announced by connected inner serving nodes. */
  private readonly directEndpoints = new Map<NodeId, DirectEndpoint[]>();
  /**
   * When this registry started remembering.
   *
   * `departure: null` means "no departure recorded", and that is two different facts: the node has
   * never left, or this broker was restarted since and forgot. Without this horizon a consumer
   * cannot tell them apart — and after every rollout every row is null, so the reassuring reading
   * is the wrong one exactly when the fleet has just been disturbed.
   */
  readonly observingSince: string = nowIso();

  constructor(config: BrokerConfig) {
    this.known = new Map(
      config.nodes.map((n) => [
        n.id,
        {
          digests: n.tokenSha256s,
          zone: n.zone ?? null,
          addresses:
            n.addresses === undefined ? null : new Set(n.addresses.map(canonicalAddress)),
        },
      ]),
    );
    this.revoked = config.revokedTokenSha256s;
    this.capabilities = config.capabilities;
    this.commandGrants = config.commandGrants;
    this.sshGrants = config.sshGrants;
  }

  /**
   * Is this the node it claims to be, presenting from where it may?
   *
   * The revocation list is read before the roster, so a digest that is both revoked and listed is
   * refused. `address` is where the connection came from as this broker attributes it; null when it
   * could not be told, which a bound credential treats as a mismatch — an unknown origin is not the
   * machine the credential belongs to.
   */
  authenticate(nodeId: string, token: string, address: string | null): Authentication {
    const node = this.known.get(nodeId);
    if (node === undefined) return { ok: false, detail: 'unknown node' };
    // Digests are compared, not secrets, and in constant time: a check that returns early tells its
    // own answer through timing.
    const actual = sha256(token);
    if (this.revoked.some((digest) => secretsEqual(actual, digest)))
      return { ok: false, detail: 'revoked token' };
    if (!node.digests.some((digest) => secretsEqual(actual, digest)))
      return { ok: false, detail: 'bad token' };
    if (
      node.addresses !== null &&
      (address === null || !node.addresses.has(canonicalAddress(address)))
    )
      return {
        ok: false,
        detail: `token presented from ${address ?? 'an unknown address'}, outside the addresses bound to this node`,
      };
    return { ok: true };
  }

  /** The zone the roster states for this node; null when it states none (served as inner). */
  zoneOf(nodeId: NodeId): NodeZone | null {
    return this.known.get(nodeId)?.zone ?? null;
  }

  /** Whether this node is on the roster and not outside the trust boundary. */
  isInner(nodeId: NodeId): boolean {
    return this.known.has(nodeId) && !this.isOuter(nodeId);
  }

  isOuter(nodeId: NodeId): boolean {
    return this.zoneOf(nodeId) === 'outer';
  }

  /**
   * The reason an outer node may not do what it asked, or null for an inner one. Every plane that
   * refuses an outer caller says it in these words, so the journal and the caller read one sentence.
   */
  outerRefusal(nodeId: NodeId, attempted: string): string | null {
    return this.isOuter(nodeId)
      ? `${nodeId} is an outer node: it answers calls and may not ${attempted}`
      : null;
  }

  /**
   * Default-deny. An unlisted caller reaches nobody, and `*` is the only way to say "everyone".
   *
   * An outer node is held to its zone whatever the table says: it probes and streams to nobody, and
   * publishes and reads only as its own producer.
   */
  mayPerform(operation: CapabilityOperation, from: NodeId, to: NodeId): boolean {
    if (
      this.isOuter(from) &&
      (operation === 'peer' || operation === 'stream' || to !== from)
    )
      return false;
    const grants = ownEntry(this.capabilities, from);
    if (grants === undefined) return false;
    return grants.some(
      (grant) =>
        grant.operation === operation &&
        (grant.targets.includes('*') || grant.targets.includes(to)),
    );
  }

  /**
   * Whether this caller may run this exact command on this target.
   *
   * Default-deny, like `mayPerform`, and with one difference that is the point of the whole field:
   * the command has no wildcard. A target may be `*` because rosters change; a command may not,
   * because the moment it can, the table stops saying which operations exist.
   */
  mayInvokeCommand(from: NodeId, to: NodeId, command: string): boolean {
    if (this.isOuter(from)) return false;
    return this.commandGrants.some(
      (grant) =>
        grant.caller === from &&
        grant.command === command &&
        (grant.targets.includes('*') || grant.targets.includes(to)),
    );
  }

  /**
   * Default-deny explicit named-pair authorization for the narrow SSH byte-stream exception
   * (ADR 0015). Outer callers and wildcards are never permitted.
   */
  mayOpenSsh(from: NodeId, to: NodeId): boolean {
    if (this.isOuter(from)) return false;
    return this.sshGrants.some((grant) => grant.caller === from && grant.target === to);
  }

  /** Updates live SSH grants immediately when a newer signed fleet edition arrives. */
  replaceSshGrants(grants: BrokerConfig['sshGrants']): void {
    this.sshGrants = grants;
  }

  /**
   * Phase 1 of an atomic broker policy swap: validate that the roster matches and compute zone
   * transitions without mutating any live table.
   */
  preparePolicyUpdate(config: BrokerConfig): PreparedRegistryPolicy {
    const zones = new Map<NodeId, NodeZone | null>();
    const zonesChanged: NodeId[] = [];
    const becameOuter: NodeId[] = [];
    const becameInner: NodeId[] = [];
    for (const node of config.nodes) {
      const existing = this.known.get(node.id);
      if (existing === undefined) {
        throw new Error(`cannot update unknown broker node '${node.id}' in place`);
      }
      const nextZone = node.zone ?? null;
      zones.set(node.id, nextZone);
      if (existing.zone !== nextZone) {
        zonesChanged.push(node.id);
        if (nextZone === 'outer') becameOuter.push(node.id);
        else if (existing.zone === 'outer') becameInner.push(node.id);
      }
    }
    if (zones.size !== this.known.size) {
      throw new Error('broker roster membership changed; full restart required');
    }
    return {
      capabilities: config.capabilities,
      commandGrants: config.commandGrants,
      sshGrants: config.sshGrants,
      zones,
      zonesChanged,
      becameOuter,
      becameInner,
    };
  }

  /** Phase 2: commit all prepared tables synchronously with no awaits in between. */
  commitPolicyUpdate(prepared: PreparedRegistryPolicy): void {
    this.capabilities = prepared.capabilities;
    this.commandGrants = prepared.commandGrants;
    this.sshGrants = prepared.sshGrants;
    for (const [nodeId, nextZone] of prepared.zones) {
      const entry = this.known.get(nodeId);
      if (entry !== undefined) entry.zone = nextZone;
    }
  }

  attach(socketId: string, conn: Connection): void {
    // Detach any prior entry for this socket id first so `sockets` and `byNode` never drift if a
    // socket id is reused across reconnects or node ids.
    if (this.sockets.has(socketId)) this.detach(socketId);
    this.sockets.set(socketId, conn);
    let nodeSockets = this.byNode.get(conn.nodeId);
    if (nodeSockets === undefined) {
      nodeSockets = new Map();
      this.byNode.set(conn.nodeId, nodeSockets);
    }
    nodeSockets.set(socketId, conn);
    if (conn.serves || this.serverFor(conn.nodeId) === undefined) {
      this.lastCountries.set(conn.nodeId, conn.country ?? null);
    }
  }

  detach(socketId: string): Connection | undefined {
    const conn = this.sockets.get(socketId);
    if (conn === undefined) return undefined;
    this.sockets.delete(socketId);
    const nodeSockets = this.byNode.get(conn.nodeId);
    if (nodeSockets !== undefined) {
      nodeSockets.delete(socketId);
      if (nodeSockets.size === 0) this.byNode.delete(conn.nodeId);
    }
    return conn;
  }

  /**
   * The single connection that receives inbound calls for a node.
   *
   * Newest wins: an agent that reconnects after a network drop may briefly overlap with its own
   * half-dead predecessor, and routing to the older socket would deliver into a void. A one-shot
   * caller never qualifies, so a CLI invocation cannot shadow the real agent for the moment it is
   * connected.
   */
  serverFor(nodeId: NodeId): Connection | undefined {
    const nodeSockets = this.byNode.get(nodeId);
    if (nodeSockets === undefined) return undefined;
    let best: Connection | undefined;
    for (const conn of nodeSockets.values()) {
      if (!conn.serves) continue;
      if (best === undefined || conn.since >= best.since) best = conn;
    }
    return best;
  }

  connectionsOf(nodeId: NodeId): Connection[] {
    const nodeSockets = this.byNode.get(nodeId);
    return nodeSockets === undefined ? [] : [...nodeSockets.values()];
  }

  /** Negotiated wire protocol version of an active socket, or `undefined` when not attached. */
  protocolVersionOf(socketId: string): number | undefined {
    return this.sockets.get(socketId)?.protocolVersion;
  }

  /** Record how a node's socket ended. Called for every disconnect, including the ones caused by
   *  this broker stopping — those are recorded too, precisely so a reader can tell them apart from
   *  the node's own departure instead of inferring. */
  recordDeparture(nodeId: NodeId, reason: string, at: string): void {
    this.departures.set(nodeId, { at, reason, kind: classifyDeparture(reason) });
  }

  /**
   * One registered node's presence computed in a single pass over its own connections.
   *
   * Tie-breaking matches `serverFor` and the fleet projection:
   * - `server` selects the newest serving socket (`>=`, so equal `since` prefers the later insertion);
   * - `since` is the earliest timestamp (`<`) across all sockets of the node, serving or not;
   * - `version` uses the winning server's build, falling back to the first inserted socket when none serves.
   */
  private rowFor(nodeId: NodeId): RegistryPresence {
    const nodeSockets = this.byNode.get(nodeId);
    let server: Connection | undefined;
    let firstInserted: Connection | undefined;
    let earliestSince: string | null = null;

    if (nodeSockets !== undefined) {
      for (const conn of nodeSockets.values()) {
        if (firstInserted === undefined) firstInserted = conn;
        if (earliestSince === null || conn.since < earliestSince)
          earliestSince = conn.since;
        if (conn.serves && (server === undefined || conn.since >= server.since))
          server = conn;
      }
    }

    const connections = nodeSockets?.size ?? 0;
    return {
      nodeId,
      online: connections > 0,
      serves: server !== undefined,
      connections,
      since: earliestSince,
      version: server?.version ?? firstInserted?.version ?? null,
      zone: this.zoneOf(nodeId),
      country:
        server?.country ??
        firstInserted?.country ??
        this.lastCountries.get(nodeId) ??
        null,
      departure: this.departures.get(nodeId) ?? null,
      observingSince: this.observingSince,
    };
  }

  /** Every registered node, connected or not — absence is information, so an offline node is a row
   *  rather than a missing one. */
  presence(): RegistryPresence[] {
    const rows: RegistryPresence[] = [];
    for (const nodeId of this.known.keys()) rows.push(this.rowFor(nodeId));
    return rows;
  }

  /** Stores private LAN endpoints announced by an inner serving node; returns true if changed. */
  setDirectEndpoints(nodeId: NodeId, endpoints: readonly DirectEndpoint[]): boolean {
    if (!this.isInner(nodeId)) return false;
    const prev = this.directEndpoints.get(nodeId) ?? [];
    const next = endpoints.map((item) => ({ host: item.host, port: item.port }));
    const changed = JSON.stringify(prev) !== JSON.stringify(next);
    if (next.length === 0) this.directEndpoints.delete(nodeId);
    else this.directEndpoints.set(nodeId, next);
    return changed;
  }

  /** Clears announced LAN endpoints for a node; returns true if an entry was removed. */
  clearDirectEndpoints(nodeId: NodeId): boolean {
    return this.directEndpoints.delete(nodeId);
  }

  /** Current map of announced direct endpoints for all inner nodes (excluding `outer`). */
  directEndpointsSnapshot(): Record<NodeId, DirectEndpoint[]> {
    const out: Record<NodeId, DirectEndpoint[]> = {};
    for (const [nodeId, endpoints] of this.directEndpoints) {
      if (this.isInner(nodeId) && endpoints.length > 0) {
        out[nodeId] = endpoints.map((item) => ({ host: item.host, port: item.port }));
      }
    }
    return out;
  }

  /** One registered node's presence row, or `undefined` when the id is not in the roster. */
  presenceOf(nodeId: NodeId): RegistryPresence | undefined {
    return this.known.has(nodeId) ? this.rowFor(nodeId) : undefined;
  }
}
