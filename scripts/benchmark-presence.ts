/**
 * `benchmark:presence` — compares the pre-index O(N×C) full-roster presence scan (`legacy`)
 * against the indexed production `Registry` (`indexed`) on identical fleet traffic.
 *
 * `mixed` (the default) combines offline nodes (with and without departures), steady serving
 * nodes, overlapping serving sockets (equal and differing timestamps), and short-lived non-serving
 * CLI attach/detach bursts, mixing full `presence()` reads (inner `nodes:list` / `/health`) with
 * targeted `presenceOf(nodeId)` reads (`node:presence` announcements and outer `nodes:list`).
 * `steady` measures 1 serving socket per registered node.
 *
 * Deep-equality parity between `legacy` and `indexed` is asserted on every read before timing.
 * Both exact measured connection visits and median latency (ms/op, ms/pass) are reported for 32
 * and 128 registered nodes across rotated subprocess passes.
 *
 * Usage: bun scripts/benchmark-presence.ts [mixed|steady] [rounds]
 */

import { z } from 'zod';
import type { NodeId, NodeZone } from '../packages/contracts/src/protocol/identity.ts';
import type { Departure } from '../packages/contracts/src/protocol/presence.ts';
import {
  classifyDeparture,
  Registry,
  type RegistryPresence,
} from '../packages/runtime/src/broker/registry.ts';
import {
  type BrokerConfig,
  BrokerConfigSchema,
} from '../packages/runtime/src/config/broker.ts';
import { sha256 } from '../packages/runtime/src/config/io.ts';
import { RELEASE_VERSION } from '../packages/runtime/src/release-version.ts';
import { median } from './bench-stats.ts';

type Connection = Parameters<Registry['attach']>[1];
type Workload = 'mixed' | 'steady';
type Candidate = 'legacy' | 'indexed';

/** The node a cycle lands on, walking the list round-robin. */
function nodeAt(nodes: readonly NodeId[], cycle: number): NodeId {
  const node = nodes[cycle % nodes.length];
  if (node === undefined) throw new Error('the benchmark scenario has no such nodes');
  return node;
}

const NODE_COUNTS = [32, 128] as const;
const BASE_MS = Date.parse('2026-12-03T00:00:00.000Z');
const workload: Workload = z.enum(['mixed', 'steady']).parse(Bun.argv[2] ?? 'mixed');
const rounds = z.coerce
  .number()
  .int()
  .min(3)
  .max(200)
  .parse(Bun.argv[3] ?? 15);

const isoAt = (seconds: number): string =>
  new Date(BASE_MS + seconds * 1000).toISOString();
const makeConn = (
  socketId: string,
  nodeId: NodeId,
  serves: boolean,
  version: string,
  since: string,
): Connection => ({ socketId, nodeId, serves, version, since });

/** Pre-index O(N×C) registry semantics kept here so old and new run from one source tree. */
class LegacyRegistry {
  private readonly known: Map<NodeId, NodeZone | null>;
  private readonly sockets = new Map<string, Connection>();
  private readonly departures = new Map<NodeId, Departure>();
  visits = 0;

  constructor(
    config: BrokerConfig,
    readonly observingSince: string,
    private readonly countVisits = false,
  ) {
    this.known = new Map(config.nodes.map((node) => [node.id, node.zone ?? null]));
  }

  attach(socketId: string, conn: Connection): void {
    this.sockets.set(socketId, conn);
  }

  detach(socketId: string): Connection | undefined {
    const conn = this.sockets.get(socketId);
    this.sockets.delete(socketId);
    return conn;
  }

  recordDeparture(nodeId: NodeId, reason: string, at: string): void {
    this.departures.set(nodeId, { at, reason, kind: classifyDeparture(reason) });
  }

  serverFor(nodeId: NodeId): Connection | undefined {
    let best: Connection | undefined;
    for (const conn of this.sockets.values()) {
      if (this.countVisits) this.visits += 1;
      if (conn.nodeId !== nodeId || !conn.serves) continue;
      if (best === undefined || conn.since >= best.since) best = conn;
    }
    return best;
  }

  connectionsOf(nodeId: NodeId): Connection[] {
    const matched: Connection[] = [];
    for (const conn of this.sockets.values()) {
      if (this.countVisits) this.visits += 1;
      if (conn.nodeId === nodeId) matched.push(conn);
    }
    return matched;
  }

  presence(): RegistryPresence[] {
    return [...this.known.keys()].map((nodeId) => {
      const conns = this.connectionsOf(nodeId);
      const server = this.serverFor(nodeId);
      const first = conns.reduce<string | null>(
        (acc, c) => (acc === null || c.since < acc ? c.since : acc),
        null,
      );
      return {
        nodeId,
        online: conns.length > 0,
        serves: server !== undefined,
        connections: conns.length,
        since: first,
        version: server?.version ?? conns[0]?.version ?? null,
        zone: this.known.get(nodeId) ?? null,
        departure: this.departures.get(nodeId) ?? null,
        observingSince: this.observingSince,
      };
    });
  }

  presenceOf(nodeId: NodeId): RegistryPresence | undefined {
    return this.presence().find((entry) => entry.nodeId === nodeId);
  }
}

interface PresenceTarget {
  attach(socketId: string, conn: Connection): void;
  detach(socketId: string): Connection | undefined;
  recordDeparture(nodeId: NodeId, reason: string, at: string): void;
  presence(): RegistryPresence[];
  presenceOf(nodeId: NodeId): RegistryPresence | undefined;
}

type Op =
  | { kind: 'presence' }
  | { kind: 'presenceOf'; nodeId: NodeId }
  | { kind: 'attach'; conn: Connection }
  | { kind: 'detach'; socketId: string }
  | { kind: 'departure'; nodeId: NodeId; reason: string; at: string };

interface Scenario {
  config: BrokerConfig;
  initialConnections: Connection[];
  initialDepartures: Array<{ nodeId: NodeId; reason: string; at: string }>;
  ops: Op[];
  presenceReads: number;
  targetedReads: number;
}

function buildScenario(nodeCount: number, mode: Workload): Scenario {
  const config = BrokerConfigSchema.parse({
    nodes: Array.from({ length: nodeCount }, (_, index) => ({
      id: `n${index}`,
      tokenSha256s: [sha256(`bench-token-${index}`.padEnd(40, 'b'))],
      zone: index % 5 === 0 ? 'outer' : 'inner',
    })),
  });
  const initialConnections: Connection[] = [];
  const initialDepartures: Array<{ nodeId: NodeId; reason: string; at: string }> = [];
  const servingNodes: NodeId[] = [];
  const outerNodes: NodeId[] = [];

  for (let index = 0; index < nodeCount; index += 1) {
    const nodeId = `n${index}`;
    if (index % 5 === 0) outerNodes.push(nodeId);
    if (mode === 'steady') {
      servingNodes.push(nodeId);
      initialConnections.push(
        makeConn(`srv-${index}`, nodeId, true, RELEASE_VERSION, isoAt(index)),
      );
      continue;
    }

    const bucket = index % 20;
    if (bucket < 3) {
      if (bucket !== 0) {
        const reason = bucket === 1 ? 'ping timeout' : 'client namespace disconnect';
        initialDepartures.push({ nodeId, reason, at: isoAt(index) });
      }
    } else if (bucket < 5) {
      servingNodes.push(nodeId);
      const baseSince = isoAt(100 + index);
      // bucket 3 exercises equal `since` tie-breaking; bucket 4 exercises differing `since`.
      initialConnections.push(
        makeConn(`srv-${index}-a`, nodeId, true, '0.15.0', baseSince),
        makeConn(
          `srv-${index}-b`,
          nodeId,
          true,
          RELEASE_VERSION,
          bucket === 3 ? baseSince : isoAt(101 + index),
        ),
      );
    } else if (bucket === 5) {
      // Non-serving CLI sockets only, inserted out of `since` order.
      initialConnections.push(
        makeConn(`cli-only-${index}-a`, nodeId, false, '0.15.1', isoAt(205 + index)),
        makeConn(
          `cli-only-${index}-b`,
          nodeId,
          false,
          RELEASE_VERSION,
          isoAt(200 + index),
        ),
      );
    } else if (bucket === 6) {
      servingNodes.push(nodeId);
      initialConnections.push(
        makeConn(`cli-${index}`, nodeId, false, '0.15.2', isoAt(50 + index)),
        makeConn(`srv-${index}`, nodeId, true, RELEASE_VERSION, isoAt(150 + index)),
      );
    } else {
      servingNodes.push(nodeId);
      initialConnections.push(
        makeConn(`srv-${index}`, nodeId, true, RELEASE_VERSION, isoAt(100 + index)),
      );
    }
  }

  const ops: Op[] = [];
  let presenceReads = 0;
  let targetedReads = 0;

  for (let cycle = 0; cycle < 10; cycle += 1) {
    ops.push({ kind: 'presence' });
    presenceReads += 1;

    if (mode === 'steady') {
      for (let probe = 0; probe < 5; probe += 1) {
        ops.push({
          kind: 'presenceOf',
          nodeId: `n${(cycle * 7 + probe * 3) % nodeCount}`,
        });
        targetedReads += 1;
      }
      continue;
    }

    // Two short-lived CLI attach/announce/detach/announce bursts.
    for (let burst = 0; burst < 2; burst += 1) {
      const nodeId = `n${(cycle * 5 + burst * 3) % nodeCount}`;
      const socketId = `burst-cli-${cycle}-${burst}`;
      ops.push(
        {
          kind: 'attach',
          conn: makeConn(
            socketId,
            nodeId,
            false,
            RELEASE_VERSION,
            isoAt(500 + cycle * 10 + burst),
          ),
        },
        { kind: 'presenceOf', nodeId },
        {
          kind: 'departure',
          nodeId,
          reason: 'client namespace disconnect',
          at: isoAt(505 + cycle * 10 + burst),
        },
        { kind: 'detach', socketId },
        { kind: 'presenceOf', nodeId },
      );
      targetedReads += 2;
    }

    // One overlapping serving reconnect (alternating equal and newer timestamps).
    const targetNode = nodeAt(servingNodes, cycle);
    const baseIndex = Number(targetNode.slice(1));
    const overlapSocket = `overlap-srv-${cycle}`;
    const overlapSince = cycle % 2 === 0 ? isoAt(100 + baseIndex) : isoAt(600 + cycle);
    ops.push(
      {
        kind: 'attach',
        conn: makeConn(
          overlapSocket,
          targetNode,
          true,
          cycle % 2 === 0 ? '0.16.0' : RELEASE_VERSION,
          overlapSince,
        ),
      },
      { kind: 'presenceOf', nodeId: targetNode },
      {
        kind: 'departure',
        nodeId: targetNode,
        reason: 'ping timeout',
        at: isoAt(650 + cycle),
      },
      { kind: 'detach', socketId: overlapSocket },
      { kind: 'presenceOf', nodeId: targetNode },
    );
    targetedReads += 2;

    // One outer-node `nodes:list` read.
    ops.push({
      kind: 'presenceOf',
      nodeId: nodeAt(outerNodes, cycle),
    });
    targetedReads += 1;
  }

  return {
    config,
    initialConnections,
    initialDepartures,
    ops,
    presenceReads,
    targetedReads,
  };
}

function countingConn(conn: Connection, onVisit: () => void): Connection {
  const { socketId, nodeId, serves, version, since } = conn;
  return {
    socketId,
    nodeId,
    version,
    since,
    get serves(): boolean {
      onVisit();
      return serves;
    },
  };
}

function seedTarget(
  target: PresenceTarget,
  scenario: Scenario,
  onIndexedVisit?: () => void,
): void {
  for (const departure of scenario.initialDepartures) {
    target.recordDeparture(departure.nodeId, departure.reason, departure.at);
  }
  for (const conn of scenario.initialConnections) {
    target.attach(
      conn.socketId,
      onIndexedVisit === undefined ? conn : countingConn(conn, onIndexedVisit),
    );
  }
}

function runPass(
  target: PresenceTarget,
  ops: readonly Op[],
  onIndexedVisit?: () => void,
): number {
  let sink = 0;
  for (const op of ops) {
    if (op.kind === 'presence') sink += target.presence().length;
    else if (op.kind === 'presenceOf')
      sink += target.presenceOf(op.nodeId) === undefined ? 0 : 1;
    else if (op.kind === 'attach')
      target.attach(
        op.conn.socketId,
        onIndexedVisit === undefined ? op.conn : countingConn(op.conn, onIndexedVisit),
      );
    else if (op.kind === 'detach') target.detach(op.socketId);
    else target.recordDeparture(op.nodeId, op.reason, op.at);
  }
  return sink;
}

/** Verify deep-equality parity between legacy and indexed `Registry` on every read before timing. */
function verifyParity(scenario: Scenario): void {
  const indexed = new Registry(scenario.config);
  const legacy = new LegacyRegistry(scenario.config, indexed.observingSince);
  seedTarget(indexed, scenario);
  seedTarget(legacy, scenario);

  for (const [index, op] of scenario.ops.entries()) {
    if (op.kind === 'presence') {
      if (!Bun.deepEquals(indexed.presence(), legacy.presence(), true))
        throw new Error(`presence() parity mismatch at op ${index}`);
    } else if (op.kind === 'presenceOf') {
      if (
        !Bun.deepEquals(indexed.presenceOf(op.nodeId), legacy.presenceOf(op.nodeId), true)
      )
        throw new Error(`presenceOf(${op.nodeId}) parity mismatch at op ${index}`);
    } else if (op.kind === 'attach') {
      indexed.attach(op.conn.socketId, op.conn);
      legacy.attach(op.conn.socketId, op.conn);
    } else if (op.kind === 'detach') {
      indexed.detach(op.socketId);
      legacy.detach(op.socketId);
    } else {
      indexed.recordDeparture(op.nodeId, op.reason, op.at);
      legacy.recordDeparture(op.nodeId, op.reason, op.at);
    }
  }
}

function measureVisits(nodeCount: number, scenario: Scenario) {
  const steadyScenario = buildScenario(nodeCount, 'steady');
  let indexedVisits = 0;
  const countIndexed = () => {
    indexedVisits += 1;
  };
  const steadyIndexed = new Registry(steadyScenario.config);
  const steadyLegacy = new LegacyRegistry(
    steadyScenario.config,
    steadyIndexed.observingSince,
    true,
  );
  seedTarget(steadyIndexed, steadyScenario, countIndexed);
  seedTarget(steadyLegacy, steadyScenario);

  steadyLegacy.visits = 0;
  steadyLegacy.presence();
  const steadyPresenceLegacy = steadyLegacy.visits;

  indexedVisits = 0;
  steadyIndexed.presence();
  const steadyPresenceIndexed = indexedVisits;

  steadyLegacy.visits = 0;
  steadyLegacy.presenceOf('n0');
  const steadyPresenceOfLegacy = steadyLegacy.visits;

  indexedVisits = 0;
  steadyIndexed.presenceOf('n0');
  const steadyPresenceOfIndexed = indexedVisits;

  const passIndexed = new Registry(scenario.config);
  const passLegacy = new LegacyRegistry(
    scenario.config,
    passIndexed.observingSince,
    true,
  );
  seedTarget(passIndexed, scenario, countIndexed);
  seedTarget(passLegacy, scenario);

  passLegacy.visits = 0;
  runPass(passLegacy, scenario.ops);
  const passVisitsLegacy = passLegacy.visits;

  indexedVisits = 0;
  runPass(passIndexed, scenario.ops, countIndexed);
  const passVisitsIndexed = indexedVisits;

  return {
    steadyPresenceLegacy,
    steadyPresenceIndexed,
    steadyPresenceOfLegacy,
    steadyPresenceOfIndexed,
    passVisitsLegacy,
    passVisitsIndexed,
  };
}

function measureCandidate(
  nodeCount: number,
  candidate: Candidate,
): { msPerPass: number; msPerOp: number } {
  const scenario = buildScenario(nodeCount, workload);
  const totalReads = scenario.presenceReads + scenario.targetedReads;
  const target: PresenceTarget =
    candidate === 'indexed'
      ? new Registry(scenario.config)
      : new LegacyRegistry(scenario.config, new Registry(scenario.config).observingSince);
  seedTarget(target, scenario);

  if (runPass(target, scenario.ops) === 0) throw new Error('empty warmup pass');

  const timesMs: number[] = [];
  Bun.gc(true);
  for (let round = 0; round < rounds; round += 1) {
    const start = Bun.nanoseconds();
    const sink = runPass(target, scenario.ops);
    const elapsedMs = (Bun.nanoseconds() - start) / 1e6;
    if (sink === 0) throw new Error('nothing measured');
    timesMs.push(elapsedMs);
  }
  const msPerPass = median(timesMs);
  return { msPerPass, msPerOp: msPerPass / totalReads };
}

const ResultSchema = z.object({ msPerPass: z.number(), msPerOp: z.number() });
const onlyNodeCount = Bun.argv[4];
const onlyCandidate = Bun.argv[5];

if (onlyNodeCount !== undefined && onlyCandidate !== undefined) {
  const nodeCount = z.coerce.number().int().parse(onlyNodeCount);
  const candidate = z.enum(['legacy', 'indexed']).parse(onlyCandidate);
  console.log(JSON.stringify(measureCandidate(nodeCount, candidate)));
} else {
  const candidates: readonly Candidate[] = ['legacy', 'indexed'];
  for (const nodeCount of NODE_COUNTS) {
    const scenario = buildScenario(nodeCount, workload);
    verifyParity(scenario);
    const visits = measureVisits(nodeCount, scenario);

    const runs = new Map<Candidate, Array<z.infer<typeof ResultSchema>>>(
      candidates.map((candidate) => [candidate, []]),
    );
    // Three subprocess passes in rotated order so transient host noise does not favour one candidate.
    for (let pass = 0; pass < 3; pass += 1) {
      const offset = pass % candidates.length;
      for (const candidate of [
        ...candidates.slice(offset),
        ...candidates.slice(0, offset),
      ]) {
        const child = Bun.spawnSync([
          process.execPath,
          import.meta.path,
          workload,
          String(rounds),
          String(nodeCount),
          candidate,
        ]);
        if (child.exitCode !== 0)
          throw new Error(`${candidate}@${nodeCount}: ${child.stderr.toString()}`);
        runs
          .get(candidate)
          ?.push(ResultSchema.parse(JSON.parse(child.stdout.toString())));
      }
    }

    const legacyRuns = runs.get('legacy') ?? [];
    const indexedRuns = runs.get('indexed') ?? [];
    const legacyPassMs = median(legacyRuns.map((run) => run.msPerPass));
    const indexedPassMs = median(indexedRuns.map((run) => run.msPerPass));
    const legacyOpMs = median(legacyRuns.map((run) => run.msPerOp));
    const indexedOpMs = median(indexedRuns.map((run) => run.msPerOp));

    console.log(
      `nodes=${nodeCount} workload=${workload} parity=ok ` +
        `ops=${scenario.presenceReads} presence() + ${scenario.targetedReads} presenceOf()`,
    );
    console.log(
      `  1:1 visits/call: presence() legacy=${visits.steadyPresenceLegacy} indexed=${visits.steadyPresenceIndexed}; ` +
        `presenceOf() legacy=${visits.steadyPresenceOfLegacy} indexed=${visits.steadyPresenceOfIndexed}`,
    );
    console.log(
      `  ${workload} visits/pass: legacy=${visits.passVisitsLegacy} indexed=${visits.passVisitsIndexed} ` +
        `(${(visits.passVisitsLegacy / visits.passVisitsIndexed).toFixed(1)}x fewer visits)`,
    );
    console.log(
      `  legacy:  ${legacyPassMs.toFixed(3)} ms/pass, ${legacyOpMs.toFixed(4)} ms/op ` +
        `(median of 3 processes × ${rounds} rounds)`,
    );
    console.log(
      `  indexed: ${indexedPassMs.toFixed(3)} ms/pass, ${indexedOpMs.toFixed(4)} ms/op ` +
        `(${(legacyOpMs / indexedOpMs).toFixed(1)}x faster)`,
    );
  }
}
