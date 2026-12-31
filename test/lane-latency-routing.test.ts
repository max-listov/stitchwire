import { describe, expect, test } from 'bun:test';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DiagnosticJournalFrameSchema } from 'stitchkit/application';
import { bindUnixSocket } from 'stitchkit/files';
import { MAX_NODES } from '../packages/contracts/src/protocol/bounds.ts';
import {
  type Presence,
  PresenceSchema,
} from '../packages/contracts/src/protocol/presence.ts';
import {
  ServiceIngressSchema,
  type ServiceOutcome,
  type ServiceRoute,
  serviceFailure,
} from '../packages/contracts/src/service/contracts.ts';
import { ServiceDescriptorSchema } from '../packages/contracts/src/service/policy-schema.ts';
import { AuditRecordSchema } from '../packages/runtime/src/broker/audit-schema.ts';
import { startBroker } from '../packages/runtime/src/broker/runtime.ts';
import { serviceAuditRecords } from '../packages/runtime/src/broker/service-audit.ts';
import { NodeConfigSchema } from '../packages/runtime/src/config/node.ts';
import {
  LanePresence,
  TargetLaneSelector,
} from '../packages/runtime/src/node/lane-routing.ts';
import { createAgent } from '../packages/runtime/src/node/multi-home-agent.ts';
import { ServiceExecutor } from '../packages/runtime/src/service/executor.ts';
import { ServiceLane } from '../packages/runtime/src/service/lane.ts';
import { delayedRelay } from '../scripts/bench-delay-relay.ts';
import { brokerConfig, freePort, until } from './support.ts';

function presenceRow(nodeId: string, serves = true): Presence {
  return PresenceSchema.parse({
    nodeId,
    online: true,
    serves,
    connections: 1,
    since: new Date().toISOString(),
    version: '0.62.0',
    behind: null,
    versionSeenAt: null,
    departure: null,
    observingSince: new Date().toISOString(),
    zone: null,
  });
}

function fakeLane(id: string, targets: string[] = ['target']) {
  const presence = new LanePresence();
  presence.connect((accept) => {
    accept(targets.map((target) => presenceRow(target)));
    return true;
  });
  return { id, connected: true, presence };
}

async function pickId(
  selector: TargetLaneSelector<ReturnType<typeof fakeLane>>,
  target = 'target',
): Promise<string> {
  const result = await selector.select(target);
  if (result.state !== 'selected')
    throw new Error(`expected selected lane, got ${result.state}`);
  return result.lane.id;
}

describe('TargetLaneSelector latency-aware routing', () => {
  test('unmeasured lanes keep exact round-robin, ignore invalid samples, and probe unmeasured lanes first', async () => {
    const fast = fakeLane('fast');
    const slow = fakeLane('slow');
    const selector = new TargetLaneSelector([fast, slow]);

    const initial: string[] = [];
    for (let i = 0; i < 6; i += 1) initial.push(await pickId(selector));
    expect(initial).toEqual(['fast', 'slow', 'fast', 'slow', 'fast', 'slow']);

    // Invalid samples must not create an RTT estimate.
    selector.recordLaneRtt('slow', Number.NaN);
    selector.recordLaneRtt('slow', -10);
    selector.recordLaneRtt('slow', Number.POSITIVE_INFINITY);
    selector.recordTargetRtt('slow', 'target', Number.NEGATIVE_INFINITY);
    selector.recordTargetRtt('slow', 'target', -1);

    // Measuring only `fast` makes `slow` the sole unmeasured lane, so `slow` is probed first.
    selector.recordLaneRtt('fast', 10);
    expect(await pickId(selector)).toBe('slow');
  });

  test('asymmetric RTT routes all 40 burst calls to the fast lane without premature exploration', async () => {
    let clock = 100_000;
    const fast = fakeLane('fast');
    const slow = fakeLane('slow');
    const selector = new TargetLaneSelector([fast, slow], undefined, {
      now: () => clock,
    });
    selector.recordLaneRtt('fast', 10);
    selector.recordLaneRtt('slow', 120);

    const picked: string[] = [];
    for (let i = 0; i < 40; i += 1) {
      picked.push(await pickId(selector));
      clock += 15;
    }
    expect(picked.every((id) => id === 'fast')).toBe(true);
    expect(picked).toHaveLength(40);
  });

  test('tight equivalence zone alternates round-robin only when nearly equal and routes asymmetric hops to the fast lane', async () => {
    // Low-RTT additive floor: 10 ms vs 11 ms (enter threshold = max(10.3, 11.5) = 11.5 ms).
    const lowA = fakeLane('a');
    const lowB = fakeLane('b');
    const lowSelector = new TargetLaneSelector([lowA, lowB]);
    lowSelector.recordTargetRtt('a', 'target', 10);
    lowSelector.recordTargetRtt('b', 'target', 11);
    const lowPicks: string[] = [];
    for (let i = 0; i < 6; i += 1) lowPicks.push(await pickId(lowSelector));
    expect(lowPicks).toEqual(['a', 'b', 'a', 'b', 'a', 'b']);

    // High-RTT multiplicative ratio: 100 ms vs 102.5 ms (enter threshold = max(103, 101.5) = 103 ms).
    const highA = fakeLane('a');
    const highB = fakeLane('b');
    const highSelector = new TargetLaneSelector([highA, highB]);
    highSelector.recordTargetRtt('a', 'target', 100);
    highSelector.recordTargetRtt('b', 'target', 102.5);
    const highPicks: string[] = [];
    for (let i = 0; i < 6; i += 1) highPicks.push(await pickId(highSelector));
    expect(highPicks).toEqual(['a', 'b', 'a', 'b', 'a', 'b']);

    // Realistic cross-host detour (60 ms direct vs 65.5 ms via second broker, +5.5 ms / +9%):
    // must NOT split load round-robin; routes strictly to the fast lane.
    const detour = new TargetLaneSelector([fakeLane('dev'), fakeLane('prod')]);
    detour.recordTargetRtt('dev', 'target', 60);
    detour.recordTargetRtt('prod', 'target', 65.5);
    for (let i = 0; i < 20; i += 1) expect(await pickId(detour)).toBe('dev');

    // Negative controls just outside both bands stay strictly on the faster lane.
    const outsideLow = new TargetLaneSelector([fakeLane('a'), fakeLane('b')]);
    outsideLow.recordTargetRtt('a', 'target', 10);
    outsideLow.recordTargetRtt('b', 'target', 12);
    for (let i = 0; i < 10; i += 1) expect(await pickId(outsideLow)).toBe('a');

    const outsideHigh = new TargetLaneSelector([fakeLane('a'), fakeLane('b')]);
    outsideHigh.recordTargetRtt('a', 'target', 100);
    outsideHigh.recordTargetRtt('b', 'target', 104);
    for (let i = 0; i < 10; i += 1) expect(await pickId(outsideHigh)).toBe('a');
  });

  test('hysteresis prevents ping-ponging between close lanes while still switching on genuine improvement', async () => {
    const selector = new TargetLaneSelector([fakeLane('a'), fakeLane('b')]);
    // Pin `a` as leader (60 ms vs 64 ms: outside 61.8 ms enter band).
    selector.recordTargetRtt('a', 'target', 60);
    selector.recordTargetRtt('b', 'target', 64);
    expect(await pickId(selector)).toBe('a');

    // Now nudge `b` slightly faster than `a` (58 ms vs 60 ms: +2 ms, outside 59.74 ms tie band
    // but INSIDE 60.9 ms hysteresis band): `a` stays leader instead of flip-flopping every call.
    for (let i = 0; i < 12; i += 1) {
      selector.recordTargetRtt('b', 'target', 58);
      selector.recordTargetRtt('a', 'target', 60);
    }
    for (let i = 0; i < 10; i += 1) expect(await pickId(selector)).toBe('a');

    // Once `b` genuinely improves past the 5% / 2.5 ms hysteresis margin (54 ms vs 60 ms),
    // leadership switches decisively to `b`.
    for (let i = 0; i < 12; i += 1) {
      selector.recordTargetRtt('b', 'target', 54);
      selector.recordTargetRtt('a', 'target', 60);
    }
    for (let i = 0; i < 10; i += 1) expect(await pickId(selector)).toBe('b');

    // Shared-mode exit hysteresis: once two tied lanes enter shared mode (60 ms vs 61 ms),
    // minor jitter to 62.4 ms (<= 63.0 ms exit threshold) keeps sharing smoothly without flapping.
    const shared = new TargetLaneSelector([fakeLane('a'), fakeLane('b')]);
    shared.recordTargetRtt('a', 'target', 60);
    shared.recordTargetRtt('b', 'target', 61);
    expect(await pickId(shared)).toBe('a');
    expect(await pickId(shared)).toBe('b');
    for (let i = 0; i < 12; i += 1) {
      shared.recordTargetRtt('a', 'target', 60);
      shared.recordTargetRtt('b', 'target', 62.4);
    }
    const stillAlternating = [
      await pickId(shared),
      await pickId(shared),
      await pickId(shared),
      await pickId(shared),
    ];
    expect(stillAlternating).toEqual(['a', 'b', 'a', 'b']);

    // Once `b` genuinely degrades past the exit threshold (64.5 ms > 63.0 ms), shared mode exits cleanly to `a`.
    for (let i = 0; i < 12; i += 1) {
      shared.recordTargetRtt('a', 'target', 60);
      shared.recordTargetRtt('b', 'target', 64.5);
    }
    for (let i = 0; i < 10; i += 1) expect(await pickId(shared)).toBe('a');
  });

  test('rolling median stays >= 90% on the fast lane under 10% tail spikes at 0.1 s and 2 s cadence while detecting genuine degradation quickly', async () => {
    for (const stepMs of [100, 2_000]) {
      let seed = 7;
      const rnd = () => {
        seed = (seed * 1_103_515_245 + 12_345) % 2_147_483_648;
        return seed / 2_147_483_648;
      };
      let clock = 0;
      const selector = new TargetLaneSelector(
        [fakeLane('dev'), fakeLane('prod')],
        undefined,
        { now: () => clock },
      );
      let fastCount = 0;
      const total = 4_000;
      for (let i = 0; i < total; i += 1) {
        clock += stepMs;
        const picked = await pickId(selector);
        const base = picked === 'dev' ? 60 : 65.5;
        const sample = base + rnd() * 3 + (rnd() < 0.1 ? 40 + rnd() * 60 : 0);
        selector.recordTargetRtt(picked, 'target', sample);
        if (picked === 'dev') fastCount += 1;
      }
      expect(fastCount / total).toBeGreaterThanOrEqual(0.9);
    }

    // Genuine sustained degradation (60 ms -> 150 ms) flips off the degraded lane within 5 calls.
    const degrading = new TargetLaneSelector([fakeLane('fast'), fakeLane('backup')]);
    for (let i = 0; i < 9; i += 1) {
      degrading.recordTargetRtt('fast', 'target', 60);
      degrading.recordTargetRtt('backup', 'target', 70);
    }
    expect(await pickId(degrading)).toBe('fast');
    for (let i = 0; i < 5; i += 1) degrading.recordTargetRtt('fast', 'target', 150);
    expect(await pickId(degrading)).toBe('backup');
  });

  test('exploration triggers after 50 calls and rotates round-robin across slower lanes', async () => {
    let clock = 10_000;
    const selector = new TargetLaneSelector(
      [fakeLane('fast'), fakeLane('slow-a'), fakeLane('slow-b')],
      undefined,
      { now: () => clock },
    );
    selector.recordTargetRtt('fast', 'target', 10);
    selector.recordTargetRtt('slow-a', 'target', 120);
    selector.recordTargetRtt('slow-b', 'target', 150);

    for (let i = 0; i < 50; i += 1) expect(await pickId(selector)).toBe('fast');
    expect(await pickId(selector)).toBe('slow-a');

    for (let i = 0; i < 50; i += 1) expect(await pickId(selector)).toBe('fast');
    expect(await pickId(selector)).toBe('slow-b');

    for (let i = 0; i < 50; i += 1) expect(await pickId(selector)).toBe('fast');
    expect(await pickId(selector)).toBe('slow-a');
    clock += 1;
  });

  test('exploration triggers after 30_000 ms on injected clock and fails back once EWMA improves', async () => {
    let clock = 50_000;
    const selector = new TargetLaneSelector(
      [fakeLane('fast'), fakeLane('slow')],
      undefined,
      {
        now: () => clock,
      },
    );
    selector.recordTargetRtt('fast', 'target', 20);
    selector.recordTargetRtt('slow', 'target', 120);

    expect(await pickId(selector)).toBe('fast');
    clock += 29_999;
    expect(await pickId(selector)).toBe('fast');
    clock += 1;
    expect(await pickId(selector)).toBe('slow');

    // Exploration window resets after probing.
    clock += 1;
    expect(await pickId(selector)).toBe('fast');

    // Feed improved samples on `slow` while `fast` degrades until `slow` takes over.
    for (let i = 0; i < 10; i += 1) {
      selector.recordTargetRtt('slow', 'target', 5);
      selector.recordTargetRtt('fast', 'target', 120);
    }
    for (let i = 0; i < 10; i += 1) expect(await pickId(selector)).toBe('slow');
  });

  test('first target sample on a recovered lane overrides stale lane baseline immediately', async () => {
    let clock = 20_000;
    const selector = new TargetLaneSelector(
      [fakeLane('fast'), fakeLane('slow')],
      undefined,
      {
        now: () => clock,
      },
    );
    selector.recordLaneRtt('fast', 40);
    selector.recordLaneRtt('slow', 120);

    expect(await pickId(selector)).toBe('fast');
    clock += 30_000;
    expect(await pickId(selector)).toBe('slow');

    // First per-target sample on `slow` supersedes its old 120 ms `laneRtt` baseline.
    selector.recordTargetRtt('slow', 'target', 5);
    selector.recordTargetRtt('fast', 'target', 40);
    for (let i = 0; i < 10; i += 1) expect(await pickId(selector)).toBe('slow');
  });

  test('degradation switches lanes and clearLane drops stale RTT and resets exploration state', async () => {
    let clock = 5_000;
    const fast = fakeLane('fast');
    const slow = fakeLane('slow');
    const selector = new TargetLaneSelector([fast, slow], undefined, {
      now: () => clock,
    });
    selector.recordLaneRtt('fast', 10);
    selector.recordLaneRtt('slow', 50);

    expect(await pickId(selector)).toBe('fast');
    for (let i = 0; i < 8; i += 1) selector.recordTargetRtt('fast', 'target', 150);
    expect(await pickId(selector)).toBe('slow');

    // Clearing `fast` removes both `laneRtt` and `targetRtt`, so `fast` is probed as unmeasured.
    selector.clearLane('fast');
    expect(await pickId(selector)).toBe('fast');

    // Clearing a skipped lane also resets exploration counters so reconnect starts a fresh window.
    selector.recordLaneRtt('fast', 10);
    selector.recordLaneRtt('slow', 120);
    for (let i = 0; i < 49; i += 1) expect(await pickId(selector)).toBe('fast');
    selector.clearLane('slow');
    selector.recordLaneRtt('slow', 120);
    for (let i = 0; i < 40; i += 1) expect(await pickId(selector)).toBe('fast');
    clock += 1;
  });

  test('targetRtt stays bounded to MAX_NODES by evicting the oldest target in insertion order', async () => {
    const targets = ['target-0', 'target-1', `target-${MAX_NODES}`];
    const selector = new TargetLaneSelector([
      fakeLane('fast', targets),
      fakeLane('slow', targets),
    ]);
    selector.recordLaneRtt('fast', 10);
    selector.recordLaneRtt('slow', 120);

    // Override `target-0` so `slow` beats `fast` while `target-0` stays cached in `targetRtt`.
    selector.recordTargetRtt('slow', 'target-0', 5);
    selector.recordTargetRtt('fast', 'target-0', 100);
    expect(await pickId(selector, 'target-0')).toBe('slow');

    // Insert `MAX_NODES` newer targets: `target-0` must be evicted while `target-1..MAX_NODES` remain.
    for (let i = 1; i <= MAX_NODES; i += 1) {
      const target = `target-${i}`;
      selector.recordTargetRtt('slow', target, 5);
      selector.recordTargetRtt('fast', target, 100);
    }

    // Evicted `target-0` falls back to `laneRtt` (10 ms vs 120 ms), while newest `MAX_NODES` stay cached.
    expect(await pickId(selector, 'target-0')).toBe('fast');
    expect(await pickId(selector, 'target-1')).toBe('slow');
    expect(await pickId(selector, `target-${MAX_NODES}`)).toBe('slow');
  });
});

describe('ServiceLane passive transport RTT extraction', () => {
  test('subtracts target terminal duration and ignores outcomes without a terminal phase', async () => {
    const recorded: Array<{ target: string; rttMs: number }> = [];
    let lastSent: ServiceRoute | undefined;
    let allowSend = true;
    const executor = new ServiceExecutor({ bindings: [], grants: [] }, 'caller');
    const lane = new ServiceLane(
      'caller',
      executor,
      {
        call: (route) => {
          lastSent = route;
          return allowSend;
        },
        cancel: () => {},
        result: () => {},
      },
      undefined,
      (target, rttMs) => recorded.push({ target, rttMs }),
    );

    const request = {
      to: 'worker',
      service: 'test.echo',
      revision: '1',
      operation: 'read',
      payload: '{}',
      timeoutMs: 5_000,
    };

    // 1. Huge target `terminal` elapsed time is subtracted cleanly (clamped to 0, never polluted).
    const withHugeHandler = lane.call(request);
    if (lastSent === undefined) throw new Error('expected outbound route');
    const largeHandlerOutcome: ServiceOutcome = {
      status: 'response',
      delivery: 'received',
      httpStatus: 200,
      payload: '{}',
      diagnostics: {
        traceId: lastSent.id,
        requestId: lastSent.id,
        phases: [
          { phase: 'target-received', elapsedMs: 0 },
          { phase: 'terminal', elapsedMs: 1_000_000 },
        ],
      },
    };
    lane.result({ id: lastSent.id, from: 'worker', outcome: largeHandlerOutcome });
    expect((await withHugeHandler).status).toBe('response');
    expect(recorded).toEqual([{ target: 'worker', rttMs: 0 }]);

    // 2. Broker-side refusal without diagnostics must not record RTT.
    const brokerRefusal = lane.call(request);
    lane.result({ id: lastSent.id, from: 'worker', outcome: serviceFailure('denied') });
    expect((await brokerRefusal).status).toBe('failure');
    expect(recorded).toHaveLength(1);

    // 3. Diagnostics lacking a `terminal` phase must not record RTT.
    const partialDiag = lane.call(request);
    lane.result({
      id: lastSent.id,
      from: 'worker',
      outcome: {
        status: 'response',
        delivery: 'received',
        httpStatus: 200,
        payload: '{}',
        diagnostics: {
          traceId: lastSent.id,
          requestId: lastSent.id,
          phases: [{ phase: 'target-received', elapsedMs: 0 }],
        },
      },
    });
    expect((await partialDiag).status).toBe('response');
    expect(recorded).toHaveLength(1);

    // 4. Local `!sent`, caller abort, and lane disconnect must not record RTT.
    allowSend = false;
    expect((await lane.call(request)).status).toBe('failure');
    allowSend = true;

    const controller = new AbortController();
    const aborted = lane.call(request, controller.signal);
    controller.abort();
    expect((await aborted).status).toBe('failure');

    const disconnected = lane.call(request);
    lane.disconnect();
    expect((await disconnected).status).toBe('failure');
    expect(recorded).toHaveLength(1);

    await executor.drain();
  });
});

describe('live dual-broker latency routing', () => {
  async function readServiceResults(path: string) {
    const file = Bun.file(path);
    if (!(await file.exists())) return [];
    const text = (await file.text()).trim();
    if (text.length === 0) return [];
    return text
      .split('\n')
      .filter(Boolean)
      .map((line) =>
        AuditRecordSchema.parse(
          DiagnosticJournalFrameSchema.parse(JSON.parse(line)).event,
        ),
      )
      .flatMap((row) => (row.kind === 'service-batch' ? serviceAuditRecords(row) : [row]))
      .filter(
        (row) =>
          row.kind === 'service' &&
          row.phase === 'result' &&
          row.from === 'caller' &&
          row.to === 'worker',
      );
  }

  test('routes asymmetric dual-broker service traffic to the fast broker without peer grants even with slow owner handlers', async () => {
    const root = mkdtempSync(join(tmpdir(), 'wire-latency-routing-'));
    const token = 'l'.repeat(40);
    const descriptorPath = join(root, 'descriptor.json');
    const ownerSocket = join(root, 'owner.sock');
    const fastAuditPath = join(root, 'fast.jsonl');
    const slowAuditPath = join(root, 'slow.jsonl');

    const serviceGrant = {
      caller: 'caller',
      target: 'worker',
      service: 'test.latency',
      scope: { kind: 'service-read' as const },
    };
    const limits = { requestBytes: 4096, responseBytes: 4096, timeoutMs: 5000 };
    writeFileSync(
      descriptorPath,
      JSON.stringify(
        ServiceDescriptorSchema.parse({
          service: 'test.latency',
          revision: '1',
          maxInflight: 8,
          operations: [
            {
              id: 'fast',
              path: '/fast',
              effect: 'read',
              limits,
              response: { kind: 'unary' },
            },
            {
              id: 'slow-handler',
              path: '/slow-handler',
              effect: 'read',
              limits,
              response: { kind: 'unary' },
            },
          ],
        }),
      ),
    );

    const owner = bindUnixSocket({ path: ownerSocket, mode: 0o600 }, (unix) =>
      Bun.serve({
        unix,
        fetch: async (request) => {
          const call = ServiceIngressSchema.parse(await request.json());
          if (call.operation === 'slow-handler') await Bun.sleep(200);
          return new Response(call.payload, {
            headers: { 'content-type': 'application/json' },
          });
        },
      }),
    );

    const fastPort = freePort();
    const slowPort = freePort();
    // Deliberately grant NO `peer` capability on either broker to prove routing needs zero peer grants.
    const fastBroker = await startBroker(
      brokerConfig(
        { caller: token, worker: token },
        { port: fastPort, serviceGrants: [serviceGrant], auditPath: fastAuditPath },
      ),
    );
    const slowBroker = await startBroker(
      brokerConfig(
        { caller: token, worker: token },
        { port: slowPort, serviceGrants: [serviceGrant], auditPath: slowAuditPath },
      ),
    );
    // 60 ms one-way => ~120 ms RTT on the slow broker versus direct loopback (~1 ms) on the fast broker.
    const slowRelay = await delayedRelay(slowPort, 60);

    const worker = createAgent(
      NodeConfigSchema.parse({
        nodeId: 'worker',
        brokers: [
          { id: 'fast', url: `http://127.0.0.1:${fastPort}`, token },
          { id: 'slow', url: `http://127.0.0.1:${slowPort}`, token },
        ],
        services: {
          grants: [serviceGrant],
          bindings: [
            {
              service: 'test.latency',
              descriptorPath,
              socketPath: ownerSocket,
              endpointPath: '/invoke',
              maxInflight: 8,
              limits,
            },
          ],
        },
      }),
    );
    const caller = createAgent(
      NodeConfigSchema.parse({
        nodeId: 'caller',
        brokers: [
          { id: 'fast', url: `http://127.0.0.1:${fastPort}`, token },
          { id: 'slow', url: `http://127.0.0.1:${slowRelay.port}`, token },
        ],
      }),
    );

    let stopped = false;
    const stopAll = async () => {
      if (stopped) return;
      stopped = true;
      await caller.stop();
      await worker.stop();
      slowRelay.close();
      await Promise.all([fastBroker.stop(), slowBroker.stop()]);
      owner.stop(true);
    };

    try {
      expect(
        await until(async () => {
          const [callerStatus, workerStatus] = await Promise.all([
            caller.status(),
            worker.status(),
          ]);
          return (
            workerStatus.lanes.every((lane) => lane.connected) &&
            callerStatus.lanes.every(
              (lane) => lane.connected && lane.presence === 'ready',
            ) &&
            callerStatus.nodes.some(
              (node) => node.nodeId === 'worker' && node.serves && node.connections === 2,
            )
          );
        }),
      ).toBe(true);

      // Run 6 calls whose target handler sleeps 200 ms (> slow broker's 120 ms transport RTT):
      // subtracting `terminal.elapsedMs` keeps the fast broker preferred instead of flipping to slow.
      for (let i = 0; i < 6; i += 1) {
        const outcome = await caller.invokeService({
          to: 'worker',
          service: 'test.latency',
          revision: '1',
          operation: 'slow-handler',
          payload: JSON.stringify({ step: i }),
          timeoutMs: 5_000,
        });
        expect(outcome).toMatchObject({ status: 'response', delivery: 'received' });
      }

      for (let i = 0; i < 20; i += 1) {
        const outcome = await caller.invokeService({
          to: 'worker',
          service: 'test.latency',
          revision: '1',
          operation: 'fast',
          payload: JSON.stringify({ step: i }),
          timeoutMs: 5_000,
        });
        expect(outcome).toMatchObject({ status: 'response', delivery: 'received' });
      }

      // Stop brokers before reading their audit journals so batched service rows are flushed.
      await stopAll();
      const fastServices = await readServiceResults(fastAuditPath);
      const slowServices = await readServiceResults(slowAuditPath);
      expect(fastServices).toHaveLength(26);
      expect(slowServices).toHaveLength(0);
    } finally {
      await stopAll();
      rmSync(root, { recursive: true, force: true });
    }
  });

  test('passive observePeer feed steers traffic away from a slow broker-to-target leg', async () => {
    const root = mkdtempSync(join(tmpdir(), 'wire-peer-rtt-feed-'));
    const token = 'p'.repeat(40);
    const descriptorPath = join(root, 'descriptor.json');
    const ownerSocket = join(root, 'owner.sock');
    const slowTargetAuditPath = join(root, 'broker-a.jsonl');
    const fastTargetAuditPath = join(root, 'broker-b.jsonl');

    const serviceGrant = {
      caller: 'caller',
      target: 'worker',
      service: 'test.echo',
      scope: { kind: 'service-read' as const },
    };
    const limits = { requestBytes: 4096, responseBytes: 4096, timeoutMs: 5000 };
    writeFileSync(
      descriptorPath,
      JSON.stringify(
        ServiceDescriptorSchema.parse({
          service: 'test.echo',
          revision: '1',
          maxInflight: 8,
          operations: [
            {
              id: 'read',
              path: '/read',
              effect: 'read',
              limits,
              response: { kind: 'unary' },
            },
          ],
        }),
      ),
    );
    const owner = bindUnixSocket({ path: ownerSocket, mode: 0o600 }, (unix) =>
      Bun.serve({
        unix,
        fetch: async (request) => {
          const call = ServiceIngressSchema.parse(await request.json());
          return new Response(call.payload, {
            headers: { 'content-type': 'application/json' },
          });
        },
      }),
    );

    const portA = freePort();
    const portB = freePort();
    const brokerA = await startBroker(
      brokerConfig(
        { caller: token, worker: token },
        {
          port: portA,
          capabilities: { caller: [{ operation: 'peer', targets: ['worker'] }] },
          serviceGrants: [serviceGrant],
          auditPath: slowTargetAuditPath,
        },
      ),
    );
    const brokerB = await startBroker(
      brokerConfig(
        { caller: token, worker: token },
        {
          port: portB,
          capabilities: { caller: [{ operation: 'peer', targets: ['worker'] }] },
          serviceGrants: [serviceGrant],
          auditPath: fastTargetAuditPath,
        },
      ),
    );
    // Delay ONLY the `brokerA <-> worker` leg so both caller-to-broker baselines look equally fast.
    const workerRelayA = await delayedRelay(portA, 60);

    const worker = createAgent(
      NodeConfigSchema.parse({
        nodeId: 'worker',
        brokers: [
          { id: 'broker-a', url: `http://127.0.0.1:${workerRelayA.port}`, token },
          { id: 'broker-b', url: `http://127.0.0.1:${portB}`, token },
        ],
        services: {
          grants: [serviceGrant],
          bindings: [
            {
              service: 'test.echo',
              descriptorPath,
              socketPath: ownerSocket,
              endpointPath: '/invoke',
              maxInflight: 8,
              limits,
            },
          ],
        },
      }),
    );
    const caller = createAgent(
      NodeConfigSchema.parse({
        nodeId: 'caller',
        brokers: [
          { id: 'broker-a', url: `http://127.0.0.1:${portA}`, token },
          { id: 'broker-b', url: `http://127.0.0.1:${portB}`, token },
        ],
      }),
    );

    let stopped = false;
    const stopAll = async () => {
      if (stopped) return;
      stopped = true;
      await caller.stop();
      await worker.stop();
      workerRelayA.close();
      await Promise.all([brokerA.stop(), brokerB.stop()]);
      owner.stop(true);
    };

    try {
      expect(
        await until(async () => {
          const [callerStatus, workerStatus] = await Promise.all([
            caller.status(),
            worker.status(),
          ]);
          return (
            workerStatus.lanes.every((lane) => lane.connected) &&
            callerStatus.lanes.every(
              (lane) => lane.connected && lane.presence === 'ready',
            ) &&
            callerStatus.nodes.some(
              (node) => node.nodeId === 'worker' && node.serves && node.connections === 2,
            )
          );
        }),
      ).toBe(true);

      // Observe the peer explicitly over `broker-a`: feeds ~120 ms end-to-end RTT into `targetRtt`.
      const observation = await caller.observePeer({
        to: 'worker',
        route: 'broker-a',
        mode: 'observe',
      });
      expect(observation.outcome).toBe('ok');
      expect(observation.route?.id).toBe('broker-a');

      // Subsequent service calls must immediately avoid `broker-a` in favor of `broker-b`.
      for (let i = 0; i < 10; i += 1) {
        const outcome = await caller.invokeService({
          to: 'worker',
          service: 'test.echo',
          revision: '1',
          operation: 'read',
          payload: JSON.stringify({ step: i }),
          timeoutMs: 5_000,
        });
        expect(outcome).toMatchObject({ status: 'response', delivery: 'received' });
      }

      // Stop brokers before reading their audit journals so batched service rows are flushed.
      await stopAll();
      const aServices = await readServiceResults(slowTargetAuditPath);
      const bServices = await readServiceResults(fastTargetAuditPath);
      expect(aServices).toHaveLength(0);
      expect(bServices).toHaveLength(10);
    } finally {
      await stopAll();
      rmSync(root, { recursive: true, force: true });
    }
  });
});
