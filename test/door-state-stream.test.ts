import { afterEach, describe, expect, test } from 'bun:test';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { bindUnixSocket } from 'stitchkit/files';
import { serveNode } from 'stitchkit/node';
import {
  createWireClient,
  type DoorStateSnapshot,
  type FollowStateItem,
  WireClientError,
} from '../packages/client/src/index.ts';
import { LOCAL_API_VERSION } from '../packages/contracts/src/door/common.ts';
import type { LocalStateSnapshot } from '../packages/contracts/src/door/state.ts';
import { startBroker } from '../packages/runtime/src/broker/runtime.ts';
import { BrokerConfigSchema } from '../packages/runtime/src/config/broker.ts';
import { sha256 } from '../packages/runtime/src/config/io.ts';
import { NodeConfigSchema } from '../packages/runtime/src/config/node.ts';
import { startAgent } from '../packages/runtime/src/node/agent-application.ts';
import {
  createStateDoorService,
  StateStreamHub,
} from '../packages/runtime/src/node/state-stream.ts';
import { RELEASE_VERSION } from '../packages/runtime/src/release-version.ts';
import { brokerConfig, freePort, until } from './support.ts';

const tempDirs: string[] = [];

function makeTempDir(prefix: string): string {
  const dir = mkdtempSync(join(tmpdir(), prefix));
  tempDirs.push(dir);
  return dir;
}

afterEach(() => {
  while (tempDirs.length > 0) {
    const dir = tempDirs.pop();
    if (dir !== undefined) rmSync(dir, { recursive: true, force: true });
  }
});

/** Pulls items from a feed until `predicate` matches or `timeoutMs` expires. */
async function nextMatching<T, U extends T>(
  iterator: AsyncIterator<T>,
  predicate: (item: T) => item is U,
  timeoutMs?: number,
): Promise<U>;
async function nextMatching<T>(
  iterator: AsyncIterator<T>,
  predicate: (item: T) => boolean,
  timeoutMs?: number,
): Promise<T>;
async function nextMatching<T>(
  iterator: AsyncIterator<T>,
  predicate: (item: T) => boolean,
  timeoutMs = 10_000,
): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const remaining = deadline - Date.now();
    if (remaining <= 0)
      throw new Error(`timed out after ${timeoutMs}ms waiting for item`);
    const next = await Promise.race([
      iterator.next(),
      Bun.sleep(remaining).then(() => 'timeout' as const),
    ]);
    if (next === 'timeout') {
      throw new Error(`timed out after ${timeoutMs}ms waiting for item`);
    }
    if (next.done) throw new Error('feed ended before matching item arrived');
    if (predicate(next.value)) return next.value;
  }
}

function makeSyntheticSnapshot(revision: number, connected: boolean): LocalStateSnapshot {
  return {
    v: LOCAL_API_VERSION,
    nodeId: 'alpha',
    version: RELEASE_VERSION,
    serves: true,
    connected,
    lanes: [
      {
        id: 'primary',
        url: 'http://127.0.0.1:4100',
        connected,
        serves: true,
        nodesVisible: connected ? 1 : 0,
        presence: connected ? 'ready' : 'disconnected',
        lastFailure: connected
          ? null
          : { at: new Date().toISOString(), reason: 'transport close', refused: false },
      },
    ],
    nodes: [],
    allow: [
      {
        name: `rev-${revision}`,
        path: '/bin/echo',
        present: true,
        cwd: null,
        cwdPresent: true,
        callerArgs: 'none',
        stdin: 'none',
        timeoutMs: 5_000,
        outputBytes: 1024,
        concurrency: 1,
      },
    ],
    streams: [],
    events: {
      publish: [],
      subscribe: [],
      namespaces: { publish: [], subscribe: [] },
      declarations: { descriptors: [], refused: [], lanes: [] },
    },
    services: {
      namespaces: [],
      declarations: { descriptors: [], refused: [], lanes: [] },
    },
    bundle: {
      copy: 'none',
      serial: null,
      issuedAt: null,
      signer: null,
      config: 'unconfigured',
      detail: null,
      lanes: [],
    },
    admission: {
      maxInflight: 32,
      maxCallsPerMinute: 600,
      maxStreamProducers: 16,
      maxStreamConsumers: 16,
      maxStreamBufferedBytes: 1024 * 1024,
      maxEventSubscriptions: 64,
      maxPendingPublishes: 64,
      maxPublishesPerMinute: 600,
    },
  };
}

describe('local door state push stream (POST /wire/state & client.followState)', () => {
  test('delivers initial snapshot and pushes lane drop/recovery, peer presence and in-place config changes immediately without touching GET /wire/status', async () => {
    const dir = makeTempDir('sw-state-push-');
    const portA = freePort();
    const portB = freePort();
    const tokenAlpha = 'a'.repeat(40);
    const tokenBeta = 'b'.repeat(40);

    let brokerA = await startBroker(
      brokerConfig(
        { alpha: tokenAlpha, beta: tokenBeta },
        { port: portA, auditPath: join(dir, 'audit-a.jsonl') },
      ),
    );
    const brokerB = await startBroker(
      brokerConfig(
        { alpha: tokenAlpha, beta: tokenBeta },
        { port: portB, auditPath: join(dir, 'audit-b.jsonl') },
      ),
    );

    const alphaSock = join(dir, 'alpha.sock');
    const betaSock = join(dir, 'beta.sock');
    const alphaConfig = NodeConfigSchema.parse({
      nodeId: 'alpha',
      serves: true,
      agentSocket: alphaSock,
      brokers: [
        { id: 'primary', url: `http://127.0.0.1:${portA}`, token: tokenAlpha },
        { id: 'secondary', url: `http://127.0.0.1:${portB}`, token: tokenAlpha },
      ],
    });
    const alpha = await startAgent(alphaConfig);
    const beta = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'beta',
        serves: true,
        agentSocket: betaSock,
        brokers: [
          { id: 'primary', url: `http://127.0.0.1:${portA}`, token: tokenBeta },
          { id: 'secondary', url: `http://127.0.0.1:${portB}`, token: tokenBeta },
        ],
      }),
    );

    const client = createWireClient({ socketPath: alphaSock });
    const feed = client.followState({ minPauseMs: 50, maxPauseMs: 200 });
    const iterator = feed[Symbol.asyncIterator]();

    try {
      // Wait for initial steady state with both lanes connected and beta visible on both brokers.
      const ready = await nextMatching(
        iterator,
        (item): item is Extract<FollowStateItem, { kind: 'state' }> =>
          item.kind === 'state' &&
          item.state.connected &&
          item.state.lanes.every((lane) => lane.connected) &&
          item.state.nodes.some(
            (node) =>
              node.nodeId === 'beta' &&
              node.online &&
              node.lanes.includes('primary') &&
              node.lanes.includes('secondary'),
          ),
      );
      expect(ready.state.v).toBe(LOCAL_API_VERSION);
      expect(ready.state.nodeId).toBe('alpha');
      expect(ready.state.version).toBe(RELEASE_VERSION);

      // Existing GET /wire/status stays unchanged and still carries its volatile/operational fields.
      const status = await client.status();
      expect(status.v).toBe(LOCAL_API_VERSION);
      expect(status.connected).toBe(true);
      expect(typeof status.events.observedAt).toBe('string');
      expect(status.events.activeSubscriptions).toBe(0);

      // Peer beta leaves -> alpha's state stream pushes beta offline with empty lanes immediately.
      await beta.stop();
      const afterBetaLeft = await nextMatching(
        iterator,
        (item): item is Extract<FollowStateItem, { kind: 'state' }> =>
          item.kind === 'state' &&
          item.state.nodes.some(
            (node) => node.nodeId === 'beta' && !node.online && node.lanes.length === 0,
          ),
      );
      expect(afterBetaLeft.state.connected).toBe(true);

      // Secondary broker stops -> secondary lane drops while primary stays connected.
      await brokerB.stop();
      const afterSecondaryDrop = await nextMatching(
        iterator,
        (item): item is Extract<FollowStateItem, { kind: 'state' }> =>
          item.kind === 'state' &&
          item.state.connected &&
          item.state.lanes.some((lane) => lane.id === 'secondary' && !lane.connected) &&
          item.state.lanes.some((lane) => lane.id === 'primary' && lane.connected),
      );
      expect(afterSecondaryDrop.state.connected).toBe(true);

      // Primary broker stops -> node transitions to connected: false immediately.
      await brokerA.stop();
      const afterAllDown = await nextMatching(
        iterator,
        (item): item is Extract<FollowStateItem, { kind: 'state' }> =>
          item.kind === 'state' && !item.state.connected,
      );
      expect(afterAllDown.state.lanes.every((lane) => !lane.connected)).toBe(true);

      // Primary broker returns on the same port -> connected: true pushed immediately.
      brokerA = await startBroker(
        brokerConfig(
          { alpha: tokenAlpha, beta: tokenBeta },
          { port: portA, auditPath: join(dir, 'audit-a-2.jsonl') },
        ),
      );
      const afterRecover = await nextMatching(
        iterator,
        (item): item is Extract<FollowStateItem, { kind: 'state' }> =>
          item.kind === 'state' &&
          item.state.connected &&
          item.state.lanes.some((lane) => lane.id === 'primary' && lane.connected),
      );
      expect(afterRecover.state.connected).toBe(true);

      // In-place config update pushes new allow/events state without disconnecting the stream.
      const updatedConfig = NodeConfigSchema.parse({
        ...alphaConfig,
        events: {
          ...alphaConfig.events,
          publish: ['demo.updated'],
        },
      });
      const outcome = await alpha.update(updatedConfig);
      expect(outcome).toBe('applied');
      const afterConfigUpdate = await nextMatching(
        iterator,
        (item): item is Extract<FollowStateItem, { kind: 'state' }> =>
          item.kind === 'state' && item.state.events.publish.includes('demo.updated'),
      );
      expect(afterConfigUpdate.state.v).toBe(LOCAL_API_VERSION);
    } finally {
      feed.close();
      client.close();
      await alpha.stop();
      // tolerates: brokers may already be stopped during drop/recovery steps
      await brokerA.stop().catch(() => undefined);
      // tolerates: brokerB is intentionally stopped mid-test
      await brokerB.stop().catch(() => undefined);
    }
  });

  test('emits zero extra state frames while active event subscriptions and RPC calls run', async () => {
    const dir = makeTempDir('sw-state-quiet-');
    const port = freePort();
    const tokenAlpha = 'c'.repeat(40);
    const tokenBeta = 'd'.repeat(40);
    const broker = await startBroker(
      brokerConfig(
        { alpha: tokenAlpha, beta: tokenBeta },
        {
          port,
          auditPath: join(dir, 'audit.jsonl'),
          capabilities: {
            alpha: [
              { operation: 'publish', targets: ['alpha'] },
              { operation: 'subscribe', targets: ['alpha'] },
            ],
          },
          commandGrants: [{ caller: 'alpha', targets: ['beta'], command: 'ping' }],
          topics: {
            'ops.ping': {
              producer: 'alpha',
              subscribers: ['alpha', 'beta'],
              delivery: 'ordered',
              publicationMode: 'on-change',
            },
          },
        },
      ),
    );
    const alphaSock = join(dir, 'alpha.sock');
    const betaSock = join(dir, 'beta.sock');
    const alpha = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'alpha',
        serves: true,
        agentSocket: alphaSock,
        brokers: [{ id: 'primary', url: `http://127.0.0.1:${port}`, token: tokenAlpha }],
        events: { publish: ['ops.ping'], subscribe: ['ops.ping'] },
      }),
    );
    const beta = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'beta',
        serves: true,
        agentSocket: betaSock,
        brokers: [{ id: 'primary', url: `http://127.0.0.1:${port}`, token: tokenBeta }],
        allow: {
          ping: {
            bin: '/bin/echo',
          },
        },
        events: { subscribe: ['ops.ping'] },
      }),
    );

    const alphaClient = createWireClient({ socketPath: alphaSock });
    const feed = alphaClient.followState();
    const iterator = feed[Symbol.asyncIterator]();

    try {
      // Wait for steady state (alpha connected, initial declaration ACKs settled, beta online).
      await nextMatching(
        iterator,
        (item): item is Extract<FollowStateItem, { kind: 'state' }> =>
          item.kind === 'state' &&
          item.state.connected &&
          item.state.events.declarations.lanes.length > 0 &&
          item.state.services.declarations.lanes.length > 0 &&
          item.state.nodes.some((n) => n.nodeId === 'beta' && n.online),
      );

      // Collect any unexpected state frames arriving while active calls and subscriptions run.
      const extraFrames: FollowStateItem[] = [];
      let stopCollecting = false;
      const collector = (async () => {
        for (;;) {
          const next = await iterator.next();
          if (next.done || stopCollecting) break;
          extraFrames.push(next.value);
        }
      })();

      const sub = alphaClient.subscribe({ topic: 'ops.ping' });
      const receivedEvents: string[] = [];
      const eventReader = (async () => {
        for await (const item of sub) {
          if (item.kind === 'event') {
            receivedEvents.push(new TextDecoder().decode(item.data));
            if (receivedEvents.length >= 5) break;
          }
        }
      })();

      // Wait until the subscription is registered on the agent, then run calls and publishes.
      expect(
        await until(
          async () => (await alphaClient.status()).events.activeSubscriptions >= 1,
          5_000,
        ),
      ).toBe(true);

      const bootId = crypto.randomUUID();
      for (let i = 0; i < 5; i += 1) {
        const callRes = await alphaClient.call({ to: 'beta', argv: ['ping'] });
        expect(callRes.code).toBe(0);
        const pubRes = await alphaClient.publish({
          topic: 'ops.ping',
          bootId,
          seq: i + 1,
          data: `msg-${i}`,
        });
        expect(pubRes.ok).toBe(true);
      }
      await eventReader;
      sub.close();
      expect(receivedEvents).toHaveLength(5);

      // Let any stray microtask/event settle; steady state must still have produced 0 frames.
      await Bun.sleep(150);
      stopCollecting = true;
      feed.close();
      await collector;

      expect(extraFrames).toEqual([]);
    } finally {
      feed.close();
      alphaClient.close();
      await beta.stop();
      await alpha.stop();
      await broker.stop();
    }
  });

  test('emits door-unavailable on local agent restart, reconnects automatically, and delivers fresh state', async () => {
    const dir = makeTempDir('sw-state-restart-');
    const port = freePort();
    const token = 'e'.repeat(40);
    const broker = await startBroker(
      brokerConfig({ alpha: token }, { port, auditPath: join(dir, 'audit.jsonl') }),
    );
    const sock = join(dir, 'alpha.sock');
    let agent = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'alpha',
        serves: true,
        agentSocket: sock,
        brokers: [{ id: 'primary', url: `http://127.0.0.1:${port}`, token }],
      }),
    );

    const client = createWireClient({ socketPath: sock });
    const feed = client.followState({ minPauseMs: 40, maxPauseMs: 120 });
    const iterator = feed[Symbol.asyncIterator]();

    try {
      const initial = await nextMatching(
        iterator,
        (item): item is Extract<FollowStateItem, { kind: 'state' }> =>
          item.kind === 'state' && item.state.connected,
      );
      expect(initial.state.allow).toEqual([]);

      // Stop the local agent: client must report door-unavailable.
      await agent.stop();
      const unavailable = await nextMatching(
        iterator,
        (item): item is Extract<FollowStateItem, { kind: 'door-unavailable' }> =>
          item.kind === 'door-unavailable',
      );
      expect(unavailable.retryInMs).toBeGreaterThan(0);
      expect(unavailable.retryInMs).toBeLessThanOrEqual(120);
      expect(unavailable.problem.detail.length).toBeGreaterThan(0);

      // Restart the agent with a visibly new allow entry on the same Unix socket.
      agent = await startAgent(
        NodeConfigSchema.parse({
          nodeId: 'alpha',
          serves: true,
          agentSocket: sock,
          brokers: [{ id: 'primary', url: `http://127.0.0.1:${port}`, token }],
          allow: {
            restarted: { bin: '/bin/echo' },
          },
        }),
      );

      const recovered = await nextMatching(
        iterator,
        (item): item is Extract<FollowStateItem, { kind: 'state' }> =>
          item.kind === 'state' &&
          item.state.connected &&
          item.state.allow.some((cmd) => cmd.name === 'restarted'),
      );
      expect(recovered.state.v).toBe(LOCAL_API_VERSION);
      expect(recovered.state.nodeId).toBe('alpha');
    } finally {
      feed.close();
      client.close();
      // tolerates: agent may already be stopped if test failed mid-restart
      await agent.stop().catch(() => undefined);
      await broker.stop();
    }
  });

  test('outer node sees only its own row in followState, matching status()', async () => {
    const dir = makeTempDir('sw-state-outer-');
    const port = freePort();
    const tokenInner = 'f'.repeat(40);
    const tokenOuter = 'g'.repeat(40);
    const broker = await startBroker(
      BrokerConfigSchema.parse({
        port,
        auditPath: join(dir, 'audit.jsonl'),
        nodes: [
          { id: 'inner', tokenSha256s: [sha256(tokenInner)], zone: 'inner' },
          { id: 'edge', tokenSha256s: [sha256(tokenOuter)], zone: 'outer' },
        ],
      }),
    );
    const innerSock = join(dir, 'inner.sock');
    const edgeSock = join(dir, 'edge.sock');
    const inner = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'inner',
        serves: true,
        agentSocket: innerSock,
        brokers: [{ id: 'primary', url: `http://127.0.0.1:${port}`, token: tokenInner }],
      }),
    );
    const edge = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'edge',
        serves: true,
        agentSocket: edgeSock,
        brokers: [{ id: 'primary', url: `http://127.0.0.1:${port}`, token: tokenOuter }],
      }),
    );

    const edgeClient = createWireClient({ socketPath: edgeSock });
    const feed = edgeClient.followState();
    const iterator = feed[Symbol.asyncIterator]();

    try {
      const stateItem = await nextMatching(
        iterator,
        (item): item is Extract<FollowStateItem, { kind: 'state' }> =>
          item.kind === 'state' &&
          item.state.connected &&
          item.state.events.declarations.lanes.length > 0 &&
          item.state.services.declarations.lanes.length > 0 &&
          item.state.nodes.length > 0,
      );
      const status = await edgeClient.status();
      expect(status.nodes.map((node) => node.nodeId)).toEqual(['edge']);
      expect(stateItem.state.nodes.map((node) => node.nodeId)).toEqual(['edge']);

      // Inner peer leaving must never leak into edge's followState stream.
      await inner.stop();
      const extra: FollowStateItem[] = [];
      let doneCollecting = false;
      const watcher = (async () => {
        for (;;) {
          const next = await iterator.next();
          if (next.done || doneCollecting) break;
          extra.push(next.value);
        }
      })();
      await Bun.sleep(150);
      doneCollecting = true;
      feed.close();
      await watcher;
      expect(extra).toEqual([]);
    } finally {
      feed.close();
      edgeClient.close();
      // tolerates: inner agent is stopped mid-test to verify isolation
      await inner.stop().catch(() => undefined);
      await edge.stop();
      await broker.stop();
    }
  });

  test('slow reader coalesces 100 state flaps in O(1) memory and receives the latest snapshot both in-hub and over Unix door', async () => {
    // 1. Direct hub proof: 100 flaps while paused keep strictly 1 pending slot and deliver only #100.
    let current = makeSyntheticSnapshot(0, true);
    const hub = new StateStreamHub(() => current);
    const directSub = hub.subscribe();
    const first = await directSub.next();
    expect(first.done).toBe(false);
    expect(first.value?.kind === 'state' && first.value.state.allow[0]?.name).toBe(
      'rev-0',
    );

    for (let i = 1; i <= 100; i += 1) {
      current = makeSyntheticSnapshot(i, i % 2 === 0);
      hub.notify();
      // Yield microtask so each notify() computes and pushes into LatestStateSlot.
      await Promise.resolve();
    }

    const afterFlaps = await directSub.next();
    expect(afterFlaps.done).toBe(false);
    expect(
      afterFlaps.value?.kind === 'state' && afterFlaps.value.state.allow[0]?.name,
    ).toBe('rev-100');
    expect(afterFlaps.value?.kind === 'state' && afterFlaps.value.state.connected).toBe(
      true,
    );
    await directSub.return?.();
    expect(hub.subscriberCount).toBe(0);

    // 2. End-to-end over real Unix socket door: pause client reader across 100 flaps with padded
    // snapshots so OS socket buffers fill quickly and backpressure activates LatestStateSlot.
    const dir = makeTempDir('sw-state-slow-');
    const sock = join(dir, 'agent.sock');
    const pad = 'p'.repeat(4096);
    const makePaddedSnapshot = (rev: number, connected: boolean): LocalStateSnapshot => {
      const snap = makeSyntheticSnapshot(rev, connected);
      const baseAllow = snap.allow[0];
      if (baseAllow === undefined) throw new Error('expected allow entry');
      return {
        ...snap,
        allow: [
          {
            ...baseAllow,
            name: `rev-${rev}`,
            path: `/bin/echo-${pad}`,
          },
        ],
      };
    };

    let doorSnapshot = makePaddedSnapshot(0, true);
    const doorHub = new StateStreamHub(() => doorSnapshot);
    const handle = await serveNode({
      unix: { path: sock, mode: 0o600 },
      services: [createStateDoorService({ followState: () => doorHub.subscribe() })],
    });
    const client = createWireClient({ socketPath: sock });
    const feed = client.followState();
    const iterator = feed[Symbol.asyncIterator]();

    try {
      const firstOverDoor = await nextMatching(
        iterator,
        (item): item is Extract<FollowStateItem, { kind: 'state' }> =>
          item.kind === 'state' && item.state.allow[0]?.name === 'rev-0',
      );
      expect(firstOverDoor.state.connected).toBe(true);

      const heapBefore = process.memoryUsage().heapUsed;
      // Pause client (do NOT call iterator.next()) while flapping state 100 times.
      for (let i = 1; i <= 100; i += 1) {
        doorSnapshot = makePaddedSnapshot(i, i % 2 === 0);
        doorHub.notify();
        await Bun.sleep(1);
      }
      const heapAfter = process.memoryUsage().heapUsed;
      // 100 flaps must not cause unbounded heap growth (well under 32 MiB delta).
      expect(heapAfter - heapBefore).toBeLessThan(32 * 1024 * 1024);

      // Resume reading: drain any few OS-buffered frames until the final rev-100 frame arrives.
      let receivedCount = 0;
      let lastState: DoorStateSnapshot | null = null;
      for (;;) {
        const item = await nextMatching(
          iterator,
          (entry): entry is Extract<FollowStateItem, { kind: 'state' }> =>
            entry.kind === 'state',
          5_000,
        );
        receivedCount += 1;
        lastState = item.state;
        if (item.state.allow[0]?.name === 'rev-100') break;
      }

      expect(lastState?.allow[0]?.name).toBe('rev-100');
      expect(lastState?.connected).toBe(true);
      // Coalescing must drop the bulk of the 100 intermediate flaps instead of queueing all 100
      // (a bounded number may sit in OS Unix-socket send/recv buffers before backpressure stalls).
      expect(receivedCount).toBeLessThan(60);

      feed.close();
      expect(await until(() => doorHub.subscriberCount === 0, 3_000)).toBe(true);
    } finally {
      feed.close();
      client.close();
      doorHub.close();
      await handle.shutdown();
    }
  });

  test('handles unsupported (404) older doors and door API version mismatches cleanly', async () => {
    const dir = makeTempDir('sw-state-errors-');
    const sock404 = join(dir, 'old.sock');
    const sockBadVer = join(dir, 'badver.sock');

    const oldDoor = bindUnixSocket({ path: sock404, mode: 0o600 }, () =>
      Bun.serve({
        unix: sock404,
        fetch: () => new Response('not found', { status: 404 }),
      }),
    );
    const badVerDoor = bindUnixSocket({ path: sockBadVer, mode: 0o600 }, () =>
      Bun.serve({
        unix: sockBadVer,
        fetch: () =>
          new Response(
            `${JSON.stringify({ v: LOCAL_API_VERSION + 99, kind: 'end', reason: 'shutdown' })}\n`,
            {
              status: 200,
              headers: { 'Content-Type': 'application/x-ndjson' },
            },
          ),
      }),
    );

    const oldClient = createWireClient({ socketPath: sock404 });
    const badVerClient = createWireClient({ socketPath: sockBadVer });
    try {
      // onPermanentFailure: 'stop' surfaces unsupported immediately.
      const stopFeed = oldClient.followState({ onPermanentFailure: 'stop' });
      try {
        await expect(stopFeed.next()).rejects.toMatchObject({
          name: 'WireClientError',
          code: 'unsupported',
        });
      } finally {
        stopFeed.close();
      }

      // Default onPermanentFailure: 'wait' reports door-unavailable with retryInMs.
      const waitFeed = oldClient.followState({ minPauseMs: 50, maxPauseMs: 100 });
      try {
        const first = await waitFeed.next();
        expect(first.done).toBe(false);
        expect(first.value?.kind).toBe('door-unavailable');
        if (first.value?.kind === 'door-unavailable') {
          expect(first.value.problem.cause).toBeInstanceOf(WireClientError);
          expect(first.value.retryInMs).toBeGreaterThan(0);
          expect(first.value.retryInMs).toBeLessThanOrEqual(100);
        }
      } finally {
        waitFeed.close();
      }

      // Version mismatch throws WireClientError('version').
      const verFeed = badVerClient.followState({ onPermanentFailure: 'stop' });
      try {
        await expect(verFeed.next()).rejects.toMatchObject({
          name: 'WireClientError',
          code: 'version',
        });
      } finally {
        verFeed.close();
      }
    } finally {
      oldClient.close();
      badVerClient.close();
      await oldDoor.stop(true);
      await badVerDoor.stop(true);
    }
  });

  test('aborting caller signal cancels followState cleanly and unregisters the server subscriber', async () => {
    const dir = makeTempDir('sw-state-abort-');
    const sock = join(dir, 'agent.sock');
    const hub = new StateStreamHub(() => makeSyntheticSnapshot(1, true));
    const handle = await serveNode({
      unix: { path: sock, mode: 0o600 },
      services: [createStateDoorService({ followState: () => hub.subscribe() })],
    });
    const client = createWireClient({ socketPath: sock });
    const controller = new AbortController();
    const feed = client.followState({ signal: controller.signal });
    try {
      const first = await feed.next();
      expect(first.done).toBe(false);
      expect(hub.subscriberCount).toBe(1);

      const pendingNext = feed.next();
      controller.abort();
      await expect(pendingNext).rejects.toMatchObject({
        name: 'WireClientError',
        code: 'cancelled',
      });
      expect(await until(() => hub.subscriberCount === 0, 3_000)).toBe(true);
    } finally {
      feed.close();
      client.close();
      hub.close();
      await handle.shutdown();
    }
  });

  test('second subscriber attaching between a state mutation and the notify microtask never hides the change from the first subscriber', async () => {
    let current = makeSyntheticSnapshot(1, true);
    const hub = new StateStreamHub(() => current);
    const first = hub.subscribe();
    const secondFrames: string[] = [];

    try {
      const f1 = await first.next();
      expect(f1.done).toBe(false);
      expect(f1.value?.kind === 'state' && f1.value.state.allow[0]?.name).toBe('rev-1');

      // State moves 1 -> 2 and schedules notify(), then subscriber 2 connects synchronously
      // BEFORE the notify microtask runs.
      current = makeSyntheticSnapshot(2, false);
      hub.notify();
      const second = hub.subscribe();
      try {
        const s1 = await second.next();
        if (!s1.done && s1.value.kind === 'state') {
          secondFrames.push(s1.value.state.allow[0]?.name ?? '');
        }
        // Subscriber 1 must still receive rev-2 (not skip straight to rev-3).
        const f2 = await first.next();
        expect(f2.done).toBe(false);
        expect(f2.value?.kind === 'state' && f2.value.state.allow[0]?.name).toBe('rev-2');

        // State moves 2 -> 3: both subscribers receive rev-3, and subscriber 2 did not get a duplicate rev-2.
        current = makeSyntheticSnapshot(3, true);
        hub.notify();
        const [f3, s2] = await Promise.all([first.next(), second.next()]);
        expect(f3.done).toBe(false);
        expect(f3.value?.kind === 'state' && f3.value.state.allow[0]?.name).toBe('rev-3');
        if (!s2.done && s2.value.kind === 'state') {
          secondFrames.push(s2.value.state.allow[0]?.name ?? '');
        }
        expect(secondFrames).toEqual(['rev-2', 'rev-3']);
      } finally {
        await second.return?.();
      }
    } finally {
      await first.return?.();
      hub.close();
    }
  });
});
