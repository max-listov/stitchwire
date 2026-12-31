import { afterEach, describe, expect, test } from 'bun:test';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { createWireClient, type FollowStateItem } from '../packages/client/src/index.ts';
import { startBroker } from '../packages/runtime/src/broker/runtime.ts';
import { BrokerConfigSchema } from '../packages/runtime/src/config/broker.ts';
import { sha256 } from '../packages/runtime/src/config/io.ts';
import { NodeConfigSchema } from '../packages/runtime/src/config/node.ts';
import { startAgent } from '../packages/runtime/src/node/agent-application.ts';
import {
  brokerConfig,
  freePort,
  HANG_CEILING_MS,
  PROCESS_START_CEILING_MS,
} from './support.ts';

const CLI_ENTRY = resolve(import.meta.dir, '../packages/runtime/src/cli/main.ts');
const tempDirs: string[] = [];
const cleanups: Array<() => unknown> = [];

function makeTempDir(prefix: string): string {
  const dir = mkdtempSync(join(tmpdir(), prefix));
  tempDirs.push(dir);
  return dir;
}

afterEach(async () => {
  while (cleanups.length > 0) {
    const fn = cleanups.pop();
    if (fn !== undefined) {
      // tolerates: processes/brokers already stopped during test assertions
      await Promise.resolve(fn()).catch(() => undefined);
    }
  }
  while (tempDirs.length > 0) {
    const dir = tempDirs.pop();
    if (dir !== undefined) rmSync(dir, { recursive: true, force: true });
  }
});

async function nextMatching<T, U extends T>(
  iterator: AsyncIterator<T>,
  predicate: (item: T) => item is U,
  timeoutMs = HANG_CEILING_MS,
): Promise<U> {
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

function spawnAgentChild(
  dir: string,
  nodeId: string,
  brokers: ReadonlyArray<{ id: string; url: string; token: string }>,
) {
  const configPath = join(dir, `${nodeId}.json`);
  const sockPath = join(dir, `${nodeId}.sock`);
  writeFileSync(
    configPath,
    JSON.stringify({
      nodeId,
      serves: true,
      agentSocket: sockPath,
      brokers,
    }),
    { mode: 0o600 },
  );
  const child = Bun.spawn(
    [process.execPath, CLI_ENTRY, 'agent', '--config', configPath],
    {
      stdout: 'ignore',
      stderr: 'ignore',
    },
  );
  cleanups.push(async () => {
    if (child.exitCode === null) {
      child.kill('SIGKILL');
      await child.exited;
    }
  });
  return child;
}

describe('peer departure visibility through followState()', () => {
  test(
    'reports SIGKILL as lost and SIGTERM as announced immediately for a real child agent process',
    async () => {
      const dir = makeTempDir('sw-depart-kill-');
      const port = freePort();
      const tokenA = 'a'.repeat(40);
      const tokenB = 'b'.repeat(40);
      const broker = await startBroker(
        brokerConfig(
          { alpha: tokenA, beta: tokenB },
          { port, auditPath: join(dir, 'audit.jsonl') },
        ),
      );
      cleanups.push(() => broker.stop());

      const alphaSock = join(dir, 'alpha.sock');
      const alpha = await startAgent(
        NodeConfigSchema.parse({
          nodeId: 'alpha',
          serves: true,
          agentSocket: alphaSock,
          brokers: [{ id: 'primary', url: `http://127.0.0.1:${port}`, token: tokenA }],
        }),
      );
      cleanups.push(() => alpha.stop());

      const client = createWireClient({ socketPath: alphaSock });
      cleanups.push(() => client.close());
      const feed = client.followState();
      cleanups.push(() => feed.close());
      const iter = feed[Symbol.asyncIterator]();

      // 1. Real child agent killed abruptly with SIGKILL -> departure.kind === 'lost'.
      const child1 = spawnAgentChild(dir, 'beta', [
        { id: 'primary', url: `http://127.0.0.1:${port}`, token: tokenB },
      ]);
      const seenOnline1 = await nextMatching(
        iter,
        (item): item is Extract<FollowStateItem, { kind: 'state' }> =>
          item.kind === 'state' &&
          item.state.nodes.some(
            (n) => n.nodeId === 'beta' && n.online && n.lanes.includes('primary'),
          ),
        PROCESS_START_CEILING_MS,
      );
      const observingBefore = seenOnline1.state.nodes.find(
        (n) => n.nodeId === 'beta',
      )?.observingSince;

      child1.kill('SIGKILL');
      await child1.exited;

      const afterKill = await nextMatching(
        iter,
        (item): item is Extract<FollowStateItem, { kind: 'state' }> =>
          item.kind === 'state' &&
          item.state.nodes.some((n) => n.nodeId === 'beta' && !n.online),
      );
      const betaAfterKill = afterKill.state.nodes.find((n) => n.nodeId === 'beta');
      expect(betaAfterKill?.lanes).toEqual([]);
      expect(betaAfterKill?.departure?.kind).toBe('lost');
      expect(betaAfterKill?.observingSince).toBe(observingBefore);

      // 2. Real child agent stopped cleanly with SIGTERM -> departure.kind === 'announced'.
      const child2 = spawnAgentChild(dir, 'beta', [
        { id: 'primary', url: `http://127.0.0.1:${port}`, token: tokenB },
      ]);
      await nextMatching(
        iter,
        (item): item is Extract<FollowStateItem, { kind: 'state' }> =>
          item.kind === 'state' &&
          item.state.nodes.some((n) => n.nodeId === 'beta' && n.online),
        PROCESS_START_CEILING_MS,
      );

      child2.kill('SIGTERM');
      await child2.exited;

      const afterTerm = await nextMatching(
        iter,
        (item): item is Extract<FollowStateItem, { kind: 'state' }> =>
          item.kind === 'state' &&
          item.state.nodes.some((n) => n.nodeId === 'beta' && !n.online),
      );
      const betaAfterTerm = afterTerm.state.nodes.find((n) => n.nodeId === 'beta');
      expect(betaAfterTerm?.lanes).toEqual([]);
      expect(betaAfterTerm?.departure?.kind).toBe('announced');
    },
    PROCESS_START_CEILING_MS,
  );

  test('leaving one of two brokers narrows lanes without marking the machine offline', async () => {
    const dir = makeTempDir('sw-depart-one-broker-');
    const portA = freePort();
    const portB = freePort();
    const tokenA = 'c'.repeat(40);
    const tokenB = 'd'.repeat(40);

    const brokerA = await startBroker(
      brokerConfig(
        { alpha: tokenA, beta: tokenB },
        { port: portA, auditPath: join(dir, 'audit-a.jsonl') },
      ),
    );
    cleanups.push(() => brokerA.stop());
    const brokerB = await startBroker(
      brokerConfig(
        { alpha: tokenA, beta: tokenB },
        { port: portB, auditPath: join(dir, 'audit-b.jsonl') },
      ),
    );
    cleanups.push(() => brokerB.stop());

    const alphaSock = join(dir, 'alpha.sock');
    const alpha = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'alpha',
        serves: true,
        agentSocket: alphaSock,
        brokers: [
          { id: 'primary', url: `http://127.0.0.1:${portA}`, token: tokenA },
          { id: 'secondary', url: `http://127.0.0.1:${portB}`, token: tokenA },
        ],
      }),
    );
    cleanups.push(() => alpha.stop());

    // Beta initially connects to BOTH brokers; we then simulate beta leaving ONLY primary
    // (by having a second agent handle on secondary remain online while stopping primary's beta).
    const betaPrimary = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'beta',
        serves: true,
        agentSocket: join(dir, 'beta-a.sock'),
        brokers: [{ id: 'primary', url: `http://127.0.0.1:${portA}`, token: tokenB }],
      }),
    );
    cleanups.push(() => betaPrimary.stop());
    const betaSecondary = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'beta',
        serves: true,
        agentSocket: join(dir, 'beta-b.sock'),
        brokers: [{ id: 'secondary', url: `http://127.0.0.1:${portB}`, token: tokenB }],
      }),
    );
    cleanups.push(() => betaSecondary.stop());

    const client = createWireClient({ socketPath: alphaSock });
    cleanups.push(() => client.close());
    const feed = client.followState();
    cleanups.push(() => feed.close());
    const iter = feed[Symbol.asyncIterator]();

    await nextMatching(
      iter,
      (item): item is Extract<FollowStateItem, { kind: 'state' }> =>
        item.kind === 'state' &&
        item.state.nodes.some(
          (n) =>
            n.nodeId === 'beta' &&
            n.online &&
            n.lanes.includes('primary') &&
            n.lanes.includes('secondary'),
        ),
    );

    // Beta leaves primary ONLY: secondary still sees beta online.
    await betaPrimary.stop();

    const afterSingleDrop = await nextMatching(
      iter,
      (item): item is Extract<FollowStateItem, { kind: 'state' }> =>
        item.kind === 'state' &&
        item.state.nodes.some(
          (n) =>
            n.nodeId === 'beta' && n.lanes.length === 1 && n.lanes[0] === 'secondary',
        ),
    );
    const betaRow = afterSingleDrop.state.nodes.find((n) => n.nodeId === 'beta');
    expect(betaRow?.online).toBe(true);
    expect(betaRow?.lanes).toEqual(['secondary']);
  });

  test('broker restart is distinguishable from all peer machines departing a live broker', async () => {
    const dir = makeTempDir('sw-depart-broker-vs-peers-');
    const port = freePort();
    const tokenA = 'e'.repeat(40);
    const tokenB = 'f'.repeat(40);
    const tokenG = 'g'.repeat(40);

    let broker = await startBroker(
      brokerConfig(
        { alpha: tokenA, beta: tokenB, gamma: tokenG },
        { port, auditPath: join(dir, 'audit-1.jsonl') },
      ),
    );
    cleanups.push(() => broker.stop());

    const alphaSock = join(dir, 'alpha.sock');
    const alpha = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'alpha',
        serves: true,
        agentSocket: alphaSock,
        brokers: [
          {
            id: 'primary',
            url: `http://127.0.0.1:${port}`,
            token: tokenA,
            reconnect: { minDelayMs: 100, maxDelayMs: 250 },
          },
        ],
      }),
    );
    cleanups.push(() => alpha.stop());

    let beta = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'beta',
        serves: true,
        agentSocket: join(dir, 'beta.sock'),
        brokers: [{ id: 'primary', url: `http://127.0.0.1:${port}`, token: tokenB }],
      }),
    );
    cleanups.push(() => beta.stop());

    const gamma = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'gamma',
        serves: true,
        agentSocket: join(dir, 'gamma.sock'),
        brokers: [{ id: 'primary', url: `http://127.0.0.1:${port}`, token: tokenG }],
      }),
    );
    cleanups.push(() => gamma.stop());

    const client = createWireClient({ socketPath: alphaSock });
    cleanups.push(() => client.close());
    const feed = client.followState();
    cleanups.push(() => feed.close());
    const iter = feed[Symbol.asyncIterator]();

    const steady = await nextMatching(
      iter,
      (item): item is Extract<FollowStateItem, { kind: 'state' }> =>
        item.kind === 'state' &&
        item.state.connected &&
        item.state.nodes.some((n) => n.nodeId === 'beta' && n.online) &&
        item.state.nodes.some((n) => n.nodeId === 'gamma' && n.online),
    );
    const observingBroker1 = steady.state.nodes.find(
      (n) => n.nodeId === 'alpha',
    )?.observingSince;
    expect(typeof observingBroker1).toBe('string');

    // Case A: All peer machines leave while the broker stays alive.
    await Promise.all([beta.stop(), gamma.stop()]);
    const allPeersLeft = await nextMatching(
      iter,
      (item): item is Extract<FollowStateItem, { kind: 'state' }> =>
        item.kind === 'state' &&
        item.state.nodes.some((n) => n.nodeId === 'beta' && !n.online) &&
        item.state.nodes.some((n) => n.nodeId === 'gamma' && !n.online),
    );
    // Broker lane stayed continuously connected, observingSince did NOT advance, and both peers have departures.
    expect(allPeersLeft.state.connected).toBe(true);
    expect(allPeersLeft.state.lanes[0]?.presence).toBe('ready');
    const betaLeft = allPeersLeft.state.nodes.find((n) => n.nodeId === 'beta');
    const gammaLeft = allPeersLeft.state.nodes.find((n) => n.nodeId === 'gamma');
    expect(betaLeft?.observingSince).toBe(observingBroker1);
    expect(gammaLeft?.observingSince).toBe(observingBroker1);
    expect(betaLeft?.departure).not.toBeNull();
    expect(gammaLeft?.departure).not.toBeNull();

    // Bring beta back, then test Case B: Broker restarts on the same port.
    beta = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'beta',
        serves: true,
        agentSocket: join(dir, 'beta-2.sock'),
        brokers: [{ id: 'primary', url: `http://127.0.0.1:${port}`, token: tokenB }],
      }),
    );
    cleanups.push(() => beta.stop());
    await nextMatching(
      iter,
      (item): item is Extract<FollowStateItem, { kind: 'state' }> =>
        item.kind === 'state' &&
        item.state.nodes.some((n) => n.nodeId === 'beta' && n.online),
    );

    // Stop broker -> alpha sees lane disconnected (NOT peer departures!).
    await broker.stop();
    const brokerDown = await nextMatching(
      iter,
      (item): item is Extract<FollowStateItem, { kind: 'state' }> =>
        item.kind === 'state' &&
        !item.state.connected &&
        item.state.lanes[0]?.presence === 'disconnected',
    );
    expect(brokerDown.state.lanes[0]?.connected).toBe(false);

    // Stop beta before restarting broker so restarted broker has never seen beta connect.
    await beta.stop();
    await Bun.sleep(15);
    broker = await startBroker(
      brokerConfig(
        { alpha: tokenA, beta: tokenB, gamma: tokenG },
        { port, auditPath: join(dir, 'audit-2.jsonl') },
      ),
    );
    const brokerUp = await nextMatching(
      iter,
      (item): item is Extract<FollowStateItem, { kind: 'state' }> =>
        item.kind === 'state' &&
        item.state.connected &&
        item.state.lanes[0]?.presence === 'ready' &&
        item.state.nodes.some((n) => n.nodeId === 'alpha' && n.online),
    );
    const alphaBroker2 = brokerUp.state.nodes.find((n) => n.nodeId === 'alpha');
    const betaBroker2 = brokerUp.state.nodes.find((n) => n.nodeId === 'beta');
    // Restarted broker has a strictly newer observingSince and departure === null for unseen peers.
    expect(
      Date.parse(alphaBroker2?.observingSince ?? '') > Date.parse(observingBroker1 ?? ''),
    ).toBe(true);
    expect(betaBroker2?.online).toBe(false);
    expect(betaBroker2?.departure).toBeNull();
  });

  test('departure that occurs while the local door is restarting is reflected immediately on reconnect', async () => {
    const dir = makeTempDir('sw-depart-door-restart-');
    const port = freePort();
    const tokenA = 'h'.repeat(40);
    const tokenB = 'i'.repeat(40);
    const broker = await startBroker(
      brokerConfig(
        { alpha: tokenA, beta: tokenB },
        { port, auditPath: join(dir, 'audit.jsonl') },
      ),
    );
    cleanups.push(() => broker.stop());

    const alphaSock = join(dir, 'alpha.sock');
    let alpha = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'alpha',
        serves: true,
        agentSocket: alphaSock,
        brokers: [{ id: 'primary', url: `http://127.0.0.1:${port}`, token: tokenA }],
      }),
    );
    cleanups.push(() => alpha.stop());
    const beta = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'beta',
        serves: true,
        agentSocket: join(dir, 'beta.sock'),
        brokers: [{ id: 'primary', url: `http://127.0.0.1:${port}`, token: tokenB }],
      }),
    );
    cleanups.push(() => beta.stop());

    const client = createWireClient({ socketPath: alphaSock });
    cleanups.push(() => client.close());
    const feed = client.followState({ minPauseMs: 40, maxPauseMs: 120 });
    cleanups.push(() => feed.close());
    const iter = feed[Symbol.asyncIterator]();

    await nextMatching(
      iter,
      (item): item is Extract<FollowStateItem, { kind: 'state' }> =>
        item.kind === 'state' &&
        item.state.nodes.some((n) => n.nodeId === 'beta' && n.online),
    );

    // Local door goes down; WHILE it is down, beta leaves the broker.
    await alpha.stop();
    await nextMatching(
      iter,
      (item): item is Extract<FollowStateItem, { kind: 'door-unavailable' }> =>
        item.kind === 'door-unavailable',
    );
    await beta.stop();

    // Local door restarts: followState() reconnects automatically and delivers fresh full snapshot
    // showing beta offline with its departure — nothing lost while the door was away.
    alpha = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'alpha',
        serves: true,
        agentSocket: alphaSock,
        brokers: [{ id: 'primary', url: `http://127.0.0.1:${port}`, token: tokenA }],
      }),
    );
    const fresh = await nextMatching(
      iter,
      (item): item is Extract<FollowStateItem, { kind: 'state' }> =>
        item.kind === 'state' &&
        item.state.connected &&
        item.state.nodes.some(
          (n) => n.nodeId === 'beta' && !n.online && n.departure !== null,
        ),
    );
    const betaRow = fresh.state.nodes.find((n) => n.nodeId === 'beta');
    expect(betaRow?.online).toBe(false);
    expect(betaRow?.departure?.kind).toBe('announced');
  });

  test('outer node never sees inner peer departures on followState()', async () => {
    const dir = makeTempDir('sw-depart-outer-');
    const port = freePort();
    const tokenInner = 'j'.repeat(40);
    const tokenOuter = 'k'.repeat(40);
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
    cleanups.push(() => broker.stop());

    const edgeSock = join(dir, 'edge.sock');
    const edge = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'edge',
        serves: true,
        agentSocket: edgeSock,
        brokers: [{ id: 'primary', url: `http://127.0.0.1:${port}`, token: tokenOuter }],
      }),
    );
    cleanups.push(() => edge.stop());

    const innerChild = spawnAgentChild(dir, 'inner', [
      { id: 'primary', url: `http://127.0.0.1:${port}`, token: tokenInner },
    ]);

    const edgeClient = createWireClient({ socketPath: edgeSock });
    cleanups.push(() => edgeClient.close());
    const feed = edgeClient.followState();
    cleanups.push(() => feed.close());
    const iter = feed[Symbol.asyncIterator]();

    const settled = await nextMatching(
      iter,
      (item): item is Extract<FollowStateItem, { kind: 'state' }> =>
        item.kind === 'state' &&
        item.state.connected &&
        item.state.events.declarations.lanes.length > 0 &&
        item.state.services.declarations.lanes.length > 0 &&
        item.state.nodes.length > 0,
    );
    expect(settled.state.nodes.map((n) => n.nodeId)).toEqual(['edge']);

    const extra: FollowStateItem[] = [];
    let stopCollecting = false;
    const collector = (async () => {
      for (;;) {
        const next = await iter.next();
        if (next.done || stopCollecting) break;
        extra.push(next.value);
      }
    })();

    // Give inner time to connect and then kill it abruptly; edge must receive 0 frames.
    await Bun.sleep(400);
    innerChild.kill('SIGKILL');
    await innerChild.exited;
    await Bun.sleep(200);

    stopCollecting = true;
    feed.close();
    await collector;
    expect(extra).toEqual([]);
  });
});
