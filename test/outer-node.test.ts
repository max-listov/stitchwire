/**
 * An outer node on the wire, as the broker meets it: connected, answering the calls inner nodes are
 * granted, and seeing nothing of the fleet and calling nobody. Every assertion runs through a real
 * broker and real lanes, and each refusal is paired with the inner node's success on the same path.
 */

import { afterAll, beforeAll, describe, expect, test } from 'bun:test';
import { existsSync, mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import type { Presence } from '../packages/contracts/src/protocol/presence.ts';
import { startBroker } from '../packages/runtime/src/broker/runtime.ts';
import { BrokerConfigSchema } from '../packages/runtime/src/config/broker.ts';
import { sha256 } from '../packages/runtime/src/config/io.ts';
import { NodeConfigSchema } from '../packages/runtime/src/config/node.ts';
import { startAgent } from '../packages/runtime/src/node/agent-application.ts';
import { fieldsOf } from './narrow.ts';
import { RAW_REQUEST_TIMEOUT_MS, type RawLane, rawLane } from './raw-lane.ts';
import { fleetSigner } from './signed-fleet.ts';
import { brokerLane, freePort, until, waitConnected } from './support.ts';

const TOKENS = {
  hub: 'hub-zone-token'.padEnd(40, 'h'),
  peer: 'peer-zone-token'.padEnd(40, 'p'),
  edge: 'edge-zone-token'.padEnd(40, 'e'),
};
const request = { timeoutMs: RAW_REQUEST_TIMEOUT_MS };

/** The audit lines of one kind, as the broker journalled them. */
function journal(path: string, kind: string): Array<Record<string, unknown>> {
  if (!existsSync(path)) return [];
  const text = readFileSync(path, 'utf8').trim();
  if (text === '') return [];
  return text
    .split('\n')
    .map((line) => fieldsOf(JSON.parse(line).event))
    .filter((event) => event.kind === kind);
}

describe('an outer node on a broker that states zones', () => {
  const port = freePort();
  const root = mkdtempSync(join(tmpdir(), 'wire-outer-node-'));
  const auditPath = join(root, 'audit.jsonl');
  let broker: Awaited<ReturnType<typeof startBroker>>;
  let hub: Awaited<ReturnType<typeof startAgent>>;
  let edge: Awaited<ReturnType<typeof startAgent>>;
  const lanes: RawLane[] = [];

  beforeAll(async () => {
    broker = await startBroker(
      BrokerConfigSchema.parse({
        port,
        auditPath,
        nodes: [
          { id: 'hub', tokenSha256s: [sha256(TOKENS.hub)], zone: 'inner' },
          { id: 'peer', tokenSha256s: [sha256(TOKENS.peer)], zone: 'inner' },
          { id: 'edge', tokenSha256s: [sha256(TOKENS.edge)], zone: 'outer' },
        ],
        capabilities: {
          hub: [{ operation: 'subscribe', targets: ['hub'] }],
          edge: [{ operation: 'publish', targets: ['edge'] }],
        },
        commandGrants: [{ caller: 'hub', targets: ['edge'], command: 'follow' }],
        topics: {
          'hub.status': { producer: 'hub', subscribers: ['hub'], delivery: 'ordered' },
        },
      }),
    );
    hub = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'hub',
        brokers: brokerLane(port, TOKENS.hub),
        agentSocket: join(root, 'hub.sock'),
        allow: { status: { bin: '/bin/echo', timeoutMs: 10_000 } },
      }),
    );
    edge = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'edge',
        brokers: brokerLane(port, TOKENS.edge),
        agentSocket: join(root, 'edge.sock'),
        allow: {
          follow: {
            bin: '/bin/echo',
            callerArgs: { mode: 'append', maxCount: 4, maxBytes: 256 },
            timeoutMs: 10_000,
          },
        },
      }),
    );
    await waitConnected(hub, edge);
  });

  afterAll(async () => {
    for (const lane of lanes) lane.close();
    await hub?.stop();
    await edge?.stop();
    await broker?.stop();
    rmSync(root, { recursive: true, force: true });
  });

  const dial = async (node: keyof typeof TOKENS): Promise<RawLane> => {
    const lane = await rawLane(port, node, TOKENS[node]);
    lanes.push(lane);
    return lane;
  };

  test('an outer node is told only its own row; an inner node the whole roster', async () => {
    const outer = await dial('edge');
    const inner = await dial('peer');
    const outerRows = await outer.client.request('nodes:list', request);
    expect(outerRows.map((row) => row.nodeId)).toEqual(['edge']);
    expect(outerRows[0]?.zone).toBe('outer');
    const innerRows = await inner.client.request('nodes:list', request);
    expect(innerRows.map((row) => row.nodeId).sort()).toEqual(['edge', 'hub', 'peer']);
    expect(Object.fromEntries(innerRows.map((row) => [row.nodeId, row.zone]))).toEqual({
      edge: 'outer',
      hub: 'inner',
      peer: 'inner',
    });
  });

  test('presence reaches inner nodes and never an outer one', async () => {
    const outer = await dial('edge');
    const inner = await dial('hub');
    const heardByOuter: Presence[] = [];
    const heardByInner: Presence[] = [];
    outer.client.on('node:presence', (row) => heardByOuter.push(row));
    inner.client.on('node:presence', (row) => heardByInner.push(row));
    const arriving = await dial('peer');
    arriving.close();
    // The inner node hears the arrival and the departure; the outer node, on the same broker at the
    // same moment, hears neither.
    expect(
      await until(() => heardByInner.filter((row) => row.nodeId === 'peer').length >= 2),
    ).toBe(true);
    expect(heardByOuter).toEqual([]);
  });

  test("an outer node's subscription to another node's topic is refused for its zone", async () => {
    const outer = await dial('edge');
    const refused = await outer.client.request(
      'event:subscribe',
      {
        subscriptionId: crypto.randomUUID(),
        topic: 'hub.status',
        subscriber: 'edge',
        resume: null,
      },
      request,
    );
    expect(refused).toMatchObject({ ok: false, refusal: 'policy' });
    expect(refused.detail).toContain('edge is an outer node');
    const inner = await dial('hub');
    const accepted = await inner.client.request(
      'event:subscribe',
      {
        subscriptionId: crypto.randomUUID(),
        topic: 'hub.status',
        subscriber: 'hub',
        resume: null,
      },
      request,
    );
    expect(accepted.ok).toBe(true);
  });

  test('an inner node calls the outer node; the outer node calls nobody, with the reason named', async () => {
    const answered = await hub.call({
      to: 'edge',
      argv: ['follow', 'release'],
      stdin: null,
      timeoutMs: 10_000,
    });
    expect(answered).toMatchObject({ failure: 'none', code: 0 });
    expect(answered.stdout.trim()).toBe('release');

    const refused = await edge.call({
      to: 'hub',
      argv: ['status'],
      stdin: null,
      timeoutMs: 10_000,
    });
    expect(refused).toMatchObject({ failure: 'denied', refusal: 'policy' });
    expect(refused.detail).toContain(
      'edge is an outer node: it answers calls and may not call another node',
    );
    // The diagnostic journal flushes asynchronously after the socket ack returns.
    expect(
      await until(() => journal(auditPath, 'call').some((line) => line.from === 'edge')),
    ).toBe(true);
    const calls = journal(auditPath, 'call').filter((line) => line.from === 'edge');
    expect(calls.at(-1)).toMatchObject({ accepted: false, to: 'hub', refusal: 'policy' });
  });

  test("an outer node's service call is refused before any grant is read", async () => {
    const outer = await dial('edge');
    const results: unknown[] = [];
    outer.client.on('service:result', (result) => results.push(result));
    const id = crypto.randomUUID();
    outer.client.emit('service:call', {
      id,
      from: 'edge',
      to: 'hub',
      service: 'owner.window',
      revision: '1',
      operation: 'read',
      payload: '{}',
      timeoutMs: 5_000,
    });
    expect(await until(() => results.length === 1)).toBe(true);
    expect(results[0]).toMatchObject({
      id,
      outcome: { status: 'failure', code: 'denied', refusal: 'policy' },
    });
    expect(JSON.stringify(results[0])).toContain('edge is an outer node');
  });

  test('an outer node may not hand on a fleet edition; an inner node is answered on its merits', async () => {
    const edition = fleetSigner('signer').edition(
      { version: 1, members: { hub: { copy: 'full', zone: 'inner' } }, access: [] },
      1,
      '2026-12-03T00:00:00.000Z',
    );
    const outer = await dial('edge');
    const refused = await outer.client.request(
      'fleet:publish',
      { bundle: edition },
      request,
    );
    expect(refused).toMatchObject({
      accepted: false,
      detail:
        'edge is an outer node: it answers calls and may not publish a fleet edition',
    });
    const inner = await dial('hub');
    const judged = await inner.client.request(
      'fleet:publish',
      { bundle: edition },
      request,
    );
    // This broker keeps no bundle: the inner node's publication reaches that judgement, not the zone's.
    expect(judged.detail).toContain('keeps no fleet bundle');
  });

  test('a stream opened by an outer node is refused for its zone', async () => {
    const outer = await dial('edge');
    const refused = await outer.client.request(
      'stream:open',
      {
        streamId: crypto.randomUUID(),
        ts: new Date().toISOString(),
        from: 'edge',
        to: 'hub',
        source: {
          kind: 'profile',
          profile: 'status',
          args: [],
          stdin: null,
          cursor: null,
        },
        timeoutMs: 5_000,
        requestedWindowBytes: 65_536,
      },
      request,
    );
    expect(refused).toMatchObject({ accepted: false, refusal: 'policy' });
    expect(refused.detail).toContain('edge is an outer node');
  });
});

describe('a node credential bound to its machine, and revoked', () => {
  const port = freePort();
  const root = mkdtempSync(join(tmpdir(), 'wire-credential-'));
  const auditPath = join(root, 'audit.jsonl');
  let broker: Awaited<ReturnType<typeof startBroker>> | undefined;
  const lanes: RawLane[] = [];

  afterAll(async () => {
    for (const lane of lanes) lane.close();
    await broker?.stop();
    rmSync(root, { recursive: true, force: true });
  });

  beforeAll(async () => {
    broker = await startBroker(
      BrokerConfigSchema.parse({
        port,
        auditPath,
        revokedTokenSha256s: [sha256(TOKENS.peer)],
        nodes: [
          { id: 'hub', tokenSha256s: [sha256(TOKENS.hub)], zone: 'inner' },
          { id: 'peer', tokenSha256s: [sha256(TOKENS.peer)], zone: 'inner' },
          {
            id: 'edge',
            tokenSha256s: [sha256(TOKENS.edge)],
            zone: 'outer',
            addresses: ['203.0.113.7'],
          },
        ],
      }),
    );
  });

  /**
   * Whether this node's credential gets a connection within the budget; a refusal spends all of it.
   * The broker listens on loopback, so `forwardedFor` plays the proxy in front of it.
   */
  const admitted = async (
    node: keyof typeof TOKENS,
    forwardedFor?: string,
  ): Promise<boolean> => {
    try {
      lanes.push(
        await rawLane(
          port,
          node,
          TOKENS[node],
          forwardedFor === undefined ? {} : { 'x-forwarded-for': forwardedFor },
        ),
      );
      return true;
    } catch {
      return false;
    }
  };

  test('a credential presented from the machine it is bound to connects; a copy elsewhere does not', async () => {
    // The proxy appends the real peer last; whatever the client wrote before it proves nothing.
    expect(await admitted('edge', '198.51.100.20, 203.0.113.7')).toBe(true);
    expect(await admitted('edge', '203.0.113.7, 198.51.100.20')).toBe(false);
    expect(await admitted('edge')).toBe(false);
    // An unbound credential is not asked where it comes from.
    expect(await admitted('hub')).toBe(true);
    expect(
      await until(
        () =>
          journal(auditPath, 'connect-refused').filter((line) => line.nodeId === 'edge')
            .length >= 2,
      ),
    ).toBe(true);
    const refusals = journal(auditPath, 'connect-refused').filter(
      (line) => line.nodeId === 'edge',
    );
    expect(refusals.map((line) => line.detail)).toEqual([
      'token presented from 198.51.100.20, outside the addresses bound to this node',
      'token presented from an unknown address, outside the addresses bound to this node',
    ]);
  }, 60_000);

  test('a revoked token is refused while its neighbour stays connected', async () => {
    expect(await admitted('peer')).toBe(false);
    expect(
      await until(() =>
        journal(auditPath, 'connect-refused').some(
          (line) => line.nodeId === 'peer' && line.detail === 'revoked token',
        ),
      ),
    ).toBe(true);
    expect(journal(auditPath, 'connect-refused')).toContainEqual(
      expect.objectContaining({ nodeId: 'peer', detail: 'revoked token' }),
    );
    expect(lanes.some((lane) => lane.client.connected)).toBe(true);
  });
});
