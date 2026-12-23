/**
 * Who is told the fleet's roster by a broker's health. A reader on the broker's machine, straight to
 * its listener, gets the whole snapshot; a request the proxy in front relayed gets only liveness,
 * release and edition. An inner node reads the whole snapshot over its own lane, and an application
 * through its local agent; an outer node is refused. Every case runs against a real broker.
 */

import { afterAll, beforeAll, describe, expect, test } from 'bun:test';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { BrokerHealthContractSchema } from '../packages/contracts/src/protocol/broker-health.ts';
import {
  readBrokerHealth,
  readBrokerLiveness,
} from '../packages/local-client/src/broker-health.ts';
import { createWireClient } from '../packages/local-client/src/client.ts';
import { WireClientError } from '../packages/local-client/src/errors.ts';
import { startBroker } from '../packages/runtime/src/broker/runtime.ts';
import { readsOnThisMachine } from '../packages/runtime/src/broker/wire-health.ts';
import {
  DiagnosticReadError,
  readLaneObservation,
} from '../packages/runtime/src/cli/doctor-read.ts';
import { BrokerConfigSchema } from '../packages/runtime/src/config/broker.ts';
import { sha256 } from '../packages/runtime/src/config/io.ts';
import { NodeConfigSchema } from '../packages/runtime/src/config/node.ts';
import { startAgent } from '../packages/runtime/src/node/agent-application.ts';
import { RAW_REQUEST_TIMEOUT_MS, type RawLane, rawLane } from './raw-lane.ts';
import { brokerLane, freePort, waitConnected } from './support.ts';

const TOKENS = {
  hub: 'hub-health-token'.padEnd(40, 'h'),
  edge: 'edge-health-token'.padEnd(40, 'e'),
};
/** Every field the withheld answer may carry; anything else would be a leak. */
const WITHHELD_FIELDS = ['brokerVersion', 'bundle', 'fleet', 'ok', 'withheld'];

test('only a loopback peer that no proxy forwarded reads on the broker machine', () => {
  const none = new Headers();
  expect(readsOnThisMachine('127.0.0.1', none)).toBe(true);
  expect(readsOnThisMachine('::1', none)).toBe(true);
  expect(readsOnThisMachine('::ffff:127.0.0.1', none)).toBe(true);
  expect(readsOnThisMachine('::ffff:203.0.113.9', none)).toBe(false);
  expect(
    readsOnThisMachine('127.0.0.1', new Headers({ 'x-forwarded-for': '127.0.0.1' })),
  ).toBe(false);
  expect(
    readsOnThisMachine('127.0.0.1', new Headers({ forwarded: 'for=203.0.113.9' })),
  ).toBe(false);
  expect(
    readsOnThisMachine('127.0.0.1', new Headers({ 'x-real-ip': '203.0.113.9' })),
  ).toBe(false);
  expect(readsOnThisMachine('203.0.113.9', none)).toBe(false);
  expect(readsOnThisMachine(undefined, none)).toBe(false);
});

describe("a broker's health, by who asks", () => {
  const port = freePort();
  const root = mkdtempSync(join(tmpdir(), 'wire-health-access-'));
  const url = `http://127.0.0.1:${port}`;
  let broker: Awaited<ReturnType<typeof startBroker>>;
  let hub: Awaited<ReturnType<typeof startAgent>>;
  let edge: Awaited<ReturnType<typeof startAgent>>;
  const lanes: RawLane[] = [];

  /** The proxy in front of the broker connects from loopback and appends the client's address. */
  const throughProxy = (input: string | URL | Request, init?: RequestInit) =>
    fetch(input, {
      ...init,
      headers: { ...init?.headers, 'x-forwarded-for': '203.0.113.9' },
    });

  beforeAll(async () => {
    broker = await startBroker(
      BrokerConfigSchema.parse({
        port,
        auditPath: join(root, 'audit.jsonl'),
        nodes: [
          { id: 'hub', tokenSha256s: [sha256(TOKENS.hub)], zone: 'inner' },
          { id: 'edge', tokenSha256s: [sha256(TOKENS.edge)], zone: 'outer' },
        ],
      }),
    );
    const agent = (nodeId: keyof typeof TOKENS) =>
      startAgent(
        NodeConfigSchema.parse({
          nodeId,
          brokers: brokerLane(port, TOKENS[nodeId]),
          agentSocket: join(root, `${nodeId}.sock`),
        }),
      );
    hub = await agent('hub');
    edge = await agent('edge');
    await waitConnected(hub, edge);
  });

  afterAll(async () => {
    for (const lane of lanes) lane.close();
    await hub?.stop();
    await edge?.stop();
    await broker?.stop();
    rmSync(root, { recursive: true, force: true });
  });

  test('a reader on the broker machine gets the whole snapshot; a relayed one only liveness', async () => {
    const whole = BrokerHealthContractSchema.parse(
      await (await fetch(`${url}/health`)).json(),
    );
    expect(whole.nodes.map((row) => row.nodeId).sort()).toEqual(['edge', 'hub']);

    const relayed = await fetch(`${url}/health`, {
      headers: { 'x-forwarded-for': '203.0.113.9' },
    });
    const text = await relayed.text();
    const withheld = JSON.parse(text);
    expect(Object.keys(withheld).sort()).toEqual(WITHHELD_FIELDS);
    expect(withheld).toEqual({
      ok: true,
      withheld: true,
      brokerVersion: whole.brokerVersion,
      fleet: { latest: whole.fleet.latest },
      bundle: { serial: whole.bundle.serial },
    });
    expect(text).not.toContain('hub');
    expect(text).not.toContain('edge');
  });

  test('the SDK refuses a withheld answer as permission; liveness reads either answer', async () => {
    expect((await readBrokerHealth(url)).nodes).toHaveLength(2);
    const refused = await readBrokerHealth(url, { fetch: throughProxy }).catch(
      (error: unknown) => error,
    );
    expect(refused).toBeInstanceOf(WireClientError);
    expect(refused).toMatchObject({ code: 'permission' });

    const local = await readBrokerLiveness(url);
    const remote = await readBrokerLiveness(url, { fetch: throughProxy });
    expect(local).toMatchObject({ ok: true, withheld: false, bundle: { serial: null } });
    expect(remote).toEqual({ ...local, withheld: true });
  });

  test('an inner node reads the whole snapshot over its lane; an outer node is refused', async () => {
    const inner = await rawLane(port, 'hub', TOKENS.hub);
    const outer = await rawLane(port, 'edge', TOKENS.edge);
    lanes.push(inner, outer);
    const read = await inner.client.request('broker:health', {
      timeoutMs: RAW_REQUEST_TIMEOUT_MS,
    });
    expect(read.status).toBe('read');
    if (read.status === 'read')
      expect(read.health.nodes.map((row) => row.nodeId).sort()).toEqual(['edge', 'hub']);
    expect(
      await outer.client.request('broker:health', { timeoutMs: RAW_REQUEST_TIMEOUT_MS }),
    ).toEqual({
      status: 'refused',
      detail:
        'edge is an outer node: it answers calls and may not read the broker health of the fleet',
    });
  });

  test("an application reads the snapshot through its agent's lane, and is told why it cannot", async () => {
    using inner = createWireClient({ socketPath: join(root, 'hub.sock') });
    const read = await inner.brokerHealth({ lane: 'primary' });
    expect(read.status).toBe('read');
    if (read.status === 'read')
      expect(read.health.nodes.map((row) => row.nodeId).sort()).toEqual(['edge', 'hub']);
    expect(await inner.brokerHealth({ lane: 'backup' })).toEqual({
      status: 'unavailable',
      lane: 'backup',
      reason: 'unknown-lane',
      detail: null,
    });

    using outer = createWireClient({ socketPath: join(root, 'edge.sock') });
    expect(await outer.brokerHealth({ lane: 'primary' })).toMatchObject({
      status: 'unavailable',
      reason: 'refused',
      detail: expect.stringContaining('edge is an outer node'),
    });
  });

  test('doctor reads a broker through the lane, and names why it cannot', async () => {
    const health = await readLaneObservation(join(root, 'hub.sock'), 'primary');
    expect(health.nodes.map((row) => row.nodeId).sort()).toEqual(['edge', 'hub']);
    const refused = await readLaneObservation(join(root, 'edge.sock'), 'primary').catch(
      (error: unknown) => error,
    );
    expect(refused).toBeInstanceOf(DiagnosticReadError);
    expect(refused).toMatchObject({
      code: 'observation.lane',
      message:
        'Lane primary gave no broker health (refused): edge is an outer node: it answers calls and may not read the broker health of the fleet',
    });
  });
});
