/**
 * Wire protocol compatibility (`N` / `N-1` rolling upgrades) and strict release visibility.
 *
 * The handshake gates admission by `protocolVersion` (`[min, current]`), while `version` reports
 * the installed release for `/health` `behind`, `broker:welcome`, `doctor`, and release verification.
 */

import { afterAll, beforeAll, expect, test } from 'bun:test';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createRealtimeClient } from 'stitchkit';
import { z } from 'zod';
import { createWireClient } from '../packages/client/src/index.ts';
import { BrokerHealthContractSchema } from '../packages/contracts/src/protocol/broker-health.ts';
import type { EventFrame } from '../packages/contracts/src/protocol/event.ts';
import type { Presence } from '../packages/contracts/src/protocol/presence.ts';
import {
  type BrokerWelcome,
  formatProtocolMismatchDetail,
  WIRE_PROTOCOL_VERSION,
} from '../packages/contracts/src/protocol/protocol-version.ts';
import type { Result } from '../packages/contracts/src/protocol/rpc.ts';
import { wireContract } from '../packages/contracts/src/realtime-contract.ts';
import { startBroker } from '../packages/runtime/src/broker/runtime.ts';
import { formatReleaseStanding } from '../packages/runtime/src/cli/commands/status.ts';
import { nodeChecks } from '../packages/runtime/src/cli/doctor-node.ts';
import { renderNodes } from '../packages/runtime/src/cli/render.ts';
import { BrokerConfigSchema } from '../packages/runtime/src/config/broker.ts';
import { sha256 } from '../packages/runtime/src/config/io.ts';
import { NodeConfigSchema } from '../packages/runtime/src/config/node.ts';
import { startAgent } from '../packages/runtime/src/node/agent-application.ts';
import { ReleaseWelcomeTracker } from '../packages/runtime/src/node/release-welcome.ts';
import { RELEASE_VERSION } from '../packages/runtime/src/release-version.ts';
import { loadLanePeer } from '../packages/runtime/src/transport/lane-peer.ts';
import { brokerConfig, freePort, until, waitConnected } from './support.ts';

const ConnectionEventSchema = z.looseObject({
  kind: z.string(),
  nodeId: z.string().optional(),
  version: z.string().optional(),
  protocolVersion: z.number().optional(),
  detail: z.string().optional(),
});

const PORT = freePort();
const TOKEN = 'q'.repeat(40);
const CALLER_TOKEN = 'c'.repeat(40);
const EDGE_TOKEN = 'e'.repeat(40);
const LAGGING_VERSION = '0.50.0';
const AHEAD_VERSION = '0.99.0';
let rootDir: string;
let broker: Awaited<ReturnType<typeof startBroker>>;
let auditPath: string;

beforeAll(async () => {
  rootDir = mkdtempSync(join(tmpdir(), 'stitchwire-protocol-window-'));
  auditPath = join(rootDir, 'audit.jsonl');
  broker = await startBroker(
    BrokerConfigSchema.parse({
      port: PORT,
      auditPath,
      nodes: [
        { id: 'worker', tokenSha256s: [sha256(TOKEN)], zone: 'inner' },
        { id: 'caller', tokenSha256s: [sha256(CALLER_TOKEN)], zone: 'inner' },
        { id: 'edge', tokenSha256s: [sha256(EDGE_TOKEN)], zone: 'outer' },
      ],
      capabilities: {
        caller: [{ operation: 'subscribe', targets: ['worker'] }],
        worker: [{ operation: 'publish', targets: ['worker'] }],
      },
      commandGrants: [{ caller: 'caller', targets: ['worker'], command: 'echo' }],
      topics: {
        'rolling.feed': {
          producer: 'worker',
          subscribers: ['caller'],
          delivery: 'ordered',
        },
      },
    }),
  );
});

afterAll(async () => {
  await broker?.stop();
  rmSync(rootDir, { recursive: true, force: true });
});

function dial(options: {
  port?: number;
  nodeId?: string;
  token?: string;
  version: string;
  protocolVersion?: number;
  transports?: Array<'websocket' | 'polling'>;
}) {
  const welcomes: BrokerWelcome[] = [];
  const presences: Presence[] = [];
  const client = createRealtimeClient(wireContract, {
    peers: { client: loadLanePeer },
    url: `http://127.0.0.1:${options.port ?? PORT}`,
    auth: () => ({
      nodeId: options.nodeId ?? 'worker',
      token: options.token ?? TOKEN,
      serves: true,
      version: options.version,
      ...(options.protocolVersion === undefined
        ? {}
        : { protocolVersion: options.protocolVersion }),
    }),
    withCredentials: false,
    transports: options.transports ?? ['websocket'],
    reconnectionDelay: 50,
    reconnectionDelayMax: 50,
    onRejected: () => {},
    onConnectError: () => {},
  });
  client.on('broker:welcome', (welcome) => welcomes.push(welcome));
  client.on('node:presence', (row) => presences.push(row));
  client.connect();
  return { client, welcomes, presences };
}

/** Verifies real end-to-end RPC and event delivery between two peers on a broker. */
async function verifyMixedPeerTraffic(
  callerClient: ReturnType<typeof dial>['client'],
  workerClient: ReturnType<typeof dial>['client'],
  marker: string,
): Promise<void> {
  // 1. RPC: caller -> broker -> worker -> broker -> caller.
  const rpcResult = Promise.withResolvers<Result>();
  workerClient.on('rpc:invoke', (inv) => {
    workerClient.emit(
      'rpc:result',
      {
        id: inv.id,
        ts: new Date().toISOString(),
        from: 'worker',
        code: 0,
        stdout: `${inv.argv.join(' ')}\n`,
        stderr: '',
        failure: 'none',
        refusal: 'none',
        retryAfterMs: null,
        transportCause: null,
        detail: '',
        truncated: false,
      },
      () => {},
    );
  });
  callerClient.on('rpc:result', (res) => {
    if (res.stdout.includes(marker)) rpcResult.resolve(res);
  });
  const admission = await callerClient.request(
    'rpc:call',
    {
      id: crypto.randomUUID(),
      ts: new Date().toISOString(),
      from: 'caller',
      to: 'worker',
      argv: ['echo', marker],
      stdin: null,
      timeoutMs: 2_000,
    },
    { timeoutMs: 2_000 },
  );
  expect(admission.accepted).toBe(true);
  const completed = await rpcResult.promise;
  expect(completed.code).toBe(0);
  expect(completed.stdout).toBe(`echo ${marker}\n`);

  // 2. Event pub/sub: worker publishes on `rolling.feed`, caller receives and acks `event:event`.
  const receivedEvent = Promise.withResolvers<EventFrame>();
  const subscriptionId = crypto.randomUUID();
  callerClient.on('event:event', (frame, ack) => {
    ack({ accepted: true, refusal: 'none', detail: '' });
    if (frame.subscriptionId === subscriptionId) receivedEvent.resolve(frame);
  });
  const subAck = await callerClient.request(
    'event:subscribe',
    {
      subscriptionId,
      topic: 'rolling.feed',
      subscriber: 'caller',
      resume: null,
    },
    { timeoutMs: 2_000 },
  );
  expect(subAck.ok).toBe(true);

  const payload = Buffer.from(`event:${marker}`).toString('base64');
  const pubAck = await workerClient.request(
    'event:publish',
    {
      topic: 'rolling.feed',
      producer: 'worker',
      bootId: crypto.randomUUID(),
      seq: 0,
      observedAt: new Date().toISOString(),
      cursor: null,
      encoding: 'base64',
      data: payload,
      bytes: Buffer.byteLength(`event:${marker}`),
    },
    { timeoutMs: 2_000 },
  );
  expect(pubAck.ok).toBe(true);
  const frame = await receivedEvent.promise;
  expect(Buffer.from(frame.data, 'base64').toString('utf8')).toBe(`event:${marker}`);
}

async function readBrokerHealth(port = PORT) {
  const response = await fetch(`http://127.0.0.1:${port}/health`);
  expect(response.ok).toBe(true);
  return BrokerHealthContractSchema.parse(await response.json());
}

function readAuditEvents(path: string) {
  return readFileSync(path, 'utf8')
    .trim()
    .split('\n')
    .filter((line) => line.trim().length > 0)
    .map((line) => ConnectionEventSchema.parse(JSON.parse(line).event));
}

test('a node on this exact release and wire protocol is admitted and receives broker:welcome', async () => {
  const { client, welcomes } = dial({
    version: RELEASE_VERSION,
    protocolVersion: WIRE_PROTOCOL_VERSION,
  });
  try {
    expect(await until(() => client.connected && welcomes.length > 0, 4_000)).toBe(true);
    expect(welcomes[0]).toEqual({
      brokerVersion: RELEASE_VERSION,
      protocolVersion: WIRE_PROTOCOL_VERSION,
    });
    const health = await readBrokerHealth();
    expect(health.protocol).toEqual({
      min: WIRE_PROTOCOL_VERSION,
      current: WIRE_PROTOCOL_VERSION,
    });
  } finally {
    client.disconnect();
  }
});

test('polling carries the same binary codec, protocol handshake and acknowledgements', async () => {
  const { client, welcomes } = dial({
    version: RELEASE_VERSION,
    protocolVersion: WIRE_PROTOCOL_VERSION,
    transports: ['polling'],
  });
  try {
    expect(await until(() => client.connected && welcomes.length > 0, 4_000)).toBe(true);
    const nodes = await client.request('nodes:list', { timeoutMs: 2_000 });
    expect(nodes.some((node) => node.nodeId === 'worker')).toBe(true);
  } finally {
    client.disconnect();
  }
});

test('a different release speaking a compatible wire protocol is admitted, exchanges RPC/events and records behind + audit', async () => {
  const { client, welcomes } = dial({
    version: LAGGING_VERSION,
    protocolVersion: WIRE_PROTOCOL_VERSION,
  });
  const caller = dial({
    nodeId: 'caller',
    token: CALLER_TOKEN,
    version: RELEASE_VERSION,
    protocolVersion: WIRE_PROTOCOL_VERSION,
  });
  try {
    expect(await until(() => client.connected && welcomes.length > 0, 4_000)).toBe(true);
    expect(
      await until(() => caller.client.connected && caller.welcomes.length > 0, 4_000),
    ).toBe(true);
    expect(welcomes[0]).toEqual({
      brokerVersion: RELEASE_VERSION,
      protocolVersion: WIRE_PROTOCOL_VERSION,
    });
    const nodes = await client.request('nodes:list', { timeoutMs: 2_000 });
    expect(
      nodes.some(
        (n) => n.nodeId === 'worker' && n.online && n.version === LAGGING_VERSION,
      ),
    ).toBe(true);

    await verifyMixedPeerTraffic(caller.client, client, 'default-window-n-minus-1');

    const health = await readBrokerHealth();
    const row = health.nodes.find((n) => n.nodeId === 'worker');
    expect(row).toMatchObject({
      online: true,
      version: LAGGING_VERSION,
      behind: 'major',
    });
  } finally {
    caller.client.disconnect();
    client.disconnect();
  }

  expect(
    await until(
      () =>
        readAuditEvents(auditPath).some(
          (event) =>
            event.kind === 'connect' &&
            event.nodeId === 'worker' &&
            event.version === LAGGING_VERSION &&
            event.protocolVersion === WIRE_PROTOCOL_VERSION,
        ),
      2_000,
    ),
  ).toBe(true);

  // Canary build ahead of broker is also admitted with `behind: null`.
  const ahead = dial({ version: AHEAD_VERSION, protocolVersion: WIRE_PROTOCOL_VERSION });
  try {
    expect(
      await until(() => ahead.client.connected && ahead.welcomes.length > 0, 4_000),
    ).toBe(true);
    const health = await readBrokerHealth();
    expect(health.nodes.find((n) => n.nodeId === 'worker')).toMatchObject({
      online: true,
      version: AHEAD_VERSION,
      behind: null,
    });
  } finally {
    ahead.client.disconnect();
  }
});

test('an outer node receives point-to-point broker:welcome and zero foreign node:presence frames', async () => {
  const edge = dial({
    nodeId: 'edge',
    token: EDGE_TOKEN,
    version: LAGGING_VERSION,
    protocolVersion: WIRE_PROTOCOL_VERSION,
  });
  const inner = dial({
    version: RELEASE_VERSION,
    protocolVersion: WIRE_PROTOCOL_VERSION,
  });
  try {
    expect(
      await until(() => edge.client.connected && edge.welcomes.length > 0, 4_000),
    ).toBe(true);
    expect(await until(() => inner.client.connected, 4_000)).toBe(true);
    expect(edge.welcomes[0]).toEqual({
      brokerVersion: RELEASE_VERSION,
      protocolVersion: WIRE_PROTOCOL_VERSION,
    });
    const list = await edge.client.request('nodes:list', { timeoutMs: 2_000 });
    expect(list.map((n) => n.nodeId)).toEqual(['edge']);
    expect(edge.presences).toHaveLength(0);
  } finally {
    inner.client.disconnect();
    edge.client.disconnect();
  }
});

test('the broker registry has one credential shape', () => {
  expect(
    BrokerConfigSchema.safeParse({
      nodes: [{ id: 'worker', tokenSha256: sha256(TOKEN) }],
    }).success,
  ).toBe(false);
  expect(
    BrokerConfigSchema.safeParse({
      nodes: [{ id: 'worker', tokenSha256s: [sha256(TOKEN)] }],
    }).success,
  ).toBe(true);
});

test('unversioned and N+1 protocol handshakes are refused with audit and stranded sighting; bad token takes precedence', async () => {
  // 1. Bad token + missing/bad protocol must record `bad token`, NOT protocol refusal and NOT stranded.
  const badAuth = dial({
    nodeId: 'edge',
    token: 'z'.repeat(40),
    version: '0.0.1',
    protocolVersion: WIRE_PROTOCOL_VERSION + 9,
  });
  try {
    expect(await until(() => badAuth.client.connected, 600)).toBe(false);
  } finally {
    badAuth.client.disconnect();
  }
  expect(
    await until(
      () =>
        readAuditEvents(auditPath).some(
          (e) =>
            e.kind === 'connect-refused' &&
            e.nodeId === 'edge' &&
            e.detail === 'bad token',
        ),
      2_000,
    ),
  ).toBe(true);
  const afterBadAuth = await readBrokerHealth();
  expect(afterBadAuth.nodes.find((n) => n.nodeId === 'edge')?.version).not.toBe('0.0.1');

  // 2. Unversioned legacy build (valid token, omitted protocolVersion) is refused and stranded.
  const unversioned = dial({ version: '0.0.1' });
  try {
    expect(await until(() => unversioned.client.connected, 600)).toBe(false);
  } finally {
    unversioned.client.disconnect();
  }
  const expectedUnversioned = formatProtocolMismatchDetail(
    '0.0.1',
    undefined,
    RELEASE_VERSION,
  );
  expect(
    await until(
      () =>
        readAuditEvents(auditPath).some(
          (e) =>
            e.kind === 'connect-refused' &&
            e.nodeId === 'worker' &&
            e.detail === expectedUnversioned,
        ),
      2_000,
    ),
  ).toBe(true);
  expect(
    (await readBrokerHealth()).nodes.find((n) => n.nodeId === 'worker'),
  ).toMatchObject({
    online: false,
    version: '0.0.1',
  });

  // 3. Incompatible N+1 protocol is also refused and stranded.
  const futureProto = dial({
    version: '0.99.0',
    protocolVersion: WIRE_PROTOCOL_VERSION + 1,
  });
  try {
    expect(await until(() => futureProto.client.connected, 600)).toBe(false);
  } finally {
    futureProto.client.disconnect();
  }
  const expectedFuture = formatProtocolMismatchDetail(
    '0.99.0',
    WIRE_PROTOCOL_VERSION + 1,
    RELEASE_VERSION,
  );
  expect(
    await until(
      () =>
        readAuditEvents(auditPath).some(
          (e) =>
            e.kind === 'connect-refused' &&
            e.nodeId === 'worker' &&
            e.detail === expectedFuture,
        ),
      2_000,
    ),
  ).toBe(true);
  const futureRow = (await readBrokerHealth()).nodes.find((n) => n.nodeId === 'worker');
  expect(futureRow).toMatchObject({
    online: false,
    version: '0.99.0',
  });
  expect(futureRow?.versionSeenAt).not.toBeNull();
});

test('injected rolling window [2..3] admits N and N-1 end-to-end (RPC + events) while refusing N-2 and N+1', async () => {
  const rollingPort = freePort();
  const rollingAudit = join(rootDir, 'rolling-window-audit.jsonl');
  const window = { min: 2, current: 3 };
  const rollingBroker = await startBroker(
    brokerConfig(
      { worker: TOKEN, caller: CALLER_TOKEN },
      {
        port: rollingPort,
        auditPath: rollingAudit,
        capabilities: {
          caller: [{ operation: 'subscribe', targets: ['worker'] }],
          worker: [{ operation: 'publish', targets: ['worker'] }],
        },
        commandGrants: [{ caller: 'caller', targets: ['worker'], command: 'echo' }],
        topics: {
          'rolling.feed': {
            producer: 'worker',
            subscribers: ['caller'],
            delivery: 'ordered',
          },
        },
      },
    ),
    { protocolWindow: window, brokerVersion: '0.70.0' },
  );
  try {
    const health = await readBrokerHealth(rollingPort);
    expect(health.protocol).toEqual(window);
    expect(health.brokerVersion).toBe('0.70.0');

    // N (protocol 3) caller and N-1 (protocol 2) worker connect concurrently and exchange real RPC + events.
    const nPeer = dial({
      port: rollingPort,
      nodeId: 'caller',
      token: CALLER_TOKEN,
      version: '0.70.0',
      protocolVersion: 3,
    });
    const nMinus1 = dial({ port: rollingPort, version: '0.69.0', protocolVersion: 2 });
    try {
      expect(
        await until(() => nPeer.client.connected && nPeer.welcomes.length > 0, 4_000),
      ).toBe(true);
      expect(
        await until(() => nMinus1.client.connected && nMinus1.welcomes.length > 0, 4_000),
      ).toBe(true);
      expect(nPeer.welcomes[0]).toEqual({ brokerVersion: '0.70.0', protocolVersion: 3 });
      expect(nMinus1.welcomes[0]).toEqual({
        brokerVersion: '0.70.0',
        protocolVersion: 3,
      });
      const list = await nMinus1.client.request('nodes:list', { timeoutMs: 2_000 });
      expect(list.find((n) => n.nodeId === 'worker')).toMatchObject({
        online: true,
        version: '0.69.0',
        behind: 'major',
      });
      await verifyMixedPeerTraffic(nPeer.client, nMinus1.client, 'window-2-to-3');
    } finally {
      nPeer.client.disconnect();
      nMinus1.client.disconnect();
    }

    // N-2 (protocol 1) refused with `protocol 2..3` and stranded.
    const nMinus2 = dial({ port: rollingPort, version: '0.68.0', protocolVersion: 1 });
    try {
      expect(await until(() => nMinus2.client.connected, 600)).toBe(false);
    } finally {
      nMinus2.client.disconnect();
    }
    const expectedNMinus2 = formatProtocolMismatchDetail('0.68.0', 1, '0.70.0', window);
    expect(
      await until(
        () =>
          readAuditEvents(rollingAudit).some(
            (e) =>
              e.kind === 'connect-refused' &&
              e.nodeId === 'worker' &&
              e.detail === expectedNMinus2,
          ),
        2_000,
      ),
    ).toBe(true);
    const nMinus2Row = (await readBrokerHealth(rollingPort)).nodes.find(
      (n) => n.nodeId === 'worker',
    );
    expect(nMinus2Row).toMatchObject({
      online: false,
      version: '0.68.0',
    });
    expect(nMinus2Row?.versionSeenAt).not.toBeNull();

    // N+1 (protocol 4) refused with `protocol 2..3` and stranded.
    const nPlus1 = dial({ port: rollingPort, version: '0.71.0', protocolVersion: 4 });
    try {
      expect(await until(() => nPlus1.client.connected, 600)).toBe(false);
    } finally {
      nPlus1.client.disconnect();
    }
    const expectedNPlus1 = formatProtocolMismatchDetail('0.71.0', 4, '0.70.0', window);
    expect(
      await until(
        () =>
          readAuditEvents(rollingAudit).some(
            (e) =>
              e.kind === 'connect-refused' &&
              e.nodeId === 'worker' &&
              e.detail === expectedNPlus1,
          ),
        2_000,
      ),
    ).toBe(true);
    const nPlus1Row = (await readBrokerHealth(rollingPort)).nodes.find(
      (n) => n.nodeId === 'worker',
    );
    expect(nPlus1Row).toMatchObject({
      online: false,
      version: '0.71.0',
    });
    expect(nPlus1Row?.versionSeenAt).not.toBeNull();
  } finally {
    await rollingBroker.stop();
  }
});

test('multi-home agent across N and N-1 brokers stays connected while doctor still flags release lag', async () => {
  const portOld = freePort();
  const portNew = freePort();
  const doorSocket = join(rootDir, 'mh-agent.sock');
  const brokerOld = await startBroker(
    brokerConfig(
      { worker: TOKEN },
      { port: portOld, auditPath: join(rootDir, 'mh-old.jsonl') },
    ),
    { brokerVersion: RELEASE_VERSION },
  );
  const brokerNew = await startBroker(
    brokerConfig(
      { worker: TOKEN },
      { port: portNew, auditPath: join(rootDir, 'mh-new.jsonl') },
    ),
    { brokerVersion: '0.99.0' },
  );
  const agent = await startAgent(
    NodeConfigSchema.parse({
      nodeId: 'worker',
      serves: true,
      agentSocket: doorSocket,
      brokers: [
        { id: 'lane-a', url: `http://127.0.0.1:${portOld}`, token: TOKEN },
        { id: 'lane-b', url: `http://127.0.0.1:${portNew}`, token: TOKEN },
      ],
    }),
  );
  const doorClient = createWireClient({ socketPath: doorSocket });
  try {
    await waitConnected(agent);
    expect(
      await until(async () => {
        const st = await doorClient.status();
        return st.lanes.every((l) => l.connected) && st.release.latest === '0.99.0';
      }, 4_000),
    ).toBe(true);
    const status = await doorClient.status();
    expect(status.release).toMatchObject({
      current: RELEASE_VERSION,
      latest: '0.99.0',
      ok: true,
    });
    // Doctor remains strict: a lagging agent connected to a newer broker flags `release: fail`.
    const checks = nodeChecks(status, '');
    expect(checks.find((c) => c.code === 'release')).toMatchObject({
      level: 'fail',
      detail: 'observed fleet=0.99.0',
    });

    // `renderNodes` flags an unrankable online build instead of hiding it behind `n.online`.
    const lines: string[] = [];
    const origLog = console.log;
    console.log = (...args: unknown[]) => lines.push(args.map(String).join(' '));
    try {
      renderNodes([
        {
          nodeId: 'canary',
          online: true,
          serves: true,
          connections: 1,
          since: '2026-12-05T00:00:00.000Z',
          version: '0.99.0-rc1',
          behind: null,
          versionSeenAt: '2026-12-05T00:00:00.000Z',
          departure: null,
          zone: 'inner',
          observingSince: '2026-12-05T00:00:00.000Z',
        },
      ]);
    } finally {
      console.log = origLog;
    }
    expect(lines.join('\n')).toContain('build not comparable');
  } finally {
    doorClient.close();
    await agent.stop();
    await Promise.all([brokerOld.stop(), brokerNew.stop()]);
  }
});

test('ReleaseWelcomeTracker handles every connect / welcome / disconnect ordering without stale release state', () => {
  let tick = 0;
  const clock = () => `2026-12-05T00:00:0${tick++}.000Z`;

  // 1. Normal ordering: connect -> welcome. Before welcome, never emit `{ ok: true, latest: null }`.
  const normal = new ReleaseWelcomeTracker(clock);
  expect(normal.current).toBeNull();
  normal.onConnectionChange(true);
  expect(normal.current).toBeNull();
  normal.onWelcome({ brokerVersion: '0.64.0', protocolVersion: 1 }, true);
  expect(normal.current).toEqual({
    at: '2026-12-05T00:00:00.000Z',
    ok: true,
    latest: '0.64.0',
  });

  // 2. Early welcome arriving ahead of `onConnectionChange(true)` is preserved and applied on connect.
  const earlyWelcome = new ReleaseWelcomeTracker(clock);
  earlyWelcome.onWelcome({ brokerVersion: '0.65.0', protocolVersion: 1 }, false);
  expect(earlyWelcome.current).toBeNull();
  earlyWelcome.onConnectionChange(true);
  expect(earlyWelcome.current).toEqual({
    at: '2026-12-05T00:00:01.000Z',
    ok: true,
    latest: '0.65.0',
  });

  // 3. Welcome while connected followed by duplicate connect keeps the confirmed welcome.
  const dupConnect = new ReleaseWelcomeTracker(clock);
  dupConnect.onWelcome({ brokerVersion: '0.66.0', protocolVersion: 1 }, true);
  dupConnect.onConnectionChange(true);
  expect(dupConnect.current).toEqual({
    at: '2026-12-05T00:00:02.000Z',
    ok: true,
    latest: '0.66.0',
  });

  // 4. Disconnect clears previous broker version; reconnect stays unconfirmed until fresh welcome.
  normal.onConnectionChange(false);
  expect(normal.current).toEqual({
    at: '2026-12-05T00:00:03.000Z',
    ok: false,
    latest: null,
  });
  normal.onConnectionChange(true);
  expect(normal.current).toEqual({
    at: '2026-12-05T00:00:03.000Z',
    ok: false,
    latest: null,
  });
  normal.onWelcome({ brokerVersion: '0.67.0', protocolVersion: 1 }, true);
  expect(normal.current).toEqual({
    at: '2026-12-05T00:00:04.000Z',
    ok: true,
    latest: '0.67.0',
  });

  // Connect error clears pending welcome and marks unconfirmed.
  const errored = new ReleaseWelcomeTracker(clock);
  errored.onWelcome({ brokerVersion: '0.67.0', protocolVersion: 1 }, false);
  errored.onConnectError();
  expect(errored.current).toEqual({
    at: '2026-12-05T00:00:05.000Z',
    ok: false,
    latest: null,
  });
  errored.onConnectionChange(true);
  expect(errored.current).toEqual({
    at: '2026-12-05T00:00:05.000Z',
    ok: false,
    latest: null,
  });
});

test('formatReleaseStanding reports all six release states explicitly including ahead and uncomparable builds', () => {
  expect(
    formatReleaseStanding({
      current: '0.64.0',
      latest: null,
      latestAt: null,
      checkedAt: null,
      ok: false,
    }),
  ).toBe('nothing has tried to confirm the fleet release yet');
  expect(
    formatReleaseStanding({
      current: '0.64.0',
      latest: null,
      latestAt: null,
      checkedAt: '2026-12-05T00:00:00.000Z',
      ok: false,
    }),
  ).toBe('NOT CONFIRMED — the last check failed at 2026-12-05T00:00:00.000Z');
  expect(
    formatReleaseStanding({
      current: '0.64.0',
      latest: '0.64.0',
      latestAt: null,
      checkedAt: '2026-12-05T00:00:00.000Z',
      ok: true,
    }),
  ).toBe('level with the fleet');
  expect(
    formatReleaseStanding({
      current: '0.63.0',
      latest: '0.64.0',
      latestAt: null,
      checkedAt: '2026-12-05T00:00:00.000Z',
      ok: true,
    }),
  ).toBe('MAJOR BEHIND 0.64.0');
  expect(
    formatReleaseStanding({
      current: '0.64.0-rc1',
      latest: '0.64.0',
      latestAt: null,
      checkedAt: '2026-12-05T00:00:00.000Z',
      ok: true,
    }),
  ).toBe('not comparable with 0.64.0');
  expect(
    formatReleaseStanding({
      current: '0.65.0',
      latest: '0.64.0',
      latestAt: null,
      checkedAt: '2026-12-05T00:00:00.000Z',
      ok: true,
    }),
  ).toBe('AHEAD of observed fleet 0.64.0');
});
