import { afterAll, beforeAll, beforeEach, expect, test } from 'bun:test';
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { ProductBriefStatusSchema } from 'stitchkit/products';
import { startBroker } from '../packages/runtime/src/broker/runtime.ts';
import { BriefStatusSchema } from '../packages/runtime/src/cli/commands/status-brief.ts';
import { NodeConfigSchema } from '../packages/runtime/src/config/node.ts';
import { startAgent } from '../packages/runtime/src/node/agent-application.ts';
import type { AgentHandle } from '../packages/runtime/src/node/agent-contract.ts';
import { RELEASE_VERSION } from '../packages/runtime/src/release-version.ts';
import { brokerConfig, freePort, waitConnected } from './support.ts';
import { temporaryFile } from './temporary.ts';

/** `stitchwire status --brief --json` as an installer reads it: the real command against real brokers. */

const CLI = join(import.meta.dir, '..', 'packages', 'runtime', 'src', 'cli', 'main.ts');
const TOKEN = 's'.repeat(40);
const SECOND_TOKEN = 't'.repeat(40);
const OLDER = '0.1.2';
const root = mkdtempSync(join(tmpdir(), 'stitchwire-brief-'));
const socket = temporaryFile('status-brief.sock');
const ports = { level: freePort(), older: freePort() };
const brokers: Awaited<ReturnType<typeof startBroker>>[] = [];
let agent: AgentHandle;
let configDir = '';
let index = 0;

const lane = (id: string, port: number, token = TOKEN) => ({
  id,
  url: `http://127.0.0.1:${port}`,
  token,
});
const nodeConfig = (lanes: ReturnType<typeof lane>[], agentSocket = socket) => ({
  nodeId: 'worker',
  brokers: lanes,
  agentSocket,
});
const configure = (file: 'node.json' | 'broker.json', value: unknown) =>
  writeFileSync(
    join(configDir, file),
    typeof value === 'string' ? value : JSON.stringify(value),
    {
      mode: 0o600,
    },
  );

async function brief() {
  const child = Bun.spawn(['bun', CLI, 'status', '--brief', '--json'], {
    stdout: 'pipe',
    stderr: 'pipe',
    env: { PATH: process.env.PATH, HOME: root, STITCHWIRE_CONFIG_DIR: configDir },
  });
  const [stdout, stderr, code] = await Promise.all([
    new Response(child.stdout).text(),
    new Response(child.stderr).text(),
    child.exited,
  ]);
  expect({ code, stderr, lines: stdout.split('\n').length }).toEqual({
    code: 0,
    stderr: '',
    lines: 2,
  });
  expect(stdout).not.toContain(TOKEN);
  expect(stdout).not.toContain(SECOND_TOKEN);
  // Every state this file provokes is also an answer the reader of any Stitch product understands.
  const raw = JSON.parse(stdout);
  expect(raw).not.toHaveProperty('mcp');
  ProductBriefStatusSchema.parse(raw);
  return BriefStatusSchema.parse(raw);
}

beforeAll(async () => {
  brokers.push(await startBroker(brokerConfig({ worker: TOKEN }, { port: ports.level })));
  brokers.push(
    await startBroker(brokerConfig({ worker: TOKEN }, { port: ports.older }), {
      brokerVersion: OLDER,
    }),
  );
  agent = await startAgent(
    NodeConfigSchema.parse(nodeConfig([lane('level', ports.level)])),
  );
  await waitConnected(agent);
});
beforeEach(() => {
  index += 1;
  configDir = join(root, `config-${index}`);
  mkdirSync(configDir);
});
afterAll(async () => {
  await agent?.stop();
  for (const broker of brokers) await broker.stop();
  rmSync(root, { recursive: true, force: true });
});

test('a machine without a configuration is unconfigured and may take any release', async () => {
  const answer = await brief();
  expect(answer).toEqual({
    tool: 'stitchwire',
    version: RELEASE_VERSION,
    daemonVersion: null,
    configured: false,
    daemonState: 'unconfigured',
    update: null,
    build: { kind: 'development' },
    servers: [],
    problem: 'No node or broker is configured',
    daemons: [],
    brokers: [],
  });
  expect(answer.problem).not.toContain(configDir);
});

test('a node on the wire is running and is bounded by the oldest of its brokers', async () => {
  configure(
    'node.json',
    nodeConfig([lane('level', ports.level), lane('older', ports.older, SECOND_TOKEN)]),
  );
  const answer = await brief();
  expect(answer).toMatchObject({
    daemonVersion: RELEASE_VERSION,
    configured: true,
    daemonState: 'running',
    build: { kind: 'development' },
    servers: [
      {
        name: 'level',
        url: `http://127.0.0.1:${ports.level}`,
        key: 'kept',
        selected: true,
      },
      {
        name: 'older',
        url: `http://127.0.0.1:${ports.older}`,
        key: 'kept',
        selected: true,
      },
    ],
    update: {
      maxVersion: OLDER,
      reason: expect.stringContaining('broker older runs 0.1.2'),
    },
    daemons: [{ role: 'node', running: true, version: RELEASE_VERSION, connected: true }],
    brokers: [
      { lane: 'level', version: RELEASE_VERSION },
      { lane: 'older', version: OLDER },
    ],
  });
  expect(answer.problem).toBeUndefined();
});

test('a silent broker alongside a living broker lets the living broker decide and names the silent one', async () => {
  const silentPort = freePort();
  configure(
    'node.json',
    nodeConfig([lane('level', ports.level), lane('silent', silentPort, SECOND_TOKEN)]),
  );
  const answer = await brief();
  expect(answer.update).toEqual({
    maxVersion: RELEASE_VERSION,
    reason: `broker level runs ${RELEASE_VERSION}; broker silent did not answer (unavailable); if it returns on an older release, this node stays connected through the remaining broker(s) until it is updated`,
  });
  expect(answer.brokers[1]?.version).toBeNull();
  expect(answer.servers).toEqual([
    {
      name: 'level',
      url: `http://127.0.0.1:${ports.level}`,
      key: 'kept',
      selected: true,
    },
    {
      name: 'silent',
      url: `http://127.0.0.1:${silentPort}`,
      key: 'kept',
      selected: true,
    },
  ]);
});

test('a stopped agent and an unreadable configuration are answers too', async () => {
  configure(
    'node.json',
    nodeConfig([lane('level', ports.level)], join(root, 'absent.sock')),
  );
  expect(await brief()).toMatchObject({
    daemonVersion: null,
    daemonState: 'stopped',
    build: { kind: 'development' },
    servers: [
      {
        name: 'level',
        url: `http://127.0.0.1:${ports.level}`,
        key: 'kept',
        selected: true,
      },
    ],
    update: { maxVersion: RELEASE_VERSION },
    daemons: [{ role: 'node', running: false, version: null, connected: null }],
  });
  configure('node.json', `{ broken ${TOKEN}`);
  const broken = await brief();
  expect(broken).toMatchObject({
    configured: true,
    daemonState: 'stopped',
    build: { kind: 'development' },
    servers: [],
    problem: 'The node configuration cannot be read',
    update: {
      maxVersion: RELEASE_VERSION,
      reason: 'the brokers of this node are unknown',
    },
    brokers: [],
  });
  expect(broken.problem).not.toContain(configDir);
  expect(broken.problem).not.toContain('broken');
  expect(broken.problem).not.toContain('JSON');
});

// Root also reads the configuration of the machine itself, which an empty HOME does not hide.
test.skipIf(process.getuid?.() === 0)(
  'a machine with an empty HOME and unreachable brokers exits 0 with no keys in output',
  async () => {
    const emptyHome = join(root, `empty-home-${index}`);
    mkdirSync(emptyHome);
    const emptyChild = Bun.spawn(['bun', CLI, 'status', '--brief', '--json'], {
      stdout: 'pipe',
      stderr: 'pipe',
      env: { PATH: process.env.PATH, HOME: emptyHome },
    });
    const [emptyOut, emptyErr, emptyCode] = await Promise.all([
      new Response(emptyChild.stdout).text(),
      new Response(emptyChild.stderr).text(),
      emptyChild.exited,
    ]);
    expect({ emptyCode, emptyErr, lines: emptyOut.split('\n').length }).toEqual({
      emptyCode: 0,
      emptyErr: '',
      lines: 2,
    });
    const emptyParsed = BriefStatusSchema.parse(
      ProductBriefStatusSchema.parse(JSON.parse(emptyOut)),
    );
    expect(emptyParsed).toMatchObject({
      configured: false,
      daemonState: 'unconfigured',
      build: { kind: 'development' },
      servers: [],
      problem: 'No node or broker is configured',
    });

    // Two unreachable brokers (offline): still exit 0, both servers reported, zero tokens leaked.
    const closedA = freePort();
    const closedB = freePort();
    configure(
      'node.json',
      nodeConfig(
        [lane('alpha', closedA, TOKEN), lane('beta', closedB, SECOND_TOKEN)],
        join(root, 'offline.sock'),
      ),
    );
    const offline = await brief();
    expect(offline.servers).toEqual([
      { name: 'alpha', url: `http://127.0.0.1:${closedA}`, key: 'kept', selected: true },
      { name: 'beta', url: `http://127.0.0.1:${closedB}`, key: 'kept', selected: true },
    ]);
    expect(offline.update).toEqual({
      maxVersion: RELEASE_VERSION,
      reason:
        'broker alpha did not answer (unavailable), broker beta did not answer (unavailable), and no broker answered with a release',
    });
    expect(offline.build).toEqual({ kind: 'development' });

    // Living older broker alongside a dead broker: the living older broker still caps maxVersion.
    configure(
      'node.json',
      nodeConfig([
        lane('older', ports.older, TOKEN),
        lane('dead', closedA, SECOND_TOKEN),
      ]),
    );
    const olderAndDead = await brief();
    expect(olderAndDead.update).toEqual({
      maxVersion: OLDER,
      reason: `broker older runs ${OLDER}; broker dead did not answer (unavailable); if it returns on an older release, this node stays connected through the remaining broker(s) until it is updated`,
    });
  },
);

test('the machine of a broker holds its version and reports the broker it runs', async () => {
  configure('broker.json', brokerConfig({ worker: TOKEN }, { port: ports.older }));
  const runningBroker = await brief();
  expect(runningBroker).toMatchObject({
    // The process still runs the older release than the files beside it.
    daemonVersion: OLDER,
    daemonState: 'running',
    build: { kind: 'development' },
    servers: [],
    update: {
      maxVersion: RELEASE_VERSION,
      reason: expect.stringContaining('runs a broker'),
    },
    daemons: [{ role: 'broker', running: true, version: OLDER, connected: null }],
  });
  expect(runningBroker.problem).toBeUndefined();
  configure('broker.json', brokerConfig({ worker: TOKEN }, { port: freePort() }));
  expect(await brief()).toMatchObject({
    daemonState: 'stopped',
    daemons: [{ running: false }],
  });
  configure('broker.json', '{ broken');
  const brokenBroker = await brief();
  expect(brokenBroker.problem).toBe('The broker configuration cannot be read');
  expect(brokenBroker.problem).not.toContain(configDir);
});
