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
const OLDER = '0.1.2';
const root = mkdtempSync(join(tmpdir(), 'stitchwire-brief-'));
const socket = temporaryFile('status-brief.sock');
const ports = { level: freePort(), older: freePort() };
const brokers: Awaited<ReturnType<typeof startBroker>>[] = [];
let agent: AgentHandle;
let configDir = '';
let index = 0;

const lane = (id: string, port: number) => ({
  id,
  url: `http://127.0.0.1:${port}`,
  token: TOKEN,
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
  // Every state this file provokes is also an answer the reader of any Stitch product understands.
  ProductBriefStatusSchema.parse(JSON.parse(stdout));
  return BriefStatusSchema.parse(JSON.parse(stdout));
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
  expect(await brief()).toEqual({
    tool: 'stitchwire',
    version: RELEASE_VERSION,
    daemonVersion: null,
    configured: false,
    daemonState: 'unconfigured',
    update: null,
    daemons: [],
    brokers: [],
  });
});

test('a node on the wire is running and is bounded by the oldest of its brokers', async () => {
  configure(
    'node.json',
    nodeConfig([lane('level', ports.level), lane('older', ports.older)]),
  );
  expect(await brief()).toMatchObject({
    daemonVersion: RELEASE_VERSION,
    configured: true,
    daemonState: 'running',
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
});

test('a broker that does not answer holds the version and says so', async () => {
  configure(
    'node.json',
    nodeConfig([lane('level', ports.level), lane('silent', freePort())]),
  );
  const answer = await brief();
  expect(answer.update).toEqual({
    maxVersion: RELEASE_VERSION,
    reason:
      'broker silent did not answer (unavailable), and a node never runs ahead of its brokers',
  });
  expect(answer.brokers[1]?.version).toBeNull();
});

test('a stopped agent and an unreadable configuration are answers too', async () => {
  configure(
    'node.json',
    nodeConfig([lane('level', ports.level)], join(root, 'absent.sock')),
  );
  expect(await brief()).toMatchObject({
    daemonVersion: null,
    daemonState: 'stopped',
    update: { maxVersion: RELEASE_VERSION },
    daemons: [{ role: 'node', running: false, version: null, connected: null }],
  });
  configure('node.json', '{ broken');
  expect(await brief()).toMatchObject({
    configured: true,
    daemonState: 'stopped',
    update: {
      maxVersion: RELEASE_VERSION,
      reason: 'the brokers of this node are unknown',
    },
    brokers: [],
  });
});

test('the machine of a broker holds its version and reports the broker it runs', async () => {
  configure('broker.json', brokerConfig({ worker: TOKEN }, { port: ports.older }));
  expect(await brief()).toMatchObject({
    // The process still runs the older release than the files beside it.
    daemonVersion: OLDER,
    daemonState: 'running',
    update: {
      maxVersion: RELEASE_VERSION,
      reason: expect.stringContaining('runs a broker'),
    },
    daemons: [{ role: 'broker', running: true, version: OLDER, connected: null }],
  });
  configure('broker.json', brokerConfig({ worker: TOKEN }, { port: freePort() }));
  expect(await brief()).toMatchObject({
    daemonState: 'stopped',
    daemons: [{ running: false }],
  });
});
