/**
 * Proves that the release-smoke mixed-version gate (`refusedPair`) requires positive proof of
 * version refusal from the broker audit journal, broker `/health`, and the refused agent's door,
 * instead of passing on silence, transport failures, or non-version authentication refusals.
 */

import { afterAll, beforeAll, expect, test } from 'bun:test';
import { chmodSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { join, resolve } from 'node:path';
import { DiagnosticJournalFrameSchema } from 'stitchkit/application';
import {
  formatProtocolMismatchDetail,
  WIRE_PROTOCOL_VERSION,
} from '../packages/contracts/src/protocol/protocol-version.ts';
import { RELEASE_VERSION } from '../packages/runtime/src/release-version.ts';
import { refusedPair } from '../scripts/smoke/pairs.ts';
import { compatiblePair } from '../scripts/smoke/rolling-pair.ts';
import { fieldsOf } from './narrow.ts';
import { freePort } from './support.ts';

const REPO_ROOT = resolve(import.meta.dir, '..');
const CLI_MAIN = resolve(REPO_ROOT, 'packages/runtime/src/cli/main.ts');
const REALTIME_CONTRACT = resolve(
  REPO_ROOT,
  'packages/contracts/src/realtime-contract.ts',
);
const LANE_PEER = resolve(REPO_ROOT, 'packages/runtime/src/transport/lane-peer.ts');
const STITCHKIT_ENTRY = Bun.fileURLToPath(import.meta.resolve('stitchkit'));
const ODD_VERSION = RELEASE_VERSION === '0.60.0' ? '0.59.0' : '0.60.0';
const AHEAD_VERSION = RELEASE_VERSION === '0.99.0' ? '0.99.1' : '0.99.0';

/**
 * Bounded observation ceiling for negative controls in this suite. Positive controls settle as
 * soon as the real refusal lands; negative controls must observe absence until this ceiling.
 */
const NEGATIVE_OBSERVATION_MS = 1_500;

let root: string;
let realCli: string;

function writeExecutable(name: string, body: string): string {
  const path = join(root, name);
  writeFileSync(path, body);
  chmodSync(path, 0o755);
  return path;
}

function writeRealCliLauncher(name: string): string {
  return writeExecutable(
    name,
    `#!/usr/bin/env bun\nimport ${JSON.stringify(CLI_MAIN)};\n`,
  );
}

interface ProbeAgentSpec {
  name: string;
  cliVersion: string;
  mode:
    | { kind: 'silent' }
    | {
        kind: 'dial';
        handshakeVersion: string;
        protocolVersion?: number;
        overrideUrl?: string;
        overrideToken?: string;
        answerEcho?: boolean;
      };
}

/**
 * Executable agent harness compatible with `scripts/smoke/harness.ts`: answers `--version` via
 * shebang execution and serves `/wire/status` over its configured Unix socket under
 * `bun --no-install`.
 */
function writeProbeAgent(spec: ProbeAgentSpec): string {
  const dialImports =
    spec.mode.kind === 'silent'
      ? ''
      : `import { createRealtimeClient } from ${JSON.stringify(STITCHKIT_ENTRY)};
import { wireContract } from ${JSON.stringify(REALTIME_CONTRACT)};
import { loadLanePeer } from ${JSON.stringify(LANE_PEER)};
`;

  const dialBlock =
    spec.mode.kind === 'silent'
      ? 'const stopClient = () => {};'
      : `const lane = config.brokers[0];
let welcomeVersion = null;
const client = createRealtimeClient(wireContract, {
  peers: { client: loadLanePeer },
  url: ${spec.mode.overrideUrl === undefined ? 'lane.url' : JSON.stringify(spec.mode.overrideUrl)},
  auth: () => ({
    nodeId: config.nodeId,
    token: ${spec.mode.overrideToken === undefined ? 'lane.token' : JSON.stringify(spec.mode.overrideToken)},
    serves: true,
    version: ${JSON.stringify(spec.mode.handshakeVersion)},${
      spec.mode.protocolVersion === undefined
        ? ''
        : `\n    protocolVersion: ${spec.mode.protocolVersion},`
    }
  }),
  withCredentials: false,
  transports: ['websocket'],
  reconnectionDelay: 50,
  reconnectionDelayMax: 50,
  onRejected: () => {},
  onConnectError: (error) => {
    lastFailure = { at: new Date().toISOString(), reason: error.message, refused: error.terminal };
  },
});
client.on('broker:welcome', (welcome) => {
  welcomeVersion = welcome.brokerVersion;
});
${
  spec.mode.answerEcho
    ? `client.on('rpc:invoke', (inv) => {
  client.emit('rpc:result', {
    id: inv.id,
    ts: new Date().toISOString(),
    from: config.nodeId,
    code: 0,
    stdout: (inv.argv.slice(1).join(' ') + '\\n'),
    stderr: '',
    failure: 'none',
    refusal: 'none',
    retryAfterMs: null,
    transportCause: null,
    detail: '',
    truncated: false,
  }, () => {});
});`
    : ''
}
client.onConnectionChange((isConnected, reason) => {
  connected = isConnected;
  if (isConnected) lastFailure = null;
  else {
    welcomeVersion = null;
    lastFailure = { at: new Date().toISOString(), reason: reason ?? 'disconnected', refused: false };
  }
});
client.connect();
const stopClient = () => client.disconnect();`;

  const source = `#!/usr/bin/env bun
import { readFileSync } from 'node:fs';
${dialImports}
const args = process.argv.slice(2);
if (args[0] === '--version') {
  console.log(${JSON.stringify(spec.cliVersion)});
  process.exit(0);
}

const configFlag = args.indexOf('--config');
if (configFlag < 0 || args[configFlag + 1] === undefined) {
  console.error('missing --config');
  process.exit(1);
}
const config = JSON.parse(readFileSync(args[configFlag + 1], 'utf8'));

let connected = false;
let lastFailure = null;
${dialBlock}

const server = Bun.serve({
  unix: config.agentSocket,
  fetch(req) {
    if (new URL(req.url).pathname === '/wire/status') {
      return Response.json({
        connected,
        lanes: [{ id: 'primary', connected, lastFailure }],
        release: {
          current: ${JSON.stringify(spec.cliVersion)},
          latest: ${spec.mode.kind === 'silent' ? 'null' : 'welcomeVersion'},
          latestAt: null,
          checkedAt: new Date().toISOString(),
          ok: ${spec.mode.kind === 'silent' ? 'false' : 'connected && welcomeVersion !== null'},
        },
      });
    }
    return new Response('not found', { status: 404 });
  },
});

const shutdown = () => {
  stopClient();
  server.stop(true);
  process.exit(0);
};
process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);
`;

  return writeExecutable(spec.name, source);
}

async function failureMessage(run: () => Promise<void>): Promise<string> {
  try {
    await run();
  } catch (error) {
    return error instanceof Error ? error.message : String(error);
  }
  throw new Error('expected refusedPair to reject, but it passed');
}

beforeAll(() => {
  // Short temp directory keeps Unix socket paths well within kernel sun_path limits.
  root = mkdtempSync('/tmp/wire-ver-');
  realCli = writeRealCliLauncher('candidate-cli.ts');
});

afterAll(() => {
  rmSync(root, { recursive: true, force: true });
});

test('passes when compatible caller connects and mismatched executor is refused for its version', async () => {
  const oddAgent = writeProbeAgent({
    name: 'real-mismatched-agent.ts',
    cliVersion: ODD_VERSION,
    mode: { kind: 'dial', handshakeVersion: ODD_VERSION },
  });
  const marker = 'pos-version';

  await refusedPair(
    { candidate: realCli, rollback: oddAgent },
    root,
    realCli,
    realCli,
    oddAgent,
    marker,
  );

  const auditEvents = readFileSync(join(root, `${marker}-audit.jsonl`), 'utf8')
    .split('\n')
    .filter((line) => line.trim().length > 0)
    .map((line) => fieldsOf(DiagnosticJournalFrameSchema.parse(JSON.parse(line)).event));

  expect(
    auditEvents.some(
      (event) =>
        event.kind === 'connect' &&
        event.nodeId === 'caller' &&
        event.version === RELEASE_VERSION,
    ),
  ).toBe(true);
  expect(
    auditEvents.some(
      (event) =>
        event.kind === 'connect-refused' &&
        event.nodeId === 'executor' &&
        event.detail ===
          formatProtocolMismatchDetail(ODD_VERSION, undefined, RELEASE_VERSION),
    ),
  ).toBe(true);
  expect(
    auditEvents.some((event) => event.kind === 'connect' && event.nodeId === 'executor'),
  ).toBe(false);
});

test('fails with no-attempt diagnostic when synthetic agent never dials the broker', async () => {
  const silentAgent = writeProbeAgent({
    name: 'silent-agent.ts',
    cliVersion: ODD_VERSION,
    mode: { kind: 'silent' },
  });

  const message = await failureMessage(() =>
    refusedPair(
      { candidate: realCli, rollback: silentAgent },
      root,
      realCli,
      realCli,
      silentAgent,
      'neg-silent',
      { observationWindowMs: NEGATIVE_OBSERVATION_MS },
    ),
  );

  expect(message).toMatch(/no connection attempt reached the broker/i);
  expect(message).not.toMatch(/network\/transport failure/i);
  expect(message).not.toMatch(/non-version refusal/i);
});

test('fails with distinct network/transport diagnostic when executor hits an unreachable port', async () => {
  const unreachablePort = freePort();
  const networkFailAgent = writeProbeAgent({
    name: 'network-fail-agent.ts',
    cliVersion: ODD_VERSION,
    mode: {
      kind: 'dial',
      handshakeVersion: ODD_VERSION,
      overrideUrl: `http://127.0.0.1:${unreachablePort}`,
    },
  });

  const message = await failureMessage(() =>
    refusedPair(
      { candidate: realCli, rollback: networkFailAgent },
      root,
      realCli,
      realCli,
      networkFailAgent,
      'neg-network',
      { observationWindowMs: NEGATIVE_OBSERVATION_MS },
    ),
  );

  expect(message).toMatch(
    /ordinary network\/transport failure rather than protocol version refusal \([^)]+\)/i,
  );
  expect(message).not.toMatch(/no connection attempt reached the broker/i);
  expect(message).not.toMatch(/non-version refusal/i);
});

test('fails with distinct non-version refusal diagnostic when broker refuses a bad token', async () => {
  const badTokenAgent = writeProbeAgent({
    name: 'bad-token-agent.ts',
    cliVersion: ODD_VERSION,
    mode: {
      kind: 'dial',
      handshakeVersion: ODD_VERSION,
      overrideToken: '0'.repeat(64),
    },
  });

  const message = await failureMessage(() =>
    refusedPair(
      { candidate: realCli, rollback: badTokenAgent },
      root,
      realCli,
      realCli,
      badTokenAgent,
      'neg-auth',
      { observationWindowMs: NEGATIVE_OBSERVATION_MS },
    ),
  );

  expect(message).toMatch(/non-version refusal/i);
  expect(message).toMatch(/bad token/i);
  expect(message).not.toMatch(/no connection attempt reached the broker/i);
  expect(message).not.toMatch(/network\/transport failure/i);
});

test('fails upfront when broker and executor binaries report the same version', async () => {
  const duplicateCli = writeRealCliLauncher('duplicate-cli.ts');

  const message = await failureMessage(() =>
    refusedPair(
      { candidate: realCli, rollback: duplicateCli },
      root,
      realCli,
      realCli,
      duplicateCli,
      'neg-same-ver',
    ),
  );

  expect(message).toMatch(/identical versions/i);
  expect(message).toContain(RELEASE_VERSION);
});

test('fails immediately when an odd binary is actually admitted by the broker', async () => {
  const admittedAgent = writeProbeAgent({
    name: 'admitted-agent.ts',
    cliVersion: ODD_VERSION,
    mode: {
      kind: 'dial',
      handshakeVersion: RELEASE_VERSION,
      protocolVersion: WIRE_PROTOCOL_VERSION,
    },
  });

  const message = await failureMessage(() =>
    refusedPair(
      { candidate: realCli, rollback: admittedAgent },
      root,
      realCli,
      realCli,
      admittedAgent,
      'neg-admitted',
    ),
  );

  expect(message).toMatch(/was admitted/i);
});

test('compatiblePair passes in both rolling directions: lagging peer (behind!=null) and ahead peer (behind===null)', async () => {
  const laggingPeer = writeProbeAgent({
    name: 'rolling-peer-agent.ts',
    cliVersion: ODD_VERSION,
    mode: {
      kind: 'dial',
      handshakeVersion: ODD_VERSION,
      protocolVersion: WIRE_PROTOCOL_VERSION,
      answerEcho: true,
    },
  });
  await compatiblePair(
    { candidate: realCli, rollback: laggingPeer },
    root,
    realCli,
    laggingPeer,
    'pos-rolling-lagging',
  );

  // Reverse direction: a newer peer running ahead of the broker connects, reports `behind: null`,
  // receives `broker:welcome`, and executes end-to-end RPC.
  const aheadPeer = writeProbeAgent({
    name: 'rolling-ahead-agent.ts',
    cliVersion: AHEAD_VERSION,
    mode: {
      kind: 'dial',
      handshakeVersion: AHEAD_VERSION,
      protocolVersion: WIRE_PROTOCOL_VERSION,
      answerEcho: true,
    },
  });
  await compatiblePair(
    { candidate: aheadPeer, rollback: realCli },
    root,
    realCli,
    aheadPeer,
    'pos-rolling-ahead',
  );
});

test('compatiblePair fails when mixed-release peer brings an incompatible protocol version', async () => {
  const incompatiblePeer = writeProbeAgent({
    name: 'incompatible-rolling-peer.ts',
    cliVersion: ODD_VERSION,
    mode: {
      kind: 'dial',
      handshakeVersion: ODD_VERSION,
      protocolVersion: WIRE_PROTOCOL_VERSION + 1,
    },
  });

  const message = await failureMessage(() =>
    compatiblePair(
      { candidate: realCli, rollback: incompatiblePeer },
      root,
      realCli,
      incompatiblePeer,
      'neg-rolling-incompatible',
      { observationWindowMs: NEGATIVE_OBSERVATION_MS },
    ),
  );

  expect(message).toMatch(/did not connect within/i);
});
