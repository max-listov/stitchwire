import { afterAll, beforeAll, describe, expect, test } from 'bun:test';
import {
  existsSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  realpathSync,
  rmSync,
  writeFileSync,
} from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { createRealtimeClient } from 'stitchkit';
import { inspectResponsibleProcess } from 'stitchkit/service-host/macos';
import { createTestMac } from 'stitchkit/testing/macos';
import { WIRE_PROTOCOL_VERSION } from '../packages/contracts/src/protocol/protocol-version.ts';
import { wireContract } from '../packages/contracts/src/realtime-contract.ts';
import { startBroker } from '../packages/runtime/src/broker/runtime.ts';
import { NodeConfigSchema } from '../packages/runtime/src/config/node.ts';
import { startAgent } from '../packages/runtime/src/node/agent-application.ts';
import { RELEASE_VERSION } from '../packages/runtime/src/release-version.ts';
import { loadLanePeer } from '../packages/runtime/src/transport/lane-peer.ts';
import { buildProgram, thisSystem } from '../scripts/release/program.ts';
import {
  brokerConfig,
  brokerHealth,
  freePort,
  PROCESS_START_CEILING_MS,
  until,
  untilGone,
} from './support.ts';

const TOKENS = {
  caller: 'caller-program-token'.padEnd(40, 'x'),
  worker: 'worker-program-token'.padEnd(40, 'x'),
};

/**
 * The compiled agent as the service runs it, under the names of its processes, reached through a
 * broker. Only launchd and the app around it are missing: the rights a command inherits are those of
 * whoever is responsible for the agent, here the process of this test.
 */
describe.if(process.platform === 'darwin')('the program of the macOS service', () => {
  let work = '';
  let program = '';
  beforeAll(async () => {
    work = mkdtempSync(join(tmpdir(), 'stitchwire-program-'));
    program = join(work, 'stitchwire');
    const { runner } = createTestMac();
    await buildProgram({
      ...{ system: thisSystem(), outputPath: program, release: false, runner },
    });
  }, 60_000);
  afterAll(() => rmSync(work, { recursive: true, force: true }));

  const run = (argv: string[], env: Record<string, string> = {}) => {
    const { exitCode, stdout, stderr } = Bun.spawnSync(argv, { env });
    return { exitCode, stdout: stdout.toString(), stderr: stderr.toString() };
  };

  test('it is the whole command line, and installs a service only from its own place', () => {
    const home = { HOME: work, PATH: '/usr/bin:/bin' };
    expect(run([program, '--version'], home)).toMatchObject({
      ...{ exitCode: 0, stdout: `${RELEASE_VERSION}\n` },
    });
    expect(run([program, 'toString'], home)).toMatchObject({
      exitCode: 1,
      stderr: expect.stringContaining("unknown command 'toString'"),
    });
    expect(run([program, 'status', '--brief', '--json'], home)).toMatchObject({
      exitCode: 0,
      stdout: expect.stringContaining('"daemonState":"unconfigured"'),
    });
    expect(run([program, 'service', 'install'], home)).toMatchObject({
      exitCode: 1,
      stderr: expect.stringContaining('a service runs the installed program'),
    });
    // An installer settles a command that is a script around the program too: there is no service here.
    expect(run([program, 'service', 'settle'], home)).toMatchObject({ exitCode: 0 });
  });

  test('its commands answer for themselves to macOS and get exactly the environment of their profile', async () => {
    const root = join(work, 'node');
    mkdirSync(join(root, 'state'), { recursive: true });
    const port = freePort();
    const url = `http://127.0.0.1:${port}`;
    const commands = [
      'say',
      'wait',
      'bun-script',
      'absent',
      'path',
      'signals',
      'preload',
    ];
    const broker = await startBroker(
      brokerConfig(TOKENS, {
        port,
        capabilities: { caller: [{ operation: 'peer', targets: ['worker'] }] },
        commandGrants: commands.map((command) => ({
          ...{ caller: 'caller', targets: ['worker'], command },
        })),
      }),
    );
    const nodeOf = (nodeId: 'caller' | 'worker') => ({
      nodeId,
      brokers: [{ id: 'primary', url, token: TOKENS[nodeId] }],
      agentSocket: join(root, `${nodeId}.sock`),
    });
    const shebang = join(root, 'script');
    writeFileSync(shebang, '#!/usr/bin/env bun\nconsole.log(process.execPath)\n', {
      mode: 0o755,
    });
    const say =
      'read line; env; echo "line=$line"; echo "given=$1"; echo oops >&2; exit 7';
    // It would run in the process between, which still has the rights of the service.
    const preload = join(root, 'preload.js');
    const preloaded = join(root, 'preloaded');
    writeFileSync(
      preload,
      `require('node:fs').writeFileSync(${JSON.stringify(preloaded)}, '')`,
    );
    const config = join(root, 'node.json');
    writeFileSync(
      config,
      JSON.stringify({
        ...nodeOf('worker'),
        allow: {
          say: {
            ...{
              bin: '/bin/sh',
              argv: ['-c', say, 'sh'],
              stdin: { mode: 'text', maxBytes: 100 },
            },
            callerArgs: { mode: 'append', maxCount: 1, maxBytes: 100 },
            env: { set: { PATH: '/usr/bin:/bin', BUN_BE_BUN: '1', NAME: 'ы "б"' } },
          },
          wait: {
            bin: '/bin/sh',
            argv: ['-c', 'echo $$ > pid; exec /bin/sleep 60'],
            cwd: root,
            timeoutMs: 60_000,
          },
          'bun-script': { bin: shebang, env: { set: { PATH: '/usr/bin:/bin' } } },
          absent: { bin: '/nonexistent/command' },
          signals: { bin: '/bin/sh', argv: ['-c', 'kill -PIPE $$; echo ignored'] },
          preload: {
            bin: '/usr/bin/printenv',
            argv: ['BUN_OPTIONS'],
            env: { set: { BUN_OPTIONS: `--preload ${preload}` } },
          },
          path: { bin: '/usr/bin/printenv', argv: ['PATH'], env: { inherit: ['PATH'] } },
        },
      }),
    );
    // It takes no variable to tell the agent that it is the service: a launchd job can leave one out.
    const worker = Bun.spawn([program, 'agent', '--config', config], {
      env: {
        ...{
          HOME: root,
          STITCHWIRE_STATE_DIR: join(root, 'state'),
          PATH: '/usr/bin:/bin',
        },
        ...{ STITCHWIRE_BUN: process.execPath },
      },
      stdout: 'ignore',
      stderr: 'inherit',
    });
    const caller = await startAgent(NodeConfigSchema.parse(nodeOf('caller')));
    const call = (argv: string[], stdin: string | null = null, signal?: AbortSignal) =>
      caller.call({ to: 'worker', argv, stdin, timeoutMs: 30_000 }, signal);
    try {
      const online = async () => (await call(['say'], '\n')).failure === 'none';
      expect(await until(online, PROCESS_START_CEILING_MS)).toBe(true);

      const said = await call(['say', 'a "б"'], 'words\n');
      expect(said).toMatchObject({ failure: 'none', code: 7, stderr: 'oops\n' });
      const lines = said.stdout.split('\n');
      expect(lines).toContain('line=words');
      expect(lines).toContain('given=a "б"');
      // `sh` adds these three itself.
      const own = (line: string) => !/^(PWD|SHLVL|_)=/.test(line);
      expect(lines.slice(0, lines.indexOf('line=words')).filter(own).sort()).toEqual([
        'BUN_BE_BUN=1',
        'NAME=ы "б"',
        `PATH=${dirname(process.execPath)}:/usr/bin:/bin`,
        'STITCHWIRE_CALLER=caller',
      ]);
      // A script whose first line names Bun finds the one the service was installed with.
      expect((await call(['bun-script'])).stdout.trim()).toBe(
        realpathSync(process.execPath),
      );
      // An inherited PATH is the one the agent was started with, behind the directory of that Bun.
      expect((await call(['path'])).stdout.trim()).toBe(
        `${dirname(process.execPath)}:/usr/bin:/bin`,
      );
      // Bun ignores this signal; a command that kept that would write into a closed pipe for ever.
      expect(await call(['signals'])).toMatchObject({ code: 141, stdout: '' });
      expect((await call(['preload'])).stdout).toBe(`--preload ${preload}\n`);
      expect(existsSync(preloaded)).toBe(false);
      expect(await call(['absent'])).toMatchObject({
        failure: 'exec',
        detail: expect.stringContaining('cannot start /nonexistent/command'),
      });

      const withdrawal = new AbortController();
      const waiting = call(['wait'], null, withdrawal.signal);
      const pidFile = join(root, 'pid');
      const pid = () => Number(existsSync(pidFile) ? readFileSync(pidFile, 'utf8') : 0);
      expect(await until(() => pid() > 0)).toBe(true);
      // Between the start of the shell and of `sleep` macOS has no answer about the process.
      const responsible = async (of: number) =>
        (await inspectResponsibleProcess({ pid: of })).responsiblePid;
      expect(await until(async () => (await responsible(pid())) !== null)).toBe(true);
      expect(await responsible(pid())).toBe(pid());
      // The agent itself still counts to whoever started it, as it does to its app under launchd.
      expect(await responsible(worker.pid)).not.toBe(worker.pid);
      withdrawal.abort();
      expect(await waiting).toMatchObject({ failure: 'cancelled' });
      expect(await untilGone(pid())).toBe(true);
    } finally {
      worker.kill();
      await caller.stop();
      await broker.stop();
    }
  }, 60_000);

  test('broker started from the compiled single-file program resolves node country without node_modules beside it', async () => {
    const geoDir = join(work, 'geo-broker');
    mkdirSync(geoDir, { recursive: true, mode: 0o700 });
    const port = freePort();
    const geoTokens = {
      pub: 'pub-program-token'.padEnd(40, 'p'),
      nat: 'nat-program-token'.padEnd(40, 'n'),
      never: 'never-program-token'.padEnd(40, 'v'),
    };
    const cfgPath = join(geoDir, 'broker.json');
    writeFileSync(
      cfgPath,
      JSON.stringify(
        brokerConfig(geoTokens, { port, auditPath: join(geoDir, 'audit.jsonl') }),
      ),
      { mode: 0o600 },
    );
    const brokerProc = Bun.spawn([program, 'broker', '--config', cfgPath], {
      cwd: geoDir,
      env: { HOME: geoDir, PATH: '/usr/bin:/bin' },
      stdout: 'ignore',
      stderr: 'inherit',
    });
    const peers: Array<{ disconnect(): void }> = [];
    const dial = async (nodeId: keyof typeof geoTokens, forwardedFor: string) => {
      const client = createRealtimeClient(wireContract, {
        url: `http://127.0.0.1:${port}`,
        peers: { client: loadLanePeer },
        auth: () => ({
          nodeId,
          token: geoTokens[nodeId],
          serves: true,
          version: RELEASE_VERSION,
          protocolVersion: WIRE_PROTOCOL_VERSION,
        }),
        extraHeaders: { 'x-forwarded-for': forwardedFor },
        withCredentials: false,
        transports: ['websocket'],
      });
      peers.push(client);
      client.connect();
      expect(await until(() => client.connected, PROCESS_START_CEILING_MS)).toBe(true);
    };
    try {
      expect(
        await until(async () => {
          try {
            return (await brokerHealth(port)).ok;
          } catch {
            return false;
          }
        }, PROCESS_START_CEILING_MS),
      ).toBe(true);

      await dial('pub', '193.99.144.80');
      await dial('nat', '192.168.1.42');

      expect(
        await until(async () => {
          const h = await brokerHealth(port);
          return (
            h.nodes.some((n) => n.nodeId === 'pub' && n.online) &&
            h.nodes.some((n) => n.nodeId === 'nat' && n.online)
          );
        }, PROCESS_START_CEILING_MS),
      ).toBe(true);

      const health = await brokerHealth(port);
      const byId = new Map(health.nodes.map((n) => [n.nodeId, n]));
      expect(byId.get('pub')?.country).toBe('DE');
      expect(byId.get('nat')?.country).toBeNull();
      expect(byId.get('never')?.country).toBeNull();
      const rawHealth = JSON.stringify(health);
      expect(rawHealth).not.toContain('193.99.144.80');
      expect(rawHealth).not.toContain('192.168.1.42');
    } finally {
      for (const p of peers) p.disconnect();
      brokerProc.kill('SIGTERM');
      await brokerProc.exited;
    }
  }, 60_000);
});
