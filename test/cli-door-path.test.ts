/**
 * Door socket path validation and resolution stay consistent across `NodeConfigSchema`,
 * `@stitchwire/client`, `config validate node`, `status`, and `doctor`.
 *
 * Missing `node.json` falls back to the default `agent.sock`; corrupt, unreadable, or
 * schema-invalid `node.json` fails loudly without contacting the default socket.
 */

import { describe, expect, spyOn, test } from 'bun:test';
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { createServer } from 'node:http';
import { join } from 'node:path';
import {
  createWireClient,
  defaultWireSocketPath,
  WireClientError,
} from '../packages/client/src/index.ts';
import { DoctorReportSchema } from '../packages/runtime/src/cli/doctor-report.ts';
import { agentSocketPath, localClient } from '../packages/runtime/src/cli/door.ts';
import * as configIo from '../packages/runtime/src/config/io.ts';
import { NodeConfigSchema } from '../packages/runtime/src/config/node.ts';
import * as configPaths from '../packages/runtime/src/config/paths.ts';
import { status as healthyStatus, SPAWN_GUARD_MS } from './doctor-fixture.ts';

const CLI = join(import.meta.dir, '..', 'packages', 'runtime', 'src', 'cli', 'main.ts');
const SYNTHETIC_TOKEN = 't'.repeat(32);

interface CliRun {
  code: number;
  stdout: string;
  stderr: string;
}

interface DoorListener {
  socketPath: string;
  requests: () => number;
  close: () => Promise<void>;
}

function validNodeInput(agentSocket: string) {
  return {
    nodeId: 'reader',
    agentSocket,
    brokers: [{ id: 'primary', url: 'https://example.invalid', token: SYNTHETIC_TOKEN }],
  };
}

/** Starts a live Unix door HTTP server at an explicit path and counts incoming requests. */
async function startDoorAt(
  socketPath: string,
  nodeId: string,
  expectedConfigPath: string,
): Promise<DoorListener> {
  let count = 0;
  const payload = healthyStatus();
  payload.nodeId = nodeId;
  payload.config = { path: expectedConfigPath, mode: '600' };
  const server = createServer((_request, response) => {
    count += 1;
    response.setHeader('content-type', 'application/json');
    response.end(JSON.stringify(payload));
  });
  await new Promise<void>((resolve, reject) => {
    server.once('error', reject);
    server.listen(socketPath, resolve);
  });
  return {
    socketPath,
    requests: () => count,
    close: async () => {
      server.closeAllConnections();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    },
  };
}

/** Runs the CLI binary with an isolated config/state layout and a bounded hang guard. */
async function runCli(
  args: string[],
  layout: { configDir: string; stateDir: string; agentSocket?: string },
): Promise<CliRun> {
  const env: Record<string, string | undefined> = {
    PATH: process.env.PATH,
    HOME: process.env.HOME,
    STITCHWIRE_CONFIG_DIR: layout.configDir,
    STITCHWIRE_STATE_DIR: layout.stateDir,
  };
  if (layout.agentSocket !== undefined) env.STITCHWIRE_AGENT_SOCKET = layout.agentSocket;

  const proc = Bun.spawn([process.execPath, CLI, ...args], {
    env,
    stdout: 'pipe',
    stderr: 'pipe',
    stdin: 'ignore',
  });
  let hung = false;
  // Ceiling only so a stalled CLI invocation fails loudly rather than hanging the suite.
  const timer = setTimeout(() => {
    hung = true;
    proc.kill('SIGKILL');
  }, SPAWN_GUARD_MS);
  try {
    const [code, stdout, stderr] = await Promise.all([
      proc.exited,
      new Response(proc.stdout).text(),
      new Response(proc.stderr).text(),
    ]);
    if (hung)
      throw new Error(
        `cli ${args.join(' ')} exceeded its ${SPAWN_GUARD_MS / 1000}s spawn guard`,
      );
    return { code, stdout, stderr };
  } finally {
    clearTimeout(timer);
  }
}

function makeLayout() {
  const root = mkdtempSync('/tmp/wire-door-path-');
  const configDir = join(root, 'config');
  const stateDir = join(root, 'state');
  mkdirSync(configDir);
  mkdirSync(stateDir);
  return {
    root,
    configDir,
    stateDir,
    nodeConfig: join(configDir, 'node.json'),
    defaultSocket: join(stateDir, 'agent.sock'),
    cleanup: () => rmSync(root, { recursive: true, force: true }),
  };
}

function withAgentSocketEnv(value: string | undefined, run: () => void): void;
function withAgentSocketEnv<T>(
  value: string | undefined,
  run: () => Promise<T>,
): Promise<T>;
function withAgentSocketEnv(value: string | undefined, run: () => unknown): unknown {
  const hadKey = Object.hasOwn(process.env, 'STITCHWIRE_AGENT_SOCKET');
  const saved = process.env.STITCHWIRE_AGENT_SOCKET;
  const restore = () => {
    if (!hadKey) delete process.env.STITCHWIRE_AGENT_SOCKET;
    else process.env.STITCHWIRE_AGENT_SOCKET = saved;
  };
  if (value === undefined) delete process.env.STITCHWIRE_AGENT_SOCKET;
  else process.env.STITCHWIRE_AGENT_SOCKET = value;
  try {
    const result = run();
    if (result instanceof Promise) {
      return result.finally(restore);
    }
    restore();
    return result;
  } catch (error) {
    restore();
    throw error;
  }
}

describe('canonical Unix socket path validation agrees across config, SDK and CLI', () => {
  test('valid absolute path succeeds across schema, SDK, config validate node, and CLI status', async () => {
    const layout = makeLayout();
    const customSocket = join(layout.root, 'custom.sock');
    const door = await startDoorAt(customSocket, 'custom-node', layout.nodeConfig);
    try {
      const config = validNodeInput(customSocket);
      expect(NodeConfigSchema.safeParse(config).success).toBe(true);

      using sdk = createWireClient({ socketPath: customSocket });
      expect((await sdk.status()).nodeId).toBe('custom-node');
      expect(door.requests()).toBe(1);

      writeFileSync(layout.nodeConfig, JSON.stringify(config));
      const validated = await runCli(
        ['config', 'validate', 'node', layout.nodeConfig],
        layout,
      );
      expect(validated.code).toBe(0);
      expect(validated.stdout).toContain('valid node config');

      const status = await runCli(['status', '--json'], layout);
      expect(status.code).toBe(0);
      expect(JSON.parse(status.stdout).nodeId).toBe('custom-node');
      expect(door.requests()).toBe(2);
    } finally {
      await door.close();
      layout.cleanup();
    }
  });

  test('relative path and NUL byte are rejected identically across schema, SDK, config validate, and CLI', async () => {
    const layout = makeLayout();
    const fallbackDoor = await startDoorAt(
      layout.defaultSocket,
      'fallback-node',
      layout.nodeConfig,
    );
    try {
      const cases = [
        { name: 'relative path', socketPath: 'demo.sock', jsonLiteral: '"demo.sock"' },
        {
          name: 'NUL byte',
          socketPath: '/tmp/bad\0.sock',
          jsonLiteral: '"/tmp/bad\\u0000.sock"',
        },
      ];

      for (const item of cases) {
        const parsed = NodeConfigSchema.safeParse(validNodeInput(item.socketPath));
        expect(parsed.success).toBe(false);
        if (!parsed.success) {
          expect(parsed.error.issues[0]?.path).toEqual(['agentSocket']);
        }

        expect(() => createWireClient({ socketPath: item.socketPath })).toThrow(
          WireClientError,
        );
        try {
          createWireClient({ socketPath: item.socketPath });
        } catch (error) {
          expect(error).toMatchObject({ code: 'invalid-request', delivery: 'not-sent' });
        }

        const rawJson = `{"nodeId":"reader","agentSocket":${item.jsonLiteral},"brokers":[{"id":"primary","url":"https://example.invalid","token":"${SYNTHETIC_TOKEN}"}]}`;
        writeFileSync(layout.nodeConfig, rawJson);

        const validated = await runCli(
          ['config', 'validate', 'node', layout.nodeConfig],
          layout,
        );
        expect(validated.code).toBe(1);
        expect(validated.stderr).toContain('agentSocket');

        const status = await runCli(['status', '--json'], layout);
        expect(status.code).toBe(1);
        expect(status.stdout).toBe('');
        expect(status.stderr).toContain('invalid config at');
        expect(status.stderr).toContain('agentSocket');
        expect(status.stderr).not.toContain('no agent socket at');
      }

      expect(fallbackDoor.requests()).toBe(0);
    } finally {
      await fallbackDoor.close();
      layout.cleanup();
    }
  });

  test('control characters, traversal, trailing slash, and >103-byte socket paths are rejected uniformly', () => {
    const invalidPaths = [
      '/tmp/bad\n.sock',
      '/tmp/dir/../agent.sock',
      '/tmp//agent.sock',
      '/tmp/socket/',
      `/${'a'.repeat(104)}`,
    ];
    for (const bad of invalidPaths) {
      expect(NodeConfigSchema.safeParse(validNodeInput(bad)).success).toBe(false);
      expect(() => createWireClient({ socketPath: bad })).toThrow(WireClientError);
      expect(() => withAgentSocketEnv(bad, () => agentSocketPath())).toThrow(
        /STITCHWIRE_AGENT_SOCKET/,
      );
    }
  });
});

describe('door path precedence, missing config fallback, and corrupt config failures', () => {
  test('explicit STITCHWIRE_AGENT_SOCKET reaches the override socket and rejects invalid overrides', async () => {
    const layout = makeLayout();
    const overrideSocket = join(layout.root, 'override.sock');
    const overrideDoor = await startDoorAt(
      overrideSocket,
      'override-node',
      layout.nodeConfig,
    );
    const defaultDoor = await startDoorAt(
      layout.defaultSocket,
      'default-node',
      layout.nodeConfig,
    );
    try {
      // Explicit override wins even when default node.json is absent or corrupt.
      writeFileSync(layout.nodeConfig, '{corrupt-unused-when-override-set');
      const ok = await runCli(['status', '--json'], {
        ...layout,
        agentSocket: overrideSocket,
      });
      expect(ok.code).toBe(0);
      expect(JSON.parse(ok.stdout).nodeId).toBe('override-node');
      expect(overrideDoor.requests()).toBe(1);
      expect(defaultDoor.requests()).toBe(0);

      for (const badOverride of [
        'demo.sock',
        '/tmp/a/../b.sock',
        '/tmp/dir/',
        `/${'x'.repeat(104)}`,
      ]) {
        const status = await runCli(['status', '--json'], {
          ...layout,
          agentSocket: badOverride,
        });
        expect(status.code).toBe(1);
        expect(status.stdout).toBe('');
        expect(status.stderr).toContain('STITCHWIRE_AGENT_SOCKET');

        const doctor = await runCli(['doctor', '--json'], {
          ...layout,
          agentSocket: badOverride,
        });
        expect(doctor.code).toBe(3);
        const report = DoctorReportSchema.parse(JSON.parse(doctor.stdout));
        expect(report.verdict).toBe('unknown');
        expect(report.checks.some((check) => check.code === 'diagnostic.input')).toBe(
          true,
        );
      }

      // NUL cannot travel through OS execve environment variables; verify in-process refusal.
      expect(() =>
        withAgentSocketEnv('/tmp/bad\0.sock', () => agentSocketPath()),
      ).toThrow(RangeError);
      expect(() =>
        withAgentSocketEnv('/tmp/bad\0.sock', () => defaultWireSocketPath()),
      ).toThrow(RangeError);
      expect(defaultDoor.requests()).toBe(0);
    } finally {
      await overrideDoor.close();
      await defaultDoor.close();
      layout.cleanup();
    }
  });

  test('missing default node.json falls back to default agent.sock cleanly', async () => {
    const layout = makeLayout();
    let defaultDoor: DoorListener | undefined;
    try {
      const missingSocket = await runCli(['status', '--json'], layout);
      expect(missingSocket.code).toBe(1);
      expect(missingSocket.stderr).toContain(
        `no agent socket at ${layout.defaultSocket}`,
      );

      defaultDoor = await startDoorAt(
        layout.defaultSocket,
        'default-fallback-node',
        layout.nodeConfig,
      );
      expect(configIo.loadNodeConfigIfPresent(layout.nodeConfig)).toBeNull();

      const status = await runCli(['status', '--json'], layout);
      expect(status.code).toBe(0);
      expect(JSON.parse(status.stdout).nodeId).toBe('default-fallback-node');
      expect(defaultDoor.requests()).toBe(1);

      const doctor = await runCli(['doctor', '--json'], layout);
      expect(doctor.code).toBe(0);
      expect(DoctorReportSchema.parse(JSON.parse(doctor.stdout)).verdict).toBe('ok');
      expect(defaultDoor.requests()).toBe(2);
    } finally {
      await defaultDoor?.close();
      layout.cleanup();
    }
  });

  test('corrupt, unreadable, or schema-invalid default node.json fails loudly with zero requests to live default agent.sock', async () => {
    const layout = makeLayout();
    const defaultDoor = await startDoorAt(
      layout.defaultSocket,
      'should-never-be-called',
      layout.nodeConfig,
    );
    const brokenSecret = 'synthetic-broken-secret-7319';
    const schemaPassword = 'synthetic-url-password-8421';
    const schemaToken = 'synthetic-token-secret-9532-abcdef';
    try {
      const cases: Array<{
        name: string;
        prepare: () => void;
        statusExpect: string;
        doctorDetailExpect?: string;
      }> = [
        {
          name: 'broken JSON',
          prepare: () =>
            writeFileSync(layout.nodeConfig, `{"token":"${brokenSecret}", broken`),
          statusExpect: 'not valid UTF-8 JSON',
        },
        {
          name: 'invalid UTF-8 bytes',
          prepare: () =>
            writeFileSync(
              layout.nodeConfig,
              Buffer.concat([
                Buffer.from('{"nodeId":"'),
                Buffer.from([0xff]),
                Buffer.from('"}'),
              ]),
            ),
          statusExpect: 'not valid UTF-8 JSON',
        },
        {
          name: 'JSON null',
          prepare: () => writeFileSync(layout.nodeConfig, 'null'),
          statusExpect: 'invalid config at',
          doctorDetailExpect: '(root)',
        },
        {
          name: 'invalid agentSocket schema',
          prepare: () =>
            writeFileSync(
              layout.nodeConfig,
              JSON.stringify({
                nodeId: 'reader',
                agentSocket: 'demo.sock',
                brokers: [
                  { id: 'primary', url: 'https://example.invalid', token: schemaToken },
                ],
              }),
            ),
          statusExpect: 'invalid config at',
          doctorDetailExpect: 'agentSocket',
        },
        {
          name: 'invalid broker credential URL schema',
          prepare: () =>
            writeFileSync(
              layout.nodeConfig,
              JSON.stringify({
                nodeId: 'reader',
                agentSocket: layout.defaultSocket,
                brokers: [
                  {
                    id: 'primary',
                    url: `https://user:${schemaPassword}@example.invalid`,
                    token: schemaToken,
                  },
                ],
              }),
            ),
          statusExpect: 'invalid config at',
          doctorDetailExpect: 'brokers.0.url',
        },
        {
          name: 'unreadable non-file node.json path',
          prepare: () => {
            rmSync(layout.nodeConfig, { recursive: true, force: true });
            mkdirSync(layout.nodeConfig);
          },
          statusExpect: 'not valid UTF-8 JSON',
        },
      ];

      for (const item of cases) {
        rmSync(layout.nodeConfig, { recursive: true, force: true });
        item.prepare();

        expect(() => configIo.loadNodeConfigIfPresent(layout.nodeConfig)).toThrow(
          item.statusExpect,
        );

        // Each command only reads the prepared file, so one case costs one spawn, not three in a row.
        const doctorRuns = [
          ['doctor', '--json'],
          ['doctor', '--lane', 'primary', '--json'],
        ];
        const [status, ...doctors] = await Promise.all([
          runCli(['status', '--json'], layout),
          ...doctorRuns.map((args) => runCli(args, layout)),
        ]);
        expect({ case: item.name, code: status.code }).toEqual({
          case: item.name,
          code: 1,
        });
        expect(status.stdout).toBe('');
        expect(status.stderr).toContain(item.statusExpect);
        expect(status.stderr).not.toContain('no agent socket at');

        for (const [index, doctor] of doctors.entries()) {
          const doctorArgs = doctorRuns[index];
          expect({ case: item.name, args: doctorArgs, code: doctor.code }).toEqual({
            case: item.name,
            args: doctorArgs,
            code: 3,
          });
          const report = DoctorReportSchema.parse(JSON.parse(doctor.stdout));
          expect(report.verdict).toBe('unknown');
          const inputCheck = report.checks.find(
            (check) => check.code === 'diagnostic.input',
          );
          expect(inputCheck?.level).toBe('unknown');
          if (item.doctorDetailExpect !== undefined) {
            expect(inputCheck?.detail).toContain(item.doctorDetailExpect);
          }
          // Raw config bytes and credentials never leak into doctor output.
          for (const secret of [brokenSecret, schemaPassword, schemaToken]) {
            expect(doctor.stdout).not.toContain(secret);
            expect(doctor.stderr).not.toContain(secret);
          }
        }
      }

      expect(defaultDoor.requests()).toBe(0);
    } finally {
      await defaultDoor.close();
      layout.cleanup();
    }
  });
});

describe('localClient resolves the door path once and uses that exact path', () => {
  test('override path is resolved once and reused for existence check and client creation', async () => {
    const layout = makeLayout();
    const doorA = await startDoorAt(
      join(layout.root, 'a.sock'),
      'node-a',
      layout.nodeConfig,
    );
    const doorB = await startDoorAt(
      join(layout.root, 'b.sock'),
      'node-b',
      layout.nodeConfig,
    );
    const spy = spyOn(configPaths, 'agentSocketOverride')
      .mockReturnValueOnce(doorA.socketPath)
      .mockReturnValueOnce(doorB.socketPath);
    try {
      using wire = localClient();
      const observed = await wire.status();
      expect(spy).toHaveBeenCalledTimes(1);
      expect(observed.nodeId).toBe('node-a');
      expect(doorA.requests()).toBe(1);
      expect(doorB.requests()).toBe(0);
    } finally {
      spy.mockRestore();
      await doorA.close();
      await doorB.close();
      layout.cleanup();
    }
  });

  test('config path is resolved once and reused for existence check and client creation', async () => {
    const layout = makeLayout();
    const doorA = await startDoorAt(
      join(layout.root, 'cfg-a.sock'),
      'cfg-node-a',
      layout.nodeConfig,
    );
    const doorB = await startDoorAt(
      join(layout.root, 'cfg-b.sock'),
      'cfg-node-b',
      layout.nodeConfig,
    );
    const configA = NodeConfigSchema.parse(validNodeInput(doorA.socketPath));
    const configB = NodeConfigSchema.parse(validNodeInput(doorB.socketPath));
    const spy = spyOn(configIo, 'loadNodeConfigIfPresent')
      .mockReturnValueOnce(configA)
      .mockReturnValueOnce(configB);
    try {
      await withAgentSocketEnv(undefined, async () => {
        using wire = localClient();
        const observed = await wire.status();
        expect(spy).toHaveBeenCalledTimes(1);
        expect(observed.nodeId).toBe('cfg-node-a');
        expect(doorA.requests()).toBe(1);
        expect(doorB.requests()).toBe(0);
      });
    } finally {
      spy.mockRestore();
      await doorA.close();
      await doorB.close();
      layout.cleanup();
    }
  });
});
