import { afterAll, beforeAll, describe, expect, test } from 'bun:test';
import {
  chmodSync,
  existsSync,
  mkdirSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from 'node:fs';
import { mkdtemp } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { startCliStep } from 'stitchkit/cli';
import { z } from 'zod';
import { StatusResultSchema } from '../packages/local-client/src/contracts.ts';
import { startBroker } from '../packages/runtime/src/broker/runtime.ts';
import { BriefStatusSchema } from '../packages/runtime/src/cli/commands/status-brief.ts';
import {
  DESCRIBED_CLI_STEPS,
  describeCliStep,
} from '../packages/runtime/src/cli/steps.ts';
import { NodeConfigSchema } from '../packages/runtime/src/config/node.ts';
import { startAgent } from '../packages/runtime/src/node/agent-application.ts';
import type { AgentHandle } from '../packages/runtime/src/node/agent-contract.ts';
import { fleetSigner } from './signed-fleet.ts';
import {
  brokerConfig,
  freePort,
  HANG_CEILING_MS,
  until,
  waitConnected,
} from './support.ts';
import { temporaryFile } from './temporary.ts';

/**
 * End-to-end proof of `STITCHKIT_STEPS` reporting across StitchWire's real CLI entrypoint,
 * real broker, and two real agents: schema validation, English-only plain wording, byte-for-byte
 * output parity, privacy boundary, refusal vs failure codes, exclusions, and signal termination.
 */

const CLI = join(import.meta.dir, '..', 'packages', 'runtime', 'src', 'cli', 'main.ts');
const STEPS_MODULE = join(CLI, '..', 'steps.ts');
const CALLER_TOKEN = 'c'.repeat(40);
const WORKER_TOKEN = 'w'.repeat(40);
const GHOST_TOKEN = 'g'.repeat(40);
const callerSocket = temporaryFile('cli-steps-caller.sock');
const workerSocket = temporaryFile('cli-steps-worker.sock');

const StepRecordSchema = z
  .object({
    id: z.string(),
    at: z.string(),
    state: z.enum(['running', 'succeeded', 'refused', 'failed']),
    program: z.string().optional(),
    title: z.string().optional(),
    operation: z.string().optional(),
    name: z.unknown().optional(),
    reads: z.boolean().optional(),
    place: z.string().optional(),
    main: z.unknown().optional(),
    code: z.string().nullable().optional(),
    durationMs: z.number().optional(),
    pid: z.number().optional(),
    parent: z.number().optional(),
    result: z
      .object({
        kind: z.string(),
        total: z.number().optional(),
        items: z.array(z.record(z.string(), z.unknown())).optional(),
      })
      .optional(),
  })
  .strict();
type StepRecord = z.infer<typeof StepRecordSchema>;

let brokerPort = 0;
let broker: Awaited<ReturnType<typeof startBroker>>;
let callerAgent: AgentHandle;
let workerAgent: AgentHandle;
let workDir = '';

function readSteps(file: string): StepRecord[] {
  if (!existsSync(file)) return [];
  const raw = readFileSync(file, 'utf8').trim();
  if (raw === '') return [];
  return raw.split('\n').map((line) => StepRecordSchema.parse(JSON.parse(line)));
}

/**
 * The environment of a person's command. `bun test` sets `NODE_ENV=test`, under which no command writes
 * a step: a file that stays empty would then prove nothing.
 */
function commandEnv(): Record<string, string> {
  const env: Record<string, string> = {};
  for (const [k, v] of Object.entries(process.env)) {
    if (v !== undefined && k !== 'STITCHKIT_STEPS' && k !== 'NODE_ENV') env[k] = v;
  }
  return env;
}

async function runCli(
  args: string[],
  options: {
    stepsFile?: string;
    env?: Record<string, string | undefined>;
    stdin?: string;
  } = {},
): Promise<{ code: number; stdout: string; stderr: string }> {
  const env = commandEnv();
  env.STITCHWIRE_AGENT_SOCKET = callerSocket;
  if (options.stepsFile !== undefined) env.STITCHKIT_STEPS = options.stepsFile;
  for (const [k, v] of Object.entries(options.env ?? {})) {
    if (v === undefined) delete env[k];
    else env[k] = v;
  }
  const child = Bun.spawn(['bun', CLI, ...args], {
    env,
    stdin: options.stdin === undefined ? 'ignore' : new Response(options.stdin),
    stdout: 'pipe',
    stderr: 'pipe',
  });
  const [stdout, stderr, code] = await Promise.all([
    new Response(child.stdout).text(),
    new Response(child.stderr).text(),
    child.exited,
  ]);
  return { code, stdout, stderr };
}

beforeAll(async () => {
  workDir = await mkdtemp(join(tmpdir(), 'wire-cli-steps-'));
  brokerPort = freePort();
  broker = await startBroker(
    brokerConfig(
      { caller: CALLER_TOKEN, worker: WORKER_TOKEN, ghost: GHOST_TOKEN },
      {
        port: brokerPort,
        commandGrants: [
          { caller: 'caller', targets: ['worker', 'ghost'], command: 'echo' },
          { caller: 'caller', targets: ['worker'], command: 'args' },
          { caller: 'caller', targets: ['worker'], command: 'fail' },
          { caller: 'caller', targets: ['worker'], command: 'fail-noisy' },
          { caller: 'caller', targets: ['worker'], command: 'slow' },
        ],
      },
    ),
  );
  const url = `http://127.0.0.1:${brokerPort}`;
  callerAgent = await startAgent(
    NodeConfigSchema.parse({
      nodeId: 'caller',
      brokers: [{ id: 'primary', url, token: CALLER_TOKEN }],
      agentSocket: callerSocket,
      allow: { ping: { bin: '/bin/echo' } },
      streams: { log: { bin: '/bin/echo', maxBytes: 1024 } },
    }),
  );
  const noisyFailScript = join(workDir, 'fail-noisy.sh');
  writeFileSync(
    noisyFailScript,
    '#!/bin/sh\necho SECRET_FAIL_STDOUT\necho SECRET_FAIL_STDERR >&2\nexit 2\n',
  );
  chmodSync(noisyFailScript, 0o755);
  workerAgent = await startAgent(
    NodeConfigSchema.parse({
      nodeId: 'worker',
      brokers: [{ id: 'primary', url, token: WORKER_TOKEN }],
      agentSocket: workerSocket,
      serves: true,
      allow: {
        echo: {
          bin: '/bin/cat',
          callerArgs: { mode: 'append', maxCount: 4, maxBytes: 256 },
          stdin: { mode: 'text', maxBytes: 4096 },
        },
        args: {
          bin: '/bin/echo',
          callerArgs: { mode: 'append', maxCount: 4, maxBytes: 256 },
        },
        fail: { bin: '/usr/bin/false' },
        'fail-noisy': { bin: noisyFailScript },
        slow: {
          bin: '/bin/sleep',
          callerArgs: { mode: 'append', maxCount: 2, maxBytes: 64 },
        },
      },
    }),
  );
  await waitConnected(callerAgent, workerAgent);
  const ready = await until(async () => {
    const res = await runCli(['nodes', '--json']);
    if (res.code !== 0) return false;
    const parsed = StatusResultSchema.parse(JSON.parse(res.stdout));
    return parsed.nodes.some((n) => n.nodeId === 'worker' && n.online);
  }, HANG_CEILING_MS);
  if (!ready) throw new Error('worker node never appeared online in caller status');
});

afterAll(async () => {
  await callerAgent?.stop();
  await workerAgent?.stop();
  await broker?.stop();
  if (workDir !== '') rmSync(workDir, { recursive: true, force: true });
});

describe('shown declarations', () => {
  test('every declared shown validates against its Zod schemas and uses English plain strings only', () => {
    const cyrillic = /[\u0400-\u04FF]/;

    function assertPlainEnglish(value: unknown, path: string): void {
      if (typeof value === 'string') {
        expect(value, `${path} contains Cyrillic characters`).not.toMatch(cyrillic);
        return;
      }
      if (Array.isArray(value)) {
        for (const [index, entry] of value.entries()) {
          assertPlainEnglish(entry, `${path}[${index}]`);
        }
        return;
      }
      if (value !== null && typeof value === 'object') {
        for (const [key, nested] of Object.entries(value)) {
          if (key === 'name') {
            expect(
              typeof nested,
              `${path}.name must be a plain string, not a language map`,
            ).toBe('string');
          }
          if (key === 'words' && nested !== null && typeof nested === 'object') {
            for (const [wordKey, wordVal] of Object.entries(nested)) {
              expect(
                typeof wordVal,
                `${path}.words.${wordKey} must be a plain string, not a language map`,
              ).toBe('string');
            }
          }
          assertPlainEnglish(nested, `${path}.${key}`);
        }
      }
    }

    for (const [label, entry] of Object.entries(DESCRIBED_CLI_STEPS)) {
      assertPlainEnglish(entry.shown, label);
      const step = startCliStep({
        program: { name: 'stitchwire', title: 'StitchWire' },
        operation: label,
        shown: entry.shown,
        schemas: entry.schemas,
      });
      step.succeed();
    }

    // Negative control: a misspelled hole fails immediately when schemas are provided.
    expect(() =>
      startCliStep({
        program: { name: 'stitchwire', title: 'StitchWire' },
        operation: 'status',
        shown: { name: 'Node status', main: '{output.nonexistentField}' },
        schemas: DESCRIBED_CLI_STEPS.status.schemas,
      }),
    ).toThrow(/nonexistentField/);
  });
});

describe('described commands', () => {
  test('status writes two lines matching the full JSON answer without broker URLs or tokens', async () => {
    const stepsFile = join(workDir, 'status.jsonl');
    const withoutSteps = await runCli(['status', '--json']);
    const withSteps = await runCli(['status', '--json'], { stepsFile });

    expect(withSteps.code).toBe(0);
    expect(withSteps.code).toBe(withoutSteps.code);
    expect(withSteps.stderr).toBe(withoutSteps.stderr);

    const plainWithout = await runCli(['status']);
    const plainWith = await runCli(['status'], {
      stepsFile: join(workDir, 'status-plain.jsonl'),
    });
    const stripObservedAt = (text: string) =>
      text.replaceAll(
        /observedAt=\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z/g,
        'observedAt=<ts>',
      );
    expect(plainWith.code).toBe(plainWithout.code);
    expect(plainWith.stderr).toBe(plainWithout.stderr);
    expect(stripObservedAt(plainWith.stdout)).toBe(stripObservedAt(plainWithout.stdout));

    const status = StatusResultSchema.parse(JSON.parse(withSteps.stdout));
    const raw = readFileSync(stepsFile, 'utf8');
    const lines = readSteps(stepsFile);
    expect(lines).toHaveLength(2);
    const [running, finished] = lines;
    expect(running?.id).toBe(finished?.id);
    expect(running?.state).toBe('running');
    expect(running?.program).toBe('stitchwire');
    expect(running?.title).toBe('StitchWire');
    expect(running?.operation).toBe('status');
    expect(running?.name).toBe('Node status');
    expect(running?.reads).toBe(true);
    expect(finished?.state).toBe('succeeded');
    expect(finished?.code).toBeNull();
    expect(finished?.place).toBe(status.nodeId);
    expect(finished?.main).toBe('Connected');
    expect(finished?.result).toEqual({
      kind: 'numbers',
      items: [
        { name: 'Brokers', value: status.lanes.length },
        { name: 'Nodes', value: status.nodes.length },
        { name: 'Commands', value: status.allow.length },
        { name: 'Streams', value: status.streams.length },
      ],
    });
    expect(raw).not.toContain(`127.0.0.1:${brokerPort}`);
    expect(raw).not.toContain(CALLER_TOKEN);
    expect(raw).not.toMatch(/[\u0400-\u04FF]/);
  });

  test('status --brief writes two lines matching the brief JSON answer', async () => {
    const stepsFile = join(workDir, 'status-brief.jsonl');
    const isolatedConfig = join(workDir, 'brief-config');
    mkdirSync(isolatedConfig, { recursive: true });
    const env = {
      STITCHWIRE_CONFIG_DIR: isolatedConfig,
      STITCHWIRE_STATE_DIR: isolatedConfig,
    };

    const withoutSteps = await runCli(['status', '--brief', '--json'], { env });
    const withSteps = await runCli(['status', '--brief', '--json'], { stepsFile, env });

    expect(withSteps).toEqual(withoutSteps);
    expect(withSteps.code).toBe(0);

    const brief = BriefStatusSchema.parse(JSON.parse(withSteps.stdout));
    const lines = readSteps(stepsFile);
    expect(lines).toHaveLength(2);
    expect(lines[0]?.name).toBe('Brief node status');
    expect(lines[0]?.reads).toBe(true);
    expect(lines[1]?.state).toBe('succeeded');
    expect(lines[1]?.main).toBe('Unconfigured');
    expect(lines[1]?.result).toEqual({
      kind: 'numbers',
      items: [
        { name: 'Daemons', value: brief.daemons.length },
        { name: 'Brokers', value: brief.brokers.length },
      ],
    });
  });

  test('nodes writes two lines with list total and node statuses matching the JSON answer', async () => {
    const stepsFile = join(workDir, 'nodes.jsonl');
    const withoutSteps = await runCli(['nodes', '--json']);
    const withSteps = await runCli(['nodes', '--json'], { stepsFile });

    expect(withSteps.code).toBe(0);
    expect(withSteps.code).toBe(withoutSteps.code);
    expect(withSteps.stderr).toBe(withoutSteps.stderr);

    const plainNodesWithout = await runCli(['nodes']);
    const plainNodesWith = await runCli(['nodes'], {
      stepsFile: join(workDir, 'nodes-plain.jsonl'),
    });
    expect(plainNodesWith).toEqual(plainNodesWithout);

    const status = StatusResultSchema.parse(JSON.parse(withSteps.stdout));
    const lines = readSteps(stepsFile);
    expect(lines).toHaveLength(2);
    expect(lines[0]?.operation).toBe('nodes');
    expect(lines[0]?.name).toBe('Fleet nodes');
    expect(lines[0]?.reads).toBe(true);
    expect(lines[1]?.state).toBe('succeeded');
    expect(lines[1]?.place).toBe(status.nodeId);
    expect(lines[1]?.main).toBe(status.nodes.length);
    expect(lines[1]?.result?.kind).toBe('list');
    expect(lines[1]?.result?.total).toBe(status.nodes.length);
    expect(lines[1]?.result?.items?.map((i) => i.title)).toEqual(
      status.nodes.map((n) => n.nodeId),
    );
  });

  test('call writes program name as main, exit code once in result, and omits secrets and unsafe command tokens', async () => {
    const stepsFile = join(workDir, 'call.jsonl');
    const secretPayload = 'SECRET_PAYLOAD_NEVER_IN_STEP_987654';
    const secretArg = 'SECRET_ARG_TOKEN_112233';

    const withoutSteps = await runCli(['call', 'worker', '--', 'args', secretArg]);
    const withSteps = await runCli(['call', 'worker', '--', 'args', secretArg], {
      stepsFile,
    });

    expect(withSteps).toEqual(withoutSteps);
    expect(withSteps.code).toBe(0);
    expect(withSteps.stdout.trim()).toBe(secretArg);

    const raw = readFileSync(stepsFile, 'utf8');
    const lines = readSteps(stepsFile);
    expect(lines).toHaveLength(2);
    expect(lines[0]?.operation).toBe('call');
    expect(lines[0]?.name).toBe('Run remote command');
    expect(lines[0]?.place).toBe('worker');
    expect(lines[0]?.reads).toBeUndefined();
    expect(lines[1]?.state).toBe('succeeded');
    expect(lines[1]?.place).toBe('worker');
    expect(lines[1]?.main).toBe('args');
    expect(lines[1]?.result).toEqual({
      kind: 'numbers',
      items: [
        { name: 'Exit code', value: 0 },
        { name: 'Truncated', value: 'No' },
      ],
    });
    expect(raw).not.toContain(secretArg);
    expect(raw).not.toContain(`127.0.0.1:${brokerPort}`);

    // Stdin and stdout payloads also never enter the step file.
    const stdinStepsFile = join(workDir, 'call-stdin.jsonl');
    const stdinRes = await runCli(['call', 'worker', '--stdin', '--', 'echo'], {
      stepsFile: stdinStepsFile,
      stdin: secretPayload,
    });
    expect(stdinRes.code).toBe(0);
    expect(stdinRes.stdout).toBe(secretPayload);
    expect(readFileSync(stdinStepsFile, 'utf8')).not.toContain(secretPayload);

    // Path stripping and unsafe command tokens (`NAME=value`, whitespace, >64 chars).
    expect(
      describeCliStep(['call', 'worker', '--', '/usr/local/bin/check', '--secret']).input,
    ).toEqual({
      node: 'worker',
      command: 'check',
    });
    expect(
      describeCliStep(['call', 'worker', '--', 'API_KEY=secret-value']).input,
    ).toEqual({
      node: 'worker',
    });
    expect(describeCliStep(['call', 'worker', '--', 'echo secret']).input).toEqual({
      node: 'worker',
    });
    expect(describeCliStep(['call', 'worker', '--', 'a'.repeat(65)]).input).toEqual({
      node: 'worker',
    });
    expect(describeCliStep(['call', 'worker', '--', 'a'.repeat(64)]).input).toEqual({
      node: 'worker',
      command: 'a'.repeat(64),
    });

    // End-to-end negative control: `NAME=value` as the first token after `--` never lands in steps.
    const envAssignFile = join(workDir, 'call-env-assign.jsonl');
    const envAssignSecret = 'TOKEN_ENV=SUPER_SECRET_999';
    const envAssignRes = await runCli(['call', 'worker', '--', envAssignSecret], {
      stepsFile: envAssignFile,
    });
    expect(envAssignRes.code).toBe(1);
    const envAssignRaw = readFileSync(envAssignFile, 'utf8');
    expect(envAssignRaw).not.toContain('TOKEN_ENV');
    expect(envAssignRaw).not.toContain('SUPER_SECRET_999');
    expect(readSteps(envAssignFile)[1]?.state).toBe('refused');
    expect(readSteps(envAssignFile)[1]?.main).toBeUndefined();
  });

  test('service status writes two lines matching JSON output and excludes log paths', async () => {
    const stepsFile = join(workDir, 'service-status.jsonl');
    const emptyHome = join(workDir, 'empty-home');
    mkdirSync(emptyHome, { recursive: true });
    const env = { HOME: emptyHome };

    const withoutSteps = await runCli(['service', 'status', '--json'], { env });
    const withSteps = await runCli(['service', 'status', '--json'], { stepsFile, env });

    expect(withSteps).toEqual(withoutSteps);
    expect(withSteps.code).toBe(0);
    expect(JSON.parse(withSteps.stdout)).toEqual([]);

    const lines = readSteps(stepsFile);
    expect(lines).toHaveLength(2);
    expect(lines[0]?.operation).toBe('service status');
    expect(lines[0]?.name).toBe('Service status');
    expect(lines[0]?.reads).toBe(true);
    expect(lines[1]?.state).toBe('succeeded');
    expect(lines[1]?.main).toBe(0);
    expect(lines[1]?.result).toEqual({ kind: 'list', total: 0, items: [] });

    // Also prove non-empty service entries render title/note/value without leaking paths.
    const populatedFile = join(workDir, 'service-status-populated.jsonl');
    const saved = { ...process.env };
    process.env.STITCHKIT_STEPS = populatedFile;
    delete process.env.NODE_ENV;
    try {
      const step = startCliStep({
        program: { name: 'stitchwire', title: 'StitchWire' },
        operation: 'service status',
        effect: 'read',
        shown: DESCRIBED_CLI_STEPS['service status'].shown,
        schemas: DESCRIBED_CLI_STEPS['service status'].schemas,
      });
      step.succeed({
        services: [
          {
            name: 'StitchWire Agent',
            role: 'agent',
            version: '0.67.2',
            installed: true,
            running: true,
          },
        ],
        running: 1,
      });
    } finally {
      for (const name of ['STITCHKIT_STEPS', 'NODE_ENV']) {
        if (saved[name] === undefined) delete process.env[name];
        else process.env[name] = saved[name];
      }
    }
    const populated = readSteps(populatedFile);
    expect(populated).toHaveLength(2);
    expect(populated[1]?.main).toBe(1);
    expect(populated[1]?.result).toEqual({
      kind: 'list',
      total: 1,
      items: [{ title: 'StitchWire Agent', note: '0.67.2', value: 'Running' }],
    });
  });

  test('fleet show writes edition and member count without keys, key IDs or file paths', async () => {
    const stepsFile = join(workDir, 'fleet-show.jsonl');
    const signer = fleetSigner('secret-signing-key-id-42');
    const bundle = signer.edition(
      {
        version: 1,
        members: {
          'node-a': { copy: 'full', zone: 'inner' },
          'node-b': { copy: 'own', zone: 'inner' },
        },
        topics: {},
        access: [],
      },
      7,
    );
    const fleetDir = join(workDir, 'fleet');
    mkdirSync(fleetDir, { recursive: true });
    const bundlePath = join(fleetDir, 'bundle.json');
    const nodeConfigPath = join(fleetDir, 'node.json');
    writeFileSync(bundlePath, JSON.stringify(bundle));
    writeFileSync(
      nodeConfigPath,
      JSON.stringify({
        nodeId: 'node-a',
        brokers: [
          { id: 'primary', url: 'https://broker.example.invalid', token: 't'.repeat(40) },
        ],
        fleet: { trust: signer.trust, copy: bundlePath },
      }),
    );

    const args = ['fleet', 'show', bundlePath, '--config', nodeConfigPath];
    const withoutSteps = await runCli(args);
    const withSteps = await runCli(args, { stepsFile });

    expect(withSteps).toEqual(withoutSteps);
    expect(withSteps.code).toBe(0);

    const raw = readFileSync(stepsFile, 'utf8');
    const lines = readSteps(stepsFile);
    expect(lines).toHaveLength(2);
    expect(lines[0]?.operation).toBe('fleet show');
    expect(lines[0]?.name).toBe('Fleet bundle');
    expect(lines[0]?.reads).toBe(true);
    expect(lines[1]?.state).toBe('succeeded');
    expect(lines[1]?.main).toBe(7);
    expect(lines[1]?.result).toEqual({
      kind: 'numbers',
      items: [
        { name: 'Copy', value: 'Full bundle' },
        { name: 'Members', value: 2 },
      ],
    });
    expect(raw).not.toContain(signer.keyId);
    expect(raw).not.toContain(signer.publicKey);
    expect(raw).not.toContain(bundlePath);
    expect(raw).not.toContain('broker.example.invalid');

    // Negative control: tampered bundle is refused with BUNDLE_REFUSED.
    const tamperedPath = join(fleetDir, 'tampered.json');
    writeFileSync(tamperedPath, JSON.stringify({ ...bundle, serial: 999 }));
    const refusedFile = join(workDir, 'fleet-show-refused.jsonl');
    const refusedNoStep = await runCli([
      'fleet',
      'show',
      tamperedPath,
      '--config',
      nodeConfigPath,
    ]);
    const refusedStep = await runCli(
      ['fleet', 'show', tamperedPath, '--config', nodeConfigPath],
      { stepsFile: refusedFile },
    );
    expect(refusedStep).toEqual(refusedNoStep);
    expect(refusedStep.code).toBe(1);
    expect(readSteps(refusedFile)[1]?.state).toBe('refused');
    expect(readSteps(refusedFile)[1]?.code).toBe('BUNDLE_REFUSED');
  });
});

describe('undescribed commands and exclusions', () => {
  test('undescribed one-shot commands write two lines without shown details or generated secrets', async () => {
    const stepsFile = join(workDir, 'keygen.jsonl');
    const res = await runCli(['keygen'], { stepsFile });
    expect(res.code).toBe(0);

    const tokenMatch = /token\s+([0-9a-f]+)/.exec(res.stdout);
    const raw = readFileSync(stepsFile, 'utf8');
    const lines = readSteps(stepsFile);
    expect(lines).toHaveLength(2);
    expect(lines[0]?.operation).toBe('keygen');
    expect(lines[0]?.name).toBeUndefined();
    expect(lines[0]?.reads).toBeUndefined();
    expect(lines[1]?.state).toBe('succeeded');
    expect(lines[1]?.main).toBeUndefined();
    expect(lines[1]?.result).toBeUndefined();
    if (tokenMatch?.[1]) expect(raw).not.toContain(tokenMatch[1]);
  });

  test('help, version, --dry-run and long-running services write nothing to STITCHKIT_STEPS', async () => {
    const stepsFile = join(workDir, 'excluded.jsonl');
    for (const args of [
      [],
      ['help'],
      ['--help'],
      ['-h'],
      ['version'],
      ['--version'],
      ['status', '--dry-run'],
    ]) {
      const res = await runCli(args, { stepsFile });
      expect(res.code).toBe(0);
    }

    // Long-running services (`broker`, `agent`, `events subscribe`) must never open a step.
    const missingCfg = join(workDir, 'nonexistent-service.json');
    for (const args of [
      ['broker', '--config', missingCfg],
      ['agent', '--config', missingCfg],
    ]) {
      const res = await runCli(args, { stepsFile });
      expect(res.code).not.toBe(0);
    }

    const sub = Bun.spawn(['bun', CLI, 'events', 'subscribe', 'demo.topic'], {
      env: {
        ...commandEnv(),
        STITCHWIRE_AGENT_SOCKET: callerSocket,
        STITCHKIT_STEPS: stepsFile,
      },
      stdout: 'ignore',
      stderr: 'ignore',
    });
    await Bun.sleep(100);
    sub.kill('SIGTERM');
    await sub.exited;

    expect(readSteps(stepsFile)).toEqual([]);
  });
});

describe('refusal, failure and interruption', () => {
  test('distinguishes refusals from failures with explicit codes and preserves stderr/exit code', async () => {
    // 1. Unknown command -> refused UNKNOWN_COMMAND
    const unknownFile = join(workDir, 'unknown.jsonl');
    const unknownNoStep = await runCli(['no-such-command']);
    const unknownStep = await runCli(['no-such-command'], { stepsFile: unknownFile });
    expect(unknownStep).toEqual(unknownNoStep);
    expect(unknownStep.code).toBe(1);
    const unknownLines = readSteps(unknownFile);
    expect(unknownLines).toHaveLength(2);
    expect(unknownLines[1]?.state).toBe('refused');
    expect(unknownLines[1]?.code).toBe('UNKNOWN_COMMAND');

    // 2. Invalid CLI arguments -> refused INVALID_ARGUMENTS
    const badArgsFile = join(workDir, 'bad-args.jsonl');
    const badArgsNoStep = await runCli(['call', 'worker']);
    const badArgsStep = await runCli(['call', 'worker'], { stepsFile: badArgsFile });
    expect(badArgsStep).toEqual(badArgsNoStep);
    expect(badArgsStep.code).toBe(1);
    expect(readSteps(badArgsFile)[1]?.state).toBe('refused');
    expect(readSteps(badArgsFile)[1]?.code).toBe('INVALID_ARGUMENTS');

    // 3. Wire policy refusal (command not granted) -> refused DENIED_POLICY
    const deniedFile = join(workDir, 'denied.jsonl');
    const deniedNoStep = await runCli(['call', 'worker', '--', 'forbidden']);
    const deniedStep = await runCli(['call', 'worker', '--', 'forbidden'], {
      stepsFile: deniedFile,
    });
    expect(deniedStep).toEqual(deniedNoStep);
    expect(deniedStep.code).toBe(1);
    expect(readSteps(deniedFile)[1]?.state).toBe('refused');
    expect(readSteps(deniedFile)[1]?.code).toBe('DENIED_POLICY');

    // 4. Missing agent socket -> failed AGENT_UNAVAILABLE
    const unavailFile = join(workDir, 'unavailable.jsonl');
    const missingSocket = join(workDir, 'missing.sock');
    const unavailNoStep = await runCli(['status'], {
      env: { STITCHWIRE_AGENT_SOCKET: missingSocket },
    });
    const unavailStep = await runCli(['status'], {
      stepsFile: unavailFile,
      env: { STITCHWIRE_AGENT_SOCKET: missingSocket },
    });
    expect(unavailStep).toEqual(unavailNoStep);
    expect(unavailStep.code).toBe(1);
    expect(readSteps(unavailFile)[1]?.state).toBe('failed');
    expect(readSteps(unavailFile)[1]?.code).toBe('AGENT_UNAVAILABLE');

    // 5. Offline remote node -> failed OFFLINE
    const offlineFile = join(workDir, 'offline.jsonl');
    const offlineStep = await runCli(['call', 'ghost', '--', 'echo'], {
      stepsFile: offlineFile,
    });
    expect(offlineStep.code).toBe(1);
    expect(readSteps(offlineFile)[1]?.state).toBe('failed');
    expect(readSteps(offlineFile)[1]?.code).toBe('OFFLINE');

    // 6. Remote command non-zero exit -> failed REMOTE_EXIT_NONZERO keeping main & exit code without stdout/stderr
    const nonZeroFile = join(workDir, 'nonzero.jsonl');
    const nonZeroNoStep = await runCli(['call', 'worker', '--', 'fail']);
    const nonZeroStep = await runCli(['call', 'worker', '--', 'fail'], {
      stepsFile: nonZeroFile,
    });
    expect(nonZeroStep).toEqual(nonZeroNoStep);
    expect(nonZeroStep.code).toBe(1);
    const nonZeroEnd = readSteps(nonZeroFile)[1];
    expect(nonZeroEnd?.state).toBe('failed');
    expect(nonZeroEnd?.code).toBe('REMOTE_EXIT_NONZERO');
    expect(nonZeroEnd?.place).toBe('worker');
    expect(nonZeroEnd?.main).toBe('fail');
    expect(nonZeroEnd?.result).toEqual({
      kind: 'numbers',
      items: [
        { name: 'Exit code', value: 1 },
        { name: 'Truncated', value: 'No' },
      ],
    });

    // Failing command with stdout/stderr still keeps output bytes out of the step file.
    const noisyFailFile = join(workDir, 'nonzero-noisy.jsonl');
    const noisyFail = await runCli(['call', 'worker', '--', 'fail-noisy'], {
      stepsFile: noisyFailFile,
    });
    expect(noisyFail.code).toBe(2);
    expect(noisyFail.stdout).toContain('SECRET_FAIL_STDOUT');
    expect(noisyFail.stderr).toContain('SECRET_FAIL_STDERR');
    const noisyFailRaw = readFileSync(noisyFailFile, 'utf8');
    expect(noisyFailRaw).not.toContain('SECRET_FAIL_STDOUT');
    expect(noisyFailRaw).not.toContain('SECRET_FAIL_STDERR');
    const noisyFailEnd = readSteps(noisyFailFile)[1];
    expect(noisyFailEnd?.state).toBe('failed');
    expect(noisyFailEnd?.code).toBe('REMOTE_EXIT_NONZERO');
    expect(noisyFailEnd?.main).toBe('fail-noisy');
    expect(noisyFailEnd?.result).toEqual({
      kind: 'numbers',
      items: [
        { name: 'Exit code', value: 2 },
        { name: 'Truncated', value: 'No' },
      ],
    });
  });

  test('a step says running only after the command hears the signals that stop it', async () => {
    const stepsFile = join(workDir, 'signals-first.jsonl');
    // The order is read in a process of its own: under `bun test` no command writes a step.
    const probe = `
      const { existsSync } = await import('node:fs');
      const { runWithCliStep } = await import(${JSON.stringify(STEPS_MODULE)});
      const writtenBefore = {};
      process.on('newListener', (event) => {
        if (event === 'SIGINT' || event === 'SIGTERM')
          writtenBefore[event] = existsSync(process.env.STITCHKIT_STEPS);
      });
      await runWithCliStep(['status'], async () => 0);
      console.log(JSON.stringify(writtenBefore));`;
    const child = Bun.spawn(['bun', '-e', probe], {
      env: { ...commandEnv(), STITCHKIT_STEPS: stepsFile },
      stdout: 'pipe',
      stderr: 'inherit',
    });
    expect(JSON.parse(await new Response(child.stdout).text())).toEqual({
      SIGINT: false,
      SIGTERM: false,
    });
    expect(readSteps(stepsFile).map((line) => line.state)).toEqual([
      'running',
      'succeeded',
    ]);
  });

  test('an interrupted command closes its step instead of staying running', async () => {
    for (const [signal, expectedCode] of [
      ['SIGTERM', 'TERMINATED'],
      ['SIGINT', 'INTERRUPTED'],
    ] as const) {
      const stepsFile = join(workDir, `interrupt-${signal}.jsonl`);
      const child = Bun.spawn(['bun', CLI, 'call', 'worker', '--', 'slow', '30'], {
        env: {
          ...commandEnv(),
          STITCHWIRE_AGENT_SOCKET: callerSocket,
          STITCHKIT_STEPS: stepsFile,
        },
        stdout: 'ignore',
        stderr: 'ignore',
      });
      const started = await until(
        () => readSteps(stepsFile).length >= 1,
        HANG_CEILING_MS,
      );
      expect(started).toBe(true);
      child.kill(signal);
      await child.exited;

      const lines = readSteps(stepsFile);
      expect(lines).toHaveLength(2);
      expect(lines[0]?.state).toBe('running');
      expect(lines[0]?.place).toBe('worker');
      expect(lines[1]?.id).toBe(lines[0]?.id);
      expect(lines[1]?.state).toBe('failed');
      expect(lines[1]?.code).toBe(expectedCode);
    }
  });
});
