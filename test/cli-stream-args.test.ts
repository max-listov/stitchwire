/**
 * End-to-end and boundary verification for `stitchwire stream` argument parsing:
 * flags may appear before, between or after `<node> <profile>`, while malformed flags,
 * missing values, duplicates, unknown options and extra positionals fail closed before
 * reading stdin or touching the local Unix door.
 */

import { afterAll, beforeAll, describe, expect, test } from 'bun:test';
import { mkdirSync, mkdtempSync, rmSync } from 'node:fs';
import { join } from 'node:path';
import { z } from 'zod';
import { LOCAL_API_VERSION } from '../packages/contracts/src/door/common.ts';
import { MAX_STREAM_TIMEOUT_MS } from '../packages/contracts/src/protocol/bounds.ts';
import { startBroker } from '../packages/runtime/src/broker/runtime.ts';
import { parseStreamArgs } from '../packages/runtime/src/cli/commands/stream.ts';
import { NodeConfigSchema } from '../packages/runtime/src/config/node.ts';
import { startAgent } from '../packages/runtime/src/node/agent-application.ts';
import type { AgentHandle } from '../packages/runtime/src/node/agent-contract.ts';
import { chunk, end, withDoor } from './client-fixture.ts';
import { fieldsOf } from './narrow.ts';
import { brokerConfig, freePort, waitConnected } from './support.ts';

const CLI = join(import.meta.dir, '..', 'packages', 'runtime', 'src', 'cli', 'main.ts');
const CALLER_TOKEN = 'c'.repeat(40);
const WORKER_TOKEN = 'w'.repeat(40);

const INSPECT_SCRIPT = [
  'const stdin = await Bun.stdin.text();',
  'const cursor = process.env.STITCHWIRE_STREAM_CURSOR ?? null;',
  'const payload = JSON.stringify({ args: process.argv.slice(1), cursor, stdin });',
  'console.log(JSON.stringify({ channel: "data", data: payload, cursor: cursor ?? "init-0" }));',
].join(' ');

interface CliOutput {
  code: number;
  stdout: string;
  stderr: string;
}

const DoorFrameSchema = z.looseObject({
  v: z.number(),
  channel: z.string().optional(),
  data: z.string().optional(),
});
type DoorFrame = z.infer<typeof DoorFrameSchema>;

async function runCli(
  socketPath: string,
  emptyDir: string,
  args: string[],
  stdin?: string,
): Promise<CliOutput> {
  const proc = Bun.spawn([process.execPath, CLI, ...args], {
    stdout: 'pipe',
    stderr: 'pipe',
    stdin: stdin === undefined ? 'ignore' : new TextEncoder().encode(stdin),
    env: {
      ...process.env,
      STITCHWIRE_AGENT_SOCKET: socketPath,
      STITCHWIRE_CONFIG_DIR: emptyDir,
      STITCHWIRE_STATE_DIR: emptyDir,
    },
  });
  const [stdout, stderr, code] = await Promise.all([
    new Response(proc.stdout).text(),
    new Response(proc.stderr).text(),
    proc.exited,
  ]);
  return { code, stdout, stderr };
}

function parseJsonFrames(stdout: string): DoorFrame[] {
  return stdout
    .trim()
    .split('\n')
    .filter((line) => line.length > 0)
    .map((line) => DoorFrameSchema.parse(JSON.parse(line)));
}

function decodeFirstChunk(frames: DoorFrame[]): string {
  const first = frames.find((frame) => frame.data !== undefined);
  expect(first).toBeDefined();
  return Buffer.from(first?.data ?? '', 'base64').toString('utf8');
}

describe('stitchwire stream flag positioning through a live broker and agent', () => {
  const root = mkdtempSync('/tmp/wire-stream-args-');
  const emptyDir = join(root, 'empty');
  const callerSocket = join(root, 'caller.sock');
  let broker: Awaited<ReturnType<typeof startBroker>> | undefined;
  let caller: AgentHandle | undefined;
  let worker: AgentHandle | undefined;

  beforeAll(async () => {
    mkdirSync(emptyDir);
    const port = freePort();
    const url = `http://127.0.0.1:${port}`;
    broker = await startBroker(
      brokerConfig(
        { caller: CALLER_TOKEN, worker: WORKER_TOKEN },
        {
          port,
          capabilities: { caller: [{ operation: 'stream', targets: ['worker'] }] },
          auditPath: join(root, 'audit.jsonl'),
        },
      ),
    );
    // Worker profiles cap timeoutMs at 10s while the caller node defaults to 25s:
    // passing `--timeout 7000` must succeed (proving `--timeout` was parsed rather than shifted
    // into `<node>`), whereas omitting it is refused by the profile ceiling without wall-clock waits.
    worker = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'worker',
        brokers: [{ id: 'primary', url, token: WORKER_TOKEN }],
        agentSocket: join(root, 'worker.sock'),
        streams: {
          greet: {
            bin: '/bin/echo',
            argv: ['live-frame'],
            timeoutMs: 10_000,
          },
          parrot: {
            bin: '/bin/cat',
            stdin: { mode: 'text', maxBytes: 1024 },
            timeoutMs: 30_000,
          },
          inspect: {
            bin: process.execPath,
            argv: ['-e', INSPECT_SCRIPT, '--'],
            callerArgs: { mode: 'append', maxCount: 8, maxBytes: 1024 },
            stdin: { mode: 'text', maxBytes: 1024 },
            format: { mode: 'ndjson', stableCursor: true },
            timeoutMs: 10_000,
          },
        },
      }),
    );
    caller = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'caller',
        brokers: [{ id: 'primary', url, token: CALLER_TOKEN }],
        agentSocket: callerSocket,
        defaultTimeoutMs: 25_000,
      }),
    );
    await waitConnected(caller, worker);
  });

  afterAll(async () => {
    await caller?.stop();
    await worker?.stop();
    await broker?.stop();
    rmSync(root, { recursive: true, force: true });
  });

  const stream = (args: string[], stdin?: string) =>
    runCli(callerSocket, emptyDir, ['stream', ...args], stdin);

  test('flags before <node> <profile> do not shift positionals (--timeout, --cursor, --stdin, --json)', async () => {
    const timedGreet = await stream(['--timeout', '7000', 'worker', 'greet']);
    expect(timedGreet.code).toBe(0);
    expect(timedGreet.stdout).toContain('live-frame');
    expect(timedGreet.stderr).toContain('stream ended: completed');

    const resumed = await stream([
      '--cursor',
      'cur-1',
      '--timeout',
      '7000',
      'worker',
      'inspect',
    ]);
    expect(resumed.code).toBe(0);
    expect(JSON.parse(resumed.stdout)).toEqual({
      args: [],
      cursor: 'cur-1',
      stdin: '',
    });
    expect(resumed.stderr).toContain('cursor cur-1');

    const pipedJson = await stream(
      ['--stdin', '--json', 'worker', 'parrot'],
      'stdin-before-target\n',
    );
    expect(pipedJson.code).toBe(0);
    const frames = parseJsonFrames(pipedJson.stdout);
    expect(frames.every((frame) => frame.v === LOCAL_API_VERSION)).toBe(true);
    expect(decodeFirstChunk(frames)).toBe('stdin-before-target\n');
    expect(frames.at(-1)?.reason).toBe('completed');
  });

  test('flags between <node> and <profile> preserve positionals and trailing producer args', async () => {
    const result = await stream([
      'worker',
      '--timeout',
      '7000',
      '--cursor',
      'cur-2',
      'inspect',
      '--',
      'arg1',
      'arg2',
    ]);
    expect(result.code).toBe(0);
    expect(JSON.parse(result.stdout)).toEqual({
      args: ['arg1', 'arg2'],
      cursor: 'cur-2',
      stdin: '',
    });
    expect(result.stderr).toContain('cursor cur-2');
  });

  test('flags after <node> <profile> work alongside --json and producer args', async () => {
    const result = await stream([
      'worker',
      'inspect',
      '--timeout',
      '7000',
      '--json',
      '--',
      'arg1',
    ]);
    expect(result.code).toBe(0);
    const frames = parseJsonFrames(result.stdout);
    expect(frames.every((frame) => frame.v === LOCAL_API_VERSION)).toBe(true);
    expect(JSON.parse(decodeFirstChunk(frames))).toEqual({
      args: ['arg1'],
      cursor: null,
      stdin: '',
    });
    expect(frames.at(-1)?.reason).toBe('completed');
  });

  test('option-like tokens after -- are forwarded verbatim as producer args', async () => {
    const result = await stream([
      '--timeout',
      '7000',
      'worker',
      'inspect',
      '--',
      '--bogus',
      '-t',
      '--timeout=999',
      '--json',
    ]);
    expect(result.code).toBe(0);
    expect(JSON.parse(result.stdout)).toEqual({
      args: ['--bogus', '-t', '--timeout=999', '--json'],
      cursor: null,
      stdin: '',
    });
    expect(result.stderr).toContain('stream ended: completed');
  });

  test('an opaque cursor beginning with a single dash is forwarded to the producer', async () => {
    const result = await stream([
      '--cursor',
      '-offset-42',
      '--timeout',
      '7000',
      'worker',
      'inspect',
    ]);
    expect(result.code).toBe(0);
    expect(JSON.parse(result.stdout)).toEqual({
      args: [],
      cursor: '-offset-42',
      stdin: '',
    });
  });
});

describe('stitchwire stream wire-body fields on the Unix door', () => {
  test('flags before, between and after positionals serialize exact /wire/stream fields', async () => {
    const seen: Array<{ url: string; body: Record<string, unknown> }> = [];
    const emptyDir = mkdtempSync('/tmp/wire-stream-door-');
    try {
      await withDoor(
        (request, response) => {
          let raw = '';
          request.on('data', (part) => {
            raw += part;
          });
          request.on('end', () => {
            seen.push({
              url: request.url ?? '',
              body: fieldsOf(JSON.parse(raw)),
            });
            const frame = chunk();
            response.writeHead(200, { 'content-type': 'application/x-ndjson' });
            response.end(
              `${JSON.stringify(frame)}\n${JSON.stringify(end(frame.streamId))}\n`,
            );
          });
        },
        async (socketPath) => {
          const invoke = (args: string[], stdin?: string) =>
            runCli(socketPath, emptyDir, ['stream', ...args], stdin);
          expect(
            (
              await invoke(
                [
                  '--timeout',
                  '7000',
                  '--cursor',
                  'cur-1',
                  '--stdin',
                  '--json',
                  'worker',
                  'inspect',
                  '--',
                  'a',
                  'b',
                ],
                'opening-request',
              )
            ).code,
          ).toBe(0);
          expect(
            (
              await invoke([
                'worker',
                '--cursor',
                'cur-2',
                '--timeout',
                '8000',
                'inspect',
                '--',
                'c',
              ])
            ).code,
          ).toBe(0);
          expect(
            (await invoke(['--stdin', '--json', 'worker', 'parrot'], 'hello-stdin')).code,
          ).toBe(0);
        },
      );
    } finally {
      rmSync(emptyDir, { recursive: true, force: true });
    }

    expect(seen).toEqual([
      {
        url: '/wire/stream',
        body: {
          to: 'worker',
          profile: 'inspect',
          args: ['a', 'b'],
          stdin: 'opening-request',
          cursor: 'cur-1',
          timeoutMs: 7_000,
        },
      },
      {
        url: '/wire/stream',
        body: {
          to: 'worker',
          profile: 'inspect',
          args: ['c'],
          stdin: null,
          cursor: 'cur-2',
          timeoutMs: 8_000,
        },
      },
      {
        url: '/wire/stream',
        body: {
          to: 'worker',
          profile: 'parrot',
          args: [],
          stdin: 'hello-stdin',
          cursor: null,
        },
      },
    ]);
  });
});

async function withRefusingDoor(
  run: (socketPath: string, emptyDir: string) => Promise<void>,
): Promise<void> {
  let doorRequests = 0;
  const emptyDir = mkdtempSync('/tmp/wire-stream-neg-');
  try {
    await withDoor(
      (_request, response) => {
        doorRequests += 1;
        response.statusCode = 500;
        response.end('door must not be contacted');
      },
      (socketPath) => run(socketPath, emptyDir),
    );
  } finally {
    rmSync(emptyDir, { recursive: true, force: true });
  }
  expect(doorRequests).toBe(0);
}

describe('stitchwire stream negative controls fail closed without touching the door or stdin', () => {
  const NEGATIVE_CASES: ReadonlyArray<
    readonly [label: string, args: string[], fragment: string]
  > = [
    ['missing --timeout at end', ['worker', 'greet', '--timeout'], '--timeout'],
    [
      'missing --timeout before --',
      ['worker', 'greet', '--timeout', '--', 'arg1'],
      '--timeout',
    ],
    [
      'missing --timeout before flag',
      ['--timeout', '--stdin', 'worker', 'greet'],
      '--timeout',
    ],
    ['invalid --timeout 0', ['--timeout', '0', 'worker', 'greet'], '--timeout'],
    ['invalid --timeout 999', ['--timeout', '999', 'worker', 'greet'], '--timeout'],
    ['invalid --timeout abc', ['--timeout', 'abc', 'worker', 'greet'], '--timeout'],
    ['invalid --timeout float 1.5', ['--timeout', '1.5', 'worker', 'greet'], '--timeout'],
    [
      'invalid --timeout negative -5',
      ['--timeout', '-5', 'worker', 'greet'],
      '--timeout',
    ],
    ['invalid --timeout sci 1e4', ['--timeout', '1e4', 'worker', 'greet'], '--timeout'],
    [
      'invalid --timeout > max',
      ['--timeout', String(MAX_STREAM_TIMEOUT_MS + 1), 'worker', 'greet'],
      '--timeout',
    ],
    ['invalid --timeout empty', ['--timeout', '', 'worker', 'greet'], '--timeout'],
    ['inline --timeout=7000', ['--timeout=7000', 'worker', 'greet'], '--timeout=7000'],
    ['missing --cursor at end', ['worker', 'greet', '--cursor'], '--cursor'],
    [
      'missing --cursor before --',
      ['worker', 'greet', '--cursor', '--', 'arg1'],
      '--cursor',
    ],
    [
      '--cursor followed by --json',
      ['--cursor', '--json', 'worker', 'greet'],
      '--cursor',
    ],
    ['--cursor empty string', ['--cursor', '', 'worker', 'greet'], '--cursor'],
    [
      '--cursor over 512 chars',
      ['--cursor', 'c'.repeat(513), 'worker', 'greet'],
      '--cursor',
    ],
    ['inline --cursor=cur-1', ['--cursor=cur-1', 'worker', 'greet'], '--cursor=cur-1'],
    [
      'duplicate --timeout',
      ['--timeout', '7000', '--timeout', '8000', 'worker', 'greet'],
      'duplicate',
    ],
    [
      'duplicate --cursor',
      ['--cursor', 'c1', '--cursor', 'c2', 'worker', 'greet'],
      'duplicate',
    ],
    ['duplicate --stdin', ['--stdin', '--stdin', 'worker', 'greet'], 'duplicate'],
    ['duplicate --json', ['--json', '--json', 'worker', 'greet'], 'duplicate'],
    ['unknown flag --bogus', ['--bogus', 'worker', 'greet'], '--bogus'],
    ['unknown short flag -t', ['worker', '-t', 'greet'], '-t'],
    ['bare single dash -', ['worker', '-', 'greet'], "'-'"],
    ['missing both positionals', [], 'usage:'],
    ['missing profile positional', ['worker'], 'usage:'],
    ['extra positional', ['worker', 'greet', 'extra'], 'extra'],
    [
      'extra positional with flags',
      ['--timeout', '7000', 'worker', 'greet', 'extra'],
      'extra',
    ],
  ];

  test('every invalid invocation exits 1 with a clear refusal and zero Unix door requests', async () => {
    await withRefusingDoor(async (socketPath, emptyDir) => {
      for (const [label, args, fragment] of NEGATIVE_CASES) {
        const result = await runCli(socketPath, emptyDir, ['stream', ...args]);
        expect(result.code, label).toBe(1);
        expect(result.stdout, label).toBe('');
        expect(result.stderr, label).toContain(fragment);
      }
    });
  });

  test('invalid invocations with --stdin exit immediately without blocking on open stdin or hitting door', async () => {
    await withRefusingDoor(async (socketPath, emptyDir) => {
      const cases: ReadonlyArray<readonly [string[], string]> = [
        [['--stdin', '--bogus', 'worker', 'greet'], '--bogus'],
        [['--stdin', '--timeout', 'abc', 'worker', 'greet'], '--timeout'],
        [['--stdin', '--cursor', '--json', 'worker', 'greet'], '--cursor'],
        [['--stdin', 'worker', 'greet', 'extra'], 'extra'],
      ];
      for (const [args, fragment] of cases) {
        const proc = Bun.spawn([process.execPath, CLI, 'stream', ...args], {
          stdout: 'pipe',
          stderr: 'pipe',
          stdin: 'pipe',
          env: {
            ...process.env,
            STITCHWIRE_AGENT_SOCKET: socketPath,
            STITCHWIRE_CONFIG_DIR: emptyDir,
            STITCHWIRE_STATE_DIR: emptyDir,
          },
        });
        try {
          // Keep stdin open until exit so any read before argument validation would block.
          const [stdout, stderr, code] = await Promise.all([
            new Response(proc.stdout).text(),
            new Response(proc.stderr).text(),
            proc.exited,
          ]);
          expect(code).toBe(1);
          expect(stdout).toBe('');
          expect(stderr).toContain(fragment);
        } finally {
          proc.stdin.end();
        }
      }
    });
  });
});

describe('parseStreamArgs pure parser boundaries', () => {
  test('accepts exact timeout/cursor schema bounds and splits at the first -- only', () => {
    expect(
      parseStreamArgs([
        'stream',
        '--timeout',
        '1000',
        '--cursor',
        'a',
        'worker',
        'greet',
      ]),
    ).toEqual({
      ok: true,
      value: {
        target: 'worker',
        profile: 'greet',
        args: [],
        stdin: false,
        json: false,
        cursor: 'a',
        timeoutMs: 1_000,
      },
    });
    const maxCursor = 'x'.repeat(512);
    expect(
      parseStreamArgs([
        'stream',
        'worker',
        '--timeout',
        String(MAX_STREAM_TIMEOUT_MS),
        '--cursor',
        maxCursor,
        'greet',
        '--',
        '--',
        '--unknown',
      ]),
    ).toEqual({
      ok: true,
      value: {
        target: 'worker',
        profile: 'greet',
        args: ['--', '--unknown'],
        stdin: false,
        json: false,
        cursor: maxCursor,
        timeoutMs: MAX_STREAM_TIMEOUT_MS,
      },
    });
  });

  test('refuses unsafe integers, NaN, empty positionals, and duplicate inline options purely', () => {
    const cases: ReadonlyArray<readonly [string[], string]> = [
      [['stream', '--timeout', '99999999999999999999', 'worker', 'greet'], '--timeout'],
      [['stream', '--timeout', 'NaN', 'worker', 'greet'], '--timeout'],
      [['stream', '--timeout', '7000', '--timeout=8000', 'worker', 'greet'], 'duplicate'],
      [['stream', '--cursor', 'c1', '--cursor=c2', 'worker', 'greet'], 'duplicate'],
      [['stream', '', 'greet'], 'usage:'],
      [['stream', 'worker', ''], 'usage:'],
      [['stream', '--', 'worker', 'greet'], 'usage:'],
    ];
    for (const [argv, fragment] of cases) {
      const parsed = parseStreamArgs(argv);
      expect(parsed.ok).toBe(false);
      if (!parsed.ok) expect(parsed.message).toContain(fragment);
    }
  });
});
