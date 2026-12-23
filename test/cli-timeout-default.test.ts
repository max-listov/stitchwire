/**
 * CLI `call` and `stream` default deadlines defer to the running node's configured
 * `defaultTimeoutMs` even when the CLI connects solely via `STITCHWIRE_AGENT_SOCKET` with no
 * `node.json` on disk, while the public `@stitchwire/client` SDK keeps its fixed 30s default.
 */

import { describe, expect, test } from 'bun:test';
import { mkdirSync, mkdtempSync, rmSync } from 'node:fs';
import { join } from 'node:path';
import * as publicSdk from '../packages/client/src/index.ts';
import { createWireClient } from '../packages/client/src/index.ts';
import { MAX_STREAM_TIMEOUT_MS } from '../packages/contracts/src/protocol/bounds.ts';
import { createNodeDefaultWireClient } from '../packages/local-client/src/client.ts';
import { COMMAND_RESULT_GRACE_MS } from '../packages/local-client/src/options.ts';
import { startBroker } from '../packages/runtime/src/broker/runtime.ts';
import { NodeConfigSchema } from '../packages/runtime/src/config/node.ts';
import { startAgent } from '../packages/runtime/src/node/agent-application.ts';
import type { AgentHandle } from '../packages/runtime/src/node/agent-contract.ts';
import { chunk, end, result, withDoor } from './client-fixture.ts';
import { fieldsOf } from './narrow.ts';
import { brokerConfig, freePort, waitConnected } from './support.ts';

const CLI = join(import.meta.dir, '..', 'packages', 'runtime', 'src', 'cli', 'main.ts');
const CALLER_TOKEN = 'a'.repeat(40);
const WORKER_TOKEN = 'b'.repeat(40);

interface CliOutput {
  code: number;
  stdout: string;
  stderr: string;
}

/** Runs the CLI with only `STITCHWIRE_AGENT_SOCKET` and empty config/state directories (no `node.json`). */
async function runCli(
  socketPath: string,
  emptyDir: string,
  args: string[],
): Promise<CliOutput> {
  const proc = Bun.spawn([process.execPath, CLI, ...args], {
    stdout: 'pipe',
    stderr: 'pipe',
    stdin: 'ignore',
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

/**
 * Real broker + caller agent (configured `defaultTimeoutMs`) + worker agent (configured profile
 * ceiling `profileTimeoutMs`). Profile ceilings decide accept vs refuse deterministically with
 * zero wall-clock waits.
 */
async function withWireStand(
  options: { callerDefaultTimeoutMs: number; profileTimeoutMs: number },
  run: (cli: (args: string[]) => Promise<CliOutput>) => Promise<void>,
): Promise<void> {
  const root = mkdtempSync('/tmp/wire-cli-to-');
  const emptyDir = join(root, 'empty');
  mkdirSync(emptyDir);
  const port = freePort();
  const broker = await startBroker(
    brokerConfig(
      { caller: CALLER_TOKEN, worker: WORKER_TOKEN },
      {
        port,
        commandGrants: [{ caller: 'caller', targets: ['worker'], command: 'echo' }],
        capabilities: { caller: [{ operation: 'stream', targets: ['worker'] }] },
        auditPath: join(root, 'audit.jsonl'),
      },
    ),
  );
  let caller: AgentHandle | undefined;
  let worker: AgentHandle | undefined;
  const callerSocket = join(root, 'caller.sock');
  const url = `http://127.0.0.1:${port}`;
  try {
    worker = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'worker',
        brokers: [{ id: 'primary', url, token: WORKER_TOKEN }],
        agentSocket: join(root, 'worker.sock'),
        allow: {
          echo: {
            bin: '/bin/echo',
            callerArgs: { mode: 'append', maxCount: 4, maxBytes: 1024 },
            timeoutMs: options.profileTimeoutMs,
          },
        },
        streams: {
          greet: {
            bin: '/bin/echo',
            argv: ['live-frame'],
            timeoutMs: options.profileTimeoutMs,
          },
        },
      }),
    );
    caller = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'caller',
        brokers: [{ id: 'primary', url, token: CALLER_TOKEN }],
        agentSocket: callerSocket,
        defaultTimeoutMs: options.callerDefaultTimeoutMs,
      }),
    );
    await waitConnected(caller, worker);
    await run((args) => runCli(callerSocket, emptyDir, args));
  } finally {
    await caller?.stop();
    await worker?.stop();
    await broker.stop();
    rmSync(root, { recursive: true, force: true });
  }
}

describe('CLI default timeout follows the running node config through the Unix door', () => {
  test('node defaultTimeoutMs below 30s (12s) passes a 15s profile ceiling while explicit --timeout 20000 is refused', async () => {
    await withWireStand(
      { callerDefaultTimeoutMs: 12_000, profileTimeoutMs: 15_000 },
      async (cli) => {
        const callDefault = await cli(['call', 'worker', '--', 'echo', 'ok']);
        expect(callDefault.code).toBe(0);
        expect(callDefault.stdout).toBe('ok\n');

        const streamDefault = await cli(['stream', 'worker', 'greet']);
        expect(streamDefault.code).toBe(0);
        expect(streamDefault.stdout).toContain('live-frame');
        expect(streamDefault.stderr).toContain('stream ended: completed');

        const callOver = await cli([
          'call',
          'worker',
          '--timeout',
          '20000',
          '--',
          'echo',
          'ok',
        ]);
        expect(callOver.code).toBe(1);
        expect(callOver.stderr).toContain('denied/request');
        expect(callOver.stderr).toContain('15000ms');

        const streamOver = await cli(['stream', 'worker', 'greet', '--timeout', '20000']);
        expect(streamOver.code).toBe(1);
        expect(streamOver.stderr).toContain('denied/request');
        expect(streamOver.stderr).toContain('timeout exceeds profile limit');
      },
    );
  });

  test('node defaultTimeoutMs above 30s (45s) is refused by a 35s profile ceiling while explicit --timeout 7000 succeeds', async () => {
    await withWireStand(
      { callerDefaultTimeoutMs: 45_000, profileTimeoutMs: 35_000 },
      async (cli) => {
        const callDefault = await cli(['call', 'worker', '--', 'echo', 'ok']);
        expect(callDefault.code).toBe(1);
        expect(callDefault.stderr).toContain('denied/request');
        expect(callDefault.stderr).toContain('35000ms');

        const streamDefault = await cli(['stream', 'worker', 'greet']);
        expect(streamDefault.code).toBe(1);
        expect(streamDefault.stderr).toContain('denied/request');
        expect(streamDefault.stderr).toContain('timeout exceeds profile limit');

        const callOverride = await cli([
          'call',
          'worker',
          '--timeout',
          '7000',
          '--',
          'echo',
          'ok',
        ]);
        expect(callOverride.code).toBe(0);
        expect(callOverride.stdout).toBe('ok\n');

        const streamOverride = await cli([
          'stream',
          'worker',
          'greet',
          '--timeout',
          '7000',
        ]);
        expect(streamOverride.code).toBe(0);
        expect(streamOverride.stdout).toContain('live-frame');
        expect(streamOverride.stderr).toContain('stream ended: completed');
      },
    );
  });
});

describe('Unix door wire-body boundary for CLI and public SDK', () => {
  test('CLI omits timeoutMs on /wire/call and /wire/stream unless --timeout is passed', async () => {
    const seen: Array<{ url: string; body: Record<string, unknown> }> = [];
    const emptyDir = mkdtempSync('/tmp/wire-cli-empty-');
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
            if (request.url === '/wire/call') {
              response.setHeader('content-type', 'application/json');
              response.end(JSON.stringify(result({ stdout: 'ok\n' })));
              return;
            }
            const frame = chunk();
            response.writeHead(200, { 'content-type': 'application/x-ndjson' });
            response.end(
              `${JSON.stringify(frame)}\n${JSON.stringify(end(frame.streamId))}\n`,
            );
          });
        },
        async (socketPath) => {
          expect(
            (await runCli(socketPath, emptyDir, ['call', 'worker', '--', 'echo', 'ok']))
              .code,
          ).toBe(0);
          expect(
            (await runCli(socketPath, emptyDir, ['stream', 'worker', 'greet'])).code,
          ).toBe(0);
          expect(
            (
              await runCli(socketPath, emptyDir, [
                'call',
                'worker',
                '--timeout',
                '7000',
                '--',
                'echo',
                'ok',
              ])
            ).code,
          ).toBe(0);
          expect(
            (
              await runCli(socketPath, emptyDir, [
                'stream',
                'worker',
                'greet',
                '--timeout',
                '7000',
              ])
            ).code,
          ).toBe(0);
        },
      );
    } finally {
      rmSync(emptyDir, { recursive: true, force: true });
    }

    expect(seen).toHaveLength(4);
    expect(seen[0]?.url).toBe('/wire/call');
    expect('timeoutMs' in (seen[0]?.body ?? {})).toBe(false);
    expect(seen[1]?.url).toBe('/wire/stream');
    expect('timeoutMs' in (seen[1]?.body ?? {})).toBe(false);
    expect(seen[2]?.url).toBe('/wire/call');
    expect(seen[2]?.body.timeoutMs).toBe(7_000);
    expect(seen[3]?.url).toBe('/wire/stream');
    expect(seen[3]?.body.timeoutMs).toBe(7_000);
  });

  test('public createWireClient keeps its fixed 30s default and client-level timeoutMs override', async () => {
    expect('createNodeDefaultWireClient' in publicSdk).toBe(false);
    const seen: Array<{ url: string; body: Record<string, unknown> }> = [];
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
          if (request.url === '/wire/call') {
            response.setHeader('content-type', 'application/json');
            response.end(JSON.stringify(result()));
            return;
          }
          const frame = chunk();
          response.writeHead(200, { 'content-type': 'application/x-ndjson' });
          response.end(
            `${JSON.stringify(frame)}\n${JSON.stringify(end(frame.streamId))}\n`,
          );
        });
      },
      async (socketPath) => {
        using defaultClient = createWireClient({ socketPath });
        await defaultClient.call({ to: 'worker', argv: ['echo'] });
        for await (const _item of defaultClient.stream({
          to: 'worker',
          profile: 'greet',
        })) {
        }

        using customClient = createWireClient({ socketPath, timeoutMs: 12_000 });
        await customClient.call({ to: 'worker', argv: ['echo'] });
        for await (const _item of customClient.stream({
          to: 'worker',
          profile: 'greet',
        })) {
        }
        await customClient.call({ to: 'worker', argv: ['echo'], timeoutMs: 7_000 });
        for await (const _item of customClient.stream({
          to: 'worker',
          profile: 'greet',
          timeoutMs: 7_000,
        })) {
        }
      },
    );

    expect(seen.map((entry) => [entry.url, entry.body.timeoutMs])).toEqual([
      ['/wire/call', 30_000],
      ['/wire/stream', 30_000],
      ['/wire/call', 12_000],
      ['/wire/stream', 12_000],
      ['/wire/call', 7_000],
      ['/wire/stream', 7_000],
    ]);
  });

  test('node-default client arms a local call backstop past MAX_STREAM_TIMEOUT_MS when timeoutMs is omitted', async () => {
    await withDoor(
      (_request, response) => {
        response.end();
      },
      async (socketPath) => {
        using client = createNodeDefaultWireClient({ socketPath });
        const omitted = await client
          .call({ to: 'worker', argv: ['echo'] }, { signal: AbortSignal.abort() })
          .catch((error: unknown) => error);
        expect(omitted).toMatchObject({
          code: 'cancelled',
          delivery: 'not-sent',
          metadata: {
            timing: { timeoutMs: MAX_STREAM_TIMEOUT_MS + COMMAND_RESULT_GRACE_MS },
          },
        });

        const explicit = await client
          .call(
            { to: 'worker', argv: ['echo'], timeoutMs: 7_000 },
            { signal: AbortSignal.abort() },
          )
          .catch((error: unknown) => error);
        expect(explicit).toMatchObject({
          code: 'cancelled',
          delivery: 'not-sent',
          metadata: { timing: { timeoutMs: 7_000 + COMMAND_RESULT_GRACE_MS } },
        });
      },
    );
  });
});
