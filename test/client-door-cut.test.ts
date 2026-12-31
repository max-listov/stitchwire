import { expect, test } from 'bun:test';
import { mkdtempSync, rmSync } from 'node:fs';
import { createServer } from 'node:net';
import { join } from 'node:path';
import { classifyWireFailure, createWireClient } from '../packages/client/src/index.ts';
import { LOCAL_API_VERSION } from '../packages/contracts/src/door/common.ts';

type CutMode =
  | 'absent'
  | 'cut-at-connect'
  | 'cut-after-request'
  | 'half-answer'
  | 'half-stream'
  | '503'
  | 'garbage';

type EntryKind = 'call' | 'invokeService' | 'stream' | 'subscribe';

async function startCutDoor(dir: string, index: number, mode: CutMode) {
  const path = join(dir, `${index}.sock`);
  let receivedBytes = 0;
  if (mode === 'absent') {
    return { path, receivedBytes: () => 0, close: async () => {} };
  }
  const server = createServer((socket) => {
    socket.on('error', () => {});
    if (mode === 'cut-at-connect') {
      socket.destroy();
      return;
    }
    socket.on('data', (chunk) => {
      receivedBytes += chunk.length;
      if (mode === 'cut-after-request') {
        setTimeout(() => socket.destroy(), 20);
      } else if (mode === 'half-answer') {
        socket.write(
          `HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: 900\r\n\r\n{"v":${LOCAL_API_VERSION},`,
        );
        setTimeout(() => socket.destroy(), 20);
      } else if (mode === 'half-stream') {
        socket.write(
          'HTTP/1.1 200 OK\r\ncontent-type: application/x-ndjson\r\ntransfer-encoding: chunked\r\n\r\n5\r\n{"v":\r\n',
        );
        setTimeout(() => socket.destroy(), 20);
      } else if (mode === '503') {
        const body = '{"error":{"code":"SERVICE_UNAVAILABLE","message":"stopping"}}';
        socket.end(
          `HTTP/1.1 503 Service Unavailable\r\ncontent-type: application/json\r\ncontent-length: ${body.length}\r\n\r\n${body}`,
        );
      } else if (mode === 'garbage') {
        const body = 'hello';
        socket.end(
          `HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: ${body.length}\r\n\r\n${body}`,
        );
      }
    });
  });
  await new Promise<void>((resolve, reject) => {
    server.once('error', reject);
    server.listen(path, () => resolve());
  });
  return {
    path,
    receivedBytes: () => receivedBytes,
    close: async () =>
      await new Promise<void>((resolve) => {
        server.close(() => resolve());
      }),
  };
}

async function runEntry(socketPath: string, kind: EntryKind): Promise<unknown> {
  const client = createWireClient({ socketPath });
  const source = {
    kind: 'service' as const,
    service: 'example.pay',
    revision: '1',
    operation: 'charge',
    payload: '{}',
  };
  try {
    if (kind === 'call') {
      return await client.call({
        to: 'worker',
        argv: ['charge'],
        stdin: null,
        timeoutMs: 2_000,
      });
    }
    if (kind === 'invokeService') {
      return await client.invokeService({
        to: 'worker',
        service: 'example.pay',
        revision: '1',
        operation: 'charge',
        payload: '{}',
        timeoutMs: 2_000,
      });
    }
    const feed =
      kind === 'stream'
        ? await client.stream({ to: 'worker', source, timeoutMs: 2_000 })
        : client.subscribe({ topic: 'example.events' });
    for await (const item of feed) return item;
    return 'ended';
  } finally {
    client.close();
  }
}

test('a dispatched local door request is never classified as safe to retry across any cut mode or client entry point', async () => {
  const dir = mkdtempSync('/tmp/wire-door-cut-');
  let seq = 0;
  const modes: readonly CutMode[] = [
    'absent',
    'cut-at-connect',
    'cut-after-request',
    'half-answer',
    'half-stream',
    '503',
    'garbage',
  ];
  const kinds: readonly EntryKind[] = ['call', 'invokeService', 'stream', 'subscribe'];
  try {
    for (const mode of modes) {
      for (const kind of kinds) {
        const door = await startCutDoor(dir, ++seq, mode);
        try {
          let thrown: unknown;
          try {
            const value = await runEntry(door.path, kind);
            throw new Error(
              `${mode}/${kind} unexpectedly returned ${JSON.stringify(value)}`,
            );
          } catch (error) {
            thrown = error;
          }
          const classified = classifyWireFailure(thrown);
          expect(classified, `${mode}/${kind} must classify`).not.toBeNull();
          if (door.receivedBytes() > 0) {
            expect(
              classified?.retry,
              `${mode}/${kind} sent ${door.receivedBytes()} bytes and must never be safe`,
            ).not.toBe('safe');
          }
          if (mode === 'absent' || mode === 'cut-at-connect') {
            expect(door.receivedBytes()).toBe(0);
            expect(classified?.permanence).toBe('transient');
            expect(classified?.retry).toBe('safe');
          } else if (mode === 'garbage') {
            expect(door.receivedBytes()).toBeGreaterThan(0);
            expect(classified?.permanence).toBe('permanent');
            expect(classified?.retry).toBe('do-not-retry');
          } else if (mode === 'cut-after-request' || mode === '503') {
            expect(door.receivedBytes()).toBeGreaterThan(0);
            expect(classified?.permanence).toBe('transient');
            expect(classified?.retry).toBe('idempotent-only');
          } else if (mode === 'half-answer') {
            expect(door.receivedBytes()).toBeGreaterThan(0);
            const expectedUnary = kind === 'call' || kind === 'invokeService';
            expect(classified?.permanence).toBe(
              expectedUnary ? 'transient' : 'permanent',
            );
            expect(classified?.retry).toBe(
              expectedUnary ? 'idempotent-only' : 'do-not-retry',
            );
          } else if (mode === 'half-stream') {
            expect(door.receivedBytes()).toBeGreaterThan(0);
            const expectedStream = kind === 'stream' || kind === 'subscribe';
            expect(classified?.permanence).toBe(
              expectedStream ? 'transient' : 'permanent',
            );
            expect(classified?.retry).toBe(
              expectedStream ? 'idempotent-only' : 'do-not-retry',
            );
          }
        } finally {
          await door.close();
        }
      }
    }
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
}, 20_000);
