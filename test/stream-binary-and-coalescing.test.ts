import { describe, expect, test } from 'bun:test';
import { createHash, randomBytes } from 'node:crypto';
import { chmodSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createRealtimeClient } from 'stitchkit';
import { bindUnixSocket } from 'stitchkit/files';
import { createWireClient } from '../packages/client/src/index.ts';
import { createServiceIngress } from '../packages/client/src/server.ts';
import { MAX_STREAM_CHUNK_BYTES } from '../packages/contracts/src/protocol/bounds.ts';
import { WIRE_PROTOCOL_VERSION } from '../packages/contracts/src/protocol/protocol-version.ts';
import {
  type StreamChunk,
  StreamChunkSchema,
  type StreamInvoke,
  type StreamLimits,
} from '../packages/contracts/src/protocol/stream.ts';
import { wireContract } from '../packages/contracts/src/realtime-contract.ts';
import { startBroker } from '../packages/runtime/src/broker/runtime.ts';
import { BrokerConfigSchema } from '../packages/runtime/src/config/broker.ts';
import { sha256 } from '../packages/runtime/src/config/io.ts';
import { NodeConfigSchema } from '../packages/runtime/src/config/node.ts';
import { startAgent } from '../packages/runtime/src/node/agent-application.ts';
import { StreamChunkCoalescer } from '../packages/runtime/src/node/stream-chunk-coalescer.ts';
import {
  ProducerSession,
  type ProducerTransport,
} from '../packages/runtime/src/node/stream-producer-session.ts';
import type {
  ServiceDispatch,
  ServiceExecutor,
} from '../packages/runtime/src/service/executor.ts';
import { loadLanePeer } from '../packages/runtime/src/transport/lane-peer.ts';
import { freePort, until } from './support.ts';

const encoder = new TextEncoder();
const decoder = new TextDecoder();

function makeInvoke(limits: StreamLimits): StreamInvoke {
  return {
    open: {
      streamId: crypto.randomUUID(),
      ts: new Date().toISOString(),
      from: 'caller',
      to: 'worker',
      source: {
        kind: 'service',
        service: 'example.pipe',
        revision: '1',
        operation: 'feed',
        payload: '{}',
      },
      timeoutMs: 30_000,
      requestedWindowBytes: limits.maxWindowBytes,
    },
    limits,
  };
}

function makeExecutor(
  body: ReadableStream<Uint8Array>,
  responseBytes: number,
): Pick<ServiceExecutor, 'openStream'> {
  return {
    openStream: async (call): Promise<ServiceDispatch> => ({
      accepted: true,
      response: new Response(body, { status: 200 }),
      resolved: {
        accepted: true,
        binding: {
          service: 'example.pipe',
          descriptorPath: '/unused/descriptor.json',
          socketPath: '/unused/owner.sock',
          endpointPath: '/invoke',
          maxInflight: 4,
          limits: { requestBytes: 1024, responseBytes, timeoutMs: 30_000 },
        },
        operation: {
          id: 'feed',
          path: '/feed',
          effect: 'read',
          limits: { requestBytes: 1024, responseBytes, timeoutMs: 30_000 },
          response: { kind: 'stream' },
        },
        effect: 'read',
        limits: {
          requestBytes: 1024,
          responseBytes,
          timeoutMs: 30_000,
          maxInflight: 4,
        },
        ingress: {
          v: 1,
          id: call.id,
          caller: call.from,
          service: call.service,
          revision: call.revision ?? '1',
          operation: call.operation,
          payload: call.payload,
        },
      },
      timedOut: () => false,
      lifetimeExpired: () => false,
      close: async () => {
        // tolerates: test stream may already be closed when cleanup cancels it
        await body.cancel().catch(() => {});
      },
    }),
  };
}

describe('StreamChunkCoalescer (no-timer small-chunk coalescing)', () => {
  test('flushes a single small chunk immediately when idle and coalesces up to maxChunkBytes while busy', async () => {
    let busy = false;
    const emitted: Array<{
      channel: string;
      bytes: Uint8Array;
      cursor: string | null;
    }> = [];
    const coalescer = new StreamChunkCoalescer(
      32_768,
      async (channel, bytes, cursor) => {
        emitted.push({ channel, bytes: new Uint8Array(bytes), cursor });
      },
      () => busy,
    );

    // Idle single small chunk goes out immediately with zero buffering.
    await coalescer.push('data', encoder.encode('line-1\n'), null);
    expect(emitted).toHaveLength(1);
    expect(decoder.decode(emitted[0]?.bytes)).toBe('line-1\n');

    // While a previous chunk is in flight (busy = true), 4 x 8 KiB coalesce into one 32 KiB chunk.
    busy = true;
    const p0 = new Uint8Array(8_192).fill(0x11);
    const p1 = new Uint8Array(8_192).fill(0x22);
    const p2 = new Uint8Array(8_192).fill(0x33);
    const p3 = new Uint8Array(8_192).fill(0x44);
    await coalescer.push('data', p0, null);
    await coalescer.push('data', p1, null);
    await coalescer.push('data', p2, null);
    expect(emitted).toHaveLength(1);
    expect(coalescer.hasBuffered()).toBe(true);

    await coalescer.push('data', p3, null);
    expect(emitted).toHaveLength(2);
    expect(emitted[1]?.bytes.byteLength).toBe(32_768);
    expect(emitted[1]?.bytes[0]).toBe(0x11);
    expect(emitted[1]?.bytes[8_192]).toBe(0x22);
    expect(emitted[1]?.bytes[16_384]).toBe(0x33);
    expect(emitted[1]?.bytes[24_576]).toBe(0x44);
    expect(coalescer.hasBuffered()).toBe(false);
  });

  test('never merges across cursor frames or across stdout/stderr channels', async () => {
    const emitted: Array<{
      channel: string;
      bytes: number;
      cursor: string | null;
    }> = [];
    const coalescer = new StreamChunkCoalescer(
      32_768,
      async (channel, bytes, cursor) => {
        emitted.push({ channel, bytes: bytes.byteLength, cursor });
      },
      () => true,
    );

    // Two full 8 KiB stdout reads stay buffered until stdout switches to stderr.
    await coalescer.push('stdout', new Uint8Array(8_192).fill(1), null);
    await coalescer.push('stdout', new Uint8Array(8_192).fill(2), null);
    await coalescer.push('stderr', new Uint8Array(8_192).fill(3), null);
    expect(emitted).toEqual([{ channel: 'stdout', bytes: 16_384, cursor: null }]);

    // A cursor-bearing frame flushes buffered stderr first and emits itself intact with its cursor.
    await coalescer.push('stdout', encoder.encode('framed-1'), 'cur-1');
    expect(emitted).toEqual([
      { channel: 'stdout', bytes: 16_384, cursor: null },
      { channel: 'stderr', bytes: 8_192, cursor: null },
      { channel: 'stdout', bytes: 8, cursor: 'cur-1' },
    ]);
    expect(coalescer.hasBuffered()).toBe(false);
  });

  test('ProducerSession sends 1 KB / 3 KB lines and a 20 KB message without waiting for ACKs, while coalescing 8 KiB bulk reads to 32 KiB', async () => {
    const limits: StreamLimits = {
      maxChunkBytes: 32_768,
      maxWindowBytes: 256 * 1024,
      maxStreamBytes: 4 * 1024 * 1024,
      slowConsumerTimeoutMs: 10_000,
    };
    const msg20kGate = Promise.withResolvers<void>();
    const bulkGate = Promise.withResolvers<void>();
    const stream = new ReadableStream<Uint8Array>({
      async start(controller) {
        // 1) Messages under 8 KiB (1 000 B and 3 000 B, totaling 14 KB in flight) must EVERY ONE
        // dispatch immediately even while ALL prior ACKs remain pending.
        for (const size of [1_000, 1_000, 3_000, 3_000, 3_000, 3_000]) {
          controller.enqueue(new Uint8Array(size).fill(0x41));
          await Bun.sleep(2);
        }
        await msg20kGate.promise;
        // 2) A 20 KiB message arriving across macOS 8 KiB socket reads (8 192 + 8 192 + 4 096):
        // the trailing short read (< 8 192) flushes the entire 20 480 B message as one chunk
        // immediately without waiting for any ACK.
        controller.enqueue(new Uint8Array(8_192).fill(0x51));
        await Bun.sleep(2);
        controller.enqueue(new Uint8Array(8_192).fill(0x52));
        await Bun.sleep(2);
        controller.enqueue(new Uint8Array(4_096).fill(0x53));
        await bulkGate.promise;
        // 3) Bulk 8 KiB stream while ACKs remain pending coalesces 4 x 8 KiB -> 32 KiB, and
        // flushes the trailing 8 KiB remainder once ACKs settle / EOF.
        for (let i = 0; i < 5; i += 1) {
          controller.enqueue(new Uint8Array(8_192).fill(0xb0 + i));
          await Bun.sleep(2);
        }
        controller.close();
      },
    });

    const sent: StreamChunk[] = [];
    const acks: Array<
      ReturnType<typeof Promise.withResolvers<{ ok: boolean; detail: string }>>
    > = [];
    const transport: ProducerTransport = {
      chunk: (chunk) => {
        sent.push(chunk);
        const d = Promise.withResolvers<{ ok: boolean; detail: string }>();
        acks.push(d);
        return d.promise;
      },
      end: async () => ({ ok: true, detail: '' }),
      error: async () => ({ ok: true, detail: '' }),
    };

    const session = new ProducerSession(
      makeInvoke(limits),
      null,
      makeExecutor(stream, limits.maxStreamBytes),
      transport,
      () => {},
      () => {},
    );
    const runPromise = session.run();
    session.addCredit(limits.maxWindowBytes);

    // 1) All six 1 KB / 3 KB messages dispatch BEFORE ANY ACK resolves (zero RTT stall).
    expect(await until(() => sent.length === 6)).toBe(true);
    expect(acks).toHaveLength(6);
    expect(sent.map((c) => c.bytes)).toEqual([1_000, 1_000, 3_000, 3_000, 3_000, 3_000]);

    // 2) 20 KiB message (8192 + 8192 + 4096) arrives intact as ONE 20 480 B chunk BEFORE ANY ACK!
    msg20kGate.resolve();
    expect(await until(() => sent.length === 7)).toBe(true);
    expect(sent[6]?.bytes).toBe(20_480);

    // 3) Bulk 5 x 8 KiB coalesces the first 4 into one 32 KiB chunk while ACKs are still pending.
    // The end of the source sends the last 8 KiB right after it, so both may be there at the first look.
    bulkGate.resolve();
    expect(await until(() => sent.length >= 8)).toBe(true);
    expect(sent[7]?.bytes).toBe(32_768);

    // Resolve all ACKs so the trailing 8 KiB remainder flushes and the session finishes cleanly.
    const expectedTotal = 14_000 + 20_480 + 40_960;
    for (;;) {
      const pending = acks.shift();
      if (pending !== undefined) pending.resolve({ ok: true, detail: '' });
      if (
        sent.reduce((sum, c) => sum + c.bytes, 0) === expectedTotal &&
        acks.length === 0
      ) {
        break;
      }
      await Bun.sleep(5);
    }
    await runPromise;
    expect(sent.map((c) => c.bytes)).toEqual([
      1_000, 1_000, 3_000, 3_000, 3_000, 3_000, 20_480, 32_768, 8_192,
    ]);
  });
});

describe('protocol 2 raw binary StreamChunk and protocol 1 <-> 2 compatibility', () => {
  test('StreamChunkSchema enforces exact byte bounds on raw chunks and keeps base64 validation', () => {
    const base = {
      streamId: crypto.randomUUID(),
      from: 'worker',
      seq: 0,
      channel: 'data' as const,
      cursor: null,
    };

    const rawBytes = new Uint8Array([1, 2, 3, 4]);
    expect(
      StreamChunkSchema.safeParse({
        ...base,
        encoding: 'raw',
        data: rawBytes,
        bytes: 4,
      }).success,
    ).toBe(true);

    // Mismatched declared byte count rejected.
    expect(
      StreamChunkSchema.safeParse({
        ...base,
        encoding: 'raw',
        data: rawBytes,
        bytes: 5,
      }).success,
    ).toBe(false);

    // Oversized raw chunk rejected.
    expect(
      StreamChunkSchema.safeParse({
        ...base,
        encoding: 'raw',
        data: new Uint8Array(MAX_STREAM_CHUNK_BYTES + 1),
        bytes: MAX_STREAM_CHUNK_BYTES + 1,
      }).success,
    ).toBe(false);

    // Protocol-1 base64 chunk remains accepted and validated.
    expect(
      StreamChunkSchema.safeParse({
        ...base,
        encoding: 'base64',
        data: Buffer.from(rawBytes).toString('base64'),
        bytes: 4,
      }).success,
    ).toBe(true);
    expect(
      StreamChunkSchema.safeParse({
        ...base,
        encoding: 'base64',
        data: 'AR==',
        bytes: 1,
      }).success,
    ).toBe(false);
  });

  test('streams transfer exact bytes bidirectionally between protocol 1 and protocol 2 peers through a live broker', async () => {
    const port = await freePort();
    const brokerUrl = `http://127.0.0.1:${port}`;
    const tokens = {
      p2Producer: 'a'.repeat(40),
      p2Consumer: 'b'.repeat(40),
      p1Peer: 'c'.repeat(40),
    };
    const dir = mkdtempSync(join(tmpdir(), 'sw-p12-'));
    chmodSync(dir, 0o700);
    const broker = await startBroker(
      BrokerConfigSchema.parse({
        host: '127.0.0.1',
        port,
        nodes: [
          { id: 'p2-producer', tokenSha256s: [sha256(tokens.p2Producer)] },
          { id: 'p2-consumer', tokenSha256s: [sha256(tokens.p2Consumer)] },
          { id: 'p1-peer', tokenSha256s: [sha256(tokens.p1Peer)] },
        ],
        serviceGrants: [
          {
            caller: 'p1-peer',
            target: 'p2-producer',
            service: 'example.bin',
            scope: { kind: 'service-read' },
          },
          {
            caller: 'p2-consumer',
            target: 'p1-peer',
            service: 'example.bin',
            scope: { kind: 'service-read' },
          },
          {
            caller: 'p2-consumer',
            target: 'p2-producer',
            service: 'example.bin',
            scope: { kind: 'service-read' },
          },
        ],
        auditPath: join(dir, 'broker-audit.ndjson'),
      }),
    );

    const payload = randomBytes(96 * 1024 + 137);
    const expectedSha = createHash('sha256').update(payload).digest('hex');

    const descriptor = {
      service: 'example.bin',
      revision: '1',
      maxInflight: 4,
      operations: [
        {
          id: 'blob',
          path: '/blob',
          effect: 'read' as const,
          limits: { requestBytes: 1024, responseBytes: 1024 * 1024, timeoutMs: 10_000 },
          response: { kind: 'stream' as const, lifetimeMs: 60_000 },
        },
      ],
    };
    const descriptorPath = join(dir, 'descriptor.json');
    const ownerSocket = join(dir, 'owner.sock');
    const producerSocket = join(dir, 'producer.sock');
    const consumerSocket = join(dir, 'consumer.sock');
    writeFileSync(descriptorPath, JSON.stringify(descriptor), { mode: 0o600 });

    const ownerServer = await bindUnixSocket({ path: ownerSocket, mode: 0o600 }, (unix) =>
      Bun.serve({
        unix,
        fetch: createServiceIngress({
          descriptor,
          handler: () => new Response(payload, { status: 200 }),
        }),
      }),
    );

    const producerAgent = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'p2-producer',
        brokers: [{ id: 'primary', url: brokerUrl, token: tokens.p2Producer }],
        agentSocket: producerSocket,
        services: {
          bindings: [
            {
              service: 'example.bin',
              descriptorPath,
              socketPath: ownerSocket,
              endpointPath: '/invoke',
              maxInflight: 4,
              limits: { requestBytes: 1024, responseBytes: 65_536, timeoutMs: 10_000 },
              streamLimits: { responseBytes: 1024 * 1024, lifetimeMs: 60_000 },
            },
          ],
          grants: [
            {
              caller: 'p1-peer',
              target: 'p2-producer',
              service: 'example.bin',
              scope: { kind: 'service-read' },
            },
            {
              caller: 'p2-consumer',
              target: 'p2-producer',
              service: 'example.bin',
              scope: { kind: 'service-read' },
            },
          ],
        },
      }),
    );
    const consumerAgent = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'p2-consumer',
        brokers: [{ id: 'primary', url: brokerUrl, token: tokens.p2Consumer }],
        agentSocket: consumerSocket,
      }),
    );

    // Simulated protocol-1 (0.70.0) peer that both calls p2-producer and serves p2-consumer with base64 chunks.
    const p1ReceivedChunks: StreamChunk[] = [];
    const p1Ended = Promise.withResolvers<void>();
    const p1Client = createRealtimeClient(wireContract, {
      peers: { client: loadLanePeer },
      url: brokerUrl,
      auth: () => ({
        nodeId: 'p1-peer',
        token: tokens.p1Peer,
        serves: true,
        version: '0.70.0',
        protocolVersion: 1,
      }),
      withCredentials: false,
      transports: ['websocket'],
      onRejected: () => {},
      onConnectError: () => {},
    });
    const p1Connected = Promise.withResolvers<void>();
    p1Client.on('broker:welcome', () => p1Connected.resolve());
    p1Client.on('stream:chunk', (chunk) => {
      p1ReceivedChunks.push(chunk);
    });
    p1Client.on('stream:end', () => p1Ended.resolve());
    p1Client.on('stream:invoke', (invoke) => {
      const streamId = invoke.open.streamId;
      let offset = 0;
      let seq = 0;
      const onWindow = (win: { streamId: string; creditBytes: number }) => {
        if (win.streamId !== streamId) return;
        let budget = win.creditBytes;
        while (offset < payload.byteLength && budget > 0) {
          const sliceSize = Math.min(16_384, payload.byteLength - offset, budget);
          const slice = payload.subarray(offset, offset + sliceSize);
          offset += sliceSize;
          budget -= sliceSize;
          p1Client.emit(
            'stream:chunk',
            {
              streamId,
              from: 'p1-peer',
              seq,
              channel: 'data',
              encoding: 'base64',
              data: Buffer.from(slice).toString('base64'),
              bytes: slice.byteLength,
              cursor: null,
            },
            () => {},
          );
          seq += 1;
        }
        if (offset >= payload.byteLength) {
          p1Client.emit(
            'stream:end',
            {
              streamId,
              from: 'p1-peer',
              lastSeq: seq - 1,
              code: 0,
              reason: 'completed',
              cursor: null,
            },
            () => {},
          );
        }
      };
      p1Client.on('stream:window', onWindow);
    });
    p1Client.connect();

    // Also attach a protocol-2 raw spy to confirm p2 -> p2 delivers `encoding: 'raw'`.
    const p2SpyChunks: StreamChunk[] = [];
    const p2SpyEnded = Promise.withResolvers<void>();
    const p2Spy = createRealtimeClient(wireContract, {
      peers: { client: loadLanePeer },
      url: brokerUrl,
      auth: () => ({
        nodeId: 'p2-consumer',
        token: tokens.p2Consumer,
        serves: false,
        version: '0.71.0',
        protocolVersion: WIRE_PROTOCOL_VERSION,
      }),
      withCredentials: false,
      transports: ['websocket'],
      onRejected: () => {},
      onConnectError: () => {},
    });
    const p2SpyConnected = Promise.withResolvers<void>();
    p2Spy.on('broker:welcome', () => p2SpyConnected.resolve());
    p2Spy.on('stream:chunk', (chunk) => p2SpyChunks.push(chunk));
    p2Spy.on('stream:end', () => p2SpyEnded.resolve());
    p2Spy.connect();

    try {
      await Promise.all([p1Connected.promise, p2SpyConnected.promise]);
      using consumerClient = createWireClient({ socketPath: consumerSocket });
      expect(
        await until(async () => {
          const st = await consumerClient.status();
          return (
            st.connected &&
            st.nodes.some((n) => n.nodeId === 'p2-producer' && n.online) &&
            st.nodes.some((n) => n.nodeId === 'p1-peer' && n.online)
          );
        }),
      ).toBe(true);

      // 1) Direction A: protocol-2 producer -> protocol-1 consumer MUST downgrade to base64.
      const streamIdA = crypto.randomUUID();
      const admA = await new Promise<{ accepted: boolean }>((resolve) => {
        p1Client.emit(
          'stream:open',
          {
            streamId: streamIdA,
            ts: new Date().toISOString(),
            from: 'p1-peer',
            to: 'p2-producer',
            source: {
              kind: 'service',
              service: 'example.bin',
              revision: '1',
              operation: 'blob',
              payload: '{}',
            },
            timeoutMs: 10_000,
            requestedWindowBytes: 256 * 1024,
          },
          resolve,
        );
      });
      expect(admA.accepted).toBe(true);
      await new Promise((resolve) =>
        p1Client.emit(
          'stream:window',
          { streamId: streamIdA, from: 'p1-peer', creditBytes: 256 * 1024 },
          resolve,
        ),
      );
      await p1Ended.promise;
      expect(p1ReceivedChunks.length).toBeGreaterThan(0);
      expect(p1ReceivedChunks.every((c) => c.encoding === 'base64')).toBe(true);
      const p1Hash = createHash('sha256');
      for (const c of p1ReceivedChunks) {
        if (c.encoding !== 'base64')
          throw new Error('expected base64 for protocol-1 peer');
        p1Hash.update(Buffer.from(c.data, 'base64'));
      }
      expect(p1Hash.digest('hex')).toBe(expectedSha);

      // 2) Direction B: protocol-1 producer (base64) -> protocol-2 consumer via local door.
      const p2Hash = createHash('sha256');
      for await (const item of consumerClient.stream({
        to: 'p1-peer',
        source: {
          kind: 'service',
          service: 'example.bin',
          revision: '1',
          operation: 'blob',
          payload: '{}',
        },
        timeoutMs: 10_000,
      })) {
        if (item.kind === 'chunk') p2Hash.update(item.data);
        if (item.kind === 'error') throw new Error(item.frame.detail);
      }
      expect(p2Hash.digest('hex')).toBe(expectedSha);

      // 3) Direction C: protocol-2 producer -> protocol-2 consumer carries `encoding: 'raw'` on wire.
      const streamIdC = crypto.randomUUID();
      const admC = await new Promise<{ accepted: boolean }>((resolve) => {
        p2Spy.emit(
          'stream:open',
          {
            streamId: streamIdC,
            ts: new Date().toISOString(),
            from: 'p2-consumer',
            to: 'p2-producer',
            source: {
              kind: 'service',
              service: 'example.bin',
              revision: '1',
              operation: 'blob',
              payload: '{}',
            },
            timeoutMs: 10_000,
            requestedWindowBytes: 256 * 1024,
          },
          resolve,
        );
      });
      expect(admC.accepted).toBe(true);
      await new Promise((resolve) =>
        p2Spy.emit(
          'stream:window',
          { streamId: streamIdC, from: 'p2-consumer', creditBytes: 256 * 1024 },
          resolve,
        ),
      );
      await p2SpyEnded.promise;
      expect(p2SpyChunks.length).toBeGreaterThan(0);
      expect(p2SpyChunks.every((c) => c.encoding === 'raw')).toBe(true);
      const p2SpyHash = createHash('sha256');
      for (const c of p2SpyChunks) {
        if (c.encoding !== 'raw') throw new Error('expected raw for protocol-2 peer');
        p2SpyHash.update(c.data);
      }
      expect(p2SpyHash.digest('hex')).toBe(expectedSha);
    } finally {
      p1Client.disconnect();
      p2Spy.disconnect();
      await Promise.all([consumerAgent.stop(), producerAgent.stop(), broker.stop()]);
      ownerServer.stop(true);
      rmSync(dir, { recursive: true, force: true });
    }
  });
});
