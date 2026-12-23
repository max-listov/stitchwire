import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { cpus, tmpdir } from 'node:os';
import { join } from 'node:path';
import { bindUnixSocket } from 'stitchkit/files';
import { z } from 'zod';
import { createWireClient } from '../packages/client/src/index.ts';
import type { EventPublish } from '../packages/contracts/src/protocol/event.ts';
import type { ServiceGrant } from '../packages/contracts/src/service/policy-schema.ts';
import { EventSubscriptions } from '../packages/runtime/src/broker/event-subscriptions.ts';
import { startBroker } from '../packages/runtime/src/broker/runtime.ts';
import { BrokerConfigSchema } from '../packages/runtime/src/config/broker.ts';
import { NodeConfigSchema } from '../packages/runtime/src/config/node.ts';
import { startAgent } from '../packages/runtime/src/node/agent-application.ts';
import { authorizeServiceRoute } from '../packages/runtime/src/service/policy.ts';
import { laneCodec } from '../packages/runtime/src/transport/lane-codec.ts';
import { brokerConfig, freePort, until, waitConnected } from '../test/support.ts';
import { delayedRelay } from './bench-delay-relay.ts';
import { median } from './bench-stats.ts';

/**
 * Reproducible mixed throughput benchmark covering unary RPC, streams (local and simulated WAN),
 * ordered events (local and simulated WAN), multi-broker latency routing, and broker hot-path
 * scaling. Synthetic local workloads only; no live fleet hosts or credentials.
 */
const root = await mkdtemp(join(tmpdir(), 'wire-throughput-bench-'));
const token = 't'.repeat(40);
const emit = (row: Record<string, unknown>): void => console.log(JSON.stringify(row));
const OwnerRequestSchema = z.object({ operation: z.string() });

function percentile(sorted: readonly number[], p: number): number {
  if (sorted.length === 0) return Number.NaN;
  return (
    sorted[Math.min(sorted.length - 1, Math.max(0, Math.ceil(sorted.length * p) - 1))] ??
    Number.NaN
  );
}

async function runPool(
  total: number,
  concurrency: number,
  fn: (index: number) => Promise<void>,
): Promise<void> {
  let cursor = 0;
  const workers = Array.from({ length: concurrency }, async (): Promise<void> => {
    while (true) {
      const i = cursor++;
      if (i >= total) return;
      await fn(i);
    }
  });
  await Promise.all(workers);
}

try {
  emit({
    benchmark: 'environment',
    bun: Bun.version,
    platform: process.platform,
    arch: process.arch,
    cpu: cpus()[0]?.model,
    rssBytes: process.memoryUsage().rss,
  });

  // 1. Unary RPC matrix + self-loopback + local streams + local ordered events
  const descriptorPath = join(root, 'descriptor.json');
  const ownerPath = join(root, 'owner.sock');
  const bodies: Record<'1k' | '64k' | '512k', string> = {
    '1k': JSON.stringify({ v: 'a'.repeat(1000) }),
    '64k': JSON.stringify({ v: 'b'.repeat(65_000) }),
    '512k': JSON.stringify({ v: 'c'.repeat(520_000) }),
  };
  const streamChunk6k = new Uint8Array(6_553).fill(0x58); // ~6.4 KiB HTTP chunks, 160 chunks ~= 1 MiB
  const limits = { requestBytes: 65_536, responseBytes: 1_048_576, timeoutMs: 30_000 };
  const grants: ServiceGrant[] = [
    {
      caller: 'reader',
      target: 'worker',
      service: 'example.bench',
      scope: { kind: 'service-read' },
    },
    {
      caller: 'worker',
      target: 'worker',
      service: 'example.bench',
      scope: { kind: 'service-read' },
    },
  ];
  await writeFile(
    descriptorPath,
    JSON.stringify({
      service: 'example.bench',
      revision: '1',
      maxInflight: 32,
      operations: [
        {
          id: 'read-1k',
          path: '/read-1k',
          effect: 'read',
          limits,
          response: { kind: 'unary' },
        },
        {
          id: 'read-64k',
          path: '/read-64k',
          effect: 'read',
          limits,
          response: { kind: 'unary' },
        },
        {
          id: 'read-512k',
          path: '/read-512k',
          effect: 'read',
          limits,
          response: { kind: 'unary' },
        },
        {
          id: 'stream-1m',
          path: '/stream-1m',
          effect: 'read',
          limits,
          response: { kind: 'stream', lifetimeMs: 15_000, idleTimeoutMs: 5_000 },
        },
        {
          id: 'stream-256k',
          path: '/stream-256k',
          effect: 'read',
          limits,
          response: { kind: 'stream', lifetimeMs: 25_000, idleTimeoutMs: 5_000 },
        },
      ],
    }),
  );

  const owner = bindUnixSocket({ path: ownerPath, mode: 0o600 }, (unix) =>
    Bun.serve({
      unix,
      async fetch(req: Request): Promise<Response> {
        const parsed = OwnerRequestSchema.safeParse(await req.json());
        if (!parsed.success) return Response.json({ error: 'invalid' }, { status: 400 });
        const body = parsed.data;
        if (body.operation === 'read-1k')
          return new Response(bodies['1k'], {
            headers: { 'content-type': 'application/json' },
          });
        if (body.operation === 'read-64k')
          return new Response(bodies['64k'], {
            headers: { 'content-type': 'application/json' },
          });
        if (body.operation === 'read-512k')
          return new Response(bodies['512k'], {
            headers: { 'content-type': 'application/json' },
          });
        if (body.operation === 'stream-1m' || body.operation === 'stream-256k') {
          const target = body.operation === 'stream-1m' ? 1_024 * 1_024 : 256 * 1_024;
          const stream = new ReadableStream<Uint8Array>({
            start(controller) {
              let sent = 0;
              while (sent < target) {
                const slice = streamChunk6k.subarray(
                  0,
                  Math.min(streamChunk6k.byteLength, target - sent),
                );
                controller.enqueue(slice);
                sent += slice.byteLength;
              }
              controller.close();
            },
          });
          return new Response(stream, {
            headers: { 'content-type': 'application/octet-stream' },
          });
        }
        return Response.json({ error: 'unknown' }, { status: 404 });
      },
    }),
  );

  const topics = {
    'bench.ordered': {
      producer: 'worker',
      subscribers: ['reader'],
      delivery: 'ordered' as const,
      maxEventBytes: 65_536,
      maxEventsPerSecond: 1000,
      queueDepth: 512,
      subscriberIdleMs: 15_000,
    },
    'bench.latest': {
      producer: 'worker',
      subscribers: ['reader'],
      delivery: 'latest-wins' as const,
      maxEventBytes: 65_536,
      maxEventsPerSecond: 1000,
      queueDepth: 64,
      subscriberIdleMs: 15_000,
    },
  };

  const port = freePort();
  const broker = await startBroker(
    brokerConfig(
      { reader: token, worker: token },
      {
        port,
        serviceGrants: grants,
        topics,
        auditPath: join(root, 'broker-audit.jsonl'),
        capabilities: {
          worker: [{ operation: 'publish', targets: ['worker'] }],
          reader: [
            { operation: 'stream', targets: ['worker'] },
            { operation: 'subscribe', targets: ['worker'] },
          ],
        },
      },
    ),
  );
  const brokers = [{ id: 'primary', url: `http://127.0.0.1:${port}`, token }];
  const workerPath = join(root, 'worker.sock');
  const readerPath = join(root, 'reader.sock');
  const worker = await startAgent(
    NodeConfigSchema.parse({
      nodeId: 'worker',
      brokers,
      agentSocket: workerPath,
      admission: { maxPublishesPerMinute: 60_000 },
      streams: {
        'bulk-zero': {
          bin: '/bin/dd',
          argv: ['if=/dev/zero', 'bs=32768', 'count=128', 'status=none'],
          timeoutMs: 30_000,
          maxBytes: 8 * 1024 * 1024,
        },
      },
      events: { publish: ['bench.ordered', 'bench.latest'] },
      services: {
        grants,
        bindings: [
          {
            service: 'example.bench',
            descriptorPath,
            socketPath: ownerPath,
            endpointPath: '/invoke',
            maxInflight: 32,
            limits,
          },
        ],
      },
    }),
  );
  const reader = await startAgent(
    NodeConfigSchema.parse({
      nodeId: 'reader',
      brokers,
      agentSocket: readerPath,
      events: { subscribe: ['bench.ordered', 'bench.latest'] },
    }),
  );

  try {
    await waitConnected(worker, reader);
    using readerClient = createWireClient({
      socketPath: readerPath,
      maxConcurrentRequests: 64,
    });
    using workerClient = createWireClient({
      socketPath: workerPath,
      maxConcurrentRequests: 64,
    });

    const measureUnary = async (
      name: string,
      client: typeof readerClient,
      operation: 'read-1k' | 'read-64k' | 'read-512k',
      total: number,
      concurrency: number,
    ): Promise<void> => {
      const times: number[] = [];
      let ok = 0;
      let capacity = 0;
      let otherFailures = 0;
      let payloadBytes = 0;
      const cpuStart = process.cpuUsage();
      const started = performance.now();
      await runPool(total, concurrency, async () => {
        const t0 = performance.now();
        const res = await client.invokeService({
          to: 'worker',
          service: 'example.bench',
          revision: '1',
          operation,
          payload: '{}',
          timeoutMs: 15_000,
        });
        const dt = performance.now() - t0;
        if (res.outcome.status === 'response') {
          ok += 1;
          payloadBytes += Buffer.byteLength(res.outcome.payload);
          times.push(dt);
        } else if (res.outcome.code === 'capacity') capacity += 1;
        else otherFailures += 1;
      });
      const elapsedMs = performance.now() - started;
      const spent = process.cpuUsage(cpuStart);
      times.sort((a, b) => a - b);
      const [rStatus, wStatus] = await Promise.all([
        readerClient.status(),
        workerClient.status(),
      ]);
      emit({
        benchmark: name,
        operation,
        total,
        concurrency,
        ok,
        capacity,
        otherFailures,
        p50Ms: percentile(times, 0.5),
        p95Ms: percentile(times, 0.95),
        reqPerSec: (ok * 1000) / elapsedMs,
        mibPerSec: payloadBytes / (1024 * 1024) / (elapsedMs / 1000),
        cpuUsPerCall: ok > 0 ? (spent.user + spent.system) / ok : null,
        callerAuditDropped: rStatus.serviceAudit?.dropped ?? null,
        targetAuditDropped: wStatus.serviceAudit?.dropped ?? null,
      });
    };

    // Warmup
    await measureUnary('warmup', readerClient, 'read-1k', 20, 4);
    await measureUnary('unary-broker-1k-c1', readerClient, 'read-1k', 100, 1);
    await measureUnary('unary-broker-1k-c8', readerClient, 'read-1k', 160, 8);
    await measureUnary('unary-broker-1k-c16', readerClient, 'read-1k', 160, 16);
    await measureUnary('unary-broker-64k-c8', readerClient, 'read-64k', 80, 8);
    await measureUnary('unary-broker-512k-c8', readerClient, 'read-512k', 40, 8);
    await measureUnary('unary-loopback-1k-c1', workerClient, 'read-1k', 100, 1);
    await measureUnary('unary-loopback-1k-c16', workerClient, 'read-1k', 160, 16);
    await measureUnary('unary-loopback-64k-c8', workerClient, 'read-64k', 80, 8);

    // Local streams (profile 4 MiB + service 1 MiB)
    const measureStream = async (
      name: string,
      client: typeof readerClient,
      request: Parameters<typeof readerClient.stream>[0],
      rounds: number,
    ): Promise<void> => {
      const mibPerSecs: number[] = [];
      let lastChunks = 0;
      let lastBytes = 0;
      for (let r = 0; r < rounds; r++) {
        const started = performance.now();
        let bytes = 0;
        let chunks = 0;
        for await (const item of client.stream(request)) {
          if (item.kind === 'chunk') {
            bytes += item.data.byteLength;
            chunks += 1;
          } else if (item.kind === 'error') {
            throw new Error(`stream failed: ${item.frame.detail}`);
          }
        }
        const sec = (performance.now() - started) / 1000;
        mibPerSecs.push(bytes / (1024 * 1024) / sec);
        lastChunks = chunks;
        lastBytes = bytes;
      }
      emit({
        benchmark: name,
        rounds,
        bytes: lastBytes,
        chunks: lastChunks,
        medianMibPerSec: median(mibPerSecs),
        samplesMibPerSec: mibPerSecs,
      });
    };

    await measureStream(
      'stream-profile-4m-local',
      readerClient,
      { to: 'worker', profile: 'bulk-zero', timeoutMs: 30_000 },
      3,
    );
    await measureStream(
      'stream-service-1m-local',
      readerClient,
      {
        to: 'worker',
        source: {
          kind: 'service',
          service: 'example.bench',
          revision: '1',
          operation: 'stream-1m',
          payload: '{}',
        },
        timeoutMs: 15_000,
      },
      3,
    );

    // Ordered events: producer publishes sequentially in strict seq order; reader drains concurrently.
    const measureEvents = async (
      name: string,
      pubClient: typeof workerClient,
      subClient: typeof readerClient,
      count: number,
    ): Promise<void> => {
      const sub = subClient.subscribe({ topic: 'bench.ordered', lifecycle: true });
      while (true) {
        const next = await sub.next();
        if (next.done) throw new Error('subscription closed before ready');
        if (next.value.kind === 'error')
          throw new Error(`subscription error: ${next.value.frame.detail}`);
        if (
          next.value.kind === 'subscription' &&
          next.value.frame.subscriptionState === 'ready'
        )
          break;
      }
      const bootId = crypto.randomUUID();
      const payload = 'e'.repeat(1024);
      let delivered = 0;
      let target = count;
      const started = performance.now();
      const readerDone = (async () => {
        while (delivered < target) {
          const next = await sub.next();
          if (next.done) break;
          if (next.value.kind === 'error')
            throw new Error(`subscription error: ${next.value.frame.detail}`);
          if (next.value.kind === 'event') delivered += 1;
        }
      })();
      let published = 0;
      for (let index = 0; index < count; index++) {
        const res = await pubClient.publish({
          topic: 'bench.ordered',
          bootId,
          seq: index + 1,
          data: payload,
        });
        if (res.ok) published += 1;
      }
      target = published;
      const pubMs = performance.now() - started;
      await readerDone;
      const e2eMs = performance.now() - started;
      await sub.return?.();
      const pubStatus = await pubClient.status();
      emit({
        benchmark: name,
        count,
        published,
        delivered,
        pubPerSec: (published * 1000) / pubMs,
        e2eDeliveredPerSec: (delivered * 1000) / e2eMs,
        publicationAuditDropped: pubStatus.publicationAudit?.dropped ?? null,
      });
    };

    await measureEvents('events-ordered-1k-local', workerClient, readerClient, 200);

    // 2. Simulated WAN (65 ms RTT = 32.5 ms one-way) for streams & ordered events.
    // Producer connects through 65 ms WAN for stream tests; an additional local producer tests pure
    // broker->subscriber WAN event delivery without producer publish RTT masking delivery rate.
    const wanWorkerPath = join(root, 'wan-worker.sock');
    const wanLocalPubPath = join(root, 'wan-local-pub.sock');
    const wanReaderPath = join(root, 'wan-reader.sock');
    const wanBrokerPort = freePort();
    const wanBroker = await startBroker(
      brokerConfig(
        { reader: token, worker: token, localpub: token },
        {
          port: wanBrokerPort,
          serviceGrants: grants,
          topics: {
            'bench.ordered': {
              ...topics['bench.ordered'],
              producer: 'localpub',
            },
          },
          auditPath: join(root, 'wan-broker-audit.jsonl'),
          capabilities: {
            localpub: [{ operation: 'publish', targets: ['localpub'] }],
            reader: [
              { operation: 'stream', targets: ['worker'] },
              { operation: 'subscribe', targets: ['localpub'] },
            ],
          },
        },
      ),
    );
    const wanLink = await delayedRelay(wanBrokerPort, 32.5);
    const wanWorker = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'worker',
        brokers: [{ id: 'wan', url: `http://127.0.0.1:${wanLink.port}`, token }],
        agentSocket: wanWorkerPath,
        admission: { maxPublishesPerMinute: 60_000 },
        streams: {
          'bulk-1m': {
            bin: '/bin/dd',
            argv: ['if=/dev/zero', 'bs=32768', 'count=32', 'status=none'],
            timeoutMs: 30_000,
            maxBytes: 4 * 1024 * 1024,
          },
        },
        services: {
          grants,
          bindings: [
            {
              service: 'example.bench',
              descriptorPath,
              socketPath: ownerPath,
              endpointPath: '/invoke',
              maxInflight: 32,
              limits,
            },
          ],
        },
      }),
    );
    const wanLocalPub = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'localpub',
        brokers: [{ id: 'local', url: `http://127.0.0.1:${wanBrokerPort}`, token }],
        agentSocket: wanLocalPubPath,
        admission: { maxPublishesPerMinute: 60_000 },
        events: { publish: ['bench.ordered'] },
      }),
    );
    const wanReader = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'reader',
        brokers: [{ id: 'wan', url: `http://127.0.0.1:${wanLink.port}`, token }],
        agentSocket: wanReaderPath,
        events: { subscribe: ['bench.ordered'] },
      }),
    );
    try {
      await waitConnected(wanWorker, wanLocalPub, wanReader);
      using wanReaderClient = createWireClient({ socketPath: wanReaderPath });
      using wanLocalPubClient = createWireClient({ socketPath: wanLocalPubPath });
      await measureStream(
        'stream-profile-1m-wan65ms',
        wanReaderClient,
        { to: 'worker', profile: 'bulk-1m', timeoutMs: 30_000 },
        2,
      );
      await measureStream(
        'stream-service-256k-wan65ms',
        wanReaderClient,
        {
          to: 'worker',
          source: {
            kind: 'service',
            service: 'example.bench',
            revision: '1',
            operation: 'stream-256k',
            payload: '{}',
          },
          timeoutMs: 25_000,
        },
        1,
      );
      await measureEvents(
        'events-ordered-1k-wan65ms',
        wanLocalPubClient,
        wanReaderClient,
        40,
      );
    } finally {
      await wanReader.stop();
      await wanLocalPub.stop();
      await wanWorker.stop();
      wanLink.close();
      await wanBroker.stop();
    }

    // 3. Multi-broker asymmetric RTT routing (fast 10 ms vs slow 120 ms)
    const fastBrokerPort = freePort();
    const slowBrokerPort = freePort();
    const fastBroker = await startBroker(
      brokerConfig(
        { reader: token, worker: token },
        {
          port: fastBrokerPort,
          serviceGrants: grants,
          auditPath: join(root, 'fast-broker.jsonl'),
        },
      ),
    );
    const slowBroker = await startBroker(
      brokerConfig(
        { reader: token, worker: token },
        {
          port: slowBrokerPort,
          serviceGrants: grants,
          auditPath: join(root, 'slow-broker.jsonl'),
        },
      ),
    );
    const fastLink = await delayedRelay(fastBrokerPort, 5);
    const slowLink = await delayedRelay(slowBrokerPort, 60);
    const dualBrokers = [
      { id: 'fast', url: `http://127.0.0.1:${fastLink.port}`, token },
      { id: 'slow', url: `http://127.0.0.1:${slowLink.port}`, token },
    ];
    const dualWorker = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'worker',
        brokers: [
          { id: 'fast', url: `http://127.0.0.1:${fastBrokerPort}`, token },
          { id: 'slow', url: `http://127.0.0.1:${slowBrokerPort}`, token },
        ],
        agentSocket: join(root, 'dual-worker.sock'),
        services: {
          grants,
          bindings: [
            {
              service: 'example.bench',
              descriptorPath,
              socketPath: ownerPath,
              endpointPath: '/invoke',
              maxInflight: 32,
              limits,
            },
          ],
        },
      }),
    );
    const dualReaderPath = join(root, 'dual-reader.sock');
    const dualReader = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'reader',
        brokers: dualBrokers,
        agentSocket: dualReaderPath,
      }),
    );
    try {
      const bothLanesUp = async (agent: typeof dualReader): Promise<boolean> =>
        (await agent.status()).lanes.every((lane) => lane.connected);
      if (
        !(await until(
          async () => (await bothLanesUp(dualWorker)) && (await bothLanesUp(dualReader)),
        ))
      )
        throw new Error('dual-broker lanes did not both connect');
      using dualClient = createWireClient({ socketPath: dualReaderPath });
      const latencies: number[] = [];
      for (let i = 0; i < 40; i++) {
        const t0 = performance.now();
        const res = await dualClient.invokeService({
          to: 'worker',
          service: 'example.bench',
          revision: '1',
          operation: 'read-1k',
          payload: '{}',
          timeoutMs: 15_000,
        });
        if (res.outcome.status !== 'response') throw new Error('dual-broker call failed');
        latencies.push(performance.now() - t0);
      }
      latencies.sort((a, b) => a - b);
      emit({
        benchmark: 'dual-broker-asymmetric-rtt',
        calls: latencies.length,
        p50Ms: percentile(latencies, 0.5),
        p95Ms: percentile(latencies, 0.95),
        meanMs: latencies.reduce((a, b) => a + b, 0) / latencies.length,
      });
    } finally {
      await dualReader.stop();
      await dualWorker.stop();
      fastLink.close();
      slowLink.close();
      await fastBroker.stop();
      await slowBroker.stop();
    }

    // 4. Broker hot-path scaling micro-benchmarks
    const scalingGrants: ServiceGrant[] = Array.from({ length: 256 }, (_, i) => ({
      caller: `node${i % 32}`,
      target: `target${Math.floor(i / 32)}`,
      service: `example.svc${i}`,
      scope: { kind: 'service-read' as const },
    }));
    const targetRoute = {
      id: crypto.randomUUID(),
      from: 'node31',
      to: 'target7',
      service: 'example.svc255',
      revision: '1',
      operation: 'read',
      payload: '{}',
      timeoutMs: 5000,
    };
    const grantSamples: number[] = [];
    for (let r = 0; r < 5; r++) {
      const t0 = performance.now();
      for (let i = 0; i < 50_000; i++) authorizeServiceRoute(scalingGrants, targetRoute);
      grantSamples.push(((performance.now() - t0) * 1000) / 50_000);
    }
    emit({
      benchmark: 'broker-authorize-256-grants',
      iterations: 50_000,
      medianUs: median(grantSamples),
    });

    const subNodes = Array.from({ length: 32 }, (_, i) => ({
      id: `node${i}`,
      tokenSha256s: ['a'.repeat(64)],
    }));
    const subBrokerCfg = BrokerConfigSchema.parse({
      nodes: subNodes,
      admission: { maxEventSubscriptionsTotal: 256, maxEventSubscribesPerMinute: 1000 },
    });
    const subs = new EventSubscriptions(subBrokerCfg, {
      deliver: (_socketId, _delivery, ack) =>
        ack({ accepted: true, refusal: 'none', detail: '' }),
    });
    for (let i = 0; i < 128; i++) {
      subs.subscribe(
        {
          subscriptionId: crypto.randomUUID(),
          topic: `bench.topic${i % 64}`,
          subscriber: `node${i % 32}`,
          resume: null,
        },
        `sock${i % 32}`,
        {
          producer: 'node0',
          subscribers: [`node${i % 32}`],
          delivery: 'ordered',
          maxEventBytes: 65_536,
          maxEventsPerSecond: 1000,
          queueDepth: 64,
          maxSubscribers: 32,
          retain: { maxAgeMs: 0, maxBytes: 0 },
          subscriberIdleMs: 15_000,
        },
      );
    }
    const pubEvent: EventPublish = {
      topic: 'bench.topic63',
      producer: 'node0',
      bootId: crypto.randomUUID(),
      seq: 1,
      observedAt: null,
      cursor: null,
      encoding: 'base64',
      data: Buffer.from('x'.repeat(256)).toString('base64'),
      bytes: 256,
    };
    const subSamples: number[] = [];
    for (let r = 0; r < 5; r++) {
      const t0 = performance.now();
      for (let i = 0; i < 10_000; i++)
        subs.publish({ ...pubEvent, seq: r * 10_000 + i + 1 }, null);
      subSamples.push(((performance.now() - t0) * 1000) / 10_000);
    }
    subs.stop();
    emit({
      benchmark: 'broker-event-publish-128-subs-64-topics',
      iterations: 10_000,
      medianUs: median(subSamples),
    });

    const enc = new laneCodec.Encoder();
    const dec = new laneCodec.Decoder();
    for (const size of [1200, 32_768, 81_920]) {
      const pkt = {
        type: 2,
        nsp: '/',
        data: [
          'event:event',
          {
            topic: 'bench.codec',
            encoding: 'base64',
            data: Buffer.from(JSON.stringify({ v: 'x'.repeat(size) })).toString('base64'),
          },
        ],
      };
      let encoded = enc.encode(pkt)[0];
      if (encoded === undefined) throw new Error('codec produced no frame');
      const encSamples: number[] = [];
      const decSamples: number[] = [];
      for (let r = 0; r < 5; r++) {
        const t0 = performance.now();
        for (let i = 0; i < 500; i++) {
          const next = enc.encode(pkt)[0];
          if (next === undefined) throw new Error('codec produced no frame');
          encoded = next;
        }
        encSamples.push(((performance.now() - t0) * 1000) / 500);
        const t1 = performance.now();
        for (let i = 0; i < 500; i++) dec.add(encoded);
        decSamples.push(((performance.now() - t1) * 1000) / 500);
      }
      emit({
        benchmark: `lane-codec-${size}b`,
        encodedBytes: encoded.byteLength,
        medianEncodeUs: median(encSamples),
        medianDecodeUs: median(decSamples),
      });
    }
  } finally {
    await reader.stop();
    await worker.stop();
    await broker.stop();
    owner.stop(true);
  }
} finally {
  await rm(root, { recursive: true, force: true });
}
