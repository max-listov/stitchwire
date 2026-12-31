import type { WireClient } from '../../packages/client/src/index.ts';
import { measureBrokerFailover, measureReload } from './disruption.ts';
import { measureIdleWakeups, sampleProc } from './procs.ts';
import { startBenchStand } from './stand.ts';

export interface RoundSample {
  readonly brokerCpuSecPer10k: number;
  readonly agentsCpuSecPer10k: number;
  readonly callQuietP50Ms: number;
  readonly callQuietP95Ms: number;
  readonly callUnderStreamP50Ms: number;
  readonly callUnderStreamP95Ms: number;
  readonly streamThroughputMBs: number;
  readonly streamCpuSecPerGB: number;
  readonly idleWakeupsPerMin: number;
  readonly idleCpuMsPerMin: number;
  readonly reloadApplyMs: number;
  readonly reloadLostCalls: number;
  readonly failoverLostCalls: number;
  readonly failoverRecoveryMs: number;
  readonly brokerRssMiB: number;
  readonly agentsRssMiB: number;
}

const MIXED_OPS_PER_ROUND = 2_000;
const MIXED_CONCURRENCY = 8;
const LARGE_STREAM_BYTES = 64 * 1024 * 1024;
const BACKGROUND_STREAM_BYTES = 32 * 1024 * 1024;
const IDLE_WINDOW_SEC = 12;

const PUBLISH_PAYLOAD = JSON.stringify({
  metric: 'sample',
  pad: 'p'.repeat(1_680),
});

function percentile(values: readonly number[], p: number): number {
  if (values.length === 0) throw new Error('percentile of empty array');
  const sorted = [...values].sort((a, b) => a - b);
  const idx = Math.min(sorted.length - 1, Math.ceil((p / 100) * sorted.length) - 1);
  return sorted[Math.max(0, idx)] ?? 0;
}

async function runBulkStream(client: WireClient, bytes: number): Promise<number> {
  let total = 0;
  for await (const item of client.stream({
    to: 'target',
    source: {
      kind: 'service',
      service: 'example.bench',
      revision: 'r1',
      operation: 'bulk',
      payload: JSON.stringify({ bytes }),
    },
    timeoutMs: 60_000,
  })) {
    if (item.kind === 'chunk') {
      total += item.data.byteLength;
    } else if (item.kind === 'error') {
      throw new Error(`stream failed: ${item.frame.failure} (${item.frame.detail})`);
    }
  }
  return total;
}

async function runPool(
  total: number,
  concurrency: number,
  work: (index: number, workerId: number) => Promise<void>,
): Promise<void> {
  let cursor = 0;
  const workers = Array.from({ length: Math.min(concurrency, total) }, (_, workerId) =>
    (async () => {
      while (true) {
        const idx = cursor;
        cursor += 1;
        if (idx >= total) return;
        await work(idx, workerId);
      }
    })(),
  );
  await Promise.all(workers);
}

/**
 * Runs all 7 comparison measurements on one StitchWire tree in complete isolation:
 * 1. Mixed workload CPU + post-load RSS (50% service 512 B, 49% publish 1.7 KiB, 1% 64 KiB stream).
 * 2. Unary call latency p50/p95 quiet and alongside a 32 MiB background stream.
 * 3. 64 MiB stream throughput (MB/s) and total CPU s/GB.
 * 4. Idle wakeups/min and CPU ms/min over a 12 s quiet window.
 * 5. Config & rights reload apply time and lost ongoing calls.
 * 6. Death of the active broker in a 2-broker setup: lost calls and recovery time.
 */
export async function measureTreeRound(treeRoot: string): Promise<RoundSample> {
  // Phase A: mixed workload, call latency (quiet + under stream), 64 MiB stream, post-load RSS
  const stand = await startBenchStand(treeRoot, { brokerCount: 1 });
  let brokerCpuSecPer10k = 0;
  let agentsCpuSecPer10k = 0;
  let callQuietP50Ms = 0;
  let callQuietP95Ms = 0;
  let callUnderStreamP50Ms = 0;
  let callUnderStreamP95Ms = 0;
  let streamThroughputMBs = 0;
  let streamCpuSecPerGB = 0;
  let brokerRssMiB = 0;
  let agentsRssMiB = 0;

  try {
    const brokerProc = stand.brokerProcs[0];
    if (brokerProc === undefined) throw new Error('missing broker proc');

    // Start live subscribers on `target` across all 8 topics so every publication crosses broker -> target.
    const topics = Array.from(
      { length: MIXED_CONCURRENCY },
      (_, i) => `example.metrics.${i}`,
    );
    const bootIds = topics.map(() => crypto.randomUUID());
    const seqs = topics.map(() => 0);
    const subAbort = new AbortController();
    const receivedTopic = new Set<string>();
    const subDrains = topics.map((topic) =>
      (async () => {
        try {
          for await (const item of stand.targetClient.subscribe(
            { topic },
            { signal: subAbort.signal },
          )) {
            if (item.kind === 'event') receivedTopic.add(topic);
          }
        } catch {
          /* aborted on teardown */
        }
      })(),
    );
    const subDeadline = performance.now() + 5_000;
    while (receivedTopic.size < topics.length && performance.now() < subDeadline) {
      for (let i = 0; i < topics.length; i += 1) {
        const topic = topics[i];
        const bootId = bootIds[i];
        if (topic === undefined || bootId === undefined || receivedTopic.has(topic))
          continue;
        await stand.callerClient.publish({
          topic,
          bootId,
          seq: seqs[i] ?? 0,
          data: PUBLISH_PAYLOAD,
        });
        seqs[i] = (seqs[i] ?? 0) + 1;
      }
      await Bun.sleep(20);
    }

    // Warm up caches and transports before sampling.
    for (let i = 0; i < 20; i += 1) {
      const r = await stand.callerClient.invokeService({
        to: 'target',
        service: 'example.bench',
        revision: 'r1',
        operation: 'ping',
        payload: '{}',
        timeoutMs: 5_000,
      });
      if (r.outcome.status !== 'response') throw new Error('warmup call failed');
    }

    // 1. Mixed workload (2,000 ops: 50% service, 49% publish, 1% 64 KiB stream)
    const [bBeforeMix, cBeforeMix, tBeforeMix] = await Promise.all([
      sampleProc(brokerProc),
      sampleProc(stand.callerProc),
      sampleProc(stand.targetProc),
    ]);

    await runPool(MIXED_OPS_PER_ROUND, MIXED_CONCURRENCY, async (idx, workerId) => {
      const slot = idx % 100;
      if (slot === 0) {
        const got = await runBulkStream(stand.callerClient, 64 * 1024);
        if (got !== 64 * 1024) throw new Error(`short mixed stream: ${got}`);
      } else if (slot <= 50) {
        const res = await stand.callerClient.invokeService({
          to: 'target',
          service: 'example.bench',
          revision: 'r1',
          operation: 'ping',
          payload: '{}',
          timeoutMs: 5_000,
        });
        if (res.outcome.status !== 'response')
          throw new Error('mixed service call failed');
      } else {
        const topic = topics[workerId] ?? 'example.metrics.0';
        const bootId = bootIds[workerId] ?? '';
        const seq = seqs[workerId] ?? 0;
        seqs[workerId] = seq + 1;
        const pub = await stand.callerClient.publish({
          topic,
          bootId,
          seq,
          data: PUBLISH_PAYLOAD,
        });
        if (!pub.ok) throw new Error(`mixed publish failed: ${pub.detail}`);
      }
    });

    const [bAfterMix, cAfterMix, tAfterMix] = await Promise.all([
      sampleProc(brokerProc),
      sampleProc(stand.callerProc),
      sampleProc(stand.targetProc),
    ]);
    const scale10k = 10_000 / MIXED_OPS_PER_ROUND;
    brokerCpuSecPer10k = ((bAfterMix.cpuUs - bBeforeMix.cpuUs) / 1_000_000) * scale10k;
    agentsCpuSecPer10k =
      ((cAfterMix.cpuUs - cBeforeMix.cpuUs + (tAfterMix.cpuUs - tBeforeMix.cpuUs)) /
        1_000_000) *
      scale10k;

    subAbort.abort();
    await Promise.all(subDrains);

    // 2a. Quiet unary call latency (150 calls)
    const quietLatencies: number[] = [];
    for (let i = 0; i < 150; i += 1) {
      const t0 = performance.now();
      const res = await stand.callerClient.invokeService({
        to: 'target',
        service: 'example.bench',
        revision: 'r1',
        operation: 'ping',
        payload: '{}',
        timeoutMs: 5_000,
      });
      if (res.outcome.status !== 'response') throw new Error('quiet call failed');
      quietLatencies.push(performance.now() - t0);
    }
    callQuietP50Ms = percentile(quietLatencies, 50);
    callQuietP95Ms = percentile(quietLatencies, 95);

    // 2b. Unary call latency alongside a continuous 32 MiB background stream
    const bgStreamDone = runBulkStream(stand.callerClient, BACKGROUND_STREAM_BYTES);
    await Bun.sleep(15);
    const underLatencies: number[] = [];
    for (let i = 0; i < 100; i += 1) {
      const t0 = performance.now();
      const res = await stand.callerClient.invokeService({
        to: 'target',
        service: 'example.bench',
        revision: 'r1',
        operation: 'ping',
        payload: '{}',
        timeoutMs: 10_000,
      });
      if (res.outcome.status !== 'response') throw new Error('under-stream call failed');
      underLatencies.push(performance.now() - t0);
    }
    const bgBytes = await bgStreamDone;
    if (bgBytes !== BACKGROUND_STREAM_BYTES)
      throw new Error(`short background stream: ${bgBytes}`);
    callUnderStreamP50Ms = percentile(underLatencies, 50);
    callUnderStreamP95Ms = percentile(underLatencies, 95);

    // 3. Large 64 MiB stream throughput + CPU per GB
    const [bBeforeStream, cBeforeStream, tBeforeStream] = await Promise.all([
      sampleProc(brokerProc),
      sampleProc(stand.callerProc),
      sampleProc(stand.targetProc),
    ]);
    const streamT0 = performance.now();
    const receivedBytes = await runBulkStream(stand.callerClient, LARGE_STREAM_BYTES);
    const streamWallSec = (performance.now() - streamT0) / 1_000;
    if (receivedBytes !== LARGE_STREAM_BYTES)
      throw new Error(`short 64 MiB stream: ${receivedBytes}`);
    const [bAfterStream, cAfterStream, tAfterStream] = await Promise.all([
      sampleProc(brokerProc),
      sampleProc(stand.callerProc),
      sampleProc(stand.targetProc),
    ]);
    const gb = LARGE_STREAM_BYTES / (1024 * 1024 * 1024);
    streamThroughputMBs = LARGE_STREAM_BYTES / (1024 * 1024) / streamWallSec;
    const streamTotalCpuSec =
      (bAfterStream.cpuUs -
        bBeforeStream.cpuUs +
        (cAfterStream.cpuUs - cBeforeStream.cpuUs) +
        (tAfterStream.cpuUs - tBeforeStream.cpuUs)) /
      1_000_000;
    streamCpuSecPerGB = streamTotalCpuSec / gb;

    // 7. Post-load resident memory (MiB)
    brokerRssMiB = bAfterStream.rssBytes / (1024 * 1024);
    agentsRssMiB = (cAfterStream.rssBytes + tAfterStream.rssBytes) / (1024 * 1024);
  } finally {
    await stand.stop();
  }

  // Phase B: idle wakeups and idle CPU (fresh stand with drop-in dirs, settled 2 s, idle 12 s)
  const idleStand = await startBenchStand(treeRoot, {
    brokerCount: 1,
    includeDropIns: true,
  });
  let idleWakeupsPerMin = 0;
  let idleCpuMsPerMin = 0;
  try {
    const brokerProc = idleStand.brokerProcs[0];
    if (brokerProc === undefined) throw new Error('missing idle broker proc');
    await Bun.sleep(2_000);
    const [b0, c0, t0] = await Promise.all([
      sampleProc(brokerProc),
      sampleProc(idleStand.callerProc),
      sampleProc(idleStand.targetProc),
    ]);
    const wakeups = await measureIdleWakeups(
      [brokerProc.pid, idleStand.callerProc.pid, idleStand.targetProc.pid],
      IDLE_WINDOW_SEC,
    );
    const [b1, c1, t1] = await Promise.all([
      sampleProc(brokerProc),
      sampleProc(idleStand.callerProc),
      sampleProc(idleStand.targetProc),
    ]);
    const perMinute = 60 / IDLE_WINDOW_SEC;
    idleWakeupsPerMin = wakeups * perMinute;
    const cpuDeltaMs =
      (b1.cpuUs - b0.cpuUs + (c1.cpuUs - c0.cpuUs) + (t1.cpuUs - t0.cpuUs)) / 1_000;
    idleCpuMsPerMin = cpuDeltaMs * perMinute;
  } finally {
    await idleStand.stop();
  }

  // Phase C & D: config/rights reload and 1-of-2 broker death failover
  const { reloadApplyMs, reloadLostCalls } = await measureReload(treeRoot);
  const { failoverLostCalls, failoverRecoveryMs } = await measureBrokerFailover(treeRoot);

  return {
    brokerCpuSecPer10k,
    agentsCpuSecPer10k,
    callQuietP50Ms,
    callQuietP95Ms,
    callUnderStreamP50Ms,
    callUnderStreamP95Ms,
    streamThroughputMBs,
    streamCpuSecPerGB,
    idleWakeupsPerMin,
    idleCpuMsPerMin,
    reloadApplyMs,
    reloadLostCalls,
    failoverLostCalls,
    failoverRecoveryMs,
    brokerRssMiB,
    agentsRssMiB,
  };
}
