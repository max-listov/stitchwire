import { readFileSync } from 'node:fs';
import { sampleProc, writeJsonAtomic } from './procs.ts';
import { startBenchStand } from './stand.ts';

/**
 * Measures config & rights reload: time until a newly granted operation succeeds, plus how many
 * ongoing unary calls on an unaffected operation fail during the reload.
 */
export async function measureReload(treeRoot: string): Promise<{
  readonly reloadApplyMs: number;
  readonly reloadLostCalls: number;
}> {
  const reloadStand = await startBenchStand(treeRoot, {
    brokerCount: 1,
    grantExtra: false,
  });
  let reloadApplyMs = 0;
  let reloadLostCalls = 0;
  try {
    const denied = await reloadStand.callerClient.invokeService({
      to: 'target',
      service: 'example.bench',
      revision: 'r1',
      operation: 'extra',
      payload: '{}',
      timeoutMs: 3_000,
    });
    if (denied.outcome.status !== 'failure' || denied.outcome.code !== 'denied') {
      throw new Error(
        `expected extra to be denied before reload, got ${denied.outcome.status}`,
      );
    }

    let stopLoop = false;
    const ongoingLoop = (async () => {
      while (!stopLoop) {
        try {
          const r = await reloadStand.callerClient.invokeService({
            to: 'target',
            service: 'example.bench',
            revision: 'r1',
            operation: 'ping',
            payload: '{}',
            timeoutMs: 3_000,
          });
          if (r.outcome.status !== 'response') reloadLostCalls += 1;
        } catch {
          reloadLostCalls += 1;
        }
        await Bun.sleep(10);
      }
    })();

    await Bun.sleep(100);
    const brokerCfgPath = reloadStand.brokerConfigs[0];
    if (brokerCfgPath === undefined) throw new Error('missing broker config path');
    const nextBrokerCfg = JSON.parse(readFileSync(brokerCfgPath, 'utf8'));
    const nextTargetCfg = JSON.parse(readFileSync(reloadStand.targetConfigPath, 'utf8'));
    const extraGrant = {
      caller: 'caller',
      target: 'target',
      service: 'example.bench',
      scope: { kind: 'operation', operation: 'extra' },
    };
    nextBrokerCfg.serviceGrants.push(extraGrant);
    nextTargetCfg.services.grants.push(extraGrant);

    const reloadStart = performance.now();
    writeJsonAtomic(brokerCfgPath, nextBrokerCfg);
    writeJsonAtomic(reloadStand.targetConfigPath, nextTargetCfg);

    const deadline = reloadStart + 15_000;
    let applied = false;
    while (performance.now() < deadline) {
      try {
        const probe = await reloadStand.callerClient.invokeService({
          to: 'target',
          service: 'example.bench',
          revision: 'r1',
          operation: 'extra',
          payload: '{}',
          timeoutMs: 2_000,
        });
        if (probe.outcome.status === 'response') {
          reloadApplyMs = performance.now() - reloadStart;
          applied = true;
          break;
        }
      } catch {
        /* keep probing while reloading */
      }
      await Bun.sleep(25);
    }
    if (!applied) throw new Error('reload grant did not apply within 15 s');
    await Bun.sleep(300);
    stopLoop = true;
    await ongoingLoop;
    return { reloadApplyMs, reloadLostCalls };
  } finally {
    await reloadStand.stop();
  }
}

/**
 * Measures death (SIGKILL) of the active broker in a 2-broker deployment under 4 concurrent
 * callers: counts lost calls and elapsed time until the first post-kill response on the survivor.
 */
export async function measureBrokerFailover(treeRoot: string): Promise<{
  readonly failoverLostCalls: number;
  readonly failoverRecoveryMs: number;
}> {
  const failStand = await startBenchStand(treeRoot, { brokerCount: 2 });
  let failoverLostCalls = 0;
  let failoverRecoveryMs = 0;
  try {
    // Identify the active broker by CPU delta over warmup calls rather than audit file growth,
    // because newer brokers summarize successful service calls instead of flushing per call.
    const cpuBefore = await Promise.all(
      failStand.brokerProcs.map((proc) => sampleProc(proc)),
    );
    for (let i = 0; i < 40; i += 1) {
      const r = await failStand.callerClient.invokeService({
        to: 'target',
        service: 'example.bench',
        revision: 'r1',
        operation: 'ping',
        payload: '{}',
        timeoutMs: 5_000,
      });
      if (r.outcome.status !== 'response') throw new Error('failover warmup failed');
    }
    const cpuAfter = await Promise.all(
      failStand.brokerProcs.map((proc) => sampleProc(proc)),
    );
    const cpuDelta = cpuAfter.map(
      (after, idx) => after.cpuUs - (cpuBefore[idx]?.cpuUs ?? 0),
    );
    const activeIdx = (cpuDelta[1] ?? 0) > (cpuDelta[0] ?? 0) ? 1 : 0;
    const victim = failStand.brokerProcs[activeIdx];
    if (victim === undefined) throw new Error('missing active broker');

    let killAtMs = 0;
    let recovered = false;
    let stopLoop = false;
    const callWorkers = Array.from({ length: 4 }, () =>
      (async () => {
        while (!stopLoop) {
          const started = performance.now();
          try {
            const r = await failStand.callerClient.invokeService({
              to: 'target',
              service: 'example.bench',
              revision: 'r1',
              operation: 'ping',
              payload: '{}',
              timeoutMs: 5_000,
            });
            if (r.outcome.status === 'response') {
              if (killAtMs > 0 && started >= killAtMs && !recovered) {
                failoverRecoveryMs = performance.now() - killAtMs;
                recovered = true;
              }
            } else if (killAtMs > 0) {
              failoverLostCalls += 1;
            }
          } catch {
            if (killAtMs > 0) failoverLostCalls += 1;
          }
          await Bun.sleep(10);
        }
      })(),
    );

    await Bun.sleep(100);
    killAtMs = performance.now();
    victim.kill('SIGKILL');

    const failDeadline = killAtMs + 15_000;
    while (!recovered && performance.now() < failDeadline) {
      await Bun.sleep(25);
    }
    stopLoop = true;
    await Promise.all(callWorkers);
    if (!recovered) throw new Error('2-broker failover did not recover within 15 s');
    return { failoverLostCalls, failoverRecoveryMs };
  } finally {
    await failStand.stop();
  }
}
