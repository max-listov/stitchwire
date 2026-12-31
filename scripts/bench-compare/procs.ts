import { readFileSync, renameSync, writeFileSync } from 'node:fs';
import { join, resolve } from 'node:path';
import { z } from 'zod';
import { until } from '../../test/support.ts';

const PRELOAD_PATH = resolve(import.meta.dir, 'preload.ts');

const MetricLineSchema = z.object({
  ts: z.number(),
  cpuUs: z.number(),
  rssBytes: z.number(),
});
export type ProcMetrics = z.infer<typeof MetricLineSchema>;

export interface ManagedProc {
  readonly role: string;
  readonly pid: number;
  readonly metricsFile: string;
  sampleCount: number;
  readonly child: ReturnType<typeof Bun.spawn>;
  stderrText(): string;
  kill(signal?: NodeJS.Signals | number): void;
  stop(): Promise<void>;
}

export function writeJsonAtomic(path: string, value: unknown): void {
  const tmp = `${path}.tmp-${process.pid}-${Math.random().toString(16).slice(2)}`;
  writeFileSync(tmp, `${JSON.stringify(value, null, 2)}\n`, { mode: 0o600 });
  renameSync(tmp, path);
}

/** Spawns a StitchWire broker or agent child from `treeRoot` with the passive SIGUSR2 probe. */
export function spawnWireChild(
  treeRoot: string,
  role: string,
  args: string[],
  metricsFile: string,
): ManagedProc {
  const cliEntry = join(treeRoot, 'packages/runtime/src/cli/main.ts');
  writeFileSync(metricsFile, '');
  let stderrTail = '';
  const child = Bun.spawn(['bun', '--preload', PRELOAD_PATH, cliEntry, ...args], {
    cwd: treeRoot,
    env: {
      ...Bun.env,
      STITCHWIRE_BENCH_METRICS_FILE: metricsFile,
    },
    stdout: 'ignore',
    stderr: 'pipe',
  });
  void (async () => {
    const reader = child.stderr.getReader();
    const decoder = new TextDecoder();
    try {
      while (true) {
        const chunk = await reader.read();
        if (chunk.done) break;
        stderrTail = (stderrTail + decoder.decode(chunk.value, { stream: true })).slice(
          -4_096,
        );
      }
    } catch {
      /* stream closed */
    }
  })();
  return {
    role,
    pid: child.pid,
    metricsFile,
    sampleCount: 0,
    child,
    stderrText: () => stderrTail.trim(),
    kill(signal: NodeJS.Signals | number = 'SIGKILL') {
      try {
        child.kill(signal);
      } catch {
        /* already exited */
      }
    },
    async stop() {
      try {
        child.kill('SIGTERM');
      } catch {
        return;
      }
      const exited = await Promise.race([
        child.exited.then(() => true),
        Bun.sleep(3_000).then(() => false),
      ]);
      if (!exited) {
        try {
          child.kill('SIGKILL');
        } catch {
          /* already exited */
        }
        await child.exited;
      }
    },
  };
}

/** Triggers SIGUSR2 on `proc` and reads its exact cumulative CPU microseconds and live RSS. */
export async function sampleProc(proc: ManagedProc): Promise<ProcMetrics> {
  const targetLine = proc.sampleCount + 1;
  process.kill(proc.pid, 'SIGUSR2');
  const ready = await until(
    () => {
      const text = readFileSync(proc.metricsFile, 'utf8').trim();
      if (text.length === 0) return false;
      return text.split('\n').length >= targetLine;
    },
    5_000,
    5,
  );
  if (!ready)
    throw new Error(`timed out sampling metrics from ${proc.role} (${proc.pid})`);
  const lines = readFileSync(proc.metricsFile, 'utf8').trim().split('\n');
  proc.sampleCount = lines.length;
  return MetricLineSchema.parse(JSON.parse(lines[lines.length - 1] ?? '{}'));
}

function parseTopCsw(output: string, pids: readonly number[]): Map<number, number> {
  const map = new Map<number, number>();
  const want = new Set(pids);
  for (const rawLine of output.split('\n')) {
    const trimmed = rawLine.trim();
    if (trimmed.length === 0) continue;
    const parts = trimmed.split(/\s+/);
    const pid = Number(parts[0]);
    if (!Number.isInteger(pid) || !want.has(pid)) continue;
    const rawVal = (parts[1] ?? '').replace(/[+-]$/, '');
    const val = Number(rawVal);
    if (Number.isFinite(val)) map.set(pid, val);
  }
  return map;
}

function readLinuxVoluntaryCsw(pids: readonly number[]): Map<number, number> {
  const map = new Map<number, number>();
  for (const pid of pids) {
    try {
      const status = readFileSync(`/proc/${pid}/status`, 'utf8');
      const match = /^voluntary_ctxt_switches:\s+(\d+)/m.exec(status);
      if (match?.[1] !== undefined) map.set(pid, Number(match[1]));
    } catch {
      /* process exited */
    }
  }
  return map;
}

/**
 * Measures OS scheduler context switches (wakeups) across `pids` over `durationSec` seconds
 * without root privileges: uses macOS `top -l 2 -s <sec> -stats pid,csw` delta or Linux
 * `/proc/<pid>/status` `voluntary_ctxt_switches` delta.
 */
export async function measureIdleWakeups(
  pids: readonly number[],
  durationSec: number,
): Promise<number> {
  if (process.platform === 'darwin') {
    const args = ['top', '-l', '2', '-s', String(durationSec), '-stats', 'pid,csw'];
    for (const pid of pids) args.push('-pid', String(pid));
    const proc = Bun.spawn(args, { stdout: 'pipe', stderr: 'ignore' });
    const stdout = await new Response(proc.stdout).text();
    await proc.exited;
    const blocks = stdout.split(/^PID\s+CSW/m);
    if (blocks.length < 3) {
      throw new Error(`unexpected macOS top output (${blocks.length} blocks)`);
    }
    const first = parseTopCsw(blocks[1] ?? '', pids);
    const second = parseTopCsw(blocks[2] ?? '', pids);
    let totalDelta = 0;
    for (const pid of pids) {
      const a = first.get(pid) ?? 0;
      const b = second.get(pid) ?? a;
      totalDelta += Math.max(0, b - a);
    }
    return totalDelta;
  }
  const before = readLinuxVoluntaryCsw(pids);
  await Bun.sleep(durationSec * 1_000);
  const after = readLinuxVoluntaryCsw(pids);
  let totalDelta = 0;
  for (const pid of pids) {
    totalDelta += Math.max(0, (after.get(pid) ?? 0) - (before.get(pid) ?? 0));
  }
  return totalDelta;
}
