#!/usr/bin/env bun
import { existsSync, writeFileSync } from 'node:fs';
import { cpus } from 'node:os';
import { resolve } from 'node:path';
import { parseArgs } from 'node:util';
import { measureTreeRound, type RoundSample } from './bench-compare/scenarios.ts';
import { median } from './bench-stats.ts';

const USAGE =
  'usage: bun scripts/benchmark-release-compare.ts --old <tree> [--new <tree>] [--rounds <N>] [--out <json-path>] [--json]';

interface MetricSpec {
  readonly key: keyof RoundSample;
  readonly label: string;
  readonly unit: string;
  readonly lowerIsBetter: boolean;
  readonly digits: number;
}

const METRICS: readonly MetricSpec[] = [
  {
    key: 'brokerCpuSecPer10k',
    label: 'Broker CPU (10k mixed ops)',
    unit: 's',
    lowerIsBetter: true,
    digits: 2,
  },
  {
    key: 'agentsCpuSecPer10k',
    label: 'Agents CPU (10k mixed ops)',
    unit: 's',
    lowerIsBetter: true,
    digits: 2,
  },
  {
    key: 'callQuietP50Ms',
    label: 'Call latency quiet p50',
    unit: 'ms',
    lowerIsBetter: true,
    digits: 2,
  },
  {
    key: 'callQuietP95Ms',
    label: 'Call latency quiet p95',
    unit: 'ms',
    lowerIsBetter: true,
    digits: 2,
  },
  {
    key: 'callUnderStreamP50Ms',
    label: 'Call latency under stream p50',
    unit: 'ms',
    lowerIsBetter: true,
    digits: 2,
  },
  {
    key: 'callUnderStreamP95Ms',
    label: 'Call latency under stream p95',
    unit: 'ms',
    lowerIsBetter: true,
    digits: 2,
  },
  {
    key: 'streamThroughputMBs',
    label: 'Stream throughput (64 MiB)',
    unit: 'MB/s',
    lowerIsBetter: false,
    digits: 1,
  },
  {
    key: 'streamCpuSecPerGB',
    label: 'Stream CPU (broker+agents)',
    unit: 's/GB',
    lowerIsBetter: true,
    digits: 2,
  },
  {
    key: 'idleWakeupsPerMin',
    label: 'Idle wakeups (broker+2 agents)',
    unit: '/min',
    lowerIsBetter: true,
    digits: 0,
  },
  {
    key: 'idleCpuMsPerMin',
    label: 'Idle CPU (broker+2 agents)',
    unit: 'ms/min',
    lowerIsBetter: true,
    digits: 1,
  },
  {
    key: 'reloadApplyMs',
    label: 'Config/rights reload apply',
    unit: 'ms',
    lowerIsBetter: true,
    digits: 1,
  },
  {
    key: 'reloadLostCalls',
    label: 'Config/rights reload lost calls',
    unit: 'calls',
    lowerIsBetter: true,
    digits: 0,
  },
  {
    key: 'failoverLostCalls',
    label: '1-of-2 broker death lost calls',
    unit: 'calls',
    lowerIsBetter: true,
    digits: 0,
  },
  {
    key: 'failoverRecoveryMs',
    label: '1-of-2 broker death recovery',
    unit: 'ms',
    lowerIsBetter: true,
    digits: 1,
  },
  {
    key: 'brokerRssMiB',
    label: 'Broker RSS after load',
    unit: 'MiB',
    lowerIsBetter: true,
    digits: 1,
  },
  {
    key: 'agentsRssMiB',
    label: 'Agents RSS after load (sum)',
    unit: 'MiB',
    lowerIsBetter: true,
    digits: 1,
  },
];

interface SummaryRow {
  readonly key: keyof RoundSample;
  readonly label: string;
  readonly unit: string;
  readonly oldMedian: number;
  readonly oldMin: number;
  readonly oldMax: number;
  readonly newMedian: number;
  readonly newMin: number;
  readonly newMax: number;
  readonly deltaPct: number | null;
  readonly direction: 'better' | 'worse' | 'no-difference';
}

function summarizeRow(
  spec: MetricSpec,
  oldSamples: readonly RoundSample[],
  newSamples: readonly RoundSample[],
): SummaryRow {
  const ov = oldSamples.map((s) => s[spec.key]);
  const nv = newSamples.map((s) => s[spec.key]);
  const oldMedian = median(ov);
  const newMedian = median(nv);
  const oldMin = Math.min(...ov);
  const oldMax = Math.max(...ov);
  const newMin = Math.min(...nv);
  const newMax = Math.max(...nv);
  const deltaPct =
    oldMedian === 0 ? null : ((newMedian - oldMedian) / Math.abs(oldMedian)) * 100;

  const rangesDisjoint = newMax < oldMin || newMin > oldMax;
  let direction: SummaryRow['direction'] = 'no-difference';
  if (rangesDisjoint && newMedian !== oldMedian) {
    const improved = spec.lowerIsBetter ? newMedian < oldMedian : newMedian > oldMedian;
    direction = improved ? 'better' : 'worse';
  }
  return {
    key: spec.key,
    label: spec.label,
    unit: spec.unit,
    oldMedian,
    oldMin,
    oldMax,
    newMedian,
    newMin,
    newMax,
    deltaPct,
    direction,
  };
}

function fmt(value: number, digits: number): string {
  return value.toFixed(digits);
}

function fmtCell(
  med: number,
  min: number,
  max: number,
  digits: number,
  unit: string,
): string {
  return `${fmt(med, digits)} (${fmt(min, digits)}..${fmt(max, digits)}) ${unit}`;
}

function fmtDelta(row: SummaryRow): string {
  if (row.direction === 'no-difference') return 'no difference';
  const sign = row.newMedian - row.oldMedian > 0 ? '+' : '';
  const pct =
    row.deltaPct === null
      ? `${sign}${(row.newMedian - row.oldMedian).toFixed(1)} ${row.unit}`
      : `${sign}${row.deltaPct.toFixed(1)}%`;
  return `${pct} (${row.direction})`;
}

async function main(): Promise<void> {
  const parsed = parseArgs({
    args: process.argv.slice(2),
    options: {
      old: { type: 'string' },
      new: { type: 'string' },
      rounds: { type: 'string', default: '5' },
      out: { type: 'string' },
      json: { type: 'boolean', default: false },
    },
  });
  const oldTree = parsed.values.old;
  if (oldTree === undefined || !existsSync(oldTree)) {
    console.error(`--old <dir> is required and must exist\n${USAGE}`);
    process.exit(1);
  }
  const newTree = resolve(parsed.values.new ?? process.cwd());
  const oldResolved = resolve(oldTree);
  const rounds = Number(parsed.values.rounds);
  if (!Number.isInteger(rounds) || rounds < 1 || rounds > 50) {
    console.error(`--rounds must be an integer between 1 and 50\n${USAGE}`);
    process.exit(1);
  }

  const oldSamples: RoundSample[] = [];
  const newSamples: RoundSample[] = [];
  const totalSteps = rounds * 2;
  let step = 0;

  console.error(`[bench] 0/${totalSteps} starting (${rounds} alternating rounds)`);
  for (let round = 0; round < rounds; round += 1) {
    const order: readonly ('old' | 'new')[] =
      round % 2 === 0 ? ['old', 'new'] : ['new', 'old'];
    for (const side of order) {
      const tree = side === 'old' ? oldResolved : newTree;
      const sample = await measureTreeRound(tree);
      if (side === 'old') oldSamples.push(sample);
      else newSamples.push(sample);
      step += 1;
      console.error(
        `[bench] ${step}/${totalSteps} round ${round + 1}/${rounds} ${side} done (brokerCpu10k=${sample.brokerCpuSecPer10k.toFixed(2)}s stream=${sample.streamThroughputMBs.toFixed(1)}MB/s reload=${sample.reloadApplyMs.toFixed(0)}ms)`,
      );
    }
  }

  const rows = METRICS.map((spec) => summarizeRow(spec, oldSamples, newSamples));
  const report = {
    environment: {
      bun: Bun.version,
      platform: process.platform,
      arch: process.arch,
      cpu: cpus()[0]?.model ?? 'unknown',
      rounds,
      mix: '50% service (512 B), 49% publish (1.7 KiB), 1% stream (64 KiB)',
    },
    oldSamples,
    newSamples,
    rows,
  };

  if (parsed.values.out !== undefined) {
    writeFileSync(parsed.values.out, `${JSON.stringify(report, null, 2)}\n`);
  }

  if (parsed.values.json) {
    console.log(JSON.stringify(report, null, 2));
    return;
  }

  console.log(
    `StitchWire load comparison (${rounds} alternating rounds, median and min..max spread)`,
  );
  console.log(`Workload mix: ${report.environment.mix}`);
  console.log('');
  console.log('| Metric | Old (0.70.0) | New | Change |');
  console.log('|---|---|---|---|');
  for (let i = 0; i < METRICS.length; i += 1) {
    const spec = METRICS[i];
    const row = rows[i];
    if (spec === undefined || row === undefined) continue;
    console.log(
      `| ${row.label} | ${fmtCell(row.oldMedian, row.oldMin, row.oldMax, spec.digits, row.unit)} | ${fmtCell(row.newMedian, row.newMin, row.newMax, spec.digits, row.unit)} | ${fmtDelta(row)} |`,
    );
  }
}

await main();
