#!/usr/bin/env bun
import { mkdirSync, readdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { availableParallelism, loadavg, constants as osConstants, tmpdir } from 'node:os';
import { dirname, isAbsolute, join, relative, resolve } from 'node:path';
import { NativeCommandError, runNativeCommand } from 'stitchkit/process';
import { bootstrapPackageProcess } from 'stitchkit/process/bootstrap';
/**
 * Distribute repository test files across parallel `bun test` processes while preserving exact
 * fail-closed receipts for `parseBunTestReceipt` (`scripts/clean-build-receipt.ts`).
 *
 * Files are discovered with Bun's default test filename rules (excluding `node_modules`, `dist`,
 * and dot-directories) and dealt heaviest-first onto the lightest share using per-file durations
 * persisted in the system temp directory (so the repository working tree stays clean and isolated
 * `verify:clean` runs share the same timings). Every share runs inside its own process group
 * through `stitchkit/process` (`ownerLoss: 'terminate'`, `descendants: 'terminate-after-leader'`)
 * so signals or parent loss terminate all child test processes cleanly.
 *
 *   bun scripts/test-shards.ts [--shares N] [--serial] [bun test flags...] [files...]
 */
import { z } from 'zod';
import { processEnv } from '../packages/local-client/src/env.ts';
import type { BunTestReceipt } from './clean-build-receipt.ts';

const ROOT = resolve(import.meta.dir, '..');
/** Per-test hang ceiling passed to `bun test --timeout`. */
const TEST_TIMEOUT_MS = 30_000;
/** Bound per-share captured output so a runaway logger cannot exhaust memory. */
const MAX_SHARD_OUTPUT_BYTES = 32 * 1024 * 1024;
/** Grace window between SIGTERM and SIGKILL when stopping child process groups. */
const SHARD_STOP_GRACE_MS = 500;
/** Upper bound on process-group teardown wait before reporting cleanup failure. */
const SHARD_CLEANUP_TIMEOUT_MS = 5_000;
/** Interval for detecting parent death when stdout/stdin are not a TTY. */
const PARENT_POLL_MS = 250;
/** Baseline startup/import cost per file in a fresh Bun process when balancing shares. */
const PER_FILE_MS = 400;
/** Maximum parallel shares; above 6, multi-process broker/enrollment tests contend on loopback/I/O. */
const MAX_SHARES = 6;

const TIMINGS_PATH =
  processEnv.STITCHWIRE_TEST_TIMINGS ?? join(tmpdir(), 'stitchwire-test-timings-v1.json');
const TimingsSchema = z.record(z.string(), z.number());
/** Directories skipped during test discovery (matching Bun's default exclusions plus build output). */
const SKIPPED_TEST_DIRS = new Set(['node_modules', 'dist']);
/** Bun's default test filename pattern (`*.{test,spec}.{js,jsx,ts,tsx,mjs,cjs,mts,cts}`, `*_test.*`, `*_spec.*`). */
const BUN_TEST_FILE = /(?:^|[._])(?:test|spec)\.(?:[cm]?[jt]s|[jt]sx)$/;

/**
 * Discover all test files under `rootDir` matching Bun's default test filename rules, returning
 * sorted POSIX-style relative paths so sharded runs match bare `bun test` coverage 1:1.
 */
export function discoverTestFiles(rootDir: string = ROOT): string[] {
  const found: string[] = [];
  const walk = (directory: string): void => {
    for (const entry of readdirSync(directory, { withFileTypes: true })) {
      if (entry.name.startsWith('.')) continue;
      const fullPath = join(directory, entry.name);
      if (entry.isDirectory()) {
        if (SKIPPED_TEST_DIRS.has(entry.name)) continue;
        walk(fullPath);
        continue;
      }
      if (entry.isFile() && BUN_TEST_FILE.test(entry.name)) {
        found.push(relative(rootDir, fullPath).replaceAll('\\', '/'));
      }
    }
  };
  walk(rootDir);
  return found.sort();
}

type StopSignalName = 'SIGINT' | 'SIGTERM' | 'SIGHUP';
const STOP_SIGNALS: readonly StopSignalName[] = ['SIGINT', 'SIGTERM', 'SIGHUP'];

export interface TestShare {
  files: string[];
  ms: number;
}

export interface ShareRunSummary {
  index: number;
  expectedFiles: number;
  code: number;
  output: string;
}

export interface AggregatedTestReceipt extends BunTestReceipt {
  files: number;
}

/** Choose parallel share count from available CPU cores minus current 1-minute host load. */
export function sharesFor(cores: number, load: number): number {
  const safeCores = Math.max(1, Math.floor(cores));
  const free = Math.floor(safeCores - Math.max(0, load)) - 1;
  return Math.max(Math.min(3, safeCores), Math.min(MAX_SHARES, free));
}

/** Deal test files heaviest-first onto the lightest share using cached durations when available. */
export function dealShares(
  files: readonly string[],
  shareCount: number,
  knownTimings: Readonly<Record<string, number>> = {},
): TestShare[] {
  const count = Math.max(1, Math.min(Math.floor(shareCount), files.length));
  const seen = files
    .map((file) => knownTimings[file])
    .filter(
      (ms): ms is number => typeof ms === 'number' && Number.isFinite(ms) && ms >= 0,
    );
  const average =
    seen.length === 0 ? 1 : seen.reduce((sum, ms) => sum + ms, 0) / seen.length;
  const cost = (file: string): number => (knownTimings[file] ?? average) + PER_FILE_MS;

  const shares = Array.from({ length: count }, (): TestShare => ({ files: [], ms: 0 }));
  for (const file of [...files].sort((a, b) => cost(b) - cost(a) || a.localeCompare(b))) {
    const lightest = shares.reduce((least, share) =>
      share.ms < least.ms ? share : least,
    );
    lightest.files.push(file);
    lightest.ms += cost(file);
  }
  return shares.filter((share) => share.files.length > 0);
}

/**
 * Matches a single shard's Bun test summary block, permitting an omitted `expect() calls` line
 * when a shard contains only `node:assert`-based tests (for example, `enrollment-scenarios.test.ts`
 * running in its own share) while strictly forbidding `todo` or `error` lines in between.
 */
const SHARD_SUMMARY =
  /(?:^|\r?\n)[ \t]*(\d+) pass\r?\n(?:[ \t]*(\d+) skip\r?\n)?[ \t]*(\d+) fail\r?\n(?:[ \t]*(\d+) expect\(\) calls\r?\n)?Ran (\d+) tests? across (\d+) files?\b/g;

/** Detects any trailing Bun-shaped summary block after the last valid shard summary. */
const TRAILING_SHARD_SUMMARY =
  /(?:^|\r?\n)[ \t]*\d+ pass\r?\n[ \t]*\d+ (?:skip|todo|fail|errors?|expect\(\) calls)(?=\r?\n|$)/;

function parseShardReceipt(output: string, shareNumber: number): AggregatedTestReceipt {
  let lastMatch: RegExpExecArray | undefined;
  for (const entry of output.matchAll(SHARD_SUMMARY)) {
    lastMatch = entry;
  }
  if (!lastMatch) {
    throw new Error(`share ${shareNumber}: Missing successful full-test receipt`);
  }
  const tail = output.slice((lastMatch.index ?? 0) + lastMatch[0].length);
  if (TRAILING_SHARD_SUMMARY.test(tail)) {
    throw new Error(
      `share ${shareNumber}: Missing successful full-test receipt: trailing unmatched test summary`,
    );
  }

  const pass = Number(lastMatch[1]);
  const skip = lastMatch[2] === undefined ? 0 : Number(lastMatch[2]);
  const fail = Number(lastMatch[3]);
  const assertions = lastMatch[4] === undefined ? 0 : Number(lastMatch[4]);
  const ranTests = Number(lastMatch[5]);
  const files = Number(lastMatch[6]);

  if (!Number.isSafeInteger(fail) || fail !== 0) {
    throw new Error(
      `share ${shareNumber}: Missing successful full-test receipt: ${fail} failed test(s)`,
    );
  }
  if (!Number.isSafeInteger(pass) || pass <= 0) {
    throw new Error(
      `share ${shareNumber}: Missing successful full-test receipt: expected at least 1 passing test, got ${pass}`,
    );
  }
  if (!Number.isSafeInteger(skip) || skip < 0) {
    throw new Error(
      `share ${shareNumber}: Missing successful full-test receipt: invalid skip count ${skip}`,
    );
  }
  if (!Number.isSafeInteger(assertions) || assertions < 0) {
    throw new Error(
      `share ${shareNumber}: Missing successful full-test receipt: invalid expect() count ${assertions}`,
    );
  }
  if (ranTests !== pass + skip + fail) {
    throw new Error(
      `share ${shareNumber}: Missing successful full-test receipt: ran ${ranTests} test(s) vs ${pass + skip + fail} accounted`,
    );
  }
  return { pass, skip, fail, assertions, files };
}

/**
 * Validate every share's Bun receipt fail-closed and aggregate exact totals.
 * Throws if any share exited non-zero, lacked a clean receipt, ran fewer files than dealt,
 * or if the aggregated suite recorded zero `expect()` assertions.
 */
export function aggregateShardReceipts(
  shares: readonly ShareRunSummary[],
  expectedTotalFiles: number,
): AggregatedTestReceipt {
  let pass = 0;
  let skip = 0;
  let fail = 0;
  let assertions = 0;
  let files = 0;

  for (const share of shares) {
    const shareNumber = share.index + 1;
    if (share.code !== 0) {
      throw new Error(`share ${shareNumber} failed with exit code ${share.code}`);
    }
    const receipt = parseShardReceipt(share.output, shareNumber);
    if (receipt.files !== share.expectedFiles) {
      throw new Error(
        `share ${shareNumber} dealt ${share.expectedFiles} file(s) but Bun ran ${receipt.files}`,
      );
    }
    pass += receipt.pass;
    skip += receipt.skip;
    fail += receipt.fail;
    assertions += receipt.assertions;
    files += receipt.files;
  }

  if (files !== expectedTotalFiles) {
    throw new Error(`test-shards dealt ${expectedTotalFiles} files and ${files} ran`);
  }
  if (assertions <= 0) {
    throw new Error(
      'Missing successful full-test receipt: expected at least 1 expect() call across shares',
    );
  }
  return { pass, skip, fail, assertions, files };
}

/** Format an exact Bun-compatible summary block accepted by `parseBunTestReceipt`. */
export function formatAggregatedReceipt(
  totals: AggregatedTestReceipt,
  shareCount: number,
  elapsedMs: number,
): string {
  const lines = [` ${totals.pass} pass`];
  if (totals.skip > 0) lines.push(` ${totals.skip} skip`);
  lines.push(` ${totals.fail} fail`);
  lines.push(` ${totals.assertions} expect() calls`);
  lines.push(
    `Ran ${totals.pass + totals.skip + totals.fail} tests across ${totals.files} files in ${shareCount} shares. [${(elapsedMs / 1000).toFixed(2)}s]`,
  );
  return `\n${lines.join('\n')}`;
}

function signalExitCode(signal: string | null): number {
  if (signal !== null) {
    const number = new Map<string, number>(Object.entries(osConstants.signals)).get(
      signal,
    );
    if (number !== undefined && number > 0) return 128 + number;
  }
  return 1;
}

function exitCodeOf(exitCode: number | null, signal: string | null): number {
  return exitCode !== null ? exitCode : signalExitCode(signal);
}

interface ShardLifecycle {
  readonly signal: AbortSignal;
  readonly killSignal: AbortSignal;
  stopExitCode(): number | null;
  dispose(): void;
}

function installShardLifecycle(): ShardLifecycle {
  const shutdown = new AbortController();
  const forceKill = new AbortController();
  let exitCode: number | null = null;
  const initialPpid = process.ppid;
  let parentWatcher: ReturnType<typeof setInterval> | undefined;

  const stop = (reason: string, code: number): void => {
    if (parentWatcher !== undefined) {
      clearInterval(parentWatcher);
      parentWatcher = undefined;
    }
    if (!shutdown.signal.aborted) {
      exitCode = code;
      shutdown.abort(new Error(reason));
      return;
    }
    if (!forceKill.signal.aborted) {
      forceKill.abort(new Error(`${reason} (forced)`));
    }
  };

  const listeners = new Map<StopSignalName, () => void>();
  for (const name of STOP_SIGNALS) {
    const onSignal = () => stop(`test-shards stopped by ${name}`, signalExitCode(name));
    listeners.set(name, onSignal);
    process.on(name, onSignal);
  }

  parentWatcher =
    initialPpid > 1
      ? setInterval(() => {
          if (process.ppid !== initialPpid) {
            stop('test-shards parent exited', signalExitCode('SIGTERM'));
          }
        }, PARENT_POLL_MS)
      : undefined;
  parentWatcher?.unref();

  return {
    signal: shutdown.signal,
    killSignal: forceKill.signal,
    stopExitCode: () => exitCode,
    dispose() {
      if (parentWatcher !== undefined) clearInterval(parentWatcher);
      for (const [name, listener] of listeners) process.off(name, listener);
      listeners.clear();
    },
  };
}

async function runMain(rawArgs: string[]): Promise<number> {
  const args = [...rawArgs];
  const serial = args[0] === '--serial';
  const lifecycle = installShardLifecycle();
  try {
    if (serial) {
      try {
        const result = await runNativeCommand({
          executable: process.execPath,
          args: ['test', '--timeout', String(TEST_TIMEOUT_MS), ...args.slice(1)],
          cwd: ROOT,
          envPolicy: 'ambient',
          stdio: 'inherit',
          signal: lifecycle.signal,
          group: 'own',
          stop: {
            target: 'group',
            signal: 'SIGTERM',
            graceMs: SHARD_STOP_GRACE_MS,
            killOn: lifecycle.killSignal,
          },
          descendants: 'terminate-after-leader',
          ownerLoss: 'terminate',
          cleanupTimeoutMs: SHARD_CLEANUP_TIMEOUT_MS,
        });
        return lifecycle.stopExitCode() ?? exitCodeOf(result.exitCode, result.signal);
      } catch (error) {
        const stopCode = lifecycle.stopExitCode();
        if (stopCode !== null) return stopCode;
        throw error;
      }
    }

    const sharesAt = args.indexOf('--shares');
    const asked = sharesAt === -1 ? undefined : Number(args.splice(sharesAt, 2)[1]);
    if (asked !== undefined && (!Number.isInteger(asked) || asked < 1)) {
      console.error('test-shards: --shares must be a positive integer');
      return 2;
    }
    const named = args.filter((arg) => !arg.startsWith('-'));
    const flags = args.filter((arg) => arg.startsWith('-'));
    const files = named.length > 0 ? named : discoverTestFiles(ROOT);
    if (files.length === 0) {
      console.error('test-shards: no test files');
      return 1;
    }

    let known: Record<string, number> = {};
    try {
      known = TimingsSchema.parse(JSON.parse(readFileSync(TIMINGS_PATH, 'utf8')));
    } catch {
      // Missing or unreadable timing cache: fall back to even dealing.
    }

    const wanted = asked ?? sharesFor(availableParallelism(), loadavg()[0] ?? 0);
    const shares = dealShares(files, wanted, known);
    const started = performance.now();
    const outDir = join(
      tmpdir(),
      `stitchwire-test-shards-${process.pid}-${crypto.randomUUID().slice(0, 8)}`,
    );
    mkdirSync(outDir, { recursive: true });

    try {
      const runShare = async (share: TestShare, index: number) => {
        const junit = join(outDir, `${index}.xml`);
        const began = performance.now();
        if (lifecycle.signal.aborted) {
          return {
            index,
            share,
            code: lifecycle.stopExitCode() ?? 143,
            output: '',
            junit,
            ms: 0,
          };
        }
        try {
          const result = await runNativeCommand({
            executable: process.execPath,
            args: [
              'test',
              '--timeout',
              String(TEST_TIMEOUT_MS),
              ...flags,
              '--reporter=junit',
              `--reporter-outfile=${junit}`,
              ...share.files,
            ],
            cwd: ROOT,
            envPolicy: 'ambient',
            signal: lifecycle.signal,
            group: 'own',
            stop: {
              target: 'group',
              signal: 'SIGTERM',
              graceMs: SHARD_STOP_GRACE_MS,
              killOn: lifecycle.killSignal,
            },
            descendants: 'terminate-after-leader',
            ownerLoss: 'terminate',
            capture: true,
            maxOutputBytes: MAX_SHARD_OUTPUT_BYTES,
            cleanupTimeoutMs: SHARD_CLEANUP_TIMEOUT_MS,
          });
          const decoder = new TextDecoder();
          const rawOutput = `${decoder.decode(result.stdout)}${decoder.decode(result.stderr)}`;
          const code = exitCodeOf(result.exitCode, result.signal);
          const output =
            result.exitCode === null && result.signal !== null
              ? `${rawOutput}${rawOutput.endsWith('\n') || rawOutput === '' ? '' : '\n'}(terminated by ${result.signal})\n`
              : rawOutput;
          return { index, share, code, output, junit, ms: performance.now() - began };
        } catch (error) {
          if (lifecycle.signal.aborted) {
            if (error instanceof NativeCommandError && error.code === 'COMMAND_CLEANUP') {
              console.error(
                `test-shards: cleanup failed for share ${index + 1}: ${error.message}`,
              );
            }
            return {
              index,
              share,
              code: lifecycle.stopExitCode() ?? 143,
              output: '',
              junit,
              ms: performance.now() - began,
            };
          }
          const detail = error instanceof Error ? error.message : String(error);
          return {
            index,
            share,
            code: 1,
            output: `${detail}\n`,
            junit,
            ms: performance.now() - began,
          };
        }
      };

      const settled = await Promise.allSettled(
        shares.map((share, index) => runShare(share, index)),
      );
      const results = settled.map((item, index) => {
        if (item.status === 'fulfilled') return item.value;
        const share = shares[index] ?? { files: [], ms: 0 };
        return {
          index,
          share,
          code: 1,
          output: `${item.reason instanceof Error ? item.reason.message : String(item.reason)}\n`,
          junit: join(outDir, `${index}.xml`),
          ms: 0,
        };
      });

      const stopCode = lifecycle.stopExitCode();
      if (stopCode !== null) return stopCode;

      const timings: Record<string, number> = { ...known };
      let updatedTimings = false;
      for (const result of results) {
        const head = `share ${result.index + 1}/${results.length}: ${result.share.files.length} files, ${(result.ms / 1000).toFixed(1)}s, exit ${result.code}`;
        if (result.code === 0) {
          console.log(head);
        } else {
          console.log(`${head} — FAILED, its output follows`);
          console.log(result.output);
        }
        try {
          const perFile = new Map<string, number>();
          for (const entry of readFileSync(result.junit, 'utf8').matchAll(
            /<testcase\b[^>]*>/g,
          )) {
            const file = /\bfile="([^"]+)"/.exec(entry[0])?.[1];
            const seconds = Number(/\btime="([\d.]+)"/.exec(entry[0])?.[1] ?? 0);
            if (file === undefined) continue;
            const key = relative(ROOT, resolve(ROOT, file));
            if (key.startsWith('..') || isAbsolute(key)) continue;
            perFile.set(key, (perFile.get(key) ?? 0) + seconds * 1000);
          }
          for (const [file, ms] of perFile) {
            timings[file] = Math.round(ms);
            updatedTimings = true;
          }
        } catch {
          // A failed share without JUnit output leaves previous timings intact.
        }
      }

      if (updatedTimings) {
        try {
          mkdirSync(dirname(TIMINGS_PATH), { recursive: true });
          writeFileSync(TIMINGS_PATH, `${JSON.stringify(timings)}\n`);
        } catch {
          // Timing persistence is best-effort only.
        }
      }

      try {
        const totals = aggregateShardReceipts(
          results.map((result) => ({
            index: result.index,
            expectedFiles: result.share.files.length,
            code: result.code,
            output: result.output,
          })),
          files.length,
        );
        console.log(
          formatAggregatedReceipt(totals, results.length, performance.now() - started),
        );
        return 0;
      } catch (error) {
        console.error(
          `test-shards: ${error instanceof Error ? error.message : String(error)}`,
        );
        return 1;
      }
    } finally {
      rmSync(outDir, { recursive: true, force: true });
    }
  } finally {
    lifecycle.dispose();
  }
}

if (import.meta.main && !bootstrapPackageProcess()) {
  process.exitCode = await runMain(process.argv.slice(2));
}
