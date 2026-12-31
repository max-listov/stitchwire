#!/usr/bin/env bun
/**
 * Full repository verification pipeline organized into dependency-respecting parallel waves:
 *
 *   1. Wave 1 (parallel, fail-fast): `typecheck`, `lint` (the whole `devkit quality check`), `build`.
 *   2. Wave 2 (parallel): sharded `bun run test` alongside the independent post-build runtime,
 *      package, boundary, and security checks (keeping `dependency-inventory` strictly before
 *      `check:runtime-package` because the latter packs `dist/THIRD_PARTY_NOTICES.txt`).
 *      `bun run test` starts at most six shards: more brokers and agents beside each other contend for
 *      the loopback and the disk. Its output is flushed last so `check-clean-build.ts`
 *      (`parseBunTestReceipt`) reads the summary of the whole suite and not that of another check.
 */
import { resolve } from 'node:path';

const root = resolve(import.meta.dir, '..');
/** Bound concurrent post-build checks running alongside sharded tests to avoid host contention. */
const POST_BUILD_CONCURRENCY = 3;

interface StepResult {
  label: string;
  exitCode: number;
  stdout: string;
  stderr: string;
  elapsedMs: number;
}

async function runBuffered(label: string, argv: string[]): Promise<StepResult> {
  const started = performance.now();
  const child = Bun.spawn(argv, { cwd: root, stdout: 'pipe', stderr: 'pipe' });
  const [stdout, stderr, exitCode] = await Promise.all([
    new Response(child.stdout).text(),
    new Response(child.stderr).text(),
    child.exited,
  ]);
  return { label, exitCode, stdout, stderr, elapsedMs: performance.now() - started };
}

function flushResult(result: StepResult): void {
  console.log(
    `$ ${result.label} (${(result.elapsedMs / 1000).toFixed(1)}s, exit ${result.exitCode})`,
  );
  if (result.stdout.trim() !== '')
    process.stdout.write(
      result.stdout.endsWith('\n') ? result.stdout : `${result.stdout}\n`,
    );
  if (result.stderr.trim() !== '')
    process.stderr.write(
      result.stderr.endsWith('\n') ? result.stderr : `${result.stderr}\n`,
    );
}

async function runWave(
  tasks: ReadonlyArray<() => Promise<StepResult[]>>,
  concurrency: number,
  flushImmediately = true,
): Promise<StepResult[]> {
  let cursor = 0;
  const allResults: StepResult[] = [];
  const workers = Array.from(
    { length: Math.min(concurrency, tasks.length) },
    async () => {
      while (cursor < tasks.length) {
        const index = cursor;
        cursor += 1;
        const task = tasks[index];
        if (task === undefined) return;
        const results = await task();
        for (const result of results) {
          allResults.push(result);
          if (flushImmediately) flushResult(result);
        }
      }
    },
  );
  await Promise.all(workers);
  return allResults;
}

function throwOnFailures(results: readonly StepResult[]): void {
  const failed = results.filter((result) => result.exitCode !== 0);
  if (failed.length > 0) {
    throw new Error(
      `verify failed: ${failed.map((item) => `${item.label} (exit ${item.exitCode})`).join(', ')}`,
    );
  }
}

const started = performance.now();

// Wave 1: fail-fast static checks and compiled runtime build have disjoint outputs.
const wave1Results = await runWave(
  [
    async () => [await runBuffered('bun run typecheck', ['bun', 'run', 'typecheck'])],
    async () => [await runBuffered('bun run lint', ['bun', 'run', 'lint'])],
    async () => [await runBuffered('bun run check:rust', ['bun', 'run', 'check:rust'])],
    async () => [await runBuffered('bun run build', ['bun', 'run', 'build'])],
  ],
  4,
);
throwOnFailures(wave1Results);

// Wave 2: sharded test suite and post-build artifact/package/boundary checks have disjoint targets
// (`test/` and `scripts/*.test.ts` never read or mutate `dist/`). Flush `bun run test` last so
// `parseBunTestReceipt` always reads its aggregated Bun summary block at the end of verification.
const [testResult, postBuildResults] = await Promise.all([
  runBuffered('bun run test', ['bun', 'run', 'test']),
  runWave(
    [
      async () => [
        await runBuffered('bun run check:enrollment', ['bun', 'run', 'check:enrollment']),
      ],
      async () => [
        await runBuffered('bun run check:client-package', [
          'bun',
          'run',
          'check:client-package',
        ]),
      ],
      async () => {
        const inventory = await runBuffered('bun scripts/dependency-inventory.ts', [
          'bun',
          'scripts/dependency-inventory.ts',
        ]);
        if (inventory.exitCode !== 0) return [inventory];
        const runtimePkg = await runBuffered('bun run check:runtime-package', [
          'bun',
          'run',
          'check:runtime-package',
        ]);
        return [inventory, runtimePkg];
      },
      async () => [
        await runBuffered('bun run check:runtime', ['bun', 'run', 'check:runtime']),
      ],
      async () => [
        await runBuffered('bun scripts/publication-guard.ts', [
          'bun',
          'scripts/publication-guard.ts',
        ]),
      ],
      async () => [
        await runBuffered('bun run audit:content', ['bun', 'run', 'audit:content']),
      ],
    ],
    POST_BUILD_CONCURRENCY,
  ),
]);
flushResult(testResult);
throwOnFailures([...postBuildResults, testResult]);

console.log(
  `✓ verify completed in ${((performance.now() - started) / 1000).toFixed(1)}s`,
);
