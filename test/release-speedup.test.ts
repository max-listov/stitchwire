import { expect, test } from 'bun:test';
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { parseBunTestReceipt } from '../scripts/clean-build-receipt.ts';
import { verifyUploadedAssets } from '../scripts/publish-upload-check.ts';
import {
  aggregateShardReceipts,
  dealShares,
  discoverTestFiles,
  formatAggregatedReceipt,
  sharesFor,
} from '../scripts/test-shards.ts';

test('discoverTestFiles matches repository tests outside test/ and skips node_modules, dist, and dot-directories', () => {
  const repoFiles = discoverTestFiles();
  expect(repoFiles).toContain('scripts/standalone-socket-io.test.ts');
  expect(repoFiles).toContain('test/release-speedup.test.ts');
  expect(repoFiles.some((file) => file.startsWith('node_modules/') || file.startsWith('dist/'))).toBe(false);

  const scratch = mkdtempSync(join(tmpdir(), 'wire-discover-tests-'));
  try {
    for (const rel of [
      'packages/a/foo.test.ts',
      'scripts/bar.spec.ts',
      'test/baz_test.mts',
      'test/helper.ts',
      'dist/built.test.ts',
      'node_modules/pkg/dep.test.ts',
      '.git/hook.test.ts',
    ]) {
      const full = join(scratch, rel);
      mkdirSync(join(full, '..'), { recursive: true });
      writeFileSync(full, '');
    }
    expect(discoverTestFiles(scratch)).toEqual([
      'packages/a/foo.test.ts',
      'scripts/bar.spec.ts',
      'test/baz_test.mts',
    ]);
  } finally {
    rmSync(scratch, { recursive: true, force: true });
  }
});

test('sharesFor scales parallel shards with free cores and stays bounded under load', () => {
  expect(sharesFor(18, 2)).toBe(6);
  expect(sharesFor(18, 12)).toBe(5);
  expect(sharesFor(18, 20)).toBe(3);
  expect(sharesFor(2, 0)).toBe(2);
  expect(sharesFor(1, 0)).toBe(1);
});

test('dealShares distributes heaviest files first onto lightest shares and falls back cleanly for unseen files', () => {
  const files = ['test/a.test.ts', 'test/b.test.ts', 'test/c.test.ts', 'test/d.test.ts', 'test/e.test.ts'];
  const shares = dealShares(files, 2, {
    'test/a.test.ts': 10_000,
    'test/b.test.ts': 6_000,
    'test/c.test.ts': 5_000,
    'test/d.test.ts': 1_000,
  });
  expect(shares).toHaveLength(2);
  // Heaviest file (`a`, 10s) sits opposite `b` (6s) + unseen `e` (avg 5.5s), then `c` (5s) + `d` (1s).
  expect(shares[0]?.files).toContain('test/a.test.ts');
  expect(shares[1]?.files).toContain('test/b.test.ts');
  expect(shares[1]?.files).toContain('test/e.test.ts');
  expect(Math.abs((shares[0]?.ms ?? 0) - (shares[1]?.ms ?? 0))).toBeLessThan(3_000);
  const allDealt = shares.flatMap((share) => share.files).sort();
  expect(allDealt).toEqual([...files].sort());
});

test('aggregateShardReceipts sums exact counts, handles assert-only shards, formats parseable Bun summary, and fails closed on any discrepancy', () => {
  const shareAssertOnly = '\n 9 pass\n 0 fail\nRan 9 tests across 1 file. [210.3s]\n';
  const shareA =
    '\n 120 pass\n 1 skip\n 0 fail\n 900 expect() calls\nRan 121 tests across 20 files. [12.3s]\n';
  const shareB = '\n 80 pass\n 0 fail\n 450 expect() calls\nRan 80 tests across 15 files. [10.1s]\n';
  const totals = aggregateShardReceipts(
    [
      { index: 0, expectedFiles: 1, code: 0, output: shareAssertOnly },
      { index: 1, expectedFiles: 20, code: 0, output: shareA },
      { index: 2, expectedFiles: 15, code: 0, output: shareB },
    ],
    36,
  );
  expect(totals).toEqual({ pass: 209, skip: 1, fail: 0, assertions: 1350, files: 36 });

  const formatted = formatAggregatedReceipt(totals, 3, 210_340);
  expect(parseBunTestReceipt(formatted)).toEqual({ pass: 209, skip: 1, fail: 0, assertions: 1350 });

  // Negative controls: non-zero exit, missing file count, invalid/todo receipt, or zero total assertions must throw.
  expect(() =>
    aggregateShardReceipts([{ index: 0, expectedFiles: 20, code: 1, output: shareA }], 20),
  ).toThrow('exit code 1');
  expect(() =>
    aggregateShardReceipts([{ index: 0, expectedFiles: 21, code: 0, output: shareA }], 21),
  ).toThrow('dealt 21 file(s) but Bun ran 20');
  expect(() =>
    aggregateShardReceipts(
      [
        {
          index: 0,
          expectedFiles: 2,
          code: 0,
          output: '\n 2 pass\n 1 todo\n 0 fail\n 4 expect() calls\nRan 3 tests across 2 files.\n',
        },
      ],
      2,
    ),
  ).toThrow('Missing successful full-test receipt');
  expect(() =>
    aggregateShardReceipts([{ index: 0, expectedFiles: 1, code: 0, output: shareAssertOnly }], 1),
  ).toThrow('expected at least 1 expect() call across shares');
  expect(() =>
    aggregateShardReceipts(
      [
        {
          index: 0,
          expectedFiles: 1,
          code: 0,
          output: '\n 2 pass\n 0 fail\n 4 expect() calls\nRan 3 tests across 1 file.\n',
        },
      ],
      1,
    ),
  ).toThrow('ran 3 test(s) vs 2 accounted');
});

test('verifyUploadedAssets runs bounded parallel digest verification and fails closed on unexpected, missing, or altered assets', async () => {
  const expected = new Map<string, string>();
  const names: string[] = [];
  for (let i = 0; i < 14; i += 1) {
    const name = `asset-${i}.tgz`;
    names.push(name);
    expected.set(name, `sha-${i}`);
  }

  let active = 0;
  let peak = 0;
  const seen: string[] = [];
  await verifyUploadedAssets(
    names,
    expected,
    async (name) => {
      active += 1;
      peak = Math.max(peak, active);
      seen.push(name);
      await Bun.sleep(5);
      active -= 1;
      return { digest: expected.get(name) ?? 'missing' };
    },
    4,
  );
  expect(peak).toBeGreaterThan(1);
  expect(peak).toBeLessThanOrEqual(4);
  expect(seen.sort()).toEqual([...names].sort());

  // Negative control 1: unexpected asset fails before calling `fetchDigest`.
  let downloads = 0;
  await expect(
    verifyUploadedAssets(
      ['asset-0.tgz', 'rogue.tgz'],
      expected,
      async () => {
        downloads += 1;
        return { digest: 'sha-0' };
      },
      4,
    ),
  ).rejects.toThrow('unexpected release asset: rogue.tgz');
  expect(downloads).toBe(0);

  // Negative control 2: digest mismatch refuses publication.
  await expect(
    verifyUploadedAssets(
      ['asset-0.tgz', 'asset-1.tgz'],
      expected,
      async (name) => ({ digest: name === 'asset-1.tgz' ? 'tampered' : 'sha-0' }),
      4,
    ),
  ).rejects.toThrow('uploaded asset-1.tgz differs from candidate');

  // Negative control 3: download problem propagates clearly.
  await expect(
    verifyUploadedAssets(
      ['asset-0.tgz'],
      expected,
      async () => ({ problem: 'could not be downloaded: gh exited 1' }),
      4,
    ),
  ).rejects.toThrow('asset-0.tgz: could not be downloaded: gh exited 1');
});
