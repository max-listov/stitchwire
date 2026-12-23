/**
 * Argument validation for `stitchwire prune-rollbacks`.
 *
 * Prune deletes rollback roots permanently, so a typo or malformed flag must never fall back to
 * the default keep count and remove directories the operator intended to preserve.
 */

import { expect, test } from 'bun:test';
import {
  existsSync,
  mkdirSync,
  mkdtempSync,
  readdirSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

const CLI_PATH = join(
  import.meta.dir,
  '..',
  'packages',
  'runtime',
  'src',
  'cli',
  'main.ts',
);
const ROLLBACK_ROOTS = ['v0.1.0', 'v0.2.0', 'v0.9.0', 'v0.10.0', 'v0.11.0'] as const;

async function runPrune(
  args: string[],
  stateDir: string,
): Promise<{ code: number; stdout: string; stderr: string }> {
  const proc = Bun.spawn(['bun', CLI_PATH, 'prune-rollbacks', ...args], {
    stdout: 'pipe',
    stderr: 'pipe',
    env: { ...process.env, STITCHWIRE_STATE_DIR: stateDir },
  });
  const [stdout, stderr, code] = await Promise.all([
    new Response(proc.stdout).text(),
    new Response(proc.stderr).text(),
    proc.exited,
  ]);
  return { code, stdout, stderr };
}

function seedRollbackRoots(stateDir: string): string {
  const rollbackDir = join(stateDir, 'rollback');
  for (const name of ROLLBACK_ROOTS) {
    mkdirSync(join(rollbackDir, name), { recursive: true });
    writeFileSync(join(rollbackDir, name, 'marker.txt'), name);
  }
  return rollbackDir;
}

const MALFORMED_CASES: ReadonlyArray<{
  label: string;
  args: string[];
  errorFragment: string;
}> = [
  { label: 'missing value after --keep', args: ['--keep'], errorFragment: 'at least 1' },
  {
    label: '--keep=3 inline assignment',
    args: ['--keep=3'],
    errorFragment: 'unknown option',
  },
  {
    label: '--keep= empty inline assignment',
    args: ['--keep='],
    errorFragment: 'unknown option',
  },
  { label: '--keep 0', args: ['--keep', '0'], errorFragment: 'at least 1' },
  { label: '--keep -1', args: ['--keep', '-1'], errorFragment: 'at least 1' },
  { label: '--keep 1.5', args: ['--keep', '1.5'], errorFragment: 'at least 1' },
  { label: '--keep 1e2', args: ['--keep', '1e2'], errorFragment: 'at least 1' },
  { label: '--keep +2', args: ['--keep', '+2'], errorFragment: 'at least 1' },
  { label: '--keep 01', args: ['--keep', '01'], errorFragment: 'at least 1' },
  {
    label: '--keep padded whitespace',
    args: ['--keep', ' 2 '],
    errorFragment: 'at least 1',
  },
  { label: '--keep empty string', args: ['--keep', ''], errorFragment: 'at least 1' },
  {
    label: '--keep unsafe integer',
    args: ['--keep', '99999999999999999999'],
    errorFragment: 'at least 1',
  },
  { label: 'typo flag --kep 7', args: ['--kep', '7'], errorFragment: 'unknown option' },
  {
    label: 'unknown flag --unknown',
    args: ['--unknown'],
    errorFragment: 'unknown option',
  },
  {
    label: 'unsupported flag --dry-run',
    args: ['--dry-run'],
    errorFragment: 'unknown option',
  },
  { label: 'unsupported flag --json', args: ['--json'], errorFragment: 'unknown option' },
  {
    label: 'short flag -k 2',
    args: ['--keep', '3', '-k', '2'],
    errorFragment: 'unknown option',
  },
  {
    label: 'standalone short flag -k 2',
    args: ['-k', '2'],
    errorFragment: 'unknown option',
  },
  {
    label: 'duplicate --keep flags',
    args: ['--keep', '3', '--keep', '4'],
    errorFragment: 'duplicate',
  },
  {
    label: 'duplicate --keep and --keep=',
    args: ['--keep', '3', '--keep=4'],
    errorFragment: 'duplicate',
  },
  {
    label: 'duplicate --keep= forms',
    args: ['--keep=2', '--keep=3'],
    errorFragment: 'unknown option',
  },
  { label: 'bare numeric positional', args: ['7'], errorFragment: 'unexpected argument' },
  {
    label: 'unexpected positional extra',
    args: ['extra'],
    errorFragment: 'unexpected argument',
  },
  {
    label: 'bare option separator --',
    args: ['--'],
    errorFragment: 'unexpected argument',
  },
  {
    label: 'trailing positional after valid --keep',
    args: ['--keep', '3', 'extra'],
    errorFragment: 'unexpected argument',
  },
];

for (const entry of MALFORMED_CASES) {
  test(`prune-rollbacks refuses ${entry.label} without deleting any rollback roots`, async () => {
    const expectedDirs = [...ROLLBACK_ROOTS].sort();
    const stateDir = mkdtempSync(join(tmpdir(), 'stitchwire-prune-malformed-'));
    try {
      const rollbackDir = seedRollbackRoots(stateDir);
      const result = await runPrune(entry.args, stateDir);

      expect(result.code).toBe(1);
      expect(result.stdout).toBe('');
      expect(result.stderr).toContain(entry.errorFragment);
      expect(readdirSync(rollbackDir).sort()).toEqual(expectedDirs);
      for (const name of ROLLBACK_ROOTS) {
        expect(readFileSync(join(rollbackDir, name, 'marker.txt'), 'utf8')).toBe(name);
      }
    } finally {
      rmSync(stateDir, { recursive: true, force: true });
    }
  });
}

const MISSING_STATE_CASES: ReadonlyArray<{
  label: string;
  args: string[];
  errorFragment: string;
}> = [
  { label: 'missing value', args: ['--keep'], errorFragment: 'at least 1' },
  { label: 'zero keep', args: ['--keep', '0'], errorFragment: 'at least 1' },
  { label: 'inline assignment', args: ['--keep=3'], errorFragment: 'unknown option' },
  { label: 'typo flag', args: ['--kep', '7'], errorFragment: 'unknown option' },
  {
    label: 'duplicate flag',
    args: ['--keep', '3', '--keep', '4'],
    errorFragment: 'duplicate',
  },
  { label: 'positional', args: ['extra'], errorFragment: 'unexpected argument' },
  { label: 'separator', args: ['--'], errorFragment: 'unexpected argument' },
];

for (const entry of MISSING_STATE_CASES) {
  test(`prune-rollbacks refuses ${entry.label} before checking a missing state directory`, async () => {
    const parentDir = mkdtempSync(join(tmpdir(), 'stitchwire-prune-missing-'));
    try {
      const missingStateDir = join(parentDir, 'nonexistent-state');
      const result = await runPrune(entry.args, missingStateDir);

      expect(result.code).toBe(1);
      expect(result.stdout).toBe('');
      expect(result.stderr).toContain(entry.errorFragment);
      expect(existsSync(missingStateDir)).toBe(false);
    } finally {
      rmSync(parentDir, { recursive: true, force: true });
    }
  });
}

test('prune-rollbacks defaults to keeping the 2 newest roots using numeric collation', async () => {
  const stateDir = mkdtempSync(join(tmpdir(), 'stitchwire-prune-default-'));
  try {
    const rollbackDir = seedRollbackRoots(stateDir);
    const result = await runPrune([], stateDir);

    expect(result.code).toBe(0);
    expect(result.stderr).toBe('');
    expect(readdirSync(rollbackDir).sort()).toEqual(['v0.10.0', 'v0.11.0']);
    expect(result.stdout).toContain('removed 3, kept 2');
  } finally {
    rmSync(stateDir, { recursive: true, force: true });
  }
});

test('prune-rollbacks --keep 3 preserves the 3 newest versioned roots in numeric order', async () => {
  const stateDir = mkdtempSync(join(tmpdir(), 'stitchwire-prune-keep3-'));
  try {
    const rollbackDir = seedRollbackRoots(stateDir);
    const result = await runPrune(['--keep', '3'], stateDir);

    expect(result.code).toBe(0);
    expect(result.stderr).toBe('');
    expect(readdirSync(rollbackDir).sort()).toEqual(['v0.10.0', 'v0.11.0', 'v0.9.0']);
    expect(result.stdout).toContain('removed 2, kept 3');
  } finally {
    rmSync(stateDir, { recursive: true, force: true });
  }
});

test('prune-rollbacks exits 0 with valid arguments when no rollback directory exists yet', async () => {
  const parentDir = mkdtempSync(join(tmpdir(), 'stitchwire-prune-empty-'));
  try {
    const missingStateDir = join(parentDir, 'nonexistent-state');
    const result = await runPrune(['--keep', '3'], missingStateDir);

    expect(result.code).toBe(0);
    expect(result.stderr).toBe('');
    expect(result.stdout).toContain('no rollback roots under');
  } finally {
    rmSync(parentDir, { recursive: true, force: true });
  }
});
