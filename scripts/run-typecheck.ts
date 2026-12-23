#!/usr/bin/env bun
/** Run all four workspace TypeScript project checks concurrently, failing closed on any error. */
import { resolve } from 'node:path';

const root = resolve(import.meta.dir, '..');

interface TypecheckTarget {
  label: string;
  argv: string[];
  cwd: string;
}

const TARGETS: readonly TypecheckTarget[] = [
  { label: 'root', argv: ['bun', 'x', '--no-install', 'tsc', '--noEmit'], cwd: root },
  {
    label: 'packages/client',
    argv: [
      'bun',
      'x',
      '--no-install',
      'tsc',
      '--project',
      'packages/client/tsconfig.json',
      '--noEmit',
    ],
    cwd: root,
  },
  {
    label: 'packages/contracts',
    argv: ['bun', 'x', '--no-install', 'tsc', '--project', 'tsconfig.json', '--noEmit'],
    cwd: resolve(root, 'packages/contracts'),
  },
  {
    label: 'packages/runtime',
    argv: ['bun', 'x', '--no-install', 'tsc', '--project', 'tsconfig.json', '--noEmit'],
    cwd: resolve(root, 'packages/runtime'),
  },
];

const results = await Promise.all(
  TARGETS.map(async (target) => {
    const child = Bun.spawn(target.argv, {
      cwd: target.cwd,
      stdout: 'pipe',
      stderr: 'pipe',
    });
    const [stdout, stderr, exitCode] = await Promise.all([
      new Response(child.stdout).text(),
      new Response(child.stderr).text(),
      child.exited,
    ]);
    return { target, stdout, stderr, exitCode };
  }),
);

let failed = false;
for (const result of results) {
  if (result.exitCode !== 0) {
    failed = true;
    process.stderr.write(
      `typecheck (${result.target.label}) failed (${result.exitCode}):\n`,
    );
    if (result.stdout) process.stderr.write(result.stdout);
    if (result.stderr) process.stderr.write(result.stderr);
  }
}

if (failed) process.exit(1);
