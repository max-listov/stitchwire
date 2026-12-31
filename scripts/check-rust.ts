/**
 * Verifies the Rust `stitchwire-client` crate (`rust/`): formatting, strict Clippy lints
 * (including zero `unwrap`/`expect`/`panic`/`indexing_slicing`), and unit/fixture/socket tests.
 */

import { existsSync } from 'node:fs';
import { homedir } from 'node:os';
import { join, resolve } from 'node:path';
import { processEnv } from '../packages/local-client/src/env.ts';

const RUST_DIR = resolve(import.meta.dir, '../rust');

function requireCargo(): string {
  const fromPath = Bun.which('cargo');
  if (fromPath !== null) return fromPath;
  const homeCargo = join(homedir(), '.cargo', 'bin', 'cargo');
  if (existsSync(homeCargo)) return homeCargo;
  throw new Error(
    'cargo not found on PATH or ~/.cargo/bin; install Rust to run check:rust',
  );
}

const cargoBin = requireCargo();

const cargoBinDir = join(homedir(), '.cargo', 'bin');
const env = {
  ...processEnv,
  PATH: `${cargoBinDir}:${processEnv.PATH ?? '/usr/bin:/bin'}`,
};

async function runStep(label: string, args: string[]): Promise<void> {
  console.log(`→ rust: ${label}`);
  const proc = Bun.spawn([cargoBin, ...args], {
    cwd: RUST_DIR,
    env,
    stdout: 'inherit',
    stderr: 'inherit',
  });
  const code = await proc.exited;
  if (code !== 0) {
    throw new Error(`rust check '${label}' exited with code ${code}`);
  }
}

await runStep('fmt', ['fmt', '--check']);
await runStep('clippy', ['clippy', '--locked', '--all-targets', '--', '-D', 'warnings']);
await runStep('test', ['test', '--locked']);
