import { mkdtempSync, rmSync } from 'node:fs';
import { basename, join } from 'node:path';

// A short, process-owned directory keeps Unix paths bounded on both supported kernels.
let root: string | null = null;

export function temporaryFile(name: string): string {
  if (name === '' || name === '.' || name === '..' || basename(name) !== name)
    throw new Error('Test scratch file must be a basename');
  if (root === null) {
    root = mkdtempSync('/tmp/wire-test-');
    process.once('exit', removeTemporary);
  }
  return join(root, name);
}

/** Called at the exit of a plain process, and after the last test of a test process (`test/cleanup.ts`). */
export function removeTemporary(): void {
  if (root !== null) rmSync(root, { recursive: true, force: true });
  root = null;
}
