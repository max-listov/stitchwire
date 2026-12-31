import { beforeAll } from 'bun:test';
import { mkdirSync } from 'node:fs';
import { join } from 'node:path';
import { withExclusiveLock } from 'stitchkit/files';

const SWIFT_PACKAGE_DIR = join(import.meta.dir, '../swift');
export const hasSwift = process.platform === 'darwin' && Bun.which('swift') !== null;

/** A first build compiles the zstd decoder and the full package: 12 s on a free Mac, several times that on a busy one. */
const COLD_BUILD_MS = 180_000;

let cachedBinaryPromise: Promise<string> | undefined;

/**
 * Builds the `WireDriver` Swift test harness once per process and serialises concurrent
 * `swift build` invocations across processes via an exclusive lock file, preventing SwiftPM's
 * SQLite `build.db` from failing with `database is locked` when multiple Swift tests run in parallel.
 * The lock lies in the build folder it guards: every shard of a run has a temporary folder of its own.
 */
export function swiftDriverBinary(): Promise<string> {
  if (cachedBinaryPromise !== undefined) return cachedBinaryPromise;
  const buildDir = join(SWIFT_PACKAGE_DIR, '.build');
  mkdirSync(buildDir, { recursive: true });
  const lockPath = join(buildDir, 'wire-driver.lock');
  const run = withExclusiveLock(
    lockPath,
    async () => {
      const build = Bun.spawn(['swift', 'build', '--product', 'WireDriver'], {
        cwd: SWIFT_PACKAGE_DIR,
        stdout: 'pipe',
        stderr: 'inherit',
      });
      const stdout = await new Response(build.stdout).text();
      const exitCode = await build.exited;
      if (exitCode !== 0) {
        throw new Error(stdout || `swift build exited with code ${exitCode}`);
      }
      const shown = Bun.spawn(['swift', 'build', '--show-bin-path'], {
        cwd: SWIFT_PACKAGE_DIR,
        stdout: 'pipe',
        stderr: 'inherit',
      });
      const binDir = (await new Response(shown.stdout).text()).trim();
      const shownExit = await shown.exited;
      if (shownExit !== 0 || binDir.length === 0) {
        throw new Error(`swift build --show-bin-path exited with code ${shownExit}`);
      }
      return join(binDir, 'WireDriver');
    },
    { timeoutMs: COLD_BUILD_MS },
  ).catch((error: unknown) => {
    cachedBinaryPromise = undefined;
    throw error;
  });
  cachedBinaryPromise = run;
  return run;
}

/**
 * Builds the driver before the tests of a file. Inside a test the build would spend that test's own
 * hang bound, and Bun kills the compiler when the bound is over.
 */
export function buildSwiftDriverFirst(): void {
  if (hasSwift) beforeAll(async () => void (await swiftDriverBinary()), COLD_BUILD_MS);
}
