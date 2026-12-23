import { existsSync, readdirSync, rmSync } from 'node:fs';
import { join } from 'node:path';
import { paths } from '../../config/paths.ts';
import { fail } from '../io.ts';

const DEFAULT_KEEP = 2;
const USAGE = 'usage: stitchwire prune-rollbacks [--keep N]';
const POSITIVE_INTEGER = /^[1-9]\d*$/;
const INVALID_KEEP_MESSAGE = '--keep expects a whole number of roots to keep, at least 1';

/**
 * Parse `prune-rollbacks` arguments strictly before any filesystem access.
 *
 * Prune deletes rollback roots permanently, so typos, inline assignments (`--keep=N`), duplicate
 * flags, unknown options or unexpected positional arguments are refused rather than falling back
 * to the default keep count.
 */
function parseKeepCount(args: string[]): number {
  let keep: number | undefined;

  for (let i = 0; i < args.length; i += 1) {
    const arg = args[i];
    if (arg === undefined) continue;
    if (arg === '--keep') {
      if (keep !== undefined) fail(`duplicate option '--keep'\n${USAGE}`);
      const raw = args[i + 1];
      if (raw === undefined || !POSITIVE_INTEGER.test(raw)) fail(INVALID_KEEP_MESSAGE);
      const parsed = Number(raw);
      if (!Number.isSafeInteger(parsed) || parsed < 1) fail(INVALID_KEEP_MESSAGE);
      keep = parsed;
      i += 1;
      continue;
    }
    if (arg.startsWith('--keep=')) {
      if (keep !== undefined) fail(`duplicate option '--keep'\n${USAGE}`);
      fail(`unknown option '${arg}' (use '--keep N')\n${USAGE}`);
    }
    if (arg === '--') fail(`unexpected argument '--'\n${USAGE}`);
    if (arg.startsWith('-') && arg.length > 1) fail(`unknown option '${arg}'\n${USAGE}`);
    fail(`unexpected argument '${arg}'\n${USAGE}`);
  }

  return keep === undefined ? DEFAULT_KEEP : keep;
}

/** `stitchwire prune-rollbacks`: drop all but the newest rollback roots. */
export function runPruneRollbacks(argv: string[]): number {
  // Every release leaves a copy of the binary and the configs behind. Keeping them is the whole
  // point; keeping ALL of them means ten copies of a 1.4 MB binary on every node after ten
  // releases, and no procedure that says when they go.
  const keep = parseKeepCount(argv.slice(1));
  const root = join(paths.stateDir, 'rollback');
  if (!existsSync(root)) {
    console.log(`no rollback roots under ${root}`);
    return 0;
  }
  const roots = readdirSync(root, { withFileTypes: true })
    .filter((entry) => entry.isDirectory())
    .map((entry) => entry.name)
    // Numbers compared as numbers: a plain sort puts v0.43.10 before v0.43.9 and would prune the
    // newest root. Timestamp-named roots from before version naming sort ahead of every version.
    .sort(new Intl.Collator('en', { numeric: true }).compare);
  const stale = roots.slice(0, Math.max(0, roots.length - keep));
  for (const name of stale) rmSync(join(root, name), { recursive: true, force: true });
  const kept = roots.slice(Math.max(0, roots.length - keep));
  console.log(
    `removed ${stale.length}, kept ${kept.length}: ${kept.join(', ') || '(none)'}`,
  );
  if (stale.length > 0) console.log(`removed: ${stale.join(', ')}`);
  return 0;
}
