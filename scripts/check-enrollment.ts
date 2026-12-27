/**
 * Standalone consumer acceptance of enrollment: every scenario of the registry against the
 * program a release has for this system, or the one `--artifact` names. `--systemd` runs them as a real, uniquely named Linux installation and adds the
 * scenarios only such a host can run. `--part 2/4` runs every fourth scenario from the second, so that
 * several hosts share the list; the last line names how many ran. `bun test` runs the same registry against the source entry.
 */
import assert from 'node:assert/strict';
import { mkdtempSync, rmSync } from 'node:fs';
import { join, resolve } from 'node:path';
import { flagValue } from '../packages/runtime/src/cli/configuration.ts';
import type { Check } from '../test/enrollment-scenarios/enrolled.ts';
import { scenarios } from '../test/enrollment-scenarios/registry.ts';
import { buildProgram, thisSystem } from './release/program.ts';

const crashRunner = resolve(
  flagValue(process.argv, '--crash-runner') ??
    join(import.meta.dir, '../test/fixtures/enrollment-crash.ts'),
);
const systemd = process.argv.includes('--systemd');
if (systemd && process.platform !== 'linux')
  throw new Error('systemd acceptance requires Linux');
const installation = mkdtempSync('/tmp/we-installed-');
const given = flagValue(process.argv, '--artifact');
const binary =
  given === undefined
    ? (
        await buildProgram({
          ...{ system: thisSystem(), release: false },
          outputPath: join(installation, 'stitchwire'),
        })
      ).path
    : resolve(given);

let checks = 0;
let scenario = '';
const check: Check = (condition, label) => {
  assert(condition, `${scenario}: ${label}`);
  checks++;
  console.log(JSON.stringify({ scenario, stage: label, checks, failures: 0 }));
};
const [part = 1, parts = 1] = (flagValue(process.argv, '--part') ?? '1/1')
  .split('/')
  .map(Number);
if (!(part >= 1 && part <= parts)) throw new Error('usage: --part <n>/<of>');
const selected = scenarios
  .filter(({ host }) => host === 'any' || systemd)
  .filter((_, index) => index % parts === part - 1);
try {
  for (const { name, run } of selected) {
    scenario = name;
    await run({ entry: binary, crashRunner, systemd, check });
  }
  console.log(
    JSON.stringify({
      status: 'passed',
      scenarios: selected.length,
      checks,
      failures: 0,
      platform: process.platform,
      arch: process.arch,
      bun: Bun.version,
      systemd,
    }),
  );
} finally {
  rmSync(installation, { recursive: true, force: true });
}
