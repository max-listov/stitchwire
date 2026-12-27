/**
 * `stitchwire service install|status|settle|uninstall`: the halves of the wire as services of this
 * machine, under launchd on macOS and under systemd on Linux.
 */

import { parseArgs } from 'node:util';
import { ServiceObstacle } from '../../macos/service.ts';
import { RELEASE_VERSION } from '../../release-version.ts';
import type { HalfStatus } from '../../service/half.ts';
import { assertInstalledProgram, halfToInstall, standing } from '../../service/here.ts';
import { migrateMachineFolders } from '../../service/machine-folders.ts';
import {
  registerInstalledProgram,
  reportRegistrationFailure,
  unregisterInstalledProgram,
} from '../../service/program-registration.ts';
import { assertOutside, type StandingHalf, settle } from '../../service/settle.ts';
import { fail, out } from '../io.ts';
import type { CliStepRecorder } from '../step-outcome.ts';
import { aboveCeiling } from './status-brief.ts';

const USAGE =
  'usage: stitchwire service <install [agent|broker] | status | settle | uninstall [agent|broker] | migrate-folders> [--json]';
/** The rule of this machine said no and nothing was changed; 1 stays for what broke. */
const EXIT_REFUSED = 2;

function describeStatus(
  name: string,
  status: HalfStatus,
  version: string | null,
): string {
  const { installed, running, pid, lastExit, unfinished, log, remark } = status;
  const state = running
    ? `running ${version ?? 'and not answering'} (pid ${pid})`
    : unfinished
      ? 'an installation of it was cut off: `stitchwire service install` finishes it'
      : installed
        ? `installed, not running${lastExit === null ? '' : `: ${lastExit}`}`
        : 'not installed';
  return [`${name}  ${state}`, ...(installed ? [`  log  ${log}`] : [])]
    .concat(remark === null ? [] : [`  ${remark}`])
    .join('\n');
}

const warn = (line: string): void => console.error(line);

/** A move is finished or undone, never left between two places: Ctrl-C waits for that. */
function finishBeforeStopping(): void {
  const finishFirst = (): void => {};
  process.on('SIGINT', finishFirst);
  process.on('SIGTERM', finishFirst);
}

/** An installer calls this after every change of the program; see `settle`. */
async function settleHere(): Promise<void> {
  let found: StandingHalf[];
  try {
    found = await standing();
  } catch (error) {
    if (!(error instanceof ServiceObstacle)) throw error;
    // The service of this account belongs to somebody else: there is none here to follow the program.
    warn(error.message);
    return;
  }
  await settle(found, { version: RELEASE_VERSION, aboveCeiling, say: warn });
}

export async function runService(
  argv: string[],
  record?: CliStepRecorder,
): Promise<number> {
  let parsed: { values: { json: boolean }; positionals: string[] };
  try {
    parsed = parseArgs({
      args: argv,
      allowPositionals: true,
      options: { json: { type: 'boolean', default: false } },
    });
  } catch (error) {
    fail(`${error instanceof Error ? error.message : String(error)}\n${USAGE}`);
  }
  const [action, named, ...extra] = parsed.positionals;
  const takesRole = action === 'install' || action === 'uninstall';
  const isRole = named === undefined || named === 'agent' || named === 'broker';
  if (extra.length > 0 || !isRole || (named !== undefined && !takesRole)) fail(USAGE);
  if (process.platform !== 'darwin' && process.platform !== 'linux')
    fail(`stitchwire has no service for ${process.platform}`, 'UNSUPPORTED_PLATFORM');
  const role = named ?? 'agent';
  const print = (value: object, text: string) =>
    out(parsed.values.json ? `${JSON.stringify(value)}\n` : `${text}\n`);

  try {
    switch (action) {
      case 'status': {
        const seen = await Promise.all(
          (await standing()).map(async ({ half }) => {
            const [status, reading] = await Promise.all([
              half.status(),
              half.read(AbortSignal.timeout(5_000)).catch(() => null),
            ]);
            return {
              name: half.name,
              role: half.role,
              version: reading?.version ?? null,
              ...status,
            };
          }),
        );
        await print(
          seen,
          seen.map((one) => describeStatus(one.name, one, one.version)).join('\n') ||
            'no service of StitchWire is installed',
        );
        record?.({
          state: 'succeeded',
          output: {
            services: seen.map(
              ({ name, role: halfRole, version, installed, running }) => ({
                name,
                role: halfRole,
                version,
                installed,
                running,
              }),
            ),
            running: seen.filter((one) => one.running).length,
          },
        });
        return 0;
      }
      case 'install': {
        assertInstalledProgram();
        const half = await halfToInstall(role);
        await assertOutside(half);
        finishBeforeStopping();
        const { action: done, pid } = await half.install();
        reportRegistrationFailure(registerInstalledProgram(), warn);
        await print(
          { name: half.name, action: done, pid },
          `${half.name} is ${done === 'unchanged' ? 'up to date' : done} and answers (pid ${pid})`,
        );
        return 0;
      }
      case 'settle':
        finishBeforeStopping();
        await settleHere();
        reportRegistrationFailure(registerInstalledProgram(), warn);
        return 0;
      case 'uninstall': {
        const mine = (await standing()).filter(({ half }) => half.role === role);
        for (const { half } of mine) await half.uninstall();
        if ((await standing()).length === 0)
          reportRegistrationFailure(unregisterInstalledProgram(), warn);
        const removed = mine.map(({ half }) => half.name);
        await print(
          { removed },
          removed.length > 0
            ? `${removed.join(', ')} is removed`
            : 'there was no service',
        );
        return 0;
      }
      case 'migrate-folders': {
        if (process.platform !== 'linux')
          fail(
            'machine folder migration applies to Linux machine services only',
            'UNSUPPORTED_PLATFORM',
          );
        const active = (
          await Promise.all(
            (
              await standing()
            ).map(async ({ half }) => ({
              name: half.name,
              running: (await half.status()).running,
            })),
          )
        ).filter((entry) => entry.running);
        if (active.length > 0)
          fail(
            `stop running services before migrating folders: ${active.map((entry) => entry.name).join(', ')}`,
            'SERVICE_RUNNING',
          );
        const migrated = await migrateMachineFolders();
        const lines = [
          migrated.moved.length > 0
            ? `moved ${migrated.moved.length} folder(s) into ${migrated.folders.config} and ${migrated.folders.data}`
            : `nothing to move; machine folders are ${migrated.folders.config} and ${migrated.folders.data}`,
          ...migrated.updatedConfigs.map((file) => `updated paths in ${file}`),
        ];
        await print(migrated, lines.join('\n'));
        return 0;
      }
      default:
        return fail(USAGE);
    }
  } catch (error) {
    // One sentence: an installer shows the last line as the reason.
    console.error(
      (error instanceof Error ? error.message : String(error)).replaceAll('\n', ' '),
    );
    if (error instanceof ServiceObstacle) {
      record?.({ state: 'refused', code: 'SERVICE_OBSTACLE' });
      return EXIT_REFUSED;
    }
    record?.({ state: 'failed', code: 'SERVICE_FAILED' });
    return 1;
  }
}
