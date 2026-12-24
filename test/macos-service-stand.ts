import { mkdirSync, mkdtempSync, realpathSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { basename, join } from 'node:path';
import {
  createDefaultLaunchdHostAdapter,
  readLaunchdPlist,
} from 'stitchkit/service-host';
import { z } from 'zod';
import { SERVICE_LABEL } from '../packages/runtime/src/macos/identity.ts';
import {
  createNodeService,
  type NodeServiceOptions,
} from '../packages/runtime/src/macos/service.ts';
import { signingStand } from './macos-signing-stand.ts';

export const TEAM = 'TEAM123456';
const PlistSchema = z.object({ ProgramArguments: z.array(z.string()) });
type Job = { plist: string; argv: string[]; pid: number };

/**
 * A Mac of the test's own in a scratch home: one launchd job list, one keychain, one registry of
 * apps, and an agent that answers as `answer` says. Files, `plutil`, `ditto` and the atomic exchange
 * of directories are real; nothing of the account the test runs under is asked or changed.
 */
export function macosServiceStand() {
  const root = realpathSync(mkdtempSync(join(tmpdir(), 'stitchwire-service-')));
  const home = join(root, 'home.noindex');
  const signing = signingStand([TEAM]);
  const files = createDefaultLaunchdHostAdapter();
  const launchAgents = join(home, 'Library/LaunchAgents');
  const plistPath = join(launchAgents, `${SERVICE_LABEL}.plist`);
  const bun = join(home, '.bun/bin/bun');
  const runtime = join(home, '.local/bin/stitchwire');
  const config = join(home, '.config/stitchwire/node.json');
  const stateDir = join(home, '.local/state/stitchwire');
  for (const dir of [launchAgents, join(home, '.bun/bin'), join(home, '.local/bin')])
    mkdirSync(dir, { recursive: true });
  mkdirSync(join(home, '.config/stitchwire'), { recursive: true });
  writeFileSync(bun, 'bun', { mode: 0o755 });
  writeFileSync(runtime, 'runtime', { mode: 0o755 });

  let job: Job | null = null;
  let clock = 0;
  let pids = 100;
  const starts: string[] = [];
  const stand = {
    root,
    home,
    signing,
    plistPath,
    runtime,
    config,
    get job(): Job | null {
      return job;
    },
    /** The program of every start of the job, in order. */
    starts,
    /** What the agent behind the door says when the job, or nobody, runs. */
    answer: (job: Job | null): string | null => (job === null ? null : '1.0.0'),
    configure: () => writeFileSync(config, '{}'),

    /** A signed app, as a release archive or an earlier release holds it. */
    app(
      directory: string,
      name: string,
      options: { version: string; program: string; team?: string },
    ) {
      const path = join(directory, name);
      mkdirSync(join(path, 'Contents/MacOS'), { recursive: true });
      writeFileSync(join(path, 'Contents/MacOS', options.program), options.version, {
        mode: 0o755,
      });
      writeFileSync(
        join(path, 'Contents/Info.plist'),
        `<?xml version="1.0" encoding="UTF-8"?>
<plist version="1.0"><dict>
  <key>CFBundleIdentifier</key><string>com.stitchwire.app</string>
  <key>CFBundleExecutable</key><string>${options.program}</string>
  <key>CFBundleShortVersionString</key><string>${options.version}</string>
</dict></plist>
`,
      );
      const team = options.team ?? TEAM;
      signing.runner.runCommand('/usr/bin/codesign', [
        ...['--sign', `Developer ID Application: Example (${team})`],
        ...['--options', 'runtime', path],
      ]);
      return path;
    },
    released: (version: string, team = TEAM) =>
      stand.app(
        join(root, `release-${version}-${team}.noindex`),
        'StitchWire Service.app',
        {
          version,
          program: 'StitchWireService',
          team,
        },
      ),

    /** The job as a plist of an earlier release, or of a person, describes it; launchd runs it. */
    async runs(argv: string[], path = plistPath) {
      const strings = argv.map((arg) => `<string>${arg}</string>`).join('');
      writeFileSync(
        path,
        `<?xml version="1.0" encoding="UTF-8"?>
<plist version="1.0"><dict><key>Label</key><string>${basename(path, '.plist')}</string>
<key>ProgramArguments</key><array>${strings}</array></dict></plist>
`,
      );
      if (path === plistPath) await load(path);
    },
    service: (options: Partial<NodeServiceOptions> = {}) =>
      createNodeService({
        ...{ runtime, bun, config, stateDir, home, version: '1.0.0', environment: {} },
        readDoor: async () => stand.answer(job),
        // Long enough for a loaded machine, short enough for the tests in which nobody answers.
        readyTimeoutMs: 1_000,
        runner: signing.runner,
        adapter: {
          ...files,
          now: () => clock,
          async sleep(ms) {
            clock += ms;
          },
          runCommand: (executable, args, commandOptions) =>
            basename(executable) === 'launchctl'
              ? launchctl(args)
              : files.runCommand(executable, args, commandOptions),
        },
        ...options,
      }),
    close: () => rmSync(root, { recursive: true, force: true }),
  };

  async function load(plist: string): Promise<void> {
    const argv = PlistSchema.parse(
      await readLaunchdPlist({ path: plist }),
    ).ProgramArguments;
    pids += 1;
    job = { plist, argv, pid: pids };
    starts.push(argv[0] ?? '');
  }

  async function launchctl(args: readonly string[]) {
    const [verb, target = '', plist = ''] = args;
    const answer = (exitCode: number, stdout = '') => ({ exitCode, stdout, stderr: '' });
    if (verb === 'bootstrap') {
      await load(plist);
      return answer(0);
    }
    // The domain itself, which a logged-in account has.
    if (!target.endsWith(`/${SERVICE_LABEL}`)) return answer(0);
    if (job === null) return answer(113);
    if (verb === 'bootout') {
      job = null;
      return answer(0);
    }
    return answer(
      0,
      `${target} = {\n\tpath = ${job.plist}\n\tstate = running\n\tprogram = ${job.argv[0]}\n\tpid = ${job.pid}\n}\n`,
    );
  }
  return stand;
}
