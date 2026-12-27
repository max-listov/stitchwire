import { mkdirSync, mkdtempSync, realpathSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { basename, dirname, join } from 'node:path';
import { createTestMac, type TestMac } from 'stitchkit/testing/macos';
import {
  BUN_TEAM_ID,
  PROCESS_PRODUCT,
  SERVICE_BUNDLE_ID,
  SERVICE_LABEL,
  SERVICE_LAUNCH,
  SERVICE_PROGRAM_ID,
} from '../packages/runtime/src/macos/identity.ts';
import {
  createNodeService,
  type NodeServiceOptions,
} from '../packages/runtime/src/macos/service.ts';

export const TEAM = 'TEAM123456';
/** What a real launcher says in its bytes about the jobs it takes; StitchKit reads it before a move. */
const launcherText = `\0stitchkit-launcher-v1:${JSON.stringify({ ...SERVICE_LAUNCH, programs: [SERVICE_PROGRAM_ID], directory: 'own' })}\0`;

/**
 * StitchKit's Mac for tests with a node on it: a scratch home, what this and earlier releases put
 * there, and an agent that answers as `answer` says.
 */
export function macosServiceStand() {
  const root = realpathSync(mkdtempSync(join(tmpdir(), 'stitchwire-service-')));
  const home = join(root, 'home.noindex');
  const mac = createTestMac({ team: TEAM });
  const plistPath = join(home, 'Library/LaunchAgents', `${SERVICE_LABEL}.plist`);
  const bun = join(home, '.bun/bin/bun');
  const command = join(home, '.local/bin/stitchwire');
  const config = join(home, '.config/stitchwire/node.json');
  for (const file of [plistPath, bun, command, config])
    mkdirSync(dirname(file), { recursive: true });
  writeFileSync(bun, 'bun', { mode: 0o755 });
  mac.sign(bun, { identifier: 'bun', team: BUN_TEAM_ID });
  writeFileSync(command, 'command', { mode: 0o755 });
  writeFileSync(config, '{}');

  const stand = {
    ...{ root, home, mac, plistPath, bun, command, config },
    /** What the agent behind the door says when the job, or nobody, runs. */
    answer: (job: TestMac['job']): string | null => (job === undefined ? null : '1.0.0'),
    /** Whether that agent has a broker. */
    connected: true,

    /** A signed app, as a release or an earlier installation holds it. */
    app(
      directory: string,
      name: string,
      options: { version: string; program: string; team?: string },
    ) {
      const { version, program, team = TEAM } = options;
      const path = join(directory, name);
      mkdirSync(join(path, 'Contents/MacOS'), { recursive: true });
      const text = `${version}${launcherText}`;
      writeFileSync(join(path, 'Contents/MacOS', program), text, { mode: 0o755 });
      writeFileSync(
        join(path, 'Contents/Info.plist'),
        `<?xml version="1.0" encoding="UTF-8"?>
<plist version="1.0"><dict>
  <key>CFBundleIdentifier</key><string>${SERVICE_BUNDLE_ID}</string>
  <key>CFBundleExecutable</key><string>${program}</string>
  <key>CFBundleShortVersionString</key><string>${version}</string>
</dict></plist>
`,
      );
      mac.sign(path, { identifier: SERVICE_BUNDLE_ID, team });
      return path;
    },
    /** The folder of a release: the program and the app beside it. */
    released(version: string, team = TEAM) {
      const folder = join(root, `release-${version}-${team}.noindex`);
      stand.app(folder, 'StitchWire Service.app', {
        ...{ version, program: 'stitchwire-launcher', team },
      });
      stand.signedProgram(join(folder, PROCESS_PRODUCT), version, team);
      return folder;
    },
    signedProgram(
      path: string,
      version: string,
      team = TEAM,
      identifier = SERVICE_PROGRAM_ID,
    ) {
      writeFileSync(path, `program ${version}`, { mode: 0o755 });
      mac.sign(path, { identifier, team });
    },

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
      if (path === plistPath) await mac.load(path);
    },
    /** The service as the release of this version sees it. */
    service: (version = '1.0.0', options: Partial<NodeServiceOptions> = {}) =>
      createNodeService({
        ...{
          command,
          home,
          version,
          release: options.release ?? stand.released(version),
        },
        read: async () => {
          const answered = stand.answer(mac.job);
          if (answered === null) throw new Error('nobody answers');
          return { version: answered, connected: stand.connected };
        },
        // Long enough for a loaded machine, short enough for the tests in which nobody answers.
        readyTimeoutMs: 1_000,
        ...{ runner: mac.runner, adapter: mac.launchd },
        ...options,
      }),
    close: () => rmSync(root, { recursive: true, force: true }),
  };
  return stand;
}
