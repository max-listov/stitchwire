import { createHash } from 'node:crypto';
import { existsSync, readdirSync, readFileSync, writeFileSync } from 'node:fs';
import { basename, join } from 'node:path';
import {
  createDefaultMacosCommandRunner,
  type MacosCommandResult,
  type MacosCommandRunner,
} from 'stitchkit/service-host/macos';
import { z } from 'zod';
import { BUN_TEAM_ID } from '../packages/runtime/src/macos/identity.ts';

const SealSchema = z.object({
  team: z.string(),
  runtime: z.boolean(),
  sealed: z.string(),
});

const ok = (stdout = ''): MacosCommandResult => ({ exitCode: 0, stdout, stderr: '' });
const failed = (stderr: string): MacosCommandResult => ({
  exitCode: 1,
  stdout: '',
  stderr,
});

/** What the signature covers here: the bundle's Info.plist and its programs. */
function contentHash(app: string): string {
  const hash = createHash('sha1');
  hash.update(readFileSync(join(app, 'Contents/Info.plist')));
  for (const program of readdirSync(join(app, 'Contents/MacOS')))
    hash.update(readFileSync(join(app, 'Contents/MacOS', program)));
  return hash.digest('hex');
}

function seal(app: string): z.infer<typeof SealSchema> | null {
  const path = join(app, 'Contents/_seal.json');
  return existsSync(path)
    ? SealSchema.parse(JSON.parse(readFileSync(path, 'utf8')))
    : null;
}

export type SigningStand = {
  /** The teams whose Developer ID the keychain holds. */
  teams: string[];
  /** The team that signed the Bun of the test, or any other program that is no app. */
  bunTeam: string;
  calls: string[][];
  /** The apps macOS finds by their identifier. */
  registered: Set<string>;
  /** What Apple answers; `notarytool` itself exits with 0 whatever it is. */
  notaryStatus: string;
  /** Make a call fail, as a test's own fault. */
  refuse: (argv: readonly string[]) => boolean;
  runner: MacosCommandRunner;
};

/**
 * macOS utilities with a keychain of the test's own: `security`, `codesign`, `lsregister` and `xcrun`
 * are answered here, so no test needs a Developer ID, Apple's server or a change of the Mac's app
 * registrations. Everything else (`clang`, `sips`, `iconutil`, `plutil`, `ditto`, `tar`) really runs.
 */
export function signingStand(teams: string[]): SigningStand {
  const host = createDefaultMacosCommandRunner();
  const calls: string[][] = [];
  const stand: SigningStand = {
    teams,
    bunTeam: BUN_TEAM_ID,
    calls,
    registered: new Set(),
    notaryStatus: 'Accepted',
    refuse: () => false,
    runner: {
      async runCommand(executable, args, options) {
        const tool = basename(executable);
        const argv = [tool, ...args];
        const target = args.at(-1) ?? '';
        if (stand.refuse(argv)) return failed('refused by the test');
        switch (tool) {
          case 'security':
            return ok(
              stand.teams
                .map(
                  (team, i) =>
                    `  ${i + 1}) ${String(i).repeat(40)} "Developer ID Application: Example (${team})"\n`,
                )
                .join(''),
            );
          case 'lsregister':
            stand.calls.push(argv);
            if (args.includes('-u')) stand.registered.delete(target);
            else stand.registered.add(target);
            return ok();
          case 'xcrun':
            stand.calls.push(argv);
            return args[0] === 'notarytool'
              ? ok(JSON.stringify({ id: 'submission', status: stand.notaryStatus }))
              : ok();
          case 'codesign':
            return codesign(args, target, stand.bunTeam);
          case 'osascript':
            // macOS names an app by its identifier only while the app is there.
            if (
              args.some((arg) => arg.includes('URLsForApplicationsWithBundleIdentifier'))
            )
              return ok(JSON.stringify([...stand.registered].filter(existsSync)));
            return host.runCommand(executable, args, options);
          default:
            if (tool === 'tar' || tool === 'ditto') stand.calls.push(argv);
            return host.runCommand(executable, args, options);
        }
      },
    },
  };
  return stand;
}

/** What `codesign -d` prints about something that a team signed. */
const described = (
  { team, runtime, sealed }: z.infer<typeof SealSchema>,
  identifier: string,
): MacosCommandResult => ({
  exitCode: 0,
  stdout: '',
  stderr: [
    `Identifier=${identifier}`,
    `CodeDirectory v=20500 size=318 flags=${runtime ? '0x10000(runtime)' : '0x0(none)'} hashes=3+3`,
    `CDHash=${sealed}`,
    `Authority=Developer ID Application: Example (${team})`,
    'Authority=Developer ID Certification Authority',
    'Authority=Apple Root CA',
    `TeamIdentifier=${team}`,
  ].join('\n'),
});

function codesign(
  args: readonly string[],
  app: string,
  bunTeam: string,
): MacosCommandResult {
  // A program that is no app, by its path or as a running process, is intact.
  if (!app.endsWith('.app'))
    return args.includes('--verify')
      ? ok()
      : described({ team: bunTeam, runtime: true, sealed: '0'.repeat(40) }, 'bun');
  if (args.includes('--sign')) {
    const identity = args[args.indexOf('--sign') + 1] ?? '';
    const team = /\(([A-Z0-9]{10})\)$/.exec(identity)?.[1];
    if (team === undefined) return failed(`no identity ${identity}`);
    writeFileSync(
      join(app, 'Contents/_seal.json'),
      JSON.stringify({
        team,
        runtime: args.includes('runtime'),
        sealed: contentHash(app),
      }),
    );
    return ok();
  }
  if (args.includes('--entitlements')) return ok();
  const found = seal(app);
  if (found === null) return failed('code object is not signed at all');
  if (args.includes('--verify'))
    return found.sealed === contentHash(app)
      ? ok()
      : failed('a sealed resource is missing or invalid');
  return described(found, 'com.stitchwire.app');
}
