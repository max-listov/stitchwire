import { createHash } from 'node:crypto';
import { existsSync, readFileSync, writeFileSync } from 'node:fs';
import { basename, join } from 'node:path';
import {
  createDefaultMacosCommandRunner,
  type MacosCommandResult,
  type MacosCommandRunner,
} from 'stitchkit/service-host/macos';
import { z } from 'zod';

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

/** The icon's drawing by step: every bundle has the same icon, so the first build draws it for all. */
const drawn = new Map<string, Buffer>();

async function drawOnce(
  tool: string,
  args: readonly string[],
  draw: () => Promise<MacosCommandResult>,
): Promise<MacosCommandResult> {
  // `osascript` ends with the picture's path and its size, `sips` and `iconutil` with the path.
  const output = args.at(tool === 'osascript' ? -2 : -1) ?? '';
  const step = `${tool} ${basename(output)}`;
  const known = drawn.get(step);
  if (known !== undefined) {
    writeFileSync(output, known);
    return ok();
  }
  const result = await draw();
  if (result.exitCode === 0) drawn.set(step, readFileSync(output));
  return result;
}

/** What the signature covers here: the bundle's Info.plist and its launcher. */
function contentHash(app: string): string {
  const hash = createHash('sha1');
  for (const file of ['Info.plist', 'MacOS/stitchwire-launcher'])
    hash.update(readFileSync(join(app, 'Contents', file)));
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
  calls: string[][];
  /** What Apple answers; `notarytool` itself exits with 0 whatever it is. */
  notaryStatus: string;
  /** Make a call fail, as a test's own fault. */
  refuse: (argv: readonly string[]) => boolean;
  runner: MacosCommandRunner;
};

/**
 * macOS utilities with a keychain of the test's own: `security`, `codesign`, `lsregister` and `xcrun`
 * are answered here, so no test needs a Developer ID, Apple's server or a change of the Mac's app
 * registrations. Everything else (`clang`, `plutil`, `ditto`, `tar`) really runs, the icon's drawing once.
 */
export function signingStand(teams: string[]): SigningStand {
  const host = createDefaultMacosCommandRunner();
  const calls: string[][] = [];
  const stand: SigningStand = {
    teams,
    calls,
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
            return ok();
          case 'xcrun':
            stand.calls.push(argv);
            return args[0] === 'notarytool'
              ? ok(JSON.stringify({ id: 'submission', status: stand.notaryStatus }))
              : ok();
          case 'codesign':
            return codesign(args, target);
          case 'osascript':
          case 'sips':
          case 'iconutil':
            return drawOnce(tool, args, () => host.runCommand(executable, args, options));
          default:
            if (tool === 'tar' || tool === 'ditto') stand.calls.push(argv);
            return host.runCommand(executable, args, options);
        }
      },
    },
  };
  return stand;
}

function codesign(args: readonly string[], app: string): MacosCommandResult {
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
  return {
    exitCode: 0,
    stdout: '',
    stderr: [
      'Identifier=com.stitchwire.app',
      `CodeDirectory v=20500 size=318 flags=${found.runtime ? '0x10000(runtime)' : '0x0(none)'} hashes=3+3`,
      `CDHash=${found.sealed}`,
      `Authority=Developer ID Application: Example (${found.team})`,
      'Authority=Developer ID Certification Authority',
      'Authority=Apple Root CA',
      `TeamIdentifier=${found.team}`,
    ].join('\n'),
  };
}
