/**
 * Reading a unit file that runs one half of the wire: this product rewrites the whole file, so it has to
 * know everything the file says. A directive it cannot write again is refused by its name, because
 * dropping one, a limit for example, would quietly change what the service may do.
 */

import type { SystemdServiceUnitConfig } from 'stitchkit/service-host';

/** What the owner of a machine decided about the service and an update keeps. */
export type KeptSettings = Partial<
  Pick<
    SystemdServiceUnitConfig,
    | 'user'
    | 'group'
    | 'workingDirectory'
    | 'environmentFile'
    | 'umask'
    | 'noNewPrivileges'
    | 'privateTmp'
    | 'protectSystem'
    | 'readWritePaths'
    | 'limitNOFILE'
    | 'oomScoreAdjust'
    | 'nice'
  >
>;

export type UnitText = {
  command: string[];
  environment: Record<string, string>;
  kept: KeptSettings;
};

export class UnitTextError extends Error {}

/** Written by this product and by StitchKit in the same way for every machine. */
const ALWAYS_WRITTEN = new Set([
  ...['Unit.Description', 'Unit.After', 'Unit.Wants', 'Unit.StartLimitIntervalSec'],
  ...['Service.Type', 'Service.Restart', 'Service.RestartSec', 'Service.TimeoutStopSec'],
  'Install.WantedBy',
]);

/** Quoted or bare words, with `%h` and the doubled signs of systemd resolved. */
function words(
  value: string,
  home: string,
  inCommand: boolean,
  unknown = (specifier: string): string => {
    throw new UnitTextError(`uses the specifier ${specifier}`);
  },
): string[] {
  const found: string[] = [];
  for (const [, quoted, bare = ''] of value.matchAll(/"((?:[^"\\]|\\.)*)"|(\S+)/g)) {
    const word = (quoted ?? bare).replaceAll(/\\(["\\])/g, '$1');
    const specifiers = word.replaceAll(/%(.)/g, (whole, specifier: string) => {
      if (specifier === 'h') return home;
      if (specifier === '%') return '%';
      return unknown(whole);
    });
    found.push(inCommand ? specifiers.replaceAll('$$', '$') : specifiers);
  }
  return found;
}

/** Every command a unit file starts, read without judging the rest: whose unit it is comes first. */
export const commandsIn = (text: string, home: string): string[][] =>
  [...text.replaceAll('\\\n', ' ').matchAll(/^\s*ExecStart\s*=(.*)$/gm)].map(
    ([, value = '']) => words(value, home, true, (specifier) => specifier),
  );

const YES = new Set(['yes', 'true', 'on', '1']);

export function readUnitText(text: string, home: string): UnitText {
  let section = '';
  let command: string[] = [];
  const environment: Record<string, string> = {};
  const kept: KeptSettings = {};
  for (const raw of text.split('\n')) {
    const line = raw.trim();
    if (line === '' || line.startsWith('#') || line.startsWith(';')) continue;
    if (line.endsWith('\\')) throw new UnitTextError('continues a line with a backslash');
    if (line.startsWith('[')) {
      section = line.slice(1, -1);
      continue;
    }
    const at = line.indexOf('=');
    const [name, value] = [line.slice(0, at).trim(), line.slice(at + 1).trim()];
    const plain = () => words(value, home, false).join(' ');
    if (ALWAYS_WRITTEN.has(`${section}.${name}`)) continue;
    const refuse = () => new UnitTextError(`says ${name}=${value}`);
    if (section !== 'Service') throw refuse();
    switch (name) {
      case 'ExecStart':
        command = words(value, home, true);
        break;
      case 'Environment':
        for (const entry of words(value, home, false)) {
          const split = entry.indexOf('=');
          if (split <= 0) throw refuse();
          environment[entry.slice(0, split)] = entry.slice(split + 1);
        }
        break;
      case 'WorkingDirectory':
        kept.workingDirectory = plain();
        break;
      case 'EnvironmentFile':
        kept.environmentFile = plain();
        break;
      case 'UMask':
        kept.umask = value;
        break;
      case 'NoNewPrivileges':
        kept.noNewPrivileges = YES.has(value);
        break;
      case 'PrivateTmp':
        kept.privateTmp = YES.has(value);
        break;
      case 'ProtectSystem':
        kept.protectSystem =
          value === 'strict' || value === 'full' ? value : YES.has(value);
        break;
      case 'ReadWritePaths':
        kept.readWritePaths = [
          ...(kept.readWritePaths ?? []),
          ...words(value, home, false).map((word) => {
            const path = word.replace(/^-/, '');
            // `+` counts from another root directory, and an empty value takes back the lines above.
            if (!path.startsWith('/')) throw refuse();
            return path === word ? path : { path, ignoreMissing: true };
          }),
        ];
        if (value === '') throw refuse();
        break;
      case 'LimitNOFILE':
        kept.limitNOFILE = value === 'infinity' ? value : wholeNumber(value, refuse);
        break;
      case 'OOMScoreAdjust':
        kept.oomScoreAdjust = wholeNumber(value, refuse);
        break;
      case 'Nice':
        kept.nice = wholeNumber(value, refuse);
        break;
      case 'User':
        kept.user = value;
        break;
      case 'Group':
        kept.group = value;
        break;
      case 'StandardOutput':
      case 'StandardError':
        if (value !== 'journal') throw refuse();
        break;
      default:
        throw refuse();
    }
  }
  return { command, environment, kept };
}

function wholeNumber(value: string, refuse: () => Error): number {
  if (!/^-?\d+$/.test(value)) throw refuse();
  return Number(value);
}
