/**
 * Where the installed services of a Linux machine keep their configuration, for a command that was
 * told nothing. A machine installed before the machine folders runs its services with an explicit
 * `--config`, and the default folder is empty there: a command that looked only at the default would
 * call a working machine unconfigured and skip the rule that a node never runs ahead of its brokers.
 */

import { existsSync, readFileSync } from 'node:fs';
import { basename, dirname, join } from 'node:path';
import { readUnitText, type UnitText, UnitTextError } from '../systemd/unit-text.ts';

const FILES = { agent: 'node.json', broker: 'broker.json' } as const;

export interface InstalledFolders {
  readonly config: string;
  /** Absent when the unit names none: the service then uses the default one, as this command does. */
  readonly state?: string;
}

function readUnit(path: string, home: string): UnitText | null {
  try {
    return readUnitText(readFileSync(path, 'utf8'), home);
  } catch (error) {
    // A unit with a setting this product does not write is refused by name where it is rewritten
    // (`service settle`). A command that only looks for its files goes on with the default.
    if (error instanceof UnitTextError || !existsSync(path)) return null;
    throw error;
  }
}

/** The folders the installed units name, or null while the default ones are in use or nothing is installed. */
export function installedFolders({
  defaultConfig,
  unitDirectory,
  home,
}: {
  defaultConfig: string;
  unitDirectory: string;
  home: string;
}): InstalledFolders | null {
  if (Object.values(FILES).some((file) => existsSync(join(defaultConfig, file))))
    return null;
  for (const role of ['agent', 'broker'] as const) {
    const unit = readUnit(join(unitDirectory, `stitchwire-${role}.service`), home);
    if (unit === null) continue;
    const at = unit.command.indexOf(role);
    const config = unit.command[at + 1] === '--config' ? unit.command[at + 2] : undefined;
    // The default names of the files are looked for in the folder, so another name says nothing of it.
    if (at < 1 || config === undefined || basename(config) !== FILES[role]) continue;
    if (!existsSync(config)) continue;
    const state = unit.environment.STITCHWIRE_STATE_DIR;
    return { config: dirname(config), ...(state && { state }) };
  }
  return null;
}
