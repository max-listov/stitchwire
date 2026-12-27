/**
 * Registers the installed `stitchwire` command in StitchMux's machine program registry
 * (`~/.config/stitchmux/programs/stitchwire.json`) on install/update (`service settle`,
 * `service install`) and removes its own entry when no service remains (`service uninstall`).
 *
 * Source checkouts, JS bundles and test runs never touch `~/.config/stitchmux/programs`:
 * registration runs only when executing the installed standalone binary at
 * `~/.local/bin/stitchwire` (or when a test supplies explicit temporary paths).
 */

import { existsSync, realpathSync } from 'node:fs';
import { homedir } from 'node:os';
import { join } from 'node:path';
import {
  type ProgramRegistered,
  type ProgramUnregistered,
  registerProgram,
  unregisterProgram,
} from 'stitchkit/products/install';
import { programFolders } from 'stitchkit/program';

export const PROGRAM_ID = 'stitchwire';
export const PROGRAM_NAME = 'StitchWire';

export interface ProgramRegistrationTarget {
  readonly directory: string;
  readonly command: string;
}

export type InstalledProgramRegistered =
  ProgramRegistered | { readonly status: 'skipped' };

export type InstalledProgramUnregistered =
  ProgramUnregistered | { readonly status: 'skipped' };

export function defaultRegistrationTarget(home?: string): ProgramRegistrationTarget {
  const root = home ?? homedir();
  return {
    directory: join(
      programFolders({ name: 'stitchmux', kind: 'user', root }).config,
      'programs',
    ),
    command: join(root, '.local', 'bin', 'stitchwire'),
  };
}

/** True only when this process is the installed standalone binary at `command`. */
export function isRunningInstalledCommand(
  command: string,
  options: { standalone?: boolean; execPath?: string } = {},
): boolean {
  const standalone = options.standalone ?? Bun.isStandaloneExecutable;
  if (!standalone || !existsSync(command)) return false;
  const execPath = options.execPath ?? process.execPath;
  try {
    return realpathSync(command) === realpathSync(execPath);
  } catch {
    return false;
  }
}

export function registerInstalledProgram(
  target?: ProgramRegistrationTarget,
): InstalledProgramRegistered {
  if (target === undefined) {
    const resolved = defaultRegistrationTarget();
    if (!isRunningInstalledCommand(resolved.command)) return { status: 'skipped' };
    return registerProgram(
      { directory: resolved.directory, id: PROGRAM_ID },
      { name: PROGRAM_NAME, command: [resolved.command] },
    );
  }
  return registerProgram(
    { directory: target.directory, id: PROGRAM_ID },
    { name: PROGRAM_NAME, command: [target.command] },
  );
}

export function unregisterInstalledProgram(
  target?: ProgramRegistrationTarget,
): InstalledProgramUnregistered {
  if (target === undefined) {
    const resolved = defaultRegistrationTarget();
    if (!isRunningInstalledCommand(resolved.command)) return { status: 'skipped' };
    return unregisterProgram(
      { directory: resolved.directory, id: PROGRAM_ID },
      resolved.command,
    );
  }
  return unregisterProgram(
    { directory: target.directory, id: PROGRAM_ID },
    target.command,
  );
}

/**
 * Reports a registration failure without failing installation or uninstallation: an installer
 * rolls back on a non-zero `settle`, and another program's unreadable folder is no reason for that.
 */
export function reportRegistrationFailure(
  outcome: InstalledProgramRegistered | InstalledProgramUnregistered,
  say: (line: string) => void,
): void {
  if (outcome.status === 'failed') {
    say(`StitchMux keeps its list of programs as it was: ${outcome.reason}`);
  }
}
