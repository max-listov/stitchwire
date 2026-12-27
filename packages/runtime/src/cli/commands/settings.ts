/**
 * `stitchwire settings`: show, dry-run, change or reset operational node and broker settings
 * through StitchKit's `defineSettingsCommand`.
 */

import { createCli, defineSettingsCommand } from 'stitchkit/cli';
import { defaultProgramFolders } from '../../../../local-client/src/paths.ts';
import { defineWireSettings } from '../../config/settings.ts';
import { RELEASE_VERSION } from '../../release-version.ts';

/** Runs `stitchwire settings ...` over the active machine or account program folders. */
export async function runSettings(argv: string[]): Promise<number> {
  let exitCode = 0;
  const settings = defineWireSettings({ folders: defaultProgramFolders() });
  await createCli({
    name: 'stitchwire',
    title: 'StitchWire',
    version: RELEASE_VERSION,
    argv,
    commands: [defineSettingsCommand(settings)],
    commandSettings: { settings: { positionals: ['name', 'key', 'value'] } },
    exit: (code) => {
      exitCode = code;
    },
  });
  return exitCode;
}
