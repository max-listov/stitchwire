import { paths } from '../../config/paths.ts';
import {
  parseEffectiveNodeConfigBytes,
  settingsFileBeside,
} from '../../config/settings.ts';
import { startAgent } from '../../node/agent-application.ts';
import { DetachedCommandDrainer } from '../../node/detached-commands.ts';
import { flagValue } from '../configuration.ts';
import { runReloaded } from '../reloaded.ts';

/** `stitchwire agent`: run the node until signalled. */
export async function runAgent(argv: string[]): Promise<number> {
  const configPath = flagValue(argv, '--config') ?? paths.nodeConfig;
  const detachedCommands = new DetachedCommandDrainer();
  try {
    return await runReloaded({
      what: 'agent',
      path: configPath,
      companionPath: settingsFileBeside(configPath),
      load: parseEffectiveNodeConfigBytes,
      start: (config, reload, origin) =>
        startAgent(config, origin, reload, { detachedCommands }),
      update: (handle, config, origin) => handle.update(config, origin),
      announce: (config, handle) =>
        console.error(
          `[wire] agent ${config.nodeId} → ${config.brokers.length} broker lane(s), local socket ${handle.socketPath}`,
        ),
    });
  } finally {
    await detachedCommands.drain();
  }
}
