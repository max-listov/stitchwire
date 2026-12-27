import { paths } from '../../config/paths.ts';
import {
  parseEffectiveNodeConfigBytes,
  settingsFileBeside,
} from '../../config/settings.ts';
import { startAgent } from '../../node/agent-application.ts';
import { flagValue } from '../configuration.ts';
import { runReloaded } from '../reloaded.ts';

/** `stitchwire agent`: run the node until signalled. */
export function runAgent(argv: string[]): Promise<number> {
  const configPath = flagValue(argv, '--config') ?? paths.nodeConfig;
  return runReloaded({
    what: 'agent',
    path: configPath,
    companionPath: settingsFileBeside(configPath),
    load: parseEffectiveNodeConfigBytes,
    start: (config, reload, origin) => startAgent(config, origin, reload),
    announce: (config, handle) =>
      console.error(
        `[wire] agent ${config.nodeId} → ${config.brokers.length} broker lane(s), local socket ${handle.socketPath}`,
      ),
  });
}
