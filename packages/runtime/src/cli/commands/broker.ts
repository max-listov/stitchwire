import { startBroker } from '../../broker/runtime.ts';
import { paths } from '../../config/paths.ts';
import {
  parseEffectiveBrokerConfigBytes,
  settingsFileBeside,
} from '../../config/settings.ts';
import { flagValue } from '../configuration.ts';
import { runReloaded } from '../reloaded.ts';

/** `stitchwire broker`: run the router until signalled. */
export function runBroker(argv: string[]): Promise<number> {
  const configPath = flagValue(argv, '--config') ?? paths.brokerConfig;
  return runReloaded({
    what: 'broker',
    path: configPath,
    companionPath: settingsFileBeside(configPath),
    load: parseEffectiveBrokerConfigBytes,
    start: (config, reload, { sha256 }) =>
      startBroker(config, { configPath, reload, configSha256: sha256 }),
    update: (handle, config, { sha256 }) =>
      handle.update(config, { configSha256: sha256 }),
    announce: (config, handle) =>
      console.error(
        `[wire] broker listening on ${config.host}:${handle.port}, ${config.nodes.length} node(s) registered`,
      ),
  });
}
