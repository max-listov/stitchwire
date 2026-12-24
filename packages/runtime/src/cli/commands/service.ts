/** `stitchwire service install|status|uninstall`: the node as a macOS service. */

import { homedir } from 'node:os';
import { join, resolve } from 'node:path';
import { parseArgs } from 'node:util';
import { defaultConfigDir, defaultStateDir } from '../../../../local-client/src/paths.ts';
import { paths } from '../../config/paths.ts';
import {
  createNodeService,
  type NodeServiceResult,
  type NodeServiceStatus,
  stableBun,
} from '../../macos/service.ts';
import { RELEASE_VERSION } from '../../release-version.ts';
import { runningRelease } from '../door.ts';
import { fail, out } from '../io.ts';

const USAGE =
  'usage: stitchwire service <install [--app <signed app>] | status [--runtime <installed file>] | uninstall> [--json]';
/** The rule of this machine said no and nothing was changed; 1 stays for what broke. */
const EXIT_REFUSED = 2;
/** Only what differs from the layout the agent finds by itself; a plain installation names nothing. */
function namedDirectories(): Record<string, string> {
  const plain = { env: {} };
  return {
    ...(paths.configDir === defaultConfigDir(plain)
      ? {}
      : { STITCHWIRE_CONFIG_DIR: paths.configDir }),
    ...(paths.stateDir === defaultStateDir(plain)
      ? {}
      : { STITCHWIRE_STATE_DIR: paths.stateDir }),
  };
}

function describeStatus({
  app,
  service,
  configured,
  obstacle,
}: NodeServiceStatus): string {
  const running =
    service === null
      ? 'unknown'
      : service.running
        ? `running (pid ${service.pid})`
        : service.installed
          ? 'installed, not running'
          : 'not installed';
  return [
    `service  ${running}${service?.movePending ? ', in an earlier place: `stitchwire service install` moves it' : ''}`,
    `app      ${app.version === null ? 'none' : `${app.version}${app.registered ? '' : ', unknown to macOS: `stitchwire service install` registers it'}`} (${app.path})`,
    ...(configured ? [] : [`node     not configured: there is no ${paths.nodeConfig}`]),
    ...(obstacle === null ? [] : [`blocked  ${obstacle.detail}`]),
  ].join('\n');
}

function describeInstall(result: NodeServiceResult): string {
  if (result.state === 'refused') return result.obstacle.detail;
  if (result.state === 'app-only')
    return `${result.app} is in place. There is no ${paths.nodeConfig} yet: write it (\`stitchwire init node\`), then run \`stitchwire service install\``;
  return `the service is ${result.action === 'unchanged' ? 'up to date' : result.action} and answers (pid ${result.pid})`;
}

export async function runService(argv: string[]): Promise<number> {
  let parsed: {
    values: { app?: string; runtime?: string; json: boolean };
    positionals: string[];
  };
  try {
    parsed = parseArgs({
      args: argv,
      allowPositionals: true,
      options: {
        app: { type: 'string' },
        // An installer asks with the file it is about to put in the place of the installed one.
        runtime: { type: 'string' },
        json: { type: 'boolean', default: false },
      },
    });
  } catch (error) {
    fail(`${error instanceof Error ? error.message : String(error)}\n${USAGE}`);
  }
  const { values, positionals } = parsed;
  const [action, ...extra] = positionals;
  if (
    extra.length > 0 ||
    (values.app !== undefined && action !== 'install') ||
    (values.runtime !== undefined && action !== 'status')
  )
    fail(USAGE);
  if (process.platform !== 'darwin')
    fail(
      '`stitchwire service` is for macOS; on Linux a systemd unit runs the agent (contrib/systemd)',
    );

  const service = createNodeService({
    runtime: values.runtime === undefined ? Bun.main : resolve(values.runtime),
    bun: stableBun(process.execPath, [join(homedir(), '.bun/bin/bun'), Bun.which('bun')]),
    config: paths.nodeConfig,
    stateDir: paths.stateDir,
    environment: namedDirectories(),
    version: RELEASE_VERSION,
    readDoor: runningRelease,
    ...(values.app !== undefined && { source: resolve(values.app) }),
  });
  const print = (value: object, text: string) =>
    out(values.json ? `${JSON.stringify(value)}\n` : `${text}\n`);

  switch (action) {
    case 'status': {
      const status = await service.status();
      await print(status, describeStatus(status));
      return 0;
    }
    case 'install': {
      // A move is finished or undone, never left between two places: Ctrl-C waits for that.
      const finishFirst = (): void => {};
      process.on('SIGINT', finishFirst);
      process.on('SIGTERM', finishFirst);
      const result = await service.install();
      await print(result, describeInstall(result));
      return result.state === 'refused' ? EXIT_REFUSED : 0;
    }
    case 'uninstall': {
      const removed = await service.uninstall();
      await print(
        { removed },
        removed ? 'the service is removed' : 'there was no service',
      );
      return 0;
    }
    default:
      return fail(USAGE);
  }
}
