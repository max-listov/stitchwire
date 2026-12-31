import { existsSync, mkdirSync, mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import type { ConfigReloader } from 'stitchkit/service-host';
import type { ConnectStep } from '../packages/contracts/src/connect/step.ts';
import type { ConnectMachine } from '../packages/local-client/src/connect/ask.ts';
import { startBroker } from '../packages/runtime/src/broker/runtime.ts';
import { startReloaded } from '../packages/runtime/src/cli/reloaded.ts';
import {
  loadBrokerConfig,
  parseBrokerConfigBytes,
  parseNodeConfigBytes,
} from '../packages/runtime/src/config/io.ts';
import type { ConnectPlace } from '../packages/runtime/src/connect/place.ts';
import { connectStep } from '../packages/runtime/src/connect/steps.ts';
import { startAgent } from '../packages/runtime/src/node/agent-application.ts';
import {
  agentReading,
  brokerReading,
  type HalfRole,
} from '../packages/runtime/src/service/half.ts';
import { freePort } from './support.ts';

type Options = { platform?: ConnectPlace['platform']; version?: string };

/** One machine of a person: its own files, and its halves running in this process instead of a service. */
export function connectStand() {
  // A Unix socket path is short by construction, so the directory is too.
  const root = mkdtempSync(join(tmpdir(), 'wc-'));
  const machines: { stop(): Promise<void> }[] = [];

  function machine(
    name: string,
    { platform = 'linux', version = '1.0.0' }: Options = {},
  ) {
    const home = join(root, name);
    // A service socket is accepted only in a folder of its owner, whatever the umask of the run is.
    mkdirSync(home, { mode: 0o700 });
    const file = (leaf: string) => join(home, leaf);
    const halves = new Map<HalfRole, ConfigReloader>();
    // Neither folder exists yet: a machine on which StitchWire was just installed has none.
    const files: ConnectPlace['files'] = {
      nodeConfig: file('config/node.json'),
      nodeCopy: file('config/fleet.json'),
      brokerConfig: file('config/broker.json'),
      brokerCopy: file('config/broker-fleet.json'),
      agentSocket: file('a.sock'),
      audit: file('state/audit.jsonl'),
      fleetKey: file('config/fleet.key'),
      certificate: file('config/tls.crt'),
      certificateKey: file('config/tls.key'),
    };
    const start = {
      agent: () =>
        startReloaded({
          what: 'agent',
          path: files.nodeConfig,
          load: parseNodeConfigBytes,
          start: (config, reload, origin) => startAgent(config, origin, reload),
          update: (handle, config, origin) => handle.update(config, origin),
        }),
      broker: () =>
        startReloaded({
          what: 'broker',
          path: files.brokerConfig,
          load: parseBrokerConfigBytes,
          start: (config, reload, { path, sha256 }) =>
            startBroker(config, { configPath: path, reload, configSha256: sha256 }),
          update: (handle, config, { sha256 }) =>
            handle.update(config, { configSha256: sha256 }),
        }),
    };
    const place: ConnectPlace = {
      ...{ version, platform, home, files },
      ports: [freePort()],
      addresses: () => ['127.0.0.1'],
      assertRunnable() {},
      async run(role) {
        if (!halves.has(role)) {
          const half = await start[role]();
          halves.set(role, half);
        }
        const read =
          role === 'agent'
            ? agentReading(() => files.agentSocket)
            : brokerReading(() => loadBrokerConfig(files.brokerConfig));
        return { read, program: `/opt/stitchwire-${role}` };
      },
    };
    const scripts: string[] = [];
    const stand = {
      ...{ name, home, files, place },
      /** Every script this machine was given, as it was given. */
      scripts,
      /** Steps after which the way to this machine breaks before the answer is back. */
      breaksAfter: new Set<ConnectStep>(),
      /** The machine is switched off: its halves end, its files stay. */
      async stop() {
        await Promise.all([...halves.values()].map((half) => half.shutdown()));
        halves.clear();
      },
      has: (leaf: keyof ConnectPlace['files']) => existsSync(files[leaf]),
      asMachine: (): ConnectMachine => ({
        name,
        async run({ script, onOutput }) {
          scripts.push(script);
          const line = script.split('\n').find((text) => text.startsWith('{"v":1')) ?? '';
          const request = JSON.parse(line);
          const result = await connectStep(request, () => place);
          if (stand.breaksAfter.delete(request.step))
            throw new Error('The connection broke.');
          onOutput(
            new TextEncoder().encode(`Welcome\n${JSON.stringify(result)}\n`),
            'stdout',
          );
          return { exitCode: result.step === 'refused' ? 2 : 0 };
        },
      }),
    };
    machines.push(stand);
    return stand;
  }

  return {
    machine,
    async [Symbol.asyncDispose]() {
      await Promise.all(machines.map((machine) => machine.stop()));
      rmSync(root, { recursive: true, force: true });
    },
  };
}
export type ConnectStandMachine = ReturnType<ReturnType<typeof connectStand>['machine']>;
