import { expect, test } from 'bun:test';
import { chmodSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { bindUnixSocket } from 'stitchkit/files';
import { connectMachines } from '../packages/client/src/connect.ts';
import { createNodeDefaultWireClient } from '../packages/local-client/src/client.ts';
import { loadNodeConfig } from '../packages/runtime/src/config/io.ts';
import { type ConnectStandMachine, connectStand } from './connect-stand.ts';
import { service } from './drop-in-fixture.ts';
import { CALL_POLL_MS, PROCESS_START_CEILING_MS, until } from './support.ts';

/** What an application with a command, a stream and a service of its own asks for. */
const access = {
  commands: {
    app: {
      bin: '~/bin-app',
      callerArgs: { mode: 'append' as const, maxCount: 4, maxBytes: 256 },
    },
  },
  streams: { 'app-events': { bin: '~/bin-app', argv: ['events'] } },
  serviceNamespaces: ['app.'],
  serviceDeclarations: ['~/app.declaration.json'],
};

function program(machine: ConnectStandMachine): void {
  const file = join(machine.home, 'bin-app');
  writeFileSync(file, `#!/bin/sh\necho "${machine.name} $*"\n`);
  chmodSync(file, 0o755);
}

const clientOf = (machine: ConnectStandMachine) =>
  createNodeDefaultWireClient({ socketPath: machine.files.agentSocket });

/** Two waits for a declaration file, which a node reads every five seconds. */
const DECLARED_MS = 20_000;

test(
  'an application gets its commands, streams and own services on every machine, in both directions',
  async () => {
    await using stand = connectStand();
    const [mac, server] = [
      stand.machine('mac', { platform: 'darwin' }),
      stand.machine('server'),
    ];
    program(mac);
    program(server);
    const others = [server.asMachine()];
    const outcome = await connectMachines({ here: mac.asMachine(), others, access });
    expect(outcome.status).toBe('connected');

    for (const [from, to] of [
      [mac, server],
      [server, mac],
    ] as const) {
      using wire = clientOf(from);
      const called = await wire.call({ to: to.name, argv: ['app', 'one'] });
      expect(called.stdout.trim()).toBe(`${to.name} one`);
      const chunks: string[] = [];
      for await (const item of wire.stream({ to: to.name, profile: 'app-events' }))
        if (item.kind === 'chunk') chunks.push(new TextDecoder().decode(item.data));
      expect(chunks.join('').trim()).toBe(`${to.name} events`);
    }

    // The declaration is written when the application starts, after the machines were connected.
    const socket = join(server.home, 's');
    const owner = bindUnixSocket({ path: socket, mode: 0o600 }, (unix) =>
      Bun.serve({ unix, fetch: () => Response.json({ from: 'server' }) }),
    );
    const file = join(server.home, 'app.declaration.json');
    service(server.home, file, 'app.control', 's');
    const declaration = await Bun.file(file).json();
    const callers = [{ caller: 'mac', scope: { kind: 'service-read' } }];
    writeFileSync(file, JSON.stringify({ ...declaration, callers }));
    using wire = clientOf(mac);
    const answered = await until(
      async () => {
        const result = await wire.invokeService({
          ...{ to: 'server', service: 'app.control', revision: '1', operation: 'ping' },
          ...{ payload: '{}', timeoutMs: 2_000 },
        });
        return result.outcome.status === 'response';
      },
      DECLARED_MS,
      CALL_POLL_MS,
    );
    await owner.stop(true);
    expect(answered).toBe(true);

    // A second application is added beside the first, and neither loses anything.
    const second = { commands: { other: { bin: '/bin/echo' } } };
    const again = await connectMachines({
      here: mac.asMachine(),
      others,
      access: second,
    });
    expect(again.status).toBe('connected');
    const { allow, streams, services } = loadNodeConfig(server.files.nodeConfig);
    expect(Object.keys(allow).sort()).toEqual(['app', 'other']);
    expect(Object.keys(streams)).toEqual(['app-events']);
    expect(services.descriptors).toEqual([file]);
    expect(services.namespaces).toEqual(['app.']);
    using later = clientOf(mac);
    const calls = ['app', 'other'].map((name) =>
      later.call({ to: 'server', argv: [name] }),
    );
    expect((await Promise.all(calls)).map(({ code }) => code)).toEqual([0, 0]);
  },
  2 * PROCESS_START_CEILING_MS,
);
