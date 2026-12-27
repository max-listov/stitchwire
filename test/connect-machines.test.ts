import { expect, test } from 'bun:test';
import { mkdirSync, readdirSync, readFileSync, statSync, writeFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import {
  type ConnectEvent,
  type ConnectOutcome,
  connectMachines,
} from '../packages/client/src/connect.ts';
import { createNodeDefaultWireClient } from '../packages/local-client/src/client.ts';
import { loadBrokerConfig, loadNodeConfig } from '../packages/runtime/src/config/io.ts';
import { type ConnectStandMachine, connectStand } from './connect-stand.ts';
import { PROCESS_START_CEILING_MS } from './support.ts';

/** Three machines and five waits for a service each; a hang is what this bounds. */
const CEILING_MS = 2 * PROCESS_START_CEILING_MS;
const access = {
  commands: { greet: { bin: '/bin/echo', argv: ['hello'] } },
};

const connect = (
  here: ConnectStandMachine,
  others: ConnectStandMachine[],
  extra: Partial<Parameters<typeof connectMachines>[0]> = {},
) =>
  connectMachines({
    here: here.asMachine(),
    others: others.map((machine) => machine.asMachine()),
    access,
    ...extra,
  });

const failures = ({ machines }: ConnectOutcome) =>
  Object.fromEntries(
    machines.map((machine) => [
      machine.name,
      machine.status === 'failed' ? machine.failure.code : machine.status,
    ]),
  );

/** What a command of the other machine answers to a program of this one. */
async function greet(
  from: ConnectStandMachine,
  to: ConnectStandMachine,
): Promise<string> {
  using wire = createNodeDefaultWireClient({ socketPath: from.files.agentSocket });
  const result = await wire.call({ to: to.name, argv: ['greet'] });
  return result.stdout.trim();
}

/** Every file of a machine with its bytes. */
const contents = (machine: ConnectStandMachine) =>
  Object.fromEntries(
    readdirSync(machine.home, { recursive: true, encoding: 'utf8' })
      .filter((leaf) => statSync(join(machine.home, leaf)).isFile())
      .map((leaf) => [leaf, readFileSync(join(machine.home, leaf), 'utf8')]),
  );

// Each has machines of its own, and most of its time is a wait for a broker or an agent.
test.concurrent(
  'two machines without a domain are connected by one call and run commands of each other',
  async () => {
    await using stand = connectStand();
    const [mac, server] = [
      stand.machine('mac', { platform: 'darwin' }),
      stand.machine('server'),
    ];
    const events: ConnectEvent[] = [];
    const outcome = await connect(mac, [server], {
      onEvent: (event) => events.push(event),
    });
    expect(outcome).toMatchObject({ status: 'connected', broker: 'server' });
    expect(outcome.machines).toEqual([
      expect.objectContaining({
        name: 'mac',
        status: 'connected',
        runtime: expect.objectContaining({
          agentSocket: mac.files.agentSocket,
          agentProcess: { executable: '/opt/stitchwire-agent', argument: 'agent' },
        }),
      }),
      expect.objectContaining({ name: 'server', status: 'connected' }),
    ]);
    expect(await greet(mac, server)).toBe('hello');
    expect(await greet(server, mac)).toBe('hello');
    expect(events.filter(({ state }) => state === 'failed')).toEqual([]);

    // What is secret stays where it was made.
    const secrets = [
      loadNodeConfig(mac.files.nodeConfig).brokers[0]?.token,
      loadNodeConfig(server.files.nodeConfig).brokers[0]?.token,
      'PRIVATE KEY',
    ];
    for (const script of [...mac.scripts, ...server.scripts])
      for (const secret of secrets) expect(script).not.toContain(secret ?? 'no token');
    expect([mac.has('fleetKey'), server.has('fleetKey')]).toEqual([true, false]);
    for (const [machine, leaf] of [
      [mac, 'fleetKey'],
      [mac, 'nodeConfig'],
      [server, 'certificateKey'],
      [server, 'brokerConfig'],
    ] as const)
      expect(statSync(machine.files[leaf]).mode & 0o777).toBe(0o600);
  },
  CEILING_MS,
);

test.concurrent(
  'the same call again changes no file, and a third machine joins the same fleet',
  async () => {
    await using stand = connectStand();
    const [mac, server] = [
      stand.machine('mac', { platform: 'darwin' }),
      stand.machine('server'),
    ];
    expect((await connect(mac, [server])).status).toBe('connected');
    const settings = (machine: ConnectStandMachine) => {
      const {
        'node.json': node,
        'broker.json': broker,
        'fleet.json': fleet,
      } = contents(machine);
      return { node, broker, fleet };
    };
    const before = [settings(mac), settings(server)];
    expect((await connect(mac, [server])).status).toBe('connected');
    expect([settings(mac), settings(server)]).toEqual(before);

    const second = stand.machine('second-mac', { platform: 'darwin' });
    const outcome = await connect(mac, [server, second]);
    expect(outcome).toMatchObject({ status: 'connected', broker: 'server' });
    expect(await greet(second, mac)).toBe('hello');
    expect(await greet(mac, second)).toBe('hello');
    const trusted = [mac, server, second].map(
      ({ files }) => loadNodeConfig(files.nodeConfig).fleet?.trust,
    );
    expect(new Set(trusted.map((trust) => JSON.stringify(trust))).size).toBe(1);
  },
  CEILING_MS,
);

test.concurrent(
  'a call cut off after any step is finished by the next one, in one fleet',
  async () => {
    await using stand = connectStand();
    const [mac, server] = [
      stand.machine('mac', { platform: 'darwin' }),
      stand.machine('server'),
    ];
    const cuts = [
      [mac, 'sign'],
      [server, 'host'],
      [mac, 'join'],
      [server, 'admit'],
      [mac, 'start'],
    ] as const;
    const keys = new Set<string>();
    for (const [machine, step] of cuts) {
      machine.breaksAfter.add(step);
      const outcome = await connect(mac, [server]);
      expect(outcome.status).toBe('incomplete');
      expect(failures(outcome)[machine.name]).toBe('machine-unavailable');
      keys.add(readFileSync(mac.files.fleetKey, 'utf8'));
    }
    expect((await connect(mac, [server])).status).toBe('connected');
    keys.add(readFileSync(mac.files.fleetKey, 'utf8'));
    expect(keys.size).toBe(1);
    expect(
      loadBrokerConfig(server.files.brokerConfig)
        .nodes.map(({ id }) => id)
        .sort(),
    ).toEqual(['mac', 'server']);
    expect(await greet(mac, server)).toBe('hello');
  },
  CEILING_MS,
);

test.concurrent(
  'a machine of another fleet keeps every byte and is named, while the others are connected',
  async () => {
    await using stand = connectStand();
    const [mac, server] = [
      stand.machine('mac', { platform: 'darwin' }),
      stand.machine('server'),
    ];
    const byHand = stand.machine('by-hand');
    mkdirSync(dirname(byHand.files.nodeConfig));
    writeFileSync(
      byHand.files.nodeConfig,
      JSON.stringify({
        nodeId: 'by-hand',
        brokers: [{ id: 'work', url: 'https://broker.example', token: 'x'.repeat(64) }],
      }),
    );
    const elsewhere = stand.machine('elsewhere');
    expect((await connect(stand.machine('stranger'), [elsewhere])).status).toBe(
      'connected',
    );

    const before = [contents(byHand), contents(elsewhere)];
    const outcome = await connect(mac, [server, byHand, elsewhere]);
    expect(failures(outcome)).toEqual({
      mac: 'connected',
      server: 'connected',
      'by-hand': 'foreign-fleet',
      elsewhere: 'key-elsewhere',
    });
    const [now, then] = [[contents(byHand), contents(elsewhere)], before];
    // The audit of a running broker grows by itself.
    for (const files of [...now, ...then]) delete files['state/audit.jsonl'];
    expect(now).toEqual(then);
  },
  CEILING_MS,
);

test.concurrent(
  'a machine that lost its settings comes back under its name, and a connected one keeps it',
  async () => {
    await using stand = connectStand();
    const [mac, server] = [
      stand.machine('mac', { platform: 'darwin' }),
      stand.machine('server'),
    ];
    expect((await connect(mac, [server])).status).toBe('connected');
    const laptop = stand.machine('laptop');
    expect((await connect(mac, [server, laptop])).status).toBe('connected');

    const namesake = { ...stand.machine('laptop-2'), name: 'laptop' };
    const machine = { ...namesake.asMachine(), name: 'laptop' };
    const others = [server.asMachine(), machine];
    const taken = await connectMachines({ here: mac.asMachine(), others, access });
    expect(failures(taken)).toMatchObject({ mac: 'connected', laptop: 'name-taken' });
    expect(await greet(mac, laptop)).toBe('hello');

    await laptop.stop();
    const back = await connectMachines({ here: mac.asMachine(), others, access });
    expect(back.status).toBe('connected');
  },
  CEILING_MS,
);
