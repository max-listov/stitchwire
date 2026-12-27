import { afterEach, beforeEach, describe, expect, test } from 'bun:test';
import { mkdirSync, mkdtempSync, realpathSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import {
  renderSystemdServiceUnit,
  type SystemdHostAdapter,
} from 'stitchkit/service-host';
import {
  createSystemdHalf,
  type HalfUnit,
  newUnit,
  standingUnits,
  unitOf,
} from '../packages/runtime/src/systemd/service.ts';
import { readUnitText } from '../packages/runtime/src/systemd/unit-text.ts';

const HOME = '/home/someone';
const PROGRAM = `${HOME}/.local/bin/stitchwire`;

/** What releases up to 0.67 told people to install. */
const EARLIER = `# The node half.
[Unit]
Description=StitchWire agent
After=network-online.target
Wants=network-online.target

[Service]
Type=exec
ExecStart="%h/.bun/bin/bun" "%h/.local/bin/stitchwire" "agent" "--config" "%h/.config/stitchwire/node.json"
Environment="STITCHWIRE_CONFIG_DIR=%h/.config/stitchwire" "STITCHWIRE_STATE_DIR=%h/.local/state/stitchwire"
Restart=always
RestartSec=2
UMask=0077
NoNewPrivileges=true
TimeoutStopSec=30

[Install]
WantedBy=default.target
`;
const service = (...lines: string[]) =>
  `[Service]\nExecStart=${PROGRAM} agent\n${lines.join('\n')}\n`;

describe('what a unit file says', () => {
  test('the unit of an earlier release is read whole', () => {
    expect(readUnitText(EARLIER, HOME)).toEqual({
      command: [
        `${HOME}/.bun/bin/bun`,
        ...[PROGRAM, 'agent', '--config', `${HOME}/.config/stitchwire/node.json`],
      ],
      environment: {
        STITCHWIRE_CONFIG_DIR: `${HOME}/.config/stitchwire`,
        STITCHWIRE_STATE_DIR: `${HOME}/.local/state/stitchwire`,
      },
      kept: { umask: '0077', noNewPrivileges: true },
    });
  });

  test('what an owner decided is kept, and a setting that is absent stays absent', () => {
    const { kept } = readUnitText(
      service(
        ...['Type=simple', 'WorkingDirectory=/srv', 'OOMScoreAdjust=-900', 'Nice=5'],
        ...['PrivateTmp=yes', 'ProtectSystem=strict'],
        'ReadWritePaths=/srv/state -/srv/maybe',
        'ReadWritePaths=%h/audit',
        ...['LimitNOFILE=65536', 'StandardOutput=journal', 'User=wire', 'Group=staff'],
      ),
      HOME,
    );
    expect(kept).toEqual({
      ...{
        user: 'wire',
        group: 'staff',
        workingDirectory: '/srv',
        oomScoreAdjust: -900,
        nice: 5,
        privateTmp: true,
      },
      ...{ protectSystem: 'strict', limitNOFILE: 65_536 },
      readWritePaths: [
        '/srv/state',
        { path: '/srv/maybe', ignoreMissing: true },
        `${HOME}/audit`,
      ],
    });
  });

  test.each([
    ['CPUQuota=20%', 'says CPUQuota=20%'],
    ['ExecStartPre=/bin/true', 'says ExecStartPre=/bin/true'],
    ['ReadWritePaths=+/srv', 'says ReadWritePaths=+/srv'],
    ['ReadWritePaths=', 'says ReadWritePaths='],
    ['StandardOutput=append:/var/log/x', 'says StandardOutput=append:/var/log/x'],
    ['Environment=A=%i', 'uses the specifier %i'],
    ['Environment=A=1 \\', 'continues a line'],
  ])('`%s` is refused by its name', (line, reason) => {
    expect(() => readUnitText(service(line), HOME)).toThrow(reason);
  });

  test('a unit this product wrote is read as what it was written from', () => {
    const fresh = newUnit('broker', {
      ...{ scope: 'system', stateDir: '/srv/a b/state', home: HOME },
      config: '/srv/a b/100%/$x "y"/broker.json',
    });
    const written: HalfUnit = {
      ...fresh,
      settings: {
        ...fresh.settings,
        protectSystem: 'strict',
        readWritePaths: ['/srv/100%', { path: '/srv/maybe', ignoreMissing: true }],
      },
      environment: { ODD: 'a "b" \\ $c 100%', PLAIN: 'x' },
    };
    const text = renderSystemdServiceUnit({
      ...unitOf(written),
      ...{ scope: 'system', wantedBy: ['multi-user.target'] },
      execStart: [PROGRAM, 'broker', '--config', written.config],
    });
    expect(readUnitText(text, HOME)).toEqual({
      command: [PROGRAM, 'broker', '--config', written.config],
      environment: written.environment,
      kept: written.settings,
    });
  });
});

describe('the units of a machine that run the installed program', () => {
  let home = '';
  let program = '';
  let units: {
    scope: 'system' | 'user';
    name: string;
    state: string;
    text: string;
    /** The command in force, when a drop-in replaces the one of the file. */
    runs?: string;
    /** Its owner lets no other account read the file. */
    isClosed?: boolean;
  }[];
  beforeEach(() => {
    home = realpathSync(mkdtempSync(join(tmpdir(), 'stitchwire-units-')));
    program = join(home, '.local/bin/stitchwire');
    units = [];
  });
  afterEach(() => rmSync(home, { recursive: true, force: true }));

  /** A machine whose managers hold exactly `units`; anything else it is asked is a mistake. */
  const adapter = (): SystemdHostAdapter => {
    const unexpected = () => {
      throw new Error('looking for units changes nothing');
    };
    const directories = {
      system: '/etc/systemd/system',
      user: join(home, '.config/systemd/user'),
    };
    const pathOf = (name: string) => {
      const scope = units.find((unit) => unit.name === name)?.scope ?? 'system';
      return join(directories[scope], name);
    };
    return {
      runCommand: async (_, args) => {
        const scope = args.includes('--user') ? 'user' : 'system';
        const held = units.filter((unit) => unit.scope === scope);
        if (!args.includes('show')) unexpected();
        // The pattern finds what systemd holds in memory, and that is no service that was stopped.
        const loaded = held.filter(({ state }) => state !== 'inactive');
        const named = held.filter(({ name }) => args.includes(name));
        const stdout = [...loaded, ...named]
          .map(({ name, state, text, runs }) =>
            [
              `Id=${name}`,
              `ActiveState=${state}`,
              `FragmentPath=${pathOf(name)}`,
              `ExecStart={ path=/x ; argv[]=${runs ?? /^ExecStart=(.*)$/m.exec(text)?.[1]} ; }`,
            ].join('\n'),
          )
          .join('\n\n');
        return { exitCode: 0, stdout: `${stdout}\n`, stderr: '' };
      },
      readFile: async (path) => {
        const found = units.find(({ name }) => pathOf(name) === path);
        if (found?.isClosed)
          throw Object.assign(new Error(`permission denied, open '${path}'`), {
            code: 'EACCES',
          });
        return found === undefined ? null : new TextEncoder().encode(found.text);
      },
      ...{ writeFileAtomic: unexpected, removeFile: unexpected },
      listDir: async (path) =>
        units
          .filter(({ name }) => dirname(pathOf(name)) === path)
          .map(({ name }) => name),
      ...{ inspectPath: unexpected, canonicalPath: unexpected, sleep: unexpected },
      now: Date.now,
    };
  };
  const found = () => standingUnits({ program, home, adapter: adapter() });

  test('they are found under any name and in both managers, a broker first', async () => {
    const bun = join(home, 'tools/bun');
    mkdirSync(dirname(bun), { recursive: true });
    writeFileSync(bun, '');
    const of = (command: string, ...more: string[]) =>
      `[Service]\nExecStart=${command}\n${more.join('\n')}\n`;
    units = [
      {
        ...{ scope: 'system', name: 'wire-node.service', state: 'active' },
        text: of(`${bun} ${program} agent`, 'Environment=HOME=/srv/node'),
      },
      {
        ...{ scope: 'user', name: 'stitchwire-broker.service', state: 'inactive' },
        text: of(
          `${join(home, '.local/bin/stitchwire-broker.programs/stitchwire-broker')} broker --config /srv/broker.json`,
          'Environment=STITCHKIT_SERVICE_PROGRAMS=/x',
        ),
      },
      // Moved already, under the name its owner gave it.
      {
        ...{ scope: 'user', name: 'my-node.service', state: 'failed' },
        text: of(
          `${join(home, '.local/bin/my-node.programs/stitchwire-agent')} agent --config /srv/node.json`,
        ),
      },
      // Not ours: another installation, another program, a command of this one that is no half.
      ...[
        '/other/.local/bin/stitchwire agent',
        '/usr/bin/nginx',
        `${program}-watch agent`,
      ].map((command, index) => ({
        ...{ scope: 'system' as const, name: `other-${index}.service`, state: 'active' },
        text: of(command),
      })),
    ];
    expect(await found()).toEqual([
      {
        isWanted: false,
        described: {
          ...{ scope: 'user', unit: 'stitchwire-broker.service', role: 'broker' },
          config: '/srv/broker.json',
          environment: expect.not.objectContaining({ STITCHKIT_SERVICE_PROGRAMS: '/x' }),
          settings: {},
        },
      },
      {
        isWanted: true,
        described: {
          ...{ scope: 'system', unit: 'wire-node.service', role: 'agent' },
          config: '/srv/node/.config/stitchwire/node.json',
          // Its commands find the Bun that ran it.
          environment: { HOME: '/srv/node', STITCHWIRE_BUN: bun },
          settings: {},
        },
      },
      {
        isWanted: false,
        described: expect.objectContaining({
          ...{ scope: 'user', unit: 'my-node.service', role: 'agent' },
          config: '/srv/node.json',
        }),
      },
    ]);
  });

  test('a command that an owner put over a unit does not hide it', async () => {
    units = [
      {
        ...{ scope: 'system', name: 'wire-node.service', state: 'active' },
        ...{
          text: `[Service]\nExecStart=${program} agent\n`,
          runs: '/bin/sleep infinity',
        },
      },
    ];
    expect((await found()).map(({ described }) => described.unit)).toEqual([
      'wire-node.service',
    ]);
  });

  test('a closed unit of another program is passed over, a closed one of this program is named', async () => {
    const closed = (name: string, command: string, state: string) => ({
      ...{ scope: 'system' as const, name, state, isClosed: true },
      text: `[Service]\nExecStart=${command}\n`,
    });
    units = [
      closed('other.service', '/usr/bin/nginx', 'inactive'),
      closed('near.service', `${program}-watch agent`, 'active'),
      {
        ...{ scope: 'user', name: 'wire-node.service', state: 'active' },
        text: `[Service]\nExecStart=${program} agent\n`,
      },
    ];
    expect((await found()).map(({ described }) => described.unit)).toEqual([
      'wire-node.service',
    ]);
    units.push(closed('wire-broker.service', `/x/bun ${program} broker`, 'inactive'));
    await expect(found()).rejects.toThrow('wire-broker.service');
  });

  test.each([
    [
      'of an earlier release is kept for its owner alone',
      '/usr/local/bin/bun %p agent',
      1,
    ],
    ['of this release is not', '%d/wire-node.programs/stitchwire-agent agent', 0],
  ])('before an update the unit %s', async (_, command, copies) => {
    const started = command.replace('%p', program).replace('%d', dirname(program));
    const text = `[Service]\nExecStart=${started}\n`;
    units = [{ scope: 'system', name: 'wire-node.service', state: 'active', text }];
    const [standing] = await found();
    if (standing === undefined) throw new Error('the unit is not found');
    const kept = new Map<string, unknown>();
    const written: unknown[] = [];
    const half = createSystemdHalf(standing.described, {
      ...{
        program,
        version: '1.0.0',
        home,
        read: async () => ({ version: null, connected: null }),
      },
      adapter: {
        ...adapter(),
        writeFileAtomic: async (path, content, options) => {
          const said =
            typeof content === 'string' ? content : new TextDecoder().decode(content);
          written.push([path, said, options?.mode]);
          kept.set(path, said);
        },
        removeFile: async (path) => void kept.delete(path),
      },
    });
    // This machine refuses every change, so the earlier unit stays in force and needs no copy.
    await expect(half.install()).rejects.toThrow('looking for units changes nothing');
    const copy = ['/etc/systemd/system/wire-node.service.before', text, 0o600];
    expect(written).toEqual(Array.from({ length: copies }, () => copy));
    expect(kept.size).toBe(0);
  });

  test('another program beside this one may say anything', async () => {
    const other = join(dirname(program), 'other');
    units = [
      {
        ...{ scope: 'system', name: 'other.service', state: 'active' },
        text: `[Service]\nExecStart=${other} agent %i \\\n  --for stitchwire\nCPUQuota=20%\n`,
      },
    ];
    expect(await found()).toEqual([]);
  });

  test('a unit that says what cannot be written again is refused by its name and the setting', async () => {
    units = [
      {
        ...{ scope: 'system', name: 'wire-node.service', state: 'active' },
        text: `[Service]\nExecStart=${program} agent\nCPUQuota=20%\n`,
      },
    ];
    await expect(found()).rejects.toThrow(
      /^wire-node\.service says CPUQuota=20%, which this version would lose/,
    );
  });

  test('an earlier Bun system unit without --config keeps reading from HOME rather than /etc/stitchwire', async () => {
    units = [
      {
        scope: 'system',
        name: 'stitchwire-agent.service',
        state: 'active',
        text: `[Service]\nExecStart=/usr/local/bin/bun ${program} agent\nEnvironment=HOME=${home}\n`,
      },
    ];
    expect(await found()).toEqual([
      expect.objectContaining({
        isWanted: true,
        described: expect.objectContaining({
          scope: 'system',
          unit: 'stitchwire-agent.service',
          role: 'agent',
          config: `${home}/.config/stitchwire/node.json`,
        }),
      }),
    ]);
  });
});
