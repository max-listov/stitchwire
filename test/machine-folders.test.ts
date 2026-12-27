import { afterAll, beforeAll, describe, expect, test } from 'bun:test';
import {
  existsSync,
  mkdirSync,
  mkdtempSync,
  readdirSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from 'node:fs';
import { join } from 'node:path';
import { programFolders } from 'stitchkit/program';
import { createWireClient } from '../packages/local-client/src/client.ts';
import {
  defaultConfigDir,
  defaultProgramFolders,
  defaultStateDir,
  defaultWireProgramKind,
  defaultWireSocketPath,
} from '../packages/local-client/src/paths.ts';
import { startBroker } from '../packages/runtime/src/broker/runtime.ts';
import { BrokerConfigSchema } from '../packages/runtime/src/config/broker.ts';
import {
  loadBrokerConfig,
  loadNodeConfig,
  sha256,
} from '../packages/runtime/src/config/io.ts';
import { NodeConfigSchema } from '../packages/runtime/src/config/node.ts';
import {
  legacyAgentDoorPath,
  startAgent,
} from '../packages/runtime/src/node/agent-application.ts';
import { migrateMachineFolders } from '../packages/runtime/src/service/machine-folders.ts';
import { describeUnit, newUnit } from '../packages/runtime/src/systemd/service.ts';
import { freePort } from './support.ts';

const TOKEN = 'b'.repeat(32);
const DIGEST = sha256(TOKEN);

let workDir = '';

beforeAll(() => {
  workDir = mkdtempSync('/tmp/wmf-');
});

afterAll(() => {
  if (workDir !== '') rmSync(workDir, { recursive: true, force: true });
});

describe('Linux machine folders layout', () => {
  test('selects machine layout on Linux root without overridden HOME, and user layout elsewhere', () => {
    expect(defaultWireProgramKind({ platform: 'darwin', euid: 0, env: {} })).toBe('user');
    expect(defaultWireProgramKind({ platform: 'linux', euid: 1000, env: {} })).toBe(
      'user',
    );
    expect(
      defaultWireProgramKind({ platform: 'linux', euid: 0, homeDir: '/opt/u', env: {} }),
    ).toBe('user');
    expect(defaultWireProgramKind({ platform: 'linux', euid: 0, env: {} })).toBe(
      'machine',
    );
    expect(
      defaultWireProgramKind({
        platform: 'linux',
        euid: 0,
        env: { HOME: '/tmp/isolated-test-home' },
      }),
    ).toBe('user');

    expect(defaultConfigDir({ kind: 'machine', env: {} })).toBe('/etc/stitchwire');
    expect(defaultStateDir({ kind: 'machine', env: {} })).toBe(
      '/var/lib/stitchwire/state',
    );
    expect(defaultWireSocketPath({ kind: 'machine', env: {} })).toBe(
      '/var/lib/stitchwire/state/agent.sock',
    );

    const staged = defaultProgramFolders({
      kind: 'machine',
      root: '/tmp/staged-host',
      env: {},
    });
    expect(staged.config).toBe('/tmp/staged-host/etc/stitchwire');
    expect(staged.data).toBe('/tmp/staged-host/var/lib/stitchwire');
    expect(staged.state).toBe('/tmp/staged-host/var/lib/stitchwire/state');
    expect(staged.cache).toBe('/tmp/staged-host/var/cache/stitchwire');
  });

  test('newUnit grants broker ReadWritePaths for both /etc/stitchwire and /var/lib/stitchwire/state', () => {
    const unit = newUnit('broker', {
      scope: 'system',
      config: '/etc/stitchwire/broker.json',
      stateDir: '/var/lib/stitchwire/state',
      home: '/root',
    });
    expect(unit.settings.protectSystem).toBe('full');
    expect(unit.settings.readWritePaths).toEqual([
      '/etc/stitchwire',
      '/var/lib/stitchwire/state',
    ]);
  });

  test('describeUnit resolves /etc/stitchwire for a system unit with no --config and no HOME or root HOME', () => {
    const program = '/usr/local/bin/stitchwire';
    const unit = describeUnit(
      `[Service]\nExecStart=${program} agent\n`,
      { scope: 'system', unit: 'stitchwire-agent.service' },
      program,
      '/home/operator',
    );
    expect(unit?.config).toBe('/etc/stitchwire/node.json');

    const rootUnit = describeUnit(
      `[Service]\nEnvironment="HOME=/root"\nExecStart=${program} agent\n`,
      { scope: 'system', unit: 'stitchwire-agent.service' },
      program,
      '/root',
    );
    expect(rootUnit?.config).toBe('/etc/stitchwire/node.json');
  });
});

describe('one-shot migrateMachineFolders', () => {
  test('moves legacy user folders into machine folders, keeps moved copies, rewrites config paths, and is idempotent', async () => {
    const scenario = join(workDir, 'migrate-ok');
    const sourceHome = join(scenario, 'legacy-root');
    const targetRoot = join(scenario, 'machine-root');
    const legacy = programFolders({ name: 'stitchwire', kind: 'user', root: sourceHome });
    const target = programFolders({
      name: 'stitchwire',
      kind: 'machine',
      root: targetRoot,
    });

    mkdirSync(legacy.config, { recursive: true });
    mkdirSync(join(legacy.data, 'program'), { recursive: true });
    mkdirSync(legacy.state, { recursive: true });

    writeFileSync(
      join(legacy.config, 'broker.json'),
      JSON.stringify(
        {
          host: '127.0.0.1',
          port: 8790,
          nodes: [{ id: 'dev', tokenSha256s: [DIGEST] }],
          capabilities: {},
          auditPath: join(legacy.state, 'audit.jsonl'),
          fleet: {
            trust: [
              {
                id: 'k1',
                publicKey: 'A'.repeat(43),
              },
            ],
            copy: join(legacy.config, 'broker-fleet-bundle.json'),
            pollMs: 5_000,
          },
        },
        null,
        2,
      ),
      { mode: 0o600 },
    );
    writeFileSync(
      join(legacy.config, 'node.json'),
      JSON.stringify(
        {
          nodeId: 'dev',
          brokers: [{ id: 'primary', url: 'https://broker.example:8443', token: TOKEN }],
          agentSocket: join(legacy.state, 'agent.sock'),
          fleet: {
            trust: [
              {
                id: 'k1',
                publicKey: 'A'.repeat(43),
              },
            ],
            copy: join(legacy.config, 'fleet-bundle.json'),
            sources: [join(legacy.config, 'extra-bundle.json')],
            pollMs: 5_000,
          },
        },
        null,
        2,
      ),
      { mode: 0o600 },
    );
    writeFileSync(join(legacy.data, 'program', 'marker.txt'), 'release-data');
    writeFileSync(join(legacy.state, 'audit.jsonl'), '{"event":"start"}\n');

    const first = await migrateMachineFolders({ sourceHome, targetRoot });
    expect(first.moved).toHaveLength(3);
    expect(first.updatedConfigs).toEqual([
      join(target.config, 'broker.json'),
      join(target.config, 'node.json'),
    ]);

    // Legacy locations are gone (moved into <state>/moved/...): no dual-read.
    expect(existsSync(legacy.config)).toBe(false);
    expect(existsSync(legacy.data)).toBe(false);
    expect(existsSync(legacy.state)).toBe(false);
    for (const record of first.moved) {
      expect(existsSync(record.kept)).toBe(true);
    }

    // Target files exist and internal paths are rewritten and schema-valid.
    expect(readFileSync(join(target.data, 'program', 'marker.txt'), 'utf8')).toBe(
      'release-data',
    );
    expect(readFileSync(join(target.state, 'audit.jsonl'), 'utf8')).toBe(
      '{"event":"start"}\n',
    );

    const broker = loadBrokerConfig(join(target.config, 'broker.json'));
    expect(broker.auditPath).toBe(join(target.state, 'audit.jsonl'));
    expect(broker.fleet?.copy).toBe(join(target.config, 'broker-fleet-bundle.json'));

    const node = loadNodeConfig(join(target.config, 'node.json'));
    expect(node.agentSocket).toBe(join(target.state, 'agent.sock'));
    expect(node.fleet?.copy).toBe(join(target.config, 'fleet-bundle.json'));
    expect(node.fleet?.sources).toEqual([join(target.config, 'extra-bundle.json')]);

    // Second call is a no-op.
    const second = await migrateMachineFolders({ sourceHome, targetRoot });
    expect(second.moved).toEqual([]);
    expect(second.updatedConfigs).toEqual([]);
  });

  test('refuses migration when target already holds a differing file and keeps source intact', async () => {
    const scenario = join(workDir, 'migrate-conflict');
    const sourceHome = join(scenario, 'legacy-root');
    const targetRoot = join(scenario, 'machine-root');
    const legacy = programFolders({ name: 'stitchwire', kind: 'user', root: sourceHome });
    const target = programFolders({
      name: 'stitchwire',
      kind: 'machine',
      root: targetRoot,
    });

    mkdirSync(legacy.config, { recursive: true });
    mkdirSync(target.config, { recursive: true });
    writeFileSync(join(legacy.config, 'fleet-signing.key'), 'old-key');
    writeFileSync(join(target.config, 'fleet-signing.key'), 'different-key');

    await expect(migrateMachineFolders({ sourceHome, targetRoot })).rejects.toThrow(
      /both exist and differ/,
    );
    expect(readFileSync(join(legacy.config, 'fleet-signing.key'), 'utf8')).toBe(
      'old-key',
    );
    expect(readFileSync(join(target.config, 'fleet-signing.key'), 'utf8')).toBe(
      'different-key',
    );
  });

  test('ignores an empty legacy state directory left by the compatibility door', async () => {
    const scenario = join(workDir, 'migrate-empty-legacy-state');
    const sourceHome = join(scenario, 'legacy-root');
    const targetRoot = join(scenario, 'machine-root');
    const legacy = programFolders({ name: 'stitchwire', kind: 'user', root: sourceHome });
    mkdirSync(legacy.state, { recursive: true });

    const outcome = await migrateMachineFolders({ sourceHome, targetRoot });
    expect(outcome.moved).toEqual([]);
    expect(outcome.updatedConfigs).toEqual([]);
  });
});

describe('legacy compatibility door for pre-0.68 clients on Linux machine installations', () => {
  test('activates only for Linux root serving /var/lib/stitchwire/state/agent.sock', () => {
    expect(
      legacyAgentDoorPath('/var/lib/stitchwire/state/agent.sock', {
        platform: 'linux',
        euid: 0,
        accountHome: '/root',
      }),
    ).toBe('/root/.local/state/stitchwire/agent.sock');

    expect(
      legacyAgentDoorPath('/var/lib/stitchwire/state/agent.sock', {
        platform: 'darwin',
        euid: 0,
        accountHome: '/var/root',
      }),
    ).toBeUndefined();

    expect(
      legacyAgentDoorPath('/var/lib/stitchwire/state/agent.sock', {
        platform: 'linux',
        euid: 1000,
        accountHome: '/home/operator',
      }),
    ).toBeUndefined();

    expect(
      legacyAgentDoorPath('/tmp/custom/agent.sock', {
        platform: 'linux',
        euid: 0,
        accountHome: '/root',
      }),
    ).toBeUndefined();
  });

  test('serves pre-0.68 clients on the legacy socket path without STITCHWIRE_AGENT_SOCKET and cleans up on stop', async () => {
    const scenario = join(workDir, 'door-compat');
    const primaryState = join(scenario, 'm');
    const legacyState = join(scenario, 'l');
    const primarySocket = join(primaryState, 'agent.sock');
    const legacySocket = join(legacyState, 'agent.sock');
    mkdirSync(primaryState, { recursive: true });

    const port = await freePort();
    const broker = await startBroker(
      BrokerConfigSchema.parse({
        host: '127.0.0.1',
        port,
        nodes: [{ id: 'dev', tokenSha256s: [DIGEST] }],
        capabilities: {},
        auditPath: join(primaryState, 'audit.jsonl'),
      }),
    );
    const agent = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'dev',
        brokers: [{ id: 'local', url: `http://127.0.0.1:${port}`, token: TOKEN }],
        agentSocket: primarySocket,
      }),
      undefined,
      undefined,
      { legacyAgentSocket: legacySocket },
    );

    try {
      const deadline = Date.now() + 5_000;
      while (!agent.connected && Date.now() < deadline) {
        await Bun.sleep(20);
      }
      expect(agent.connected).toBe(true);

      // Primary 0.68 client connects on the machine state door.
      using primaryClient = createWireClient({ socketPath: primarySocket });
      const primaryStatus = await primaryClient.status();
      expect(primaryStatus.nodeId).toBe('dev');
      expect(primaryStatus.connected).toBe(true);

      // Legacy pre-0.68 client connects on the old path with no STITCHWIRE_AGENT_SOCKET override.
      using legacyClient = createWireClient({ socketPath: legacySocket });
      const legacyStatus = await legacyClient.status();
      expect(legacyStatus.nodeId).toBe('dev');
      expect(legacyStatus.connected).toBe(true);

      // No journals or config files are written into the legacy state directory (zero dual-read).
      expect(readdirSync(legacyState)).toEqual(['agent.sock']);
    } finally {
      await agent.stop();
      await broker.stop();
    }

    // Both doors are unlinked and the empty legacy directory is removed cleanly on shutdown.
    expect(existsSync(primarySocket)).toBe(false);
    expect(existsSync(legacySocket)).toBe(false);
    expect(existsSync(legacyState)).toBe(false);
  });
});
