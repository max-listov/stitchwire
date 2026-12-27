import { afterAll, beforeAll, describe, expect, test } from 'bun:test';
import {
  existsSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from 'node:fs';
import { join } from 'node:path';
import { SettingsCommandOutputSchema } from 'stitchkit/cli';
import { programFolders, SettingsError } from 'stitchkit/program';
import { defaultProgramFolders } from '../packages/local-client/src/paths.ts';
import { startReloaded } from '../packages/runtime/src/cli/reloaded.ts';
import { sha256 } from '../packages/runtime/src/config/io.ts';
import {
  defineWireSettings,
  loadEffectiveBrokerConfig,
  loadEffectiveNodeConfig,
  parseEffectiveNodeConfigBytes,
  settingsFileBeside,
} from '../packages/runtime/src/config/settings.ts';

const CLI = join(import.meta.dir, '..', 'packages', 'runtime', 'src', 'cli', 'main.ts');
const TOKEN = 'a'.repeat(32);
const DIGEST = sha256(TOKEN);

let workDir = '';

beforeAll(() => {
  workDir = mkdtempSync('/tmp/ws-');
});

afterAll(() => {
  if (workDir !== '') rmSync(workDir, { recursive: true, force: true });
});

function writeSampleConfigs(
  configDir: string,
  stateDir: string,
): {
  nodePath: string;
  brokerPath: string;
} {
  mkdirSync(configDir, { recursive: true });
  mkdirSync(stateDir, { recursive: true });
  const nodePath = join(configDir, 'node.json');
  const brokerPath = join(configDir, 'broker.json');
  writeFileSync(
    nodePath,
    JSON.stringify(
      {
        nodeId: 'alpha',
        serves: true,
        defaultTimeoutMs: 30_000,
        brokers: [{ id: 'primary', url: 'https://broker.example:8443', token: TOKEN }],
        allow: {},
        streams: {},
        events: { publish: [], subscribe: [] },
        admission: { maxStreamConsumers: 12 },
        agentSocket: join(stateDir, 'agent.sock'),
      },
      null,
      2,
    ),
    { mode: 0o600 },
  );
  writeFileSync(
    brokerPath,
    JSON.stringify(
      {
        host: '127.0.0.1',
        port: 8790,
        nodes: [{ id: 'alpha', tokenSha256s: [DIGEST] }],
        capabilities: {},
        topics: {
          'alpha.one': {
            producer: 'alpha',
            subscribers: ['alpha'],
            delivery: 'ordered',
            retain: { maxAgeMs: 60_000, maxBytes: 1024 },
          },
          'alpha.two': {
            producer: 'alpha',
            subscribers: ['alpha'],
            delivery: 'ordered',
            retain: { maxAgeMs: 60_000, maxBytes: 1024 },
          },
        },
        auditPath: join(stateDir, 'audit.jsonl'),
      },
      null,
      2,
    ),
    { mode: 0o600 },
  );
  return { nodePath, brokerPath };
}

async function runSettingsCli(
  args: readonly string[],
  env: Record<string, string>,
): Promise<{ code: number; stdout: string; stderr: string }> {
  const child = Bun.spawn(['bun', CLI, 'settings', ...args], {
    stdout: 'pipe',
    stderr: 'pipe',
    env: { PATH: process.env.PATH ?? '', ...env },
  });
  const [stdout, stderr, code] = await Promise.all([
    new Response(child.stdout).text(),
    new Response(child.stderr).text(),
    child.exited,
  ]);
  return { code, stdout, stderr };
}

describe('defineWireSettings and stitchwire settings CLI', () => {
  test('lists, plans, applies, journals, reads back through effective loaders, and resets node and broker settings', async () => {
    const home = join(workDir, 'cli-flow');
    const folders = programFolders({ name: 'stitchwire', kind: 'user', root: home });
    const { nodePath, brokerPath } = writeSampleConfigs(folders.config, folders.state);
    const env = {
      HOME: home,
      STITCHWIRE_CONFIG_DIR: folders.config,
      STITCHWIRE_STATE_DIR: folders.state,
    };

    // 1. List all settings as JSON.
    const listed = await runSettingsCli(['--json'], env);
    expect({ code: listed.code, stderr: listed.stderr }).toEqual({ code: 0, stderr: '' });
    const parsedList = SettingsCommandOutputSchema.parse(JSON.parse(listed.stdout));
    expect(parsedList.settings.map((entry) => entry.name)).toContain(
      'node-default-timeout-ms',
    );
    expect(parsedList.settings.map((entry) => entry.name)).toContain('broker-admission');

    // 2. --dry-run checks a change without writing settings.json.
    const plan = await runSettingsCli(
      ['node-default-timeout-ms', '45000', '--dry-run', '--json'],
      env,
    );
    expect(plan.code).toBe(0);
    const parsedPlan = SettingsCommandOutputSchema.parse(JSON.parse(plan.stdout));
    expect(parsedPlan.applied).toBe(false);
    expect(parsedPlan.changed).toEqual([
      { name: 'node-default-timeout-ms', from: undefined, to: 45_000 },
    ]);
    expect(existsSync(join(folders.config, 'settings.json'))).toBe(false);

    // 3. Missing --why is refused.
    const noWhy = await runSettingsCli(['node-default-timeout-ms', '45000'], env);
    expect(noWhy.code).not.toBe(0);
    expect(existsSync(join(folders.config, 'settings.json'))).toBe(false);

    // 4. Scalar node setting change writes settings.json, journals it, and effective loader reads it.
    const setTimeoutRes = await runSettingsCli(
      ['node-default-timeout-ms', '45000', '--why', 'allow slower diagnostics', '--json'],
      env,
    );
    expect({ code: setTimeoutRes.code, stderr: setTimeoutRes.stderr }).toEqual({
      code: 0,
      stderr: '',
    });
    expect(loadEffectiveNodeConfig(nodePath).defaultTimeoutMs).toBe(45_000);

    // 5. Object entry update changes one field and preserves existing node.json admission fields.
    const setNodeAdmission = await runSettingsCli(
      ['node-admission', 'maxInflight', '64', '--why', 'burst traffic', '--json'],
      env,
    );
    expect(setNodeAdmission.code).toBe(0);
    const effectiveNode = loadEffectiveNodeConfig(nodePath);
    expect(effectiveNode.admission.maxInflight).toBe(64);
    expect(effectiveNode.admission.maxStreamConsumers).toBe(12);

    // 6. Broker setting changes are read back by loadEffectiveBrokerConfig.
    const setBrokerPort = await runSettingsCli(
      ['broker-port', '9790', '--why', 'alternate listener', '--json'],
      env,
    );
    expect(setBrokerPort.code).toBe(0);
    const setBrokerRotate = await runSettingsCli(
      ['broker-audit-rotate', 'keep', '10', '--why', 'tighter disk budget', '--json'],
      env,
    );
    expect(setBrokerRotate.code).toBe(0);
    const effectiveBroker = loadEffectiveBrokerConfig(brokerPath);
    expect(effectiveBroker.port).toBe(9790);
    expect(effectiveBroker.auditRotate.keep).toBe(10);

    // 7. Single-setting read includes journal metadata.
    const inspectOne = await runSettingsCli(['broker-port', '--json'], env);
    expect(inspectOne.code).toBe(0);
    const parsedOne = SettingsCommandOutputSchema.parse(JSON.parse(inspectOne.stdout));
    expect(parsedOne.settings[0]?.value).toBe(9790);
    expect(parsedOne.settings[0]?.last?.why).toBe('alternate listener');

    // 8. Reset removes the override and restores node.json / broker.json values.
    const resetRes = await runSettingsCli(
      ['node-default-timeout-ms', '--reset', '--why', 'back to baseline', '--json'],
      env,
    );
    expect(resetRes.code).toBe(0);
    expect(loadEffectiveNodeConfig(nodePath).defaultTimeoutMs).toBe(30_000);
  });

  test('rolls back settings.json when confirm rejects an incompatible broker admission change', async () => {
    const home = join(workDir, 'rollback-flow');
    const folders = defaultProgramFolders({ homeDir: home, env: {} });
    const { brokerPath } = writeSampleConfigs(folders.config, folders.state);
    const settings = defineWireSettings({ folders });

    await settings.change([{ name: 'broker-audit-queue-limit', value: 2048 }], {
      why: 'initial baseline',
    });
    const beforeBytes = readFileSync(join(folders.config, 'settings.json'), 'utf8');

    // broker.json defines 2 topics; setting maxTopics to 1 must fail BrokerConfigSchema superRefine
    // inside confirm and roll back settings.json to its previous bytes.
    let caught: unknown;
    try {
      await settings.change([{ name: 'broker-admission', key: 'maxTopics', value: 1 }], {
        why: 'impossible limit',
      });
    } catch (error) {
      caught = error;
    }
    expect(caught).toBeInstanceOf(SettingsError);
    if (caught instanceof SettingsError) {
      expect(caught.code).toBe('NOT_WRITTEN');
      expect(caught.message).toContain('topic count exceeds broker admission limit');
    }

    expect(readFileSync(join(folders.config, 'settings.json'), 'utf8')).toBe(beforeBytes);
    expect(loadEffectiveBrokerConfig(brokerPath).admission.maxTopics).toBe(256);
    expect(loadEffectiveBrokerConfig(brokerPath).auditQueueLimit).toBe(2048);
  });

  test('startReloaded reloads automatically when companion settings.json changes while preserving node.json sha256', async () => {
    const home = join(workDir, 'reload-flow');
    const folders = defaultProgramFolders({ homeDir: home, env: {} });
    const { nodePath } = writeSampleConfigs(folders.config, folders.state);
    const expectedNodeSha = sha256(readFileSync(nodePath));
    const settings = defineWireSettings({ folders });

    const observed: Array<{ timeoutMs: number; sha256: string }> = [];
    const reloader = await startReloaded({
      what: 'agent-test',
      path: nodePath,
      companionPath: settingsFileBeside(nodePath),
      load: parseEffectiveNodeConfigBytes,
      watchMs: 50,
      start: (config, _reload, origin) => {
        observed.push({ timeoutMs: config.defaultTimeoutMs, sha256: origin.sha256 });
        return { stop: async () => {} };
      },
    });

    try {
      expect(observed).toEqual([{ timeoutMs: 30_000, sha256: expectedNodeSha }]);

      await settings.change([{ name: 'node-default-timeout-ms', value: 42_000 }], {
        why: 'hot reload test',
      });

      // Wait boundedly on condition: reloader picks up companion settings.json change.
      const deadline = Date.now() + 5_000;
      while (observed.length < 2 && Date.now() < deadline) {
        await Bun.sleep(25);
      }
      expect(observed).toHaveLength(2);
      expect(observed[1]).toEqual({ timeoutMs: 42_000, sha256: expectedNodeSha });
    } finally {
      await reloader.shutdown();
    }
  });
});
