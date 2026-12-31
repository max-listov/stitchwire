import { afterEach, describe, expect, test } from 'bun:test';
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createServer } from 'stitchkit/server';
import {
  createWireClient,
  writeServiceDeclarationFile,
} from '../packages/client/src/index.ts';
import { createServiceIngress } from '../packages/client/src/server.ts';
import {
  type FleetManifest,
  FleetManifestSchema,
} from '../packages/contracts/src/fleet/manifest.ts';
import { nowIso } from '../packages/contracts/src/protocol/identity.ts';
import type { ServiceDescriptor } from '../packages/contracts/src/service/policy-schema.ts';
import { startBroker } from '../packages/runtime/src/broker/runtime.ts';
import {
  mutateServiceNamespace,
  runFleetNamespace,
} from '../packages/runtime/src/cli/fleet-namespace.ts';
import { CliExitError } from '../packages/runtime/src/cli/io.ts';
import {
  loadBrokerConfig,
  loadNodeConfig,
  sha256,
} from '../packages/runtime/src/config/io.ts';
import { NodeConfigSchema } from '../packages/runtime/src/config/node.ts';
import { withConfigLock } from '../packages/runtime/src/config/transaction.ts';
import {
  buildBundle,
  openBundle,
  tablesFor,
} from '../packages/runtime/src/fleet/bundle.ts';
import {
  applyBrokerTables,
  applyNodeTables,
} from '../packages/runtime/src/fleet/projection.ts';
import { generateSigningKey } from '../packages/runtime/src/fleet/signature.ts';
import { startAgent } from '../packages/runtime/src/node/agent-application.ts';
import { freePort, until, waitConnected } from './support.ts';

const SERVER_TOKEN = 's'.repeat(40);
const READER_TOKEN = 'r'.repeat(40);

const tempDirs: string[] = [];
afterEach(() => {
  while (tempDirs.length > 0) {
    const dir = tempDirs.pop();
    if (dir !== undefined) rmSync(dir, { recursive: true, force: true });
  }
});

describe('stitchwire fleet namespace', () => {
  test('mutateServiceNamespace refuses overlapping prefixes, invalid syntax and unknown nodes', () => {
    const base: FleetManifest = {
      version: 1,
      members: {
        server: { copy: 'full', zone: 'inner' },
        reader: { copy: 'own', zone: 'inner' },
      },
      access: [],
      topics: {},
      topicNamespaces: {},
      serviceNamespaces: { server: ['existing.'] },
    };

    expect(() => mutateServiceNamespace(base, 'add', 'server', 'existing.sub.')).toThrow(
      /overlaps/,
    );
    expect(() => mutateServiceNamespace(base, 'add', 'server', 'nodot')).toThrow(
      /not a valid service namespace/,
    );
    expect(() => mutateServiceNamespace(base, 'add', 'ghost', 'alpha.')).toThrow(
      /not a member/,
    );

    const same = mutateServiceNamespace(base, 'add', 'server', 'existing.');
    expect(same.changed).toBe(false);

    const added = mutateServiceNamespace(base, 'add', 'server', 'alpha.');
    expect(added.changed).toBe(true);
    expect(added.manifest.serviceNamespaces.server).toEqual(['alpha.', 'existing.']);

    const removed = mutateServiceNamespace(added.manifest, 'remove', 'server', 'alpha.');
    expect(removed.changed).toBe(true);
    expect(removed.manifest.serviceNamespaces.server).toEqual(['existing.']);
  });

  test('validates --timeout and all flags before touching manifest or bundle on disk', async () => {
    const root = mkdtempSync(join(tmpdir(), 'sw-ns-val-'));
    tempDirs.push(root);
    const { privateKeyPem, publicKey } = generateSigningKey();
    const keyPath = join(root, 'fleet-signing.key');
    const fleetDir = join(root, 'fleet');
    mkdirSync(fleetDir, { recursive: true, mode: 0o700 });
    writeFileSync(keyPath, privateKeyPem, { mode: 0o600 });

    const manifestPath = join(fleetDir, 'fleet-access.json');
    const manifest: FleetManifest = {
      version: 1,
      members: { server: { copy: 'full', zone: 'inner' } },
      access: [],
      topics: {},
      topicNamespaces: {},
      serviceNamespaces: { server: ['existing.'] },
    };
    const manifestBefore = `${JSON.stringify(manifest, null, 2)}\n`;
    writeFileSync(manifestPath, manifestBefore);

    const trust = [{ id: 'op-1', publicKey }];
    const bundle = buildBundle({
      manifest,
      serial: 1,
      issuedAt: nowIso(),
      keyId: 'op-1',
      privateKeyPem,
    });
    const copyPath = join(root, 'fleet-bundle.json');
    const bundleBefore = `${JSON.stringify(bundle, null, 2)}\n`;
    writeFileSync(copyPath, bundleBefore);

    const nodeConfigPath = join(root, 'node.json');
    writeFileSync(
      nodeConfigPath,
      JSON.stringify({
        nodeId: 'server',
        serves: true,
        agentSocket: join(root, 'agent.sock'),
        fleet: { trust, copy: copyPath },
        brokers: [{ id: 'primary', url: 'http://127.0.0.1:8790', token: SERVER_TOKEN }],
      }),
    );

    let caught: unknown;
    try {
      await runFleetNamespace([
        'add',
        'alpha.',
        '--config',
        nodeConfigPath,
        '--key',
        keyPath,
        '--timeout',
        '10',
      ]);
    } catch (error) {
      caught = error;
    }
    expect(caught).toBeInstanceOf(CliExitError);
    expect(readFileSync(manifestPath, 'utf8')).toBe(manifestBefore);
    expect(readFileSync(copyPath, 'utf8')).toBe(bundleBefore);
  });

  test('adds a new service namespace in one command while existing services stay reachable and foreign prefixes remain refused', async () => {
    const root = mkdtempSync(join(tmpdir(), 'sw-ns-'));
    tempDirs.push(root);
    const runDir = join(root, 'run');
    mkdirSync(runDir, { recursive: true, mode: 0o700 });
    const port = freePort();
    const { privateKeyPem, publicKey } = generateSigningKey();
    const keyPath = join(root, 'fleet-signing.key');
    const fleetDir = join(root, 'fleet');
    mkdirSync(fleetDir, { recursive: true, mode: 0o700 });
    writeFileSync(keyPath, privateKeyPem, { mode: 0o600 });

    const manifestPath = join(fleetDir, 'fleet-access.json');
    const initialManifest: FleetManifest = {
      version: 1,
      members: {
        server: { copy: 'full', zone: 'inner' },
        reader: { copy: 'own', zone: 'inner' },
      },
      access: [],
      topics: {},
      topicNamespaces: {},
      serviceNamespaces: { server: ['existing.'] },
    };
    writeFileSync(manifestPath, `${JSON.stringify(initialManifest, null, 2)}\n`);

    const trust = [{ id: 'op-1', publicKey }];
    const initialBundle = buildBundle({
      manifest: initialManifest,
      serial: 1,
      issuedAt: nowIso(),
      keyId: 'op-1',
      privateKeyPem,
    });
    const opened = openBundle(initialBundle, trust, { requireFull: true });
    if (!opened.ok) throw new Error(opened.detail);

    const brokerCopy = join(root, 'broker-fleet-bundle.json');
    const serverCopy = join(root, 'server-fleet-bundle.json');
    const readerCopy = join(root, 'reader-fleet-bundle.json');
    writeFileSync(brokerCopy, `${JSON.stringify(initialBundle, null, 2)}\n`);
    writeFileSync(serverCopy, `${JSON.stringify(initialBundle, null, 2)}\n`);

    const brokerConfigPath = join(root, 'broker.json');
    const serverConfigPath = join(root, 'node.json');
    const dropInDir = join(root, 'services.d');
    mkdirSync(dropInDir, { recursive: true, mode: 0o700 });

    const existingSocket = join(runDir, 'existing.sock');
    const addedSocket = join(runDir, 'added.sock');
    const foreignSocket = join(runDir, 'foreign.sock');
    const existingDescriptorPath = join(root, 'existing-descriptor.json');
    const addedDescriptorPath = join(root, 'added-descriptor.json');
    const foreignDescriptorPath = join(root, 'foreign-descriptor.json');

    const makeDesc = (service: string): ServiceDescriptor => ({
      service,
      revision: '1',
      maxInflight: 4,
      operations: [
        {
          id: 'ping',
          path: '/ping',
          effect: 'read',
          limits: { requestBytes: 4_096, responseBytes: 4_096, timeoutMs: 5_000 },
          response: { kind: 'unary' },
        },
      ],
    });
    const existingDesc = makeDesc('existing.ping');
    const addedDesc = makeDesc('alpha.ping');
    const foreignDesc = makeDesc('foreign.steal');
    writeFileSync(existingDescriptorPath, JSON.stringify(existingDesc));
    writeFileSync(addedDescriptorPath, JSON.stringify(addedDesc));
    writeFileSync(foreignDescriptorPath, JSON.stringify(foreignDesc));

    const startOwner = (
      socketPath: string,
      descriptor: ServiceDescriptor,
      tag: string,
    ) => {
      const ingress = createServiceIngress({
        descriptor,
        handler: async () => Response.json({ ok: true, tag }),
      });
      return createServer({
        unix: { path: socketPath, mode: 0o600 },
        rawRoutes: [
          {
            method: 'POST',
            path: '/invoke',
            serviceName: tag,
            action: 'invoke',
            handler: (req, server) => ingress(req, server),
          },
        ],
      });
    };

    const existingOwner = await startOwner(existingSocket, existingDesc, 'existing');
    const addedOwner = await startOwner(addedSocket, addedDesc, 'added');
    const foreignOwner = await startOwner(foreignSocket, foreignDesc, 'foreign');

    writeServiceDeclarationFile(
      'existing',
      {
        binding: {
          service: 'existing.ping',
          descriptorPath: existingDescriptorPath,
          socketPath: existingSocket,
          endpointPath: '/invoke',
          maxInflight: 4,
          limits: { requestBytes: 4_096, responseBytes: 4_096, timeoutMs: 5_000 },
        },
        callers: [{ caller: 'reader', scope: { kind: 'service-read' } }],
      },
      { dropInDir },
    );

    const serverTables = tablesFor(opened.opened, 'server');
    if (serverTables === null) throw new Error('missing server tables');
    const rawBroker = applyBrokerTables(
      JSON.parse(
        JSON.stringify({
          port,
          auditPath: join(root, 'audit.jsonl'),
          fleet: { trust, copy: brokerCopy, pollMs: 200 },
          nodes: [
            { id: 'server', tokenSha256s: [sha256(SERVER_TOKEN)], zone: 'inner' },
            { id: 'reader', tokenSha256s: [sha256(READER_TOKEN)], zone: 'inner' },
          ],
        }),
      ),
      initialManifest,
    );
    writeFileSync(brokerConfigPath, `${JSON.stringify(rawBroker, null, 2)}\n`);

    const serverDoor = join(runDir, 'server.sock');
    const readerDoor = join(runDir, 'reader.sock');
    const rawServerNode = applyNodeTables(
      JSON.parse(
        JSON.stringify({
          nodeId: 'server',
          serves: true,
          agentSocket: serverDoor,
          fleet: { trust, copy: serverCopy, pollMs: 200 },
          brokers: [
            { id: 'primary', url: `http://127.0.0.1:${port}`, token: SERVER_TOKEN },
          ],
          services: { dropInDir },
        }),
      ),
      serverTables,
    );
    writeFileSync(serverConfigPath, `${JSON.stringify(rawServerNode, null, 2)}\n`);

    let brokerReloads = 0;
    let broker = await startBroker(loadBrokerConfig(brokerConfigPath), {
      configPath: brokerConfigPath,
      reload: async () => {
        const next = loadBrokerConfig(brokerConfigPath);
        await broker.stop();
        broker = await startBroker(next, { configPath: brokerConfigPath });
        brokerReloads += 1;
      },
    });
    let serverAgent = await startAgent(
      loadNodeConfig(serverConfigPath),
      { path: serverConfigPath },
      async () => {
        const next = loadNodeConfig(serverConfigPath);
        await serverAgent.stop();
        serverAgent = await startAgent(next, { path: serverConfigPath });
      },
    );
    const readerAgent = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'reader',
        serves: false,
        agentSocket: readerDoor,
        fleet: { trust, copy: readerCopy, pollMs: 200 },
        brokers: [
          { id: 'primary', url: `http://127.0.0.1:${port}`, token: READER_TOKEN },
        ],
      }),
    );

    const readerClient = createWireClient({ socketPath: readerDoor });
    const serverClient = createWireClient({ socketPath: serverDoor });

    try {
      await Promise.all([waitConnected(serverAgent), waitConnected(readerAgent)]);
      expect(
        await until(async () => {
          const st = await serverClient.status();
          return st.services.declarations.lanes.some((lane) => lane.accepted === 1);
        }, 10_000),
      ).toBe(true);

      const before = await readerClient.invokeService({
        to: 'server',
        service: 'existing.ping',
        operation: 'ping',
        payload: '{}',
        timeoutMs: 5_000,
      });
      expect(before.outcome.status).toBe('response');

      const exitCode = await runFleetNamespace([
        'add',
        'alpha.',
        '--config',
        serverConfigPath,
        '--key',
        keyPath,
        '--json',
      ]);
      expect(exitCode).toBe(0);

      const updatedManifest = FleetManifestSchema.parse(
        JSON.parse(readFileSync(manifestPath, 'utf8')),
      );
      expect(updatedManifest.serviceNamespaces.server).toEqual(['alpha.', 'existing.']);

      // Wait for broker reload and both agents to reconnect on the published edition before calling.
      expect(
        await until(async () => {
          if (brokerReloads < 1 || !readerAgent.connected) return false;
          const st = await serverClient.status().catch(() => null);
          return (
            Boolean(st?.connected) &&
            Boolean(st?.services.namespaces.includes('alpha.')) &&
            Boolean(st?.services.declarations.lanes.some((lane) => lane.accepted === 1))
          );
        }, 10_000),
      ).toBe(true);

      const after = await readerClient.invokeService({
        to: 'server',
        service: 'existing.ping',
        operation: 'ping',
        payload: '{}',
        timeoutMs: 5_000,
      });
      expect(after.outcome.status).toBe('response');

      writeServiceDeclarationFile(
        'alpha',
        {
          binding: {
            service: 'alpha.ping',
            descriptorPath: addedDescriptorPath,
            socketPath: addedSocket,
            endpointPath: '/invoke',
            maxInflight: 4,
            limits: { requestBytes: 4_096, responseBytes: 4_096, timeoutMs: 5_000 },
          },
          callers: [{ caller: 'reader', scope: { kind: 'service-read' } }],
        },
        { dropInDir },
      );
      writeServiceDeclarationFile(
        'foreign',
        {
          binding: {
            service: 'foreign.steal',
            descriptorPath: foreignDescriptorPath,
            socketPath: foreignSocket,
            endpointPath: '/invoke',
            maxInflight: 4,
            limits: { requestBytes: 4_096, responseBytes: 4_096, timeoutMs: 5_000 },
          },
          callers: [{ caller: 'reader', scope: { kind: 'service-read' } }],
        },
        { dropInDir },
      );

      expect(
        await until(async () => {
          const st = await serverClient.status();
          return (
            st.services.declarations.lanes.some((lane) => lane.accepted === 2) &&
            st.services.declarations.refused.some((r) => r.service === 'foreign.steal')
          );
        }, 12_000),
      ).toBe(true);

      const alphaCall = await readerClient.invokeService({
        to: 'server',
        service: 'alpha.ping',
        operation: 'ping',
        payload: '{}',
        timeoutMs: 5_000,
      });
      expect(alphaCall.outcome.status).toBe('response');

      const foreignCall = await readerClient.invokeService({
        to: 'server',
        service: 'foreign.steal',
        operation: 'ping',
        payload: '{}',
        timeoutMs: 5_000,
      });
      expect(foreignCall.outcome).toMatchObject({
        status: 'failure',
        code: 'denied',
        delivery: 'not-dispatched',
      });

      let overlapErr: unknown;
      try {
        await runFleetNamespace([
          'add',
          'alpha.sub.',
          '--config',
          serverConfigPath,
          '--key',
          keyPath,
        ]);
      } catch (error) {
        overlapErr = error;
      }
      expect(overlapErr).toBeInstanceOf(CliExitError);

      // Adding a namespace for a remote --node exits 0 once the local agent and all brokers
      // accept the edition, while explicitly reporting converged: false and notChecked: ['reader'].
      const recorded: unknown[] = [];
      const remoteExitCode = await runFleetNamespace(
        [
          'add',
          'remote.',
          '--node',
          'reader',
          '--config',
          serverConfigPath,
          '--key',
          keyPath,
          '--json',
        ],
        (outcome) => recorded.push(outcome),
      );
      expect(remoteExitCode).toBe(0);
      expect(recorded).toHaveLength(1);
      expect(recorded[0]).toMatchObject({
        state: 'succeeded',
        output: {
          status: 'published',
          node: 'reader',
          prefix: 'remote.',
          converged: false,
          acceptedBy: ['server', 'broker:primary'],
          pending: [],
          notChecked: ['reader'],
        },
      });
      const detail =
        typeof recorded[0] === 'object' &&
        recorded[0] !== null &&
        'output' in recorded[0] &&
        typeof recorded[0].output === 'object' &&
        recorded[0].output !== null &&
        'detail' in recorded[0].output
          ? String(recorded[0].output.detail)
          : '';
      expect(detail).toContain('remote node reader was not checked');
    } finally {
      readerClient.close();
      serverClient.close();
      await Promise.allSettled([
        readerAgent.stop(),
        serverAgent.stop(),
        broker.stop(),
        existingOwner.shutdown(),
        addedOwner.shutdown(),
        foreignOwner.shutdown(),
      ]);
    }
  });

  test('refuses to overwrite when local fleet-access.json diverges from newer signed fleet.copy', async () => {
    const root = mkdtempSync(join(tmpdir(), 'sw-ns-stale-'));
    tempDirs.push(root);
    mkdirSync(join(root, 'fleet'), { recursive: true, mode: 0o700 });
    mkdirSync(join(root, 'run'), { recursive: true, mode: 0o700 });
    const { privateKeyPem, publicKey } = generateSigningKey();
    const keyPath = join(root, 'op.key');
    writeFileSync(keyPath, privateKeyPem, { mode: 0o600 });
    const trust = [{ id: 'op-1', publicKey }];

    const staleLocal: FleetManifest = {
      version: 1,
      members: {
        server: { copy: 'full', zone: 'inner' },
        reader: { copy: 'own', zone: 'inner' },
      },
      access: [],
      topics: {},
      topicNamespaces: {},
      serviceNamespaces: { server: ['existing.'] },
    };
    const newerSigned: FleetManifest = {
      ...staleLocal,
      serviceNamespaces: {
        server: ['existing.', 'monitor.'],
        reader: ['phone.'],
      },
    };
    const copyPath = join(root, 'copy.json');
    const manifestPath = join(root, 'fleet', 'fleet-access.json');
    const configPath = join(root, 'node.json');
    const bundle = buildBundle({
      manifest: newerSigned,
      serial: 50,
      issuedAt: nowIso(),
      keyId: 'op-1',
      privateKeyPem,
    });
    const copyBytesBefore = JSON.stringify(bundle);
    writeFileSync(copyPath, copyBytesBefore);
    writeFileSync(manifestPath, JSON.stringify(staleLocal));
    writeFileSync(
      configPath,
      JSON.stringify({
        nodeId: 'server',
        serves: true,
        agentSocket: join(root, 'run', 'a.sock'),
        fleet: { trust, copy: copyPath, pollMs: 200 },
        brokers: [{ id: 'primary', url: 'http://127.0.0.1:9', token: SERVER_TOKEN }],
      }),
    );

    let caught: unknown;
    try {
      await runFleetNamespace([
        'add',
        'alpha.',
        '--no-wait',
        '--config',
        configPath,
        '--key',
        keyPath,
        '--json',
      ]);
    } catch (error) {
      caught = error;
    }
    expect(caught).toBeInstanceOf(CliExitError);
    expect(caught instanceof Error ? caught.message : '').toMatch(/monitor\.|phone\./);
    // Neither copy nor manifest was modified.
    expect(readFileSync(copyPath, 'utf8')).toBe(copyBytesBefore);
    const opened = openBundle(JSON.parse(readFileSync(copyPath, 'utf8')), trust, {
      requireFull: true,
    });
    expect(opened.ok).toBe(true);
    if (opened.ok) {
      expect(opened.opened.serial).toBe(50);
      expect(opened.opened.manifest?.serviceNamespaces).toEqual({
        server: ['existing.', 'monitor.'],
        reader: ['phone.'],
      });
    }
  });

  test('returns non-zero exit code when agent is unreachable without --no-wait', async () => {
    const root = mkdtempSync(join(tmpdir(), 'sw-ns-down-'));
    tempDirs.push(root);
    mkdirSync(join(root, 'fleet'), { recursive: true, mode: 0o700 });
    mkdirSync(join(root, 'run'), { recursive: true, mode: 0o700 });
    const { privateKeyPem, publicKey } = generateSigningKey();
    const keyPath = join(root, 'op.key');
    writeFileSync(keyPath, privateKeyPem, { mode: 0o600 });
    const trust = [{ id: 'op-1', publicKey }];

    const base: FleetManifest = {
      version: 1,
      members: {
        server: { copy: 'full', zone: 'inner' },
        reader: { copy: 'own', zone: 'inner' },
      },
      access: [],
      topics: {},
      topicNamespaces: {},
      serviceNamespaces: { server: ['existing.'] },
    };
    const copyPath = join(root, 'copy.json');
    const manifestPath = join(root, 'fleet', 'fleet-access.json');
    const configPath = join(root, 'node.json');
    const bundle = buildBundle({
      manifest: base,
      serial: 1,
      issuedAt: nowIso(),
      keyId: 'op-1',
      privateKeyPem,
    });
    writeFileSync(copyPath, JSON.stringify(bundle));
    writeFileSync(manifestPath, JSON.stringify(base));
    writeFileSync(
      configPath,
      JSON.stringify({
        nodeId: 'server',
        serves: true,
        agentSocket: join(root, 'run', 'missing.sock'),
        fleet: { trust, copy: copyPath, pollMs: 200 },
        brokers: [{ id: 'primary', url: 'http://127.0.0.1:9', token: SERVER_TOKEN }],
      }),
    );

    const code = await runFleetNamespace([
      'add',
      'alpha.',
      '--timeout',
      '400',
      '--config',
      configPath,
      '--key',
      keyPath,
      '--json',
    ]);
    expect(code).not.toBe(0);
  });

  test('reports converged: false with non-zero exit when zero brokers are connected or remote --node is not verified', async () => {
    const root = mkdtempSync(join(tmpdir(), 'sw-ns-nobroker-'));
    tempDirs.push(root);
    mkdirSync(join(root, 'fleet'), { recursive: true, mode: 0o700 });
    mkdirSync(join(root, 'run'), { recursive: true, mode: 0o700 });
    mkdirSync(join(root, 'services.d'), { recursive: true, mode: 0o700 });
    const { privateKeyPem, publicKey } = generateSigningKey();
    const keyPath = join(root, 'op.key');
    writeFileSync(keyPath, privateKeyPem, { mode: 0o600 });
    const trust = [{ id: 'op-1', publicKey }];

    const base: FleetManifest = {
      version: 1,
      members: {
        server: { copy: 'full', zone: 'inner' },
        reader: { copy: 'own', zone: 'inner' },
      },
      access: [],
      topics: {},
      topicNamespaces: {},
      serviceNamespaces: { server: ['existing.'] },
    };
    const copyPath = join(root, 'copy.json');
    const manifestPath = join(root, 'fleet', 'fleet-access.json');
    const configPath = join(root, 'node.json');
    const bundle = buildBundle({
      manifest: base,
      serial: 1,
      issuedAt: nowIso(),
      keyId: 'op-1',
      privateKeyPem,
    });
    writeFileSync(copyPath, JSON.stringify(bundle));
    writeFileSync(manifestPath, JSON.stringify(base));
    const opened = openBundle(bundle, trust, { requireFull: true });
    if (!opened.ok) throw new Error('expected valid bundle');
    const serverTables = tablesFor(opened.opened, 'server');
    if (serverTables === null) throw new Error('missing server tables');
    const rawNode = applyNodeTables(
      JSON.parse(
        JSON.stringify({
          nodeId: 'server',
          serves: true,
          agentSocket: join(root, 'run', 'a.sock'),
          fleet: { trust, copy: copyPath, pollMs: 200 },
          brokers: [{ id: 'primary', url: 'http://127.0.0.1:9', token: SERVER_TOKEN }],
          services: { dropInDir: join(root, 'services.d') },
        }),
      ),
      serverTables,
    );
    writeFileSync(configPath, JSON.stringify(rawNode));

    let agent = await startAgent(
      loadNodeConfig(configPath),
      { path: configPath },
      async () => {
        const next = loadNodeConfig(configPath);
        await agent.stop();
        agent = await startAgent(next, { path: configPath });
      },
    );
    try {
      // 1. Local node with zero connected brokers must NOT claim converged: true or exit 0.
      const codeNoBroker = await runFleetNamespace([
        'add',
        'alpha.',
        '--timeout',
        '600',
        '--config',
        configPath,
        '--key',
        keyPath,
        '--json',
      ]);
      expect(codeNoBroker).not.toBe(0);

      // 2. Remote --node reader cannot be verified locally -> must NOT claim converged: true or exit 0.
      const codeRemote = await runFleetNamespace([
        'add',
        'beta.',
        '--node',
        'reader',
        '--timeout',
        '600',
        '--config',
        configPath,
        '--key',
        keyPath,
        '--json',
      ]);
      expect(codeRemote).not.toBe(0);
    } finally {
      await agent.stop();
    }
  });

  test('acquires shared config lock on fleet.copy around read, sign, and write', async () => {
    const root = mkdtempSync(join(tmpdir(), 'sw-ns-lock-'));
    tempDirs.push(root);
    mkdirSync(join(root, 'fleet'), { recursive: true, mode: 0o700 });
    mkdirSync(join(root, 'run'), { recursive: true, mode: 0o700 });
    const { privateKeyPem, publicKey } = generateSigningKey();
    const keyPath = join(root, 'op.key');
    writeFileSync(keyPath, privateKeyPem, { mode: 0o600 });
    const trust = [{ id: 'op-1', publicKey }];

    const base: FleetManifest = {
      version: 1,
      members: { server: { copy: 'full', zone: 'inner' } },
      access: [],
      topics: {},
      topicNamespaces: {},
      serviceNamespaces: { server: ['existing.'] },
    };
    const copyPath = join(root, 'copy.json');
    const manifestPath = join(root, 'fleet', 'fleet-access.json');
    const configPath = join(root, 'node.json');
    const bundle = buildBundle({
      manifest: base,
      serial: 1,
      issuedAt: nowIso(),
      keyId: 'op-1',
      privateKeyPem,
    });
    writeFileSync(copyPath, JSON.stringify(bundle));
    writeFileSync(manifestPath, JSON.stringify(base));
    writeFileSync(
      configPath,
      JSON.stringify({
        nodeId: 'server',
        serves: true,
        agentSocket: join(root, 'run', 'a.sock'),
        fleet: { trust, copy: copyPath, pollMs: 200 },
        brokers: [{ id: 'primary', url: 'http://127.0.0.1:9', token: SERVER_TOKEN }],
      }),
    );

    let caught: unknown;
    await withConfigLock(copyPath, async () => {
      try {
        await runFleetNamespace([
          'add',
          'alpha.',
          '--no-wait',
          '--config',
          configPath,
          '--key',
          keyPath,
          '--json',
        ]);
      } catch (error) {
        caught = error;
      }
    });
    expect(caught).toBeInstanceOf(CliExitError);
    expect(caught instanceof Error ? caught.message : '').toMatch(/lock|busy/i);
  });
});
