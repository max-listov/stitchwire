import { afterAll, describe, expect, test } from 'bun:test';
import {
  mkdirSync,
  mkdtempSync,
  readFileSync,
  renameSync,
  rmSync,
  writeFileSync,
} from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { withExclusiveLock } from 'stitchkit/files';
import { z } from 'zod';
import { FleetManifestSchema } from '../packages/contracts/src/fleet/manifest.ts';
import { FleetKeeper } from '../packages/runtime/src/broker/fleet-keeper.ts';
import { startBroker } from '../packages/runtime/src/broker/runtime.ts';
import { startReloaded } from '../packages/runtime/src/cli/reloaded.ts';
import { BrokerConfigSchema } from '../packages/runtime/src/config/broker.ts';
import { configIdentity } from '../packages/runtime/src/config/identity.ts';
import {
  parseBrokerConfigBytes,
  parseNodeConfigBytes,
  sha256,
} from '../packages/runtime/src/config/io.ts';
import { NodeConfigSchema } from '../packages/runtime/src/config/node.ts';
import { reloadRetryDelayMs } from '../packages/runtime/src/fleet/reconcile.ts';
import { FleetFollower } from '../packages/runtime/src/node/fleet-follower.ts';
import { createAgent } from '../packages/runtime/src/node/multi-home-agent.ts';
import { fleetSigner } from './signed-fleet.ts';
import { freePort, until, waitConnected } from './support.ts';

const root = mkdtempSync(join(tmpdir(), 'wire-reconcile-recovery-'));
const key = fleetSigner('reconcile-recovery');

afterAll(() => {
  rmSync(root, { recursive: true, force: true });
});

function writeAtomic(path: string, value: unknown): void {
  const tmp = `${path}.tmp.${Math.random().toString(36).slice(2)}`;
  const text = typeof value === 'string' ? value : `${JSON.stringify(value, null, 2)}\n`;
  writeFileSync(tmp, text, { mode: 0o600 });
  renameSync(tmp, path);
}

const RecordSchema = z.record(z.string(), z.unknown());

function readJsonRecord(path: string): Record<string, unknown> {
  return RecordSchema.parse(JSON.parse(readFileSync(path, 'utf8')));
}

function makeManifest(commands: string[], namespaces: string[] = ['demo.']) {
  return FleetManifestSchema.parse({
    version: 1,
    members: {
      holder: { copy: 'full', zone: 'inner' },
      client: { copy: 'own', zone: 'inner' },
    },
    access: [{ from: 'holder', to: 'client', commands }],
    serviceNamespaces: { client: namespaces },
  });
}

describe('event-driven fleet reconciliation recovery without polling', () => {
  test('edition arriving while the config lock is busy retries with backoff and applies once the lock clears', async () => {
    const dir = join(root, 'busy-lock');
    mkdirSync(dir, { recursive: true, mode: 0o700 });
    const port = freePort();
    const bp = join(dir, 'broker.json');
    const hp = join(dir, 'holder.json');
    const cp = join(dir, 'client.json');
    const holderCopy = join(dir, 'holder-b.json');
    writeAtomic(bp, {
      host: '127.0.0.1',
      port,
      nodes: [
        { id: 'holder', tokenSha256s: [sha256('h'.repeat(40))] },
        { id: 'client', tokenSha256s: [sha256('c'.repeat(40))] },
      ],
      auditPath: join(dir, 'audit.jsonl'),
      fleet: { trust: key.trust, copy: join(dir, 'broker-b.json') },
    });
    writeAtomic(hp, {
      nodeId: 'holder',
      agentSocket: join(dir, 'holder.sock'),
      brokers: [
        { id: 'primary', url: `http://127.0.0.1:${port}`, token: 'h'.repeat(40) },
      ],
      fleet: { trust: key.trust, copy: holderCopy },
    });
    writeAtomic(cp, {
      nodeId: 'client',
      agentSocket: join(dir, 'client.sock'),
      brokers: [
        { id: 'primary', url: `http://127.0.0.1:${port}`, token: 'c'.repeat(40) },
      ],
      fleet: { trust: key.trust, copy: join(dir, 'client-b.json') },
    });

    const broker = await startReloaded({
      what: 'broker',
      path: bp,
      load: parseBrokerConfigBytes,
      start: (c, reload, { sha256: digest }) =>
        startBroker(c, { configPath: bp, reload, configSha256: digest }),
      update: (h, c, { sha256: digest }) => h.update(c, { configSha256: digest }),
    });
    let holderAgent: ReturnType<typeof createAgent> | undefined;
    const holder = await startReloaded({
      what: 'agent',
      path: hp,
      load: parseNodeConfigBytes,
      start: (c, reload, origin) => {
        const a = createAgent(c, origin, undefined, undefined, reload);
        holderAgent = a;
        return a;
      },
      update: (h, c, origin) => h.update(c, origin),
    });
    try {
      expect(await until(() => holderAgent !== undefined, 5_000)).toBe(true);
      if (holderAgent !== undefined) await waitConnected(holderAgent);

      writeAtomic(holderCopy, key.edition(makeManifest(['echo']), 1));
      expect(await until(() => readFileSync(bp, 'utf8').includes('"echo"'), 8_000)).toBe(
        true,
      );
      await Bun.sleep(400);

      // Hold the real config lock for 3 s while edition 2 arrives; the first apply fails busy,
      // and the single drifted retry timer must apply edition 2 once the lock is released.
      await withExclusiveLock(`${configIdentity(bp)}.lock`, async () => {
        writeAtomic(holderCopy, key.edition(makeManifest(['echo', 'later']), 2));
        await Bun.sleep(3_000);
      });

      expect(await until(() => readFileSync(bp, 'utf8').includes('"later"'), 8_000)).toBe(
        true,
      );
    } finally {
      await holder.shutdown();
      await broker.shutdown();
    }
  });

  test('reloadRetryDelayMs returns the exact wait until the oldest self-reload slot expires', () => {
    const keyName = `exact-window-${crypto.randomUUID()}`;
    expect(reloadRetryDelayMs(keyName, 10_000)).toBeNull();
    expect(reloadRetryDelayMs(keyName, 15_000)).toBeNull();
    expect(reloadRetryDelayMs(keyName, 20_000)).toBeNull();
    // 4th reload at t=25_000 must wait until oldest (10_000) + 60_000 = 70_000 -> 45_000 ms.
    expect(reloadRetryDelayMs(keyName, 25_000)).toBe(45_000);
    // At t=70_000 the oldest slot has expired, so a reload is allowed immediately.
    expect(reloadRetryDelayMs(keyName, 70_000)).toBeNull();
  });

  test('hand-edited rights in broker.json and node.json are repaired automatically from the kept edition', async () => {
    const dir = join(root, 'hand-drift');
    mkdirSync(dir, { recursive: true, mode: 0o700 });
    const port = freePort();
    const bp = join(dir, 'broker.json');
    const hp = join(dir, 'holder.json');
    const cp = join(dir, 'client.json');
    const holderCopy = join(dir, 'holder-b.json');
    writeAtomic(bp, {
      host: '127.0.0.1',
      port,
      nodes: [
        { id: 'holder', tokenSha256s: [sha256('h'.repeat(40))] },
        { id: 'client', tokenSha256s: [sha256('c'.repeat(40))] },
      ],
      auditPath: join(dir, 'audit.jsonl'),
      fleet: { trust: key.trust, copy: join(dir, 'broker-b.json') },
    });
    writeAtomic(hp, {
      nodeId: 'holder',
      agentSocket: join(dir, 'holder.sock'),
      brokers: [
        { id: 'primary', url: `http://127.0.0.1:${port}`, token: 'h'.repeat(40) },
      ],
      fleet: { trust: key.trust, copy: holderCopy },
    });
    writeAtomic(cp, {
      nodeId: 'client',
      agentSocket: join(dir, 'client.sock'),
      brokers: [
        { id: 'primary', url: `http://127.0.0.1:${port}`, token: 'c'.repeat(40) },
      ],
      fleet: { trust: key.trust, copy: join(dir, 'client-b.json') },
    });

    const broker = await startReloaded({
      what: 'broker',
      path: bp,
      load: parseBrokerConfigBytes,
      start: (c, reload, { sha256: digest }) =>
        startBroker(c, { configPath: bp, reload, configSha256: digest }),
      update: (h, c, { sha256: digest }) => h.update(c, { configSha256: digest }),
    });
    let holderAgent: ReturnType<typeof createAgent> | undefined;
    let clientAgent: ReturnType<typeof createAgent> | undefined;
    const holder = await startReloaded({
      what: 'agent',
      path: hp,
      load: parseNodeConfigBytes,
      start: (c, reload, origin) => {
        const a = createAgent(c, origin, undefined, undefined, reload);
        holderAgent = a;
        return a;
      },
      update: (h, c, origin) => h.update(c, origin),
    });
    const client = await startReloaded({
      what: 'agent',
      path: cp,
      load: parseNodeConfigBytes,
      start: (c, reload, origin) => {
        const a = createAgent(c, origin, undefined, undefined, reload);
        clientAgent = a;
        return a;
      },
      update: (h, c, origin) => h.update(c, origin),
    });
    try {
      expect(
        await until(() => holderAgent !== undefined && clientAgent !== undefined, 5_000),
      ).toBe(true);
      if (holderAgent && clientAgent) await waitConnected(holderAgent, clientAgent);

      writeAtomic(holderCopy, key.edition(makeManifest(['echo'], ['demo.']), 1));
      expect(
        await until(
          () =>
            readFileSync(bp, 'utf8').includes('"echo"') &&
            readFileSync(cp, 'utf8').includes('"demo."'),
          8_000,
        ),
      ).toBe(true);
      await Bun.sleep(400);

      // 1. Wipe broker commandGrants by hand twice: repaired automatically both times.
      const savedGrants = JSON.stringify(readJsonRecord(bp).commandGrants);
      for (let round = 0; round < 2; round += 1) {
        const current = readJsonRecord(bp);
        writeAtomic(bp, { ...current, commandGrants: [] });
        expect(
          await until(
            () => JSON.stringify(readJsonRecord(bp).commandGrants) === savedGrants,
            5_000,
          ),
        ).toBe(true);
        await Bun.sleep(250);
      }

      // 2. Wipe agent services.namespaces in node.json by hand: repaired automatically.
      const currentNode = readJsonRecord(cp);
      const servicesField = RecordSchema.parse(currentNode.services ?? {});
      writeAtomic(cp, {
        ...currentNode,
        services: { ...servicesField, namespaces: [] },
      });
      expect(await until(() => readFileSync(cp, 'utf8').includes('"demo."'), 5_000)).toBe(
        true,
      );
    } finally {
      await client.shutdown();
      await holder.shutdown();
      await broker.shutdown();
    }
  });

  test('an edition arriving while a declined reload is in flight is read immediately once the reload settles', async () => {
    const dir = join(root, 'declined-reload');
    mkdirSync(dir, { recursive: true, mode: 0o700 });
    const brokerCopy = join(dir, 'broker-b.json');
    const brokerPath = join(dir, 'broker.json');
    const nodeCopy = join(dir, 'node-b.json');
    const nodePath = join(dir, 'node.json');

    const baseBroker = BrokerConfigSchema.parse({
      nodes: [
        { id: 'holder', tokenSha256s: [sha256('h'.repeat(40))] },
        { id: 'client', tokenSha256s: [sha256('c'.repeat(40))] },
      ],
      fleet: { copy: brokerCopy, trust: key.trust, pollMs: 200 },
    });
    writeAtomic(brokerPath, baseBroker);

    const baseNode = NodeConfigSchema.parse({
      nodeId: 'client',
      brokers: [{ id: 'primary', url: 'http://127.0.0.1:1', token: 'c'.repeat(40) }],
      fleet: { copy: nodeCopy, trust: key.trust, pollMs: 200 },
    });
    writeAtomic(nodePath, baseNode);

    let brokerReleaseReload: (() => void) | undefined;
    let brokerReloadCalls = 0;
    const keeper = new FleetKeeper(
      baseBroker.fleet,
      baseBroker,
      brokerPath,
      async () => {
        brokerReloadCalls += 1;
        if (brokerReloadCalls === 1) {
          // Simulate a declined reload that leaves the process running with old tables.
          await new Promise<void>((resolve) => {
            brokerReleaseReload = resolve;
          });
        } else {
          // Second reload succeeds in-place, loading the exact config written to disk.
          keeper.updateRunning(
            parseBrokerConfigBytes(readFileSync(brokerPath), brokerPath),
          );
        }
      },
      () => {},
      () => {},
    );

    let nodeReleaseReload: (() => void) | undefined;
    let nodeReloadCalls = 0;
    const follower = new FleetFollower(
      'client',
      baseNode.fleet,
      baseNode,
      nodePath,
      async () => {
        nodeReloadCalls += 1;
        if (nodeReloadCalls === 1) {
          await new Promise<void>((resolve) => {
            nodeReleaseReload = resolve;
          });
        } else {
          follower.updateRunning(parseNodeConfigBytes(readFileSync(nodePath), nodePath));
        }
      },
    );

    try {
      keeper.start();
      follower.start();

      // Write edition 1: both enter `reloading === true` and pause inside declined reload #1.
      writeAtomic(brokerCopy, key.edition(makeManifest(['echo'], ['demo.']), 1));
      writeAtomic(nodeCopy, key.edition(makeManifest(['echo'], ['demo.']), 1));
      expect(
        await until(
          () => brokerReleaseReload !== undefined && nodeReleaseReload !== undefined,
          5_000,
        ),
      ).toBe(true);

      // Edition 2 lands on disk WHILE reload #1 is still in flight (`reloading === true`).
      writeAtomic(
        brokerCopy,
        key.edition(makeManifest(['echo', 'v2'], ['demo.', 'extra.']), 2),
      );
      writeAtomic(
        nodeCopy,
        key.edition(makeManifest(['echo', 'v2'], ['demo.', 'extra.']), 2),
      );
      // Give watchFile time to fire `poll()` into the `reloading === true` branch.
      await Bun.sleep(250);
      expect(keeper.health().serial).toBe(1);
      expect(follower.currentSerial()).toBe(1);

      // Release the declined reloads: both must immediately pick up edition 2 and align.
      brokerReleaseReload?.();
      nodeReleaseReload?.();

      expect(
        await until(
          () =>
            keeper.health().serial === 2 &&
            keeper.health().config === 'aligned' &&
            follower.currentSerial() === 2 &&
            follower.snapshot().config === 'aligned',
          5_000,
        ),
      ).toBe(true);
    } finally {
      keeper.stop();
      follower.stop();
    }
  });
});
