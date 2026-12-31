import { afterAll, describe, expect, spyOn, test } from 'bun:test';
import {
  mkdirSync,
  mkdtempSync,
  renameSync,
  rmSync,
  symlinkSync,
  writeFileSync,
} from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { watching } from 'stitchkit/files';
import { FleetManifestSchema } from '../packages/contracts/src/fleet/manifest.ts';
import { startBroker } from '../packages/runtime/src/broker/runtime.ts';
import { startReloaded } from '../packages/runtime/src/cli/reloaded.ts';
import {
  parseBrokerConfigBytes,
  parseNodeConfigBytes,
  sha256,
} from '../packages/runtime/src/config/io.ts';
import { NodeConfigSchema } from '../packages/runtime/src/config/node.ts';
import { watchDirectory } from '../packages/runtime/src/config/watch-directory.ts';
import { applyNodeTables, nodeTables } from '../packages/runtime/src/fleet/projection.ts';
import { FleetFollower } from '../packages/runtime/src/node/fleet-follower.ts';
import { createAgent } from '../packages/runtime/src/node/multi-home-agent.ts';
import { ServiceDeclarer } from '../packages/runtime/src/node/service-declarations.ts';
import { TopicDeclarer } from '../packages/runtime/src/node/topic-declarations.ts';
import { fleetSigner } from './signed-fleet.ts';
import { freePort, until, waitConnected } from './support.ts';

const root = mkdtempSync(join(tmpdir(), 'wire-event-watch-'));
const key = fleetSigner('event-watch-fixture');

afterAll(() => {
  rmSync(root, { recursive: true, force: true });
});

function writeAtomic(path: string, content: string): void {
  const tmp = `${path}.tmp.${Math.random().toString(36).slice(2)}`;
  writeFileSync(tmp, content, { mode: 0o600 });
  renameSync(tmp, path);
}

function makeServiceJson(dir: string, rev: number): string {
  const descPath = join(dir, 'svc.desc.json');
  writeFileSync(
    descPath,
    JSON.stringify({
      service: 'demo.svc',
      revision: `r${rev}`,
      maxInflight: 4,
      operations: [
        {
          id: 'ping',
          path: '/ping',
          effect: 'read',
          limits: { requestBytes: 1024, responseBytes: 1024, timeoutMs: 2000 },
          response: { kind: 'unary' },
        },
      ],
    }),
    { mode: 0o600 },
  );
  return JSON.stringify({
    binding: {
      service: 'demo.svc',
      descriptorPath: descPath,
      socketPath: join(dir, 'svc.sock'),
      endpointPath: '/invoke',
      maxInflight: 4,
      limits: { requestBytes: 1024, responseBytes: 1024, timeoutMs: 2000 },
    },
    callers: [{ caller: `caller-${rev}`, scope: { kind: 'service-read' } }],
  });
}

function makeTopicJson(rev: number): string {
  return JSON.stringify({
    topics: {
      [`demo.t${rev}`]: { delivery: 'ordered' },
    },
  });
}

const manifest = FleetManifestSchema.parse({
  version: 1,
  members: {
    alpha: { copy: 'full', zone: 'inner' },
    beta: { copy: 'full', zone: 'inner' },
  },
  access: [{ from: 'alpha', to: 'beta', services: { 'demo.svc': ['service-read'] } }],
  serviceNamespaces: { alpha: ['demo.'], beta: ['demo.'] },
});

describe('event-driven watching, symlink directories, idle timer hygiene, and reconnect/restart recovery', () => {
  test('missed filesystem events are caught once on lane reconnect (fails without reconnect re-read) and never polled in idle', async () => {
    const dir = join(root, 'missed-reconnect');
    const svcDir = join(dir, 'services.d');
    const topDir = join(dir, 'events.d');
    mkdirSync(svcDir, { recursive: true, mode: 0o700 });
    mkdirSync(topDir, { recursive: true, mode: 0o700 });
    const svcFile = join(svcDir, 'svc.json');
    const topFile = join(topDir, 'top.json');
    const copyPath = join(dir, 'copy.json');
    const srcPath = join(dir, 'src.json');
    writeFileSync(svcFile, makeServiceJson(dir, 1), { mode: 0o600 });
    writeFileSync(topFile, makeTopicJson(1), { mode: 0o600 });
    const ed1 = JSON.stringify(key.edition(manifest, 1, '2026-01-01T00:00:00.000Z'));
    writeFileSync(copyPath, ed1, { mode: 0o600 });
    writeFileSync(srcPath, ed1, { mode: 0o600 });

    // Suppress all OS watch notifications to prove both: (a) zero idle polling catches the write,
    // and (b) lane reconnect re-reads disk once and announces the missed change without duplicates.
    const silentWatch = spyOn(watching, 'open').mockImplementation(() => ({
      close() {},
      on() {
        return this;
      },
    }));
    const silentMissed = spyOn(watching, 'onMissed').mockImplementation(() => () => {});

    const nodeCfg = NodeConfigSchema.parse(
      applyNodeTables(
        {
          nodeId: 'beta',
          brokers: [{ id: 'primary', url: 'http://127.0.0.1:1', token: 't'.repeat(40) }],
          fleet: { copy: copyPath, sources: [srcPath], trust: key.trust, pollMs: 200 },
        },
        nodeTables(manifest, 'beta'),
      ),
    );
    const nodePath = join(dir, 'node.json');
    writeFileSync(nodePath, JSON.stringify(nodeCfg), { mode: 0o600 });

    const servedCallers: string[][] = [];
    const declaredServices: string[][] = [];
    const declaredTopics: string[][] = [];
    const syncedSerials: Array<number | null> = [];
    let connected = true;

    const services = new ServiceDeclarer(
      'beta',
      { bindings: [], grants: [], namespaces: ['demo.'], descriptors: [] },
      (policy) => servedCallers.push(policy.grants.map((g) => g.caller)),
      50,
      svcDir,
    );
    services.attach('primary', {
      get connected() {
        return connected;
      },
      declareServices: async (req) => {
        declaredServices.push(req.grants.map((g) => g.caller));
        return { accepted: req.grants.length, refused: [] };
      },
    });

    const topics = new TopicDeclarer(
      'beta',
      { descriptors: [], namespaces: { publish: ['demo.'] } },
      50,
      topDir,
    );
    topics.attach('primary', {
      get connected() {
        return connected;
      },
      declareTopics: async (req) => {
        declaredTopics.push(Object.keys(req.topics));
        return { accepted: Object.keys(req.topics), refused: [] };
      },
    });

    const follower = new FleetFollower(
      'beta',
      nodeCfg.fleet,
      nodeCfg,
      nodePath,
      undefined,
    );
    follower.attach('primary', {
      get connected() {
        return connected;
      },
      syncFleet: async (serial) => {
        syncedSerials.push(serial);
        return { serial, bundle: null };
      },
      publishFleet: async () => ({
        accepted: true,
        serial: follower.currentSerial(),
        detail: 'ok',
      }),
    });

    try {
      services.start();
      topics.start();
      follower.start();
      follower.laneChanged('primary');

      expect(await until(() => declaredServices.length === 1, 3_000)).toBe(true);
      expect(await until(() => declaredTopics.length === 1, 3_000)).toBe(true);
      expect(await until(() => syncedSerials.length === 1, 3_000)).toBe(true);
      expect(declaredServices.at(-1)).toEqual(['caller-1']);
      expect(declaredTopics.at(-1)).toEqual(['demo.t1']);
      expect(follower.currentSerial()).toBe(1);

      // Let the one-shot 250 ms startup catch-up look of watchFile/watchDirectory finish so zero
      // timers remain before mutating disk with suppressed watch notifications.
      await Bun.sleep(350);

      // Disconnect lane and mutate all three files while fs.watch events are dropped.
      connected = false;
      services.laneChanged('primary');
      topics.laneChanged('primary');
      follower.laneChanged('primary');

      writeAtomic(svcFile, makeServiceJson(dir, 2));
      writeAtomic(topFile, makeTopicJson(2));
      writeAtomic(
        srcPath,
        JSON.stringify(key.edition(manifest, 2, '2026-01-01T00:00:00.000Z')),
      );

      // Wait far past the old 50 ms pollMs: zero idle polling means nothing changed yet.
      await Bun.sleep(300);
      expect(servedCallers.at(-1)).toEqual(['caller-1']);
      expect(declaredTopics).toHaveLength(1);
      expect(follower.currentSerial()).toBe(1);

      // Reconnect lane: each subsystem re-reads disk ONCE and announces the missed edition ONCE.
      connected = true;
      services.laneChanged('primary');
      topics.laneChanged('primary');
      follower.laneChanged('primary');

      expect(await until(() => declaredServices.at(-1)?.[0] === 'caller-2', 3_000)).toBe(
        true,
      );
      expect(await until(() => declaredTopics.at(-1)?.[0] === 'demo.t2', 3_000)).toBe(
        true,
      );
      expect(await until(() => follower.currentSerial() === 2, 3_000)).toBe(true);

      // Verify zero duplicate announcements after reconnect settles.
      await Bun.sleep(200);
      expect(declaredServices.filter((c) => c[0] === 'caller-2')).toHaveLength(1);
      expect(declaredTopics.filter((t) => t[0] === 'demo.t2')).toHaveLength(1);
      expect(syncedSerials.at(-1)).toBe(2);
    } finally {
      services.stop();
      topics.stop();
      follower.stop();
      silentWatch.mockRestore();
      silentMissed.mockRestore();
    }
  });

  test('watchDirectory tracks symlinked directories, in-place edits, atomic target swaps, and broken-to-live symlink targets', async () => {
    const dir = join(root, 'symlink-dir');
    const targetA = join(dir, 'target-a');
    const targetB = join(dir, 'target-b');
    const targetC = join(dir, 'target-c');
    const linkDir = join(dir, 'services.d');
    mkdirSync(targetA, { recursive: true, mode: 0o700 });
    mkdirSync(targetB, { recursive: true, mode: 0o700 });
    symlinkSync(targetA, linkDir);

    let events = 0;
    const stop = watchDirectory(linkDir, () => {
      events += 1;
    });
    try {
      // Wait for initial 250 ms startup late-look to settle.
      await Bun.sleep(350);

      // 1. Atomic file creation inside symlinked directory.
      events = 0;
      writeAtomic(join(targetA, 'one.json'), '{"v":1}');
      expect(await until(() => events > 0, 3_000)).toBe(true);

      // 2. In-place edit inside symlinked directory.
      await Bun.sleep(100);
      events = 0;
      writeFileSync(join(targetA, 'one.json'), '{"v":2}');
      expect(await until(() => events > 0, 3_000)).toBe(true);

      // 3. Atomic replacement of the symlink target (`targetA` -> `targetB`).
      await Bun.sleep(100);
      events = 0;
      const tmpLink = join(dir, 'services.d.next');
      symlinkSync(targetB, tmpLink);
      renameSync(tmpLink, linkDir);
      expect(await until(() => events > 0, 3_000)).toBe(true);

      // Let new target's 250 ms late-look settle, then verify events flow from `targetB`, not `targetA`.
      await Bun.sleep(350);
      events = 0;
      writeAtomic(join(targetB, 'two.json'), '{"v":3}');
      expect(await until(() => events > 0, 3_000)).toBe(true);

      await Bun.sleep(100);
      events = 0;
      writeFileSync(join(targetA, 'stale.json'), '{"v":99}');
      await Bun.sleep(250);
      expect(events).toBe(0);

      // 4. Symlink repointed to a not-yet-existing directory `targetC`, which is later created.
      const tmpBroken = join(dir, 'services.d.broken');
      symlinkSync(targetC, tmpBroken);
      renameSync(tmpBroken, linkDir);
      await Bun.sleep(350);
      events = 0;
      mkdirSync(targetC, { recursive: true, mode: 0o700 });
      writeAtomic(join(targetC, 'born.json'), '{"v":4}');
      expect(await until(() => events > 0, 3_000)).toBe(true);
    } finally {
      stop();
    }
  });

  test('idle broker + agent process with file watching and fleet bundle arms zero process-wide setInterval wakeups', async () => {
    const dir = join(root, 'idle-zero-intervals');
    mkdirSync(dir, { recursive: true, mode: 0o700 });
    const port = freePort();
    const bp = join(dir, 'broker.json');
    const np = join(dir, 'node.json');
    const brokerCopy = join(dir, 'broker-bundle.json');
    const nodeCopy = join(dir, 'node-bundle.json');
    const svcDir = join(dir, 'services.d');
    const topDir = join(dir, 'events.d');
    mkdirSync(svcDir, { recursive: true, mode: 0o700 });
    mkdirSync(topDir, { recursive: true, mode: 0o700 });

    const ed1 = key.edition(manifest, 1, '2026-01-01T00:00:00.000Z');
    writeAtomic(brokerCopy, JSON.stringify(ed1));
    writeAtomic(nodeCopy, JSON.stringify(ed1));
    writeAtomic(
      bp,
      JSON.stringify({
        host: '127.0.0.1',
        port,
        nodes: [
          { id: 'alpha', tokenSha256s: [sha256('a'.repeat(40))] },
          { id: 'beta', tokenSha256s: [sha256('b'.repeat(40))] },
        ],
        auditPath: join(dir, 'audit.jsonl'),
        fleet: { trust: key.trust, copy: brokerCopy },
      }),
    );
    writeAtomic(
      np,
      JSON.stringify({
        nodeId: 'beta',
        agentSocket: join(dir, 'beta.sock'),
        brokers: [
          { id: 'primary', url: `http://127.0.0.1:${port}`, token: 'b'.repeat(40) },
        ],
        services: { bindings: [], grants: [], dropInDir: svcDir },
        events: { dropInDir: topDir },
        fleet: { trust: key.trust, copy: nodeCopy },
      }),
    );

    const fired: string[] = [];
    let recording = false;
    const realSetInterval = globalThis.setInterval;
    const wrappedSetInterval = (
      fn: (...args: unknown[]) => void,
      ms?: number,
      ...rest: unknown[]
    ) => {
      const stack = (new Error().stack ?? '')
        .split('\n')
        .slice(2, 5)
        .map((line) => line.trim())
        .join(' < ');
      return realSetInterval(
        (...args: unknown[]) => {
          if (recording) fired.push(`${ms ?? 0}ms ${stack}`);
          fn(...args);
        },
        ms,
        ...rest,
      );
    };
    Reflect.set(globalThis, 'setInterval', wrappedSetInterval);

    let brokerReloader: Awaited<ReturnType<typeof startReloaded>> | undefined;
    let agentReloader: Awaited<ReturnType<typeof startReloaded>> | undefined;
    let liveAgent: ReturnType<typeof createAgent> | undefined;
    try {
      brokerReloader = await startReloaded({
        what: 'broker',
        path: bp,
        load: parseBrokerConfigBytes,
        start: (c, reload, { sha256: digest }) =>
          startBroker(c, { configPath: bp, reload, configSha256: digest }),
        update: (h, c, { sha256: digest }) => h.update(c, { configSha256: digest }),
      });
      agentReloader = await startReloaded({
        what: 'agent',
        path: np,
        load: parseNodeConfigBytes,
        start: (c, reload, origin) => {
          const a = createAgent(c, origin, undefined, undefined, reload);
          liveAgent = a;
          return a;
        },
        update: (h, c, origin) => h.update(c, origin),
      });
      expect(await until(() => liveAgent !== undefined, 5_000)).toBe(true);
      if (liveAgent !== undefined) await waitConnected(liveAgent);
      // Let initial bundle reconciliation and one-shot startup late-looks finish completely.
      await Bun.sleep(1_200);

      fired.length = 0;
      recording = true;
      await Bun.sleep(2_500);
      recording = false;

      // Every periodic timer (including `onWake`'s 1 s monitor) must stay unarmed in default idle.
      expect(fired).toEqual([]);
    } finally {
      recording = false;
      await agentReloader?.shutdown();
      await brokerReloader?.shutdown();
      globalThis.setInterval = realSetInterval;
    }
  });

  test('service restart catches changes written while stopped without duplicating them', async () => {
    const dir = join(root, 'restart-recovery');
    const svcDir = join(dir, 'services.d');
    mkdirSync(svcDir, { recursive: true, mode: 0o700 });
    const svcFile = join(svcDir, 'svc.json');
    writeFileSync(svcFile, makeServiceJson(dir, 1), { mode: 0o600 });

    const seen1: string[][] = [];
    const first = new ServiceDeclarer(
      'beta',
      { bindings: [], grants: [], namespaces: ['demo.'], descriptors: [] },
      (policy) => seen1.push(policy.grants.map((g) => g.caller)),
      60_000,
      svcDir,
    );
    first.start();
    expect(await until(() => seen1.at(-1)?.[0] === 'caller-1', 3_000)).toBe(true);
    first.stop();

    // Change occurs while the service is down.
    writeAtomic(svcFile, makeServiceJson(dir, 2));

    const seen2: string[][] = [];
    const second = new ServiceDeclarer(
      'beta',
      { bindings: [], grants: [], namespaces: ['demo.'], descriptors: [] },
      (policy) => seen2.push(policy.grants.map((g) => g.caller)),
      60_000,
      svcDir,
    );
    try {
      second.start();
      expect(await until(() => seen2.at(-1)?.[0] === 'caller-2', 3_000)).toBe(true);
      await Bun.sleep(200);
      expect(seen2).toEqual([['caller-2']]);
    } finally {
      second.stop();
    }
  });
});
