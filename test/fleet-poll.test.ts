import { afterAll, expect, test } from 'bun:test';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { z } from 'zod';
import { FleetManifestSchema } from '../packages/contracts/src/fleet/manifest.ts';
import { FleetKeeper } from '../packages/runtime/src/broker/fleet-keeper.ts';
import { BrokerConfigSchema } from '../packages/runtime/src/config/broker.ts';
import { sha256 } from '../packages/runtime/src/config/io.ts';
import { NodeConfigSchema } from '../packages/runtime/src/config/node.ts';
import {
  applyBrokerTables,
  applyNodeTables,
  nodeTables,
} from '../packages/runtime/src/fleet/projection.ts';
import {
  type EditionSource,
  FleetConfigReconciler,
} from '../packages/runtime/src/fleet/reconcile.ts';
import { FleetFollower } from '../packages/runtime/src/node/fleet-follower.ts';
import { fleetSigner } from './signed-fleet.ts';

const root = mkdtempSync(join(tmpdir(), 'wire-fleet-poll-'));
const key = fleetSigner('poll-fixture');

afterAll(() => {
  rmSync(root, { recursive: true, force: true });
});

test('FleetFollower.poll() and FleetKeeper.poll() reconcile on the first pass, re-reconcile on every call, and respect stop()', async () => {
  const manifest = FleetManifestSchema.parse({
    version: 1,
    members: {
      alpha: { copy: 'full', zone: 'inner' },
      beta: { copy: 'full', zone: 'inner' },
    },
    access: [
      { from: 'alpha', to: 'beta', services: { 'example.metrics': ['service-read'] } },
    ],
    serviceNamespaces: { alpha: ['example.'], beta: ['example.'] },
  });
  const bundlePath = join(root, 'bundle.json');
  writeFileSync(
    bundlePath,
    JSON.stringify(key.edition(manifest, 1, '2026-01-01T00:00:00.000Z')),
    {
      mode: 0o600,
    },
  );
  const fleet = { copy: bundlePath, trust: key.trust };

  const nodeBase = {
    nodeId: 'beta',
    brokers: [{ id: 'primary', url: 'http://127.0.0.1:1', token: 't'.repeat(40) }],
    fleet,
  };
  const alignedNode = NodeConfigSchema.parse(
    applyNodeTables(nodeBase, nodeTables(manifest, 'beta')),
  );
  const nodePath = join(root, 'node.json');
  writeFileSync(nodePath, JSON.stringify(alignedNode), { mode: 0o600 });

  const brokerBase = {
    nodes: [
      { id: 'alpha', tokenSha256s: [sha256('a'.repeat(40))] },
      { id: 'beta', tokenSha256s: [sha256('b'.repeat(40))] },
    ],
    fleet,
  };
  const alignedBroker = BrokerConfigSchema.parse(applyBrokerTables(brokerBase, manifest));
  const brokerPath = join(root, 'broker.json');
  writeFileSync(brokerPath, JSON.stringify(alignedBroker), { mode: 0o600 });

  const follower = new FleetFollower(
    'beta',
    alignedNode.fleet,
    alignedNode,
    nodePath,
    undefined,
  );
  const keeper = new FleetKeeper(
    alignedBroker.fleet,
    alignedBroker,
    brokerPath,
    undefined,
    () => {},
    () => {},
  );
  try {
    // First poll adopts the bundle (starting reconciliation) and joins that pass before resolving.
    await follower.poll();
    expect(follower.snapshot().config).toBe('aligned');
    expect(follower.snapshot().checkedAt).not.toBeNull();

    // Negative control: the immediately following poll must actually inspect disk rather than returning early.
    writeFileSync(nodePath, '{ broken', { mode: 0o600 });
    await follower.poll();
    expect(follower.snapshot().config).toBe('drifted');

    // Recovery control: a hand-edited config on disk is rewritten back to the kept edition on the next poll.
    writeFileSync(nodePath, JSON.stringify(NodeConfigSchema.parse(nodeBase)), {
      mode: 0o600,
    });
    await follower.poll();
    expect(follower.snapshot().config).toBe('aligned');
    expect(JSON.parse(readFileSync(nodePath, 'utf8')).services.namespaces).toEqual([
      'example.',
    ]);

    // Stopped follower refuses further polls and leaves on-disk drift untouched.
    follower.stop();
    writeFileSync(nodePath, '{ broken', { mode: 0o600 });
    await follower.poll();
    expect(follower.snapshot().config).toBe('aligned');

    // Same contract for FleetKeeper.
    await keeper.poll();
    expect(keeper.health().config).toBe('aligned');
    expect(keeper.health().checkedAt).not.toBeNull();

    writeFileSync(brokerPath, '{ broken', { mode: 0o600 });
    await keeper.poll();
    expect(keeper.health().config).toBe('drifted');

    writeFileSync(brokerPath, JSON.stringify(BrokerConfigSchema.parse(brokerBase)), {
      mode: 0o600,
    });
    await keeper.poll();
    expect(keeper.health().config).toBe('aligned');
    expect(JSON.parse(readFileSync(brokerPath, 'utf8')).serviceNamespaces).toEqual({
      alpha: ['example.'],
      beta: ['example.'],
    });

    keeper.stop();
    writeFileSync(brokerPath, '{ broken', { mode: 0o600 });
    await keeper.poll();
    expect(keeper.health().config).toBe('aligned');
  } finally {
    follower.stop();
    keeper.stop();
  }
});

test('FleetConfigReconciler joins overlapping follow() calls, drains mid-flight edition changes, and suppresses state/reload after stop()', async () => {
  const schema = z.strictObject({ grant: z.string() });
  type Config = z.infer<typeof schema>;
  type Edition = { serial: number; grant: string };

  const parse = (value: unknown) => {
    const parsed = schema.safeParse(value);
    return parsed.success
      ? ({ ok: true, value: parsed.data } as const)
      : ({ ok: false, detail: 'invalid config' } as const);
  };

  // Overlapping callers receive the exact in-flight promise and wait until state settles.
  const joinPath = join(root, 'join.json');
  writeFileSync(joinPath, JSON.stringify({ grant: 'a' }), { mode: 0o600 });
  let kept: Edition = { serial: 1, grant: 'a' };
  const makeSource = (running: Config): EditionSource<Config, Edition> => ({
    kept: () => kept,
    projection: (edition) => ({
      running,
      project: () => ({ grant: edition.grant }),
      tablesOf: (value) => value.grant,
      parse,
      process: 'agent',
      reloadKey: joinPath,
      rewritten: '[test] rewritten',
    }),
  });

  const reconciler = new FleetConfigReconciler<Config>(joinPath, { configured: true });
  const first = reconciler.follow(makeSource({ grant: 'a' }));
  const second = reconciler.follow(makeSource({ grant: 'a' }));
  expect(second).toBe(first);
  expect(reconciler.config).toBe('unknown');
  await second;
  expect(reconciler.config).toBe('aligned');

  // When a newer edition arrives while a pass is in flight, the awaited pass reconciles the newer edition before settling.
  const advancePath = join(root, 'advance.json');
  writeFileSync(advancePath, JSON.stringify({ grant: 'a' }), { mode: 0o600 });
  kept = { serial: 1, grant: 'a' };
  const advancing = new FleetConfigReconciler<Config>(advancePath, { configured: true });
  const advancePass = advancing.follow(makeSource({ grant: 'b' }));
  kept = { serial: 2, grant: 'b' };
  await advancePass;
  expect(JSON.parse(readFileSync(advancePath, 'utf8'))).toEqual({ grant: 'b' });
  expect(advancing.config).toBe('aligned');

  // Stopping while a pass is in flight discards its verdict and never triggers self-reload.
  const stopPath = join(root, 'stop.json');
  writeFileSync(stopPath, JSON.stringify({ grant: 'a' }), { mode: 0o600 });
  let reloads = 0;
  kept = { serial: 1, grant: 'b' };
  const stopping = new FleetConfigReconciler<Config>(stopPath, {
    configured: true,
    reload: async () => {
      reloads += 1;
    },
  });
  const stoppedPass = stopping.follow(makeSource({ grant: 'a' }));
  stopping.stop();
  await stoppedPass;
  expect(stopping.config).toBe('unknown');
  expect(reloads).toBe(0);
});
