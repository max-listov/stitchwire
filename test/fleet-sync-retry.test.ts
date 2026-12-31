import { afterAll, expect, spyOn, test } from 'bun:test';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import type {
  FleetPublishAck,
  FleetSyncAck,
} from '../packages/contracts/src/fleet/bundle.ts';
import { FleetManifestSchema } from '../packages/contracts/src/fleet/manifest.ts';
import { NodeConfigSchema } from '../packages/runtime/src/config/node.ts';
import type { buildBundle } from '../packages/runtime/src/fleet/bundle.ts';
import {
  FleetFollower,
  type FleetLane,
} from '../packages/runtime/src/node/fleet-follower.ts';
import { UnansweredQuestions } from '../packages/runtime/src/node/unanswered.ts';
import { fleetSigner } from './signed-fleet.ts';
import { until } from './support.ts';

/**
 * A broker that left `fleet:sync` or `fleet:publish` unanswered is asked again via one single
 * timer armed to the earliest retry deadline (`6 × pollMs`); once answered, zero timers run in
 * idle. A refusal is an answer and is not asked again.
 */

const root = mkdtempSync(join(tmpdir(), 'wire-fleet-retry-'));
/** Short retry unit so tests observe the real single-shot retry timer in ~120 ms without waiting 30 s. */
const RETRY_BASE_MS = 20;
const RETRY_POLLS = 6;
const key = fleetSigner('signer');
const followers: FleetFollower[] = [];

afterAll(() => {
  for (const follower of followers) follower.stop();
  rmSync(root, { recursive: true, force: true });
});

interface Script {
  /** The nth question of the lane (counted from 1); `null` leaves it unanswered. */
  sync?: (call: number) => FleetSyncAck | null;
  publish?: (call: number) => FleetPublishAck | null;
  /** Holds every answer until the test releases it, so a question stays open. */
  gate?: Promise<void>;
}

function follow(
  script: Script,
  held?: { edition: Parameters<typeof buildBundle>[0]['manifest'] },
) {
  const syncs: number[] = [];
  const publications: number[] = [];
  let inflight = 0;
  let overlapped = false;
  const open = async <T>(answer: () => T): Promise<T> => {
    if (++inflight > 1) overlapped = true;
    await script.gate;
    inflight--;
    return answer();
  };
  const lane: FleetLane = {
    connected: true,
    syncFleet: () => {
      syncs.push(Date.now());
      return open(() =>
        script.sync === undefined
          ? { serial: null, bundle: null }
          : script.sync(syncs.length),
      );
    },
    publishFleet: () => {
      publications.push(Date.now());
      return open(() => script.publish?.(publications.length) ?? null);
    },
  };
  const copy = join(root, `copy-${followers.length}.json`);
  if (held !== undefined)
    writeFileSync(
      copy,
      JSON.stringify(key.edition(held.edition, 5, '2026-10-20T00:00:00.000Z')),
    );
  const running = NodeConfigSchema.parse({
    nodeId: 'reader',
    brokers: [{ id: 'primary', url: 'http://127.0.0.1:1', token: 't'.repeat(40) }],
    fleet: { trust: key.trust, copy },
  });
  const fleet =
    running.fleet === undefined ? undefined : { ...running.fleet, pollMs: RETRY_BASE_MS };
  const follower = new FleetFollower('reader', fleet, running, undefined, undefined);
  followers.push(follower);
  follower.attach('primary', lane);
  follower.start();
  follower.laneChanged('primary');
  return { follower, syncs, publications, overlapped: () => overlapped };
}

const fullManifest = FleetManifestSchema.parse({
  version: 1,
  members: { reader: { copy: 'full', zone: 'inner' } },
  access: [],
});
const detail = (follower: FleetFollower) => follower.snapshot().lanes[0]?.detail;

test('a question left unanswered is due again after six units, exposes nextDueIn, and never overlaps an open one', async () => {
  let clock = 1_000_000;
  const now = spyOn(Date, 'now').mockImplementation(() => clock);
  const advance = (units: number): void => {
    clock += units * RETRY_BASE_MS;
  };
  try {
    const questions = new UnansweredQuestions();
    expect(questions.nextDueIn(RETRY_BASE_MS)).toBeNull();
    expect(await questions.track('primary', async () => null)).toMatchObject({
      answer: null,
    });
    expect(questions.due(RETRY_BASE_MS)).toEqual([]);
    expect(questions.nextDueIn(RETRY_BASE_MS)).toBe(RETRY_POLLS * RETRY_BASE_MS);
    advance(RETRY_POLLS - 1);
    expect(questions.due(RETRY_BASE_MS)).toEqual([]);
    expect(questions.nextDueIn(RETRY_BASE_MS)).toBe(RETRY_BASE_MS);
    advance(1);
    expect(questions.due(RETRY_BASE_MS)).toEqual(['primary']);
    expect(questions.nextDueIn(RETRY_BASE_MS)).toBe(0);

    // A question that is open is never asked beside, however long the earlier one has been lost.
    const answer = Promise.withResolvers<null>();
    const open = questions.track('primary', () => answer.promise);
    advance(10 * RETRY_POLLS);
    expect(questions.due(RETRY_BASE_MS)).toEqual([]);
    expect(questions.nextDueIn(RETRY_BASE_MS)).toBeNull();
    answer.resolve(null);
    await open;
    // Left unanswered again, it waits its own six units from now.
    expect(questions.due(RETRY_BASE_MS)).toEqual([]);
    advance(RETRY_POLLS);
    expect(questions.due(RETRY_BASE_MS)).toEqual(['primary']);

    expect(await questions.track('primary', async () => ({ serial: 1 }))).toMatchObject({
      current: true,
    });
    advance(10 * RETRY_POLLS);
    expect(questions.due(RETRY_BASE_MS)).toEqual([]);
    expect(questions.nextDueIn(RETRY_BASE_MS)).toBeNull();
  } finally {
    now.mockRestore();
  }
});

test('an unanswered sync is asked again via the single retry timer and stops once answered', async () => {
  const { follower, syncs } = follow({
    sync: (call) => (call < 3 ? null : { serial: null, bundle: null }),
  });
  expect(await until(() => detail(follower) === 'not answered', 3_000)).toBe(true);
  expect(await until(() => detail(follower) === null, 5_000)).toBe(true);
  expect(syncs).toHaveLength(3);
  // Answered: zero idle polling or further syncs.
  await Bun.sleep(300);
  expect(syncs).toHaveLength(3);
});

test('a question in flight is never joined by a second one, from a reconnect or a retry', async () => {
  const gate = Promise.withResolvers<void>();
  const { follower, syncs, overlapped } = follow({
    sync: () => null,
    gate: gate.promise,
  });
  expect(await until(() => syncs.length === 1, 3_000)).toBe(true);
  for (let reconnect = 0; reconnect < 3; reconnect++) follower.laneChanged('primary');
  await Bun.sleep(200);
  expect(syncs).toHaveLength(1);
  gate.resolve();
  // The reconnects that came while it was open are asked once it settles, as one question.
  expect(await until(() => syncs.length >= 2, 3_000)).toBe(true);
  expect(overlapped()).toBe(false);
});

test('an offer that arrives while a sync is open is asked once the sync is answered', async () => {
  const gate = Promise.withResolvers<void>();
  const { follower, syncs, overlapped } = follow({ gate: gate.promise });
  expect(await until(() => syncs.length === 1, 3_000)).toBe(true);
  follower.offered('primary', 7);
  await Bun.sleep(100);
  expect(syncs).toHaveLength(1);
  gate.resolve();
  expect(await until(() => syncs.length === 2, 3_000)).toBe(true);
  expect(overlapped()).toBe(false);
  await Bun.sleep(300);
  expect(syncs).toHaveLength(2);
});

test('an unanswered publication is handed over again via the single retry timer, through a sync', async () => {
  const accepted: FleetPublishAck = { accepted: true, serial: 5, detail: 'kept' };
  const { follower, syncs, publications } = follow(
    { publish: (call) => (call === 1 ? null : accepted) },
    { edition: fullManifest },
  );
  expect(await until(() => detail(follower) === 'publication not answered', 3_000)).toBe(
    true,
  );
  expect(await until(() => publications.length === 2, 5_000)).toBe(true);
  expect(await until(() => detail(follower) === null, 5_000)).toBe(true);
  expect(follower.snapshot().lanes[0]?.serial).toBe(5);
  expect(syncs).toHaveLength(2);
});

test('a refused publication is an answer: it is reported once and not handed over again', async () => {
  const refusal: FleetPublishAck = {
    accepted: false,
    serial: null,
    detail: 'signed by a key this broker does not trust',
  };
  const { follower, syncs, publications } = follow(
    { publish: () => refusal },
    { edition: fullManifest },
  );
  expect(await until(() => detail(follower) === refusal.detail, 3_000)).toBe(true);
  await Bun.sleep(300);
  expect(publications).toHaveLength(1);
  expect(syncs).toHaveLength(1);
  expect(detail(follower)).toBe(refusal.detail);
});
