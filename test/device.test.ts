/**
 * A device on the wire, as the broker and the inviting machine meet it: it pairs once with a key of
 * its own, calls the services whose owners admit devices, and reaches nothing else. Every refusal is
 * paired with the same act succeeding on the same connection or beside it.
 */

import { afterAll, beforeAll, describe, expect, test } from 'bun:test';
import { mkdtempSync, readFileSync, rmSync, statSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import type {
  StreamAdmission,
  StreamChunk,
  StreamEnd,
  StreamError,
  StreamHead,
} from '../packages/contracts/src/protocol/stream.ts';
import type { ServiceResult } from '../packages/contracts/src/service/contracts.ts';
import { createServiceFetch } from '../packages/local-client/src/service.ts';
import type { AuditEvent } from '../packages/runtime/src/broker/audit-schema.ts';
import {
  DeviceRegistry,
  listenedAddresses,
} from '../packages/runtime/src/broker/devices.ts';
import { NodeDevices } from '../packages/runtime/src/node/devices.ts';
import {
  deviceStand,
  LONG_TEXT,
  makeDeviceIdentity,
  type Phone,
  phone,
  readPairingLink,
} from './device-stand.ts';
import { rawLane } from './raw-lane.ts';
import { until } from './support.ts';

const KEY = 'phone-key'.padEnd(43, 'k');
const OTHER_KEY = 'other-key'.padEnd(43, 'o');
const request = { timeoutMs: 10_000 };

function call(
  from: Phone,
  to: string,
  service: string,
  operation: string,
  options: { payload?: string; device?: true | undefined; timeoutMs?: number } = {
    device: true,
  },
): Promise<ServiceResult['outcome']> {
  const id = crypto.randomUUID();
  const answered = Promise.withResolvers<ServiceResult['outcome']>();
  const stop = from.client.on('service:result', (result) => {
    if (result.id === id) answered.resolve(result.outcome);
  });
  from.client.emit('service:call', {
    id,
    from: from.device,
    to,
    service,
    operation,
    payload: options.payload ?? '{}',
    timeoutMs: options.timeoutMs ?? 5_000,
    ...('device' in options && options.device === undefined
      ? { revision: 'r7' }
      : { device: true }),
  });
  return answered.promise.finally(stop);
}

async function open(from: Phone, to: string, service: string, operation: string) {
  const streamId = crypto.randomUUID();
  const heads: StreamHead[] = [];
  const chunks: StreamChunk[] = [];
  const ends: Array<StreamEnd | StreamError> = [];
  from.client.on('stream:head', (head) => {
    if (head.streamId === streamId) heads.push(head);
  });
  from.client.on('stream:chunk', (chunk) => {
    if (chunk.streamId === streamId) chunks.push(chunk);
  });
  from.client.on('stream:end', (end) => {
    if (end.streamId === streamId) ends.push(end);
  });
  from.client.on('stream:error', (error) => {
    if (error.streamId === streamId) ends.push(error);
  });
  const admission: StreamAdmission = await from.client.request(
    'stream:open',
    {
      streamId,
      ts: new Date().toISOString(),
      from: from.device,
      to,
      device: true,
      source: { kind: 'service', service, operation, payload: '{}' },
      timeoutMs: 900_000,
      requestedWindowBytes: 65_536,
    },
    request,
  );
  if (admission.accepted)
    await from.client.request(
      'stream:window',
      { streamId, from: from.device, creditBytes: 65_536 },
      request,
    );
  const text = () =>
    chunks
      .map((chunk) =>
        chunk.encoding === 'raw'
          ? Buffer.from(chunk.data).toString()
          : Buffer.from(chunk.data, 'base64').toString(),
      )
      .join('');
  return { streamId, admission, heads, chunks, ends, text };
}

describe('a device and the machine that invited it', () => {
  let stand: Awaited<ReturnType<typeof deviceStand>>;
  let pocket: Phone;
  const phones: Phone[] = [];

  beforeAll(async () => {
    stand = await deviceStand({
      devices: [{ kind: 'service-read' }, { kind: 'operation', operation: 'rename' }],
    });
    const { pairing } = await stand.invite();
    pocket = await phone(stand.port, pairing, KEY);
    phones.push(pocket);
  });

  afterAll(async () => {
    for (const one of phones) one.close();
    await stand?.stop();
  });

  test('it is let in by the invitation, and is listed by the machine it belongs to', async () => {
    expect(pocket.refused).toBeNull();
    const { devices, unanswered } = await stand.wire.devices.list();
    expect(unanswered).toEqual([]);
    expect(devices).toEqual([
      expect.objectContaining({
        device: pocket.device,
        name: 'Pocket',
        nodes: ['desk'],
        connected: true,
        brokers: [
          expect.objectContaining({
            lane: 'primary',
            paired: true,
            connected: true,
          }),
        ],
      }),
    ]);
    // Another machine of the same broker is told of none.
    expect((await stand.rackWire.devices.list()).devices).toEqual([]);
  });

  test('one lane is listed and asked to revoke by its name', async () => {
    const { devices } = stand.wire;
    const all = await devices.list();
    expect(all.devices.length).toBeGreaterThan(0);
    expect(await devices.list({ lane: 'primary' })).toEqual(all);
    const unknown = { lane: 'nowhere', reason: 'unknown-lane' as const, detail: null };
    expect(await devices.list({ lane: 'nowhere' })).toEqual({
      devices: [],
      unanswered: [unknown],
    });
    const { device } = pocket;
    expect(await devices.revoke({ device, lane: 'nowhere' })).toEqual({
      status: 'unavailable',
      unanswered: [unknown],
    });
    // Refused by name only: the device is still in.
    expect(await call(pocket, 'desk', 'owner.board', 'text')).toMatchObject({
      status: 'response',
    });
    const { pairing } = await stand.invite();
    const brief = await phone(stand.port, pairing, OTHER_KEY);
    phones.push(brief);
    expect(await devices.revoke({ device: brief.device, lane: 'primary' })).toEqual({
      status: 'revoked',
      revoked: ['primary'],
      pending: [],
    });
    expect(await until(() => brief.refused === 'unknown-device')).toBe(true);
  });

  test('it reads an answer longer than a compressed frame, without naming a revision', async () => {
    const outcome = await call(pocket, 'desk', 'owner.board', 'text');
    if (outcome.status !== 'response') throw new Error(JSON.stringify(outcome));
    expect(outcome.httpStatus).toBe(200);
    expect(JSON.parse(outcome.payload)).toEqual({ text: LONG_TEXT });
    expect(stand.calls.at(-1)).toMatchObject({
      service: 'owner.board',
      caller: pocket.device,
      device: true,
    });
  });

  test("a node's call is told apart from a device's", async () => {
    const answer = await stand.rackWire.invokeService({
      to: 'desk',
      service: 'owner.board',
      revision: 'r7',
      operation: 'text',
      payload: '{}',
      timeoutMs: 5_000,
    });
    expect(answer.outcome).toMatchObject({ status: 'response', httpStatus: 200 });
    expect(stand.calls.at(-1)).toMatchObject({ caller: 'rack', device: false });
  });

  test("a wait longer than the service's own is shortened for a device", async () => {
    expect(
      await call(pocket, 'desk', 'owner.board', 'echo', { timeoutMs: 30_000 }),
    ).toMatchObject({ status: 'response', httpStatus: 200 });
  });

  test('a refusal of the service comes as its own status and body, unary and in a stream', async () => {
    expect(await call(pocket, 'desk', 'owner.board', 'refuse')).toMatchObject({
      status: 'response',
      httpStatus: 409,
      payload: '{"code":"CLOSED","message":"closed today"}',
    });
    const refused = await open(pocket, 'desk', 'owner.board', 'closed');
    expect(refused.admission.accepted).toBe(true);
    expect(await until(() => refused.ends.length > 0)).toBe(true);
    expect(refused.heads.map((head) => head.status)).toEqual([409]);
    expect(JSON.parse(refused.text())).toEqual({
      code: 'CLOSED',
      message: 'closed today',
    });
    expect(refused.ends).toEqual([
      expect.objectContaining({
        reason: 'completed',
        lastSeq: refused.chunks.length - 1,
      }),
    ]);
  });

  test('an operation without a result answers a device and a node alike', async () => {
    const nothing = { status: 'response', httpStatus: 204, payload: '' };
    expect(await call(pocket, 'desk', 'owner.board', 'nothing')).toMatchObject(nothing);
    const answer = await stand.rackWire.invokeService({
      to: 'desk',
      service: 'owner.board',
      revision: 'r7',
      operation: 'nothing',
      payload: '{}',
      timeoutMs: 5_000,
    });
    expect(answer.outcome).toMatchObject(nothing);
    const fetchOwner = createServiceFetch(stand.rackWire, {
      to: 'desk',
      baseUrl: 'http://owner.invalid',
      descriptor: stand.boardDescriptor,
    });
    const response = await fetchOwner('http://owner.invalid/nothing', {
      method: 'POST',
      body: '{}',
    });
    expect(response.status).toBe(204);
    expect(await response.text()).toBe('');
  });

  test('an owner that is gone in the middle of its answer is unavailable, not wrong', async () => {
    expect(await call(pocket, 'desk', 'owner.board', 'torn')).toMatchObject({
      status: 'failure',
      code: 'unavailable',
      delivery: 'unknown',
    });
  });

  test('a live stream says that it is open, flows, and stops at the owner when it is cancelled', async () => {
    const feed = await open(pocket, 'desk', 'owner.board', 'ticks');
    expect(await until(() => feed.chunks.length >= 3)).toBe(true);
    expect(feed.heads.map((head) => head.status)).toEqual([200]);
    expect(feed.text().split('\n').slice(0, 2)).toEqual(['{"tick":0}', '{"tick":1}']);
    const seen = stand.calls.at(-1);
    expect(seen?.signal.aborted).toBe(false);
    await pocket.client.request(
      'stream:cancel',
      { streamId: feed.streamId, from: pocket.device, reason: 'left the screen' },
      request,
    );
    expect(await until(() => seen?.signal.aborted === true)).toBe(true);
  });

  test('it does only what the owner allows a device', async () => {
    expect(await call(pocket, 'desk', 'owner.board', 'rename')).toMatchObject({
      status: 'response',
    });
    const reached = stand.calls.length;
    expect(await call(pocket, 'desk', 'owner.board', 'erase')).toMatchObject({
      status: 'failure',
      code: 'denied',
      delivery: 'not-dispatched',
    });
    // A service of the same machine whose owner says nothing of devices.
    expect(await call(pocket, 'desk', 'owner.secret', 'text')).toMatchObject({
      code: 'denied',
    });
    const feed = await open(pocket, 'desk', 'owner.secret', 'ticks');
    expect(await until(() => feed.ends.length > 0)).toBe(true);
    expect(feed.heads).toEqual([]);
    expect(feed.ends[0]).toMatchObject({ failure: 'denied' });
    expect(stand.calls.length).toBe(reached);
  });

  test('it reaches no machine its invitation did not name, though the owner there admits devices', async () => {
    const reached = stand.calls.length;
    expect(await call(pocket, 'rack', 'owner.remote', 'text')).toMatchObject({
      code: 'denied',
      delivery: 'not-dispatched',
    });
    const feed = await open(pocket, 'rack', 'owner.remote', 'ticks');
    expect(feed.admission).toMatchObject({ accepted: false, refusal: 'policy' });
    // A machine that does not exist is refused in the same words, so asking tells nothing of the fleet.
    expect(await call(pocket, 'nowhere', 'owner.remote', 'text')).toEqual(
      await call(pocket, 'rack', 'owner.remote', 'text'),
    );
    expect(stand.calls.length).toBe(reached);
    // The same service answers a caller of its own, so it was the device that was refused.
    expect(
      await stand.rackWire.invokeService({
        to: 'rack',
        service: 'owner.remote',
        revision: 'r7',
        operation: 'text',
        payload: '{}',
        timeoutMs: 5_000,
      }),
    ).toMatchObject({ outcome: { status: 'response', httpStatus: 200 } });
  });

  test('it is told nothing of the fleet and cannot act as a node', async () => {
    const heard: unknown[] = [];
    pocket.client.on('node:presence', (row) => heard.push(row));
    const passing = await rawLane(stand.port, 'rack', 'rack-token'.padEnd(40, 'r'));
    const rows = await passing.client.request('nodes:list', request);
    expect(rows.map((row) => row.nodeId).sort()).toEqual(['desk', 'rack']);
    passing.close();
    // Nothing answers these on a device's connection; the short wait only ends the asking.
    const unanswered = { timeoutMs: 300 };
    for (const ask of [
      () => pocket.client.request('nodes:list', unanswered),
      () => pocket.client.request('broker:health', unanswered),
      () => pocket.client.request('device:invite', { nodes: ['desk'] }, unanswered),
      () => pocket.client.request('device:list', unanswered),
    ])
      expect(await ask().catch(() => 'unanswered')).toBe('unanswered');
    expect(heard).toEqual([]);
  });

  test('a node cannot pass for a device, nor a device for a node', async () => {
    expect(
      await call(pocket, 'desk', 'owner.board', 'text', { device: undefined }),
    ).toMatchObject({ status: 'failure', code: 'invalid-request' });
    const lane = await rawLane(stand.port, 'rack', 'rack-token'.padEnd(40, 'r'));
    const results: ServiceResult[] = [];
    lane.client.on('service:result', (result) => results.push(result));
    lane.client.emit('service:call', {
      id: crypto.randomUUID(),
      from: 'rack',
      to: 'desk',
      device: true,
      service: 'owner.board',
      operation: 'text',
      payload: '{}',
      timeoutMs: 5_000,
    });
    expect(await until(() => results.length === 1)).toBe(true);
    expect(results[0]?.outcome).toMatchObject({ code: 'denied' });
    lane.close();
  });

  test('an invitation lets in one key: the same one again, and no other', async () => {
    const { pairing } = await stand.invite();
    const id = makeDeviceIdentity();
    const first = await phone(stand.port, pairing, OTHER_KEY, { identity: id });
    phones.push(first);
    expect(first.welcomed).toBe(true);
    const again = await phone(stand.port, pairing, OTHER_KEY, { identity: id });
    phones.push(again);
    expect(again.welcomed).toBe(true);
    const stranger = await phone(stand.port, pairing, 'stolen-code'.padEnd(43, 's'), {
      identity: id,
    });
    phones.push(stranger);
    expect(stranger.refused).toBe('pairing-refused');
    expect(stranger.welcomed).toBe(false);
    const guessed = await phone(
      stand.port,
      { code: 'A'.repeat(22) },
      'another-key'.padEnd(43, 'a'),
    );
    phones.push(guessed);
    expect(guessed.refused).toBe('pairing-refused');
  });

  test('a build of the client the broker does not speak with is told so, and spends no invitation', async () => {
    const { pairing } = await stand.invite();
    const id = makeDeviceIdentity();
    const old = await phone(stand.port, pairing, OTHER_KEY, {
      protocolVersion: 99,
      identity: id,
    });
    phones.push(old);
    expect(old.refused).toBe('protocol');
    const updated = await phone(stand.port, pairing, OTHER_KEY, { identity: id });
    phones.push(updated);
    expect(updated.welcomed).toBe(true);
  });

  test('a revoked device is put out at once and stays out; the others work on', async () => {
    const { pairing } = await stand.invite();
    const id = makeDeviceIdentity();
    const lost = await phone(stand.port, pairing, KEY, { identity: id });
    phones.push(lost);
    const feed = await open(lost, 'desk', 'owner.board', 'ticks');
    expect(await until(() => feed.chunks.length > 0)).toBe(true);
    const seen = stand.calls.at(-1);

    // Another machine can neither revoke it nor learn that it exists.
    expect(await stand.rackWire.devices.revoke({ device: lost.device })).toEqual({
      status: 'unknown',
    });
    expect(lost.refused).toBeNull();

    expect(await stand.wire.devices.revoke({ device: lost.device })).toEqual({
      status: 'revoked',
      revoked: ['primary'],
      pending: [],
    });
    expect(await until(() => lost.refused === 'unknown-device')).toBe(true);
    expect(await until(() => seen?.signal.aborted === true)).toBe(true);
    const back = await phone(stand.port, pairing, KEY, { pair: false, identity: id });
    phones.push(back);
    expect(back.refused).toBe('unknown-device');
    // The spent invitation does not bring it back either.
    const repaired = await phone(stand.port, pairing, KEY, { identity: id });
    phones.push(repaired);
    expect(repaired.refused).toBe('pairing-refused');

    expect(await call(pocket, 'desk', 'owner.board', 'text')).toMatchObject({
      status: 'response',
    });
    expect(stand.desk.connected).toBe(true);
    expect(
      (await stand.wire.devices.list()).devices.map((row) => row.device),
    ).not.toContain(lost.device);
  });

  test('a restart of the broker keeps the paired and the revoked as they were', async () => {
    const { pairing } = await stand.invite();
    const keptId = makeDeviceIdentity();
    const kept = await phone(stand.port, pairing, OTHER_KEY, { identity: keptId });
    phones.push(kept);
    const { pairing: gone } = await stand.invite();
    const goneId = makeDeviceIdentity();
    phones.push(await phone(stand.port, gone, KEY, { identity: goneId }));
    await stand.wire.devices.revoke({ device: goneId.device });
    const file = join(stand.root, 'devices.json');
    expect(statSync(file).mode & 0o777).toBe(0o600);
    expect(readFileSync(file, 'utf8')).not.toContain(OTHER_KEY);

    await stand.restartBroker();
    const back = await phone(stand.port, pairing, OTHER_KEY, {
      pair: false,
      identity: keptId,
    });
    phones.push(back);
    expect(back.welcomed).toBe(true);
    const out = await phone(stand.port, gone, KEY, { pair: false, identity: goneId });
    phones.push(out);
    expect(out.refused).toBe('unknown-device');
  });

  test('a broker heard on this machine only gives no invitation a phone could not use', async () => {
    const invited = await stand.wire.devices.invite();
    expect(invited).toMatchObject({
      status: 'unavailable',
      unanswered: [expect.objectContaining({ reason: 'unreachable' })],
    });
    const named = await stand.wire.devices.invite({ url: 'https://wire.example.com' });
    if (named.status !== 'invited') throw new Error(JSON.stringify(named));
    expect(readPairingLink(named.link)).toMatchObject({
      v: 2,
      brokers: [{ urls: ['https://wire.example.com'] }],
      nodes: ['desk'],
    });
    expect(await stand.wire.devices.invite({ lane: 'nowhere' })).toMatchObject({
      status: 'unavailable',
      unanswered: [expect.objectContaining({ lane: 'nowhere', reason: 'unknown-lane' })],
    });
  });
});

describe('a device of several machines', () => {
  let stand: Awaited<ReturnType<typeof deviceStand>>;
  let pocket: Phone;
  let other: Phone;

  beforeAll(async () => {
    stand = await deviceStand();
    pocket = await phone(stand.port, (await stand.invite(['desk', 'rack'])).pairing, KEY);
    other = await phone(stand.port, (await stand.invite(['rack'])).pairing, OTHER_KEY);
  });
  afterAll(async () => {
    pocket?.close();
    other?.close();
    await stand?.stop();
  });

  test('an invitation names only machines this broker has', async () => {
    expect(await stand.wire.devices.invite({ nodes: ['nowhere'] })).toMatchObject({
      status: 'unavailable',
      unanswered: [
        expect.objectContaining({
          reason: 'refused',
          detail: expect.stringContaining('nowhere'),
        }),
      ],
    });
  });

  test('it asks each machine itself, and is listed by each', async () => {
    for (const [to, service] of [
      ['desk', 'owner.board'],
      ['rack', 'owner.remote'],
    ] as const)
      expect(await call(pocket, to, service, 'text')).toMatchObject({
        status: 'response',
        httpStatus: 200,
      });
    // The list of machines opens no service: the owner of this one says nothing of devices.
    expect(await call(pocket, 'desk', 'owner.secret', 'text')).toMatchObject({
      code: 'denied',
    });
    for (const wire of [stand.wire, stand.rackWire])
      expect((await wire.devices.list()).devices).toContainEqual(
        expect.objectContaining({ device: pocket.device, nodes: ['desk', 'rack'] }),
      );
  });

  test('with the inviting machine off the others answer, and any of them revokes', async () => {
    const feed = await open(pocket, 'rack', 'owner.remote', 'ticks');
    expect(await until(() => feed.chunks.length > 0)).toBe(true);
    await stand.desk.stop();
    await until(async () => {
      const outcome = await call(pocket, 'desk', 'owner.board', 'text');
      return outcome.status === 'failure' && outcome.code === 'offline';
    });
    expect(await call(pocket, 'desk', 'owner.board', 'text')).toMatchObject({
      status: 'failure',
      code: 'offline',
      delivery: 'not-dispatched',
    });
    expect(await call(pocket, 'rack', 'owner.remote', 'text')).toMatchObject({
      status: 'response',
      httpStatus: 200,
    });
    const seen = feed.chunks.length;
    expect(await until(() => feed.chunks.length > seen)).toBe(true);
    expect(feed.ends).toEqual([]);

    expect(await stand.rackWire.devices.revoke({ device: pocket.device })).toMatchObject({
      status: 'revoked',
    });
    expect(await until(() => pocket.refused === 'unknown-device')).toBe(true);
    expect(await call(other, 'rack', 'owner.remote', 'text')).toMatchObject({
      status: 'response',
    });
  });
});

describe('the devices of a node with two brokers', () => {
  const silent = Promise.withResolvers<null>();
  const asked: string[] = [];
  const lane = (id: string, answers: boolean) => ({
    endpoint: { id, url: `http://${id}.invalid` },
    agent: {
      connected: true,
      inviteDevice: () => Promise.resolve(null),
      listDevices: () => {
        asked.push(id);
        return answers
          ? Promise.resolve({ status: 'read' as const, devices: [] })
          : silent.promise;
      },
      revokeDevice: () => {
        asked.push(id);
        return answers ? Promise.resolve({ status: 'revoked' as const }) : silent.promise;
      },
    },
  });
  const devices = new NodeDevices('desk', [lane('old', false), lane('new', true)]);

  test('a named lane is answered while the other is silent', async () => {
    expect(await devices.list({ lane: 'new' })).toEqual({ devices: [], unanswered: [] });
    expect(await devices.revoke({ device: 'device-1', lane: 'new' })).toEqual({
      status: 'revoked',
      revoked: ['new'],
      pending: [],
    });
    expect(asked).toEqual(['new', 'new']);

    // Without a name the silent one is asked too, and named in the answer.
    const all = devices.list();
    expect(asked).toEqual(['new', 'new', 'old', 'new']);
    silent.resolve(null);
    expect((await all).unanswered).toEqual([
      expect.objectContaining({ lane: 'old', reason: 'failed' }),
    ]);
  });
});

describe('the list of devices of a broker', () => {
  const root = mkdtempSync(join(tmpdir(), 'wire-devices-'));
  afterAll(() => rmSync(root, { recursive: true, force: true }));
  const audited: AuditEvent[] = [];
  const registry = (
    name: string,
    now?: () => number,
    mayHave: (node: string) => boolean = (node) => node === 'desk',
  ) =>
    new DeviceRegistry(
      join(root, name),
      { write: (event) => void audited.push(event) },
      mayHave,
      now,
    );

  test('a key of another form is refused and does not spend the invitation', () => {
    const devices = registry('form.json');
    const invited = devices.invite('desk', [], []);
    if (invited.status !== 'invited') throw new Error('refused');
    const id = makeDeviceIdentity();
    const pairing = {
      code: invited.code,
      name: 'a',
      publicKey: id.publicKey,
      signature: id.sign(invited.code),
    };
    for (const key of ['k'.repeat(42), `${'k'.repeat(42)}=`, 'k'.repeat(64)])
      expect(devices.admit(id.device, key, { pairing })).toMatchObject({
        ok: false,
        reason: 'pairing-refused',
      });
    expect(devices.admit(id.device, KEY, { pairing })).toMatchObject({
      ok: true,
      paired: true,
    });
    // From then on by the key alone.
    expect(devices.admit(id.device, KEY, {})).toMatchObject({ ok: true });
    expect(devices.admit(id.device, OTHER_KEY, {})).toMatchObject({ ok: false });
  });

  test('an invitation ends with its time', () => {
    let now = Date.parse('2026-01-01T00:00:00.000Z');
    const devices = registry('expiry.json', () => now);
    const early = devices.invite('desk', [], []);
    const late = devices.invite('desk', [], []);
    if (early.status !== 'invited' || late.status !== 'invited')
      throw new Error('refused');
    const earlyId = makeDeviceIdentity();
    const lateId = makeDeviceIdentity();
    now = Date.parse(early.expiresAt) - 1;
    expect(
      devices.admit(earlyId.device, KEY, {
        pairing: {
          code: early.code,
          name: 'a',
          publicKey: earlyId.publicKey,
          signature: earlyId.sign(early.code),
        },
      }),
    ).toMatchObject({ ok: true, paired: true });
    now += 1;
    expect(
      devices.admit(lateId.device, KEY, {
        pairing: {
          code: late.code,
          name: 'b',
          publicKey: lateId.publicKey,
          signature: lateId.sign(late.code),
        },
      }),
    ).toMatchObject({ ok: false, reason: 'pairing-refused' });
  });

  test('a node has a bounded number of devices and open invitations', () => {
    const devices = registry('bound.json');
    for (let index = 0; index < 32; index += 1)
      expect(devices.invite('desk', [], []).status).toBe('invited');
    expect(devices.invite('desk', [], [])).toMatchObject({ status: 'refused' });
  });

  test('a device stays while one of its machines is on the roster, and is a stranger after', () => {
    const roster = new Set(['desk', 'rack']);
    const devices = registry('left.json', undefined, (node) => roster.has(node));
    const invited = devices.invite('desk', ['rack'], []);
    if (invited.status !== 'invited') throw new Error('refused');
    const id = makeDeviceIdentity();
    const pairing = {
      pairing: {
        code: invited.code,
        name: 'a',
        publicKey: id.publicKey,
        signature: id.sign(invited.code),
      },
    };
    expect(devices.admit(id.device, KEY, pairing)).toMatchObject({ ok: true });
    roster.delete('desk');
    expect(devices.admit(id.device, KEY, {})).toMatchObject({ ok: true });
    roster.delete('rack');
    expect(devices.admit(id.device, KEY, {})).toMatchObject({
      ok: false,
      reason: 'unknown-device',
    });
  });

  test('a damaged list lets nobody in and is not written over', () => {
    const path = join(root, 'damaged.json');
    writeFileSync(path, '{"version":1,"devices":[');
    const devices = registry('damaged.json');
    expect(devices.invite('desk', [], [])).toMatchObject({ status: 'refused' });
    expect(devices.list('desk')).toMatchObject({ status: 'refused' });
    expect(devices.revoke('desk', 'device-1')).toMatchObject({ status: 'refused' });
    expect(devices.admit('device-1', KEY, {})).toMatchObject({ reason: 'unavailable' });
    expect(readFileSync(path, 'utf8')).toBe('{"version":1,"devices":[');
  });

  test('a device past its connections closes the oldest', () => {
    const devices = registry('many.json');
    const closed: number[] = [];
    for (let index = 0; index < 6; index += 1)
      devices.attach('device-1', `socket-${index}`, () => {
        closed.push(index);
        devices.detach('device-1', `socket-${index}`);
      });
    expect(closed).toEqual([0, 1]);
  });

  test('a broker names the addresses it is heard on, and none when it is heard on this machine only', () => {
    expect(listenedAddresses({ host: '127.0.0.1', port: 8790 })).toEqual([]);
    expect(listenedAddresses({ host: '192.0.2.4', port: 8790 })).toEqual([
      'http://192.0.2.4:8790',
    ]);
    const everywhere = { host: '0.0.0.0', port: 8790 };
    const addresses = listenedAddresses(everywhere, () => null);
    for (const url of addresses)
      expect(new URL(url).hostname).not.toMatch(/^(127\.|169\.254\.)/);
    // The name outlives an address, so it is there too; without a network there is nobody to find it.
    expect(listenedAddresses(everywhere, () => 'desk.local')).toEqual(
      addresses.length === 0 ? [] : ['http://desk.local:8790', ...addresses],
    );
  });
});
