import { describe, expect, test } from 'bun:test';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createRealtimeClient } from 'stitchkit';
import { z } from 'zod';
import {
  type DeviceInvite,
  DeviceNameSchema,
  DeviceNodesSchema,
  MAX_DEVICES,
} from '../packages/contracts/src/device/contracts.ts';
import { LocalDeviceInviteSchema } from '../packages/contracts/src/door/devices.ts';
import { NodeIdSchema } from '../packages/contracts/src/protocol/identity.ts';
import type {
  StreamAdmission,
  StreamChunk,
  StreamEnd,
  StreamError,
  StreamHead,
  StreamInvoke,
} from '../packages/contracts/src/protocol/stream.ts';
import { wireContract } from '../packages/contracts/src/realtime-contract.ts';
import type {
  ServiceResult,
  ServiceRoute,
} from '../packages/contracts/src/service/contracts.ts';
import { createWireClient } from '../packages/local-client/src/client.ts';
import type { AuditEvent } from '../packages/runtime/src/broker/audit-schema.ts';
import {
  DEVICE_LAST_SEEN_PERSIST_INTERVAL_MS,
  DeviceRegistry,
  deviceMetadataPath,
} from '../packages/runtime/src/broker/devices.ts';
import { startBroker } from '../packages/runtime/src/broker/runtime.ts';
import { BrokerConfigSchema } from '../packages/runtime/src/config/broker.ts';
import { sha256 } from '../packages/runtime/src/config/io.ts';
import { NodeConfigSchema } from '../packages/runtime/src/config/node.ts';
import { startAgent } from '../packages/runtime/src/node/agent-application.ts';
import { NodeDevices } from '../packages/runtime/src/node/devices.ts';
import { loadLanePeer } from '../packages/runtime/src/transport/lane-peer.ts';
import {
  deviceStand,
  makeDeviceIdentity,
  type Phone,
  phone,
  readPairing,
} from './device-stand.ts';
import { brokerLane, freePort, until, waitConnected } from './support.ts';

const KEY_A = 'phone-read-only'.padEnd(43, 'a');
const KEY_B = 'phone-full-access'.padEnd(43, 'b');
const KEY_C = 'phone-custom-admin'.padEnd(43, 'c');
const KEY_UNIT = 'phone-unit-key'.padEnd(43, 'u');
const CLI_ENTRY = join(import.meta.dir, '../packages/runtime/src/cli/main.ts');
const REQUEST_TIMEOUT = { timeoutMs: 10_000 };

async function runCli(
  args: string[],
  env: Record<string, string | undefined>,
): Promise<{ exitCode: number; stdout: string; stderr: string }> {
  const proc = Bun.spawn(['bun', CLI_ENTRY, ...args], {
    env,
    stdout: 'pipe',
    stderr: 'pipe',
  });
  const [stdout, stderr, exitCode] = await Promise.all([
    new Response(proc.stdout).text(),
    new Response(proc.stderr).text(),
    proc.exited,
  ]);
  return { exitCode, stdout, stderr };
}

function callDevice(
  from: Phone,
  to: string,
  service: string,
  operation: string,
  options: { payload?: string; devicePermissions?: string[] } = {},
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
    timeoutMs: 5_000,
    device: true,
    ...(options.devicePermissions === undefined
      ? {}
      : { devicePermissions: options.devicePermissions }),
  });
  return answered.promise.finally(stop);
}

async function openDeviceStream(
  from: Phone,
  to: string,
  service: string,
  operation: string,
  options: { devicePermissions?: string[] } = {},
) {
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
      ...(options.devicePermissions === undefined
        ? {}
        : { devicePermissions: options.devicePermissions }),
      source: { kind: 'service', service, operation, payload: '{}' },
      timeoutMs: 60_000,
      requestedWindowBytes: 65_536,
    },
    REQUEST_TIMEOUT,
  );
  if (admission.accepted) {
    await from.client.request(
      'stream:window',
      { streamId, from: from.device, creditBytes: 65_536 },
      REQUEST_TIMEOUT,
    );
  }
  return { streamId, admission, heads, chunks, ends };
}

/** Exact strict `devices.json` schema of release 0.70.0 (used to certify rollback safety). */
const Legacy070DeviceFileSchema = z.strictObject({
  version: z.literal(1),
  devices: z
    .array(
      z.strictObject({
        id: NodeIdSchema,
        name: DeviceNameSchema,
        invitedBy: NodeIdSchema,
        nodes: DeviceNodesSchema,
        tokenSha256: z.string().regex(/^[0-9a-f]{64}$/),
        pairedAt: z.iso.datetime(),
      }),
    )
    .max(MAX_DEVICES),
});

describe('device lastSeenAt persistence, rollback safety, and throttling', () => {
  test('stores lastSeenAt and invitation in device-metadata.json, throttles writes, flushes on stop, and keeps unrestricted devices.json 0.70.0-strict', () => {
    const root = mkdtempSync(join(tmpdir(), 'wire-last-seen-unit-'));
    try {
      let clock = Date.parse('2026-12-30T10:00:00.000Z');
      const path = join(root, 'devices.json');
      const metaPath = deviceMetadataPath(path);
      const audit: AuditEvent[] = [];
      const registry = new DeviceRegistry(
        path,
        { write: (event) => audit.push(event) },
        () => true,
        () => clock,
      );

      // Pair an unrestricted device first and verify `devices.json` passes strict 0.70.0 schema.
      const unrestrictedInv = registry.invite('desk', [], []);
      expect(unrestrictedInv.status).toBe('invited');
      if (unrestrictedInv.status !== 'invited') return;

      const unrestrictedId = makeDeviceIdentity();
      expect(
        registry.admit(unrestrictedId.device, KEY_UNIT, {
          pairing: {
            code: unrestrictedInv.code,
            name: 'Pocket',
            publicKey: unrestrictedId.publicKey,
            signature: unrestrictedId.sign(unrestrictedInv.code),
          },
        }),
      ).toEqual({ ok: true, paired: true });

      const devicesAfterPair = readFileSync(path, 'utf8');
      expect(
        Legacy070DeviceFileSchema.safeParse(JSON.parse(devicesAfterPair)).success,
      ).toBe(true);
      const metaAfterPair = readFileSync(metaPath, 'utf8');
      expect(JSON.parse(metaAfterPair).devices[unrestrictedId.device]).toEqual({
        lastSeenAt: '2026-12-30T10:00:00.000Z',
        invitation: unrestrictedInv.invitation,
      });

      // 50 calls within 2 minutes: memory advances, neither file is rewritten on every request.
      registry.attach(unrestrictedId.device, 'sock-1', () => {});
      for (let i = 1; i <= 50; i += 1) {
        clock += 2_000;
        registry.touch(unrestrictedId.device);
      }
      expect(readFileSync(path, 'utf8')).toBe(devicesAfterPair);
      expect(readFileSync(metaPath, 'utf8')).toBe(metaAfterPair);
      const liveList = registry.list('desk');
      expect(liveList.status).toBe('read');
      if (liveList.status === 'read') {
        expect(liveList.devices[0]?.lastSeenAt).toBe(new Date(clock).toISOString());
        expect(liveList.devices[0]?.permissions).toBeNull();
        expect(liveList.devices[0]?.invitation).toBe(unrestrictedInv.invitation);
      }

      // Past the 5-minute persist interval: next touch writes metadata once; devices.json stays untouched.
      clock += DEVICE_LAST_SEEN_PERSIST_INTERVAL_MS;
      registry.touch(unrestrictedId.device);
      const afterIntervalIso = new Date(clock).toISOString();
      expect(readFileSync(path, 'utf8')).toBe(devicesAfterPair);
      expect(
        JSON.parse(readFileSync(metaPath, 'utf8')).devices[unrestrictedId.device]
          .lastSeenAt,
      ).toBe(afterIntervalIso);

      // Disconnect 10 seconds later: still throttled on disk, but flush() persists it for restart.
      clock += 10_000;
      registry.detach(unrestrictedId.device, 'sock-1');
      const afterDetachIso = new Date(clock).toISOString();
      expect(
        JSON.parse(readFileSync(metaPath, 'utf8')).devices[unrestrictedId.device]
          .lastSeenAt,
      ).toBe(afterIntervalIso);
      registry.flush();
      expect(readFileSync(path, 'utf8')).toBe(devicesAfterPair);
      expect(
        JSON.parse(readFileSync(metaPath, 'utf8')).devices[unrestrictedId.device]
          .lastSeenAt,
      ).toBe(afterDetachIso);
      expect(
        Legacy070DeviceFileSchema.safeParse(JSON.parse(readFileSync(path, 'utf8')))
          .success,
      ).toBe(true);

      // Reloading preserves lastSeenAt and invitation from metadata file.
      const reloaded = new DeviceRegistry(
        path,
        { write: () => {} },
        () => true,
        () => clock,
      );
      const listed = reloaded.list('desk');
      expect(listed.status).toBe('read');
      if (listed.status === 'read') {
        expect(listed.devices[0]).toMatchObject({
          device: unrestrictedId.device,
          connected: false,
          lastSeenAt: afterDetachIso,
          permissions: null,
          invitation: unrestrictedInv.invitation,
        });
      }

      // Corrupting device-metadata.json NEVER breaks admission or devices.json.
      writeFileSync(metaPath, '{damaged-metadata');
      const withBrokenMeta = new DeviceRegistry(
        path,
        { write: () => {} },
        () => true,
        () => clock,
      );
      expect(withBrokenMeta.admit(unrestrictedId.device, KEY_UNIT, {})).toEqual({
        ok: true,
        paired: false,
      });
      const listedBroken = withBrokenMeta.list('desk');
      expect(listedBroken.status).toBe('read');
      if (listedBroken.status === 'read') {
        expect(listedBroken.devices[0]).toMatchObject({
          device: unrestrictedId.device,
          lastSeenAt: null,
          permissions: null,
        });
        expect(listedBroken.devices[0]?.invitation).toBeUndefined();
      }

      // Pairing a restricted device writes `permissions` into devices.json so 0.70.0 refuses it fail-closed.
      const restrictedInv = withBrokenMeta.invite('desk', [], [], {
        permissions: ['read'],
      });
      expect(restrictedInv.status).toBe('invited');
      if (restrictedInv.status !== 'invited') return;
      const restrictedId = makeDeviceIdentity();
      expect(
        withBrokenMeta.admit(restrictedId.device, KEY_A, {
          pairing: {
            code: restrictedInv.code,
            name: 'ReadOnly',
            publicKey: restrictedId.publicKey,
            signature: restrictedId.sign(restrictedInv.code),
          },
        }),
      ).toEqual({ ok: true, paired: true });
      const rawRestrictedDevices = JSON.parse(readFileSync(path, 'utf8'));
      expect(Legacy070DeviceFileSchema.safeParse(rawRestrictedDevices).success).toBe(
        false,
      );
      expect(rawRestrictedDevices.devices[1]).toMatchObject({
        id: restrictedId.device,
        permissions: ['read'],
      });
      expect('lastSeenAt' in rawRestrictedDevices.devices[1]).toBe(false);
      expect('invitation' in rawRestrictedDevices.devices[1]).toBe(false);
    } finally {
      rmSync(root, { recursive: true, force: true });
    }
  });

  test('legacy devices.json without metadata file loads lastSeenAt as null and never modifies devices.json on connect', () => {
    const root = mkdtempSync(join(tmpdir(), 'wire-last-seen-legacy-'));
    try {
      const path = join(root, 'devices.json');
      const metaPath = deviceMetadataPath(path);
      const original = JSON.stringify({
        version: 1,
        devices: [
          {
            id: 'device-legacy01',
            name: 'Old Phone',
            invitedBy: 'desk',
            nodes: ['desk'],
            tokenSha256: sha256(KEY_UNIT),
            pairedAt: '2026-12-20T08:00:00.000Z',
          },
        ],
      });
      writeFileSync(path, original);
      const clock = Date.parse('2026-12-30T12:00:00.000Z');
      const registry = new DeviceRegistry(
        path,
        { write: () => {} },
        () => true,
        () => clock,
      );
      const before = registry.list('desk');
      expect(before.status).toBe('read');
      if (before.status === 'read') {
        expect(before.devices[0]).toMatchObject({
          device: 'device-legacy01',
          lastSeenAt: null,
          permissions: null,
        });
      }
      // First connection writes lastSeenAt into device-metadata.json; devices.json stays untouched.
      registry.attach('device-legacy01', 'sock-legacy', () => {});
      expect(readFileSync(path, 'utf8')).toBe(original);
      expect(
        JSON.parse(readFileSync(metaPath, 'utf8')).devices['device-legacy01'].lastSeenAt,
      ).toBe('2026-12-30T12:00:00.000Z');
    } finally {
      rmSync(root, { recursive: true, force: true });
    }
  });
});

describe('device permission sets and lastSeenAt end-to-end through broker and agent', () => {
  test('read-only phone reads and streams while write/custom operations are refused; unrestricted and custom phones behave as declared; lastSeenAt and permissions survive broker restart', async () => {
    const stand = await deviceStand({
      devices: [
        { kind: 'service-read' },
        { kind: 'operation', operation: 'rename' },
        { kind: 'operation', operation: 'erase', permission: 'admin' },
      ],
    });
    const openedPhones: Phone[] = [];
    try {
      // 1. Invite read-only phone ("только смотреть")
      const readOnlyInv = await stand.invite(undefined, ['read']);
      const readOnlyPhone = await phone(stand.port, readOnlyInv.pairing, KEY_A);
      openedPhones.push(readOnlyPhone);
      expect(readOnlyPhone.welcomed).toBe(true);

      // 2. Invite unrestricted phone (no permissions specified -> full existing behavior)
      const fullInv = await stand.invite();
      const fullPhone = await phone(stand.port, fullInv.pairing, KEY_B);
      openedPhones.push(fullPhone);
      expect(fullPhone.welcomed).toBe(true);

      // 3. Invite custom permission phone (read + admin, without write)
      const adminInv = await stand.invite(undefined, ['read', 'admin']);
      const adminPhone = await phone(stand.port, adminInv.pairing, KEY_C);
      openedPhones.push(adminPhone);
      expect(adminPhone.welcomed).toBe(true);

      // Read-only phone: unary read succeeds
      const readRes = await callDevice(readOnlyPhone, 'desk', 'owner.board', 'text');
      expect(readRes.status).toBe('response');
      if (readRes.status === 'response') expect(readRes.httpStatus).toBe(200);

      // Read-only phone: read stream succeeds
      const readStream = await openDeviceStream(
        readOnlyPhone,
        'desk',
        'owner.board',
        'ticks',
      );
      expect(readStream.admission.accepted).toBe(true);
      expect(await until(() => readStream.chunks.length > 0)).toBe(true);
      expect(readStream.heads[0]?.status).toBe(200);
      await readOnlyPhone.client.request(
        'stream:cancel',
        { streamId: readStream.streamId, from: readOnlyPhone.device, reason: 'done' },
        REQUEST_TIMEOUT,
      );

      // Read-only phone: write operation (`rename`) is refused before reaching owner
      const callsBefore = stand.calls.length;
      const writeDenied = await callDevice(
        readOnlyPhone,
        'desk',
        'owner.board',
        'rename',
        { payload: '{"name":"new"}' },
      );
      expect(writeDenied).toMatchObject({
        status: 'failure',
        code: 'denied',
        refusal: 'policy',
        delivery: 'not-dispatched',
      });
      // Read-only phone: custom permission operation (`erase` -> 'admin') is refused
      const adminDenied = await callDevice(readOnlyPhone, 'desk', 'owner.board', 'erase');
      expect(adminDenied).toMatchObject({
        status: 'failure',
        code: 'denied',
        refusal: 'policy',
        delivery: 'not-dispatched',
      });
      // Forgery attempt: read-only phone trying to stamp `devicePermissions: ['read', 'write']`
      const forgedUnary = await callDevice(
        readOnlyPhone,
        'desk',
        'owner.board',
        'rename',
        { devicePermissions: ['read', 'write'] },
      );
      expect(forgedUnary).toMatchObject({
        status: 'failure',
        code: 'denied',
        refusal: 'policy',
        delivery: 'not-dispatched',
      });
      const forgedStream = await openDeviceStream(
        readOnlyPhone,
        'desk',
        'owner.board',
        'ticks',
        { devicePermissions: ['read', 'write'] },
      );
      expect(forgedStream.admission).toMatchObject({
        accepted: false,
        failure: 'denied',
        refusal: 'policy',
      });
      expect(stand.calls.length).toBe(callsBefore);

      // Unrestricted phone: read, write, AND custom-permission operations all succeed
      for (const op of ['text', 'rename', 'erase'] as const) {
        const res = await callDevice(fullPhone, 'desk', 'owner.board', op);
        expect(res.status).toBe('response');
        if (res.status === 'response') expect(res.httpStatus).toBe(200);
      }

      // Custom phone (`['read', 'admin']`): read + erase succeed, rename is refused
      const customRead = await callDevice(adminPhone, 'desk', 'owner.board', 'text');
      expect(customRead.status).toBe('response');
      const customAdmin = await callDevice(adminPhone, 'desk', 'owner.board', 'erase');
      expect(customAdmin.status).toBe('response');
      const customWriteDenied = await callDevice(
        adminPhone,
        'desk',
        'owner.board',
        'rename',
      );
      expect(customWriteDenied).toMatchObject({
        status: 'failure',
        code: 'denied',
        refusal: 'policy',
        delivery: 'not-dispatched',
      });

      // Disconnect all phones, verify list before AND after broker restart
      for (const p of openedPhones) p.close();
      expect(
        await until(async () =>
          (await stand.wire.devices.list()).devices.every((row) => !row.connected),
        ),
      ).toBe(true);

      const beforeRestart = await stand.wire.devices.list();
      const readOnlyBefore = beforeRestart.devices.find(
        (d) => d.device === readOnlyPhone.device,
      );
      const fullBefore = beforeRestart.devices.find((d) => d.device === fullPhone.device);
      expect(readOnlyBefore?.lastSeenAt).toBeString();
      expect(readOnlyBefore?.permissions).toEqual(['read']);
      expect(fullBefore?.lastSeenAt).toBeString();
      expect(fullBefore?.permissions).toBeNull();

      // Restart broker: lastSeenAt and permissions must survive while devices stay offline
      await stand.restartBroker();
      const afterRestart = await stand.wire.devices.list();
      const readOnlyAfter = afterRestart.devices.find(
        (d) => d.device === readOnlyPhone.device,
      );
      const fullAfter = afterRestart.devices.find((d) => d.device === fullPhone.device);
      expect(readOnlyAfter).toMatchObject({
        device: readOnlyPhone.device,
        connected: false,
        lastSeenAt: readOnlyBefore?.lastSeenAt,
        permissions: ['read'],
      });
      expect(readOnlyAfter?.brokers[0]).toMatchObject({
        lane: 'primary',
        paired: true,
        connected: false,
        lastSeenAt: readOnlyBefore?.lastSeenAt,
        permissions: ['read'],
      });
      expect(fullAfter).toMatchObject({
        device: fullPhone.device,
        connected: false,
        lastSeenAt: fullBefore?.lastSeenAt,
        permissions: null,
      });

      // Reconnect read-only phone after broker restart: restrictions remain enforced
      const reconnected = await phone(stand.port, readOnlyInv.pairing, KEY_A, {
        pair: false,
        identity: readOnlyPhone.identity,
      });
      openedPhones.push(reconnected);
      expect(reconnected.welcomed).toBe(true);
      const postRestartRead = await callDevice(
        reconnected,
        'desk',
        'owner.board',
        'text',
      );
      expect(postRestartRead.status).toBe('response');
      const postRestartWrite = await callDevice(
        reconnected,
        'desk',
        'owner.board',
        'rename',
      );
      expect(postRestartWrite).toMatchObject({
        status: 'failure',
        code: 'denied',
        refusal: 'policy',
        delivery: 'not-dispatched',
      });

      // CLI output: invite --allow and list print permissions and last seen
      const env = { ...process.env, STITCHWIRE_AGENT_SOCKET: stand.desk.socketPath };
      const cliList = await runCli(['device', 'list'], env);
      expect(cliList.exitCode).toBe(0);
      expect(cliList.stdout).toContain('allow read');
      expect(cliList.stdout).toContain('last seen ');
      expect(cliList.stdout).toContain('full');

      const cliInvite = await runCli(
        [
          'device',
          'invite',
          '--url',
          `http://127.0.0.1:${stand.port}`,
          '--allow',
          'read',
          '--json',
        ],
        env,
      );
      expect(cliInvite.exitCode).toBe(0);
      const invitedJson = LocalDeviceInviteSchema.parse(JSON.parse(cliInvite.stdout));
      expect(invitedJson.status).toBe('invited');
      if (invitedJson.status !== 'invited') return;
      const cliPhone = await phone(
        stand.port,
        readPairing(invitedJson.link),
        'phone-cli-allow'.padEnd(43, 'z'),
      );
      openedPhones.push(cliPhone);
      const cliWriteDenied = await callDevice(cliPhone, 'desk', 'owner.board', 'rename');
      expect(cliWriteDenied).toMatchObject({
        status: 'failure',
        code: 'denied',
        refusal: 'policy',
        delivery: 'not-dispatched',
      });
    } finally {
      for (const p of openedPhones) p.close();
      await stand.stop();
    }
  });

  test('restricted device fails closed against a protocol-1 target while unrestricted device stays compatible', async () => {
    const root = mkdtempSync(join(tmpdir(), 'wire-device-p1-'));
    const port = freePort();
    const deskToken = 'desk-p1-token'.padEnd(40, 'd');
    const legacyToken = 'legacy-p1-token'.padEnd(40, 'l');
    const broker = await startBroker(
      BrokerConfigSchema.parse({
        port,
        auditPath: join(root, 'audit.jsonl'),
        nodes: [
          { id: 'desk', tokenSha256s: [sha256(deskToken)], zone: 'inner' },
          { id: 'legacy', tokenSha256s: [sha256(legacyToken)], zone: 'inner' },
        ],
      }),
    );
    const desk = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'desk',
        brokers: brokerLane(port, deskToken),
        agentSocket: join(root, 'desk.sock'),
      }),
    );
    const seenServiceInvokes: ServiceRoute[] = [];
    const seenStreamInvokes: StreamInvoke[] = [];
    let legacyWelcomed = false;
    const legacy = createRealtimeClient(wireContract, {
      peers: { client: loadLanePeer },
      url: `http://127.0.0.1:${port}`,
      auth: () => ({
        nodeId: 'legacy',
        token: legacyToken,
        serves: true,
        version: '0.70.0',
        protocolVersion: 1,
      }),
      withCredentials: false,
      transports: ['websocket'],
      onRejected: () => {},
      onConnectError: () => {},
    });
    legacy.on('broker:welcome', () => {
      legacyWelcomed = true;
    });
    legacy.on('service:invoke', (call) => {
      seenServiceInvokes.push(call);
      legacy.emit('service:result', {
        id: call.id,
        from: 'legacy',
        outcome: {
          status: 'response',
          delivery: 'received',
          httpStatus: 200,
          payload: JSON.stringify({ hasDevicePermissions: 'devicePermissions' in call }),
        },
      });
    });
    legacy.on('stream:invoke', (invoke) => {
      seenStreamInvokes.push(invoke);
      legacy.emit(
        'stream:end',
        {
          streamId: invoke.open.streamId,
          from: 'legacy',
          lastSeq: -1,
          code: 0,
          reason: 'completed',
          cursor: null,
        },
        () => {},
      );
    });
    legacy.connect();
    const phones: Phone[] = [];
    try {
      await waitConnected(desk);
      expect(await until(() => legacyWelcomed)).toBe(true);
      const wire = createWireClient({ socketPath: desk.socketPath });
      try {
        const restrictedInv = await wire.devices.invite({
          url: `http://127.0.0.1:${port}`,
          nodes: ['legacy'],
          permissions: ['read'],
        });
        expect(restrictedInv.status).toBe('invited');
        if (restrictedInv.status !== 'invited') return;

        const restrictedPhone = await phone(
          port,
          readPairing(restrictedInv.link),
          'phone-p1-restricted'.padEnd(43, 'p'),
        );
        phones.push(restrictedPhone);

        // Both unary call and stream open to protocol-1 target fail closed at the broker
        const callRes = await callDevice(
          restrictedPhone,
          'legacy',
          'owner.board',
          'text',
        );
        expect(callRes).toMatchObject({
          status: 'failure',
          code: 'denied',
          refusal: 'policy',
          delivery: 'not-dispatched',
        });
        const streamRes = await openDeviceStream(
          restrictedPhone,
          'legacy',
          'owner.board',
          'ticks',
        );
        expect(streamRes.admission).toMatchObject({
          accepted: false,
          failure: 'denied',
          refusal: 'policy',
        });
        expect(seenServiceInvokes).toHaveLength(0);
        expect(seenStreamInvokes).toHaveLength(0);

        // Unrestricted device still reaches the protocol-1 target without `devicePermissions`
        const fullInv = await wire.devices.invite({
          url: `http://127.0.0.1:${port}`,
          nodes: ['legacy'],
        });
        expect(fullInv.status).toBe('invited');
        if (fullInv.status !== 'invited') return;
        const fullPhone = await phone(
          port,
          readPairing(fullInv.link),
          'phone-p1-unrestricted'.padEnd(43, 'q'),
        );
        phones.push(fullPhone);
        const fullCallRes = await callDevice(fullPhone, 'legacy', 'owner.board', 'text');
        expect(fullCallRes).toMatchObject({
          status: 'response',
          httpStatus: 200,
          payload: JSON.stringify({ hasDevicePermissions: false }),
        });
        expect(seenServiceInvokes).toHaveLength(1);
      } finally {
        wire.close();
      }
    } finally {
      for (const p of phones) p.close();
      legacy.disconnect();
      await desk.stop();
      await broker.stop();
      rmSync(root, { recursive: true, force: true });
    }
  });

  test('NodeDevices merges latest lastSeenAt across brokers and preserves permissions on forDevice invites', async () => {
    const invitedPayloads: DeviceInvite[] = [];
    const laneA = {
      endpoint: { id: 'a', url: 'https://broker-a.example' },
      agent: {
        connected: true,
        inviteDevice: async () => ({
          status: 'refused' as const,
          detail: 'already paired',
        }),
        listDevices: async () => ({
          status: 'read' as const,
          devices: [
            {
              device: 'device-0123456789abcdef0123',
              name: 'Pocket',
              nodes: ['desk'],
              pairedAt: '2026-12-30T08:00:00.000Z',
              connected: false,
              lastSeenAt: '2026-12-30T09:00:00.000Z',
              permissions: ['read'],
            },
          ],
        }),
        revokeDevice: async () => ({ status: 'unknown' as const }),
      },
    };
    const laneB = {
      endpoint: { id: 'b', url: 'https://broker-b.example' },
      agent: {
        connected: true,
        inviteDevice: async (payload: DeviceInvite) => {
          invitedPayloads.push(payload);
          return {
            status: 'invited' as const,
            invitation: payload.invitation ?? 'invite-00000000000000000001',
            code: 'a'.repeat(22),
            expiresAt: '2026-12-30T11:00:00.000Z',
            listens: ['https://broker-b.example'],
          };
        },
        listDevices: async () => ({
          status: 'read' as const,
          devices: [],
        }),
        revokeDevice: async () => ({ status: 'unknown' as const }),
      },
    };
    const nodeDevices = new NodeDevices('desk', [laneA, laneB]);

    // Adding broker B for an existing read-only device preserves `['read']` automatically
    const addB = await nodeDevices.invite({ forDevice: 'device-0123456789abcdef0123' });
    expect(addB.status).toBe('invited');
    expect(invitedPayloads).toHaveLength(1);
    expect(invitedPayloads[0]?.permissions).toEqual(['read']);

    // Attempting to widen permissions on `forDevice` (either to wider array or explicit `null`) is refused
    const widen = await nodeDevices.invite({
      forDevice: 'device-0123456789abcdef0123',
      permissions: ['read', 'write'],
    });
    expect(widen.status).toBe('unavailable');
    const widenToFull = await nodeDevices.invite({
      forDevice: 'device-0123456789abcdef0123',
      permissions: null,
    });
    expect(widenToFull.status).toBe('unavailable');

    // When NO connected broker holds `forDevice`, `pairedAt` alone MUST refuse unless permissions are explicit
    const offlineOnly = new NodeDevices('desk', [laneB]);
    const silentRefused = await offlineOnly.invite({
      forDevice: 'device-0123456789abcdef0123',
      pairedAt: '2026-12-30T08:00:00.000Z',
    });
    expect(silentRefused.status).toBe('unavailable');

    // Explicit `permissions: ['read']` succeeds when holding broker is offline
    const silentRestricted = await offlineOnly.invite({
      forDevice: 'device-0123456789abcdef0123',
      pairedAt: '2026-12-30T08:00:00.000Z',
      permissions: ['read'],
    });
    expect(silentRestricted.status).toBe('invited');
    expect(invitedPayloads[1]?.permissions).toEqual(['read']);

    // Explicit `permissions: null` (full access) succeeds when holding broker is offline
    const silentFull = await offlineOnly.invite({
      forDevice: 'device-0123456789abcdef0123',
      pairedAt: '2026-12-30T08:00:00.000Z',
      permissions: null,
    });
    expect(silentFull.status).toBe('invited');
    expect(invitedPayloads[2]?.permissions).toBeUndefined();

    // Multi-broker list picks the latest lastSeenAt across brokers
    const bothBrokers = new NodeDevices('desk', [
      laneA,
      {
        endpoint: { id: 'b', url: 'https://broker-b.example' },
        agent: {
          connected: true,
          inviteDevice: async () => ({ status: 'refused' as const, detail: 'unused' }),
          listDevices: async () => ({
            status: 'read' as const,
            devices: [
              {
                device: 'device-0123456789abcdef0123',
                name: 'Pocket',
                nodes: ['desk'],
                pairedAt: '2026-12-30T08:05:00.000Z',
                connected: true,
                lastSeenAt: '2026-12-30T10:30:00.000Z',
                permissions: ['read'],
              },
            ],
          }),
          revokeDevice: async () => ({ status: 'unknown' as const }),
        },
      },
    ]);
    const listed = await bothBrokers.list();
    expect(listed.devices).toHaveLength(1);
    expect(listed.devices[0]).toMatchObject({
      device: 'device-0123456789abcdef0123',
      pairedAt: '2026-12-30T08:00:00.000Z',
      lastSeenAt: '2026-12-30T10:30:00.000Z',
      connected: true,
      permissions: ['read'],
    });
    expect(listed.devices[0]?.brokers).toEqual([
      {
        lane: 'a',
        paired: true,
        connected: false,
        pairedAt: '2026-12-30T08:00:00.000Z',
        lastSeenAt: '2026-12-30T09:00:00.000Z',
        permissions: ['read'],
      },
      {
        lane: 'b',
        paired: true,
        connected: true,
        pairedAt: '2026-12-30T08:05:00.000Z',
        lastSeenAt: '2026-12-30T10:30:00.000Z',
        permissions: ['read'],
      },
    ]);
  });
});
