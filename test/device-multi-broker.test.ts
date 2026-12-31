/**
 * Multi-broker device resilience, cryptographic key-derived device identity, `forDevice` /
 * `add(link:)`, durable local revocation while a broker is silent, legacy v1 access continuity,
 * and silent-server failover (TCP blackhole <= 10 s, killed broker <= 3 s).
 */

import { afterEach, describe, expect, setDefaultTimeout, test } from 'bun:test';
import {
  mkdirSync,
  mkdtempSync,
  readFileSync,
  rmSync,
  statSync,
  writeFileSync,
} from 'node:fs';
import { createConnection, createServer, type Socket } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { bindUnixSocket } from 'stitchkit/files';
import { defineOpaqueToken } from 'stitchkit/server';
import { z } from 'zod';
import {
  DEVICE_PAIRING_LINK_PREFIX,
  type DeviceInviteAck,
} from '../packages/contracts/src/device/contracts.ts';
import { createWireClient } from '../packages/local-client/src/client.ts';
import {
  createServiceIngress,
  serviceCaller,
} from '../packages/local-client/src/ingress.ts';
import { startBroker } from '../packages/runtime/src/broker/runtime.ts';
import { BrokerConfigSchema } from '../packages/runtime/src/config/broker.ts';
import { sha256 } from '../packages/runtime/src/config/io.ts';
import { NodeConfigSchema } from '../packages/runtime/src/config/node.ts';
import { startAgent } from '../packages/runtime/src/node/agent-application.ts';
import { NodeDevices } from '../packages/runtime/src/node/devices.ts';
import { revokedDevicesPath } from '../packages/runtime/src/node/revoked-devices.ts';
import { makeDeviceIdentity, phone, readPairingLink } from './device-stand.ts';
import { freePort, until, waitConnected } from './support.ts';
import { buildSwiftDriverFirst, hasSwift, swiftDriverBinary } from './swift-driver.ts';

setDefaultTimeout(30_000);

const DESK_TOKEN = 'desk-multi'.padEnd(40, 'd');
const DEVICE_KEY = defineOpaqueToken();

const cleanups: Array<() => Promise<unknown> | unknown> = [];
const tempDirs: string[] = [];

afterEach(async () => {
  while (cleanups.length > 0) {
    const fn = cleanups.pop();
    try {
      await fn?.();
    } catch {
      // Best-effort cleanup.
    }
  }
  while (tempDirs.length > 0) {
    const dir = tempDirs.pop();
    if (dir !== undefined) rmSync(dir, { recursive: true, force: true });
  }
});

function makeTempDir(prefix: string): string {
  const dir = mkdtempSync(join(tmpdir(), prefix));
  tempDirs.push(dir);
  return dir;
}

const LineSchema = z.record(z.string(), z.unknown());
type Line = z.infer<typeof LineSchema>;

function driveSwift(binary: string, vault: string) {
  const child = Bun.spawn([binary, vault], {
    stdin: 'pipe',
    stdout: 'pipe',
    stderr: 'inherit',
  });
  const answers = new Map<unknown, (line: Line) => void>();
  const states: string[] = [];
  let last = 0;
  void (async () => {
    let rest = '';
    for await (const bytes of child.stdout.pipeThrough(new TextDecoderStream())) {
      const lines = (rest + bytes).split('\n');
      rest = lines.pop() ?? '';
      for (const raw of lines) {
        if (!raw.trim()) continue;
        const line = LineSchema.parse(JSON.parse(raw));
        if (typeof line.state === 'string') states.push(line.state);
        answers.get(line.id)?.(line);
      }
    }
  })();
  return {
    states,
    begin(command: Line): { id: number; answer: Promise<Line> } {
      last += 1;
      const id = last;
      const answer = new Promise<Line>((resolve) => answers.set(id, resolve));
      child.stdin.write(`${JSON.stringify({ id, ...command })}\n`);
      child.stdin.flush();
      return { id, answer };
    },
    ask(command: Line): Promise<Line> {
      return this.begin(command).answer;
    },
    async stop() {
      child.kill();
      await child.exited;
    },
  };
}

function makeOwnerService(root: string) {
  let writeExecutions = 0;
  let releaseSlowWrite: (() => void) | undefined;
  let slowWriteEntered = false;
  const descriptor = {
    service: 'owner.board',
    revision: 'r1',
    maxInflight: 8,
    operations: [
      {
        id: 'ping',
        path: '/ping',
        effect: 'read' as const,
        limits: { requestBytes: 4_096, responseBytes: 65_536, timeoutMs: 15_000 },
        response: { kind: 'unary' as const },
      },
      {
        id: 'slow-write',
        path: '/slow-write',
        effect: 'write' as const,
        limits: { requestBytes: 4_096, responseBytes: 65_536, timeoutMs: 15_000 },
        response: { kind: 'unary' as const },
      },
      {
        id: 'ticks',
        path: '/ticks',
        effect: 'read' as const,
        limits: { requestBytes: 4_096, responseBytes: 65_536, timeoutMs: 15_000 },
        response: { kind: 'stream' as const, lifetimeMs: 60_000, idleTimeoutMs: 0 },
      },
    ],
  };
  const socketPath = join(root, 'owner.board.sock');
  const descriptorPath = join(root, 'owner.board.desc.json');
  writeFileSync(descriptorPath, JSON.stringify(descriptor));
  const ingress = createServiceIngress({
    descriptor,
    handler: async (request) => {
      const caller = serviceCaller({ req: request });
      if (caller === undefined) return new Response(null, { status: 500 });
      if (caller.operation === 'ping') {
        return Response.json({ ok: true, caller: caller.caller });
      }
      if (caller.operation === 'slow-write') {
        writeExecutions += 1;
        slowWriteEntered = true;
        await new Promise<void>((resolve) => {
          releaseSlowWrite = resolve;
          request.signal.addEventListener('abort', () => resolve(), { once: true });
        });
        return Response.json({ written: writeExecutions });
      }
      let timer: ReturnType<typeof setInterval> | undefined;
      return new Response(
        new ReadableStream<Uint8Array>({
          start(controller) {
            let n = 0;
            const send = () =>
              controller.enqueue(
                new TextEncoder().encode(`${JSON.stringify({ tick: n++ })}\n`),
              );
            send();
            timer = setInterval(send, 50);
            request.signal.addEventListener('abort', () => clearInterval(timer), {
              once: true,
            });
          },
          cancel: () => clearInterval(timer),
        }),
        { headers: { 'content-type': 'application/x-ndjson' } },
      );
    },
  });
  const server = bindUnixSocket({ path: socketPath, mode: 0o600 }, (unix) =>
    Bun.serve({ unix, fetch: (req) => ingress(req) }),
  );
  cleanups.push(() => server.stop(true));
  const declPath = join(root, 'board.decl.json');
  writeFileSync(
    declPath,
    JSON.stringify({
      binding: {
        service: 'owner.board',
        descriptorPath,
        socketPath,
        endpointPath: '/invoke',
        maxInflight: 8,
        limits: { requestBytes: 4_096, responseBytes: 65_536, timeoutMs: 15_000 },
        streamLimits: { responseBytes: 1_048_576, lifetimeMs: 60_000 },
      },
      callers: [],
      devices: [{ kind: 'service-read' }, { kind: 'operation', operation: 'slow-write' }],
    }),
  );
  return {
    declPath,
    get writeExecutions() {
      return writeExecutions;
    },
    get slowWriteEntered() {
      return slowWriteEntered;
    },
    releaseSlowWrite: () => releaseSlowWrite?.(),
  };
}

function makeBrokerConfig(root: string, name: string, port: number) {
  const dir = join(root, `broker-${name}`);
  mkdirSync(dir, { recursive: true });
  return BrokerConfigSchema.parse({
    host: '0.0.0.0',
    port,
    auditPath: join(dir, 'audit.jsonl'),
    nodes: [{ id: 'desk', tokenSha256s: [sha256(DESK_TOKEN)], zone: 'inner' }],
    serviceNamespaces: { desk: ['owner.'] },
  });
}

function rewriteLinkBrokerUrls(link: string, urlsByBroker: string[][]): string {
  const parsed = readPairingLink(link);
  const rewritten = {
    ...parsed,
    brokers: parsed.brokers.map((broker, idx) => ({
      ...broker,
      urls: urlsByBroker[idx] ?? broker.urls,
    })),
  };
  return `${DEVICE_PAIRING_LINK_PREFIX}${Buffer.from(JSON.stringify(rewritten)).toString('base64url')}`;
}

buildSwiftDriverFirst();

describe('multi-broker devices: identity proof, forDevice, durable revocation, and failover', () => {
  test('forged device id, wrong key signature, and signature from another code are all refused without spending the invitation', async () => {
    const root = makeTempDir('sw-dev-proof-');
    const port = freePort();
    const service = makeOwnerService(root);
    const broker = await startBroker(makeBrokerConfig(root, 'a', port));
    cleanups.push(() => broker.stop());

    const agent = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'desk',
        agentSocket: join(root, 'desk.sock'),
        brokers: [
          {
            id: 'a',
            url: `http://127.0.0.1:${port}`,
            token: DESK_TOKEN,
            reconnect: { minDelayMs: 100, maxDelayMs: 300 },
          },
        ],
        services: {
          bindings: [],
          grants: [],
          namespaces: ['owner.'],
          descriptors: [service.declPath],
        },
      }),
      undefined,
      undefined,
      { legacyAgentSocket: null },
    );
    cleanups.push(() => agent.stop());
    await waitConnected(agent);

    const wire = createWireClient({ socketPath: agent.socketPath });
    cleanups.push(() => wire.close());

    const invited1 = await wire.devices.invite({ url: `http://127.0.0.1:${port}` });
    const invited2 = await wire.devices.invite({ url: `http://127.0.0.1:${port}` });
    if (invited1.status !== 'invited' || invited2.status !== 'invited') {
      throw new Error('invite failed');
    }
    const code1 = readPairingLink(invited1.link).brokers[0]?.code ?? '';
    const code2 = readPairingLink(invited2.link).brokers[0]?.code ?? '';

    const alice = makeDeviceIdentity();
    const bob = makeDeviceIdentity();
    const token = 'valid-device-token'.padEnd(43, 't');

    // 1. Device id claimed as Bob while presenting Alice's public key.
    const wrongKey = await phone(port, { code: code1 }, token, {
      identity: alice,
      deviceOverride: bob.device,
    });
    cleanups.push(() => wrongKey.close());
    expect(wrongKey.refused).toBe('pairing-refused');

    // 2. Alice's device id & public key, but signed with Bob's private key.
    const wrongSig = await phone(port, { code: code1 }, token, {
      identity: alice,
      signatureOverride: bob.sign(code1, alice.device),
    });
    cleanups.push(() => wrongSig.close());
    expect(wrongSig.refused).toBe('pairing-refused');

    // 3. Alice's key, but signature made over code2 instead of code1.
    const wrongCodeSig = await phone(port, { code: code1 }, token, {
      identity: alice,
      signatureOverride: alice.sign(code2, alice.device),
    });
    cleanups.push(() => wrongCodeSig.close());
    expect(wrongCodeSig.refused).toBe('pairing-refused');

    // Invitation code1 must still be unspent and accept Alice's real proof.
    const valid = await phone(port, { code: code1 }, token, { identity: alice });
    cleanups.push(() => valid.close());
    expect(valid.welcomed).toBe(true);
  });

  test('forDevice invitation refuses another phone and preserves original pairedAt on the new broker', async () => {
    const root = makeTempDir('sw-dev-fordev-');
    const portA = freePort();
    const portB = freePort();
    const service = makeOwnerService(root);
    const brokerA = await startBroker(makeBrokerConfig(root, 'a', portA));
    const brokerB = await startBroker(makeBrokerConfig(root, 'b', portB));
    cleanups.push(() => brokerA.stop());
    cleanups.push(() => brokerB.stop());

    const agent = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'desk',
        agentSocket: join(root, 'desk.sock'),
        brokers: [
          { id: 'a', url: `http://127.0.0.1:${portA}`, token: DESK_TOKEN },
          { id: 'b', url: `http://127.0.0.1:${portB}`, token: DESK_TOKEN },
        ],
        services: {
          bindings: [],
          grants: [],
          namespaces: ['owner.'],
          descriptors: [service.declPath],
        },
      }),
      undefined,
      undefined,
      { legacyAgentSocket: null },
    );
    cleanups.push(() => agent.stop());
    await waitConnected(agent);

    const wire = createWireClient({ socketPath: agent.socketPath });
    cleanups.push(() => wire.close());

    const target = makeDeviceIdentity();
    const intruder = makeDeviceIdentity();
    const origPairedAt = '2026-02-01T12:34:56.000Z';

    const inv = await wire.devices.invite({
      lane: 'b',
      url: `http://127.0.0.1:${portB}`,
      forDevice: target.device,
      pairedAt: origPairedAt,
      permissions: null,
    });
    if (inv.status !== 'invited') throw new Error(JSON.stringify(inv));
    const codeB = readPairingLink(inv.link).brokers[0]?.code ?? '';

    const blocked = await phone(
      portB,
      { code: codeB },
      'intruder-token'.padEnd(43, 'i'),
      {
        identity: intruder,
      },
    );
    cleanups.push(() => blocked.close());
    expect(blocked.refused).toBe('pairing-refused');

    const admitted = await phone(portB, { code: codeB }, 'target-token'.padEnd(43, 'g'), {
      identity: target,
    });
    cleanups.push(() => admitted.close());
    expect(admitted.welcomed).toBe(true);

    const listed = await wire.devices.list();
    expect(listed.devices).toEqual([
      expect.objectContaining({
        device: target.device,
        pairedAt: origPairedAt,
        brokers: [
          expect.objectContaining({ lane: 'a', paired: false, connected: false }),
          expect.objectContaining({
            lane: 'b',
            paired: true,
            connected: true,
            pairedAt: origPairedAt,
          }),
        ],
      }),
    ]);
  });

  test('revoking while one broker is silent blocks the device locally immediately, survives agent restart, and revokes on the broker automatically when it returns', async () => {
    const root = makeTempDir('sw-dev-revoke-');
    const portA = freePort();
    const portB = freePort();
    const service = makeOwnerService(root);
    const cfgA = makeBrokerConfig(root, 'a', portA);
    const cfgB = makeBrokerConfig(root, 'b', portB);
    const brokerA = await startBroker(cfgA);
    let brokerB = await startBroker(cfgB);
    let bStopped = false;
    cleanups.push(() => brokerA.stop());
    cleanups.push(async () => {
      if (!bStopped) await brokerB.stop();
    });

    const nodeCfg = NodeConfigSchema.parse({
      nodeId: 'desk',
      agentSocket: join(root, 'desk.sock'),
      brokers: [
        {
          id: 'a',
          url: `http://127.0.0.1:${portA}`,
          token: DESK_TOKEN,
          reconnect: { minDelayMs: 100, maxDelayMs: 250 },
        },
        {
          id: 'b',
          url: `http://127.0.0.1:${portB}`,
          token: DESK_TOKEN,
          reconnect: { minDelayMs: 100, maxDelayMs: 250 },
        },
      ],
      services: {
        bindings: [],
        grants: [],
        namespaces: ['owner.'],
        descriptors: [service.declPath],
      },
    });
    let agent = await startAgent(nodeCfg, undefined, undefined, {
      legacyAgentSocket: null,
    });
    let agentStopped = false;
    cleanups.push(async () => {
      if (!agentStopped) await agent.stop();
    });
    expect(
      await until(async () => {
        const st = await agent.status();
        return st.lanes.every((l) => l.connected);
      }, 5_000),
    ).toBe(true);

    const wire = createWireClient({ socketPath: agent.socketPath });
    cleanups.push(() => wire.close());

    // Invite on both brokers and pair the same Ed25519 device on both.
    const invA = await wire.devices.invite({
      lane: 'a',
      url: `http://127.0.0.1:${portA}`,
    });
    const invB = await wire.devices.invite({
      lane: 'b',
      url: `http://127.0.0.1:${portB}`,
    });
    if (invA.status !== 'invited' || invB.status !== 'invited')
      throw new Error('invite failed');
    const codeA = readPairingLink(invA.link).brokers[0]?.code ?? '';
    const codeB = readPairingLink(invB.link).brokers[0]?.code ?? '';
    const id = makeDeviceIdentity();
    const tokenA = 'token-for-a'.padEnd(43, 'a');
    const tokenB = 'token-for-b'.padEnd(43, 'b');
    const phoneA = await phone(portA, { code: codeA }, tokenA, { identity: id });
    const phoneB = await phone(portB, { code: codeB }, tokenB, { identity: id });
    cleanups.push(() => phoneA.close());
    cleanups.push(() => phoneB.close());
    expect(phoneA.welcomed && phoneB.welcomed).toBe(true);

    // Take broker B offline, then revoke the device.
    phoneB.close();
    await brokerB.stop();
    bStopped = true;
    expect(
      await until(async () => {
        const st = await agent.status();
        return st.lanes.find((l) => l.id === 'b')?.connected === false;
      }, 5_000),
    ).toBe(true);

    // Verify `desk` rejects calls locally while broker B is pending — even over broker A which
    // has not revoked the device yet — and keeps rejecting after an agent restart.
    const revPendingOnly = await wire.devices.revoke({ device: id.device, lane: 'b' });
    expect(revPendingOnly).toEqual({
      status: 'revoked',
      revoked: [],
      pending: [expect.objectContaining({ lane: 'b', reason: 'offline' })],
    });
    const callWhilePending = async () => {
      const callId = crypto.randomUUID();
      const answered = Promise.withResolvers<Record<string, unknown>>();
      const off = phoneA.client.on('service:result', (res) => {
        if (res.id === callId) answered.resolve(res.outcome);
      });
      phoneA.client.emit('service:call', {
        id: callId,
        from: id.device,
        to: 'desk',
        device: true,
        service: 'owner.board',
        operation: 'ping',
        payload: '{}',
        timeoutMs: 5_000,
      });
      return answered.promise.finally(off);
    };
    expect(await callWhilePending()).toMatchObject({
      status: 'failure',
      code: 'denied',
      refusal: 'policy',
      delivery: 'not-dispatched',
    });

    // Verify durable pending file exists with mode 0600 and survives agent restart.
    const pendingFile = revokedDevicesPath(agent.socketPath);
    expect(statSync(pendingFile).mode & 0o777).toBe(0o600);
    expect(readFileSync(pendingFile, 'utf8')).toContain(id.device);

    // Restart the agent while broker B is STILL dead: pending revocation persists and `desk` still
    // rejects calls from the device over broker A even after restart.
    wire.close();
    await agent.stop();
    agentStopped = true;
    agent = await startAgent(nodeCfg, undefined, undefined, { legacyAgentSocket: null });
    agentStopped = false;
    expect(
      await until(
        async () =>
          (await agent.status()).lanes.find((l) => l.id === 'a')?.connected === true,
        5_000,
      ),
    ).toBe(true);
    expect(await callWhilePending()).toMatchObject({
      status: 'failure',
      code: 'denied',
      refusal: 'policy',
      delivery: 'not-dispatched',
    });

    // Now revoke on all brokers (revokes A immediately, keeps B queued).
    const wireAfterRestart = createWireClient({ socketPath: agent.socketPath });
    cleanups.push(() => wireAfterRestart.close());
    const rev = await wireAfterRestart.devices.revoke({ device: id.device });
    expect(rev).toEqual({
      status: 'revoked',
      revoked: ['a'],
      pending: [expect.objectContaining({ lane: 'b', reason: 'offline' })],
    });
    expect(await until(() => phoneA.refused === 'unknown-device', 3_000)).toBe(true);

    // Bring broker B back up: the restarted agent reconnects and delivers `device:revoke` on connect.
    brokerB = await startBroker(cfgB);
    bStopped = false;
    expect(
      await until(async () => {
        const st = await agent.status();
        return st.lanes.find((l) => l.id === 'b')?.connected === true;
      }, 5_000),
    ).toBe(true);

    // Wait until the agent flushed the pending revocation to broker B and cleared its pending file.
    expect(
      await until(() => !readFileSync(pendingFile, 'utf8').includes(id.device), 5_000),
    ).toBe(true);

    // Now the revoked phone is refused by broker B too.
    const retryB = await phone(portB, { code: codeB }, tokenB, {
      pair: false,
      identity: id,
    });
    cleanups.push(() => retryB.close());
    expect(retryB.refused).toBe('unknown-device');
  });

  test('new node refuses to build a v2 link from a legacy v1 broker and tells the operator to update the broker', async () => {
    const revoked: string[] = [];
    const devices = new NodeDevices('desk', [
      {
        endpoint: { id: 'legacy', url: 'https://legacy.example.com' },
        agent: {
          connected: true,
          inviteDevice: async (): Promise<DeviceInviteAck> => ({
            status: 'invited',
            device: 'device-11111111111111111111',
            code: 'A'.repeat(22),
            expiresAt: new Date(Date.now() + 60_000).toISOString(),
            listens: [],
          }),
          listDevices: async () => ({ status: 'read', devices: [] }),
          revokeDevice: async (id) => {
            revoked.push(id);
            return { status: 'revoked' };
          },
        },
      },
    ]);
    const result = await devices.invite({});
    expect(result).toEqual({
      status: 'unavailable',
      unanswered: [
        {
          lane: 'legacy',
          reason: 'refused',
          detail:
            'this broker is older than multi-broker invitations: update the broker first',
        },
      ],
    });
    expect(revoked).toEqual(['device-11111111111111111111']);
  });

  test.skipIf(!hasSwift)(
    'legacy v1 device access (single broker, no Ed25519 identityKey) keeps working after upgrading broker, node, and Swift client',
    async () => {
      const root = makeTempDir('sw-dev-v1compat-');
      const vault = join(root, 'vault');
      mkdirSync(vault);
      const port = freePort();
      const service = makeOwnerService(root);
      const cfg = makeBrokerConfig(root, 'a', port);

      // Seed a legacy v1 `devices.json` (random device id, no `invitation` field) BEFORE starting broker.
      const legacyDeviceId = 'device-0123456789abcdef0123';
      const legacyToken = 'legacy-v1-token'.padEnd(43, 'v');
      writeFileSync(
        join(root, 'broker-a', 'devices.json'),
        JSON.stringify({
          version: 1,
          devices: [
            {
              id: legacyDeviceId,
              name: 'OldPhone',
              invitedBy: 'desk',
              nodes: ['desk'],
              tokenSha256: DEVICE_KEY.hash(legacyToken),
              pairedAt: '2026-01-01T00:00:00.000Z',
            },
          ],
        }),
        { mode: 0o600 },
      );

      // Seed a legacy v1 `WireAccess` in the Swift vault (no `identityKey`, no `deviceName`).
      writeFileSync(
        join(vault, 'access'),
        JSON.stringify({
          brokers: [
            {
              urls: [`http://127.0.0.1:${port}`],
              device: legacyDeviceId,
              key: legacyToken,
            },
          ],
          nodes: ['desk'],
        }),
      );

      const broker = await startBroker(cfg);
      cleanups.push(() => broker.stop());
      const agent = await startAgent(
        NodeConfigSchema.parse({
          nodeId: 'desk',
          agentSocket: join(root, 'desk.sock'),
          brokers: [{ id: 'a', url: `http://127.0.0.1:${port}`, token: DESK_TOKEN }],
          services: {
            bindings: [],
            grants: [],
            namespaces: ['owner.'],
            descriptors: [service.declPath],
          },
        }),
        undefined,
        undefined,
        { legacyAgentSocket: null },
      );
      cleanups.push(() => agent.stop());
      await waitConnected(agent);

      const client = driveSwift(await swiftDriverBinary(), vault);
      cleanups.push(() => client.stop());

      expect(await client.ask({ do: 'restore' })).toMatchObject({
        device: legacyDeviceId,
        nodes: ['desk'],
      });
      const reply = await client.ask({
        do: 'call',
        node: 'desk',
        service: 'owner.board',
        operation: 'ping',
      });
      expect(reply).toMatchObject({ status: 200 });
      expect(JSON.parse(String(reply.body))).toEqual({
        ok: true,
        caller: legacyDeviceId,
      });
    },
  );

  test.skipIf(!hasSwift)(
    'Swift client adds a second broker without QR via add(link:), fails over within 3 s when broker A dies, and never retries an in-flight write or stream',
    async () => {
      const root = makeTempDir('sw-dev-failover-');
      const vault = join(root, 'vault');
      mkdirSync(vault);
      const portA = freePort();
      const portB = freePort();
      const service = makeOwnerService(root);
      const cfgA = makeBrokerConfig(root, 'a', portA);
      const cfgB = makeBrokerConfig(root, 'b', portB);

      // Start only broker A; broker B is silent during initial pairing.
      const brokerA = await startBroker(cfgA);
      let aStopped = false;
      cleanups.push(async () => {
        if (!aStopped) await brokerA.stop();
      });

      const agent = await startAgent(
        NodeConfigSchema.parse({
          nodeId: 'desk',
          agentSocket: join(root, 'desk.sock'),
          brokers: [
            {
              id: 'a',
              url: `http://127.0.0.1:${portA}`,
              token: DESK_TOKEN,
              reconnect: { minDelayMs: 100, maxDelayMs: 250 },
            },
            {
              id: 'b',
              url: `http://127.0.0.1:${portB}`,
              token: DESK_TOKEN,
              reconnect: { minDelayMs: 100, maxDelayMs: 250 },
            },
          ],
          services: {
            bindings: [],
            grants: [],
            namespaces: ['owner.'],
            descriptors: [service.declPath],
          },
        }),
        undefined,
        undefined,
        { legacyAgentSocket: null },
      );
      cleanups.push(() => agent.stop());
      await waitConnected(agent);

      const wire = createWireClient({ socketPath: agent.socketPath });
      cleanups.push(() => wire.close());

      // Invite while broker B is dead: link has broker A, unanswered names broker B.
      const firstInvite = await wire.devices.invite({ nodes: ['desk'] });
      if (firstInvite.status !== 'invited') throw new Error(JSON.stringify(firstInvite));
      expect(firstInvite.lanes).toEqual(['a']);
      expect(firstInvite.unanswered).toEqual([
        expect.objectContaining({ lane: 'b', reason: 'offline' }),
      ]);
      const linkA = rewriteLinkBrokerUrls(firstInvite.link, [
        [`http://127.0.0.1:${portA}`],
      ]);

      const client = driveSwift(await swiftDriverBinary(), vault);
      cleanups.push(() => client.stop());

      const paired = await client.ask({ do: 'pair', link: linkA });
      const deviceId = String(paired.device ?? '');
      expect(deviceId).toStartWith('device-');
      expect(
        await client.ask({
          do: 'call',
          node: 'desk',
          service: 'owner.board',
          operation: 'ping',
        }),
      ).toMatchObject({ status: 200 });

      const beforeB = await wire.devices.list();
      const origPairedAt = beforeB.devices[0]?.pairedAt ?? '';
      expect(origPairedAt).not.toBe('');

      // Broker B comes online later; node automatically targets missing broker B and preserves pairedAt.
      const brokerB = await startBroker(cfgB);
      cleanups.push(() => brokerB.stop());
      expect(
        await until(
          async () => (await agent.status()).lanes.every((l) => l.connected),
          5_000,
        ),
      ).toBe(true);

      const secondInvite = await wire.devices.invite({
        forDevice: deviceId,
        nodes: ['desk'],
      });
      if (secondInvite.status !== 'invited')
        throw new Error(JSON.stringify(secondInvite));
      expect(secondInvite.lanes).toEqual(['b']);
      const linkB = rewriteLinkBrokerUrls(secondInvite.link, [
        [`http://127.0.0.1:${portB}`],
      ]);

      expect(await client.ask({ do: 'add', link: linkB })).toMatchObject({ added: true });

      const listedBoth = await wire.devices.list();
      expect(listedBoth.devices).toHaveLength(1);
      expect(listedBoth.devices[0]?.pairedAt).toBe(origPairedAt);
      expect(listedBoth.devices[0]?.brokers).toEqual([
        expect.objectContaining({ lane: 'a', paired: true, pairedAt: origPairedAt }),
        expect.objectContaining({ lane: 'b', paired: true, pairedAt: origPairedAt }),
      ]);

      // Start an in-flight stream AND an in-flight write call over broker A, then kill broker A.
      const streamReq = client.begin({
        do: 'open',
        node: 'desk',
        service: 'owner.board',
        operation: 'ticks',
      });
      expect(await streamReq.answer).toMatchObject({ status: 200 });
      const writeReq = client.begin({
        do: 'call',
        node: 'desk',
        service: 'owner.board',
        operation: 'slow-write',
        timeout: 15,
      });
      expect(await until(() => service.slowWriteEntered, 3_000)).toBe(true);

      const killStarted = performance.now();
      await brokerA.stop();
      aStopped = true;

      // Both the in-flight write and the in-flight stream end with an honest networkConnectionLost.
      expect(await writeReq.answer).toMatchObject({ error: 'networkConnectionLost' });
      let streamEnd: Line = {};
      while (streamEnd.error === undefined) {
        streamEnd = await client.ask({ do: 'next', stream: streamReq.id });
      }
      expect(streamEnd.error).toBe('networkConnectionLost');
      // Write was NOT executed twice.
      expect(service.writeExecutions).toBe(1);

      // Next call succeeds through broker B within 3 s of killing broker A.
      const afterKill = await client.ask({
        do: 'call',
        node: 'desk',
        service: 'owner.board',
        operation: 'ping',
      });
      const failoverMs = performance.now() - killStarted;
      expect(afterKill).toMatchObject({ status: 200 });
      expect(failoverMs).toBeLessThan(3_000);
    },
  );

  test.skipIf(!hasSwift)(
    'silently dead broker (TCP blackhole) during an active call is detected by the 5 s probe and fails over to broker B within 10 s',
    async () => {
      const root = makeTempDir('sw-dev-blackhole-');
      const vault = join(root, 'vault');
      mkdirSync(vault);
      const portA = freePort();
      const portB = freePort();
      const service = makeOwnerService(root);
      const brokerA = await startBroker(makeBrokerConfig(root, 'a', portA));
      const brokerB = await startBroker(makeBrokerConfig(root, 'b', portB));
      cleanups.push(() => brokerA.stop());
      cleanups.push(() => brokerB.stop());

      // Local TCP proxy in front of broker A with a silent blackhole switch.
      let blackhole = false;
      const proxySockets = new Set<Socket>();
      const proxy = createServer((clientSock) => {
        const upstream = createConnection({ host: '127.0.0.1', port: portA });
        proxySockets.add(clientSock);
        proxySockets.add(upstream);
        clientSock.on('data', (chunk) => {
          if (!blackhole) upstream.write(chunk);
        });
        upstream.on('data', (chunk) => {
          if (!blackhole) clientSock.write(chunk);
        });
        clientSock.on('end', () => {
          if (!blackhole) upstream.end();
        });
        upstream.on('end', () => {
          if (!blackhole) clientSock.end();
        });
        clientSock.on('error', () => upstream.destroy());
        upstream.on('error', () => clientSock.destroy());
      });
      await new Promise<void>((resolve) => proxy.listen(0, '127.0.0.1', resolve));
      const proxyAddr = proxy.address();
      if (proxyAddr === null || typeof proxyAddr === 'string') {
        throw new Error('proxy address unavailable');
      }
      cleanups.push(async () => {
        for (const s of proxySockets) s.destroy();
        await new Promise<void>((resolve) => proxy.close(() => resolve()));
      });

      const agent = await startAgent(
        NodeConfigSchema.parse({
          nodeId: 'desk',
          agentSocket: join(root, 'desk.sock'),
          brokers: [
            { id: 'a', url: `http://127.0.0.1:${portA}`, token: DESK_TOKEN },
            { id: 'b', url: `http://127.0.0.1:${portB}`, token: DESK_TOKEN },
          ],
          services: {
            bindings: [],
            grants: [],
            namespaces: ['owner.'],
            descriptors: [service.declPath],
          },
        }),
        undefined,
        undefined,
        { legacyAgentSocket: null },
      );
      cleanups.push(() => agent.stop());
      expect(
        await until(
          async () => (await agent.status()).lanes.every((l) => l.connected),
          5_000,
        ),
      ).toBe(true);

      const wire = createWireClient({ socketPath: agent.socketPath });
      cleanups.push(() => wire.close());

      const inv = await wire.devices.invite({ nodes: ['desk'] });
      if (inv.status !== 'invited') throw new Error(JSON.stringify(inv));
      expect(inv.lanes).toEqual(['a', 'b']);
      const link = rewriteLinkBrokerUrls(inv.link, [
        [`http://127.0.0.1:${proxyAddr.port}`],
        [`http://127.0.0.1:${portB}`],
      ]);

      const client = driveSwift(await swiftDriverBinary(), vault);
      cleanups.push(() => client.stop());

      expect(await client.ask({ do: 'pair', link })).toMatchObject({ nodes: ['desk'] });
      // Confirm active connection is up over broker A (via proxy).
      expect(
        await client.ask({
          do: 'call',
          node: 'desk',
          service: 'owner.board',
          operation: 'ping',
        }),
      ).toMatchObject({ status: 200 });

      // Flip the proxy into silent blackhole (TCP stays open, zero bytes pass either way).
      blackhole = true;
      const started = performance.now();
      const lostCall = await client.ask({
        do: 'call',
        node: 'desk',
        service: 'owner.board',
        operation: 'ping',
        timeout: 25,
      });
      expect(lostCall).toMatchObject({ error: 'networkConnectionLost' });

      // Immediately follow with the next call: must succeed over broker B within 10 s total.
      const recovered = await client.ask({
        do: 'call',
        node: 'desk',
        service: 'owner.board',
        operation: 'ping',
      });
      const elapsedMs = performance.now() - started;
      expect(recovered).toMatchObject({ status: 200 });
      expect(elapsedMs).toBeLessThan(10_000);
    },
  );
});
