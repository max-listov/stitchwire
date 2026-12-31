import { generateKeyPairSync, sign } from 'node:crypto';
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createRealtimeClient } from 'stitchkit';
import { bindUnixSocket } from 'stitchkit/files';
import {
  DEVICE_PAIRING_LINK_PREFIX,
  type DevicePairingLink,
  DevicePairingLinkSchema,
  type DevicePermissions,
  type DeviceRefusalReason,
  devicePairingSigningPayload,
} from '../packages/contracts/src/device/contracts.ts';
import { WIRE_PROTOCOL_VERSION } from '../packages/contracts/src/protocol/protocol-version.ts';
import { wireContract } from '../packages/contracts/src/realtime-contract.ts';
import {
  type DeviceServiceScope,
  ServiceDescriptorSchema,
} from '../packages/contracts/src/service/policy-schema.ts';
import { createWireClient } from '../packages/local-client/src/client.ts';
import {
  createServiceIngress,
  serviceCaller,
} from '../packages/local-client/src/ingress.ts';
import { createOwnCertificate } from '../packages/runtime/src/broker/own-certificate.ts';
import { startBroker } from '../packages/runtime/src/broker/runtime.ts';
import { BrokerConfigSchema } from '../packages/runtime/src/config/broker.ts';
import { sha256 } from '../packages/runtime/src/config/io.ts';
import { NodeConfigSchema } from '../packages/runtime/src/config/node.ts';
import { startAgent } from '../packages/runtime/src/node/agent-application.ts';
import { loadLanePeer } from '../packages/runtime/src/transport/lane-peer.ts';
import { brokerLane, freePort, until, waitConnected } from './support.ts';

/**
 * A broker, the machine that invites devices, another machine beside it, and the services of their
 * owners: what a phone meets, with nothing of a real fleet. `device.test.ts` drives it with a client
 * written here, and the Swift client is accepted against the same stand.
 */

const TOKENS = { desk: 'desk-token'.padEnd(40, 'd'), rack: 'rack-token'.padEnd(40, 'r') };

/** Longer than the 1 KiB from which a lane compresses, so an answer proves the reader can unpack it. */
export const LONG_TEXT = Array.from({ length: 400 }, (_, line) => `line ${line}`).join(
  '\n',
);

const limits = { requestBytes: 4_096, responseBytes: 262_144, timeoutMs: 5_000 };
const bindingLimits = {
  requestBytes: 1_048_576,
  responseBytes: 262_144,
  timeoutMs: 5_000,
};
const operation = (
  id: string,
  effect: 'read' | 'write',
  stream = false,
  opLimits = limits,
) => ({
  id,
  path: `/${id}`,
  effect,
  limits: opLimits,
  response: stream
    ? { kind: 'stream' as const, lifetimeMs: 60_000, idleTimeoutMs: 0 }
    : { kind: 'unary' as const },
});

/** What the owner saw of each call, in order. */
export interface OwnerCall {
  service: string;
  operation: string;
  caller: string;
  device: boolean;
  signal: AbortSignal;
}

function ownerService(root: string, service: string, calls: OwnerCall[]) {
  const descriptor = {
    service,
    revision: 'r7',
    maxInflight: 8,
    operations: [
      operation('text', 'read'),
      operation('echo', 'read'),
      operation('upload', 'read', false, bindingLimits),
      operation('rename', 'write'),
      operation('erase', 'write'),
      operation('refuse', 'read'),
      operation('torn', 'read'),
      operation('flood', 'read'),
      operation('nothing', 'read'),
      operation('ticks', 'read', true),
      operation('closed', 'read', true),
    ],
  };
  const socketPath = join(root, `${service}.sock`);
  const descriptorPath = join(root, `${service}.descriptor.json`);
  writeFileSync(descriptorPath, JSON.stringify(descriptor));
  const ingress = createServiceIngress({
    descriptor: { ...descriptor, operations: descriptor.operations },
    handler: async (request) => {
      const caller = serviceCaller({ req: request });
      if (caller === undefined) return new Response(null, { status: 500 });
      calls.push({
        service,
        operation: caller.operation,
        caller: caller.caller,
        device: caller.device,
        signal: request.signal,
      });
      switch (caller.operation) {
        case 'text':
          return Response.json({ text: LONG_TEXT });
        case 'upload': {
          const body = await request.text();
          return Response.json({ bytes: Buffer.byteLength(body), sha256: sha256(body) });
        }
        case 'refuse':
        case 'closed':
          return Response.json(
            { code: 'CLOSED', message: 'closed today' },
            { status: 409 },
          );
        case 'nothing':
          return new Response(null, { status: 204 });
        case 'flood':
          return Response.json({ text: 'x'.repeat(limits.responseBytes) });
        case 'torn':
          return new Response(torn(), {
            headers: { 'content-type': 'application/json' },
          });
        case 'ticks':
          return new Response(ticks(request.signal), {
            headers: { 'content-type': 'application/x-ndjson' },
          });
        default:
          return Response.json({ echoed: await request.json() });
      }
    },
  });
  const server = bindUnixSocket({ path: socketPath, mode: 0o600 }, (unix) =>
    Bun.serve({ unix, fetch: (request) => ingress(request) }),
  );
  return {
    stop: () => server.stop(true),
    descriptor,
    declaration: (devices?: readonly DeviceServiceScope[]) => ({
      binding: {
        service,
        descriptorPath,
        socketPath,
        endpointPath: '/invoke',
        maxInflight: 8,
        limits: bindingLimits,
        streamLimits: { responseBytes: 1_048_576, lifetimeMs: 60_000 },
      },
      callers: [{ caller: 'rack', scope: { kind: 'service-read' as const } }],
      ...(devices === undefined ? {} : { devices }),
    }),
  };
}

/** Begins to answer and loses the connection, as an owner that is restarted does. */
function torn(): ReadableStream<Uint8Array> {
  let begun = false;
  return new ReadableStream({
    pull(controller) {
      if (begun) controller.error(new Error('the owner is gone'));
      else controller.enqueue(new TextEncoder().encode('{"text":'));
      begun = true;
    },
  });
}

/** One numbered line at once and one more every 50 ms, until the reader goes away. */
function ticks(signal: AbortSignal): ReadableStream<Uint8Array> {
  let timer: ReturnType<typeof setInterval> | undefined;
  return new ReadableStream({
    start(controller) {
      let next = 0;
      const send = () =>
        controller.enqueue(
          new TextEncoder().encode(`${JSON.stringify({ tick: next++ })}\n`),
        );
      send();
      timer = setInterval(send, 50);
      signal.addEventListener('abort', () => clearInterval(timer), { once: true });
    },
    cancel: () => clearInterval(timer),
  });
}

export async function deviceStand(
  options: {
    host?: string;
    port?: number;
    /** What devices may do in `owner.board`; the other services admit none. */
    devices?: readonly DeviceServiceScope[];
    /** The broker answers with a certificate it made for itself. */
    tls?: boolean;
  } = {},
) {
  const root = mkdtempSync(join(tmpdir(), 'wire-device-'));
  const port = options.port ?? freePort();
  const auditPath = join(root, 'audit.jsonl');
  const calls: OwnerCall[] = [];
  const own = options.tls === true ? createOwnCertificate() : undefined;
  const files = { certificate: join(root, 'broker.crt'), key: join(root, 'broker.key') };
  if (own !== undefined) {
    writeFileSync(files.certificate, own.certificate);
    writeFileSync(files.key, own.key, { mode: 0o600 });
  }
  const url = `${own === undefined ? 'http' : 'https'}://127.0.0.1:${port}`;
  const brokerConfig = BrokerConfigSchema.parse({
    ...(options.host === undefined ? {} : { host: options.host }),
    port,
    auditPath,
    ...(own === undefined ? {} : { tls: files }),
    nodes: [
      { id: 'desk', tokenSha256s: [sha256(TOKENS.desk)], zone: 'inner' },
      { id: 'rack', tokenSha256s: [sha256(TOKENS.rack)], zone: 'inner' },
    ],
    serviceNamespaces: { desk: ['owner.'], rack: ['owner.'] },
  });
  let broker = await startBroker(brokerConfig);

  const board = ownerService(root, 'owner.board', calls);
  const secret = ownerService(root, 'owner.secret', calls);
  const remote = ownerService(root, 'owner.remote', calls);
  const everything: readonly DeviceServiceScope[] = [{ kind: 'service-read' }];
  const declare = (name: string, value: unknown): string => {
    const path = join(root, `${name}.json`);
    writeFileSync(path, JSON.stringify(value));
    return path;
  };
  const agent = (nodeId: keyof typeof TOKENS, descriptors: string[]) => {
    mkdirSync(join(root, nodeId));
    return startAgent(
      NodeConfigSchema.parse({
        nodeId,
        brokers: brokerLane(port, TOKENS[nodeId]).map((lane) => ({
          ...lane,
          url,
          ...(own === undefined ? {} : { certificate: own.certificate }),
        })),
        agentSocket: join(root, nodeId, 'agent.sock'),
        services: { bindings: [], grants: [], namespaces: ['owner.'], descriptors },
      }),
    );
  };
  const desk = await agent('desk', [
    declare('board', board.declaration(options.devices ?? everything)),
    declare('secret', secret.declaration()),
  ]);
  const rack = await agent('rack', [declare('remote', remote.declaration(everything))]);
  await waitConnected(desk, rack);
  const wire = createWireClient({ socketPath: desk.socketPath });
  const rackWire = createWireClient({ socketPath: rack.socketPath });

  return {
    port,
    root,
    auditPath,
    calls,
    boardDescriptor: ServiceDescriptorSchema.parse(board.descriptor),
    wire,
    rackWire,
    desk,
    rack,
    /** An invitation as a phone reads it off the screen. */
    async invite(
      nodes?: string[],
      permissions?: DevicePermissions,
    ): Promise<{ link: string; pairing: Pairing }> {
      const invited = await wire.devices.invite({
        url,
        ...(nodes === undefined ? {} : { nodes }),
        ...(permissions === undefined ? {} : { permissions }),
      });
      if (invited.status !== 'invited') throw new Error(JSON.stringify(invited));
      return { link: invited.link, pairing: readPairing(invited.link) };
    },
    async restartBroker(): Promise<void> {
      await broker.stop();
      broker = await startBroker(brokerConfig);
      await waitConnected(desk, rack);
    },
    async stop(): Promise<void> {
      wire.close();
      rackWire.close();
      await desk.stop();
      await rack.stop();
      await broker.stop();
      for (const service of [board, secret, remote]) service.stop();
      rmSync(root, { recursive: true, force: true });
    },
  };
}

export function readPairingLink(link: string): DevicePairingLink {
  return DevicePairingLinkSchema.parse(
    JSON.parse(
      Buffer.from(link.slice(DEVICE_PAIRING_LINK_PREFIX.length), 'base64url').toString(),
    ),
  );
}

/** What a link says of the one broker of this stand. */
export type Pairing = DevicePairingLink['brokers'][number];
export function readPairing(link: string): Pairing {
  const [broker] = readPairingLink(link).brokers;
  if (broker === undefined) throw new Error('the link names no broker');
  return broker;
}

export type Phone = Awaited<ReturnType<typeof phone>>;

/** One Ed25519 device identity (private key + base64url public key + derived `device-<20 hex>`). */
export interface DeviceIdentityFixture {
  readonly device: string;
  readonly publicKey: string;
  sign(code: string, deviceOverride?: string): string;
}

export function makeDeviceIdentity(): DeviceIdentityFixture {
  const { privateKey, publicKey } = generateKeyPairSync('ed25519');
  const x = publicKey.export({ format: 'jwk' }).x;
  if (x === undefined) throw new Error('ed25519 key had no public x coordinate');
  const raw = Buffer.from(x, 'base64url');
  const device = `device-${sha256(raw).slice(0, 20)}`;
  return {
    device,
    publicKey: x,
    sign(code: string, deviceOverride = device): string {
      const payload = Buffer.from(
        devicePairingSigningPayload(code, deviceOverride),
        'utf8',
      );
      return sign(null, payload, privateKey).toString('base64url');
    },
  };
}

/** A device that speaks the wire directly; it waits until it is let in or told why not. */
export async function phone(
  port: number,
  pairing: Pick<Pairing, 'code'>,
  key: string,
  options: {
    pair?: boolean;
    protocolVersion?: number;
    identity?: DeviceIdentityFixture;
    deviceOverride?: string;
    publicKeyOverride?: string;
    signatureOverride?: string;
  } = {},
) {
  const identity = options.identity ?? makeDeviceIdentity();
  const deviceId = options.deviceOverride ?? identity.device;
  const publicKey = options.publicKeyOverride ?? identity.publicKey;
  const signature = options.signatureOverride ?? identity.sign(pairing.code, deviceId);
  let refused: DeviceRefusalReason | null = null;
  let welcomed = false;
  const client = createRealtimeClient(wireContract, {
    url: `http://127.0.0.1:${port}`,
    peers: { client: () => loadLanePeer() },
    auth: () => ({
      nodeId: deviceId,
      token: key,
      serves: false,
      version: 'phone-1.0',
      protocolVersion: options.protocolVersion ?? WIRE_PROTOCOL_VERSION,
      device:
        options.pair === false
          ? {}
          : {
              pairing: {
                code: pairing.code,
                name: 'Pocket',
                publicKey,
                signature,
              },
            },
    }),
    withCredentials: false,
    transports: ['websocket'],
  });
  client.on('device:refused', ({ reason }) => {
    refused = reason;
  });
  client.on('broker:welcome', () => {
    welcomed = true;
  });
  client.connect();
  if (!(await until(() => welcomed || refused !== null)))
    throw new Error('the broker neither admitted nor refused the device');
  return {
    client,
    device: deviceId,
    identity,
    get refused() {
      return refused;
    },
    get welcomed() {
      return welcomed;
    },
    close: () => client.disconnect(),
  };
}
