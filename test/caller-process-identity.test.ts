import { afterEach, describe, expect, test } from 'bun:test';
import { mkdirSync, mkdtempSync, realpathSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createRealtimeClient } from 'stitchkit';
import { createServer, createUnixClientTransport } from 'stitchkit/server';
import { z } from 'zod';
import { createServiceFetch, createWireClient } from '../packages/client/src/index.ts';
import {
  createServiceIngress,
  type ServiceCaller,
  serviceCaller,
} from '../packages/client/src/server.ts';
import { doorPath } from '../packages/contracts/src/door/paths.ts';
import { PROTOCOL_1_MAX_STREAM_TOTAL_BYTES } from '../packages/contracts/src/protocol/bounds.ts';
import type { StreamInvoke } from '../packages/contracts/src/protocol/stream.ts';
import { wireContract } from '../packages/contracts/src/realtime-contract.ts';
import {
  CallerProcessSchema,
  type ServiceRoute,
} from '../packages/contracts/src/service/contracts.ts';
import type { ServiceDescriptor } from '../packages/contracts/src/service/policy-schema.ts';
import { serviceContract } from '../packages/contracts/src/service/service-contract.ts';
import { startBroker } from '../packages/runtime/src/broker/runtime.ts';
import { BrokerConfigSchema } from '../packages/runtime/src/config/broker.ts';
import { sha256 } from '../packages/runtime/src/config/io.ts';
import { NodeConfigSchema } from '../packages/runtime/src/config/node.ts';
import { startAgent } from '../packages/runtime/src/node/agent-application.ts';
import { loadLanePeer } from '../packages/runtime/src/transport/lane-peer.ts';
import { freePort, until, waitConnected } from './support.ts';

const SERVER_TOKEN = 's'.repeat(40);
const CALLER_TOKEN = 'c'.repeat(40);

const DeliveredCallerSchema = z.object({
  caller: z.object({
    caller: z.string(),
    device: z.boolean(),
    process: CallerProcessSchema.nullable(),
  }),
});

const RawDoorServiceResponseSchema = z.object({
  outcome: z.object({
    status: z.string(),
    payload: z.string(),
  }),
});

const tempDirs: string[] = [];
afterEach(() => {
  while (tempDirs.length > 0) {
    const dir = tempDirs.pop();
    if (dir !== undefined) rmSync(dir, { recursive: true, force: true });
  }
});

const descriptor: ServiceDescriptor = {
  service: 'identity.probe',
  revision: '1',
  maxInflight: 8,
  operations: [
    {
      id: 'who',
      path: '/who',
      effect: 'read',
      limits: { requestBytes: 4_096, responseBytes: 8_192, timeoutMs: 5_000 },
      response: { kind: 'unary' },
    },
    {
      id: 'who.stream',
      path: '/who/stream',
      effect: 'read',
      limits: { requestBytes: 4_096, responseBytes: 65_536, timeoutMs: 5_000 },
      response: { kind: 'stream', lifetimeMs: 30_000 },
    },
  ],
};

async function startIdentityStand() {
  const root = mkdtempSync(join(tmpdir(), 'sw-proc-'));
  tempDirs.push(root);
  const runDir = join(root, 'run');
  mkdirSync(runDir, { recursive: true, mode: 0o700 });
  const port = freePort();
  const ownerSocket = join(runDir, 'owner.sock');
  const serverDoor = join(runDir, 'server.sock');
  const callerDoor = join(runDir, 'caller.sock');
  const descriptorPath = join(root, 'descriptor.json');
  writeFileSync(descriptorPath, JSON.stringify(descriptor));

  const seen: ServiceCaller[] = [];
  const ingress = createServiceIngress({
    descriptor,
    handler: async (request) => {
      const caller = serviceCaller({ req: request });
      if (caller === undefined)
        return Response.json({ error: 'missing-caller' }, { status: 401 });
      seen.push(caller);
      const pathname = new URL(request.url).pathname;
      if (pathname === '/who/stream') {
        return new Response(`${JSON.stringify({ caller })}\n`, {
          status: 200,
          headers: { 'content-type': 'application/x-ndjson' },
        });
      }
      return Response.json({ caller });
    },
  });

  const ownerServer = await createServer({
    unix: { path: ownerSocket, mode: 0o600 },
    rawRoutes: [
      {
        method: 'POST',
        path: '/invoke',
        serviceName: 'identity-owner',
        action: 'invoke',
        handler: (req, server) => ingress(req, server),
      },
    ],
  });

  const grants = [
    {
      caller: 'caller',
      target: 'server',
      service: descriptor.service,
      scope: { kind: 'service-read' as const },
    },
  ];
  const broker = await startBroker(
    BrokerConfigSchema.parse({
      port,
      auditPath: join(root, 'audit.jsonl'),
      nodes: [
        { id: 'server', tokenSha256s: [sha256(SERVER_TOKEN)], zone: 'inner' },
        { id: 'caller', tokenSha256s: [sha256(CALLER_TOKEN)], zone: 'inner' },
      ],
      serviceGrants: grants,
    }),
  );

  const serverAgent = await startAgent(
    NodeConfigSchema.parse({
      nodeId: 'server',
      serves: true,
      agentSocket: serverDoor,
      brokers: [{ id: 'primary', url: `http://127.0.0.1:${port}`, token: SERVER_TOKEN }],
      services: {
        bindings: [
          {
            service: descriptor.service,
            descriptorPath,
            socketPath: ownerSocket,
            endpointPath: '/invoke',
            maxInflight: 8,
            limits: { requestBytes: 4_096, responseBytes: 8_192, timeoutMs: 5_000 },
            streamLimits: { responseBytes: 65_536, lifetimeMs: 30_000 },
          },
        ],
        grants,
      },
    }),
  );

  const callerAgent = await startAgent(
    NodeConfigSchema.parse({
      nodeId: 'caller',
      serves: false,
      agentSocket: callerDoor,
      brokers: [{ id: 'primary', url: `http://127.0.0.1:${port}`, token: CALLER_TOKEN }],
    }),
  );

  await Promise.all([waitConnected(serverAgent), waitConnected(callerAgent)]);
  const wireClient = createWireClient({ socketPath: callerDoor });

  return {
    port,
    callerDoor,
    seen,
    wireClient,
    async stop() {
      wireClient.close();
      await Promise.allSettled([
        callerAgent.stop(),
        serverAgent.stop(),
        broker.stop(),
        ownerServer.shutdown(),
      ]);
    },
  };
}

describe('kernel-verified caller process identity and N-1 protocol compatibility', () => {
  test('delivers kernel-verified pid, uid and executable to remote services for unary and stream calls', async () => {
    const stand = await startIdentityStand();
    try {
      const expectedUid = process.getuid?.();
      const expectedExe = realpathSync(process.execPath);

      const unary = await stand.wireClient.invokeService({
        to: 'server',
        service: descriptor.service,
        revision: descriptor.revision,
        operation: 'who',
        payload: '{}',
        timeoutMs: 5_000,
      });
      expect(unary.outcome.status).toBe('response');
      const unaryBody = DeliveredCallerSchema.parse(
        JSON.parse(unary.outcome.status === 'response' ? unary.outcome.payload : '{}'),
      );
      expect(unaryBody.caller.caller).toBe('caller');
      expect(unaryBody.caller.device).toBe(false);
      expect(unaryBody.caller.process).not.toBeNull();
      expect(unaryBody.caller.process?.pid).toBe(process.pid);
      if (expectedUid !== undefined)
        expect(unaryBody.caller.process?.uid).toBe(expectedUid);
      expect(
        unaryBody.caller.process?.executable
          ? realpathSync(unaryBody.caller.process.executable)
          : null,
      ).toBe(expectedExe);

      const serviceFetch = createServiceFetch(stand.wireClient, {
        to: 'server',
        baseUrl: 'http://identity.invalid',
        descriptor,
      });
      const streamRes = await serviceFetch('http://identity.invalid/who/stream', {
        method: 'POST',
        body: '{}',
      });
      const streamLine = DeliveredCallerSchema.parse(
        JSON.parse((await streamRes.text()).trim()),
      );
      expect(streamLine.caller.process?.pid).toBe(process.pid);
      if (expectedUid !== undefined)
        expect(streamLine.caller.process?.uid).toBe(expectedUid);
    } finally {
      await stand.stop();
    }
  });

  test('caller cannot forge process identity via HTTP headers or JSON payload fields', async () => {
    const stand = await startIdentityStand();
    const transport = createUnixClientTransport({
      socketPath: stand.callerDoor,
      maxRequestBytes: 64 * 1024,
      maxResponseBytes: 64 * 1024,
      headersTimeoutMs: 5_000,
    });
    const serviceDoorPath = doorPath(serviceContract, 'invokeService');
    try {
      // 1. Spoofed HTTP headers are ignored; kernel identity wins.
      const resWithHeaders = await transport.fetch(
        `http://stitchwire.invalid${serviceDoorPath}`,
        {
          method: 'POST',
          headers: {
            'content-type': 'application/json',
            'x-caller-pid': '1',
            'x-caller-executable': '/bin/spoofed',
            'x-stitchwire-caller-process': JSON.stringify({
              pid: 1,
              uid: 0,
              pidVersion: null,
              executable: '/bin/spoofed',
              name: 'spoofed',
            }),
          },
          body: JSON.stringify({
            to: 'server',
            service: descriptor.service,
            revision: descriptor.revision,
            operation: 'who',
            payload: '{}',
            timeoutMs: 5_000,
          }),
        },
      );
      expect(resWithHeaders.status).toBe(200);
      const parsed = RawDoorServiceResponseSchema.parse(await resWithHeaders.json());
      expect(parsed.outcome.status).toBe('response');
      const delivered = DeliveredCallerSchema.parse(JSON.parse(parsed.outcome.payload));
      expect(delivered.caller.process?.pid).toBe(process.pid);
      expect(delivered.caller.process?.executable).not.toBe('/bin/spoofed');

      // 2. Injecting `callerProcess` inside the ServiceCall JSON body is strictly rejected.
      const resWithField = await transport.fetch(
        `http://stitchwire.invalid${serviceDoorPath}`,
        {
          method: 'POST',
          headers: { 'content-type': 'application/json' },
          body: JSON.stringify({
            to: 'server',
            service: descriptor.service,
            revision: descriptor.revision,
            operation: 'who',
            payload: '{}',
            timeoutMs: 5_000,
            callerProcess: {
              pid: 1,
              uid: 0,
              pidVersion: null,
              executable: '/bin/spoofed',
              name: 'spoofed',
            },
          }),
        },
      );
      expect(resWithField.status).toBe(400);
    } finally {
      await transport.close();
      await stand.stop();
    }
  });

  test('N-1 protocol-1 peers receive omitted callerProcess and maxStreamBytes capped at 256 MiB', async () => {
    const root = mkdtempSync(join(tmpdir(), 'sw-n1-'));
    tempDirs.push(root);
    const runDir = join(root, 'run');
    mkdirSync(runDir, { recursive: true, mode: 0o700 });
    const port = freePort();
    const callerDoor = join(runDir, 'caller.sock');
    const grants = [
      {
        caller: 'caller',
        target: 'legacy',
        service: descriptor.service,
        scope: { kind: 'service-read' as const },
      },
      {
        caller: 'legacy-caller',
        target: 'legacy',
        service: descriptor.service,
        scope: { kind: 'service-read' as const },
      },
    ];
    const LEGACY_TOKEN = 'l'.repeat(40);
    const LEGACY_CALLER_TOKEN = 'm'.repeat(40);
    // Broker runs with default 1 GiB maxStreamBytes and rolling window [1..2].
    const broker = await startBroker(
      BrokerConfigSchema.parse({
        port,
        auditPath: join(root, 'audit.jsonl'),
        nodes: [
          { id: 'legacy', tokenSha256s: [sha256(LEGACY_TOKEN)], zone: 'inner' },
          { id: 'caller', tokenSha256s: [sha256(CALLER_TOKEN)], zone: 'inner' },
          {
            id: 'legacy-caller',
            tokenSha256s: [sha256(LEGACY_CALLER_TOKEN)],
            zone: 'inner',
          },
        ],
        serviceGrants: grants,
      }),
    );

    const seenServiceInvokes: ServiceRoute[] = [];
    const seenStreamInvokes: StreamInvoke[] = [];
    const legacyTarget = createRealtimeClient(wireContract, {
      peers: { client: loadLanePeer },
      url: `http://127.0.0.1:${port}`,
      auth: () => ({
        nodeId: 'legacy',
        token: LEGACY_TOKEN,
        serves: true,
        version: '0.70.0',
        protocolVersion: 1,
      }),
      withCredentials: false,
      transports: ['websocket'],
      onRejected: () => {},
      onConnectError: () => {},
    });
    legacyTarget.on('service:invoke', (call) => {
      seenServiceInvokes.push(call);
      legacyTarget.emit('service:result', {
        id: call.id,
        from: 'legacy',
        outcome: {
          status: 'response',
          delivery: 'received',
          httpStatus: 200,
          payload: JSON.stringify({ hasCallerProcess: 'callerProcess' in call }),
        },
      });
    });
    legacyTarget.on('stream:invoke', (invoke) => {
      seenStreamInvokes.push(invoke);
      legacyTarget.emit(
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
    legacyTarget.connect();

    const legacyCaller = createRealtimeClient(wireContract, {
      peers: { client: loadLanePeer },
      url: `http://127.0.0.1:${port}`,
      auth: () => ({
        nodeId: 'legacy-caller',
        token: LEGACY_CALLER_TOKEN,
        serves: false,
        version: '0.70.0',
        protocolVersion: 1,
      }),
      withCredentials: false,
      transports: ['websocket'],
      onRejected: () => {},
      onConnectError: () => {},
    });
    legacyCaller.connect();

    const modernCallerAgent = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'caller',
        serves: false,
        agentSocket: callerDoor,
        brokers: [
          { id: 'primary', url: `http://127.0.0.1:${port}`, token: CALLER_TOKEN },
        ],
      }),
    );
    const wireClient = createWireClient({ socketPath: callerDoor });

    try {
      await waitConnected(modernCallerAgent);
      expect(
        await until(() => legacyTarget.connected && legacyCaller.connected, 5_000),
      ).toBe(true);
      expect(
        await until(async () => {
          const st = await wireClient.status();
          return st.nodes.some((n) => n.nodeId === 'legacy' && n.online);
        }, 5_000),
      ).toBe(true);

      // 1. Modern protocol-2 caller -> protocol-1 target: broker strips `callerProcess`.
      const unary = await wireClient.invokeService({
        to: 'legacy',
        service: descriptor.service,
        revision: descriptor.revision,
        operation: 'who',
        payload: '{}',
        timeoutMs: 5_000,
      });
      expect(unary.outcome.status).toBe('response');
      expect(seenServiceInvokes).toHaveLength(1);
      expect(seenServiceInvokes[0]?.callerProcess).toBeUndefined();

      // 2. Modern protocol-2 caller opens stream -> protocol-1 target: broker strips `callerProcess`
      // AND caps `limits.maxStreamBytes` at 256 MiB for the protocol-1 producer.
      const feed = wireClient.stream({
        to: 'legacy',
        source: {
          kind: 'service',
          service: descriptor.service,
          revision: descriptor.revision,
          operation: 'who.stream',
          payload: '{}',
        },
        timeoutMs: 5_000,
      });
      for await (const _item of feed) {
        // drain to end
      }
      expect(seenStreamInvokes.length).toBeGreaterThanOrEqual(1);
      expect(seenStreamInvokes[0]?.open.callerProcess).toBeUndefined();
      expect(seenStreamInvokes[0]?.limits.maxStreamBytes).toBe(
        PROTOCOL_1_MAX_STREAM_TOTAL_BYTES,
      );

      // 3. Protocol-1 caller opens stream: broker caps `admission.limits.maxStreamBytes` at 256 MiB
      // in the `stream:open` ack too (so 0.70.0 clients never fail `StreamLimitsSchema`).
      const admission = await legacyCaller.request(
        'stream:open',
        {
          streamId: crypto.randomUUID(),
          ts: new Date().toISOString(),
          from: 'legacy-caller',
          to: 'legacy',
          source: {
            kind: 'service',
            service: descriptor.service,
            revision: descriptor.revision,
            operation: 'who.stream',
            payload: '{}',
          },
          timeoutMs: 5_000,
          requestedWindowBytes: 64 * 1024,
        },
        { timeoutMs: 5_000 },
      );
      expect(admission.accepted).toBe(true);
      expect(admission.limits?.maxStreamBytes).toBe(PROTOCOL_1_MAX_STREAM_TOTAL_BYTES);
    } finally {
      wireClient.close();
      legacyTarget.disconnect();
      legacyCaller.disconnect();
      await Promise.allSettled([modernCallerAgent.stop(), broker.stop()]);
    }
  });
});
