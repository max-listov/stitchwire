import { describe, expect, test } from 'bun:test';
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createRealtimeClient, defineContract } from 'stitchkit';
import { bindUnixSocket } from 'stitchkit/files';
import { z } from 'zod';
import { createWireClient } from '../packages/client/src/index.ts';
import { LOCAL_API_VERSION } from '../packages/contracts/src/door/common.ts';
import { LocalEventPublishSchema } from '../packages/contracts/src/door/requests.ts';
import { MAX_EVENT_BYTES } from '../packages/contracts/src/protocol/bounds.ts';
import { EventFrameSchema } from '../packages/contracts/src/protocol/event.ts';
import {
  base64PayloadRefinement,
  canonicalBase64ByteLength,
  utf8ByteLength,
} from '../packages/contracts/src/protocol/payload.ts';
import { StreamChunkSchema } from '../packages/contracts/src/protocol/stream.ts';
import { WIRE_PROTOCOL_VERSION } from '../packages/contracts/src/protocol/protocol-version.ts';
import { wireContract } from '../packages/contracts/src/realtime-contract.ts';
import { serviceDescriptorFromContract } from '../packages/contracts/src/service/contract-descriptor.ts';
import {
  isValidJson,
  LocalServiceResultSchema,
  LocalServiceWireResultSchema,
  SERVICE_MAX_RESPONSE_BYTES,
  ServiceCallSchema,
  ServiceIngressSchema,
  ServiceOutcomeSchema,
  ServiceRequestPayloadSchema,
  ServiceResponsePayloadSchema,
  ServiceResultSchema,
  ServiceRouteSchema,
  WireServiceOutcomeSchema,
  WireServiceRequestPayloadSchema,
  WireServiceResponsePayloadSchema,
  WireServiceResultSchema,
  WireServiceRouteSchema,
} from '../packages/contracts/src/service/contracts.ts';
import { type ServiceGrant, ServicePolicySchema } from '../packages/contracts/src/service/policy-schema.ts';
import { SERVICE_MAX_REQUEST_BYTES } from '../packages/contracts/src/service/request-bounds.ts';
import { decodeWireData, ServiceResultReaderSchema } from '../packages/local-client/src/readers.ts';
import { startBroker } from '../packages/runtime/src/broker/runtime.ts';
import { BrokerConfigSchema } from '../packages/runtime/src/config/broker.ts';
import { sha256 } from '../packages/runtime/src/config/io.ts';
import { NodeConfigSchema } from '../packages/runtime/src/config/node.ts';
import { startAgent } from '../packages/runtime/src/node/agent-application.ts';
import { prepareEventPublish } from '../packages/runtime/src/node/multi-home-publisher.ts';
import { RELEASE_VERSION } from '../packages/runtime/src/release-version.ts';
import { loadLanePeer } from '../packages/runtime/src/transport/lane-peer.ts';
import { brokerLane, freePort, until, waitConnected } from './support.ts';

const Base64ObjectSchema = z
  .object({ data: z.string(), bytes: z.number().int().min(0) })
  .superRefine(base64PayloadRefinement);

function readAuditRecords(path: string, kind: string): Array<Record<string, unknown>> {
  if (!existsSync(path)) return [];
  const raw = readFileSync(path, 'utf8').trim();
  if (raw === '') return [];
  return raw
    .split('\n')
    .map((line) => JSON.parse(line).event as Record<string, unknown>)
    .filter((event) => event.kind === kind);
}

describe('service JSON trust boundaries and wire UTF-8 bounded schemas', () => {
  const validId = crypto.randomUUID();
  const baseCall = {
    to: 'worker',
    service: 'example.service',
    revision: '1',
    operation: 'echo',
    payload: '{"ok":true}',
    timeoutMs: 5_000,
  };
  const baseRoute = { ...baseCall, id: validId, from: 'caller' };
  const baseIngress = {
    v: 1 as const,
    id: validId,
    caller: 'caller',
    service: 'example.service',
    revision: '1',
    operation: 'echo',
    payload: '{"ok":true}',
  };
  const baseOutcome = {
    status: 'response' as const,
    delivery: 'received' as const,
    httpStatus: 200,
    payload: '{"ok":true}',
  };
  const baseResult = { id: validId, from: 'worker', outcome: baseOutcome };
  const baseLocalResult = { v: LOCAL_API_VERSION, outcome: baseOutcome };

  test('public schemas reject malformed JSON while wire schemas enforce UTF-8 byte ceiling without JSON.parse', () => {
    for (const valid of ['{}', '[]', 'null', '123', '"text"', '{"nested":[1,true]}']) {
      expect(isValidJson(valid)).toBe(true);
      expect(ServiceRequestPayloadSchema.safeParse(valid).success).toBe(true);
      expect(ServiceResponsePayloadSchema.safeParse(valid).success).toBe(true);
    }

    for (const malformed of ['', '{not-json', '{"a":}', '1 2', 'undefined']) {
      expect(isValidJson(malformed)).toBe(false);
      expect(ServiceRequestPayloadSchema.safeParse(malformed).success).toBe(false);
      expect(ServiceResponsePayloadSchema.safeParse(malformed).success).toBe(false);
      expect(ServiceCallSchema.safeParse({ ...baseCall, payload: malformed }).success).toBe(false);
      expect(ServiceRouteSchema.safeParse({ ...baseRoute, payload: malformed }).success).toBe(false);
      expect(ServiceIngressSchema.safeParse({ ...baseIngress, payload: malformed }).success).toBe(false);
      expect(ServiceOutcomeSchema.safeParse({ ...baseOutcome, payload: malformed }).success).toBe(false);
      expect(
        ServiceResultSchema.safeParse({
          ...baseResult,
          outcome: { ...baseOutcome, payload: malformed },
        }).success,
      ).toBe(false);
      expect(
        LocalServiceResultSchema.safeParse({
          ...baseLocalResult,
          outcome: { ...baseOutcome, payload: malformed },
        }).success,
      ).toBe(false);
      expect(
        ServiceResultReaderSchema.safeParse({
          ...baseLocalResult,
          outcome: { ...baseOutcome, payload: malformed },
        }).success,
      ).toBe(false);

      // Wire schemas intentionally skip JSON.parse on already-validated internal hops.
      expect(WireServiceRequestPayloadSchema.safeParse(malformed).success).toBe(true);
      expect(WireServiceResponsePayloadSchema.safeParse(malformed).success).toBe(true);
      expect(WireServiceRouteSchema.safeParse({ ...baseRoute, payload: malformed }).success).toBe(true);
      expect(WireServiceOutcomeSchema.safeParse({ ...baseOutcome, payload: malformed }).success).toBe(true);
      expect(
        WireServiceResultSchema.safeParse({
          ...baseResult,
          outcome: { ...baseOutcome, payload: malformed },
        }).success,
      ).toBe(true);
      expect(
        LocalServiceWireResultSchema.safeParse({
          ...baseLocalResult,
          outcome: { ...baseOutcome, payload: malformed },
        }).success,
      ).toBe(true);
    }

    // Wire schemas still enforce exact UTF-8 byte ceilings (including multi-byte UTF-8) and strict object shape.
    expect(WireServiceRequestPayloadSchema.safeParse('a'.repeat(SERVICE_MAX_REQUEST_BYTES)).success).toBe(
      true,
    );
    expect(WireServiceRequestPayloadSchema.safeParse('a'.repeat(SERVICE_MAX_REQUEST_BYTES + 1)).success).toBe(
      false,
    );
    expect(WireServiceRequestPayloadSchema.safeParse('é'.repeat(SERVICE_MAX_REQUEST_BYTES / 2)).success).toBe(
      true,
    );
    expect(
      WireServiceRequestPayloadSchema.safeParse('é'.repeat(SERVICE_MAX_REQUEST_BYTES / 2 + 1)).success,
    ).toBe(false);
    const maxThreeByteRequest = Math.floor(SERVICE_MAX_REQUEST_BYTES / 3);
    expect(WireServiceRequestPayloadSchema.safeParse('€'.repeat(maxThreeByteRequest)).success).toBe(true);
    expect(WireServiceRequestPayloadSchema.safeParse(`${'€'.repeat(maxThreeByteRequest)}a`).success).toBe(
      true,
    );
    expect(WireServiceRequestPayloadSchema.safeParse('€'.repeat(maxThreeByteRequest + 1)).success).toBe(
      false,
    );
    expect(WireServiceResponsePayloadSchema.safeParse('a'.repeat(SERVICE_MAX_RESPONSE_BYTES)).success).toBe(
      true,
    );
    expect(
      WireServiceResponsePayloadSchema.safeParse('a'.repeat(SERVICE_MAX_RESPONSE_BYTES + 1)).success,
    ).toBe(false);
    expect(
      WireServiceResponsePayloadSchema.safeParse('é'.repeat(SERVICE_MAX_RESPONSE_BYTES / 2)).success,
    ).toBe(true);
    expect(
      WireServiceResponsePayloadSchema.safeParse('é'.repeat(SERVICE_MAX_RESPONSE_BYTES / 2 + 1)).success,
    ).toBe(false);
    const maxThreeByteResponse = Math.floor(SERVICE_MAX_RESPONSE_BYTES / 3);
    expect(WireServiceResponsePayloadSchema.safeParse('€'.repeat(maxThreeByteResponse)).success).toBe(true);
    expect(WireServiceResponsePayloadSchema.safeParse(`${'€'.repeat(maxThreeByteResponse)}a`).success).toBe(
      true,
    );
    expect(WireServiceResponsePayloadSchema.safeParse('€'.repeat(maxThreeByteResponse + 1)).success).toBe(
      false,
    );
    expect(WireServiceRouteSchema.safeParse({ ...baseRoute, extra: true }).success).toBe(false);
    expect(WireServiceResultSchema.safeParse({ ...baseResult, extra: true }).success).toBe(false);
    expect(LocalServiceWireResultSchema.safeParse({ ...baseLocalResult, extra: true }).success).toBe(false);
    expect(WireServiceOutcomeSchema.safeParse({ ...baseOutcome, httpStatus: 302 }).success).toBe(false);
  });

  test('door ingress, owner response, and broker outer-node gates reject malformed JSON end to end', async () => {
    const root = mkdtempSync(join(tmpdir(), 'wire-json-boundaries-'));
    const auditPath = join(root, 'audit.jsonl');
    const ownerSocket = join(root, 'owner.sock');
    const descriptorPath = join(root, 'descriptor.json');
    const hubSocket = join(root, 'hub.sock');
    const workerSocket = join(root, 'worker.sock');
    const port = freePort();
    const tokens = {
      hub: 'hub-json-boundary-token'.padEnd(40, 'h'),
      worker: 'worker-json-boundary-token'.padEnd(40, 'w'),
      edge: 'edge-json-boundary-token'.padEnd(40, 'e'),
    };

    const contract = defineContract(
      { prefix: 'check' },
      {
        echo: {
          method: 'POST',
          effect: 'read',
          path: '/echo',
          desc: 'Echo or return malformed JSON on demand',
          input: z.strictObject({ mode: z.enum(['ok', 'malformed']) }),
          output: z.strictObject({ echoed: z.boolean() }),
        },
      },
    );
    const descriptor = serviceDescriptorFromContract(contract, {
      service: 'example.boundary',
      revision: '1',
      maxInflight: 4,
      responseBytes: { echo: 4_096 },
    });
    writeFileSync(descriptorPath, JSON.stringify(descriptor));

    let ownerDispatched = 0;
    const owner = bindUnixSocket({ path: ownerSocket, mode: 0o600 }, (unix) =>
      Bun.serve({
        unix,
        fetch: async (req) => {
          const call = ServiceIngressSchema.parse(await req.json());
          ownerDispatched += 1;
          const body = JSON.parse(call.payload) as { mode: 'ok' | 'malformed' };
          if (body.mode === 'malformed') {
            return new Response('{broken-owner-json', {
              status: 200,
              headers: { 'content-type': 'application/json' },
            });
          }
          return Response.json({ echoed: true });
        },
      }),
    );

    const grants: ServiceGrant[] = [
      { caller: 'hub', target: 'worker', service: descriptor.service, scope: { kind: 'service-read' } },
      { caller: 'hub', target: 'edge', service: descriptor.service, scope: { kind: 'service-read' } },
    ];
    const workerPolicy = ServicePolicySchema.parse({
      bindings: [
        {
          service: descriptor.service,
          descriptorPath,
          socketPath: ownerSocket,
          endpointPath: '/ingress',
          maxInflight: 4,
          limits: { requestBytes: 4_096, responseBytes: 4_096, timeoutMs: 10_000 },
        },
      ],
      grants: [grants[0] as ServiceGrant],
    });

    const broker = await startBroker(
      BrokerConfigSchema.parse({
        port,
        auditPath,
        nodes: [
          { id: 'hub', tokenSha256s: [sha256(tokens.hub)], zone: 'inner' },
          { id: 'worker', tokenSha256s: [sha256(tokens.worker)], zone: 'inner' },
          { id: 'edge', tokenSha256s: [sha256(tokens.edge)], zone: 'outer' },
        ],
        serviceGrants: grants,
      }),
    );
    const hub = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'hub',
        brokers: brokerLane(port, tokens.hub),
        agentSocket: hubSocket,
      }),
    );
    const worker = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'worker',
        brokers: brokerLane(port, tokens.worker),
        agentSocket: workerSocket,
        services: workerPolicy,
      }),
    );
    const edgeLane = createRealtimeClient(wireContract, {
      url: `http://127.0.0.1:${port}`,
      peers: { client: loadLanePeer },
      auth: () => ({
        nodeId: 'edge',
        token: tokens.edge,
        serves: true,
        version: RELEASE_VERSION,
        protocolVersion: WIRE_PROTOCOL_VERSION,
      }),
      withCredentials: false,
      transports: ['websocket'],
    });
    const wire = createWireClient({ socketPath: hubSocket });

    try {
      await waitConnected(hub, worker);
      edgeLane.connect();
      expect(await until(() => edgeLane.connected)).toBe(true);

      // 1. Raw door ingress with malformed JSON is rejected before dispatch.
      const doorRejected = await fetch('http://wire.local/wire/services/invoke', {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({
          to: 'worker',
          service: descriptor.service,
          revision: '1',
          operation: 'echo',
          payload: '{malformed-door-input',
          timeoutMs: 5_000,
        }),
        unix: hubSocket,
      });
      expect(doorRejected.status).toBe(400);
      expect(ownerDispatched).toBe(0);

      // Positive control: valid JSON request reaches owner and returns valid JSON response.
      const ok = await wire.invokeService({
        to: 'worker',
        service: descriptor.service,
        revision: '1',
        operation: 'echo',
        payload: JSON.stringify({ mode: 'ok' }),
        timeoutMs: 5_000,
      });
      expect(ok.outcome).toMatchObject({ status: 'response', httpStatus: 200, payload: '{"echoed":true}' });
      expect(ownerDispatched).toBe(1);

      // 2. Owner returning malformed JSON is refused by executor as invalid-response.
      const badOwner = await wire.invokeService({
        to: 'worker',
        service: descriptor.service,
        revision: '1',
        operation: 'echo',
        payload: JSON.stringify({ mode: 'malformed' }),
        timeoutMs: 5_000,
      });
      expect(badOwner.outcome).toMatchObject({
        status: 'failure',
        code: 'invalid-response',
        delivery: 'unknown',
      });
      expect(ownerDispatched).toBe(2);

      // 3. Outer node sending malformed JSON on `service:call` is rejected by broker with `protocol-rejected`.
      const outerCallResults: unknown[] = [];
      edgeLane.on('service:result', (result) => outerCallResults.push(result));
      const badOuterCallId = crypto.randomUUID();
      edgeLane.emit('service:call', {
        id: badOuterCallId,
        from: 'edge',
        to: 'worker',
        service: descriptor.service,
        revision: '1',
        operation: 'echo',
        payload: '{malformed-outer-call',
        timeoutMs: 5_000,
      });
      expect(
        await until(() =>
          readAuditRecords(auditPath, 'protocol-rejected').some(
            (record) => record.direction === 'server-inbound' && record.event === 'service:call',
          ),
        ),
      ).toBe(true);
      expect(ownerDispatched).toBe(2);
      expect(outerCallResults).toEqual([]);

      // Positive control: outer node sending valid JSON on `service:call` passes JSON gate and hits zone policy.
      const policyOuterCallId = crypto.randomUUID();
      edgeLane.emit('service:call', {
        id: policyOuterCallId,
        from: 'edge',
        to: 'worker',
        service: descriptor.service,
        revision: '1',
        operation: 'echo',
        payload: '{}',
        timeoutMs: 5_000,
      });
      expect(await until(() => outerCallResults.length === 1)).toBe(true);
      expect(outerCallResults[0]).toMatchObject({
        id: policyOuterCallId,
        outcome: { status: 'failure', code: 'denied', refusal: 'policy' },
      });

      // 4. Outer node sending malformed JSON on `service:result` is rejected by broker with `protocol-rejected`
      //    and never reaches the caller; a subsequent valid JSON result for the same call still settles cleanly.
      const invokedIds: string[] = [];
      edgeLane.on('service:invoke', (call) => {
        invokedIds.push(call.id);
        edgeLane.emit('service:result', {
          id: call.id,
          from: 'edge',
          outcome: {
            status: 'response',
            delivery: 'received',
            httpStatus: 200,
            payload: '{malformed-outer-result',
          },
        });
      });

      let settledEarly = false;
      const outerServiceCall = wire
        .invokeService({
          to: 'edge',
          service: descriptor.service,
          revision: '1',
          operation: 'echo',
          payload: JSON.stringify({ mode: 'ok' }),
          timeoutMs: 10_000,
        })
        .finally(() => {
          settledEarly = true;
        });

      expect(await until(() => invokedIds.length === 1)).toBe(true);
      expect(
        await until(() =>
          readAuditRecords(auditPath, 'protocol-rejected').some(
            (record) => record.direction === 'server-inbound' && record.event === 'service:result',
          ),
        ),
      ).toBe(true);
      // The broker dropped the malformed outer response rather than forwarding it to the caller.
      expect(settledEarly).toBe(false);

      const callId = invokedIds[0];
      if (callId === undefined) throw new Error('expected outer service invocation id');
      edgeLane.emit('service:result', {
        id: callId,
        from: 'edge',
        outcome: {
          status: 'response',
          delivery: 'received',
          httpStatus: 200,
          payload: '{"echoed":true}',
        },
      });
      const recovered = await outerServiceCall;
      expect(recovered.outcome).toMatchObject({
        status: 'response',
        httpStatus: 200,
        payload: '{"echoed":true}',
      });
    } finally {
      wire.close();
      edgeLane.disconnect();
      await hub.stop();
      await worker.stop();
      await broker.stop();
      owner.stop(true);
      rmSync(root, { recursive: true, force: true });
    }
  });
});

describe('canonical base64 validation and zero-reencode wire decoding', () => {
  test('accepts valid 0/1/2-padding canonical base64 including empty and large payloads', () => {
    const validCases: Array<[data: string, bytes: number]> = [
      ['', 0],
      ['AA==', 1],
      ['AQ==', 1],
      ['AAA=', 2],
      ['AAE=', 2],
      ['AAAA', 3],
      ['aGVsbG8=', 5],
      ['e30=', 2],
      [Buffer.alloc(45_000, 0x5a).toString('base64'), 45_000],
      [Buffer.alloc(45_001, 0x5b).toString('base64'), 45_001],
      [Buffer.alloc(45_002, 0x5c).toString('base64'), 45_002],
    ];

    for (const [data, bytes] of validCases) {
      expect(canonicalBase64ByteLength(data)).toBe(bytes);
      expect(Base64ObjectSchema.safeParse({ data, bytes }).success).toBe(true);
      const decoded = decodeWireData({ data, bytes });
      expect(decoded.byteLength).toBe(bytes);
      expect(Buffer.from(decoded).toString('base64')).toBe(data);
    }
  });

  test('rejects non-canonical trailing bits, malformed padding, URL-safe chars, whitespace, non-ASCII, and byte mismatch', () => {
    const invalidDataCases: Array<[data: string, bytes: number]> = [
      // Non-zero trailing pad bits
      ['AR==', 1],
      ['AB==', 1],
      ['AAB=', 2],
      ['AAC=', 2],
      ['AAD=', 2],
      // Malformed padding and length
      ['A===', 1],
      ['====', 1],
      ['AB=', 1],
      ['A', 0],
      ['AA', 1],
      ['AAA', 2],
      ['AA=A', 3],
      ['AA==AA==', 2],
      // URL-safe base64 alphabet
      ['AA-_', 3],
      ['AA-A', 3],
      ['AA_A', 3],
      // Whitespace and newlines
      ['AAAA ', 3],
      [' AAAA', 3],
      ['AA\nA', 3],
      ['AA\tA', 3],
      ['AAAA    ', 3],
      ['AAAA    ', 6],
      ['AA    ==', 4],
      ['AA= ', 2],
      // Non-ASCII
      ['éééé', 3],
    ];

    for (const [data, bytes] of invalidDataCases) {
      expect(canonicalBase64ByteLength(data)).toBe(-1);
      const parsed = Base64ObjectSchema.safeParse({ data, bytes });
      expect(parsed.success).toBe(false);
      if (!parsed.success) {
        expect(parsed.error.issues[0]?.path).toEqual(['data']);
        expect(parsed.error.issues[0]?.message).toBe('data must be canonical base64');
      }
      expect(() => decodeWireData({ data, bytes })).toThrow(
        expect.objectContaining({
          code: 'invalid-response',
          message: 'Wire payload encoding or byte count is invalid',
        }),
      );
    }

    // Exhaustive trailing-bit parity across all 64 RFC 4648 base64 symbols for 1-pad and 2-pad suffixes.
    const alphabet = 'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/';
    for (const char of alphabet) {
      const twoPad = `A${char}==`;
      const expectedTwoPad = Buffer.from(twoPad, 'base64').toString('base64') === twoPad;
      expect(canonicalBase64ByteLength(twoPad)).toBe(expectedTwoPad ? 1 : -1);
      if (expectedTwoPad) {
        expect(decodeWireData({ data: twoPad, bytes: 1 }).byteLength).toBe(1);
      } else {
        expect(() => decodeWireData({ data: twoPad, bytes: 1 })).toThrow(
          expect.objectContaining({ code: 'invalid-response' }),
        );
      }

      const onePad = `AA${char}=`;
      const expectedOnePad = Buffer.from(onePad, 'base64').toString('base64') === onePad;
      expect(canonicalBase64ByteLength(onePad)).toBe(expectedOnePad ? 2 : -1);
      if (expectedOnePad) {
        expect(decodeWireData({ data: onePad, bytes: 2 }).byteLength).toBe(2);
      } else {
        expect(() => decodeWireData({ data: onePad, bytes: 2 })).toThrow(
          expect.objectContaining({ code: 'invalid-response' }),
        );
      }
    }

    // Valid canonical base64 with wrong declared byte length reports path ['bytes'] and fails decodeWireData.
    for (const [data, wrongBytes] of [
      ['aGVsbG8=', 4],
      ['aGVsbG8=', 6],
      ['AA==', 2],
      ['', 1],
    ] as const) {
      const parsed = Base64ObjectSchema.safeParse({ data, bytes: wrongBytes });
      expect(parsed.success).toBe(false);
      if (!parsed.success) {
        expect(parsed.error.issues[0]?.path).toEqual(['bytes']);
        expect(parsed.error.issues[0]?.message).toBe('bytes must match decoded data length');
      }
      expect(() => decodeWireData({ data, bytes: wrongBytes })).toThrow(
        expect.objectContaining({ code: 'invalid-response' }),
      );
    }

    // Wire event and stream schemas inherit strict trailing-bit rejection through `base64PayloadRefinement`.
    const sampleEvent = {
      subscriptionId: crypto.randomUUID(),
      topic: 'test.canonical',
      producer: 'worker',
      bootId: crypto.randomUUID(),
      seq: 0,
      observedAt: null,
      cursor: null,
      encoding: 'base64' as const,
      data: 'AR==',
      bytes: 1,
    };
    expect(EventFrameSchema.safeParse(sampleEvent).success).toBe(false);
    expect(EventFrameSchema.safeParse({ ...sampleEvent, data: 'AQ==' }).success).toBe(true);

    const sampleChunk = {
      streamId: crypto.randomUUID(),
      from: 'worker',
      seq: 0,
      channel: 'data' as const,
      encoding: 'base64' as const,
      data: 'AAB=',
      bytes: 2,
      cursor: null,
    };
    expect(StreamChunkSchema.safeParse(sampleChunk).success).toBe(false);
    expect(StreamChunkSchema.safeParse({ ...sampleChunk, data: 'AAE=' }).success).toBe(true);
  });

  test('decodeWireData fallback branch without Uint8Array.fromBase64 enforces canonical base64 and exact byte count', () => {
    const readersPath = Bun.resolveSync('../packages/local-client/src/readers.ts', import.meta.dir);
    const originalDescriptor = Object.getOwnPropertyDescriptor(Uint8Array, 'fromBase64');
    let fallbackDecode: typeof decodeWireData;

    try {
      // `readers.ts` captures `Uint8Array.fromBase64` at module evaluation time, so reloading it
      // while the descriptor is absent exercises lines 105-108 (the non-native fallback path).
      Reflect.deleteProperty(Uint8Array, 'fromBase64');
      Reflect.deleteProperty(require.cache, readersPath);
      const reloaded = require(readersPath) as typeof import('../packages/local-client/src/readers.ts');
      fallbackDecode = reloaded.decodeWireData;

      expect(fallbackDecode).not.toBe(decodeWireData);
      const probe = fallbackDecode({ data: 'aGVsbG8=', bytes: 5 });
      // Fallback decodes through `Buffer.from(..., 'base64')` whereas native `Uint8Array.fromBase64`
      // returns a plain Uint8Array, proving the fallback branch actually executed.
      expect(Buffer.isBuffer(probe)).toBe(true);
      expect(Buffer.from(probe).toString('utf8')).toBe('hello');

      for (const [data, bytes] of [
        ['', 0],
        ['AA==', 1],
        ['AQ==', 1],
        ['AAE=', 2],
        ['AAAA', 3],
        ['aGVsbG8=', 5],
        [Buffer.alloc(45_001, 0x5b).toString('base64'), 45_001],
      ] as const) {
        const decoded = fallbackDecode({ data, bytes });
        expect(decoded.byteLength).toBe(bytes);
        expect(Buffer.from(decoded).toString('base64')).toBe(data);
      }

      const rejectedCases: Array<[data: string, bytes: number]> = [
        // Non-canonical trailing bits
        ['AR==', 1],
        ['AAB=', 2],
        // Whitespace
        ['AAAA ', 3],
        [' AAAA', 3],
        ['AA\nA', 3],
        ['AAAA    ', 3],
        ['AA    ==', 4],
        // URL-safe alphabet characters
        ['AA-_', 3],
        ['AA-A', 3],
        ['AA_A', 3],
        // Byte count mismatch on valid canonical base64
        ['aGVsbG8=', 4],
        ['aGVsbG8=', 6],
        ['AA==', 2],
        ['', 1],
      ];
      for (const [data, bytes] of rejectedCases) {
        expect(() => fallbackDecode({ data, bytes })).toThrow(
          expect.objectContaining({
            code: 'invalid-response',
            message: 'Wire payload encoding or byte count is invalid',
          }),
        );
      }
    } finally {
      if (originalDescriptor !== undefined) {
        Object.defineProperty(Uint8Array, 'fromBase64', originalDescriptor);
      }
      Reflect.deleteProperty(require.cache, readersPath);
    }

    expect(Object.getOwnPropertyDescriptor(Uint8Array, 'fromBase64')).toEqual(originalDescriptor);
  });
});

describe('utf8ByteLength parity and prepareEventPublish byte bounds', () => {
  const encoder = new TextEncoder();
  const sliceBoundary = Math.floor((64 * 1024) / 3);

  test('utf8ByteLength matches TextEncoder across ASCII, multi-byte, emoji, lone/reversed surrogates, and large strings', () => {
    const cases = [
      '',
      'a',
      'plain ascii payload {"ok":true}',
      'ñ',
      'éñ',
      '€✓完',
      '😀🦎🚀',
      '\ud800',
      '\udbff',
      '\udc00',
      '\udfff',
      '\udc00\ud800',
      '\ud800\ud800',
      '\ud800\udc00\udc00',
      `prefix\ud800middle\udc00suffix`,
      'x'.repeat(sliceBoundary - 1),
      'x'.repeat(sliceBoundary),
      'x'.repeat(sliceBoundary + 1),
      `${'x'.repeat(sliceBoundary - 1)}😀`,
      `${'x'.repeat(sliceBoundary - 1)}\ud800`,
      `${'x'.repeat(sliceBoundary - 1)}\udc00\ud800`,
      `${'x'.repeat(sliceBoundary)}😀`,
      'ascii-ñ-€-😀-'.repeat(25_000),
    ];

    for (const value of cases) {
      expect(utf8ByteLength(value)).toBe(encoder.encode(value).byteLength);
    }
  });

  test('prepareEventPublish enforces exact byte bounds without redundant schema parse', () => {
    const validInput = LocalEventPublishSchema.parse({
      topic: 'test.bounds',
      bootId: crypto.randomUUID(),
      seq: 1,
      data: 'hello 🦎',
    });
    const prepared = prepareEventPublish('publisher', validInput);
    expect(prepared.bytes).toBe(Buffer.byteLength('hello 🦎'));
    expect(Buffer.from(prepared.data, 'base64').toString('utf8')).toBe('hello 🦎');

    expect(() => prepareEventPublish('publisher', { ...validInput, data: '' })).toThrow(RangeError);
    expect(() =>
      prepareEventPublish('publisher', { ...validInput, data: 'a'.repeat(MAX_EVENT_BYTES + 1) }),
    ).toThrow(RangeError);
  });
});
