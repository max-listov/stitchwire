import { describe, expect, spyOn, test } from 'bun:test';
import {
  constants,
  createZstdCompress,
  zstdCompressSync,
  zstdDecompressSync,
} from 'node:zlib';
import { MAX_STREAM_TIMEOUT_MS } from '../packages/contracts/src/protocol/bounds.ts';
import type { ServiceRoute } from '../packages/contracts/src/service/contracts.ts';
import { ServiceDeclareSchema } from '../packages/contracts/src/service/declaration.ts';
import {
  ServiceBindingSchema,
  ServiceDescriptorSchema,
  type ServiceGrant,
  ServicePolicySchema,
} from '../packages/contracts/src/service/policy-schema.ts';
import { ServiceGrantRegistry } from '../packages/runtime/src/service/grant-registry.ts';
import {
  authorizeServiceRoute,
  resolveService,
} from '../packages/runtime/src/service/policy.ts';
import {
  createLaneCodec,
  LANE_FRAME_HEADER_BYTES,
  laneCodec,
  laneFrameFacts,
} from '../packages/runtime/src/transport/lane-codec.ts';
import {
  LaneVolumeMeter,
  type LaneVolumeRow,
  laneVolumeRows,
} from '../packages/runtime/src/transport/lane-volume.ts';
import { fieldsOf } from './narrow.ts';

const LANE_MAGIC = Buffer.from([0x53, 0x57, 1]);

/** Minimal MessagePack encoder for crafting raw inbound lane wire frames in negative controls. */
function encodeMsgpack(value: unknown): Buffer {
  if (value === null) return Buffer.from([0xc0]);
  if (typeof value === 'boolean') return Buffer.from([value ? 0xc3 : 0xc2]);
  if (typeof value === 'number') {
    if (Number.isInteger(value) && value >= 0 && value <= 127)
      return Buffer.from([value]);
    if (Number.isInteger(value) && value >= -32 && value < 0)
      return Buffer.from([value & 0xff]);
    const buf = Buffer.allocUnsafe(9);
    buf[0] = 0xcb;
    buf.writeDoubleBE(value, 1);
    return buf;
  }
  if (typeof value === 'string') {
    const utf8 = Buffer.from(value, 'utf8');
    if (utf8.length <= 31)
      return Buffer.concat([Buffer.from([0xa0 | utf8.length]), utf8]);
    if (utf8.length <= 255)
      return Buffer.concat([Buffer.from([0xd9, utf8.length]), utf8]);
    const head = Buffer.allocUnsafe(3);
    head[0] = 0xda;
    head.writeUInt16BE(utf8.length, 1);
    return Buffer.concat([head, utf8]);
  }
  if (Array.isArray(value)) {
    if (value.length > 15) throw new Error('fixture array too large for fixarray');
    return Buffer.concat([
      Buffer.from([0x90 | value.length]),
      ...value.map(encodeMsgpack),
    ]);
  }
  if (typeof value === 'object') {
    const entries = Object.entries(value);
    if (entries.length > 15) throw new Error('fixture object too large for fixmap');
    const parts: Buffer[] = [Buffer.from([0x80 | entries.length])];
    for (const [k, v] of entries) parts.push(encodeMsgpack(k), encodeMsgpack(v));
    return Buffer.concat(parts);
  }
  throw new Error(`unsupported fixture type: ${typeof value}`);
}

function wrapLaneFrame(
  body: Uint8Array,
  decodedBytes: number,
  compressed: boolean,
): Buffer {
  const frame = Buffer.allocUnsafe(LANE_FRAME_HEADER_BYTES + body.byteLength);
  frame.set(LANE_MAGIC);
  frame[3] = compressed ? 1 : 0;
  frame.writeUInt32BE(decodedBytes, 4);
  frame.set(body, LANE_FRAME_HEADER_BYTES);
  return frame;
}

function encodePacket(packet: unknown, codec = laneCodec): Buffer {
  const [frame] = new codec.Encoder().encode(packet);
  if (frame === undefined) throw new Error('encoder returned no frame');
  return frame;
}

function decodeFrame(frame: unknown, codec = laneCodec): unknown {
  let decoded: unknown;
  const decoder = new codec.Decoder();
  decoder.on('decoded', (packet) => {
    decoded = packet;
  });
  decoder.add(frame);
  return decoded;
}

describe('lane-codec zstd bounds, cross-compatibility and manual packet guard', () => {
  test('zstd compression bomb exceeding maxOutputLength is rejected cleanly on decode', () => {
    // 16 MiB of zeroes compresses to ~100 bytes; bounded node:zlib decode must stop at maxOutputLength.
    const bombCompressed = zstdCompressSync(Buffer.alloc(16 * 1024 * 1024), {
      params: { [constants.ZSTD_c_compressionLevel]: 1 },
    });
    expect(bombCompressed.byteLength).toBeLessThan(1024);

    const smallClaimFrame = wrapLaneFrame(bombCompressed, 64, true);
    expect(() => decodeFrame(smallClaimFrame)).toThrow();

    const boundedCodec = createLaneCodec(4096);
    const maxClaimFrame = wrapLaneFrame(bombCompressed, 4096, true);
    expect(() => decodeFrame(maxClaimFrame, boundedCodec)).toThrow();

    const overCeilingFrame = wrapLaneFrame(bombCompressed, 4097, true);
    expect(() => decodeFrame(overCeilingFrame, boundedCodec)).toThrow(
      'decoded byte limit',
    );
  });

  test('ZSTD_d_windowLogMax rejects a small valid frame declaring a 16 MiB window while accepting windowLog <= 12', async () => {
    const compressWithWindowLog = (payload: Buffer, windowLog: number): Promise<Buffer> =>
      new Promise((resolve, reject) => {
        const chunks: Buffer[] = [];
        // Streaming zstd omits the single-segment shortcut so the requested `ZSTD_c_windowLog`
        // is encoded verbatim in the frame header even for small payloads.
        const stream = createZstdCompress({
          params: { [constants.ZSTD_c_windowLog]: windowLog },
        });
        stream.on('data', (chunk: Buffer) => chunks.push(chunk));
        stream.on('end', () => resolve(Buffer.concat(chunks)));
        stream.on('error', reject);
        stream.end(payload);
      });

    const packet = {
      type: 2,
      nsp: '/' as const,
      id: 77,
      data: ['event:event', { topic: 'example.window', body: 'w'.repeat(1800) }],
    };
    const plain = encodeMsgpack(packet);
    expect(plain.byteLength).toBeLessThanOrEqual(4096);

    const wideWindowBody = await compressWithWindowLog(plain, 24);
    const boundedWindowBody = await compressWithWindowLog(plain, 12);

    // Proof that `maxOutputLength` alone accepts the 24-bit-window frame; only `ZSTD_d_windowLogMax`
    // (`Math.max(10, Math.ceil(Math.log2(4096))) === 12`) refuses it.
    expect(
      zstdDecompressSync(wideWindowBody, { maxOutputLength: plain.byteLength })
        .byteLength,
    ).toBe(plain.byteLength);

    const boundedCodec = createLaneCodec(4096);
    const wideWindowFrame = wrapLaneFrame(wideWindowBody, plain.byteLength, true);
    let thrown: unknown;
    try {
      decodeFrame(wideWindowFrame, boundedCodec);
    } catch (error) {
      thrown = error;
    }
    expect(thrown).toBeInstanceOf(Error);
    expect(thrown).toMatchObject({ code: 'ZSTD_error_frameParameter_windowTooLarge' });

    // Positive control: the exact same payload compressed with `ZSTD_c_windowLog: 12` decodes cleanly.
    const boundedWindowFrame = wrapLaneFrame(boundedWindowBody, plain.byteLength, true);
    expect(decodeFrame(boundedWindowFrame, boundedCodec)).toEqual(packet);
  });

  test('Bun zstd encode interoperates with node:zlib decode and handles Uint8Array subarray views', () => {
    // Reusing one Encoder across shrinking payloads ensures encodeSharedRef returns a subarray view
    // whose byteLength is smaller than its backing ArrayBuffer.
    const encoder = new laneCodec.Encoder();
    const largePacket = {
      type: 2,
      nsp: '/' as const,
      id: 1,
      data: [
        'service:result',
        { id: 'req-1', payload: 'compressible-block-'.repeat(1200) },
      ],
    };
    const smallerPacket = {
      type: 2,
      nsp: '/' as const,
      id: 2,
      data: ['service:result', { id: 'req-2', payload: 'second-block-'.repeat(200) }],
    };

    const [largeFrame] = encoder.encode(largePacket);
    const [smallerFrame] = encoder.encode(smallerPacket);
    if (largeFrame === undefined || smallerFrame === undefined)
      throw new Error('missing encoded frame');

    for (const [frame, expected] of [
      [largeFrame, largePacket],
      [smallerFrame, smallerPacket],
    ] as const) {
      expect(frame[3]).toBe(1);
      const claimedDecodedBytes = frame.readUInt32BE(4);
      const decompressedByZlib = zstdDecompressSync(
        frame.subarray(LANE_FRAME_HEADER_BYTES),
        {
          maxOutputLength: claimedDecodedBytes,
        },
      );
      expect(decompressedByZlib.byteLength).toBe(claimedDecodedBytes);
      expect(decodeFrame(frame)).toEqual(expected);
    }

    // Verify Bun.zstdCompressSync respects non-zero byteOffset on a subarray surrounded by sentinels.
    if (typeof Bun !== 'undefined' && typeof Bun.zstdCompressSync === 'function') {
      const backing = new Uint8Array(4096);
      backing.fill(0xaa);
      const slice = backing.subarray(256, 256 + 2048);
      slice.fill(0x42);
      const compressed = Bun.zstdCompressSync(slice, { level: 1 });
      const decompressed = zstdDecompressSync(compressed, {
        maxOutputLength: slice.byteLength,
      });
      expect(decompressed.byteLength).toBe(2048);
      expect(decompressed.every((byte) => byte === 0x42)).toBe(true);
    }

    // Build a frame compressed via node:zlib and pass it to laneCodec.Decoder as a non-zero-offset subarray.
    const packet = {
      type: 2,
      nsp: '/' as const,
      id: 99,
      data: ['event:event', { topic: 'example.cross', body: 'zlib-frame-'.repeat(250) }],
    };
    const rawMsgpack = encodeMsgpack(packet);
    const zlibBody = zstdCompressSync(rawMsgpack, {
      params: { [constants.ZSTD_c_compressionLevel]: 3 },
    });
    expect(zlibBody.byteLength).toBeLessThan(rawMsgpack.byteLength);
    const zlibFrame = wrapLaneFrame(zlibBody, rawMsgpack.byteLength, true);

    const padded = new Uint8Array(zlibFrame.byteLength + 64);
    padded.fill(0xde);
    padded.set(zlibFrame, 24);
    const subarrayView = padded.subarray(24, 24 + zlibFrame.byteLength);
    expect(subarrayView.byteOffset).toBe(24);
    expect(decodeFrame(subarrayView)).toEqual(packet);
  });

  test('manual packet guard strips unknown extra keys and rejects invalid fields on encode and decode', () => {
    // Unknown keys must be stripped on encode (both in frameFacts and in the emitted wire frame).
    const withExtras = {
      type: 2,
      nsp: '/',
      id: 42,
      data: ['service:call', { id: 'c1' }],
      extra: 'strip-me',
      attachments: 2,
    };
    const frame = encodePacket(withExtras);
    const facts = laneFrameFacts(frame);
    expect(facts?.packet).toEqual({
      type: 2,
      nsp: '/',
      id: 42,
      data: ['service:call', { id: 'c1' }],
    });
    expect(facts !== undefined && 'extra' in facts.packet).toBe(false);
    expect(facts !== undefined && 'attachments' in facts.packet).toBe(false);

    const decodedOutbound = fieldsOf(decodeFrame(frame));
    expect(decodedOutbound).toEqual({
      type: 2,
      nsp: '/',
      id: 42,
      data: ['service:call', { id: 'c1' }],
    });
    expect(Object.keys(decodedOutbound).sort()).toEqual(['data', 'id', 'nsp', 'type']);

    // Unknown keys arriving on the wire must also be stripped on decode.
    const rawWithExtras = encodeMsgpack({
      type: 2,
      nsp: '/',
      id: 7,
      data: ['ping', { ok: true }],
      extra: 'from-peer',
      attachments: 1,
    });
    const decodedInbound = fieldsOf(
      decodeFrame(wrapLaneFrame(rawWithExtras, rawWithExtras.byteLength, false)),
    );
    expect(decodedInbound).toEqual({
      type: 2,
      nsp: '/',
      id: 7,
      data: ['ping', { ok: true }],
    });
    expect(Object.keys(decodedInbound).sort()).toEqual(['data', 'id', 'nsp', 'type']);

    // Valid safe-integer id boundary (0 and Number.MAX_SAFE_INTEGER) and absent optional fields.
    expect(decodeFrame(encodePacket({ type: 1, nsp: '/' }))).toEqual({
      type: 1,
      nsp: '/',
    });
    expect(
      Object.keys(fieldsOf(decodeFrame(encodePacket({ type: 1, nsp: '/' })))),
    ).toEqual(['type', 'nsp']);
    expect(decodeFrame(encodePacket({ type: 3, nsp: '/', id: 0, data: [] }))).toEqual({
      type: 3,
      nsp: '/',
      id: 0,
      data: [],
    });
    expect(
      decodeFrame(
        encodePacket({ type: 3, nsp: '/', id: Number.MAX_SAFE_INTEGER, data: [] }),
      ),
    ).toEqual({
      type: 3,
      nsp: '/',
      id: Number.MAX_SAFE_INTEGER,
      data: [],
    });

    const invalidPackets: unknown[] = [
      // Invalid id values
      { type: 2, nsp: '/', id: -1, data: ['ev'] },
      { type: 2, nsp: '/', id: 1.5, data: ['ev'] },
      { type: 2, nsp: '/', id: Number.MAX_SAFE_INTEGER + 1, data: ['ev'] },
      { type: 2, nsp: '/', id: Number.NaN, data: ['ev'] },
      { type: 2, nsp: '/', id: Number.POSITIVE_INFINITY, data: ['ev'] },
      { type: 2, nsp: '/', id: Number.NEGATIVE_INFINITY, data: ['ev'] },
      { type: 2, nsp: '/', id: '1', data: ['ev'] },
      { type: 2, nsp: '/', id: null, data: ['ev'] },
      // Invalid type values
      { type: -1, nsp: '/' },
      { type: 5, nsp: '/' },
      { type: 1.5, nsp: '/' },
      { type: Number.NaN, nsp: '/' },
      { type: '2', nsp: '/', data: ['ev'] },
      // Missing or non-root nsp
      { type: 1 },
      { type: 1, nsp: '/other' },
      { type: 1, nsp: 123 },
      { type: 1, nsp: null },
      // Invalid per-type data shapes
      { type: 0, nsp: '/', data: 'not-a-record' },
      { type: 1, nsp: '/', data: {} },
      { type: 2, nsp: '/', data: [] },
      { type: 2, nsp: '/', data: [123] },
      { type: 2, nsp: '/', data: ['connect'] },
      { type: 3, nsp: '/', data: 'not-an-array' },
      { type: 4, nsp: '/', data: ['array-not-allowed'] },
      // Non-object roots
      null,
      [],
      'raw-string',
      42,
      true,
    ];

    for (const bad of invalidPackets) {
      expect(() => encodePacket(bad)).toThrow('invalid lane packet');
      const raw = encodeMsgpack(bad);
      expect(() => decodeFrame(wrapLaneFrame(raw, raw.byteLength, false))).toThrow(
        'invalid lane packet',
      );
    }
    expect(() => encodePacket(undefined)).toThrow('invalid lane packet');
  });
});

describe('WeakMap service grant index and frozen ServiceGrantRegistry cache', () => {
  const makeRoute = (
    from: string,
    to: string,
    service: string,
    operation: string,
    timeoutMs = 1000,
  ): ServiceRoute => ({
    id: '00000000-0000-4000-8000-000000000001',
    from,
    to,
    service,
    revision: '1',
    operation,
    payload: '{}',
    timeoutMs,
  });

  function linearAuthorize(
    grants: readonly ServiceGrant[],
    call: ServiceRoute,
  ): ServiceRoute | null {
    const matched = grants.some(
      (grant) =>
        grant.caller === call.from &&
        grant.target === call.to &&
        grant.service === call.service &&
        (grant.scope.kind === 'service-read' || grant.scope.operation === call.operation),
    );
    return matched ? call : null;
  }

  test('empty grants fast-path and 300-grant table match linear authorization without key collisions', () => {
    const sampleRoute = makeRoute('caller-0', 'target-0', 'example.svc0', 'read');
    expect(authorizeServiceRoute([], sampleRoute)).toBeNull();
    expect(authorizeServiceRoute([], sampleRoute)).toBeNull();

    const grants: ServiceGrant[] = [];
    for (let i = 0; i < 300; i++) {
      const base = {
        caller: `caller-${i % 20}`,
        target: `target-${i % 15}`,
        service: `example.svc${i}`,
      };
      grants.push(
        i % 3 === 0
          ? { ...base, scope: { kind: 'service-read' } }
          : { ...base, scope: { kind: 'operation', operation: `op-${i % 7}` } },
      );
    }
    // Multiple grants sharing the same (caller, target, service) bucket.
    grants.push(
      {
        caller: 'multi',
        target: 'worker',
        service: 'example.multi',
        scope: { kind: 'operation', operation: 'op-a' },
      },
      {
        caller: 'multi',
        target: 'worker',
        service: 'example.multi',
        scope: { kind: 'operation', operation: 'op-b' },
      },
    );
    // Synthetic delimiter-bearing identifiers verify length-prefixed composite keys cannot collide.
    grants.push({
      caller: 'a|b',
      target: 'c:d',
      service: 'e',
      scope: { kind: 'service-read' },
    });

    const probes: ServiceRoute[] = [
      makeRoute('caller-0', 'target-0', 'example.svc0', 'anything'),
      makeRoute('caller-1', 'target-1', 'example.svc1', 'op-1'),
      makeRoute('caller-1', 'target-1', 'example.svc1', 'op-wrong'),
      makeRoute('caller-19', 'target-14', 'example.svc299', 'op-5'),
      makeRoute('caller-19', 'target-14', 'example.svc299', 'op-0'),
      makeRoute('multi', 'worker', 'example.multi', 'op-a'),
      makeRoute('multi', 'worker', 'example.multi', 'op-b'),
      makeRoute('multi', 'worker', 'example.multi', 'op-c'),
      makeRoute('absent', 'target-0', 'example.svc0', 'op-0'),
      // Delimiter collision probes against ('a|b', 'c:d', 'e')
      makeRoute('a|b', 'c:d', 'e', 'read'),
      makeRoute('a', 'b|c:d', 'e', 'read'),
      makeRoute('a|b|c', 'd', 'e', 'read'),
      makeRoute('a|b', 'c', 'd:e', 'read'),
    ];

    // Query twice so both cold index build and warm WeakMap hit are verified.
    for (let pass = 0; pass < 2; pass++) {
      for (const probe of probes) {
        expect(authorizeServiceRoute(grants, probe)).toEqual(
          linearAuthorize(grants, probe),
        );
      }
    }

    // Verify resolveService uses the indexed grant lookup accurately on a 256+ grant table.
    const limits = { requestBytes: 1024, responseBytes: 4096, timeoutMs: 2000 };
    const descriptor = ServiceDescriptorSchema.parse({
      service: 'example.svc0',
      revision: '1',
      maxInflight: 4,
      operations: [
        { id: 'query', path: '/q', effect: 'read', limits, response: { kind: 'unary' } },
        {
          id: 'mutate',
          path: '/m',
          effect: 'write',
          limits,
          response: { kind: 'unary' },
        },
      ],
    });
    const policy = ServicePolicySchema.parse({
      bindings: [
        ServiceBindingSchema.parse({
          service: 'example.svc0',
          descriptorPath: '/tmp/example-svc0.json',
          socketPath: '/tmp/example-svc0.sock',
          endpointPath: '/invoke',
          maxInflight: 4,
          limits,
        }),
      ],
      grants: grants.slice(0, 260),
    });
    expect(
      resolveService(
        policy,
        'target-0',
        makeRoute('caller-0', 'target-0', 'example.svc0', 'query'),
        descriptor,
      ).accepted,
    ).toBe(true);
    expect(
      resolveService(
        policy,
        'target-0',
        makeRoute('caller-0', 'target-0', 'example.svc0', 'mutate'),
        descriptor,
      ),
    ).toEqual({ accepted: false, code: 'denied' });
  });

  test('ServiceGrantRegistry caches a frozen array and invalidates it only on mutation', () => {
    const initialGrant: ServiceGrant = {
      caller: 'reader',
      target: 'worker',
      service: 'fleet.status',
      scope: { kind: 'service-read' },
    };
    const registry = new ServiceGrantRegistry(
      {
        serviceGrants: [initialGrant],
        serviceNamespaces: { worker: ['owner.'] },
      },
      () => false,
    );

    const first = registry.grants();
    expect(Object.isFrozen(first)).toBe(true);
    expect(registry.grants()).toBe(first);
    expect(() => {
      // @ts-expect-error the projection is read-only to the compiler as well
      first.push(initialGrant);
    }).toThrow(TypeError);

    const fleetRoute = makeRoute('reader', 'worker', 'fleet.status', 'read');
    const declaredRoute = makeRoute('reader', 'worker', 'owner.items', 'list');
    expect(authorizeServiceRoute(first, fleetRoute)).toEqual(fleetRoute);
    expect(authorizeServiceRoute(first, declaredRoute)).toBeNull();

    // A rejected spoofed declaration does not mutate state or drop the cached reference.
    const spoofAck = registry.declare(
      'reader',
      ServiceDeclareSchema.parse({
        target: 'worker',
        grants: [
          {
            caller: 'reader',
            target: 'worker',
            service: 'owner.items',
            scope: { kind: 'service-read' },
          },
        ],
      }),
    );
    expect(spoofAck.accepted).toBe(0);
    expect(registry.grants()).toBe(first);

    // Valid declaration invalidates the cache and returns a new frozen array.
    const ack = registry.declare(
      'worker',
      ServiceDeclareSchema.parse({
        target: 'worker',
        grants: [
          {
            caller: 'reader',
            target: 'worker',
            service: 'owner.items',
            scope: { kind: 'service-read' },
          },
        ],
      }),
    );
    expect(ack.accepted).toBe(1);
    const second = registry.grants();
    expect(second).not.toBe(first);
    expect(Object.isFrozen(second)).toBe(true);
    expect(registry.grants()).toBe(second);
    expect(authorizeServiceRoute(second, fleetRoute)).toEqual(fleetRoute);
    expect(authorizeServiceRoute(second, declaredRoute)).toEqual(declaredRoute);

    // Empty declaration withdraws the node's grants and produces a fresh frozen snapshot.
    registry.declare(
      'worker',
      ServiceDeclareSchema.parse({ target: 'worker', grants: [] }),
    );
    const third = registry.grants();
    expect(third).not.toBe(second);
    expect(Object.isFrozen(third)).toBe(true);
    expect(authorizeServiceRoute(third, declaredRoute)).toBeNull();
    expect(authorizeServiceRoute(third, fleetRoute)).toEqual(fleetRoute);
  });
});

describe('LaneVolumeMeter nested-Map key collision resistance and route bounds', () => {
  function eventFrame(event: string, payload: Record<string, unknown>): Buffer {
    return encodePacket({ type: 2, nsp: '/', data: [event, payload] });
  }

  test('distinguishes null from empty string and prevents collisions on NUL, colon, comma and pipe', () => {
    const rows: LaneVolumeRow[] = [];
    const meter = new LaneVolumeMeter((batch) => rows.push(...laneVolumeRows(batch)));

    const groupCases: Array<{
      connection: string;
      nodeId: string;
      event: string;
      service: string | null;
      topic: string | null;
    }> = [
      // null vs empty string on service and topic
      { connection: 'c', nodeId: 'n', event: 'ev', service: null, topic: null },
      { connection: 'c', nodeId: 'n', event: 'ev', service: '', topic: null },
      { connection: 'c', nodeId: 'n', event: 'ev', service: null, topic: '' },
      { connection: 'c', nodeId: 'n', event: 'ev', service: '', topic: '' },
      { connection: 'c', nodeId: 'n', event: 'ev', service: '-', topic: null },
      { connection: 'c', nodeId: 'n', event: 'ev', service: null, topic: '-' },
      { connection: 'c', nodeId: 'n', event: 'ev', service: '0:', topic: null },
      // Adjacent delimiter ambiguity on connection/nodeId (also exercises flush batch keying)
      { connection: 'a:b', nodeId: 'c', event: 'ev', service: null, topic: null },
      { connection: 'a', nodeId: 'b:c', event: 'ev', service: null, topic: null },
      { connection: 'a,1:b', nodeId: 'c', event: 'ev', service: null, topic: null },
      { connection: 'a', nodeId: '1:b,c', event: 'ev', service: null, topic: null },
      { connection: 'a|b', nodeId: 'c', event: 'ev', service: null, topic: null },
      { connection: 'a', nodeId: 'b|c', event: 'ev', service: null, topic: null },
      { connection: 'a\0b', nodeId: 'c', event: 'ev', service: null, topic: null },
      { connection: 'a', nodeId: 'b\0c', event: 'ev', service: null, topic: null },
      // Adjacent delimiter ambiguity on service/topic
      { connection: 'c', nodeId: 'n', event: 'ev', service: 'svc:a', topic: 'top' },
      { connection: 'c', nodeId: 'n', event: 'ev', service: 'svc', topic: 'a:top' },
      { connection: 'c', nodeId: 'n', event: 'ev', service: 'svc,1:a', topic: 'top' },
      { connection: 'c', nodeId: 'n', event: 'ev', service: 'svc', topic: '1:a,top' },
      { connection: 'c', nodeId: 'n', event: 'ev', service: 'svc|a', topic: 'top' },
      { connection: 'c', nodeId: 'n', event: 'ev', service: 'svc', topic: 'a|top' },
      { connection: 'c', nodeId: 'n', event: 'ev', service: 'svc\0a', topic: 'top' },
      { connection: 'c', nodeId: 'n', event: 'ev', service: 'svc', topic: 'a\0top' },
    ];

    for (const item of groupCases) {
      const payload: Record<string, unknown> = {};
      if (item.service !== null) payload.service = item.service;
      if (item.topic !== null) payload.topic = item.topic;
      meter.record(item.connection, item.nodeId, 'in', eventFrame(item.event, payload));
    }
    // Second frame for the exact empty-string bucket must aggregate into that bucket only, not null.
    meter.record('c', 'n', 'in', eventFrame('ev', { service: '', topic: '' }));
    meter.flush();

    expect(rows).toHaveLength(groupCases.length);
    for (const item of groupCases) {
      const matches = rows.filter(
        (row) =>
          row.connection === item.connection &&
          row.nodeId === item.nodeId &&
          row.event === item.event &&
          row.service === item.service &&
          row.topic === item.topic,
      );
      expect(matches).toHaveLength(1);
      const expectedFrames =
        item.connection === 'c' &&
        item.nodeId === 'n' &&
        item.service === '' &&
        item.topic === ''
          ? 2
          : 1;
      expect(matches[0]?.frames).toBe(expectedFrames);
    }
  });

  test('route attribution map keeps delimiter-ambiguous (connection, id) pairs isolated', () => {
    const rows: LaneVolumeRow[] = [];
    const meter = new LaneVolumeMeter((batch) => rows.push(...laneVolumeRows(batch)));

    const pairs: Array<{ connection: string; id: string; service: string }> = [
      { connection: 'conn:a', id: 'b', service: 'svc.one' },
      { connection: 'conn', id: 'a:b', service: 'svc.two' },
      { connection: 'conn,1:a', id: 'b', service: 'svc.three' },
      { connection: 'conn', id: '1:a,b', service: 'svc.four' },
      { connection: 'conn\0a', id: 'b', service: 'svc.five' },
      { connection: 'conn', id: 'a\0b', service: 'svc.six' },
      { connection: 'conn|a', id: 'b', service: 'svc.seven' },
      { connection: 'conn', id: 'a|b', service: 'svc.eight' },
    ];

    for (const pair of pairs) {
      meter.record(
        pair.connection,
        'worker',
        'in',
        eventFrame('service:call', { id: pair.id, service: pair.service }),
      );
    }
    for (const pair of pairs) {
      meter.record(
        pair.connection,
        'worker',
        'out',
        eventFrame('service:result', { id: pair.id }),
      );
    }
    meter.flush();

    const results = rows.filter((row) => row.event === 'service:result');
    expect(results).toHaveLength(pairs.length);
    for (const pair of pairs) {
      const matched = results.filter(
        (row) => row.connection === pair.connection && row.service === pair.service,
      );
      expect(matched).toHaveLength(1);
      expect(matched[0]?.frames).toBe(1);
    }
  });

  test('MAX_ROUTES (4096) eviction drops the oldest route while route #4097 resolves cleanly', () => {
    const clock = spyOn(Date, 'now').mockReturnValue(1_000_000);
    try {
      const rows: LaneVolumeRow[] = [];
      const meter = new LaneVolumeMeter((batch) => rows.push(...laneVolumeRows(batch)));

      // Route #1 on a dedicated connection so eviction also removes an emptied inner Map.
      meter.record(
        'conn-oldest',
        'worker',
        'in',
        eventFrame('service:call', { id: 'req-0', service: 'svc.oldest' }),
      );
      for (let i = 1; i <= 4096; i++) {
        meter.record(
          'conn-main',
          'worker',
          'in',
          eventFrame('service:call', { id: `req-${i}`, service: 'svc.active' }),
        );
      }

      // Probe oldest (evicted), second-oldest (retained), and route #4097 (retained).
      meter.record(
        'conn-oldest',
        'worker',
        'out',
        eventFrame('service:result', { id: 'req-0' }),
      );
      meter.record(
        'conn-main',
        'worker',
        'out',
        eventFrame('service:result', { id: 'req-1' }),
      );
      meter.record(
        'conn-main',
        'worker',
        'out',
        eventFrame('service:result', { id: 'req-4096' }),
      );
      meter.flush();

      const oldestResult = rows.find(
        (row) => row.connection === 'conn-oldest' && row.event === 'service:result',
      );
      expect(oldestResult?.service).toBeNull();
      const retainedResults = rows.filter(
        (row) => row.connection === 'conn-main' && row.event === 'service:result',
      );
      expect(retainedResults).toHaveLength(1);
      expect(retainedResults[0]?.service).toBe('svc.active');
      expect(retainedResults[0]?.frames).toBe(2);

      // One more distinct route evicts `('conn-main', 'req-1')` while preserving `req-2` and `req-4097`.
      rows.length = 0;
      meter.record(
        'conn-main',
        'worker',
        'in',
        eventFrame('service:call', { id: 'req-4097', service: 'svc.latest' }),
      );
      meter.record(
        'conn-main',
        'worker',
        'out',
        eventFrame('service:result', { id: 'req-1' }),
      );
      meter.record(
        'conn-main',
        'worker',
        'out',
        eventFrame('service:result', { id: 'req-2' }),
      );
      meter.record(
        'conn-main',
        'worker',
        'out',
        eventFrame('service:result', { id: 'req-4097' }),
      );
      meter.flush();

      const afterNextEviction = rows.filter((row) => row.event === 'service:result');
      expect(afterNextEviction.find((row) => row.service === null)?.frames).toBe(1);
      expect(afterNextEviction.find((row) => row.service === 'svc.active')?.frames).toBe(
        1,
      );
      expect(afterNextEviction.find((row) => row.service === 'svc.latest')?.frames).toBe(
        1,
      );
    } finally {
      clock.mockRestore();
    }
  });

  test('flush() purges TTL-expired routes and decrements routeCount so fresh inserts do not prematurely evict active routes', () => {
    const startMs = 1_000_000;
    // Matches `ROUTE_TTL_MS = MAX_STREAM_TIMEOUT_MS + LANE_VOLUME_FLUSH_MS (60_000)`.
    const routeTtlMs = MAX_STREAM_TIMEOUT_MS + 60_000;
    const clock = spyOn(Date, 'now').mockReturnValue(startMs);
    try {
      const rows: LaneVolumeRow[] = [];
      const meter = new LaneVolumeMeter((batch) => rows.push(...laneVolumeRows(batch)));

      for (let i = 0; i < 3000; i++) {
        meter.record(
          'conn',
          'worker',
          'in',
          eventFrame('service:call', { id: `old-${i}`, service: 'svc.old' }),
        );
      }

      // Advance close to expiry and insert 1000 active routes (total 4000 <= 4096).
      clock.mockReturnValue(startMs + routeTtlMs - 10_000);
      for (let i = 0; i < 1000; i++) {
        meter.record(
          'conn',
          'worker',
          'in',
          eventFrame('service:call', { id: `mid-${i}`, service: 'svc.mid' }),
        );
      }

      // Advance past `old-*` TTL and flush: all 3000 expired routes must purge and decrement `routeCount` to 1000.
      clock.mockReturnValue(startMs + routeTtlMs);
      meter.flush();
      rows.length = 0;

      // Insert 3000 fresh routes: if `routeCount` had failed to decrement on TTL purge, this would exceed
      // 4096 and evict all 1000 `mid-*` routes; with accurate decrement, total stays 4000 <= 4096.
      for (let i = 0; i < 3000; i++) {
        meter.record(
          'conn',
          'worker',
          'in',
          eventFrame('service:call', { id: `fresh-${i}`, service: 'svc.fresh' }),
        );
      }

      meter.record(
        'conn',
        'worker',
        'out',
        eventFrame('service:result', { id: 'old-0' }),
      );
      meter.record(
        'conn',
        'worker',
        'out',
        eventFrame('service:result', { id: 'old-2999' }),
      );
      meter.record(
        'conn',
        'worker',
        'out',
        eventFrame('service:result', { id: 'mid-0' }),
      );
      meter.record(
        'conn',
        'worker',
        'out',
        eventFrame('service:result', { id: 'mid-999' }),
      );
      meter.record(
        'conn',
        'worker',
        'out',
        eventFrame('service:result', { id: 'fresh-0' }),
      );
      meter.record(
        'conn',
        'worker',
        'out',
        eventFrame('service:result', { id: 'fresh-2999' }),
      );
      meter.flush();

      const results = rows.filter((row) => row.event === 'service:result');
      expect(results.find((row) => row.service === null)?.frames).toBe(2);
      expect(results.find((row) => row.service === 'svc.mid')?.frames).toBe(2);
      expect(results.find((row) => row.service === 'svc.fresh')?.frames).toBe(2);
    } finally {
      clock.mockRestore();
    }
  });
});
