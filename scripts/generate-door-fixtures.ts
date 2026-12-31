/**
 * Generates `packages/contracts/fixtures/door-contract-examples.json` directly from the live
 * TypeScript contract schemas, `createServiceIngress`, path resolvers, and `classifyWireFailure`.
 *
 * TypeScript tests assert that the committed fixture matches this generator byte-for-byte; Rust
 * tests embed the exact same JSON via `include_str!` and assert identical verdicts.
 */

import { mkdir, writeFile } from 'node:fs/promises';
import { dirname, resolve } from 'node:path';
import { z } from 'zod';
import { LOCAL_API_VERSION } from '../packages/contracts/src/door/common.ts';
import {
  DOOR_MAX_FRAME_BYTES,
  DOOR_MAX_REQUEST_BYTES,
  DOOR_MAX_RESPONSE_BYTES,
  MAX_EVENT_BYTES,
  MAX_STREAM_CHUNK_BYTES,
  MAX_STREAM_TIMEOUT_MS,
  MAX_STREAM_TOTAL_BYTES,
} from '../packages/contracts/src/protocol/bounds.ts';
import {
  SERVICE_MAX_DESCRIPTOR_BYTES,
  SERVICE_MAX_INFLIGHT,
  SERVICE_MAX_RESPONSE_BYTES,
  SERVICE_MAX_TIMEOUT_MS,
} from '../packages/contracts/src/service/contracts.ts';
import { SERVICE_MAX_DECLARATION_BYTES } from '../packages/contracts/src/service/declaration.ts';
import { SERVICE_TRACE_HEADER } from '../packages/contracts/src/service/diagnostics.ts';
import { ServiceDescriptorSchema } from '../packages/contracts/src/service/policy-schema.ts';
import { SERVICE_MAX_REQUEST_BYTES } from '../packages/contracts/src/service/request-bounds.ts';
import { DOOR } from '../packages/local-client/src/door-paths.ts';
import {
  createServiceIngress,
  type ServiceCaller,
  serviceCaller,
} from '../packages/local-client/src/ingress.ts';
import {
  buildPublishAndStreamCases,
  buildServiceAndClassificationCases,
  buildStatusCases,
  UUID_1,
  UUID_2,
  UUID_3,
} from './door-fixtures-cases.ts';

export const DOOR_FIXTURES_PATH = resolve(
  import.meta.dir,
  '../packages/contracts/fixtures/door-contract-examples.json',
);

async function buildIngressExamples() {
  const descriptor = ServiceDescriptorSchema.parse({
    service: 'sample.telemetry',
    revision: '1',
    maxInflight: 8,
    operations: [
      {
        id: 'snapshot.read',
        path: '/snapshot/read',
        effect: 'read',
        limits: { requestBytes: 128, responseBytes: 4096, timeoutMs: 5000 },
        response: { kind: 'unary' },
      },
      {
        id: 'events.stream',
        path: '/events/stream',
        effect: 'read',
        limits: { requestBytes: 256, responseBytes: 65_536, timeoutMs: 5000 },
        response: { kind: 'stream', lifetimeMs: 60_000, idleTimeoutMs: 10_000 },
      },
    ],
  });

  let capturedCaller: ServiceCaller | null = null;
  let capturedPath: string | null = null;
  let capturedPayload: string | null = null;
  const ingress = createServiceIngress({
    descriptor,
    bodyTimeoutMs: 2_000,
    handler: async (req) => {
      capturedCaller = serviceCaller({ req }) ?? null;
      capturedPath = new URL(req.url).pathname;
      capturedPayload = await req.text();
      return Response.json({
        ok: true,
        operation: capturedCaller?.operation ?? null,
      });
    },
  });

  const validEnvelope = {
    v: 1,
    id: UUID_1,
    caller: 'bravo',
    callerProcess: {
      pid: 4242,
      uid: 501,
      pidVersion: 7,
      executable: '/usr/local/bin/sample-app',
      name: 'sample-app',
    },
    service: 'sample.telemetry',
    revision: '1',
    operation: 'snapshot.read',
    payload: '{"scope":"summary"}',
  };

  const validDeviceEnvelope = {
    v: 1,
    id: UUID_2,
    caller: 'phone-1',
    device: true,
    service: 'sample.telemetry',
    revision: '1',
    operation: 'snapshot.read',
    payload: '{}',
  };

  const runCase = async (
    name: string,
    method: string,
    body: string,
    headers: Record<string, string> = {},
  ) => {
    capturedCaller = null;
    capturedPath = null;
    capturedPayload = null;
    const req = new Request('http://owner.invalid/rpc', {
      method,
      headers: { 'content-type': 'application/json', ...headers },
      ...(method === 'GET' ? {} : { body }),
    });
    const res = await ingress(req);
    const json = z.record(z.string(), z.unknown()).parse(await res.json());
    return {
      name,
      method,
      headers,
      body,
      expectedStatus: res.status,
      expectedBody: json,
      ...(res.status === 200
        ? {
            expectedForwardedPath: capturedPath,
            expectedPayload: capturedPayload,
            expectedCaller: capturedCaller,
          }
        : {}),
    };
  };

  const cases = [
    await runCase(
      'valid-node-with-trace-and-process',
      'POST',
      JSON.stringify(validEnvelope),
      {
        [SERVICE_TRACE_HEADER]: UUID_3,
      },
    ),
    await runCase(
      'valid-device-without-trace-header',
      'POST',
      JSON.stringify(validDeviceEnvelope),
    ),
    await runCase('non-post-method', 'GET', ''),
    await runCase('invalid-json', 'POST', '{not-json'),
    await runCase('wrong-version', 'POST', JSON.stringify({ ...validEnvelope, v: 2 })),
    await runCase(
      'wrong-service',
      'POST',
      JSON.stringify({ ...validEnvelope, service: 'other.svc' }),
    ),
    await runCase(
      'wrong-revision',
      'POST',
      JSON.stringify({ ...validEnvelope, revision: '2' }),
    ),
    await runCase(
      'undeclared-operation',
      'POST',
      JSON.stringify({ ...validEnvelope, operation: 'unknown.op' }),
    ),
    await runCase(
      'payload-exceeds-operation-limit',
      'POST',
      JSON.stringify({
        ...validEnvelope,
        payload: JSON.stringify({ pad: 'x'.repeat(140) }),
      }),
    ),
    await runCase('envelope-exceeds-declared-content-length', 'POST', '{}', {
      'content-length': '9999999',
    }),
    await runCase(
      'caller-process-null',
      'POST',
      JSON.stringify({ ...validEnvelope, callerProcess: null }),
    ),
    await runCase(
      'caller-process-missing-pid-version',
      'POST',
      JSON.stringify({
        ...validEnvelope,
        callerProcess: {
          pid: 4242,
          uid: 501,
          executable: '/usr/local/bin/sample-app',
          name: 'sample-app',
        },
      }),
    ),
    await runCase(
      'caller-process-missing-executable',
      'POST',
      JSON.stringify({
        ...validEnvelope,
        callerProcess: {
          pid: 4242,
          uid: 501,
          pidVersion: 7,
          name: 'sample-app',
        },
      }),
    ),
    await runCase(
      'caller-process-missing-name',
      'POST',
      JSON.stringify({
        ...validEnvelope,
        callerProcess: {
          pid: 4242,
          uid: 501,
          pidVersion: 7,
          executable: '/usr/local/bin/sample-app',
        },
      }),
    ),
    await runCase(
      'caller-process-extra-field',
      'POST',
      JSON.stringify({
        ...validEnvelope,
        callerProcess: { ...validEnvelope.callerProcess, extra: 1 },
      }),
    ),
    await runCase(
      'caller-as-uuid',
      'POST',
      JSON.stringify({ ...validEnvelope, caller: UUID_1 }),
    ),
    await runCase(
      'caller-with-underscore',
      'POST',
      JSON.stringify({ ...validEnvelope, caller: 'bad_node' }),
    ),
    await runCase(
      'device-null',
      'POST',
      JSON.stringify({ ...validEnvelope, device: null }),
    ),
  ];

  return { descriptor, cases };
}

export async function buildDoorContractExamples() {
  const statusCases = buildStatusCases();
  const { publishCases, eventItemCases, streamItemCases } = buildPublishAndStreamCases();
  const {
    serviceResultCases,
    clientErrorClassificationCases,
    declarationCases,
    defaultPathCases,
  } = buildServiceAndClassificationCases();
  const ingress = await buildIngressExamples();

  return {
    schema: 'stitchwire-door-contract-examples/v1',
    doorVersion: LOCAL_API_VERSION,
    traceHeader: SERVICE_TRACE_HEADER,
    doorPaths: { ...DOOR },
    bounds: {
      DOOR_MAX_REQUEST_BYTES,
      DOOR_MAX_RESPONSE_BYTES,
      DOOR_MAX_FRAME_BYTES,
      MAX_EVENT_BYTES,
      MAX_STREAM_CHUNK_BYTES,
      MAX_STREAM_TOTAL_BYTES,
      MAX_STREAM_TIMEOUT_MS,
      SERVICE_MAX_REQUEST_BYTES,
      SERVICE_MAX_RESPONSE_BYTES,
      SERVICE_MAX_TIMEOUT_MS,
      SERVICE_MAX_INFLIGHT,
      SERVICE_MAX_DECLARATION_BYTES,
      SERVICE_MAX_DESCRIPTOR_BYTES,
    },
    defaultPathCases,
    statusCases,
    publishCases,
    eventItemCases,
    streamItemCases,
    serviceResultCases,
    clientErrorClassificationCases,
    declarationCases,
    ingress,
  };
}

if (import.meta.main) {
  const examples = await buildDoorContractExamples();
  await mkdir(dirname(DOOR_FIXTURES_PATH), { recursive: true });
  await writeFile(DOOR_FIXTURES_PATH, `${JSON.stringify(examples, null, 2)}\n`, 'utf8');
  console.log(`Wrote ${DOOR_FIXTURES_PATH}`);
}
