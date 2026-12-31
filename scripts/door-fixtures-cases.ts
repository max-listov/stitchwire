import { LOCAL_API_VERSION } from '../packages/contracts/src/door/common.ts';
import { LocalStatusSchema } from '../packages/contracts/src/door/status.ts';
import {
  classifyWireFailure,
  isPlannedStreamEnd,
  streamEndReasonOf,
} from '../packages/contracts/src/failure-classification.ts';
import { parseServiceDeclaration } from '../packages/contracts/src/service/declaration.ts';
import { WireClientError } from '../packages/local-client/src/errors.ts';
import {
  defaultConfigDir,
  defaultEventDropInDir,
  defaultServiceDropInDir,
  defaultStateDir,
  defaultWireSocketPath,
  type WirePathOptions,
} from '../packages/local-client/src/paths.ts';
import {
  PublishResultSchema,
  readEventItem,
  readResponse,
  readStreamItem,
  ServiceResultReaderSchema,
  StatusResultSchema,
} from '../packages/local-client/src/readers.ts';

export const UUID_1 = '11111111-1111-4111-8111-111111111111';
export const UUID_2 = '22222222-2222-4222-8222-222222222222';
export const UUID_3 = '33333333-3333-4333-8333-333333333333';
const ISO_TS = '2026-12-30T00:00:00.000Z';

function parseCheck<T>(
  fn: () => T,
): { ok: true; value: T } | { ok: false; code: string } {
  try {
    return { ok: true, value: fn() };
  } catch (error) {
    return {
      ok: false,
      code: error instanceof WireClientError ? error.code : 'invalid-response',
    };
  }
}

function sampleStatusJson(
  overrides: Record<string, unknown> = {},
): Record<string, unknown> {
  const base = LocalStatusSchema.parse({
    v: LOCAL_API_VERSION,
    nodeId: 'alpha',
    connected: true,
    lanes: [
      {
        id: 'primary',
        url: 'https://broker.example.invalid',
        connected: true,
        eventSubscriptions: { observedAt: ISO_TS, activeSubscriptions: 1 },
        serves: true,
        nodesVisible: 2,
        presence: 'ready',
        lastFailure: null,
      },
    ],
    serves: true,
    version: '0.70.0',
    publicationAudit: {
      queued: 0,
      dropped: 0,
      writeFailures: 0,
      lastFailure: null,
      journal: {
        path: '/tmp/sample-state/agent.sock.publication-audit.jsonl',
        bytes: 128,
        generations: 1,
        maxBytes: 8_388_608,
        keep: 2,
        rotations: 0,
        totalBytes: 128,
        compressionFailures: 0,
      },
    },
    allow: [],
    streams: [],
    events: {
      publish: ['sample.metrics'],
      subscribe: ['sample.metrics'],
      namespaces: { publish: ['sample.'], subscribe: ['sample.'] },
      declarations: { descriptors: [], refused: [], lanes: [] },
      activeSubscriptions: 1,
      observedAt: ISO_TS,
      subscriptions: [{ subscriptionId: UUID_1, topic: 'sample.metrics' }],
      topics: [{ topic: 'sample.metrics', activeSubscriptions: 1 }],
      pendingPublishes: 0,
      localDelivery: { accepted: 3, dropped: 0 },
    },
    services: {
      namespaces: ['sample.'],
      declarations: { descriptors: [], refused: [], lanes: [] },
    },
    bundle: {
      serial: 1,
      issuedAt: ISO_TS,
      signer: 'a'.repeat(16),
      config: 'aligned',
      detail: null,
      checkedAt: ISO_TS,
      copy: 'full',
      lanes: [],
    },
    admission: {
      maxInflight: 32,
      maxCallsPerMinute: 600,
      maxStreamProducers: 16,
      maxStreamConsumers: 16,
      maxStreamBufferedBytes: 4_194_304,
      maxEventSubscriptions: 32,
      maxPendingPublishes: 64,
      maxPublishesPerMinute: 1200,
    },
    config: null,
    release: {
      current: '0.70.0',
      latest: '0.70.0',
      latestAt: null,
      checkedAt: ISO_TS,
      ok: true,
    },
    application: {
      id: 'stitchwire-agent',
      lifecycle: 'running',
      health: 'healthy',
      ready: true,
      capturedAt: ISO_TS,
      resources: { total: 4, ready: 4, degraded: 0, failed: 0 },
    },
    nodes: [
      {
        nodeId: 'alpha',
        online: true,
        serves: true,
        connections: 1,
        since: ISO_TS,
        version: '0.70.0',
        behind: null,
        versionSeenAt: ISO_TS,
        departure: null,
        zone: 'inner',
        country: 'DE',
        observingSince: ISO_TS,
      },
      {
        nodeId: 'bravo',
        online: false,
        serves: false,
        connections: 0,
        since: null,
        version: null,
        behind: null,
        versionSeenAt: null,
        departure: { at: ISO_TS, reason: 'ping timeout', kind: 'lost' },
        zone: 'outer',
        country: null,
        observingSince: ISO_TS,
      },
    ],
  });
  return { ...base, ...overrides };
}

export function buildStatusCases() {
  const statusValid = sampleStatusJson();
  const statusForwardCompat = sampleStatusJson({
    futureTopLevelField: 'ignored-by-reader',
    lanes: [
      {
        id: 'primary',
        url: 'https://broker.example.invalid',
        connected: true,
        eventSubscriptions: {
          observedAt: ISO_TS,
          activeSubscriptions: 0,
          futureSubField: 1,
        },
        serves: true,
        nodesVisible: 1,
        presence: 'future-presence-state',
        lastFailure: null,
        futureLaneField: true,
      },
    ],
    nodes: [
      {
        nodeId: 'alpha',
        online: true,
        serves: true,
        connections: 1,
        since: ISO_TS,
        version: '0.71.0',
        behind: 'future-behind',
        versionSeenAt: ISO_TS,
        departure: null,
        zone: 'future-zone',
        country: 'US',
        observingSince: ISO_TS,
        futureNodeField: 42,
      },
    ],
  });
  const statusWrongVersion = sampleStatusJson({ v: LOCAL_API_VERSION - 1 });

  return [
    { name: 'valid-status-with-country', raw: statusValid },
    { name: 'forward-compat-additive-and-unknown-enums', raw: statusForwardCompat },
    { name: 'wrong-door-version', raw: statusWrongVersion },
  ].map(({ name, raw }) => {
    const verdict = parseCheck(() => readResponse(StatusResultSchema, raw, true));
    return {
      name,
      raw,
      expectedOk: verdict.ok,
      ...(verdict.ok
        ? {
            expectedNodeId: verdict.value.nodeId,
            expectedConnected: verdict.value.connected,
            expectedNodes: verdict.value.nodes.map((n) => ({
              nodeId: n.nodeId,
              online: n.online,
              zone: n.zone,
              country: n.country ?? null,
            })),
          }
        : { expectedErrorCode: verdict.code }),
    };
  });
}

export function buildPublishAndStreamCases() {
  const publishCases = [
    {
      name: 'accepted',
      raw: {
        ok: true,
        failure: 'none',
        refusal: 'none',
        retryAfterMs: null,
        transportCause: null,
        detail: '',
      },
    },
    {
      name: 'accepted-with-local-delivery',
      raw: {
        ok: true,
        failure: 'none',
        refusal: 'none',
        retryAfterMs: null,
        transportCause: null,
        detail: '',
        localDelivery: { accepted: 2, dropped: 1 },
      },
    },
    {
      name: 'refused-policy',
      raw: {
        ok: false,
        failure: 'denied',
        refusal: 'policy',
        retryAfterMs: null,
        transportCause: null,
        detail: 'topic not granted',
      },
    },
    {
      name: 'refused-capacity-with-retry-after',
      raw: {
        ok: false,
        failure: 'denied',
        refusal: 'capacity',
        retryAfterMs: 1500,
        transportCause: null,
        detail: 'publish rate limit',
      },
    },
    {
      name: 'refused-no-connected-lane',
      raw: {
        ok: false,
        failure: 'transport',
        refusal: 'none',
        retryAfterMs: null,
        transportCause: 'no-connected-lane',
        detail: 'no broker lane connected',
      },
    },
    {
      name: 'invalid-contradicting-refusal',
      raw: {
        ok: false,
        failure: 'none',
        refusal: 'policy',
        retryAfterMs: null,
        transportCause: null,
        detail: 'bad combination',
      },
    },
  ].map(({ name, raw }) => {
    const verdict = parseCheck(() => readResponse(PublishResultSchema, raw, false));
    return {
      name,
      raw,
      expectedOk: verdict.ok,
      ...(verdict.ok
        ? {
            expectedAccepted: verdict.value.ok,
            expectedClassification: classifyWireFailure(verdict.value) ?? null,
          }
        : { expectedErrorCode: verdict.code }),
    };
  });

  const helloB64 = Buffer.from('hello-wire', 'utf8').toString('base64');
  const eventItemCases = [
    {
      name: 'subscription-opening',
      raw: {
        v: LOCAL_API_VERSION,
        subscriptionId: UUID_1,
        topic: 'sample.metrics',
        subscriptionState: 'opening',
        lanes: [],
      },
    },
    {
      name: 'subscription-ready',
      raw: {
        v: LOCAL_API_VERSION,
        subscriptionId: UUID_1,
        topic: 'sample.metrics',
        subscriptionState: 'ready',
        lanes: ['primary'],
      },
    },
    {
      name: 'event-valid-base64',
      raw: {
        v: LOCAL_API_VERSION,
        subscriptionId: UUID_1,
        topic: 'sample.metrics',
        producer: 'alpha',
        bootId: UUID_2,
        seq: 0,
        observedAt: ISO_TS,
        cursor: 'c-0',
        encoding: 'base64',
        data: helloB64,
        bytes: 10,
      },
    },
    {
      name: 'event-mismatched-byte-count',
      raw: {
        v: LOCAL_API_VERSION,
        subscriptionId: UUID_1,
        topic: 'sample.metrics',
        producer: 'alpha',
        bootId: UUID_2,
        seq: 1,
        observedAt: ISO_TS,
        cursor: null,
        encoding: 'base64',
        data: helloB64,
        bytes: 9,
      },
    },
    {
      name: 'gap-overflow',
      raw: {
        v: LOCAL_API_VERSION,
        subscriptionId: UUID_1,
        topic: 'sample.metrics',
        producer: 'alpha',
        bootId: UUID_2,
        fromSeq: 2,
        toSeq: 5,
        reason: 'overflow',
      },
    },
    {
      name: 'gap-boot-change',
      raw: {
        v: LOCAL_API_VERSION,
        subscriptionId: UUID_1,
        topic: 'sample.metrics',
        producer: 'alpha',
        bootId: UUID_2,
        fromSeq: 0,
        toSeq: 5,
        reason: 'boot-change',
        nextBootId: UUID_3,
      },
    },
    {
      name: 'gap-invalid-inverted-range',
      raw: {
        v: LOCAL_API_VERSION,
        subscriptionId: UUID_1,
        topic: 'sample.metrics',
        producer: 'alpha',
        bootId: UUID_2,
        fromSeq: 5,
        toSeq: 2,
        reason: 'overflow',
      },
    },
    {
      name: 'gap-invalid-missing-next-boot',
      raw: {
        v: LOCAL_API_VERSION,
        subscriptionId: UUID_1,
        topic: 'sample.metrics',
        producer: 'alpha',
        bootId: UUID_2,
        fromSeq: 0,
        toSeq: 5,
        reason: 'boot-change',
      },
    },
    {
      name: 'event-error-policy',
      raw: {
        v: LOCAL_API_VERSION,
        subscriptionId: UUID_1,
        topic: 'sample.metrics',
        from: 'broker',
        failure: 'denied',
        refusal: 'policy',
        retryAfterMs: null,
        transportCause: null,
        detail: 'subscribe not granted',
      },
    },
  ].map(({ name, raw }) => {
    const verdict = parseCheck(() => readEventItem(raw));
    return {
      name,
      raw,
      expectedOk: verdict.ok,
      ...(verdict.ok
        ? {
            expectedKind: verdict.value.kind,
            ...(verdict.value.kind === 'event'
              ? { expectedText: new TextDecoder().decode(verdict.value.data) }
              : {}),
            ...(verdict.value.kind === 'error'
              ? {
                  expectedClassification:
                    classifyWireFailure(verdict.value.frame) ?? null,
                }
              : {}),
          }
        : { expectedErrorCode: verdict.code }),
    };
  });

  const streamItemCases = [
    {
      name: 'chunk-data',
      raw: {
        v: LOCAL_API_VERSION,
        streamId: UUID_1,
        from: 'bravo',
        seq: 0,
        channel: 'data',
        encoding: 'base64',
        data: helloB64,
        bytes: 10,
        cursor: 'cur-1',
      },
    },
    {
      name: 'end-completed',
      raw: {
        v: LOCAL_API_VERSION,
        streamId: UUID_1,
        from: 'bravo',
        lastSeq: 0,
        code: 0,
        reason: 'completed',
        cursor: 'cur-1',
      },
    },
    {
      name: 'end-planned-rotation',
      raw: {
        v: LOCAL_API_VERSION,
        streamId: UUID_1,
        from: 'bravo',
        lastSeq: 0,
        code: 0,
        reason: 'timeout',
        cursor: 'cur-1',
        planned: true,
      },
    },
    {
      name: 'error-denied-not-dispatched',
      raw: {
        v: LOCAL_API_VERSION,
        streamId: UUID_1,
        from: 'broker',
        failure: 'denied',
        refusal: 'policy',
        retryAfterMs: null,
        transportCause: null,
        reason: 'error',
        detail: 'service stream denied',
        delivery: 'not-dispatched',
      },
    },
    {
      name: 'error-lane-lost-unknown',
      raw: {
        v: LOCAL_API_VERSION,
        streamId: UUID_1,
        from: 'broker',
        failure: 'transport',
        refusal: 'none',
        retryAfterMs: null,
        transportCause: 'lane-lost-after-dispatch',
        reason: 'disconnect',
        detail: 'lane disconnected',
        delivery: 'unknown',
      },
    },
    {
      name: 'end-exit-code-above-i32',
      raw: {
        v: LOCAL_API_VERSION,
        streamId: UUID_1,
        from: 'bravo',
        lastSeq: 0,
        code: 4_294_967_296,
        reason: 'completed',
        cursor: null,
      },
    },
    {
      name: 'chunk-bad-base64-whitespace',
      raw: {
        v: LOCAL_API_VERSION,
        streamId: UUID_1,
        from: 'bravo',
        seq: 0,
        channel: 'data',
        encoding: 'base64',
        data: `${helloB64}\n`,
        bytes: 10,
        cursor: null,
      },
    },
  ].map(({ name, raw }) => {
    const verdict = parseCheck(() => readStreamItem(raw));
    return {
      name,
      raw,
      expectedOk: verdict.ok,
      ...(verdict.ok
        ? {
            expectedKind: verdict.value.kind,
            ...(verdict.value.kind === 'chunk'
              ? { expectedText: new TextDecoder().decode(verdict.value.data) }
              : {}),
            expectedPlannedEnd: isPlannedStreamEnd(verdict.value),
            expectedStreamEndReason: streamEndReasonOf(verdict.value) ?? null,
            expectedClassification: classifyWireFailure(verdict.value) ?? null,
          }
        : { expectedErrorCode: verdict.code }),
    };
  });

  return { publishCases, eventItemCases, streamItemCases };
}

export function buildServiceAndClassificationCases() {
  const serviceResultCases = [
    {
      name: 'response-200-json',
      raw: {
        v: LOCAL_API_VERSION,
        traceId: UUID_1,
        outcome: {
          status: 'response',
          delivery: 'received',
          httpStatus: 200,
          payload: '{"ok":true}',
        },
      },
    },
    {
      name: 'response-204-empty',
      raw: {
        v: LOCAL_API_VERSION,
        outcome: {
          status: 'response',
          delivery: 'received',
          httpStatus: 204,
          payload: '',
        },
      },
    },
    {
      name: 'response-429-backpressure-not-safe',
      raw: {
        v: LOCAL_API_VERSION,
        outcome: {
          status: 'response',
          delivery: 'received',
          httpStatus: 429,
          payload: '{"retry":true}',
        },
      },
    },
    {
      name: 'response-503-transient-not-safe',
      raw: {
        v: LOCAL_API_VERSION,
        outcome: {
          status: 'response',
          delivery: 'received',
          httpStatus: 503,
          payload: '{"busy":true}',
        },
      },
    },
    {
      name: 'response-501-permanent',
      raw: {
        v: LOCAL_API_VERSION,
        outcome: {
          status: 'response',
          delivery: 'received',
          httpStatus: 501,
          payload: '{}',
        },
      },
    },
    {
      name: 'failure-capacity-safe',
      raw: {
        v: LOCAL_API_VERSION,
        outcome: {
          status: 'failure',
          code: 'capacity',
          delivery: 'not-dispatched',
          retryAfterMs: 250,
          refusal: 'capacity',
          transportCause: null,
          detail: 'busy',
        },
      },
    },
    {
      name: 'failure-offline-safe',
      raw: {
        v: LOCAL_API_VERSION,
        outcome: {
          status: 'failure',
          code: 'offline',
          delivery: 'not-dispatched',
          retryAfterMs: null,
          refusal: 'none',
          transportCause: 'target-offline',
          detail: 'target offline',
        },
      },
    },
    {
      name: 'failure-timeout-unknown-idempotent-only',
      raw: {
        v: LOCAL_API_VERSION,
        outcome: {
          status: 'failure',
          code: 'timeout',
          delivery: 'unknown',
          retryAfterMs: null,
          refusal: 'none',
          transportCause: 'acknowledgement-timeout',
          detail: 'timed out',
        },
      },
    },
    {
      name: 'failure-cancelled-caller-abort',
      raw: {
        v: LOCAL_API_VERSION,
        outcome: {
          status: 'failure',
          code: 'cancelled',
          delivery: 'unknown',
          retryAfterMs: null,
          refusal: 'none',
          transportCause: null,
          cancellationOrigin: 'caller-abort',
          detail: 'caller aborted',
        },
      },
    },
    {
      name: 'failure-cancelled-broker-shutdown-transient',
      raw: {
        v: LOCAL_API_VERSION,
        outcome: {
          status: 'failure',
          code: 'cancelled',
          delivery: 'unknown',
          retryAfterMs: null,
          refusal: 'none',
          transportCause: null,
          cancellationOrigin: 'broker-shutdown',
          detail: 'broker shutting down',
        },
      },
    },
    {
      name: 'failure-denied-permanent',
      raw: {
        v: LOCAL_API_VERSION,
        outcome: {
          status: 'failure',
          code: 'denied',
          delivery: 'not-dispatched',
          retryAfterMs: null,
          refusal: 'policy',
          transportCause: null,
          detail: 'grant missing',
        },
      },
    },
  ].map(({ name, raw }) => {
    const verdict = parseCheck(() => readResponse(ServiceResultReaderSchema, raw, true));
    return {
      name,
      raw,
      expectedOk: verdict.ok,
      ...(verdict.ok
        ? { expectedClassification: classifyWireFailure(verdict.value) ?? null }
        : { expectedErrorCode: verdict.code }),
    };
  });

  const clientErrorClassificationCases = [
    {
      name: 'unavailable-not-sent',
      code: 'unavailable' as const,
      delivery: 'not-sent' as const,
      metadata: {},
    },
    {
      name: 'timeout-unknown',
      code: 'timeout' as const,
      delivery: 'unknown' as const,
      metadata: {},
    },
    {
      name: 'unexpected-eof-unknown',
      code: 'unexpected-eof' as const,
      delivery: 'unknown' as const,
      metadata: {},
    },
    {
      name: 'permission-not-sent',
      code: 'permission' as const,
      delivery: 'not-sent' as const,
      metadata: {},
    },
    {
      name: 'http-429-unknown',
      code: 'http' as const,
      delivery: 'unknown' as const,
      metadata: { status: 429 },
    },
    {
      name: 'http-503-unknown',
      code: 'http' as const,
      delivery: 'unknown' as const,
      metadata: { status: 503 },
    },
    {
      name: 'http-501-unknown',
      code: 'http' as const,
      delivery: 'unknown' as const,
      metadata: { status: 501 },
    },
    {
      name: 'http-505-unknown',
      code: 'http' as const,
      delivery: 'unknown' as const,
      metadata: { status: 505 },
    },
    {
      name: 'http-403-unknown',
      code: 'http' as const,
      delivery: 'unknown' as const,
      metadata: { status: 403 },
    },
    {
      name: 'cancelled-caller-abort',
      code: 'cancelled' as const,
      delivery: 'unknown' as const,
      metadata: { cancellationOrigin: 'caller-abort' as const },
    },
    {
      name: 'cancelled-agent-shutdown',
      code: 'cancelled' as const,
      delivery: 'unknown' as const,
      metadata: { cancellationOrigin: 'agent-shutdown' as const },
    },
  ].map(({ name, code, delivery, metadata }) => {
    const err = new WireClientError(code, name, delivery, metadata);
    return {
      name,
      code,
      delivery,
      metadata,
      expectedClassification: classifyWireFailure(err) ?? null,
    };
  });

  const declarationCases = [
    {
      name: 'valid-declaration',
      raw: {
        binding: {
          service: 'sample.telemetry',
          descriptorPath: '/var/lib/sample/descriptor.json',
          socketPath: '/var/lib/sample/service.sock',
          endpointPath: '/rpc',
          maxInflight: 8,
          limits: { requestBytes: 65_536, responseBytes: 262_144, timeoutMs: 5000 },
          streamLimits: { responseBytes: 1_048_576, lifetimeMs: 60_000 },
        },
        callers: [
          { caller: 'alpha', scope: { kind: 'service-read' } },
          { caller: 'bravo', scope: { kind: 'operation', operation: 'snapshot.read' } },
        ],
      },
    },
    {
      name: 'invalid-root-endpoint-path',
      raw: {
        binding: {
          service: 'sample.telemetry',
          descriptorPath: '/var/lib/sample/descriptor.json',
          socketPath: '/var/lib/sample/service.sock',
          endpointPath: '/',
          maxInflight: 8,
          limits: { requestBytes: 65_536, responseBytes: 262_144, timeoutMs: 5000 },
        },
        callers: [],
      },
    },
    {
      name: 'invalid-duplicate-caller-scope',
      raw: {
        binding: {
          service: 'sample.telemetry',
          descriptorPath: '/var/lib/sample/descriptor.json',
          socketPath: '/var/lib/sample/service.sock',
          endpointPath: '/rpc',
          maxInflight: 8,
          limits: { requestBytes: 65_536, responseBytes: 262_144, timeoutMs: 5000 },
        },
        callers: [
          { caller: 'alpha', scope: { kind: 'service-read' } },
          { caller: 'alpha', scope: { kind: 'service-read' } },
        ],
      },
    },
    {
      name: 'invalid-relative-socket-path',
      raw: {
        binding: {
          service: 'sample.telemetry',
          descriptorPath: '/var/lib/sample/descriptor.json',
          socketPath: 'relative/service.sock',
          endpointPath: '/rpc',
          maxInflight: 8,
          limits: { requestBytes: 65_536, responseBytes: 262_144, timeoutMs: 5000 },
        },
        callers: [],
      },
    },
  ].map(({ name, raw }) => ({
    name,
    raw,
    expectedOk: parseServiceDeclaration(raw).ok,
  }));

  const defaultPathCase = (name: string, options: WirePathOptions) => {
    try {
      return {
        name,
        options,
        ok: true as const,
        socketPath: defaultWireSocketPath(options),
        configDir: defaultConfigDir(options),
        stateDir: defaultStateDir(options),
        serviceDropInDir: defaultServiceDropInDir(options),
        eventDropInDir: defaultEventDropInDir(options),
      };
    } catch (error) {
      return {
        name,
        options,
        ok: false as const,
        errorContains:
          error instanceof Error ? error.message.split(':')[0] : String(error),
      };
    }
  };

  const defaultPathCases = [
    defaultPathCase('darwin-user-default', {
      platform: 'darwin',
      euid: 501,
      homeDir: '/Users/example',
      env: {},
    }),
    defaultPathCase('linux-non-root-default', {
      platform: 'linux',
      euid: 1000,
      homeDir: '/home/example',
      env: {},
    }),
    defaultPathCase('linux-root-machine', {
      platform: 'linux',
      euid: 0,
      env: {},
    }),
    defaultPathCase('env-agent-socket-override', {
      platform: 'linux',
      euid: 1000,
      homeDir: '/home/example',
      env: { STITCHWIRE_AGENT_SOCKET: '/run/custom/agent.sock' },
    }),
    defaultPathCase('env-state-and-config-override', {
      platform: 'darwin',
      euid: 501,
      homeDir: '/Users/example',
      env: {
        STITCHWIRE_STATE_DIR: '/tmp/custom-state',
        STITCHWIRE_CONFIG_DIR: '/tmp/custom-config',
      },
    }),
    defaultPathCase('env-empty-counts-as-unset', {
      platform: 'linux',
      euid: 1000,
      homeDir: '/home/example',
      env: {
        STITCHWIRE_AGENT_SOCKET: '',
        STITCHWIRE_STATE_DIR: '',
        STITCHWIRE_CONFIG_DIR: '',
      },
    }),
    defaultPathCase('env-relative-socket-rejected', {
      platform: 'linux',
      euid: 1000,
      homeDir: '/home/example',
      env: { STITCHWIRE_AGENT_SOCKET: 'relative/agent.sock' },
    }),
  ];

  return {
    serviceResultCases,
    clientErrorClassificationCases,
    declarationCases,
    defaultPathCases,
  };
}
