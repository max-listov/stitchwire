import { afterAll, describe, expect, test } from 'bun:test';
import { mkdirSync, mkdtempSync, realpathSync, rmSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { LOCAL_API_VERSION } from '../packages/contracts/src/door/common.ts';
import type { EnrollmentDescriptor } from '../packages/contracts/src/enrollment/request.ts';
import type { EventDeclareAck } from '../packages/contracts/src/protocol/topic.ts';
import { ServiceOutcomeSchema } from '../packages/contracts/src/service/contracts.ts';
import type { ServiceDeclareAck } from '../packages/contracts/src/service/declaration.ts';
import type { WireClient } from '../packages/local-client/src/client.ts';
import { WireClientError } from '../packages/local-client/src/errors.ts';
import { sha256 } from '../packages/runtime/src/config/io.ts';
import { NodeConfigSchema } from '../packages/runtime/src/config/node.ts';
import { ownedDeclarations } from '../packages/runtime/src/enrollment/bindings.ts';
import {
  EnrollmentError,
  failureOf,
} from '../packages/runtime/src/enrollment/failure.ts';
import {
  checkDeclarationAcks,
  serviceProof,
} from '../packages/runtime/src/enrollment/observe.ts';
import { ServiceDeclarer } from '../packages/runtime/src/node/service-declarations.ts';
import { TopicDeclarer } from '../packages/runtime/src/node/topic-declarations.ts';
import { present } from './narrow.ts';

// A short root: socket paths named in declarations are bounded by the Unix socket path limit.
const root = realpathSync(mkdtempSync('/tmp/wda-'));
afterAll(() => rmSync(root, { recursive: true, force: true }));
const limits = { requestBytes: 1024, responseBytes: 4096, timeoutMs: 2000 };
const reader = [{ caller: 'reader', scope: { kind: 'service-read' } }];
const request = { brokers: [{ id: 'primary', url: 'https://broker.example' }] };
type ProofClient = Pick<WireClient, 'invokeService' | 'close'>;
type Outcome = Awaited<ReturnType<ProofClient['invokeService']>>['outcome'];
const namespaces = { publish: ['owner.'], subscribe: [] };
let serial = 0;

function workDir(): string {
  const dir = join(root, `case-${serial++}`);
  mkdirSync(join(dir, 'services.d'), { recursive: true, mode: 0o700 });
  mkdirSync(join(dir, 'events.d'), { recursive: true, mode: 0o700 });
  return dir;
}
function declaration(path: string, service: string, socket: string): string {
  const binding = {
    service,
    descriptorPath: join(path, '..', `${service}.descriptor.json`),
    socketPath: join(root, socket),
    endpointPath: '/wire',
    maxInflight: 4,
    limits,
  };
  writeFileSync(path, JSON.stringify({ binding, callers: reader }), { mode: 0o600 });
  return path;
}
function topics(path: string, ...names: string[]): string {
  const declared = Object.fromEntries(
    names.map((name) => [name, { delivery: 'ordered' }]),
  );
  writeFileSync(path, JSON.stringify({ topics: declared }), { mode: 0o600 });
  return path;
}

type Answer<Sent, Ack> = (sent: Sent) => Ack | null;
const acceptAll = {
  services: (sent: { grants: unknown[] }): ServiceDeclareAck => ({
    accepted: sent.grants.length,
    refused: [],
  }),
  topics: (sent: { topics: Record<string, unknown> }): EventDeclareAck => ({
    accepted: Object.keys(sent.topics),
    refused: [],
  }),
};

/**
 * The status an agent reports after reading these explicit files and the drop-in directories of
 * `dir`, with each kind's lane answering as given, and what the owner of `bindings` holds in it.
 */
async function observed(
  dir: string,
  bindings: EnrollmentDescriptor[],
  answers: {
    services?: Answer<{ grants: unknown[] }, ServiceDeclareAck>;
    topics?: Answer<{ topics: Record<string, unknown> }, EventDeclareAck>;
  } = {},
) {
  const config = NodeConfigSchema.parse({
    nodeId: 'worker',
    brokers: [{ id: 'primary', url: 'http://127.0.0.1:9', token: 'x'.repeat(40) }],
    services: {
      bindings: [],
      grants: [],
      namespaces: ['owner.'],
      descriptors: bindings
        .filter(({ kind }) => kind === 'service')
        .map(({ path }) => path),
      dropInDir: join(dir, 'services.d'),
    },
    events: {
      namespaces,
      descriptors: bindings
        .filter(({ kind }) => kind === 'topic')
        .map(({ path }) => path),
      dropInDir: join(dir, 'events.d'),
    },
  });
  const services = new ServiceDeclarer(
    'worker',
    config.services,
    () => {},
    60_000,
    join(dir, 'services.d'),
  );
  services.attach('primary', {
    connected: true,
    declareServices: async (sent) => (answers.services ?? acceptAll.services)(sent),
  });
  const events = new TopicDeclarer(
    'worker',
    config.events,
    60_000,
    join(dir, 'events.d'),
  );
  events.attach('primary', {
    connected: true,
    declareTopics: async (sent) => (answers.topics ?? acceptAll.topics)(sent),
  });
  await Promise.all([services.refresh(), events.refresh()]);
  services.stop();
  events.stop();
  const status = {
    services: { namespaces: ['owner.'], declarations: services.snapshot() },
    events: { publish: [], namespaces, declarations: events.snapshot() },
  };
  const owned = ownedDeclarations(config, join(dir, 'worker.json'), bindings, {
    namespaces,
    publish: [],
  });
  return { status, owned };
}

function verdict(observation: Awaited<ReturnType<typeof observed>>): string {
  try {
    checkDeclarationAcks(observation.status, request, observation.owned);
    return 'ok';
  } catch (error) {
    if (error instanceof EnrollmentError) return error.code;
    throw error;
  }
}

describe('after the write, only refusals of the owner request refuse it', () => {
  test('a conflict between two foreign drop-in files does not refuse an unrelated owner', async () => {
    const dir = workDir();
    declaration(join(dir, 'services.d', 'a.json'), 'owner.dup', 'a.sock');
    declaration(join(dir, 'services.d', 'b.json'), 'owner.dup', 'b.sock');
    const own = declaration(join(dir, 'own.json'), 'owner.mine', 'mine.sock');
    const observation = await observed(dir, [{ kind: 'service', path: own }]);
    // The agent did refuse b.json: the status shows a foreign local refusal.
    expect(
      observation.status.services.declarations.refused.map((entry) => entry.service),
    ).toEqual(['owner.dup']);
    expect(verdict(observation)).toBe('ok');
  });

  test('a broker refusing a foreign grant is not the owner refusal, while the count is complete', async () => {
    const dir = workDir();
    declaration(join(dir, 'services.d', 'foreign.json'), 'owner.foreign', 'foreign.sock');
    const own = declaration(join(dir, 'own.json'), 'owner.mine', 'mine.sock');
    const refusing = (service: string) => (sent: { grants: unknown[] }) => ({
      accepted: sent.grants.length - 1,
      refused: [{ service, caller: 'reader', detail: 'refused by this broker' }],
    });
    expect(
      verdict(
        await observed(dir, [{ kind: 'service', path: own }], {
          services: refusing('owner.foreign'),
        }),
      ),
    ).toBe('ok');
    expect(
      verdict(
        await observed(dir, [{ kind: 'service', path: own }], {
          services: refusing('owner.mine'),
        }),
      ),
    ).toBe('declaration-refused');
  });

  test("the agent refusing the owner's own file refuses the request", async () => {
    const dir = workDir();
    const own = declaration(join(dir, 'own.json'), 'elsewhere.mine', 'mine.sock');
    expect(verdict(await observed(dir, [{ kind: 'service', path: own }]))).toBe(
      'declaration-refused',
    );
  });

  test('a lane still showing its answer to the earlier set is refused', async () => {
    const dir = workDir();
    declaration(join(dir, 'services.d', 'foreign.json'), 'owner.foreign', 'foreign.sock');
    const own = declaration(join(dir, 'own.json'), 'owner.mine', 'mine.sock');
    const bindings: EnrollmentDescriptor[] = [{ kind: 'service', path: own }];
    // The agent reads the owner's file; the lane's answer is still the one to the set without it.
    const earlier = await observed(dir, []);
    const current = await observed(dir, bindings);
    const lanes = earlier.status.services.declarations.lanes;
    expect(lanes[0]?.accepted).toBe(1);
    const status = {
      ...current.status,
      services: {
        ...current.status.services,
        declarations: { ...current.status.services.declarations, lanes },
      },
    };
    expect(verdict({ status, owned: current.owned })).toBe('declaration-refused');
    expect(verdict(current)).toBe('ok');
  });

  test('an empty set is refused while a lane has not answered it, and accepted once it has', async () => {
    const dir = workDir();
    const own = declaration(join(dir, 'gone.json'), 'owner.gone', 'gone.sock');
    const detached = (answer: Answer<{ grants: unknown[] }, ServiceDeclareAck>) =>
      observed(dir, [], { services: answer }).then(({ status }) => ({
        status,
        owned: {
          paths: new Set([own]),
          topics: new Set<string>(),
          held: new Set<string>(),
        },
      }));
    expect(verdict(await detached(() => null))).toBe('declaration-refused');
    expect(verdict(await detached(acceptAll.services))).toBe('ok');
  });

  test('topics: a foreign duplicate, even of the owner topic, is not the owner refusal', async () => {
    const dir = workDir();
    topics(join(dir, 'events.d', 'a.json'), 'owner.events.dup');
    topics(join(dir, 'events.d', 'b.json'), 'owner.events.dup', 'owner.events.mine');
    const own = topics(join(dir, 'own.json'), 'owner.events.mine');
    const observation = await observed(dir, [{ kind: 'topic', path: own }]);
    expect(
      observation.status.events.declarations.refused.map((entry) => entry.topic).sort(),
    ).toEqual(['owner.events.dup', 'owner.events.mine']);
    expect(verdict(observation)).toBe('ok');
  });

  test('topics: a name of the owner the plan does not give it, or a broker refuses, refuses the request', async () => {
    const dir = workDir();
    topics(join(dir, 'events.d', 'foreign.json'), 'owner.events.foreign');
    const outside = topics(join(dir, 'outside.json'), 'elsewhere.events.mine');
    expect(verdict(await observed(dir, [{ kind: 'topic', path: outside }]))).toBe(
      'declaration-refused',
    );
    const own = topics(join(dir, 'own.json'), 'owner.events.mine');
    const refusing = (topic: string) => (sent: { topics: Record<string, unknown> }) => ({
      accepted: Object.keys(sent.topics).filter((name) => name !== topic),
      refused: [{ topic, detail: 'refused by this broker' }],
    });
    const bindings: EnrollmentDescriptor[] = [{ kind: 'topic', path: own }];
    expect(
      verdict(
        await observed(dir, bindings, { topics: refusing('owner.events.foreign') }),
      ),
    ).toBe('ok');
    expect(
      verdict(await observed(dir, bindings, { topics: refusing('owner.events.mine') })),
    ).toBe('declaration-refused');
  });
});

describe('the proof waits out a settling route and nothing else', () => {
  const dir = workDir();
  const descriptor = join(dir, 'probe.descriptor.json');
  writeFileSync(
    descriptor,
    JSON.stringify({
      service: 'example.probe',
      revision: '1',
      maxInflight: 4,
      operations: [
        {
          id: 'read',
          path: '/read',
          effect: 'read',
          limits,
          response: { kind: 'unary' },
        },
      ],
    }),
    { mode: 0o600 },
  );
  const payload = '{"ok":true}';
  const call = {
    to: 'observer',
    service: 'example.probe',
    revision: '1',
    operation: 'read',
    payload: '{}',
    timeoutMs: 1000,
  };
  const proven = {
    nodeId: 'worker',
    agentSocket: join(dir, 'agent.sock'),
    proof: { descriptor, call, responseSha256: sha256(payload) },
  };
  /** A client whose answers are these in turn, an error being thrown, counting the calls it was asked. */
  function scripted(answers: (Outcome | Error)[]) {
    const asked = { calls: 0 };
    const client: ProofClient = {
      invokeService: async () => {
        const answer = present(answers[Math.min(asked.calls++, answers.length - 1)]);
        if (answer instanceof Error) throw answer;
        return {
          v: LOCAL_API_VERSION,
          traceId: crypto.randomUUID(),
          outcome: answer,
        };
      },
      close: () => {},
    };
    return { asked, connect: () => client };
  }
  const response = (httpStatus: number, body: string): Outcome => ({
    status: 'response',
    delivery: 'received',
    httpStatus,
    payload: body,
  });
  const failure = (code: string, detail?: string): Outcome =>
    ServiceOutcomeSchema.parse({
      status: 'failure',
      code,
      delivery: 'not-dispatched',
      retryAfterMs: null,
      refusal: code === 'denied' ? 'policy' : 'none',
      transportCause: null,
      ...(detail === undefined ? {} : { detail }),
    });
  function throwing(error: unknown) {
    const asked = { calls: 0 };
    const client: ProofClient = {
      invokeService: async () => {
        asked.calls++;
        throw error;
      },
      close: () => {},
    };
    return { asked, connect: () => client };
  }
  async function proofFailure(connect: () => ProofClient, ceilingMs?: number) {
    try {
      await serviceProof(proven, connect, ceilingMs);
    } catch (error) {
      return failureOf(error, 'verification');
    }
    throw new Error('expected serviceProof to reject');
  }

  test('offline answers are waited out until the route answers', async () => {
    const { asked, connect } = scripted([
      failure('offline'),
      failure('offline'),
      failure('unavailable'),
      response(200, payload),
    ]);
    expect(await serviceProof(proven, connect)).toEqual({ httpStatus: 200 });
    expect(asked.calls).toBe(4);
  });

  test('the door of an agent that replaces itself is waited out, a door that refuses is final', async () => {
    const door = (code: 'unavailable' | 'transport' | 'permission') =>
      new WireClientError(code, 'Local Wire transport failed', 'unknown');
    const { asked, connect } = scripted([
      door('unavailable'),
      door('transport'),
      response(200, payload),
    ]);
    expect(await serviceProof(proven, connect)).toEqual({ httpStatus: 200 });
    expect(asked.calls).toBe(3);

    const refusing = scripted([door('permission'), response(200, payload)]);
    expect(await proofFailure(refusing.connect)).toMatchObject({
      code: 'proof-failed',
      systemCode: 'PROOF_CLIENT_PERMISSION',
    });
    expect(refusing.asked.calls).toBe(1);

    // A door that never comes back is still a failure with its own cause, once the ceiling is over.
    const gone = scripted([door('transport')]);
    expect(await proofFailure(gone.connect, 0)).toMatchObject({
      code: 'proof-failed',
      systemCode: 'PROOF_CLIENT_TRANSPORT',
    });
  });

  test('a policy refusal is final at its first answer and surfaces PROOF_DENIED without detail text', async () => {
    const { asked, connect } = scripted([
      failure('denied', 'secret-policy-detail'),
      response(200, payload),
    ]);
    const result = await proofFailure(connect);
    expect(result).toMatchObject({
      code: 'proof-failed',
      phase: 'verification',
      systemCode: 'PROOF_DENIED',
    });
    expect(JSON.stringify(result)).not.toContain('secret-policy-detail');
    expect(asked.calls).toBe(1);
  });

  test('non-2xx responses, digest mismatches, timeouts, and client/transport failures surface structured codes without leaking payload text', async () => {
    const http503 = scripted([response(503, '{"secret":"leak-http-body"}')]);
    const httpResult = await proofFailure(http503.connect);
    expect(httpResult).toMatchObject({
      code: 'proof-failed',
      phase: 'verification',
      systemCode: 'PROOF_HTTP_503',
    });
    expect(JSON.stringify(httpResult)).not.toContain('leak-http-body');
    expect(http503.asked.calls).toBe(1);

    const mismatch = scripted([response(200, '{"detail":"unexposed-digest-body"}')]);
    const mismatchResult = await proofFailure(mismatch.connect);
    expect(mismatchResult).toMatchObject({
      code: 'proof-failed',
      phase: 'verification',
      systemCode: 'PROOF_DIGEST_MISMATCH',
    });
    expect(JSON.stringify(mismatchResult)).not.toContain('unexposed-digest-body');
    expect(mismatch.asked.calls).toBe(1);

    const timeout = scripted([
      failure('timeout', 'secret-timeout-detail'),
      response(200, payload),
    ]);
    const timeoutResult = await proofFailure(timeout.connect);
    expect(timeoutResult).toMatchObject({
      code: 'proof-failed',
      phase: 'verification',
      systemCode: 'PROOF_TIMEOUT',
    });
    expect(JSON.stringify(timeoutResult)).not.toContain('secret-timeout-detail');
    expect(timeout.asked.calls).toBe(1);

    const offline = scripted([failure('offline', 'secret-offline-detail')]);
    const offlineResult = await proofFailure(offline.connect, 0);
    expect(offlineResult).toMatchObject({
      code: 'proof-failed',
      phase: 'verification',
      systemCode: 'PROOF_OFFLINE',
    });
    expect(JSON.stringify(offlineResult)).not.toContain('secret-offline-detail');

    const unavailable = scripted([failure('unavailable', 'secret-unavailable-detail')]);
    const unavailableResult = await proofFailure(unavailable.connect, 0);
    expect(unavailableResult).toMatchObject({
      code: 'proof-failed',
      phase: 'verification',
      systemCode: 'PROOF_UNAVAILABLE',
    });
    expect(JSON.stringify(unavailableResult)).not.toContain('secret-unavailable-detail');

    const clientTimeout = throwing(
      new WireClientError(
        'timeout',
        'Wire operation timeout: secret-client-detail',
        'unknown',
        {
          cancellationOrigin: 'caller-deadline',
        },
      ),
    );
    const clientTimeoutResult = await proofFailure(clientTimeout.connect);
    expect(clientTimeoutResult).toMatchObject({
      code: 'proof-failed',
      phase: 'verification',
      systemCode: 'PROOF_CLIENT_TIMEOUT',
    });
    expect(JSON.stringify(clientTimeoutResult)).not.toContain('secret-client-detail');
    expect(clientTimeout.asked.calls).toBe(1);

    const osRefused = Object.assign(
      new Error('connect ECONNREFUSED /private/agent.sock'),
      {
        code: 'ECONNREFUSED',
      },
    );
    const rawTransport = throwing(osRefused);
    const rawTransportResult = await proofFailure(rawTransport.connect);
    expect(rawTransportResult).toMatchObject({
      code: 'proof-failed',
      phase: 'verification',
      systemCode: 'ECONNREFUSED',
    });
    expect(JSON.stringify(rawTransportResult)).not.toContain('/private/agent.sock');

    const wrappedTransport = throwing(
      new WireClientError('unavailable', 'Local Wire agent is unavailable', 'not-sent', {
        cause: osRefused,
      }),
    );
    const wrappedTransportResult = await proofFailure(wrappedTransport.connect, 0);
    expect(wrappedTransportResult).toMatchObject({
      code: 'proof-failed',
      phase: 'verification',
      systemCode: 'ECONNREFUSED',
    });
    expect(JSON.stringify(wrappedTransportResult)).not.toContain('/private/agent.sock');

    // Negative control: a plain non-client error without an OS code keeps systemCode null and leaks nothing.
    const plain = throwing(new Error('secret-plain-failure'));
    const plainResult = await proofFailure(plain.connect);
    expect(plainResult).toMatchObject({
      code: 'proof-failed',
      phase: 'verification',
      systemCode: null,
    });
    expect(JSON.stringify(plainResult)).not.toContain('secret-plain-failure');
  });
});
