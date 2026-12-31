import { describe, expect, test } from 'bun:test';
import {
  chmodSync,
  existsSync,
  mkdirSync,
  mkdtempSync,
  rmSync,
  writeFileSync,
} from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { bindUnixSocket } from 'stitchkit/files';
import {
  classifyWireFailure,
  createServiceFetch,
  createWireClient,
  writeServiceDeclarationFile,
} from '../packages/client/src/index.ts';
import { createServiceIngress } from '../packages/client/src/server.ts';
import type { ServiceDescriptor } from '../packages/contracts/src/service/policy-schema.ts';
import { DOOR } from '../packages/local-client/src/door-paths.ts';
import { startBroker } from '../packages/runtime/src/broker/runtime.ts';
import { NodeConfigSchema } from '../packages/runtime/src/config/node.ts';
import { startAgent } from '../packages/runtime/src/node/agent-application.ts';
import { brokerConfig, freePort, until, waitConnected } from './support.ts';

describe('classifyWireFailure through a live broker, agents and owner service', () => {
  test('classifies service outcomes, owner HTTP 429/503/403/200, call(), stream(), events and client errors end-to-end', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'wire-classify-broker-'));
    chmodSync(dir, 0o700);
    const port = freePort();
    const callerToken = 'c'.repeat(40);
    const workerToken = 'w'.repeat(40);
    const offlineToken = 'o'.repeat(40);
    const url = `http://127.0.0.1:${port}`;

    const ownerSocket = join(dir, 'owner.sock');
    const deadOwnerSocket = join(dir, 'dead-owner.sock');
    const slowMarkerPath = join(dir, 'slow-started.flag');
    const descriptorPath = join(dir, 'descriptor.json');
    const deadDescriptorPath = join(dir, 'dead-descriptor.json');
    const limits = { requestBytes: 4096, responseBytes: 4096, timeoutMs: 5_000 };

    const descriptor: ServiceDescriptor = {
      service: 'demo.classify',
      revision: '1',
      maxInflight: 1,
      operations: [
        { id: 'ok', path: '/ok', effect: 'read', limits, response: { kind: 'unary' } },
        {
          id: 'http-429',
          path: '/429',
          effect: 'read',
          limits,
          response: { kind: 'unary' },
        },
        {
          id: 'http-503',
          path: '/503',
          effect: 'read',
          limits,
          response: { kind: 'unary' },
        },
        {
          id: 'http-403',
          path: '/403',
          effect: 'read',
          limits,
          response: { kind: 'unary' },
        },
        {
          id: 'bad-json',
          path: '/bad-json',
          effect: 'read',
          limits,
          response: { kind: 'unary' },
        },
        {
          id: 'stall',
          path: '/stall',
          effect: 'read',
          limits,
          response: { kind: 'unary' },
        },
        {
          id: 'short-stall',
          path: '/short-stall',
          effect: 'read',
          limits: { ...limits, timeoutMs: 200 },
          response: { kind: 'unary' },
        },
        {
          id: 'feed',
          path: '/feed',
          effect: 'read',
          limits,
          response: { kind: 'stream', lifetimeMs: 15_000 },
        },
      ],
    };
    const deadDescriptor: ServiceDescriptor = {
      service: 'demo.dead',
      revision: '1',
      maxInflight: 2,
      operations: [
        {
          id: 'ping',
          path: '/ping',
          effect: 'read',
          limits,
          response: { kind: 'unary' },
        },
      ],
    };
    writeFileSync(descriptorPath, `${JSON.stringify(descriptor, null, 2)}\n`, {
      mode: 0o600,
    });
    writeFileSync(deadDescriptorPath, `${JSON.stringify(deadDescriptor, null, 2)}\n`, {
      mode: 0o600,
    });

    let releaseStall: (() => void) | undefined;
    let markStall: (() => void) | undefined;
    const stallEntered = new Promise<void>((resolve) => {
      let resolved = false;
      markStall = () => {
        if (!resolved) {
          resolved = true;
          resolve();
        }
      };
    });

    const ingress = createServiceIngress({
      descriptor,
      handler: async (req) => {
        const path = new URL(req.url).pathname;
        if (path === '/ok') return Response.json({ ok: true }, { status: 200 });
        if (path === '/429') return Response.json({ error: 'busy' }, { status: 429 });
        if (path === '/503') return Response.json({ error: 'down' }, { status: 503 });
        if (path === '/403')
          return Response.json({ error: 'forbidden' }, { status: 403 });
        if (path === '/bad-json') {
          return new Response('not-json', {
            status: 200,
            headers: { 'content-type': 'application/json' },
          });
        }
        if (path === '/stall' || path === '/short-stall') {
          markStall?.();
          await new Promise<void>((resolve) => {
            releaseStall = resolve;
            req.signal.addEventListener('abort', () => resolve(), { once: true });
          });
          return Response.json({ released: true });
        }
        if (path === '/feed') {
          return new Response('{"n":1}\n', {
            status: 200,
            headers: { 'content-type': 'application/x-ndjson' },
          });
        }
        return Response.json({ error: 'not found' }, { status: 404 });
      },
    });

    const ownerServer = await bindUnixSocket({ path: ownerSocket, mode: 0o600 }, (unix) =>
      Bun.serve({ unix, fetch: ingress }),
    );
    const deadServer = await bindUnixSocket(
      { path: deadOwnerSocket, mode: 0o600 },
      (unix) => Bun.serve({ unix, fetch: () => new Response('ok') }),
    );
    deadServer.stop(true);

    const serviceGrants = [
      {
        caller: 'caller',
        target: 'worker',
        service: 'demo.classify',
        scope: { kind: 'service-read' as const },
      },
      {
        caller: 'caller',
        target: 'worker',
        service: 'demo.dead',
        scope: { kind: 'service-read' as const },
      },
      {
        caller: 'caller',
        target: 'offline-node',
        service: 'demo.classify',
        scope: { kind: 'service-read' as const },
      },
    ];

    const broker = await startBroker(
      brokerConfig(
        { caller: callerToken, worker: workerToken, 'offline-node': offlineToken },
        {
          port,
          capabilities: {
            caller: [{ operation: 'publish', targets: ['caller'] }],
          },
          serviceGrants,
          commandGrants: [
            { caller: 'caller', targets: ['worker', 'offline-node'], command: 'ok-cmd' },
            { caller: 'caller', targets: ['worker'], command: 'exit-two' },
            { caller: 'caller', targets: ['worker'], command: 'missing-bin' },
            { caller: 'caller', targets: ['worker'], command: 'slow-cmd' },
          ],
          topics: {
            'demo.events': {
              producer: 'caller',
              subscribers: ['worker'],
              delivery: 'ordered',
            },
          },
        },
      ),
    );

    const callerSocket = join(dir, 'caller.sock');
    const workerSocket = join(dir, 'worker.sock');
    const callerAgent = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'caller',
        serves: false,
        agentSocket: callerSocket,
        brokers: [{ id: 'primary', url, token: callerToken }],
        events: { publish: ['demo.events'] },
      }),
    );
    const workerAgent = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'worker',
        serves: true,
        agentSocket: workerSocket,
        brokers: [{ id: 'primary', url, token: workerToken }],
        allow: {
          'ok-cmd': {
            bin: process.execPath,
            argv: ['-e', 'console.log("ok")'],
            timeoutMs: 5_000,
          },
          'exit-two': {
            bin: process.execPath,
            argv: ['-e', 'process.exit(2)'],
            timeoutMs: 5_000,
          },
          'missing-bin': {
            bin: join(dir, 'does-not-exist-binary'),
            argv: [],
            timeoutMs: 5_000,
          },
          'slow-cmd': {
            bin: process.execPath,
            argv: [
              '-e',
              `require("node:fs").writeFileSync(${JSON.stringify(slowMarkerPath)}, "1"); setTimeout(() => console.log("done"), 15000)`,
            ],
            timeoutMs: 15_000,
            concurrency: 1,
          },
        },
        services: {
          grants: serviceGrants,
          bindings: [
            {
              service: 'demo.classify',
              descriptorPath,
              socketPath: ownerSocket,
              endpointPath: '/invoke',
              maxInflight: 1,
              limits,
            },
            {
              service: 'demo.dead',
              descriptorPath: deadDescriptorPath,
              socketPath: deadOwnerSocket,
              endpointPath: '/invoke',
              maxInflight: 2,
              limits,
            },
          ],
        },
      }),
    );

    const client = createWireClient({ socketPath: callerSocket });
    const serviceFetch = createServiceFetch(client, {
      to: 'worker',
      baseUrl: 'https://demo.classify.local',
      descriptor,
    });

    try {
      await waitConnected(callerAgent, workerAgent);

      // 1. Service owner HTTP responses: 200 -> undefined, 429 & 503 -> received (never safe), 403 -> policy permanent.
      const okRes = await client.invokeService({
        to: 'worker',
        service: 'demo.classify',
        revision: '1',
        operation: 'ok',
        payload: '{}',
        timeoutMs: 5_000,
      });
      expect(classifyWireFailure(okRes)).toBeUndefined();

      const res429 = await client.invokeService({
        to: 'worker',
        service: 'demo.classify',
        revision: '1',
        operation: 'http-429',
        payload: '{}',
        timeoutMs: 5_000,
      });
      expect(classifyWireFailure(res429)).toEqual({
        source: 'service',
        code: 'http-429',
        delivery: 'received',
        permanence: 'transient',
        retry: 'idempotent-only',
        backpressure: true,
        side: 'target',
        retryAfterMs: null,
      });

      const res503 = await client.invokeService({
        to: 'worker',
        service: 'demo.classify',
        revision: '1',
        operation: 'http-503',
        payload: '{}',
        timeoutMs: 5_000,
      });
      expect(classifyWireFailure(res503)).toEqual({
        source: 'service',
        code: 'http-503',
        delivery: 'received',
        permanence: 'transient',
        retry: 'idempotent-only',
        backpressure: false,
        side: 'target',
        retryAfterMs: null,
      });

      const res403 = await client.invokeService({
        to: 'worker',
        service: 'demo.classify',
        revision: '1',
        operation: 'http-403',
        payload: '{}',
        timeoutMs: 5_000,
      });
      expect(classifyWireFailure(res403)).toEqual({
        source: 'service',
        code: 'http-403',
        delivery: 'received',
        permanence: 'permanent',
        retry: 'do-not-retry',
        backpressure: false,
        side: 'policy',
        retryAfterMs: null,
      });

      // 2. Service failure codes through real broker.
      // denied
      const denied = await client.invokeService({
        to: 'worker',
        service: 'demo.ungranted',
        revision: '1',
        operation: 'ok',
        payload: '{}',
        timeoutMs: 5_000,
      });
      expect(classifyWireFailure(denied)).toEqual({
        source: 'service',
        code: 'denied',
        delivery: 'not-dispatched',
        permanence: 'permanent',
        retry: 'do-not-retry',
        backpressure: false,
        side: 'policy',
        retryAfterMs: null,
      });

      // unsupported (wrong revision)
      const unsupported = await client.invokeService({
        to: 'worker',
        service: 'demo.classify',
        revision: '999',
        operation: 'ok',
        payload: '{}',
        timeoutMs: 5_000,
      });
      expect(classifyWireFailure(unsupported)).toEqual({
        source: 'service',
        code: 'unsupported',
        delivery: 'not-dispatched',
        permanence: 'permanent',
        retry: 'do-not-retry',
        backpressure: false,
        side: 'target',
        retryAfterMs: null,
      });

      // offline
      const offline = await client.invokeService({
        to: 'offline-node',
        service: 'demo.classify',
        revision: '1',
        operation: 'ok',
        payload: '{}',
        timeoutMs: 5_000,
      });
      expect(classifyWireFailure(offline)).toEqual({
        source: 'service',
        code: 'offline',
        delivery: 'not-dispatched',
        permanence: 'transient',
        retry: 'safe',
        backpressure: false,
        side: 'target',
        retryAfterMs: null,
      });

      // invalid-response (owner sends non-JSON)
      const badJson = await client.invokeService({
        to: 'worker',
        service: 'demo.classify',
        revision: '1',
        operation: 'bad-json',
        payload: '{}',
        timeoutMs: 5_000,
      });
      expect(classifyWireFailure(badJson)).toEqual({
        source: 'service',
        code: 'invalid-response',
        delivery: 'unknown',
        permanence: 'permanent',
        retry: 'do-not-retry',
        backpressure: false,
        side: 'target',
        retryAfterMs: null,
      });

      // invalid-request via createServiceFetch -> thrown WireServiceError
      const invalidReqErr = await serviceFetch('https://demo.classify.local/ok', {
        method: 'POST',
        body: 'not-json',
      }).catch((e: unknown) => e);
      expect(classifyWireFailure(invalidReqErr)).toEqual({
        source: 'service',
        code: 'invalid-request',
        delivery: 'not-dispatched',
        permanence: 'permanent',
        retry: 'do-not-retry',
        backpressure: false,
        side: 'caller',
        retryAfterMs: null,
      });

      // unavailable (dead owner socket)
      const unavailable = await client.invokeService({
        to: 'worker',
        service: 'demo.dead',
        revision: '1',
        operation: 'ping',
        payload: '{}',
        timeoutMs: 5_000,
      });
      expect(classifyWireFailure(unavailable)).toMatchObject({
        source: 'service',
        code: 'unavailable',
        permanence: 'transient',
        backpressure: false,
      });

      // capacity (saturate maxInflight=1 with stall, then send second call) + cancelled on abort
      const abortStall = new AbortController();
      const firstStall = client.invokeService(
        {
          to: 'worker',
          service: 'demo.classify',
          revision: '1',
          operation: 'stall',
          payload: '{}',
          timeoutMs: 5_000,
        },
        { signal: abortStall.signal },
      );
      await stallEntered;

      const capRes = await client.invokeService({
        to: 'worker',
        service: 'demo.classify',
        revision: '1',
        operation: 'ok',
        payload: '{}',
        timeoutMs: 5_000,
      });
      expect(classifyWireFailure(capRes)).toEqual({
        source: 'service',
        code: 'capacity',
        delivery: 'not-dispatched',
        permanence: 'transient',
        retry: 'safe',
        backpressure: true,
        side: 'target',
        retryAfterMs: null,
      });

      abortStall.abort();
      const abortedOutcome = await firstStall.catch((e: unknown) => e);
      const abortedVerdict = classifyWireFailure(abortedOutcome);
      expect(abortedVerdict?.permanence).toBe('cancelled');
      expect(abortedVerdict?.retry).toBe('do-not-retry');
      releaseStall?.();

      // invalid-request from target admission (request timeoutMs exceeds operation limit)
      const overLimit = await client.invokeService({
        to: 'worker',
        service: 'demo.classify',
        revision: '1',
        operation: 'short-stall',
        payload: '{}',
        timeoutMs: 5_000,
      });
      expect(classifyWireFailure(overLimit)).toEqual({
        source: 'service',
        code: 'invalid-request',
        delivery: 'not-dispatched',
        permanence: 'permanent',
        retry: 'do-not-retry',
        backpressure: false,
        side: 'caller',
        retryAfterMs: null,
      });

      // service timeout through real broker + caller door (caller waits 5 s so target 200 ms deadline settles first)
      const doorTimeoutRes = await fetch(`http://localhost${DOOR.invokeService}`, {
        unix: callerSocket,
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({
          to: 'worker',
          service: 'demo.classify',
          revision: '1',
          operation: 'short-stall',
          payload: '{}',
          timeoutMs: 200,
        }),
        signal: AbortSignal.timeout(5_000),
      });
      const doorTimeoutJson = await doorTimeoutRes.json();
      expect(classifyWireFailure(doorTimeoutJson)).toEqual({
        source: 'service',
        code: 'timeout',
        delivery: 'unknown',
        permanence: 'transient',
        retry: 'idempotent-only',
        backpressure: false,
        side: 'target',
        retryAfterMs: null,
      });
      releaseStall?.();

      // client timeout (caller's local door timeout expires before target finishes)
      const clientTimedOut = await client
        .invokeService({
          to: 'worker',
          service: 'demo.classify',
          revision: '1',
          operation: 'stall',
          payload: '{}',
          timeoutMs: 150,
        })
        .catch((e: unknown) => e);
      const clientTimeoutVerdict = classifyWireFailure(clientTimedOut);
      expect(clientTimeoutVerdict).toMatchObject({
        code: 'timeout',
        delivery: 'unknown',
        permanence: 'transient',
        retry: 'idempotent-only',
        backpressure: false,
      });
      releaseStall?.();

      // 3. Command call() through real broker.
      expect(
        classifyWireFailure(
          await client.call({ to: 'worker', argv: ['ok-cmd'], timeoutMs: 5_000 }),
        ),
      ).toBeUndefined();
      expect(
        classifyWireFailure(
          await client.call({ to: 'worker', argv: ['exit-two'], timeoutMs: 5_000 }),
        ),
      ).toBeUndefined();
      // denied (request): requested timeout exceeds command profile ceiling
      expect(
        classifyWireFailure(
          await client.call({ to: 'worker', argv: ['ok-cmd'], timeoutMs: 20_000 }),
        ),
      ).toEqual({
        source: 'call',
        code: 'denied',
        delivery: 'not-dispatched',
        permanence: 'permanent',
        retry: 'do-not-retry',
        backpressure: false,
        side: 'caller',
        retryAfterMs: null,
      });
      expect(
        classifyWireFailure(
          await client.call({ to: 'offline-node', argv: ['ok-cmd'], timeoutMs: 5_000 }),
        ),
      ).toEqual({
        source: 'call',
        code: 'offline',
        delivery: 'not-dispatched',
        permanence: 'transient',
        retry: 'safe',
        backpressure: false,
        side: 'target',
        retryAfterMs: null,
      });
      expect(
        classifyWireFailure(
          await client.call({ to: 'worker', argv: ['unallowed'], timeoutMs: 5_000 }),
        ),
      ).toEqual({
        source: 'call',
        code: 'denied',
        delivery: 'not-dispatched',
        permanence: 'permanent',
        retry: 'do-not-retry',
        backpressure: false,
        side: 'policy',
        retryAfterMs: null,
      });
      expect(
        classifyWireFailure(
          await client.call({ to: 'worker', argv: ['missing-bin'], timeoutMs: 5_000 }),
        ),
      ).toEqual({
        source: 'call',
        code: 'exec',
        delivery: 'received',
        permanence: 'permanent',
        retry: 'do-not-retry',
        backpressure: false,
        side: 'target',
        retryAfterMs: null,
      });
      // client invalid-request (call timeoutMs below schema minimum 1000)
      let invalidCallErr: unknown;
      try {
        await client.call({ to: 'worker', argv: ['slow-cmd'], timeoutMs: 200 });
      } catch (error) {
        invalidCallErr = error;
      }
      expect(classifyWireFailure(invalidCallErr)).toEqual({
        source: 'client',
        code: 'invalid-request',
        delivery: 'not-dispatched',
        permanence: 'permanent',
        retry: 'do-not-retry',
        backpressure: false,
        side: 'caller',
        retryAfterMs: null,
      });

      // call timeout (1000 ms on a 15 s command) + concurrent call denied (capacity) on concurrency=1
      const slowCall = client.call({
        to: 'worker',
        argv: ['slow-cmd'],
        timeoutMs: 1_000,
      });
      await until(() => existsSync(slowMarkerPath));
      const callCap = await client.call({
        to: 'worker',
        argv: ['slow-cmd'],
        timeoutMs: 2_000,
      });
      expect(classifyWireFailure(callCap)).toEqual({
        source: 'call',
        code: 'denied',
        delivery: 'not-dispatched',
        permanence: 'transient',
        retry: 'safe',
        backpressure: true,
        side: 'target',
        retryAfterMs: null,
      });
      expect(classifyWireFailure(await slowCall)).toEqual({
        source: 'call',
        code: 'timeout',
        delivery: 'unknown',
        permanence: 'transient',
        retry: 'idempotent-only',
        backpressure: false,
        side: 'target',
        retryAfterMs: null,
      });

      // 4. Stream and event publish/subscribe through real broker.
      const streamItems = [];
      for await (const item of client.stream({
        to: 'worker',
        source: {
          kind: 'service',
          service: 'demo.classify',
          revision: '1',
          operation: 'feed',
          payload: '{}',
        },
        timeoutMs: 5_000,
      })) {
        streamItems.push(item);
      }
      for (const item of streamItems) {
        expect(classifyWireFailure(item)).toBeUndefined();
      }

      const deniedStreamItems = [];
      for await (const item of client.stream({
        to: 'worker',
        source: {
          kind: 'service',
          service: 'demo.ungranted',
          revision: '1',
          operation: 'feed',
          payload: '{}',
        },
        timeoutMs: 5_000,
      })) {
        deniedStreamItems.push(item);
      }
      expect(classifyWireFailure(deniedStreamItems[0])).toEqual({
        source: 'stream',
        code: 'denied',
        delivery: 'not-dispatched',
        permanence: 'permanent',
        retry: 'do-not-retry',
        backpressure: false,
        side: 'policy',
        retryAfterMs: null,
      });

      const bootId = crypto.randomUUID();
      const pubOk = await client.publish({
        topic: 'demo.events',
        bootId,
        seq: 1,
        data: Buffer.from('{"hello":1}').toString('base64'),
      });
      expect(classifyWireFailure(pubOk)).toBeUndefined();

      const pubDenied = await client.publish({
        topic: 'demo.ungranted',
        bootId,
        seq: 1,
        data: Buffer.from('{"hello":1}').toString('base64'),
      });
      expect(classifyWireFailure(pubDenied)).toEqual({
        source: 'event',
        code: 'denied',
        delivery: 'not-dispatched',
        permanence: 'permanent',
        retry: 'do-not-retry',
        backpressure: false,
        side: 'policy',
        retryAfterMs: null,
      });

      const subItems = [];
      for await (const item of client.subscribe({ topic: 'demo.events' })) {
        subItems.push(item);
        break;
      }
      expect(classifyWireFailure(subItems[0])).toEqual({
        source: 'event',
        code: 'denied',
        delivery: 'not-dispatched',
        permanence: 'permanent',
        retry: 'do-not-retry',
        backpressure: false,
        side: 'policy',
        retryAfterMs: null,
      });

      // 5. Real WireClientError paths: missing socket (unavailable -> safe) & closed client (permanent).
      const missingClient = createWireClient({ socketPath: join(dir, 'no-agent.sock') });
      const missingErr = await missingClient.status().catch((e: unknown) => e);
      expect(classifyWireFailure(missingErr)).toEqual({
        source: 'client',
        code: 'unavailable',
        delivery: 'not-dispatched',
        permanence: 'transient',
        retry: 'safe',
        backpressure: false,
        side: 'local-agent',
        retryAfterMs: null,
      });
      missingClient.close();

      const closedClient = createWireClient({ socketPath: callerSocket });
      closedClient.close();
      const closedErr = await closedClient.status().catch((e: unknown) => e);
      expect(classifyWireFailure(closedErr)).toEqual({
        source: 'client',
        code: 'closed',
        delivery: 'not-dispatched',
        permanence: 'permanent',
        retry: 'do-not-retry',
        backpressure: false,
        side: 'caller',
        retryAfterMs: null,
      });
    } finally {
      releaseStall?.();
      client.close();
      await callerAgent.stop();
      await workerAgent.stop();
      await broker.stop();
      ownerServer.stop(true);
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test('stopping the live broker or target agent mid-call classifies as transient idempotent-only, not permanent caller cancel', async () => {
    for (const stopTarget of ['broker', 'worker'] as const) {
      const dir = mkdtempSync(join(tmpdir(), `wire-classify-stop-${stopTarget}-`));
      chmodSync(dir, 0o700);
      const port = freePort();
      const callerToken = 'c'.repeat(40);
      const workerToken = 'w'.repeat(40);
      const url = `http://127.0.0.1:${port}`;
      const ownerSocket = join(dir, 'owner.sock');
      const descriptorPath = join(dir, 'descriptor.json');
      const limits = { requestBytes: 4096, responseBytes: 4096, timeoutMs: 10_000 };
      const descriptor: ServiceDescriptor = {
        service: 'demo.shutdown',
        revision: '1',
        maxInflight: 2,
        operations: [
          {
            id: 'hold',
            path: '/hold',
            effect: 'read',
            limits,
            response: { kind: 'unary' },
          },
        ],
      };
      writeFileSync(descriptorPath, `${JSON.stringify(descriptor, null, 2)}\n`, {
        mode: 0o600,
      });

      let enteredResolve!: () => void;
      const ownerEntered = new Promise<void>((resolve) => {
        enteredResolve = resolve;
      });
      let releaseOwner: (() => void) | undefined;
      const ingress = createServiceIngress({
        descriptor,
        handler: async (req) => {
          enteredResolve();
          await new Promise<void>((resolve) => {
            releaseOwner = resolve;
            req.signal.addEventListener('abort', () => resolve(), { once: true });
          });
          return Response.json({ ok: true });
        },
      });
      const ownerServer = await bindUnixSocket(
        { path: ownerSocket, mode: 0o600 },
        (unix) => Bun.serve({ unix, fetch: ingress }),
      );
      const serviceGrants = [
        {
          caller: 'caller',
          target: 'worker',
          service: 'demo.shutdown',
          scope: { kind: 'service-read' as const },
        },
      ];
      const broker = await startBroker(
        brokerConfig(
          { caller: callerToken, worker: workerToken },
          { port, serviceGrants },
        ),
      );
      const callerSocket = join(dir, 'caller.sock');
      const callerAgent = await startAgent(
        NodeConfigSchema.parse({
          nodeId: 'caller',
          serves: false,
          agentSocket: callerSocket,
          brokers: [{ id: 'primary', url, token: callerToken }],
        }),
      );
      const workerAgent = await startAgent(
        NodeConfigSchema.parse({
          nodeId: 'worker',
          serves: true,
          agentSocket: join(dir, 'worker.sock'),
          brokers: [{ id: 'primary', url, token: workerToken }],
          services: {
            grants: serviceGrants,
            bindings: [
              {
                service: 'demo.shutdown',
                descriptorPath,
                socketPath: ownerSocket,
                endpointPath: '/invoke',
                maxInflight: 2,
                limits,
              },
            ],
          },
        }),
      );
      const client = createWireClient({ socketPath: callerSocket });
      let brokerStopped = false;
      let workerStopped = false;
      try {
        await waitConnected(callerAgent, workerAgent);
        const pending = client
          .invokeService({
            to: 'worker',
            service: 'demo.shutdown',
            revision: '1',
            operation: 'hold',
            payload: '{}',
            timeoutMs: 10_000,
          })
          .catch((error: unknown) => error);

        await ownerEntered;
        if (stopTarget === 'broker') {
          brokerStopped = true;
          await broker.stop();
        } else {
          workerStopped = true;
          await workerAgent.stop();
        }

        const settled = await pending;
        const verdict = classifyWireFailure(settled);
        expect(verdict).toBeDefined();
        expect(verdict?.delivery).toBe('unknown');
        expect(verdict?.permanence).toBe('transient');
        expect(verdict?.retry).toBe('idempotent-only');
        expect(verdict?.side).not.toBe('caller');
      } finally {
        releaseOwner?.();
        client.close();
        await callerAgent.stop();
        if (!workerStopped) await workerAgent.stop();
        if (!brokerStopped) await broker.stop();
        ownerServer.stop(true);
        rmSync(dir, { recursive: true, force: true });
      }
    }
  });

  test('revoking a grant on an open stream yields delivery="unknown", while refusal at open yields delivery="not-dispatched"', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'wire-classify-stream-rev-'));
    chmodSync(dir, 0o700);
    const dropInDir = join(dir, 'services.d');
    mkdirSync(dropInDir, { mode: 0o700 });
    const port = freePort();
    const callerToken = 'c'.repeat(40);
    const workerToken = 'w'.repeat(40);
    const url = `http://127.0.0.1:${port}`;
    const ownerSocket = join(dir, 'owner.sock');
    const descriptorPath = join(dir, 'descriptor.json');
    const limits = { requestBytes: 4096, responseBytes: 4096, timeoutMs: 25_000 };
    const descriptor: ServiceDescriptor = {
      service: 'demo.revokable',
      revision: '1',
      maxInflight: 4,
      operations: [
        {
          id: 'quiet',
          path: '/quiet',
          effect: 'read',
          limits,
          response: { kind: 'stream', lifetimeMs: 25_000 },
        },
        {
          id: 'chunked',
          path: '/chunked',
          effect: 'read',
          limits,
          response: { kind: 'stream', lifetimeMs: 25_000 },
        },
      ],
    };
    writeFileSync(descriptorPath, `${JSON.stringify(descriptor, null, 2)}\n`, {
      mode: 0o600,
    });

    let quietOpenedResolve!: () => void;
    const quietOpened = new Promise<void>((resolve) => {
      quietOpenedResolve = resolve;
    });
    const releases: Array<() => void> = [];

    const ingress = createServiceIngress({
      descriptor,
      handler: async (req) => {
        const path = new URL(req.url).pathname;
        if (path === '/quiet') {
          quietOpenedResolve();
          return new Response(
            new ReadableStream<Uint8Array>({
              start(controller) {
                const close = () => {
                  try {
                    controller.close();
                  } catch {
                    // Already closed.
                  }
                };
                releases.push(close);
                req.signal.addEventListener('abort', close, { once: true });
              },
            }),
            { status: 200, headers: { 'content-type': 'application/x-ndjson' } },
          );
        }
        return new Response(
          new ReadableStream<Uint8Array>({
            start(controller) {
              controller.enqueue(new TextEncoder().encode('{"n":1}\n'));
              const close = () => {
                try {
                  controller.close();
                } catch {
                  // Already closed.
                }
              };
              releases.push(close);
              req.signal.addEventListener('abort', close, { once: true });
            },
          }),
          { status: 200, headers: { 'content-type': 'application/x-ndjson' } },
        );
      },
    });
    const ownerServer = await bindUnixSocket({ path: ownerSocket, mode: 0o600 }, (unix) =>
      Bun.serve({ unix, fetch: ingress }),
    );

    const binding = {
      service: 'demo.revokable',
      descriptorPath,
      socketPath: ownerSocket,
      endpointPath: '/invoke',
      maxInflight: 4,
      limits,
    };
    writeServiceDeclarationFile(
      'revokable',
      {
        binding,
        callers: [{ caller: 'caller', scope: { kind: 'service-read' } }],
      },
      { dropInDir },
    );

    const broker = await startBroker(
      brokerConfig(
        { caller: callerToken, worker: workerToken },
        {
          port,
          serviceNamespaces: { worker: ['demo.'] },
        },
      ),
    );
    const callerSocket = join(dir, 'caller.sock');
    const callerAgent = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'caller',
        serves: false,
        agentSocket: callerSocket,
        brokers: [{ id: 'primary', url, token: callerToken }],
      }),
    );
    const workerAgent = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'worker',
        serves: true,
        agentSocket: join(dir, 'worker.sock'),
        brokers: [{ id: 'primary', url, token: workerToken }],
        services: {
          namespaces: ['demo.'],
          dropInDir,
          bindings: [],
          grants: [],
        },
      }),
    );
    const client = createWireClient({ socketPath: callerSocket });
    try {
      await waitConnected(callerAgent, workerAgent);
      await until(async () => {
        const st = await client.status();
        return st.nodes.some((n) => n.nodeId === 'worker' && n.online && n.serves);
      });

      // Inverse control: refusal at open for an ungranted service -> delivery: 'not-dispatched'.
      const ungrantedItems = [];
      for await (const item of client.stream({
        to: 'worker',
        source: {
          kind: 'service',
          service: 'demo.ungranted',
          revision: '1',
          operation: 'quiet',
          payload: '{}',
        },
        timeoutMs: 5_000,
      })) {
        ungrantedItems.push(item);
      }
      expect(classifyWireFailure(ungrantedItems[0])).toEqual({
        source: 'stream',
        code: 'denied',
        delivery: 'not-dispatched',
        permanence: 'permanent',
        retry: 'do-not-retry',
        backpressure: false,
        side: 'policy',
        retryAfterMs: null,
      });

      // Wait until worker's drop-in declaration is active on the broker.
      let chunkedFeed: ReturnType<typeof client.stream> | undefined;
      let firstChunk:
        | Awaited<ReturnType<ReturnType<typeof client.stream>['next']>>
        | undefined;
      let lastFirst: unknown;
      const declDeadline = Date.now() + 2_000;
      while (Date.now() < declDeadline) {
        const candidate = client.stream({
          to: 'worker',
          source: {
            kind: 'service',
            service: 'demo.revokable',
            revision: '1',
            operation: 'chunked',
            payload: '{}',
          },
          timeoutMs: 25_000,
        });
        const first = await candidate.next();
        lastFirst = first;
        if (!first.done && first.value.kind === 'chunk') {
          chunkedFeed = candidate;
          firstChunk = first;
          break;
        }
        candidate.close();
        await Bun.sleep(50);
      }
      if (firstChunk === undefined) {
        throw new Error(`chunked stream never opened: ${JSON.stringify(lastFirst)}`);
      }
      expect(firstChunk.done).toBe(false);

      // Open a second quiet stream (0 chunks emitted) in parallel.
      const quietFeed = client.stream({
        to: 'worker',
        source: {
          kind: 'service',
          service: 'demo.revokable',
          revision: '1',
          operation: 'quiet',
          payload: '{}',
        },
        timeoutMs: 25_000,
      });
      const quietTerminalPromise = quietFeed.next();
      await quietOpened;

      // Revoke the service grant while both streams are open.
      writeServiceDeclarationFile('revokable', { binding, callers: [] }, { dropInDir });

      const [quietTerminal, chunkedTerminal] = await Promise.all([
        quietTerminalPromise,
        chunkedFeed?.next(),
      ]);

      // Both open streams (quiet with 0 chunks AND chunked after chunk 0) MUST classify as delivery='unknown'.
      expect(quietTerminal.done).toBe(false);
      expect(
        classifyWireFailure(quietTerminal.done ? undefined : quietTerminal.value),
      ).toEqual({
        source: 'stream',
        code: 'denied',
        delivery: 'unknown',
        permanence: 'permanent',
        retry: 'do-not-retry',
        backpressure: false,
        side: 'policy',
        retryAfterMs: null,
      });

      expect(chunkedTerminal?.done).toBe(false);
      expect(
        classifyWireFailure(
          chunkedTerminal === undefined || chunkedTerminal.done
            ? undefined
            : chunkedTerminal.value,
        ),
      ).toEqual({
        source: 'stream',
        code: 'denied',
        delivery: 'unknown',
        permanence: 'permanent',
        retry: 'do-not-retry',
        backpressure: false,
        side: 'policy',
        retryAfterMs: null,
      });

      // Second inverse control: opening the same service AFTER revocation fails at open -> delivery: 'not-dispatched'.
      const afterRevokeItems = [];
      for await (const item of client.stream({
        to: 'worker',
        source: {
          kind: 'service',
          service: 'demo.revokable',
          revision: '1',
          operation: 'quiet',
          payload: '{}',
        },
        timeoutMs: 5_000,
      })) {
        afterRevokeItems.push(item);
      }
      expect(classifyWireFailure(afterRevokeItems[0])).toEqual({
        source: 'stream',
        code: 'denied',
        delivery: 'not-dispatched',
        permanence: 'permanent',
        retry: 'do-not-retry',
        backpressure: false,
        side: 'policy',
        retryAfterMs: null,
      });
    } finally {
      for (const release of releases) release();
      client.close();
      await callerAgent.stop();
      await workerAgent.stop();
      await broker.stop();
      ownerServer.stop(true);
      rmSync(dir, { recursive: true, force: true });
    }
  });
});
