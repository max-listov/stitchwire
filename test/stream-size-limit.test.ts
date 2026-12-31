import { describe, expect, test } from 'bun:test';
import { createHash } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { bindUnixSocket } from 'stitchkit/files';
import {
  createFileTransferClient,
  createWireClient,
  WireFileTransferError,
} from '../packages/client/src/index.ts';
import {
  createFileStreamResponse,
  createServiceIngress,
} from '../packages/client/src/server.ts';
import {
  encodeFileDataFrame,
  encodeFileHeaderFrame,
  encodeFileTrailerFrame,
} from '../packages/contracts/src/service/file-transfer.ts';
import type { ServiceDescriptor } from '../packages/contracts/src/service/policy-schema.ts';
import { canUpdateBrokerInPlace } from '../packages/runtime/src/broker/config-update.ts';
import { startBroker } from '../packages/runtime/src/broker/runtime.ts';
import { NodeConfigSchema } from '../packages/runtime/src/config/node.ts';
import { startAgent } from '../packages/runtime/src/node/agent-application.ts';
import { brokerConfig, brokerLane, freePort, until } from './support.ts';

const STREAM_LIMITS = {
  requestBytes: 16_384,
  responseBytes: 10 * 1024 * 1024,
  timeoutMs: 5_000,
};

function makeDescriptor(): ServiceDescriptor {
  return {
    service: 'example.files',
    revision: 'r1',
    maxInflight: 8,
    operations: [
      {
        id: 'download-modern',
        path: '/download-modern',
        effect: 'read',
        limits: STREAM_LIMITS,
        response: { kind: 'stream', lifetimeMs: 30_000, idleTimeoutMs: 5_000 },
      },
      {
        id: 'download-legacy-swft',
        path: '/download-legacy-swft',
        effect: 'read',
        limits: STREAM_LIMITS,
        response: { kind: 'stream', lifetimeMs: 30_000, idleTimeoutMs: 5_000 },
      },
      {
        id: 'download-content-length',
        path: '/download-content-length',
        effect: 'read',
        limits: STREAM_LIMITS,
        response: { kind: 'stream', lifetimeMs: 30_000, idleTimeoutMs: 5_000 },
      },
      {
        id: 'download-slow',
        path: '/download-slow',
        effect: 'read',
        limits: STREAM_LIMITS,
        response: { kind: 'stream', lifetimeMs: 30_000, idleTimeoutMs: 5_000 },
      },
    ],
  };
}

describe('stream total byte ceiling enforcement and live in-place update', () => {
  test('canUpdateBrokerInPlace allows changing admission.maxStreamBytes and maxStreamWindowBytes while still forcing restart on other or unknown admission fields', () => {
    const base = brokerConfig({ alpha: 'a'.repeat(40) }, { port: freePort() });
    expect(
      canUpdateBrokerInPlace(base, {
        ...base,
        admission: { ...base.admission, maxStreamBytes: 512 * 1024 * 1024 },
      }),
    ).toBe(true);
    expect(
      canUpdateBrokerInPlace(base, {
        ...base,
        admission: { ...base.admission, maxStreamWindowBytes: 512 * 1024 },
      }),
    ).toBe(true);
    expect(
      canUpdateBrokerInPlace(base, {
        ...base,
        admission: { ...base.admission, maxStreamsTotal: 64 },
      }),
    ).toBe(false);
    const futureAdmission = {
      ...base,
      admission: Object.assign({}, base.admission, { futureLimit: 1 }),
    };
    expect(canUpdateBrokerInPlace(base, futureAdmission)).toBe(false);
  });

  test('refuses files larger than broker maxStreamBytes before transfer with exact limit in error, then transfers cleanly after live in-place broker limit raise without disconnecting agents', async () => {
    const root = mkdtempSync(join(tmpdir(), 'sw-stream-limit-'));
    const port = freePort();
    const tokens = {
      caller: 'stream-limit-caller'.padEnd(40, 'c'),
      target: 'stream-limit-target'.padEnd(40, 't'),
    };
    const fileBytes = 128 * 1024;
    const brokerInitialLimit = 64 * 1024;
    const brokerRaisedLimit = 1024 * 1024;
    const sourceFile = join(root, 'payload.bin');
    const payloadBuf = Buffer.alloc(fileBytes, 0x42);
    const expectedSha256 = createHash('sha256').update(payloadBuf).digest('hex');
    writeFileSync(sourceFile, payloadBuf);

    const descriptor = makeDescriptor();
    const descriptorPath = join(root, 'descriptor.json');
    const ownerSock = join(root, 'owner.sock');
    writeFileSync(descriptorPath, JSON.stringify(descriptor));

    let legacyDataPulls = 0;
    const ingress = createServiceIngress({
      descriptor,
      handler: async (request) => {
        const pathname = new URL(request.url).pathname;
        if (pathname === '/download-modern') {
          return createFileStreamResponse(
            { path: sourceFile },
            { filename: 'payload.bin' },
          );
        }
        if (pathname === '/download-legacy-swft') {
          // Simulates an older service emitting SWFT header frame without x-stitchwire-stream-bytes.
          const totalParts = 32;
          let step = 0;
          const body = new ReadableStream<Uint8Array>(
            {
              pull(controller) {
                if (step === 0) {
                  step = 1;
                  controller.enqueue(
                    encodeFileHeaderFrame({
                      size: fileBytes * 8,
                      filename: 'payload.bin',
                    }),
                  );
                  return;
                }
                if (step <= totalParts) {
                  step += 1;
                  legacyDataPulls += 1;
                  controller.enqueue(
                    encodeFileDataFrame(payloadBuf.subarray(0, fileBytes / 4)),
                  );
                  return;
                }
                controller.enqueue(
                  encodeFileTrailerFrame({
                    bytes: fileBytes * 8,
                    sha256: expectedSha256,
                  }),
                );
                controller.close();
              },
            },
            { highWaterMark: 1 },
          );
          return new Response(body, {
            status: 200,
            headers: { 'content-type': 'application/octet-stream' },
          });
        }
        if (pathname === '/download-slow') {
          let emittedHeader = false;
          const body = new ReadableStream<Uint8Array>({
            async pull(controller) {
              if (!emittedHeader) {
                emittedHeader = true;
                controller.enqueue(
                  encodeFileHeaderFrame({ size: fileBytes, filename: 'slow.bin' }),
                );
                return;
              }
              // Pause past the caller client's minimum unary default (1_000 ms) before sending body.
              await Bun.sleep(1_250);
              controller.enqueue(encodeFileDataFrame(payloadBuf));
              controller.enqueue(
                encodeFileTrailerFrame({ bytes: fileBytes, sha256: expectedSha256 }),
              );
              controller.close();
            },
          });
          return new Response(body, {
            status: 200,
            headers: {
              'content-type': 'application/octet-stream',
              'x-stitchwire-stream-bytes': String(fileBytes + 128),
            },
          });
        }
        // Standard fixed-length HTTP response where Bun.serve emits Content-Length.
        return new Response(payloadBuf, {
          status: 200,
          headers: {
            'content-type': 'application/octet-stream',
            'content-length': String(fileBytes),
          },
        });
      },
    });
    const ownerServer = bindUnixSocket({ path: ownerSock, mode: 0o600 }, (unix) =>
      Bun.serve({ unix, fetch: (request) => ingress(request) }),
    );

    const grants = [
      {
        caller: 'caller',
        target: 'target',
        service: 'example.files',
        scope: { kind: 'service-read' as const },
      },
    ];
    const initialBrokerCfg = brokerConfig(tokens, {
      port,
      auditPath: join(root, 'broker-audit.jsonl'),
      serviceGrants: grants,
      admission: { maxStreamBytes: brokerInitialLimit },
    });
    const broker = await startBroker(initialBrokerCfg);

    const callerSock = join(root, 'caller.sock');
    const targetSock = join(root, 'target.sock');
    const targetAgent = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'target',
        brokers: brokerLane(port, tokens.target),
        agentSocket: targetSock,
        services: {
          bindings: [
            {
              service: 'example.files',
              descriptorPath,
              socketPath: ownerSock,
              endpointPath: '/invoke',
              maxInflight: 8,
              limits: { requestBytes: 16_384, responseBytes: 16_384, timeoutMs: 5_000 },
              streamLimits: { responseBytes: 10 * 1024 * 1024, lifetimeMs: 30_000 },
            },
          ],
          grants,
        },
      }),
    );
    const callerAgent = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'caller',
        brokers: brokerLane(port, tokens.caller),
        agentSocket: callerSock,
      }),
    );
    const callerClient = createWireClient({ socketPath: callerSock });

    try {
      const ready = await until(async () => {
        const s = await callerClient.status();
        return s.connected && s.nodes.some((n) => n.nodeId === 'target' && n.online);
      }, 10_000);
      expect(ready).toBe(true);

      // 1. Modern createFileStreamResponse: refused BEFORE transferring file bytes, naming exact broker ceiling.
      const modernTransfer = createFileTransferClient(callerClient, {
        to: 'target',
        service: 'example.files',
        revision: 'r1',
        descriptor,
        operations: { download: 'download-modern' },
      });
      const dest1 = join(root, 'out-modern-fail.bin');
      let modernErr: unknown;
      try {
        await modernTransfer.downloadFile({ destinationPath: dest1 });
      } catch (error) {
        modernErr = error;
      }
      expect(modernErr).toBeInstanceOf(WireFileTransferError);
      if (!(modernErr instanceof WireFileTransferError))
        throw new Error('expected WireFileTransferError');
      expect(modernErr.code).toBe('limit');
      expect(modernErr.bytesTransferred).toBe(0);
      expect(modernErr.message).toContain(String(brokerInitialLimit));

      // 2. Legacy SWFT response (without x-stitchwire-stream-bytes): refused on chunk 0 BEFORE any bytes cross broker.
      const legacyTransfer = createFileTransferClient(callerClient, {
        to: 'target',
        service: 'example.files',
        revision: 'r1',
        descriptor,
        operations: { download: 'download-legacy-swft' },
      });
      const dest2 = join(root, 'out-legacy-fail.bin');
      let legacyErr: unknown;
      try {
        await legacyTransfer.downloadFile({ destinationPath: dest2 });
      } catch (error) {
        legacyErr = error;
      }
      expect(legacyErr).toBeInstanceOf(WireFileTransferError);
      if (!(legacyErr instanceof WireFileTransferError))
        throw new Error('expected WireFileTransferError');
      expect(legacyErr.code).toBe('limit');
      expect(legacyErr.bytesTransferred).toBe(0);
      expect(legacyErr.message).toContain(String(brokerInitialLimit));
      // Zero bytes crossed the broker (`bytesTransferred === 0`), and the owner body was cancelled early.
      expect(legacyDataPulls).toBeLessThan(16);

      // 3. Raw Content-Length stream: refused BEFORE pulling body bytes, naming exact broker ceiling.
      let rawErrorDetail = '';
      let rawErrorReason = '';
      let rawChunks = 0;
      for await (const item of callerClient.stream({
        to: 'target',
        source: {
          kind: 'service',
          service: 'example.files',
          revision: 'r1',
          operation: 'download-content-length',
          payload: '{}',
        },
        timeoutMs: 5_000,
      })) {
        if (item.kind === 'chunk') rawChunks += 1;
        if (item.kind === 'error') {
          rawErrorReason = item.frame.reason;
          rawErrorDetail = item.frame.detail;
        }
      }
      expect(rawChunks).toBe(0);
      expect(rawErrorReason).toBe('limit');
      expect(rawErrorDetail).toContain(String(brokerInitialLimit));

      // 4. Raise broker admission.maxStreamBytes IN PLACE without dropping WebSocket connections.
      const updateResult = broker.update({
        ...initialBrokerCfg,
        admission: { ...initialBrokerCfg.admission, maxStreamBytes: brokerRaisedLimit },
      });
      expect(updateResult).toBe('applied');

      // Immediately after in-place raise (no reconnect), 128 KiB file downloads with matching SHA-256!
      const destOk = join(root, 'out-ok.bin');
      const result = await modernTransfer.downloadFile({ destinationPath: destOk });
      expect(result.bytes).toBe(fileBytes);
      expect(result.sha256).toBe(expectedSha256);
      expect(readFileSync(destOk).byteLength).toBe(fileBytes);

      // 5. Omitting `timeoutMs` on downloadFile uses the stream lifetime (900 s by default, or
      // the descriptor's lifetimeMs when supplied), NOT the client's short unary default timeout
      // (1_000 ms), while an explicit short `timeoutMs` still aborts.
      const shortUnaryClient = createWireClient({
        socketPath: callerSock,
        timeoutMs: 1_000,
      });
      try {
        // Without `revision` and without `descriptor`, downloadFile defaults to MAX_STREAM_TIMEOUT_MS
        // (900 s), clamped by target policy to the operation's 30 s lifetime, surviving past 1_000 ms.
        const slowTransferAnyRev = createFileTransferClient(shortUnaryClient, {
          to: 'target',
          service: 'example.files',
          operations: { download: 'download-slow' },
        });
        const destSlowOk = join(root, 'out-slow-ok.bin');
        const slowResult = await slowTransferAnyRev.downloadFile({
          destinationPath: destSlowOk,
        });
        expect(slowResult.bytes).toBe(fileBytes);
        expect(slowResult.sha256).toBe(expectedSha256);

        // With pinned `revision` + `descriptor`, downloadFile reads the operation's 30 s lifetimeMs
        // instead of the 1_000 ms unary default or over-budget 900 s ceiling.
        const slowTransferWithDescriptor = createFileTransferClient(shortUnaryClient, {
          to: 'target',
          service: 'example.files',
          revision: 'r1',
          descriptor,
          operations: { download: 'download-slow' },
        });
        const destSlowDescOk = join(root, 'out-slow-desc-ok.bin');
        const slowDescResult = await slowTransferWithDescriptor.downloadFile({
          destinationPath: destSlowDescOk,
        });
        expect(slowDescResult.bytes).toBe(fileBytes);
        expect(slowDescResult.sha256).toBe(expectedSha256);

        let timeoutErr: unknown;
        try {
          await slowTransferWithDescriptor.downloadFile({
            destinationPath: join(root, 'out-slow-timeout.bin'),
            timeoutMs: 150,
          });
        } catch (error) {
          timeoutErr = error;
        }
        expect(timeoutErr).toBeInstanceOf(WireFileTransferError);
        if (!(timeoutErr instanceof WireFileTransferError))
          throw new Error('expected WireFileTransferError');
        expect(timeoutErr.code).toBe('timeout');
      } finally {
        shortUnaryClient.close();
      }
    } finally {
      callerClient.close();
      await callerAgent.stop();
      await targetAgent.stop();
      await broker.stop();
      ownerServer.stop(true);
      rmSync(root, { recursive: true, force: true });
    }
  });
});
