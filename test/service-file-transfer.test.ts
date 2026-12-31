import { afterEach, describe, expect, test } from 'bun:test';
import { createHash, randomBytes } from 'node:crypto';
import {
  chmodSync,
  existsSync,
  mkdirSync,
  mkdtempSync,
  readdirSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createServer } from 'stitchkit/server';
import {
  createFileTransferClient,
  createWireClient,
  encodeFileDataFrame,
  encodeFileHeaderFrame,
  encodeFileTrailerFrame,
  FileUploadFinalizeInputSchema,
  FileUploadInitInputSchema,
  FileUploadPartInputSchema,
  fileTransferOperations,
  WireFileTransferError,
  writeServiceDeclarationFile,
} from '../packages/client/src/index.ts';
import {
  createFileStreamResponse,
  createFileUploadReceiver,
  createServiceIngress,
  FileUploadRejection,
  serviceCaller,
} from '../packages/client/src/server.ts';
import { DEFAULT_FILE_TRANSFER_OPERATIONS } from '../packages/contracts/src/service/file-transfer.ts';
import type { ServiceDescriptor } from '../packages/contracts/src/service/policy-schema.ts';
import { runChunkedFileUpload } from '../packages/local-client/src/file-transfer-upload.ts';
import { startBroker } from '../packages/runtime/src/broker/runtime.ts';
import { BrokerConfigSchema } from '../packages/runtime/src/config/broker.ts';
import { sha256 } from '../packages/runtime/src/config/io.ts';
import { NodeConfigSchema } from '../packages/runtime/src/config/node.ts';
import { startAgent } from '../packages/runtime/src/node/agent-application.ts';
import { freePort, until, waitConnected } from './support.ts';

const WORKER_TOKEN = 'w'.repeat(40);
const CALLER_TOKEN = 'c'.repeat(40);
const OTHER_TOKEN = 'o'.repeat(40);
const SERVICE_ID = 'transfer.files';
const REVISION = '2026-12-29';

const tempDirs: string[] = [];
afterEach(() => {
  while (tempDirs.length > 0) {
    const dir = tempDirs.pop();
    if (dir !== undefined) rmSync(dir, { recursive: true, force: true });
  }
});

function makeDescriptor(): ServiceDescriptor {
  return {
    service: SERVICE_ID,
    revision: REVISION,
    maxInflight: 8,
    operations: fileTransferOperations({
      download: { maxBytes: 256 * 1024 * 1024, lifetimeMs: 120_000 },
    }),
  };
}

function sha256Hex(bytes: Uint8Array): string {
  return createHash('sha256').update(bytes).digest('hex');
}

async function createTransferStand(options: {
  readonly downloadSourcePath?: string;
  readonly downloadSilentAfterHeader?: boolean;
  readonly downloadChunkDelayMs?: number;
  readonly onDownloadChunk?: (index: number) => void | Promise<void>;
  readonly corruptTrailer?: boolean;
  readonly uploadMaxBytes?: number;
  readonly uploadChunkBytes?: number;
  readonly uploadStaleAfterMs?: number;
  readonly maxInflight?: number;
  readonly useDropIn?: boolean;
  readonly includeOtherCaller?: boolean;
  readonly dropPartAnswerOnce?: { index: number; dropped: boolean };
  readonly failCommitOnce?: { failed: boolean };
  readonly onPartStored?: (index: number) => void | Promise<void>;
}) {
  const root = mkdtempSync(join(tmpdir(), 'sw-ft-'));
  tempDirs.push(root);
  const port = freePort();
  const runDir = join(root, 'run');
  mkdirSync(runDir, { recursive: true, mode: 0o700 });
  const ownerSocket = join(runDir, 'owner.sock');
  const workerDoor = join(runDir, 'worker.sock');
  const callerDoor = join(runDir, 'caller.sock');
  const otherDoor = join(runDir, 'other.sock');
  const descriptorPath = join(root, 'descriptor.json');
  const stagingDir = join(root, 'staging');
  const destinationDir = join(root, 'committed');
  const dropInDir = join(root, 'services.d');
  mkdirSync(dropInDir, { recursive: true, mode: 0o700 });

  const maxInflight = options.maxInflight ?? 8;
  const descriptor = { ...makeDescriptor(), maxInflight };
  writeFileSync(descriptorPath, JSON.stringify(descriptor));

  const committedFiles: Array<{
    uploadId: string;
    path: string;
    bytes: number;
    sha256: string;
    caller: string;
  }> = [];

  const createReceiver = () =>
    createFileUploadReceiver({
      stagingDir,
      destinationDir,
      maxBytes: options.uploadMaxBytes ?? 64 * 1024 * 1024,
      chunkBytes: options.uploadChunkBytes ?? 512 * 1024,
      staleAfterMs: options.uploadStaleAfterMs ?? 60_000,
      onCommit: (upload, caller) => {
        if (options.failCommitOnce !== undefined && !options.failCommitOnce.failed) {
          options.failCommitOnce.failed = true;
          throw new Error('simulated transient storage failure during onCommit');
        }
        committedFiles.push({
          uploadId: upload.uploadId,
          path: upload.path,
          bytes: upload.bytes,
          sha256: upload.sha256,
          caller: caller.caller,
        });
        return { storedAt: upload.path };
      },
    });

  let receiver = createReceiver();
  let partCalls = 0;

  const ingress = createServiceIngress({
    descriptor,
    handler: async (request) => {
      const caller = serviceCaller({ req: request });
      if (caller === undefined)
        return Response.json({ error: 'no-caller' }, { status: 401 });
      const pathname = new URL(request.url).pathname;
      try {
        if (pathname === '/wire-files/download') {
          if (options.downloadSilentAfterHeader) {
            return new Response(
              new ReadableStream<Uint8Array>({
                start(controller) {
                  controller.enqueue(encodeFileHeaderFrame({ size: 1024 * 1024 }));
                  request.signal.addEventListener(
                    'abort',
                    () => {
                      try {
                        controller.close();
                      } catch {
                        // Already closed.
                      }
                    },
                    { once: true },
                  );
                },
              }),
              { status: 200, headers: { 'content-type': 'application/octet-stream' } },
            );
          }
          if (options.corruptTrailer && options.downloadSourcePath !== undefined) {
            const raw = readFileSync(options.downloadSourcePath);
            return new Response(
              new ReadableStream<Uint8Array>({
                start(controller) {
                  controller.enqueue(encodeFileHeaderFrame({ size: raw.byteLength }));
                  controller.enqueue(encodeFileDataFrame(raw));
                  controller.enqueue(
                    encodeFileTrailerFrame({
                      bytes: raw.byteLength,
                      sha256: '0'.repeat(64),
                    }),
                  );
                  controller.close();
                },
              }),
              { status: 200, headers: { 'content-type': 'application/octet-stream' } },
            );
          }
          if (
            options.downloadChunkDelayMs !== undefined ||
            options.onDownloadChunk !== undefined
          ) {
            const source = readFileSync(options.downloadSourcePath ?? '');
            const sliceSize = 32 * 1024;
            async function* paced() {
              let idx = 0;
              for (let off = 0; off < source.byteLength; off += sliceSize) {
                if (request.signal.aborted) return;
                await options.onDownloadChunk?.(idx);
                if (options.downloadChunkDelayMs)
                  await Bun.sleep(options.downloadChunkDelayMs);
                yield source.subarray(off, Math.min(off + sliceSize, source.byteLength));
                idx += 1;
              }
            }
            return createFileStreamResponse(
              { stream: paced() },
              { size: source.byteLength, filename: 'paced.bin' },
              { signal: request.signal },
            );
          }
          return createFileStreamResponse(
            { path: options.downloadSourcePath ?? '' },
            {
              contentType: 'application/octet-stream',
              filename: 'payload.bin',
              metadata: { origin: 'test' },
            },
            { signal: request.signal },
          );
        }
        const rawBody = await request.json();
        if (pathname === '/wire-files/upload/init')
          return Response.json(
            await receiver.handleInit(FileUploadInitInputSchema.parse(rawBody), caller),
          );
        if (pathname === '/wire-files/upload/part') {
          partCalls += 1;
          const partInput = FileUploadPartInputSchema.parse(rawBody);
          const result = await receiver.handlePart(partInput, caller);
          await options.onPartStored?.(partInput.index);
          // Simulate a lost response after the server already stored the part on disk.
          if (
            options.dropPartAnswerOnce !== undefined &&
            !options.dropPartAnswerOnce.dropped &&
            partInput.index === options.dropPartAnswerOnce.index
          ) {
            options.dropPartAnswerOnce.dropped = true;
            return Response.json({ error: 'lost-answer' }, { status: 503 });
          }
          return Response.json(result);
        }
        if (pathname === '/wire-files/upload/finalize')
          return Response.json(
            await receiver.handleFinalize(
              FileUploadFinalizeInputSchema.parse(rawBody),
              caller,
            ),
          );
        return Response.json({ error: 'unknown' }, { status: 404 });
      } catch (error) {
        if (error instanceof FileUploadRejection) {
          return Response.json(
            { error: error.code, detail: error.message },
            { status: error.status },
          );
        }
        return Response.json(
          {
            error: 'internal',
            detail: error instanceof Error ? error.message : String(error),
          },
          { status: 500 },
        );
      }
    },
  });

  const ownerServer = await createServer({
    unix: { path: ownerSocket, mode: 0o600 },
    rawRoutes: [
      {
        method: 'POST',
        path: '/invoke',
        serviceName: 'transfer-owner',
        action: 'invoke',
        handler: (req, server) => ingress(req, server),
      },
    ],
  });

  const binding = {
    service: SERVICE_ID,
    descriptorPath,
    socketPath: ownerSocket,
    endpointPath: '/invoke',
    maxInflight,
    limits: {
      requestBytes: 1_048_576,
      responseBytes: 1_048_576,
      timeoutMs: 30_000,
    },
    streamLimits: {
      responseBytes: 256 * 1024 * 1024,
      lifetimeMs: 120_000,
    },
  };

  const grantsFor = (callerNode: string) => [
    {
      caller: callerNode,
      target: 'worker',
      service: SERVICE_ID,
      scope: { kind: 'service-read' as const },
    },
    {
      caller: callerNode,
      target: 'worker',
      service: SERVICE_ID,
      scope: { kind: 'operation' as const, operation: 'file.upload.init' },
    },
    {
      caller: callerNode,
      target: 'worker',
      service: SERVICE_ID,
      scope: { kind: 'operation' as const, operation: 'file.upload.part' },
    },
    {
      caller: callerNode,
      target: 'worker',
      service: SERVICE_ID,
      scope: { kind: 'operation' as const, operation: 'file.upload.finalize' },
    },
  ];
  const grants = [
    ...grantsFor('caller'),
    ...(options.includeOtherCaller ? grantsFor('other') : []),
  ];

  if (options.useDropIn) {
    writeServiceDeclarationFile(
      'transfer',
      {
        binding,
        callers: grants.map((grant) => ({ caller: grant.caller, scope: grant.scope })),
      },
      { dropInDir },
    );
  }

  const broker = await startBroker(
    BrokerConfigSchema.parse({
      port,
      auditPath: join(root, 'audit.jsonl'),
      nodes: [
        { id: 'worker', tokenSha256s: [sha256(WORKER_TOKEN)], zone: 'inner' },
        { id: 'caller', tokenSha256s: [sha256(CALLER_TOKEN)], zone: 'inner' },
        ...(options.includeOtherCaller
          ? [{ id: 'other', tokenSha256s: [sha256(OTHER_TOKEN)], zone: 'inner' as const }]
          : []),
      ],
      serviceGrants: options.useDropIn ? [] : grants,
      serviceNamespaces: options.useDropIn ? { worker: ['transfer.'] } : {},
    }),
  );

  const workerAgent = await startAgent(
    NodeConfigSchema.parse({
      nodeId: 'worker',
      serves: true,
      agentSocket: workerDoor,
      brokers: [{ id: 'primary', url: `http://127.0.0.1:${port}`, token: WORKER_TOKEN }],
      services: options.useDropIn
        ? {
            bindings: [],
            grants: [],
            namespaces: ['transfer.'],
            dropInDir,
          }
        : {
            bindings: [binding],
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
  const otherAgent = options.includeOtherCaller
    ? await startAgent(
        NodeConfigSchema.parse({
          nodeId: 'other',
          serves: false,
          agentSocket: otherDoor,
          brokers: [
            { id: 'primary', url: `http://127.0.0.1:${port}`, token: OTHER_TOKEN },
          ],
        }),
      )
    : null;

  await Promise.all([
    waitConnected(workerAgent),
    waitConnected(callerAgent),
    ...(otherAgent === null ? [] : [waitConnected(otherAgent)]),
  ]);

  if (options.useDropIn) {
    const workerClient = createWireClient({ socketPath: workerDoor });
    try {
      expect(
        await until(async () => {
          const st = await workerClient.status();
          return st.services.declarations.lanes.some(
            (lane) => lane.accepted === grants.length,
          );
        }, 10_000),
      ).toBe(true);
    } finally {
      workerClient.close();
    }
  }

  const wireClient = createWireClient({ socketPath: callerDoor });
  const otherWireClient =
    otherAgent === null ? null : createWireClient({ socketPath: otherDoor });
  const transfer = createFileTransferClient(wireClient, {
    to: 'worker',
    service: SERVICE_ID,
    revision: REVISION,
    descriptor,
  });

  return {
    root,
    stagingDir,
    destinationDir,
    dropInDir,
    binding,
    broker,
    workerAgent,
    callerAgent,
    ownerServer,
    wireClient,
    otherWireClient,
    transfer,
    get receiver() {
      return receiver;
    },
    get partCalls() {
      return partCalls;
    },
    restartReceiver() {
      receiver.close();
      receiver = createReceiver();
      return receiver;
    },
    committedFiles,
    async stop() {
      wireClient.close();
      otherWireClient?.close();
      receiver.close();
      await Promise.allSettled([
        callerAgent.stop(),
        ...(otherAgent === null ? [] : [otherAgent.stop()]),
        workerAgent.stop(),
        broker.stop(),
        ownerServer.shutdown(),
      ]);
    },
  };
}

describe('SDK file transfer over StitchWire (uploadInChunks + createChunkSpool + createManagedFileBoundary)', () => {
  test('downloads and uploads multi-megabyte files end-to-end with SHA-256 verification and clean staging', async () => {
    const payloadRoot = mkdtempSync(join(tmpdir(), 'sw-ft-src-'));
    tempDirs.push(payloadRoot);
    const downloadBytes = randomBytes(6 * 1024 * 1024 + 137);
    const uploadBytes = randomBytes(3 * 1024 * 1024 + 512 * 1024 + 29);
    const downloadSrc = join(payloadRoot, 'big-download.bin');
    const uploadSrc = join(payloadRoot, 'big-upload.bin');
    writeFileSync(downloadSrc, downloadBytes);
    writeFileSync(uploadSrc, uploadBytes);

    const stand = await createTransferStand({ downloadSourcePath: downloadSrc });
    try {
      const destPath = join(stand.root, 'received', 'big-download.bin');
      let lastDownloadProgress = 0;
      const downloaded = await stand.transfer.downloadFile({
        destinationPath: destPath,
        onProgress: (p) => {
          lastDownloadProgress = p.bytesTransferred;
        },
      });
      expect(downloaded.bytes).toBe(downloadBytes.byteLength);
      expect(downloaded.sha256).toBe(sha256Hex(downloadBytes));
      expect(downloaded.filename).toBe('payload.bin');
      expect(downloaded.contentType).toBe('application/octet-stream');
      expect(downloaded.metadata).toEqual({ origin: 'test' });
      expect(lastDownloadProgress).toBe(downloadBytes.byteLength);
      expect(readFileSync(destPath).equals(downloadBytes)).toBe(true);

      let lastUploadProgress = 0;
      const uploaded = await stand.transfer.uploadFile({
        sourcePath: uploadSrc,
        contentType: 'video/mp4',
        filename: 'clip.mp4',
        metadata: { clipId: 42 },
        onProgress: (p) => {
          lastUploadProgress = p.bytesTransferred;
        },
      });
      expect(uploaded.bytes).toBe(uploadBytes.byteLength);
      expect(uploaded.sha256).toBe(sha256Hex(uploadBytes));
      expect(lastUploadProgress).toBe(uploadBytes.byteLength);
      expect(stand.committedFiles).toHaveLength(1);
      expect(stand.committedFiles[0]?.caller).toBe('caller');
      expect(readFileSync(stand.committedFiles[0]?.path ?? '').equals(uploadBytes)).toBe(
        true,
      );
      expect(readdirSync(join(stand.stagingDir, 'spool'))).toHaveLength(0);
    } finally {
      await stand.stop();
    }
  });

  test('upload retries a part after lost answer, deduplicates concurrent identical parts, handles lost finalize via init.finished, rolls back failed onCommit, isolates foreign callers, and sweeps stale spools across service restart', async () => {
    const payloadRoot = mkdtempSync(join(tmpdir(), 'sw-ft-edge-'));
    tempDirs.push(payloadRoot);
    const chunkBytes = 128 * 1024;
    const uploadBytes = randomBytes(chunkBytes * 3 + 5_123);
    const uploadSrc = join(payloadRoot, 'resilient.bin');
    writeFileSync(uploadSrc, uploadBytes);
    const expectedSha = sha256Hex(uploadBytes);

    const dropPartAnswerOnce = { index: 1, dropped: false };
    const failCommitOnce = { failed: false };
    const stand = await createTransferStand({
      uploadChunkBytes: chunkBytes,
      uploadStaleAfterMs: 50,
      includeOtherCaller: true,
      dropPartAnswerOnce,
      failCommitOnce,
    });
    try {
      // 1. Part 1 answer is lost (503) after disk write -> uploadInChunks retries -> createChunkSpool
      // returns `repeated` without 409; then first onCommit throws -> `.bin` is rolled back and spool
      // stays intact so a retry of uploadFile with the same uploadId succeeds cleanly.
      const uploadId = 'resilient-job-1';
      let commitErr: unknown;
      try {
        await stand.transfer.uploadFile({
          sourcePath: uploadSrc,
          uploadId,
          chunkBytes,
          retryDelayMs: 10,
        });
      } catch (error) {
        commitErr = error;
      }
      expect(commitErr).toBeInstanceOf(WireFileTransferError);
      expect(dropPartAnswerOnce.dropped).toBe(true);
      expect(failCommitOnce.failed).toBe(true);
      // Orphaned .bin must NOT remain after failed onCommit.
      expect(readdirSync(stand.destinationDir)).toHaveLength(0);

      // 2. Restart the service receiver (new createFileUploadReceiver instance on the same stagingDir)
      // and retry with the same uploadId: spool survived restart, parts return `repeated`, finalize commits!
      stand.restartReceiver();
      const committed = await stand.transfer.uploadFile({
        sourcePath: uploadSrc,
        uploadId,
        chunkBytes,
        retryDelayMs: 10,
      });
      expect(committed.bytes).toBe(uploadBytes.byteLength);
      expect(committed.sha256).toBe(expectedSha);
      expect(stand.committedFiles).toHaveLength(1);
      expect(readFileSync(stand.committedFiles[0]?.path ?? '').equals(uploadBytes)).toBe(
        true,
      );

      // 3. Simulate lost finalize response: calling uploadFile again with the same uploadId hits
      // `init -> { status: 'finished', finished }` and sends zero extra parts!
      const callsBeforeReplay = stand.partCalls;
      const replayed = await stand.transfer.uploadFile({
        sourcePath: uploadSrc,
        uploadId,
        chunkBytes,
        retryDelayMs: 10,
      });
      expect(replayed).toEqual(committed);
      expect(stand.partCalls).toBe(callsBeforeReplay);

      // 4. Concurrent duplicate parts + foreign caller isolation + stale sweep across restart.
      const concurrentId = 'concurrent-job-2';
      const part0 = uploadBytes.subarray(0, chunkBytes);
      const part0Sha = sha256Hex(part0);
      const initRes = await stand.wireClient.invokeService({
        to: 'worker',
        service: SERVICE_ID,
        revision: REVISION,
        operation: 'file.upload.init',
        payload: JSON.stringify({
          uploadId: concurrentId,
          totalBytes: uploadBytes.byteLength,
          chunkBytes,
          chunkCount: 4,
        }),
        timeoutMs: 5_000,
      });
      expect(initRes.outcome.status).toBe('response');

      // Send two identical part-0 calls concurrently: neither fails with 409, one stores, one repeats.
      const [first, second] = await Promise.all([
        stand.wireClient.invokeService({
          to: 'worker',
          service: SERVICE_ID,
          revision: REVISION,
          operation: 'file.upload.part',
          payload: JSON.stringify({
            uploadId: concurrentId,
            index: 0,
            bytes: part0.byteLength,
            sha256: part0Sha,
            data: Buffer.from(part0).toString('base64'),
          }),
          timeoutMs: 5_000,
        }),
        stand.wireClient.invokeService({
          to: 'worker',
          service: SERVICE_ID,
          revision: REVISION,
          operation: 'file.upload.part',
          payload: JSON.stringify({
            uploadId: concurrentId,
            index: 0,
            bytes: part0.byteLength,
            sha256: part0Sha,
            data: Buffer.from(part0).toString('base64'),
          }),
          timeoutMs: 5_000,
        }),
      ]);
      expect(first.outcome.status).toBe('response');
      expect(second.outcome.status).toBe('response');
      const statuses = [
        JSON.parse(first.outcome.status === 'response' ? first.outcome.payload : '{}')
          .status,
        JSON.parse(second.outcome.status === 'response' ? second.outcome.payload : '{}')
          .status,
      ].sort();
      expect(statuses).toEqual(['repeated', 'stored']);

      // Foreign caller (`other`) cannot write into `caller`'s uploadId.
      const foreignPart = await stand.otherWireClient?.invokeService({
        to: 'worker',
        service: SERVICE_ID,
        revision: REVISION,
        operation: 'file.upload.part',
        payload: JSON.stringify({
          uploadId: concurrentId,
          index: 1,
          bytes: part0.byteLength,
          sha256: part0Sha,
          data: Buffer.from(part0).toString('base64'),
        }),
        timeoutMs: 5_000,
      });
      expect(foreignPart?.outcome.status).toBe('response');
      expect(
        foreignPart?.outcome.status === 'response' ? foreignPart.outcome.httpStatus : 0,
      ).toBe(404);

      // Restart receiver and wait past staleAfterMs: sweep cleans up abandoned spool directory!
      const freshReceiver = stand.restartReceiver();
      await Bun.sleep(80);
      const removed = await freshReceiver.sweep();
      expect(removed).toBeGreaterThanOrEqual(1);
      expect(readdirSync(join(stand.stagingDir, 'spool'))).toHaveLength(0);
    } finally {
      await stand.stop();
    }
  });

  test('revoking service grant mid-upload stops immediately as denied without retrying', async () => {
    const payloadRoot = mkdtempSync(join(tmpdir(), 'sw-ft-up-rev-'));
    tempDirs.push(payloadRoot);
    const chunkBytes = 128 * 1024;
    const uploadSrc = join(payloadRoot, 'revoked-up.bin');
    // 8 parts so the first concurrent wave (4 parts) is followed by a second wave that must be
    // refused at the broker once the grant is withdrawn.
    writeFileSync(uploadSrc, randomBytes(chunkBytes * 8));

    let triggerRevoke: (() => void) | undefined;
    let revokePropagation: Promise<void> | undefined;
    const stand = await createTransferStand({
      useDropIn: true,
      uploadChunkBytes: chunkBytes,
      onPartStored: async () => {
        if (revokePropagation === undefined) {
          triggerRevoke?.();
          // Hold every worker in the first wave until the declaration poll removes the grant.
          revokePropagation = Bun.sleep(5_400);
        }
        await revokePropagation;
      },
    });
    triggerRevoke = () => {
      writeServiceDeclarationFile(
        'transfer',
        { binding: stand.binding, callers: [] },
        { dropInDir: stand.dropInDir },
      );
    };
    try {
      let caught: unknown;
      try {
        await stand.transfer.uploadFile({
          sourcePath: uploadSrc,
          chunkBytes,
          retries: 3,
          retryDelayMs: 50,
        });
      } catch (error) {
        caught = error;
      }
      expect(caught).toBeInstanceOf(WireFileTransferError);
      expect(caught instanceof WireFileTransferError ? caught.code : null).toBe('denied');
      // Only parts already dispatched in the first wave (<= 4) reached the service; wave 2 was
      // denied at the broker without reaching the service or retrying.
      expect(stand.partCalls).toBeGreaterThanOrEqual(1);
      expect(stand.partCalls).toBeLessThanOrEqual(4);
      expect(stand.committedFiles).toHaveLength(0);
    } finally {
      await stand.stop();
    }
  });

  test('revoking service grant mid-download terminates stream as denied and leaves no complete or partial file', async () => {
    const payloadRoot = mkdtempSync(join(tmpdir(), 'sw-ft-revoke-'));
    tempDirs.push(payloadRoot);
    const sourceBytes = randomBytes(2 * 1024 * 1024);
    const sourcePath = join(payloadRoot, 'revoked.bin');
    writeFileSync(sourcePath, sourceBytes);

    let revoked = false;
    let triggerRevoke: (() => void) | undefined;
    const stand = await createTransferStand({
      downloadSourcePath: sourcePath,
      useDropIn: true,
      downloadChunkDelayMs: 120,
      onDownloadChunk: (index) => {
        if (index === 2 && !revoked) {
          revoked = true;
          triggerRevoke?.();
        }
      },
    });
    triggerRevoke = () => {
      writeServiceDeclarationFile(
        'transfer',
        { binding: stand.binding, callers: [] },
        { dropInDir: stand.dropInDir },
      );
    };
    try {
      const destPath = join(stand.root, 'out', 'never-complete.bin');
      let caught: unknown;
      try {
        await stand.transfer.downloadFile({ destinationPath: destPath });
      } catch (error) {
        caught = error;
      }
      expect(caught).toBeInstanceOf(WireFileTransferError);
      expect(caught instanceof WireFileTransferError ? caught.code : null).toBe('denied');
      expect(existsSync(destPath)).toBe(false);
      expect(readdirSync(join(stand.root, 'out'))).toHaveLength(0);
    } finally {
      await stand.stop();
    }
  });

  test('broker disconnect mid-download fails cleanly without leaving a destination or temporary file', async () => {
    const payloadRoot = mkdtempSync(join(tmpdir(), 'sw-ft-drop-'));
    tempDirs.push(payloadRoot);
    const sourceBytes = randomBytes(2 * 1024 * 1024);
    const sourcePath = join(payloadRoot, 'dropped.bin');
    writeFileSync(sourcePath, sourceBytes);

    let dropped = false;
    let dropBroker: (() => void) | undefined;
    const stand = await createTransferStand({
      downloadSourcePath: sourcePath,
      downloadChunkDelayMs: 30,
      onDownloadChunk: (index) => {
        if (index === 2 && !dropped) {
          dropped = true;
          dropBroker?.();
        }
      },
    });
    dropBroker = () => {
      void stand.broker.stop({ forceTimeoutMs: 500 });
    };
    try {
      const destPath = join(stand.root, 'dropped-out', 'never.bin');
      let caught: unknown;
      try {
        await stand.transfer.downloadFile({ destinationPath: destPath });
      } catch (error) {
        caught = error;
      }
      expect(caught).toBeInstanceOf(WireFileTransferError);
      expect(caught instanceof WireFileTransferError ? caught.code : null).toBe(
        'disconnected',
      );
      expect(existsSync(destPath)).toBe(false);
      expect(readdirSync(join(stand.root, 'dropped-out'))).toHaveLength(0);
    } finally {
      await stand.stop();
    }
  });

  test('corrupted integrity trailer is rejected by createManagedFileBoundary before publication', async () => {
    const payloadRoot = mkdtempSync(join(tmpdir(), 'sw-ft-corrupt-'));
    tempDirs.push(payloadRoot);
    const sourcePath = join(payloadRoot, 'corrupt.bin');
    writeFileSync(sourcePath, randomBytes(128 * 1024));

    const stand = await createTransferStand({
      downloadSourcePath: sourcePath,
      corruptTrailer: true,
    });
    try {
      const destPath = join(stand.root, 'corrupt-out', 'bad.bin');
      let caught: unknown;
      try {
        await stand.transfer.downloadFile({ destinationPath: destPath });
      } catch (error) {
        caught = error;
      }
      expect(caught).toBeInstanceOf(WireFileTransferError);
      expect(caught instanceof WireFileTransferError ? caught.code : null).toBe(
        'integrity-mismatch',
      );
      expect(existsSync(destPath)).toBe(false);
      expect(readdirSync(join(stand.root, 'corrupt-out'))).toHaveLength(0);
    } finally {
      await stand.stop();
    }
  });

  test('transfers empty 0-byte files in both directions with verified SHA-256', async () => {
    const payloadRoot = mkdtempSync(join(tmpdir(), 'sw-ft-empty-'));
    tempDirs.push(payloadRoot);
    const emptySrc = join(payloadRoot, 'empty.bin');
    writeFileSync(emptySrc, new Uint8Array(0));
    const emptySha = sha256Hex(new Uint8Array(0));

    const stand = await createTransferStand({ downloadSourcePath: emptySrc });
    try {
      const destPath = join(stand.root, 'empty-out', 'empty.bin');
      const downloaded = await stand.transfer.downloadFile({
        destinationPath: destPath,
      });
      expect(downloaded.bytes).toBe(0);
      expect(downloaded.sha256).toBe(emptySha);
      expect(readFileSync(destPath).byteLength).toBe(0);

      const uploaded = await stand.transfer.uploadFile({
        sourcePath: emptySrc,
        filename: 'empty.bin',
      });
      expect(uploaded.bytes).toBe(0);
      expect(uploaded.sha256).toBe(emptySha);
      expect(stand.committedFiles).toHaveLength(1);
      expect(readFileSync(stand.committedFiles[0]?.path ?? '').byteLength).toBe(0);
    } finally {
      await stand.stop();
    }
  });

  test('aborting download via AbortSignal while source is silent fails promptly and leaves destination directory clean', async () => {
    const stand = await createTransferStand({ downloadSilentAfterHeader: true });
    try {
      const outDir = join(stand.root, 'silent-abort');
      const destPath = join(outDir, 'never.bin');
      const controller = new AbortController();
      setTimeout(() => controller.abort('caller-stop'), 100);

      let caught: unknown;
      try {
        await stand.transfer.downloadFile({
          destinationPath: destPath,
          signal: controller.signal,
        });
      } catch (error) {
        caught = error;
      }
      expect(caught).toBeInstanceOf(WireFileTransferError);
      expect(caught instanceof WireFileTransferError ? caught.code : null).toBe(
        'cancelled',
      );
      expect(existsSync(destPath)).toBe(false);
      expect(readdirSync(outDir)).toHaveLength(0);
    } finally {
      await stand.stop();
    }
  });

  test('concurrent handleFinalize for the same uploadId invokes onCommit once and preserves committed file', async () => {
    const root = mkdtempSync(join(tmpdir(), 'sw-ft-conc-fin-'));
    tempDirs.push(root);
    const body = randomBytes(5_000);
    const bodySha = sha256Hex(body);
    const caller = {
      caller: 'caller',
      operation: 'file.upload.finalize',
      id: crypto.randomUUID(),
      traceId: crypto.randomUUID(),
      device: false,
      process: null,
    };

    const seed = async (
      receiver: ReturnType<typeof createFileUploadReceiver>,
      uploadId: string,
    ) => {
      const chunkBytes = 1024;
      const chunkCount = Math.ceil(body.byteLength / chunkBytes);
      await receiver.handleInit(
        { uploadId, totalBytes: body.byteLength, chunkBytes, chunkCount },
        caller,
      );
      for (let i = 0; i < chunkCount; i++) {
        const part = body.subarray(
          i * chunkBytes,
          Math.min((i + 1) * chunkBytes, body.byteLength),
        );
        await receiver.handlePart(
          {
            uploadId,
            index: i,
            bytes: part.byteLength,
            sha256: sha256Hex(part),
            data: Buffer.from(part).toString('base64'),
          },
          caller,
        );
      }
    };

    // Case 1: two concurrent finalizes share one onCommit execution and return identical output.
    let commits = 0;
    const r1 = createFileUploadReceiver({
      stagingDir: join(root, 's1'),
      maxBytes: 1024 * 1024,
      chunkBytes: 1024,
      onCommit: async () => {
        commits += 1;
        await Bun.sleep(80);
        return commits;
      },
    });
    try {
      await seed(r1, 'upload-concurrent-1');
      const p1 = r1.handleFinalize(
        { uploadId: 'upload-concurrent-1', sha256: bodySha },
        caller,
      );
      await Bun.sleep(20);
      const p2 = r1.handleFinalize(
        { uploadId: 'upload-concurrent-1', sha256: bodySha },
        caller,
      );
      const pInit = r1.handleInit(
        {
          uploadId: 'upload-concurrent-1',
          totalBytes: body.byteLength,
          chunkBytes: 1024,
          chunkCount: 5,
        },
        caller,
      );
      const [res1, res2, resInit] = await Promise.all([p1, p2, pInit]);
      expect(commits).toBe(1);
      expect(res1.result).toBe(1);
      expect(res2.result).toBe(1);
      expect(resInit.status).toBe('finished');
    } finally {
      r1.close();
    }

    // Case 2: if a second onCommit would fail, it never runs and never deletes the committed file.
    let calls = 0;
    let committedPath = '';
    const r2 = createFileUploadReceiver({
      stagingDir: join(root, 's2'),
      maxBytes: 1024 * 1024,
      chunkBytes: 1024,
      onCommit: async (upload) => {
        committedPath = upload.path;
        calls += 1;
        if (calls === 1) {
          await Bun.sleep(30);
          return 'first';
        }
        await Bun.sleep(80);
        throw new Error('duplicate commit should never run');
      },
    });
    try {
      await seed(r2, 'upload-concurrent-2');
      const p1 = r2.handleFinalize(
        { uploadId: 'upload-concurrent-2', sha256: bodySha },
        caller,
      );
      await Bun.sleep(10);
      const p2 = r2.handleFinalize(
        { uploadId: 'upload-concurrent-2', sha256: bodySha },
        caller,
      );
      const [res1, res2] = await Promise.all([p1, p2]);
      expect(calls).toBe(1);
      expect(res1.result).toBe('first');
      expect(res2.result).toBe('first');
      expect(existsSync(committedPath)).toBe(true);
    } finally {
      r2.close();
    }
  });

  test('corrupted finished receipt fails explicitly instead of accepting the upload a second time', async () => {
    const root = mkdtempSync(join(tmpdir(), 'sw-ft-corrupt-rcpt-'));
    tempDirs.push(root);
    const body = randomBytes(3_000);
    const bodySha = sha256Hex(body);
    const caller = {
      caller: 'caller',
      operation: 'file.upload.init',
      id: crypto.randomUUID(),
      traceId: crypto.randomUUID(),
      device: false,
      process: null,
    };
    const receiver = createFileUploadReceiver({
      stagingDir: root,
      maxBytes: 1024 * 1024,
      chunkBytes: 1024,
    });
    try {
      await receiver.handleInit(
        {
          uploadId: 'upload-corrupt-receipt',
          totalBytes: body.byteLength,
          chunkBytes: 1024,
          chunkCount: 3,
        },
        caller,
      );
      for (let i = 0; i < 3; i++) {
        const part = body.subarray(i * 1024, Math.min((i + 1) * 1024, body.byteLength));
        await receiver.handlePart(
          {
            uploadId: 'upload-corrupt-receipt',
            index: i,
            bytes: part.byteLength,
            sha256: sha256Hex(part),
            data: Buffer.from(part).toString('base64'),
          },
          caller,
        );
      }
      await receiver.handleFinalize(
        { uploadId: 'upload-corrupt-receipt', sha256: bodySha },
        caller,
      );

      const receiptFile = readdirSync(join(root, 'finished'))[0];
      expect(receiptFile).toBeDefined();
      writeFileSync(join(root, 'finished', receiptFile ?? ''), '{broken');

      let initError: unknown;
      try {
        await receiver.handleInit(
          {
            uploadId: 'upload-corrupt-receipt',
            totalBytes: body.byteLength,
            chunkBytes: 1024,
            chunkCount: 3,
          },
          caller,
        );
      } catch (error) {
        initError = error;
      }
      expect(initError).toBeInstanceOf(FileUploadRejection);
      expect(initError instanceof FileUploadRejection ? initError.status : 0).toBe(500);

      let finalizeError: unknown;
      try {
        await receiver.handleFinalize(
          { uploadId: 'upload-corrupt-receipt', sha256: bodySha },
          caller,
        );
      } catch (error) {
        finalizeError = error;
      }
      expect(finalizeError).toBeInstanceOf(FileUploadRejection);
      expect(
        finalizeError instanceof FileUploadRejection ? finalizeError.status : 0,
      ).toBe(500);
    } finally {
      receiver.close();
    }
  });

  // Root writes past the permissions this test takes away, so only an ordinary user can run it.
  test.skipIf(process.getuid?.() === 0)(
    'scheduled sweep failure does not emit an unhandled rejection and logs to stderr by default',
    async () => {
      const root = mkdtempSync(join(tmpdir(), 'sw-ft-sweep-err-'));
      tempDirs.push(root);
      const staging = join(root, 's');
      mkdirSync(join(staging, 'spool', 'x'), { recursive: true });

      const unhandled: unknown[] = [];
      const onUnhandled = (reason: unknown) => unhandled.push(reason);
      process.on('unhandledRejection', onUnhandled);
      const sweepErrors: unknown[] = [];
      const receiver = createFileUploadReceiver({
        stagingDir: staging,
        maxBytes: 1024 * 1024,
        sweepIntervalMs: 40,
        staleAfterMs: 0,
        onSweepError: (error) => sweepErrors.push(error),
      });

      const stagingDefault = join(root, 's-default');
      mkdirSync(join(stagingDefault, 'spool', 'x'), { recursive: true });
      const logged: unknown[][] = [];
      const originalError = console.error;
      console.error = (...args: unknown[]) => {
        logged.push(args);
      };
      const defaultReceiver = createFileUploadReceiver({
        stagingDir: stagingDefault,
        maxBytes: 1024 * 1024,
        sweepIntervalMs: 40,
        staleAfterMs: 0,
      });
      try {
        chmodSync(join(staging, 'spool'), 0o000);
        chmodSync(join(stagingDefault, 'spool'), 0o000);
        await Bun.sleep(160);
        expect(unhandled).toHaveLength(0);
        expect(sweepErrors.length).toBeGreaterThan(0);
        expect(
          logged.some((args) =>
            args.some((part) => String(part).includes('file upload sweep failed')),
          ),
        ).toBe(true);
      } finally {
        console.error = originalError;
        chmodSync(join(staging, 'spool'), 0o700);
        chmodSync(join(stagingDefault, 'spool'), 0o700);
        receiver.close();
        defaultReceiver.close();
        process.off('unhandledRejection', onUnhandled);
      }
    },
  );

  test('uncreatable destinationDir does not emit an unhandled rejection on construction and fails finalize cleanly', async () => {
    const root = mkdtempSync(join(tmpdir(), 'sw-ft-bad-dest-'));
    tempDirs.push(root);
    writeFileSync(join(root, 'blocker'), 'x');

    const unhandled: unknown[] = [];
    const onUnhandled = (reason: unknown) => unhandled.push(reason);
    process.on('unhandledRejection', onUnhandled);
    const receiver = createFileUploadReceiver({
      stagingDir: join(root, 'staging'),
      destinationDir: join(root, 'blocker', 'out'),
      maxBytes: 1024 * 1024,
      chunkBytes: 1024,
    });
    try {
      await Bun.sleep(120);
      expect(unhandled).toHaveLength(0);

      const caller = {
        caller: 'caller',
        operation: 'file.upload.finalize',
        id: crypto.randomUUID(),
        traceId: crypto.randomUUID(),
        device: false,
        process: null,
      };
      const emptySha = sha256Hex(new Uint8Array(0));
      await receiver.handleInit(
        { uploadId: 'upload-bad-dest', totalBytes: 0, chunkBytes: 1024, chunkCount: 0 },
        caller,
      );
      let caught: unknown;
      try {
        await receiver.handleFinalize(
          { uploadId: 'upload-bad-dest', sha256: emptySha },
          caller,
        );
      } catch (error) {
        caught = error;
      }
      expect(caught).toBeDefined();
      expect(unhandled).toHaveLength(0);
    } finally {
      receiver.close();
      process.off('unhandledRejection', onUnhandled);
    }
  });

  test('computes whole-file SHA-256 in chunk-index order when concurrent reads finish out of order or retry', async () => {
    const chunkBytes = 4096;
    const payload = randomBytes(chunkBytes * 8 + 777);
    const expectedSha = sha256Hex(payload);
    const readOrder: number[] = [];
    const seenParts = new Map<number, Buffer>();
    let retriedPart2 = false;
    let maxInFlightReads = 0;
    let inFlightReads = 0;

    // Reverse delays within each batch of 4 so reads deterministically finish out of index order
    // (3 before 2 before 1 before 0), which would drop chunks under sequential-only hashing.
    const result = await runChunkedFileUpload(
      async (operation, rawPayload, schema) => {
        if (operation === DEFAULT_FILE_TRANSFER_OPERATIONS.uploadInit) {
          return schema.parse({ status: 'opened' });
        }
        if (operation === DEFAULT_FILE_TRANSFER_OPERATIONS.uploadPart) {
          const part = FileUploadPartInputSchema.parse(rawPayload);
          if (part.index === 2 && !retriedPart2) {
            retriedPart2 = true;
            throw new WireFileTransferError('unavailable', 'transient network blip', 0, {
              retryable: true,
            });
          }
          seenParts.set(part.index, Buffer.from(part.data, 'base64'));
          return schema.parse({ status: 'stored' });
        }
        if (operation === DEFAULT_FILE_TRANSFER_OPERATIONS.uploadFinalize) {
          const fin = FileUploadFinalizeInputSchema.parse(rawPayload);
          expect(fin.sha256).toBe(expectedSha);
          return schema.parse({
            uploadId: fin.uploadId,
            bytes: payload.byteLength,
            sha256: fin.sha256,
          });
        }
        throw new Error(`unexpected operation ${operation}`);
      },
      DEFAULT_FILE_TRANSFER_OPERATIONS,
      {
        size: payload.byteLength,
        filename: 'shuffled.bin',
        readRange: async (start, length, index) => {
          inFlightReads += 1;
          if (inFlightReads > maxInFlightReads) maxInFlightReads = inFlightReads;
          try {
            // Delay lower indices longer so higher indices finish first within every 4-part wave.
            await Bun.sleep((3 - (index % 4)) * 15);
            readOrder.push(index);
            return Buffer.from(payload.subarray(start, start + length));
          } finally {
            inFlightReads -= 1;
          }
        },
      },
      {
        chunkBytes,
        concurrentParts: 4,
        retries: 2,
        retryDelayMs: 5,
      },
    );

    expect(maxInFlightReads).toBeGreaterThanOrEqual(2);
    expect(readOrder[0]).not.toBe(0);
    expect(seenParts.size).toBe(9);
    expect(result.bytes).toBe(payload.byteLength);
    expect(result.sha256).toBe(expectedSha);
  });

  test('uploads a multi-part file with 4 concurrent parts over a real broker without capacity refusals', async () => {
    const payloadRoot = mkdtempSync(join(tmpdir(), 'sw-ft-parallel-'));
    tempDirs.push(payloadRoot);
    const payload = randomBytes(16 * 16 * 1024 + 123);
    const sourcePath = join(payloadRoot, 'parallel.bin');
    writeFileSync(sourcePath, payload);
    const expectedSha = sha256Hex(payload);

    const stand = await createTransferStand({
      downloadSourcePath: sourcePath,
      uploadChunkBytes: 16 * 1024,
    });
    try {
      const uploaded = await stand.transfer.uploadFile({
        sourcePath,
        filename: 'parallel.bin',
        chunkBytes: 16 * 1024,
        concurrentParts: 4,
      });
      expect(uploaded.bytes).toBe(payload.byteLength);
      expect(uploaded.sha256).toBe(expectedSha);
      expect(stand.committedFiles).toHaveLength(1);
      expect(readFileSync(stand.committedFiles[0]?.path ?? '').equals(payload)).toBe(
        true,
      );

      await stand.broker.stop();
      const auditText = readFileSync(join(stand.root, 'audit.jsonl'), 'utf8');
      expect(auditText).not.toContain('"outcome":"capacity"');
    } finally {
      await stand.stop();
    }
  });

  test('adapts upload concurrency down to maxInflight 1 over a real broker without burning retries', async () => {
    const payloadRoot = mkdtempSync(join(tmpdir(), 'sw-ft-cap1-'));
    tempDirs.push(payloadRoot);
    const payload = randomBytes(12 * 16 * 1024 + 99);
    const sourcePath = join(payloadRoot, 'narrow-service.bin');
    writeFileSync(sourcePath, payload);
    const expectedSha = sha256Hex(payload);

    // Service allows only 1 in-flight request at a time and holds each part for 15 ms so the
    // initial 4-part burst reliably hits `capacity` (`delivery: 'not-dispatched'`).
    // Setting `retries: 0` proves capacity backpressure does not consume normal chunk retries.
    const stand = await createTransferStand({
      downloadSourcePath: sourcePath,
      uploadChunkBytes: 16 * 1024,
      maxInflight: 1,
      onPartStored: () => Bun.sleep(15),
    });
    try {
      const uploaded = await stand.transfer.uploadFile({
        sourcePath,
        filename: 'narrow-service.bin',
        chunkBytes: 16 * 1024,
        retries: 0,
      });
      expect(uploaded.bytes).toBe(payload.byteLength);
      expect(uploaded.sha256).toBe(expectedSha);
      expect(stand.committedFiles).toHaveLength(1);
      expect(readFileSync(stand.committedFiles[0]?.path ?? '').equals(payload)).toBe(
        true,
      );
    } finally {
      await stand.stop();
    }
  });

  test('fails with limit within a finite deadline when capacity (not-dispatched) persists permanently', async () => {
    const payloadRoot = mkdtempSync(join(tmpdir(), 'sw-ft-cap-perm-'));
    tempDirs.push(payloadRoot);
    const sourcePath = join(payloadRoot, 'saturated.bin');
    writeFileSync(sourcePath, randomBytes(8 * 1024));

    let partAttempts = 0;
    const client = {
      stream: () => {
        throw new Error('unused');
      },
      invokeService: async (call: { readonly operation: string }) => {
        if (call.operation === DEFAULT_FILE_TRANSFER_OPERATIONS.uploadInit) {
          return {
            v: 7 as const,
            traceId: '00000000-0000-4000-8000-000000000001',
            outcome: {
              status: 'response' as const,
              delivery: 'received' as const,
              httpStatus: 200,
              payload: JSON.stringify({ status: 'opened' }),
            },
          };
        }
        partAttempts += 1;
        return {
          v: 7 as const,
          traceId: '00000000-0000-4000-8000-000000000002',
          outcome: {
            status: 'failure' as const,
            code: 'capacity' as const,
            delivery: 'not-dispatched' as const,
            retryAfterMs: 30,
            refusal: 'capacity' as const,
            detail: 'permanently busy',
            transportCause: null,
          },
        };
      },
    };

    const transfer = createFileTransferClient(client, {
      to: 'worker',
      service: SERVICE_ID,
    });
    let caught: unknown;
    try {
      await transfer.uploadFile({
        sourcePath,
        chunkBytes: 4096,
        timeoutMs: 250,
        retries: 0,
      });
    } catch (error) {
      caught = error;
    }
    expect(caught).toBeInstanceOf(WireFileTransferError);
    expect(caught instanceof WireFileTransferError ? caught.code : null).toBe('limit');
    expect(partAttempts).toBeGreaterThanOrEqual(2);
  });
});
