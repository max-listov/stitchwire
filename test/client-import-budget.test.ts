import { describe, expect, test } from 'bun:test';
import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { z } from 'zod';
import * as clientEntry from '../packages/client/src/index.ts';
import * as serverEntry from '../packages/client/src/server.ts';
import { LOCAL_API_VERSION } from '../packages/contracts/src/door/common.ts';
import { lazySchema } from '../packages/contracts/src/protocol/lazy-schema.ts';
import { withDoor } from './client-fixture.ts';

const ROOT = resolve(import.meta.dir, '..');

const ProbeOutputSchema = z.strictObject({
  emptyObjects: z.number().int().min(0),
  afterObjects: z.number().int().min(0),
  deltaObjects: z.number().int(),
  deltaRssMiB: z.number(),
  rssMiB: z.number().min(0),
});

async function measureImportInCleanSubprocess(
  specifiers: readonly string[],
): Promise<z.output<typeof ProbeOutputSchema>> {
  const script = `
    import { heapStats } from 'bun:jsc';
    Bun.gc(true);
    const emptyObjects = heapStats().objectCount;
    const emptyRss = process.memoryUsage().rss;
    const mods = [];
    for (const specifier of ${JSON.stringify(specifiers)}) {
      mods.push(await import(specifier));
    }
    Bun.gc(true);
    const afterObjects = heapStats().objectCount;
    const afterRss = process.memoryUsage().rss;
    const rssMiB = Number((afterRss / 1048576).toFixed(2));
    const deltaRssMiB = Number(((afterRss - emptyRss) / 1048576).toFixed(2));
    console.log(JSON.stringify({ emptyObjects, afterObjects, deltaObjects: afterObjects - emptyObjects, deltaRssMiB, rssMiB, keep: mods.length }));
  `;
  const proc = Bun.spawn([process.execPath, '-e', script], {
    cwd: ROOT,
    stdout: 'pipe',
    stderr: 'pipe',
  });
  const [stdout, stderr, exitCode] = await Promise.all([
    new Response(proc.stdout).text(),
    new Response(proc.stderr).text(),
    proc.exited,
  ]);
  if (exitCode !== 0) {
    throw new Error(`import probe exited with ${exitCode}: ${stderr}`);
  }
  const line = stdout.trim().split('\n').at(-1) ?? '';
  const parsed: unknown = JSON.parse(line);
  return ProbeOutputSchema.parse({
    emptyObjects: Reflect.get(Object(parsed), 'emptyObjects'),
    afterObjects: Reflect.get(Object(parsed), 'afterObjects'),
    deltaObjects: Reflect.get(Object(parsed), 'deltaObjects'),
    deltaRssMiB: Reflect.get(Object(parsed), 'deltaRssMiB'),
    rssMiB: Reflect.get(Object(parsed), 'rssMiB'),
  });
}

describe('@stitchwire/client import boundary and lazy schema budget', () => {
  test('owner-side ingress and file-reception helpers live only in @stitchwire/client/server', () => {
    const serverOnlyExports = [
      'createServiceIngress',
      'serviceCaller',
      'createFileUploadReceiver',
      'createFileStreamResponse',
      'FileUploadRejection',
    ] as const;
    for (const name of serverOnlyExports) {
      expect(name in clientEntry).toBe(false);
      expect(name in serverEntry).toBe(true);
    }
  });

  test('lazySchema defers Zod construction until first property access and caches the built instance', () => {
    let builds = 0;
    const DeferredSchema = lazySchema(() => {
      builds += 1;
      return z.strictObject({ id: z.string().min(1), count: z.number().int().min(0) });
    });
    expect(builds).toBe(0);
    expect(DeferredSchema.safeParse({ id: 'ok', count: 1 }).success).toBe(true);
    expect(builds).toBe(1);
    expect(DeferredSchema.safeParse({ id: '', count: -1 }).success).toBe(false);
    expect(DeferredSchema.safeParse({ id: 'ok', count: 1, extra: true }).success).toBe(
      false,
    );
    expect(builds).toBe(1);
  });

  test('importing @stitchwire/client/contracts stays below the lazy-schema object ceiling', async () => {
    const contractsPath = resolve(ROOT, 'packages/client/src/contracts.ts');
    const measured = await measureImportInCleanSubprocess([contractsPath]);
    // Pre-lazy eager construction allocated ~49,500 objects for contracts alone.
    expect(measured.deltaObjects).toBeLessThanOrEqual(16_000);
    expect(measured.deltaRssMiB).toBeLessThanOrEqual(22);
  });

  test('importing @stitchwire/client stays under 25 000 objects and 28 MiB RSS with no heavy static imports', async () => {
    const clientPath = resolve(ROOT, 'packages/client/src/index.ts');
    const measured = await measureImportInCleanSubprocess([clientPath]);
    // Pre-split baseline added >100 000 objects. The object count is the exact bound; RSS differs by
    // machine (19-24 MiB on macOS and Linux, against 42-45 MiB before the split on the same Linux host).
    expect(measured.deltaObjects).toBeLessThanOrEqual(25_000);
    expect(measured.deltaRssMiB).toBeLessThanOrEqual(28);

    // Positive control on source files: no client root source module statically imports heavy StitchKit entries.
    const clientIndexSources = [
      'packages/local-client/src/client.ts',
      'packages/local-client/src/operation.ts',
      'packages/local-client/src/paths.ts',
      'packages/local-client/src/errors.ts',
      'packages/local-client/src/http.ts',
      'packages/local-client/src/feed.ts',
      'packages/local-client/src/service.ts',
      'packages/local-client/src/declarations.ts',
      'packages/local-client/src/broker-health.ts',
      'packages/local-client/src/follow-loop.ts',
      'packages/local-client/src/door-paths.ts',
      'packages/local-client/src/file-transfer.ts',
      'packages/local-client/src/file-transfer-upload.ts',
      'packages/local-client/src/file-transfer-download.ts',
      'packages/local-client/src/file-transfer-errors.ts',
      'packages/contracts/src/service/contract-descriptor.ts',
    ];
    const forbiddenStatic =
      /^import\s+(?!type\b)[\s\S]*?\s+from\s+['"](stitchkit(?:\/(?:server|files|http|primitives|contract|observability|application|program))?)['"]/gm;
    for (const rel of clientIndexSources) {
      const text = readFileSync(resolve(ROOT, rel), 'utf8');
      const hits = [...text.matchAll(forbiddenStatic)].map((m) => m[1]);
      expect({ file: rel, hits }).toEqual({ file: rel, hits: [] });
    }
  });

  test('invalid agent door responses are still rejected strictly through lazy schemas', async () => {
    await withDoor(
      (request, response) => {
        if (request.url === '/wire/status') {
          response.writeHead(200, { 'content-type': 'application/json' });
          response.end(JSON.stringify({ v: LOCAL_API_VERSION, nodeId: 'BAD ID' }));
          return;
        }
        if (request.url === '/wire/call') {
          response.writeHead(200, { 'content-type': 'application/json' });
          response.end(
            JSON.stringify({ v: LOCAL_API_VERSION + 99, id: crypto.randomUUID() }),
          );
          return;
        }
        if (request.url === '/wire/services/invoke') {
          response.writeHead(200, { 'content-type': 'application/json' });
          response.end(
            JSON.stringify({
              v: LOCAL_API_VERSION,
              outcome: { status: 'response', delivery: 'received', httpStatus: 302 },
            }),
          );
          return;
        }
        if (request.url === '/wire/events/publish') {
          response.writeHead(200, { 'content-type': 'application/json' });
          response.end(JSON.stringify({ ok: 'yes', failure: 'none' }));
          return;
        }
        if (request.url === '/wire/stream') {
          response.writeHead(200, { 'content-type': 'application/x-ndjson' });
          response.end(
            `${JSON.stringify({ v: LOCAL_API_VERSION, streamId: 'not-a-uuid', lastSeq: -1 })}\n`,
          );
          return;
        }
        response.writeHead(404);
        response.end();
      },
      async (socketPath) => {
        using client = clientEntry.createWireClient({ socketPath });
        await expect(client.status()).rejects.toMatchObject({
          code: 'invalid-response',
          delivery: 'unknown',
        });
        await expect(
          client.call({ to: 'worker', argv: ['check'] }),
        ).rejects.toMatchObject({
          code: 'version',
          delivery: 'unknown',
        });
        await expect(
          client.invokeService({
            to: 'worker',
            service: 'example.catalog',
            operation: 'read',
            payload: '{}',
            timeoutMs: 1_000,
          }),
        ).rejects.toMatchObject({
          code: 'invalid-response',
          delivery: 'unknown',
        });
        await expect(
          client.publish({
            topic: 'example.events',
            bootId: crypto.randomUUID(),
            seq: 0,
            data: '{}',
          }),
        ).rejects.toMatchObject({
          code: 'invalid-response',
          delivery: 'unknown',
        });
        const feed = client.stream({ to: 'worker', profile: 'logs' });
        await expect(feed.next()).rejects.toMatchObject({
          code: 'invalid-response',
          delivery: 'unknown',
        });
      },
    );
  });
});
