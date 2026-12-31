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
  statSync,
  writeFileSync,
} from 'node:fs';
import { Agent, request as httpRequest } from 'node:http';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import type { ParcelFollowItem } from '../packages/contracts/src/parcels/contracts.ts';
import { ParcelRefused } from '../packages/runtime/src/parcels/store.ts';
import {
  type ParcelServiceOptions,
  startParcelService,
} from '../packages/runtime/src/parcels/wire-service.ts';

const PART = 1024 * 1024;
const cleanups: Array<() => unknown> = [];
afterEach(async () => {
  for (const cleanup of cleanups.splice(0).reverse()) await cleanup();
});

async function makeReceiver(
  options: Omit<ParcelServiceOptions, 'dir' | 'keepFreeBytes'> & {
    keepFreeBytes?: number;
  } = {},
) {
  const dir = mkdtempSync(join(tmpdir(), 'wire-parcels-http-'));
  cleanups.push(() => rmSync(dir, { recursive: true, force: true }));
  const service = await startParcelService({
    dir,
    keepFreeBytes: options.keepFreeBytes ?? 0,
    ...options,
  });
  cleanups.push(() => service.stop());
  const files = () =>
    readdirSync(service.store.root, { recursive: true })
      .map(String)
      .filter((name) => name.includes('/') && !name.endsWith('/meta.json'));
  return { dir, service, files };
}

/** Own request, not `fetch`: a cut connection stays `'broken'` and is never retried silently. */
const put = (
  url: string,
  body: Buffer,
  length = body.byteLength,
  agent?: Agent,
): Promise<number | 'broken'> =>
  new Promise((resolve) => {
    const sent = httpRequest(
      url,
      { method: 'PUT', headers: { 'content-length': length }, ...(agent && { agent }) },
      (got) => {
        got.resume();
        got.on('end', () => resolve(got.statusCode ?? 0));
      },
    );
    sent.on('error', () => resolve('broken'));
    sent.end(body);
  });

const until = async (check: () => boolean, timeoutMs = 10_000): Promise<void> => {
  const deadline = Date.now() + timeoutMs;
  while (!check()) {
    if (Date.now() > deadline) throw new Error('condition timed out');
    await Bun.sleep(5);
  }
};

const digest = (bytes: Buffer) => createHash('sha256').update(bytes).digest('hex');

const mustReserve = (
  result: ReturnType<Awaited<ReturnType<typeof startParcelService>>['store']['reserve']>,
) => {
  if (result.status !== 'reserved')
    throw new Error(`expected reserved, got ${result.status}`);
  return result;
};

describe('stitchwire parcels HTTP ingress, limits, and disk persistence', () => {
  test('three parts in any order with one cut mid-upload: only that part goes again and file matches SHA-256', async () => {
    const { service, files } = await makeReceiver();
    const file = randomBytes(PART * 3);
    const slice = (index: number) => file.subarray(index * PART, (index + 1) * PART);
    const booked = mustReserve(
      service.store.reserve('mac', {
        parcelId: 'vid-1',
        parts: [0, 1, 2].map((index) => ({ index, bytes: PART })),
        ttlSeconds: 3600,
      }),
    );

    // Upload part 2 first.
    expect(await put(booked.parts[2]?.putUrl ?? '', slice(2))).toBe(201);

    // Simulate a dropped connection mid-way through part 0.
    const cutResult = await new Promise<'broken' | number>((resolve) => {
      const req = httpRequest(
        booked.parts[0]?.putUrl ?? '',
        { method: 'PUT', headers: { 'content-length': PART } },
        (res) => {
          res.resume();
          res.on('end', () => resolve(res.statusCode ?? 0));
        },
      );
      req.on('error', () => resolve('broken'));
      req.write(slice(0).subarray(0, PART / 2));
      setTimeout(() => req.destroy(), 30);
    });
    expect(cutResult).toBe('broken');
    await until(() => files().length === 1);

    // Retry part 0 -> 201, idempotent repeat -> 200, then part 1 -> 201.
    expect(await put(booked.parts[0]?.putUrl ?? '', slice(0))).toBe(201);
    expect(await put(booked.parts[0]?.putUrl ?? '', slice(0))).toBe(200);
    expect(await put(booked.parts[1]?.putUrl ?? '', slice(1))).toBe(201);

    const rebuilt: Buffer[] = [];
    for (const index of [0, 1, 2]) {
      rebuilt.push(readFileSync(service.store.fileFor('mac', 'vid-1', index)));
      await service.store.release('mac', 'vid-1', [index]);
    }
    expect(digest(Buffer.concat(rebuilt))).toBe(digest(file));
    expect(files()).toEqual([]);
    expect(service.store.reservedBytes()).toBe(0);
  });

  test('external HTTP surface allows only signed PUT and GET, rejects DELETE and cross-verb signatures, and keeps part on aborted GET', async () => {
    const { service, files } = await makeReceiver();
    const events: ParcelFollowItem[] = [];
    cleanups.push(service.store.follow('mac', (item) => events.push(item)));

    const booked = mustReserve(
      service.store.reserve('mac', {
        parcelId: 'get-and-put',
        parts: [
          { index: 0, bytes: 256 * 1024 },
          { index: 1, bytes: 1024 },
        ],
        ttlSeconds: 3600,
      }),
    );
    const putUrl = booked.parts[0]?.putUrl ?? '';
    expect(
      (await fetch(`${service.url}/stand/open`, { method: 'POST', body: '{}' })).status,
    ).toBe(404);
    expect((await fetch(`${service.url}/stand/events`)).status).toBe(404);
    expect((await fetch(putUrl, { method: 'DELETE' })).status).toBe(405);
    expect((await fetch(putUrl, { method: 'POST', body: 'x' })).status).toBe(405);
    // PUT signature must be refused for GET.
    expect((await fetch(putUrl, { method: 'GET' })).status).toBe(403);

    const payload = randomBytes(256 * 1024);
    expect(await put(putUrl, payload)).toBe(201);

    const readyEvent = events.find(
      (item): item is Extract<ParcelFollowItem, { kind: 'ready' }> =>
        item.kind === 'ready' && item.index === 0,
    );
    expect(readyEvent?.getUrl).toBeTruthy();
    const getUrl = readyEvent?.getUrl ?? '';

    // GET signature must be refused for PUT (even on a waiting part or repeated part) and DELETE.
    expect(await put(getUrl, payload)).toBeOneOf([403, 'broken']);
    expect((await fetch(getUrl, { method: 'DELETE' })).status).toBe(405);

    // Abort GET mid-stream: part must stay ready on disk and remain downloadable.
    await new Promise<void>((resolve) => {
      const req = httpRequest(getUrl, { method: 'GET' }, (res) => {
        res.once('data', () => {
          req.destroy();
          resolve();
        });
      });
      req.on('error', () => resolve());
      req.end();
    });
    expect(files()).toHaveLength(1);

    // Full GET succeeds with exact content-length, cache-control: no-store, and matching SHA-256.
    const got = await fetch(getUrl, { method: 'GET' });
    expect(got.status).toBe(200);
    expect(got.headers.get('content-length')).toBe(String(payload.byteLength));
    expect(got.headers.get('cache-control')).toBe('no-store');
    expect(digest(Buffer.from(await got.arrayBuffer()))).toBe(digest(payload));

    // Releasing part 0 while part 1 keeps the drop alive makes GET return 410 (gone).
    await service.store.release('mac', 'get-and-put', [0]);
    expect((await fetch(getUrl, { method: 'GET' })).status).toBe(410);
  });

  test('socket directory is created 0700 and wider existing modes (0755) are refused at startup', async () => {
    const base = mkdtempSync(join(tmpdir(), 'wire-parcels-sockdir-'));
    cleanups.push(() => rmSync(base, { recursive: true, force: true }));

    // Existing 0755 directory must be refused with a clear actionable message.
    const wideDir = join(base, 'wide');
    mkdirSync(wideDir, { mode: 0o755 });
    chmodSync(wideDir, 0o755);
    await expect(
      startParcelService({
        dir: join(base, 'state-wide'),
        socketPath: join(wideDir, 'parcels.sock'),
        keepFreeBytes: 0,
      }),
    ).rejects.toThrow(/0755.*0700/);

    // Non-existent socket directory is created with exact mode 0700.
    const freshDir = join(base, 'fresh-sock');
    const started = await startParcelService({
      dir: join(base, 'state-fresh'),
      socketPath: join(freshDir, 'parcels.sock'),
      keepFreeBytes: 0,
    });
    cleanups.push(() => started.stop());
    expect(statSync(freshDir).mode & 0o777).toBe(0o700);
  });

  test('forged signature, tampered deadline, wrong part index, and wrong length are refused before writing a byte', async () => {
    const { service, files } = await makeReceiver();
    const booked = mustReserve(
      service.store.reserve('mac', {
        parcelId: 'sig-check',
        parts: [
          { index: 0, bytes: PART },
          { index: 1, bytes: PART },
        ],
        ttlSeconds: 3600,
      }),
    );
    const body = randomBytes(PART);
    const url = booked.parts[0]?.putUrl ?? '';
    const forged = [
      url.replace(/.$/, (last) => (last === '0' ? '1' : '0')),
      url.replace(/until=(\d+)/, (_, value) => `until=${Number(value) + 1}`),
      url.replace('/0?', '/1?'),
      url.replace(/until=\d+/, 'until=1'),
    ];
    for (const address of forged) {
      expect(await put(address, body)).toBeOneOf([403, 'broken']);
    }
    expect(await put(url, body.subarray(1))).toBeOneOf([400, 'broken']);
    expect(files()).toEqual([]);
    expect(await put(url, body)).toBe(201);
  });

  test('supports shared and parallel HTTP/1.1 connections and enforces maxConcurrentUploads with 503', async () => {
    const { service } = await makeReceiver({ maxConcurrentUploads: 2 });
    const booked = mustReserve(
      service.store.reserve('mac', {
        parcelId: 'conc',
        parts: [0, 1, 2].map((index) => ({ index, bytes: 1024 })),
        ttlSeconds: 3600,
      }),
    );

    // Hold 2 uploads open in flight, verify the 3rd gets 503 immediately before sending its body.
    const openUpload = (url: string) => {
      let release!: () => void;
      const done = new Promise<number | 'broken'>((resolve) => {
        const req = httpRequest(
          url,
          { method: 'PUT', headers: { 'content-length': 1024 } },
          (res) => {
            res.resume();
            res.on('end', () => resolve(res.statusCode ?? 0));
          },
        );
        req.on('error', () => resolve('broken'));
        req.write(Buffer.alloc(512, 1));
        release = () => req.end(Buffer.alloc(512, 2));
      });
      return { done, release };
    };
    const u0 = openUpload(booked.parts[0]?.putUrl ?? '');
    const u1 = openUpload(booked.parts[1]?.putUrl ?? '');
    await Bun.sleep(50);

    const thirdStatus = await put(booked.parts[2]?.putUrl ?? '', Buffer.alloc(1024, 3));
    expect(thirdStatus).toBeOneOf([503, 'broken']);

    u0.release();
    u1.release();
    expect(await u0.done).toBe(201);
    expect(await u1.done).toBe(201);

    // Once active slots drain, part 2 succeeds over a shared keep-alive agent.
    const shared = new Agent({ keepAlive: true, maxSockets: 1 });
    cleanups.push(() => shared.destroy());
    expect(
      await put(booked.parts[2]?.putUrl ?? '', Buffer.alloc(1024, 3), 1024, shared),
    ).toBe(201);
  });

  test('no room under limitBytes and too-large refused; room event fires once space frees', async () => {
    const { service } = await makeReceiver({ limitBytes: PART * 2 });
    const events: ParcelFollowItem[] = [];
    const leave = service.store.follow('other', (item) => events.push(item));
    cleanups.push(leave);

    const first = mustReserve(
      service.store.reserve('mac', {
        parcelId: 'p1',
        parts: [
          { index: 0, bytes: PART },
          { index: 1, bytes: PART },
        ],
        ttlSeconds: 3600,
      }),
    );
    expect(
      service.store.reserve('other', {
        parcelId: 'p2',
        parts: [{ index: 0, bytes: PART }],
        ttlSeconds: 3600,
      }),
    ).toEqual({ status: 'no-room', freeBytes: 0, limitBytes: PART * 2 });

    expect(() =>
      service.store.reserve('other', {
        parcelId: 'huge',
        parts: [{ index: 0, bytes: PART * 3 }],
        ttlSeconds: 3600,
      }),
    ).toThrow(ParcelRefused);

    expect(await put(first.parts[0]?.putUrl ?? '', randomBytes(PART))).toBe(201);
    await service.store.release('mac', 'p1', [0]);
    expect(events.at(-1)).toEqual({ kind: 'room', freeBytes: PART });
    expect(
      service.store.reserve('other', {
        parcelId: 'p2',
        parts: [{ index: 0, bytes: PART }],
        ttlSeconds: 3600,
      }).status,
    ).toBe('reserved');
  });

  test('abandoned upload expires by ttlMs and orphan dirs / .partial leftovers are cleaned at startup', async () => {
    const { service, files } = await makeReceiver({ ttlMs: 300 });
    const events: ParcelFollowItem[] = [];
    cleanups.push(service.store.follow('mac', (item) => events.push(item)));

    const booked = mustReserve(
      service.store.reserve('mac', {
        parcelId: 'expire-me',
        parts: [{ index: 0, bytes: PART }],
        ttlSeconds: 3600,
      }),
    );
    expect(await put(booked.parts[0]?.putUrl ?? '', randomBytes(PART))).toBe(201);
    await until(() => events.some((event) => event.kind === 'expired'));
    expect(files()).toEqual([]);
    expect(await put(booked.parts[0]?.putUrl ?? '', randomBytes(PART))).toBeOneOf([
      404,
      'broken',
    ]);

    // Plant an orphan directory without meta.json and a stray file, then start a receiver on that dir.
    const dir = mkdtempSync(join(tmpdir(), 'wire-parcels-clean-'));
    cleanups.push(() => rmSync(dir, { recursive: true, force: true }));
    const orphanDir = join(dir, 'parcels', crypto.randomUUID());
    mkdirSync(orphanDir, { recursive: true });
    writeFileSync(join(orphanDir, '0'), 'leftover');
    const strayFile = join(dir, 'parcels', 'stray.partial');
    writeFileSync(strayFile, 'partial');

    const started = await startParcelService({ dir, keepFreeBytes: 0 });
    cleanups.push(() => started.stop());
    expect(existsSync(orphanDir)).toBe(false);
    expect(existsSync(strayFile)).toBe(false);
    expect(statSync(join(dir, 'secret')).mode & 0o777).toBe(0o600);
  });

  test('keepFreeBytes enforces live filesystem headroom and prevents overbooking low disk', async () => {
    const simulatedDiskFree = 6 * PART;
    const { service } = await makeReceiver({
      limitBytes: 10 * PART,
      keepFreeBytes: 5 * PART,
      diskFreeBytes: () => simulatedDiskFree,
    });

    // Only 1 MiB above keepFreeBytes: asking 2 MiB gets no-room with freeBytes = 1 MiB.
    expect(
      service.store.reserve('mac', {
        parcelId: 'too-big-for-disk',
        parts: [{ index: 0, bytes: 2 * PART }],
        ttlSeconds: 3600,
      }),
    ).toEqual({ status: 'no-room', freeBytes: PART, limitBytes: 10 * PART });

    // Asking 512 KiB succeeds, leaving 512 KiB waiting headroom; a second 1 MiB request is refused.
    const half = PART / 2;
    expect(
      service.store.reserve('mac', {
        parcelId: 'fits',
        parts: [{ index: 0, bytes: half }],
        ttlSeconds: 3600,
      }).status,
    ).toBe('reserved');
    expect(service.store.freeBytes()).toBe(half);
    expect(
      service.store.reserve('mac', {
        parcelId: 'second',
        parts: [{ index: 0, bytes: PART }],
        ttlSeconds: 3600,
      }),
    ).toEqual({ status: 'no-room', freeBytes: half, limitBytes: 10 * PART });

    // Real statfsSync check: an impossible keepFreeBytes ceiling refuses reservations immediately.
    const { service: realFs } = await makeReceiver({
      limitBytes: 10 * PART,
      keepFreeBytes: 100 * 1024 ** 4, // 100 TiB
    });
    expect(
      realFs.store.reserve('mac', {
        parcelId: 'real-fs-check',
        parts: [{ index: 0, bytes: 1024 }],
        ttlSeconds: 3600,
      }),
    ).toEqual({ status: 'no-room', freeBytes: 0, limitBytes: 10 * PART });
  });

  test('silent upload body is aborted after bodyIdleTimeoutMs, cleans .partial, and frees the slot', async () => {
    const { service, files } = await makeReceiver({ bodyIdleTimeoutMs: 250 });
    const booked = mustReserve(
      service.store.reserve('mac', {
        parcelId: 'silent-body',
        parts: [{ index: 0, bytes: 4096 }],
        ttlSeconds: 3600,
      }),
    );
    const url = booked.parts[0]?.putUrl ?? '';

    const status = await new Promise<number | 'broken'>((resolve) => {
      const req = httpRequest(
        url,
        { method: 'PUT', headers: { 'content-length': 4096 } },
        (res) => {
          res.resume();
          res.on('end', () => resolve(res.statusCode ?? 0));
        },
      );
      req.on('error', () => resolve('broken'));
      // Write a tiny prefix and then go completely silent without ending the body.
      req.write(Buffer.alloc(64, 7));
    });
    expect(status).toBeOneOf([408, 'broken']);

    // Partial file must be cleaned and a subsequent honest upload must succeed.
    await until(() => files().length === 0);
    expect(await put(url, randomBytes(4096))).toBe(201);
  });

  test('six concurrent 8 MiB uploads stream cleanly with bounded memory growth', async () => {
    const partSize = 8 * 1024 * 1024;
    const { service } = await makeReceiver({
      limitBytes: 64 * 1024 * 1024,
      maxConcurrentUploads: 16,
    });
    const booked = mustReserve(
      service.store.reserve('mac', {
        parcelId: 'six-parallel',
        parts: Array.from({ length: 6 }, (_, index) => ({ index, bytes: partSize })),
        ttlSeconds: 3600,
      }),
    );
    const payload = randomBytes(partSize);
    const expectedHash = digest(payload);
    Bun.gc(true);
    const rssBefore = process.memoryUsage().rss;

    const statuses = await Promise.all(
      booked.parts.map((part) => put(part.putUrl ?? '', payload, partSize, new Agent())),
    );
    expect(statuses).toEqual([201, 201, 201, 201, 201, 201]);

    Bun.gc(true);
    const rssAfter = process.memoryUsage().rss;
    // Streaming to disk must not retain all 48 MiB of uploaded bodies in memory.
    expect(rssAfter - rssBefore).toBeLessThan(96 * 1024 * 1024);

    for (let index = 0; index < 6; index++) {
      expect(
        digest(readFileSync(service.store.fileFor('mac', 'six-parallel', index))),
      ).toBe(expectedHash);
    }
    await service.store.release('mac', 'six-parallel');
    expect(service.store.reservedBytes()).toBe(0);
  });

  // Root writes past the permissions this test takes away, so only an ordinary user can run it.
  test.skipIf(process.getuid?.() === 0)(
    'markReady persists meta.json before mutating state: failed disk write keeps part waiting so retry delivers ready event',
    async () => {
      const { service } = await makeReceiver();
      const events: ParcelFollowItem[] = [];
      const unfollow = service.store.follow('mac', (item) => events.push(item));
      try {
        const partBytes = 4096;
        const booked = mustReserve(
          service.store.reserve('mac', {
            parcelId: 'persist-order',
            parts: [{ index: 0, bytes: partBytes }],
            ttlSeconds: 3600,
          }),
        );
        const putUrl = booked.parts[0]?.putUrl ?? '';
        const dropId = new URL(putUrl).pathname.split('/')[2] ?? '';
        const dropDir = join(service.store.root, dropId);
        const payload = randomBytes(partBytes);

        // Put the part file in place and make the drop directory read-only so `persistDrop` fails.
        writeFileSync(join(dropDir, '0'), payload, { mode: 0o600 });
        chmodSync(dropDir, 0o500);
        try {
          const verification = service.store.verify(
            'PUT',
            dropId,
            0,
            new URL(putUrl).searchParams.get('until') ?? '',
            new URL(putUrl).searchParams.get('sig') ?? '',
          );
          expect(verification.ok).toBe(true);
          if (!verification.ok) throw new Error('expected valid verification');
          expect(() => service.store.markReady(verification.drop, 0)).toThrow();
          // In-memory state must stay `'waiting'` and zero `ready` events must have been emitted.
          expect(verification.part.state).toBe('waiting');
          expect(verification.part.readyAt).toBeUndefined();
          expect(events.filter((item) => item.kind === 'ready')).toHaveLength(0);
        } finally {
          chmodSync(dropDir, 0o700);
        }

        // Once disk is writable again, a normal retry PUT returns 201 and emits `ready` to Mac.
        expect(await put(putUrl, payload)).toBe(201);
        const readyEvents = events.filter((item) => item.kind === 'ready');
        expect(readyEvents).toHaveLength(1);
        expect(readyEvents[0]).toMatchObject({
          kind: 'ready',
          parcelId: 'persist-order',
          index: 0,
          bytes: partBytes,
        });
      } finally {
        unfollow();
      }
    },
  );

  test('closing TCP right after receiving all bytes logs no false download interrupted; mid-stream abort logs sentBytes and keeps part', async () => {
    const partBytes = 4 * 1024 * 1024;
    const { service } = await makeReceiver({ limitBytes: 16 * 1024 * 1024 });
    const events: ParcelFollowItem[] = [];
    const unfollow = service.store.follow('mac', (item) => events.push(item));
    const logs: Array<{ message: string; data?: Record<string, unknown> }> = [];
    const origError = console.error;
    console.error = (...args: unknown[]) => {
      const msg = args.find(
        (a): a is string => typeof a === 'string' && a.includes('[wire:parcels]'),
      );
      const obj = args.find(
        (a): a is Record<string, unknown> =>
          typeof a === 'object' && a !== null && !Array.isArray(a),
      );
      if (msg !== undefined) logs.push({ message: msg, data: obj });
    };

    try {
      const booked = mustReserve(
        service.store.reserve('mac', {
          parcelId: 'get-interrupt-log',
          parts: [{ index: 0, bytes: partBytes }],
          ttlSeconds: 3600,
        }),
      );
      const payload = randomBytes(partBytes);
      expect(await put(booked.parts[0]?.putUrl ?? '', payload)).toBe(201);
      const ready = events.find((item) => item.kind === 'ready');
      expect(ready?.kind).toBe('ready');
      const getUrl = ready?.kind === 'ready' ? ready.getUrl : '';

      // 1. Complete downloads that immediately destroy the TCP socket after reading the final byte
      //    must produce ZERO false `download interrupted` entries.
      for (let round = 0; round < 10; round++) {
        const downloaded = await new Promise<number>((resolve, reject) => {
          const req = httpRequest(
            getUrl,
            { method: 'GET', headers: { connection: 'close' } },
            (res) => {
              let got = 0;
              res.on('data', (chunk: Buffer) => {
                got += chunk.byteLength;
                if (got >= partBytes) {
                  req.destroy();
                  resolve(got);
                }
              });
              res.on('end', () => resolve(got));
            },
          );
          req.on('error', (err) => {
            if (req.destroyed) return;
            reject(err);
          });
          req.end();
        });
        expect(downloaded).toBe(partBytes);
      }
      await Bun.sleep(50);
      expect(
        logs.filter((entry) => entry.message.includes('download interrupted')),
      ).toHaveLength(0);

      // 2. Negative control: destroying the connection mid-download MUST log `download interrupted`
      //    with `sentBytes < expectedBytes` and keep the part intact on disk.
      await new Promise<void>((resolve) => {
        const req = httpRequest(
          getUrl,
          { method: 'GET', headers: { connection: 'close' } },
          (res) => {
            let got = 0;
            res.on('data', (chunk: Buffer) => {
              got += chunk.byteLength;
              if (got >= 32 * 1024) {
                req.destroy();
                resolve();
              }
            });
          },
        );
        req.on('error', () => resolve());
        req.end();
      });
      await until(
        () => logs.some((entry) => entry.message.includes('download interrupted')),
        5_000,
      );
      const interrupted = logs.find((entry) =>
        entry.message.includes('download interrupted'),
      );
      expect(interrupted?.data).toMatchObject({
        index: 0,
        expectedBytes: partBytes,
      });
      expect(typeof interrupted?.data?.sentBytes).toBe('number');
      expect(Number(interrupted?.data?.sentBytes)).toBeLessThan(partBytes);
      expect(existsSync(service.store.fileFor('mac', 'get-interrupt-log', 0))).toBe(true);
    } finally {
      console.error = origError;
      unfollow();
    }
  });
});
