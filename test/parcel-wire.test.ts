import { afterEach, describe, expect, setDefaultTimeout, test } from 'bun:test';
import { createHash, randomBytes } from 'node:crypto';
import {
  mkdirSync,
  mkdtempSync,
  readdirSync,
  readFileSync,
  rmSync,
  statSync,
  writeFileSync,
} from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import type { z } from 'zod';
import {
  createFileTransferClient,
  createServiceFetch,
  createWireClient,
} from '../packages/client/src/index.ts';
import {
  PARCEL_SERVICE,
  type ParcelFollowItem,
  ParcelFollowItemSchema,
  ParcelRefusalSchema,
  ParcelReleaseOutputSchema,
  ParcelReserveOutputSchema,
  parcelDescriptor,
} from '../packages/contracts/src/parcels/contracts.ts';
import { ServiceDeclarationSchema } from '../packages/contracts/src/service/declaration.ts';
import { startBroker } from '../packages/runtime/src/broker/runtime.ts';
import { BrokerConfigSchema } from '../packages/runtime/src/config/broker.ts';
import { sha256 } from '../packages/runtime/src/config/io.ts';
import { NodeConfigSchema } from '../packages/runtime/src/config/node.ts';
import { startAgent } from '../packages/runtime/src/node/agent-application.ts';
import {
  type ParcelServiceHandle,
  type ParcelServiceOptions,
  startParcelService,
} from '../packages/runtime/src/parcels/wire-service.ts';
import { freePort } from './support.ts';

setDefaultTimeout(30_000);

const PART = 8 * 1024 * 1024 + 16;
const RECEIVER = 'receiver';
const CALLER = 'caller';
const OTHER = 'other';

const cleanups: Array<() => unknown> = [];
afterEach(async () => {
  for (const cleanup of cleanups.splice(0).reverse()) {
    try {
      await cleanup();
    } catch {
      // Best-effort test cleanup.
    }
  }
});

const until = async (check: () => Promise<boolean> | boolean, timeoutMs = 10_000) => {
  const deadline = Date.now() + timeoutMs;
  while (!(await check())) {
    if (Date.now() > deadline) throw new Error('the condition did not come true');
    await Bun.sleep(10);
  }
};

const put = async (url: string | null | undefined, body: Buffer) =>
  (await fetch(url ?? 'none:', { method: 'PUT', body: new Uint8Array(body) })).status;

const digest = (bytes: Buffer) => createHash('sha256').update(bytes).digest('hex');

const booked = (answer: z.infer<typeof ParcelReserveOutputSchema>) => {
  if (answer.status !== 'reserved') throw new Error(answer.status);
  return answer;
};

async function startParcelWireStand(
  options: Omit<ParcelServiceOptions, 'dir' | 'keepFreeBytes'> & {
    keepFreeBytes?: number;
  } = {},
) {
  const dir = mkdtempSync(join(tmpdir(), 'wire-parcels-e2e-'));
  const doors = mkdtempSync(join(tmpdir(), 'wp-'));
  cleanups.push(() => rmSync(dir, { recursive: true, force: true }));
  cleanups.push(() => rmSync(doors, { recursive: true, force: true }));

  const socketPath = join(doors, 'parcels.sock');
  const servicesDir = join(dir, 'services.d');
  mkdirSync(servicesDir, { recursive: true, mode: 0o700 });
  const declarationPath = join(servicesDir, 'parcels.json');

  const startParcels = (portOverride?: number) =>
    startParcelService({
      dir,
      socketPath,
      declarationPath,
      callers: [CALLER, OTHER],
      keepFreeBytes: options.keepFreeBytes ?? 0,
      ...options,
      ...(portOverride === undefined ? {} : { port: portOverride }),
    });

  let receiver: ParcelServiceHandle = await startParcels();
  let receiverStopped = false;
  cleanups.push(async () => {
    if (!receiverStopped) await receiver.stop();
  });

  const brokerPort = freePort();
  const ids = [RECEIVER, CALLER, OTHER];
  const tokens = new Map(
    ids.map((id) => [id, `${crypto.randomUUID()}${crypto.randomUUID()}`]),
  );
  const tokenOf = (id: string) => tokens.get(id) ?? '';
  const broker = await startBroker(
    BrokerConfigSchema.parse({
      port: brokerPort,
      auditPath: join(dir, 'broker-audit.jsonl'),
      nodes: ids.map((id) => ({
        id,
        tokenSha256s: [sha256(tokenOf(id))],
        zone: 'inner',
      })),
      serviceNamespaces: { [RECEIVER]: ['stitchwire.'] },
    }),
  );
  cleanups.push(() => broker.stop());

  const socketOf = (id: string) => join(doors, `${id}.sock`);
  const agents = await Promise.all(
    ids.map((id) =>
      startAgent(
        NodeConfigSchema.parse({
          nodeId: id,
          serves: id === RECEIVER,
          agentSocket: socketOf(id),
          brokers: [
            { id: 'primary', url: `http://127.0.0.1:${brokerPort}`, token: tokenOf(id) },
          ],
          ...(id === RECEIVER
            ? {
                services: {
                  bindings: [],
                  grants: [],
                  namespaces: ['stitchwire.'],
                  descriptors: [],
                  dropInDir: servicesDir,
                },
              }
            : {}),
        }),
        undefined,
        undefined,
        { legacyAgentSocket: null },
      ),
    ),
  );
  cleanups.push(() => Promise.all(agents.map((a) => a.stop())));

  for (const id of ids) {
    const client = createWireClient({ socketPath: socketOf(id) });
    try {
      await until(async () => {
        const st = await client.status();
        if (!st.connected) return false;
        if (id === RECEIVER) {
          return st.services.declarations.lanes.some((l) => l.accepted > 0);
        }
        return st.nodes.some((n) => n.nodeId === RECEIVER && n.online);
      });
    } finally {
      client.close();
    }
  }

  const machine = (nodeSocketPath: string) => {
    const client = createWireClient({ socketPath: nodeSocketPath });
    cleanups.push(() => client.close());
    const base = 'http://parcels.local';
    const ask = createServiceFetch(client, {
      to: RECEIVER,
      baseUrl: base,
      descriptor: parcelDescriptor,
    });
    const post = (path: string, body: unknown, signal?: AbortSignal) =>
      ask(`${base}/parcel/${path}`, {
        method: 'POST',
        body: JSON.stringify(body),
        ...(signal && { signal }),
      });
    const read = async <T>(answer: Promise<Response>, schema: z.ZodType<T>) =>
      schema.parse(await (await answer).json());
    const files = createFileTransferClient(client, {
      to: RECEIVER,
      service: PARCEL_SERVICE,
      operations: { download: 'parcel.take' },
    });
    return {
      post,
      reserve: (
        parcelId: string,
        parts: { index: number; bytes: number }[],
        ttlSeconds = 3600,
      ) =>
        read(post('reserve', { parcelId, parts, ttlSeconds }), ParcelReserveOutputSchema),
      release: (parcelId: string, indexes?: number[]) =>
        read(
          post('release', { parcelId, ...(indexes && { indexes }) }),
          ParcelReleaseOutputSchema,
        ),
      take: (parcelId: string, index: number) => {
        const destinationPath = join(dir, 'taken', crypto.randomUUID());
        return files
          .downloadFile({ request: { parcelId, index }, destinationPath })
          .then(() => readFileSync(destinationPath));
      },
      async follow() {
        const items: ParcelFollowItem[] = [];
        const stop = new AbortController();
        cleanups.push(() => stop.abort());
        const answer = await post('follow', {}, stop.signal);
        const text = new TextDecoder();
        void (async () => {
          let rest = '';
          for await (const chunk of answer.body ?? []) {
            const lines = (rest + text.decode(chunk, { stream: true })).split('\n');
            rest = lines.pop() ?? '';
            for (const line of lines)
              items.push(ParcelFollowItemSchema.parse(JSON.parse(line)));
          }
        })().catch(() => {
          // Stream aborts intentionally during test cleanup.
        });
        await until(() => items.length > 0);
        return { items, stop: () => stop.abort() };
      },
    };
  };

  const partFiles = () =>
    readdirSync(receiver.store.root, { recursive: true })
      .map(String)
      .filter((name) => name.includes('/') && !name.endsWith('/meta.json'));

  const restartReceiver = async () => {
    const port = receiver.port;
    await receiver.stop();
    receiverStopped = true;
    receiver = await startParcels(port);
    receiverStopped = false;
    return receiver;
  };

  return {
    dir,
    declarationPath,
    get receiver() {
      return receiver;
    },
    restartReceiver,
    files: partFiles,
    mac: machine(socketOf(CALLER)),
    other: machine(socketOf(OTHER)),
  };
}

describe('stitchwire.parcels over real broker, agents, and drop-in declaration', () => {
  test('a machine books, hears of each part, takes it whole and leaves nothing behind', async () => {
    const { mac, files } = await startParcelWireStand();
    const feed = await mac.follow();
    expect(feed.items[0]).toMatchObject({ kind: 'state', parcels: [] });
    const bodies = [randomBytes(PART), randomBytes(1000)];
    const sizes = bodies.map((body, index) => ({ index, bytes: body.byteLength }));
    const { parts } = booked(await mac.reserve('video', sizes));
    await expect(mac.take('video', 1)).rejects.toMatchObject({ code: 'unavailable' });
    for (const index of [1, 0]) {
      expect(await put(parts[index]?.putUrl, bodies[index] ?? Buffer.alloc(0))).toBe(201);
      await until(() =>
        feed.items.some((item) => item.kind === 'ready' && item.index === index),
      );
      const ready = feed.items.find(
        (item): item is Extract<ParcelFollowItem, { kind: 'ready' }> =>
          item.kind === 'ready' && item.index === index,
      );
      expect(ready?.getUrl).toBeTruthy();
      // Primary path: fetch directly over HTTPS/HTTP `getUrl` without touching the wire lane.
      const direct = await fetch(ready?.getUrl ?? '');
      expect(direct.status).toBe(200);
      expect(direct.headers.get('cache-control')).toBe('no-store');
      expect(direct.headers.get('content-length')).toBe(String(sizes[index]?.bytes ?? 0));
      expect(digest(Buffer.from(await direct.arrayBuffer()))).toBe(
        digest(bodies[index] ?? Buffer.alloc(0)),
      );
      // Fallback path: `parcel.take` over the wire still delivers the exact bytes.
      expect(digest(await mac.take('video', index))).toBe(
        digest(bodies[index] ?? Buffer.alloc(0)),
      );
      await mac.release('video', [index]);
      await expect(mac.take('video', index)).rejects.toMatchObject({
        code: 'unavailable',
      });
    }
    expect(files()).toEqual([]);
    await mac.release('video');
  });

  test('the same booking again resumes: states are kept, addresses given before still work', async () => {
    const { mac } = await startParcelWireStand();
    const sizes = [0, 1, 2].map((index) => ({ index, bytes: 1000 }));
    const first = booked(await mac.reserve('video', sizes));
    await put(first.parts[0]?.putUrl, randomBytes(1000));
    await put(first.parts[1]?.putUrl, randomBytes(1000));
    await mac.release('video', [0]);
    await Bun.sleep(5);
    const again = booked(await mac.reserve('video', sizes, 7200));
    expect(again.parts.map((part) => part.state)).toEqual([
      'released',
      'ready',
      'waiting',
    ]);
    expect(again.parts.map((part) => part.putUrl === null)).toEqual([true, true, false]);
    expect(Date.parse(again.expiresAt)).toBeGreaterThan(Date.parse(first.expiresAt));
    expect(await put(first.parts[2]?.putUrl, randomBytes(1000))).toBe(201);

    const other = await mac.post('reserve', {
      parcelId: 'video',
      parts: [{ index: 0, bytes: 999 }],
      ttlSeconds: 3600,
    });
    expect([other.status, ParcelRefusalSchema.parse(await other.json()).error]).toEqual([
      409,
      'different-parts',
    ]);

    const { items } = await mac.follow();
    expect(items[0]).toMatchObject({
      kind: 'state',
      parcels: [
        {
          parcelId: 'video',
          parts: [{ state: 'released' }, { state: 'ready' }, { state: 'ready' }],
        },
      ],
    });
  });

  test('no room: nothing is booked, the feed tells only the refused node, and too much is refused at once', async () => {
    const { mac, other } = await startParcelWireStand({ limitBytes: 2000 });
    const feed = await mac.follow();
    const bystander = await other.follow();
    const two = [0, 1].map((index) => ({ index, bytes: 1000 }));
    booked(await other.reserve('hers', two));
    expect(await mac.reserve('mine', [{ index: 0, bytes: 1000 }])).toEqual({
      status: 'no-room',
      freeBytes: 0,
      limitBytes: 2000,
    });
    await other.release('hers');
    await until(() => feed.items.some((item) => item.kind === 'room'));
    booked(await mac.reserve('mine', [{ index: 0, bytes: 1000 }]));
    expect(bystander.items).toHaveLength(1);
    const large = await mac.post('reserve', {
      parcelId: 'large',
      parts: [{ index: 0, bytes: 3000 }],
      ttlSeconds: 3600,
    });
    expect([large.status, ParcelRefusalSchema.parse(await large.json()).error]).toEqual([
      413,
      'too-large',
    ]);
  });

  test('another machine neither sees, takes nor releases a parcel', async () => {
    const { mac, other, files } = await startParcelWireStand();
    const { parts } = booked(await mac.reserve('video', [{ index: 7, bytes: 1000 }]));
    expect(await put(parts[0]?.putUrl, randomBytes(1000))).toBe(201);
    await expect(other.take('video', 7)).rejects.toThrow();
    await other.release('video');
    expect((await other.follow()).items[0]).toMatchObject({ parcels: [] });
    expect(files()).toHaveLength(1);
    expect((await mac.take('video', 7)).byteLength).toBe(1000);
  });

  test('an abandoned parcel expires with a word to its machine, and its address stops working', async () => {
    const { mac, files } = await startParcelWireStand({ ttlMs: 400 });
    const feed = await mac.follow();
    const { parts } = booked(
      await mac.reserve('video', [
        { index: 0, bytes: 1000 },
        { index: 1, bytes: 1000 },
      ]),
    );
    expect(await put(parts[0]?.putUrl, randomBytes(1000))).toBe(201);
    await until(() => feed.items.some((item) => item.kind === 'expired'));
    expect(files()).toEqual([]);
    expect(await put(parts[1]?.putUrl, randomBytes(1000))).toBe(404);
  });

  test('restart mid-parcel preserves ready parts, keeps earlier putUrl valid, and cleans stray .partial files', async () => {
    const stand = await startParcelWireStand();
    const { mac, files } = stand;
    const part1Body = randomBytes(4096);
    const part2Body = randomBytes(4096);
    const sizes = [0, 1, 2].map((index) => ({ index, bytes: 4096 }));
    const res = booked(await mac.reserve('survive-restart', sizes));

    expect(await put(res.parts[0]?.putUrl, randomBytes(4096))).toBe(201);
    await mac.release('survive-restart', [0]);
    expect(await put(res.parts[1]?.putUrl, part1Body)).toBe(201);

    // Plant a stray `.partial` inside the active drop directory before restarting.
    const dropDir = join(
      stand.receiver.store.root,
      readdirSync(stand.receiver.store.root)[0] ?? '',
    );
    writeFileSync(join(dropDir, '2.abandoned.partial'), 'half');

    await stand.restartReceiver();

    // Stray `.partial` is gone, only verified part 1 remains on disk.
    expect(files()).toHaveLength(1);

    // Fresh follow immediately reports the persisted state with `getUrl` only for ready parts.
    const feed = await mac.follow();
    const stateItem = feed.items[0];
    const part1GetUrl =
      stateItem?.kind === 'state'
        ? stateItem.parcels[0]?.parts.find((p) => p.index === 1)?.getUrl
        : null;
    expect(part1GetUrl).toContain('/parcels/');
    expect(feed.items[0]).toMatchObject({
      kind: 'state',
      parcels: [
        {
          parcelId: 'survive-restart',
          parts: [
            { index: 0, state: 'released', getUrl: null },
            { index: 1, state: 'ready', getUrl: part1GetUrl },
            { index: 2, state: 'waiting', getUrl: null },
          ],
        },
      ],
    });

    // Previously uploaded part 1 is downloadable both via `getUrl` and via `parcel.take`.
    expect(
      digest(Buffer.from(await (await fetch(part1GetUrl ?? '')).arrayBuffer())),
    ).toBe(digest(part1Body));
    expect(digest(await mac.take('survive-restart', 1))).toBe(digest(part1Body));

    // Pre-restart putUrl for part 2 STILL works (same persisted 0600 secret) and triggers `ready`.
    expect(await put(res.parts[2]?.putUrl, part2Body)).toBe(201);
    await until(() =>
      feed.items.some((item) => item.kind === 'ready' && item.index === 2),
    );
    expect(digest(await mac.take('survive-restart', 2))).toBe(digest(part2Body));
    await mac.release('survive-restart');
    expect(files()).toEqual([]);
  });

  test('untaken ready part expires the parcel after untakenMs, while unreceived parcels live by reserve ttl', async () => {
    const { mac, files } = await startParcelWireStand({
      ttlMs: 60_000,
      untakenMs: 350,
    });
    const feed = await mac.follow();
    const res = booked(
      await mac.reserve('untaken-case', [
        { index: 0, bytes: 2048 },
        { index: 1, bytes: 2048 },
      ]),
    );

    // Waiting addresses with zero uploaded parts stay alive past untakenMs (iOS background upload may arrive later).
    await Bun.sleep(450);
    expect(feed.items.some((item) => item.kind === 'expired')).toBe(false);

    // Upload part 0 and do NOT release it: untakenMs expires the entire parcel and wipes disk.
    expect(await put(res.parts[0]?.putUrl, randomBytes(2048))).toBe(201);
    await until(() =>
      feed.items.some(
        (item) => item.kind === 'expired' && item.parcelId === 'untaken-case',
      ),
    );
    expect(files()).toEqual([]);
    expect(await put(res.parts[1]?.putUrl, randomBytes(2048))).toBe(404);
  });

  test('CLI `stitchwire parcels --config` starts standalone, writes 0600 declaration, serves a call, and exits cleanly on SIGTERM', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'wire-parcels-cli-'));
    const doors = mkdtempSync(join(tmpdir(), 'wpc-'));
    cleanups.push(() => rmSync(dir, { recursive: true, force: true }));
    cleanups.push(() => rmSync(doors, { recursive: true, force: true }));

    const httpPort = freePort();
    const socketPath = join(doors, 'parcels.sock');
    const declarationPath = join(dir, 'services.d', 'parcels.json');
    const configPath = join(dir, 'parcels-config.json');
    writeFileSync(
      configPath,
      JSON.stringify({
        host: '127.0.0.1',
        port: httpPort,
        publicBaseUrl: `http://127.0.0.1:${httpPort}`,
        dir: join(dir, 'state'),
        socketPath,
        declarationPath,
        callers: ['mac'],
        limitBytes: 10 * 1024 * 1024,
        keepFreeBytes: 0,
      }),
      { mode: 0o600 },
    );

    const cli = join(import.meta.dir, '../packages/runtime/src/cli/main.ts');
    const child = Bun.spawn(['bun', cli, 'parcels', '--config', configPath], {
      stdout: 'pipe',
      stderr: 'pipe',
    });
    cleanups.push(async () => {
      if (child.exitCode === null) {
        child.kill('SIGTERM');
        await child.exited;
      }
    });

    await until(() => {
      try {
        return statSync(declarationPath).isFile() && statSync(socketPath).isSocket();
      } catch {
        return false;
      }
    });

    expect(statSync(declarationPath).mode & 0o777).toBe(0o600);
    expect(statSync(join(dir, 'state', 'secret')).mode & 0o777).toBe(0o600);
    expect(statSync(join(dir, 'state', 'descriptor.json')).mode & 0o777).toBe(0o600);

    const decl = ServiceDeclarationSchema.parse(
      JSON.parse(readFileSync(declarationPath, 'utf8')),
    );
    expect(decl.binding.service).toBe(PARCEL_SERVICE);
    expect(decl.binding.socketPath).toBe(socketPath);
    expect(decl.devices).toBeUndefined();
    expect(decl.callers).toHaveLength(3);

    // DELETE on HTTP port returns 405, confirming loopback HTTP ingress is live and DELETE-free.
    expect(
      (await fetch(`http://127.0.0.1:${httpPort}/parcels/x/0`, { method: 'DELETE' }))
        .status,
    ).toBe(405);

    child.kill('SIGTERM');
    expect(await child.exited).toBe(0);

    // Logs must never contain the HMAC signing secret or signed URL query strings.
    const secretHex = readFileSync(join(dir, 'state', 'secret'), 'utf8').trim();
    const logs = `${await new Response(child.stdout).text()}\n${await new Response(child.stderr).text()}`;
    expect(logs).not.toContain(secretHex);
    expect(logs).not.toContain('sig=');
  });
});
