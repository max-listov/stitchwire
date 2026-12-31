import { mkdirSync, statSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { createServer } from 'stitchkit/server';
import {
  ParcelFollowInputSchema,
  type ParcelFollowItem,
  ParcelReleaseInputSchema,
  ParcelReserveInputSchema,
  ParcelTakeInputSchema,
  parcelDescriptor,
} from '../../../contracts/src/parcels/contracts.ts';
import type { NodeId } from '../../../contracts/src/protocol/identity.ts';
import {
  createFileStreamResponse,
  createServiceIngress,
  serviceCaller,
} from '../../../local-client/src/server.ts';
import { ensureStateDir } from '../config/io.ts';
import { buildParcelDeclaration } from '../config/parcels.ts';
import { writePrivateText } from '../config/private-file.ts';
import { startParcelHttpIngress } from './http-ingress.ts';
import { ParcelRefused, ParcelStore } from './store.ts';

export interface ParcelServiceOptions {
  readonly host?: string;
  readonly port?: number;
  /** External base URL for generated `putUrl`s; omitted only in local tests (falls back to HTTP ingress URL). */
  readonly publicBaseUrl?: string;
  readonly dir: string;
  readonly socketPath?: string;
  readonly declarationPath?: string;
  readonly callers?: readonly NodeId[];
  readonly limitBytes?: number;
  readonly keepFreeBytes?: number;
  readonly untakenMs?: number;
  readonly ttlMs?: number;
  readonly bodyIdleTimeoutMs?: number;
  readonly maxConcurrentUploads?: number;
  readonly now?: () => number;
  readonly diskFreeBytes?: () => number;
}

export interface ParcelServiceHandle {
  readonly url: string;
  readonly publicBaseUrl: string;
  readonly port: number;
  readonly socketPath: string;
  readonly descriptorPath: string;
  readonly declarationPath: string | undefined;
  readonly store: ParcelStore;
  stop(): Promise<void>;
}

const GIB = 1024 ** 3;
const HOUR_MS = 3_600_000;
const DAY_MS = 86_400_000;

function followResponse(
  store: ParcelStore,
  owner: string,
  signal: AbortSignal,
): Response {
  const encoder = new TextEncoder();
  let leave = () => {};
  let closed = false;
  return new Response(
    new ReadableStream<Uint8Array>({
      start(controller) {
        const push = (item: ParcelFollowItem) => {
          if (closed) return;
          try {
            controller.enqueue(encoder.encode(`${JSON.stringify(item)}\n`));
          } catch {
            closed = true;
            leave();
          }
        };
        leave = store.follow(owner, push);
        signal.addEventListener(
          'abort',
          () => {
            if (closed) return;
            closed = true;
            leave();
            try {
              controller.close();
            } catch {
              // Reader already closed the stream.
            }
          },
          { once: true },
        );
      },
      cancel() {
        closed = true;
        leave();
      },
    }),
    { headers: { 'content-type': 'application/x-ndjson' } },
  );
}

async function handleWireCall(store: ParcelStore, request: Request): Promise<Response> {
  const owner = serviceCaller({ req: request })?.caller;
  if (owner === undefined) return new Response(null, { status: 401 });
  const path = new URL(request.url).pathname;
  try {
    const input: unknown = await request.json();
    if (path === '/parcel/reserve') {
      return Response.json(store.reserve(owner, ParcelReserveInputSchema.parse(input)));
    }
    if (path === '/parcel/follow') {
      ParcelFollowInputSchema.parse(input);
      return followResponse(store, owner, request.signal);
    }
    if (path === '/parcel/take') {
      const { parcelId, index } = ParcelTakeInputSchema.parse(input);
      return await createFileStreamResponse(
        { path: store.fileFor(owner, parcelId, index) },
        {},
        { signal: request.signal },
      );
    }
    if (path === '/parcel/release') {
      const { parcelId, indexes } = ParcelReleaseInputSchema.parse(input);
      return Response.json(await store.release(owner, parcelId, indexes));
    }
    return Response.json(
      { error: 'invalid-request', detail: `unknown operation path ${path}` },
      { status: 404 },
    );
  } catch (error) {
    if (error instanceof ParcelRefused) {
      return Response.json(
        { error: error.error, detail: error.message },
        { status: error.status },
      );
    }
    return Response.json(
      { error: 'invalid-request', detail: String(error) },
      { status: 400 },
    );
  }
}

/**
 * Ensures the directory holding the Unix service socket exists with mode `0700`.
 * Wire agents refuse sockets in group- or world-accessible directories (`denied`/`policy`), so a
 * wider existing mode fails fast at startup with an actionable message instead of failing on calls.
 */
function ensurePrivateSocketDir(socketPath: string): void {
  const dir = dirname(socketPath);
  mkdirSync(dir, { recursive: true, mode: 0o700 });
  const stat = statSync(dir);
  if (!stat.isDirectory()) {
    throw new Error(`parcel socket directory ${dir} is not a directory`);
  }
  const mode = stat.mode & 0o777;
  if ((mode & 0o077) !== 0) {
    throw new Error(
      `parcel socket directory ${dir} has mode ${mode.toString(8).padStart(4, '0')}, wider than 0700 (wire agents refuse sockets in group/world-accessible directories): run chmod 0700 ${dir}`,
    );
  }
}

/**
 * Starts the standalone parcel receiver: loopback HTTP `PUT`/`GET` `/parcels/...` ingress +
 * Unix-socket `stitchwire.parcels` service ingress + descriptor/drop-in declaration files (`0600`).
 */
export async function startParcelService(
  options: ParcelServiceOptions,
): Promise<ParcelServiceHandle> {
  const host = options.host ?? '127.0.0.1';
  const port = options.port ?? 0;
  const socketPath = options.socketPath ?? join(options.dir, 'parcels.sock');
  const descriptorPath = join(options.dir, 'descriptor.json');

  ensurePrivateSocketDir(socketPath);

  const store = new ParcelStore({
    dir: options.dir,
    publicBaseUrl: options.publicBaseUrl ?? `http://${host}:${port}`,
    limitBytes: options.limitBytes ?? 4 * GIB,
    keepFreeBytes: options.keepFreeBytes ?? 5 * GIB,
    untakenMs: options.untakenMs ?? HOUR_MS,
    ttlMs: options.ttlMs ?? DAY_MS,
    ...(options.now === undefined ? {} : { now: options.now }),
    ...(options.diskFreeBytes === undefined
      ? {}
      : { diskFreeBytes: options.diskFreeBytes }),
  });

  const httpIngress = await startParcelHttpIngress(store, {
    host,
    port,
    bodyIdleTimeoutMs: options.bodyIdleTimeoutMs ?? 60_000,
    maxConcurrentUploads: options.maxConcurrentUploads ?? 16,
  });
  const effectivePublicBaseUrl = (options.publicBaseUrl ?? httpIngress.url).replace(
    /\/+$/,
    '',
  );
  store.setPublicBaseUrl(effectivePublicBaseUrl);

  writePrivateText(descriptorPath, `${JSON.stringify(parcelDescriptor, null, 2)}\n`);

  const ingress = createServiceIngress({
    descriptor: parcelDescriptor,
    handler: (request) => handleWireCall(store, request),
  });

  let unixServer: Awaited<ReturnType<typeof createServer>> | undefined;
  try {
    ensureStateDir(socketPath);
    unixServer = await createServer({
      unix: { path: socketPath, mode: 0o600 },
      rawRoutes: [
        {
          method: 'POST',
          path: '/invoke',
          serviceName: 'stitchwire-parcels',
          action: 'invoke',
          handler: (request, server) => ingress(request, server),
        },
      ],
    });
  } catch (error) {
    await httpIngress.stop();
    store.stop();
    throw error;
  }

  if (options.declarationPath !== undefined) {
    ensureStateDir(options.declarationPath);
    const declaration = buildParcelDeclaration({
      socketPath,
      descriptorPath,
      callers: options.callers ?? [],
    });
    writePrivateText(
      options.declarationPath,
      `${JSON.stringify(declaration, null, 2)}\n`,
    );
  }

  return {
    url: httpIngress.url,
    publicBaseUrl: effectivePublicBaseUrl,
    port: httpIngress.port,
    socketPath,
    descriptorPath,
    declarationPath: options.declarationPath,
    store,
    async stop(): Promise<void> {
      await Promise.all([httpIngress.stop(), unixServer?.shutdown()]);
      store.stop();
    },
  };
}
