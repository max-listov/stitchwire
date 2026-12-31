import { describe, expect, test } from 'bun:test';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import rootManifest from '../package.json' with { type: 'json' };
import {
  classifyWireFailure,
  extractWireClientError,
  extractWireServiceError,
  WireClientError,
  WireServiceError,
  wireErrorCode,
} from '../packages/client/src/index.ts';
import { loadOnDemand } from '../packages/contracts/src/protocol/load-on-demand.ts';

const repoRoot = resolve(import.meta.dir, '..');

function resolveWorkspacePeer(spec: string): string {
  if (!spec.startsWith('file:')) return spec;
  return `file:${resolve(repoRoot, spec.slice('file:'.length))}`;
}

interface PublishedClientCopy {
  readonly WireServiceError: new (
    outcome: Record<string, unknown>,
    traceId?: string,
  ) => Error & { outcome: Record<string, unknown>; traceId?: string };
  readonly WireClientError: new (
    code: string,
    message: string,
    delivery: string,
    metadata?: Record<string, unknown>,
  ) => Error & { code: string; delivery: string; metadata: Record<string, unknown> };
}

function isPublishedClientCopy(mod: unknown): mod is PublishedClientCopy {
  if (typeof mod !== 'object' || mod === null) return false;
  return (
    typeof Reflect.get(mod, 'WireServiceError') === 'function' &&
    typeof Reflect.get(mod, 'WireClientError') === 'function'
  );
}

async function loadPublishedCopy(entryPath: string): Promise<PublishedClientCopy> {
  // load-on-demand: imports freshly installed published npm copies from an isolated temp directory.
  const loaded: unknown = await loadOnDemand(() => import(entryPath))();
  if (!isPublishedClientCopy(loaded)) {
    throw new Error(`Published copy at ${entryPath} did not export Wire error classes`);
  }
  return loaded;
}

describe('multi-copy SDK error recognition on real published @stitchwire/client 0.40.0 and 0.41.0', () => {
  test('recognizes real WireServiceError and WireClientError instances from 0.40.0 and 0.41.0 plus additive fields and unknown codes', async () => {
    const scratch = await mkdtemp(join(tmpdir(), 'wire-sdk-copies-'));
    try {
      await Bun.write(
        join(scratch, 'package.json'),
        JSON.stringify({
          name: 'wire-multi-copy-proof',
          private: true,
          type: 'module',
          dependencies: {
            'sdk-0-40': 'npm:@stitchwire/client@0.40.0',
            'sdk-0-41': 'npm:@stitchwire/client@0.41.0',
            stitchkit: resolveWorkspacePeer(rootManifest.dependencies.stitchkit),
            zod: rootManifest.dependencies.zod,
          },
        }),
      );
      const install = Bun.spawnSync(['bun', 'install', '--ignore-scripts'], {
        cwd: scratch,
        stdout: 'pipe',
        stderr: 'pipe',
      });
      if (install.exitCode !== 0) {
        throw new Error(
          `isolated install of published @stitchwire/client copies failed: ${install.stderr.toString()}`,
        );
      }

      const copies: Array<{
        readonly version: string;
        readonly mod: PublishedClientCopy;
      }> = [
        {
          version: '0.40.0',
          mod: await loadPublishedCopy(
            join(scratch, 'node_modules/sdk-0-40/dist/index.js'),
          ),
        },
        {
          version: '0.41.0',
          mod: await loadPublishedCopy(
            join(scratch, 'node_modules/sdk-0-41/dist/index.js'),
          ),
        },
      ];

      for (const { version, mod } of copies) {
        const traceId = crypto.randomUUID();
        const serviceErr = new mod.WireServiceError(
          {
            status: 'failure',
            code: 'offline',
            delivery: 'not-dispatched',
            retryAfterMs: null,
            refusal: 'none',
            transportCause: 'target-offline',
          },
          traceId,
        );
        // Negative control: must be a distinct class from this workspace's WireServiceError.
        expect(serviceErr instanceof WireServiceError).toBe(false);

        const wrappedService = new Error(`wrapped from ${version}`, {
          cause: serviceErr,
        });
        const extractedService = extractWireServiceError(wrappedService);
        expect<unknown>(extractedService).toBe(serviceErr);
        expect(extractedService?.refusal).toBe('none');
        expect(extractedService?.detail).toBeNull();
        expect(extractedService?.delivery).toBe('not-dispatched');
        expect(extractedService?.transportCause).toBe('target-offline');
        expect(wireErrorCode(wrappedService)).toEqual({
          source: 'service',
          code: 'offline',
        });
        expect(classifyWireFailure(wrappedService)).toEqual({
          source: 'service',
          code: 'offline',
          delivery: 'not-dispatched',
          permanence: 'transient',
          retry: 'safe',
          backpressure: false,
          side: 'target',
          retryAfterMs: null,
        });

        // Additive field from a newer SDK release on a real published error instance.
        const withExtraField = new mod.WireServiceError(
          {
            status: 'failure',
            code: 'capacity',
            delivery: 'not-dispatched',
            retryAfterMs: 1500,
            refusal: 'capacity',
            transportCause: null,
            futureField: 1,
          },
          traceId,
        );
        expect<unknown>(extractWireServiceError(withExtraField)).toBe(withExtraField);
        expect(classifyWireFailure(withExtraField)).toEqual({
          source: 'service',
          code: 'capacity',
          delivery: 'not-dispatched',
          permanence: 'transient',
          retry: 'safe',
          backpressure: true,
          side: 'target',
          retryAfterMs: 1500,
        });

        // Unknown future code on a real published error instance: recognized, delivery preserved, never safe.
        const withFutureCode = new mod.WireServiceError(
          {
            status: 'failure',
            code: 'future-region-lock',
            delivery: 'not-dispatched',
            retryAfterMs: null,
            refusal: 'none',
            transportCause: null,
            futureField: 1,
          },
          traceId,
        );
        expect<unknown>(extractWireServiceError(withFutureCode)).toBe(withFutureCode);
        expect(wireErrorCode(withFutureCode)).toEqual({
          source: 'service',
          code: 'future-region-lock',
        });
        const futureVerdict = classifyWireFailure(withFutureCode);
        expect(futureVerdict).toEqual({
          source: 'service',
          code: 'future-region-lock',
          delivery: 'not-dispatched',
          permanence: 'permanent',
          retry: 'do-not-retry',
          backpressure: false,
          side: 'target',
          retryAfterMs: null,
        });

        const clientErr = new mod.WireClientError(
          'unavailable',
          `agent down (${version})`,
          'not-sent',
          { traceId, futureMeta: true },
        );
        expect(clientErr instanceof WireClientError).toBe(false);

        const wrappedClient = new Error(`client wrapped from ${version}`, {
          cause: clientErr,
        });
        expect<unknown>(extractWireClientError(wrappedClient)).toBe(clientErr);
        expect(wireErrorCode(wrappedClient)).toEqual({
          source: 'client',
          code: 'unavailable',
        });
        expect(classifyWireFailure(wrappedClient)).toEqual({
          source: 'client',
          code: 'unavailable',
          delivery: 'not-dispatched',
          permanence: 'transient',
          retry: 'safe',
          backpressure: false,
          side: 'local-agent',
          retryAfterMs: null,
        });

        const clientUnknownDelivery = new mod.WireClientError(
          'timeout',
          `client timeout (${version})`,
          'unknown',
          { traceId },
        );
        expect(classifyWireFailure(clientUnknownDelivery)).toEqual({
          source: 'client',
          code: 'timeout',
          delivery: 'unknown',
          permanence: 'transient',
          retry: 'idempotent-only',
          backpressure: false,
          side: 'local-agent',
          retryAfterMs: null,
        });
      }
    } finally {
      await rm(scratch, { recursive: true, force: true });
    }
  });
});
