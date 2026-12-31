/**
 * One half of the wire, started again in place whenever its configuration file changes.
 *
 * Two writers change that file while the process runs: the fleet bundle rewrites its tables, and an
 * owner's installer adds a descriptor path. Neither restarts the service, so a new service file would
 * sit unread until the next unrelated restart. The file itself is the signal.
 *
 * The restart happens inside the process rather than by exiting and trusting a service manager: whether
 * one restarts a clean exit is a property of each machine's unit, and a fleet whose repair depends on
 * it repairs only the machines configured the lucky way. The order of a reload, the way back to the
 * configuration that ran and the signals are StitchKit's; what is ours is which file it is and what a
 * failure means.
 */

import { existsSync } from 'node:fs';
import { readRegularFileSync, watchFile } from 'stitchkit/files';
import { bindProcessSignals } from 'stitchkit/server';
import {
  type ConfigReloader,
  type ConfigSource,
  startConfigReloader,
} from 'stitchkit/service-host';
import type { InPlaceUpdateResult } from '../broker/config-update.ts';
import { MAX_CONFIG_FILE_BYTES, sha256 } from '../config/io.ts';
import type { SelfReload } from '../fleet/reconcile.ts';

/** Below the 25 seconds a supervisor gives the whole process before it kills it. */
const STOP_TIMEOUT_MS = 20_000;
/** Matches StitchKit's default update deadline; exceeding it falls back to a full replacement. */
const UPDATE_TIMEOUT_MS = 10_000;

type Half = { stop(): Promise<unknown> };

export type ReloadedOptions<C, H extends Half> = {
  what: string;
  path: string;
  /** Optional companion file (such as `settings.json`) whose changes also trigger a reload. */
  companionPath?: string;
  load: (bytes: Uint8Array, path: string) => C;
  /** With the file it was loaded from and the digest of its bytes, which the half reports as what it runs. */
  start: (
    config: C,
    reload: SelfReload,
    origin: { path: string; sha256: string },
  ) => Promise<H> | H;
  /**
   * Optional in-place update hook. Must return `'restart'` BEFORE mutating live state when full
   * replacement is needed; throwing or timing out triggers a full replacement by `startConfigReloader`.
   */
  update?: (
    handle: H,
    config: C,
    origin: { path: string; sha256: string },
    signal: AbortSignal,
  ) => InPlaceUpdateResult | Promise<InPlaceUpdateResult>;
  announce?: (config: C, handle: H) => void;
};

/** One reading of the file: what it says and the digest of the bytes that said it. */
type Loaded<C> = { config: C; sha256: string };

/** The file as snapshots: each is hashed and parsed from the same bytes, so a replace in between cannot skew them. */
function configSource<C>({
  path,
  companionPath,
  load,
}: Pick<ReloadedOptions<C, Half>, 'path' | 'companionPath' | 'load'>): ConfigSource<
  Loaded<C>
> {
  let seen: string | undefined;
  return {
    read() {
      let digest: string | undefined;
      try {
        const bytes = readRegularFileSync(path, { limit: MAX_CONFIG_FILE_BYTES });
        const configDigest = sha256(bytes);
        const companionDigest =
          companionPath !== undefined && existsSync(companionPath)
            ? sha256(readRegularFileSync(companionPath, { limit: MAX_CONFIG_FILE_BYTES }))
            : '';
        digest =
          companionDigest === ''
            ? configDigest
            : sha256(`${configDigest}:${companionDigest}`);
        if (digest === seen) return { state: 'unchanged' };
        const config = load(bytes, path);
        seen = digest;
        return { state: 'valid', config: { config, sha256: configDigest }, digest };
      } catch (error) {
        // Nothing runs yet, so there is nothing to keep: the start fails with its own reason.
        if (seen === undefined) throw error;
        const detail = error instanceof Error ? error.message : String(error);
        // A file that cannot be read has no bytes to name its edition by; the reason names it instead.
        return { state: 'invalid', detail, failureKey: digest ?? detail };
      }
    },
    watch(changed, failed) {
      const stopPrimary = watchFile(path, changed, {
        keepAlive: false,
        onError: failed,
      });
      const stopCompanion =
        companionPath === undefined
          ? undefined
          : watchFile(companionPath, changed, {
              keepAlive: false,
              onError: failed,
            });
      return () => {
        stopCompanion?.();
        stopPrimary();
      };
    },
  };
}

export function startReloaded<C, H extends Half>(
  options: ReloadedOptions<C, H>,
): Promise<ConfigReloader> {
  const { what, path, start, update, announce } = options;
  const log = (line: string) => console.error(`[wire] ${what} ${line}`);
  const reloader: Promise<ConfigReloader> = startConfigReloader<Loaded<C>, H>({
    source: configSource(options),
    async start({ config, sha256: digest }) {
      const reload = async () => (await reloader).triggerReload();
      const handle = await start(config, reload, { path, sha256: digest });
      announce?.(config, handle);
      return handle;
    },
    ...(update === undefined
      ? {}
      : {
          update: (handle, { next, signal }) =>
            update(handle, next.config, { path, sha256: next.sha256 }, signal),
          updateTimeoutMs: UPDATE_TIMEOUT_MS,
        }),
    async stop(handle) {
      try {
        await handle.stop();
      } catch (error) {
        // Half stopped, it serves nobody: the next one has to start all the same.
        log(`did not stop cleanly: ${String(error)}`);
      }
    },
    stopTimeoutMs: STOP_TIMEOUT_MS,
    onReload: () => log(`reloaded from ${path}`),
    onInvalidConfig: (detail) =>
      log(`reload refused, the running configuration stays: ${detail}`),
    onError({ phase, error }) {
      log(`${phase} failed: ${String(error)}`);
      // Neither the new configuration nor the one before it starts. A process that listens nowhere
      // looks alive to its supervisor, so it ends, and the supervisor begins again.
      if (phase === 'rollback') process.exit(1);
    },
  });
  return reloader;
}

/** `stitchwire broker` and `stitchwire agent`: until signalled. */
export async function runReloaded<C, H extends Half>(
  options: ReloadedOptions<C, H>,
): Promise<number> {
  await bindProcessSignals(await startReloaded(options)).promise;
  return 0;
}
