import { readFileSync } from 'node:fs';
import { parseParcelsConfigBytes } from '../../config/parcels.ts';
import { wireLogger } from '../../logger.ts';
import { startParcelService } from '../../parcels/wire-service.ts';
import { flagValue } from '../configuration.ts';
import { fail } from '../io.ts';

const USAGE = 'usage: stitchwire parcels --config <path>';

/** `stitchwire parcels --config <path>`: run the standalone parcel receiver until signalled. */
export async function runParcels(argv: string[]): Promise<number> {
  const configPath = flagValue(argv, '--config');
  if (configPath === undefined) fail(USAGE);

  let raw: Buffer;
  try {
    raw = readFileSync(configPath);
  } catch (error) {
    fail(
      `cannot read parcels config ${configPath}: ${error instanceof Error ? error.message : String(error)}`,
    );
  }
  let config: ReturnType<typeof parseParcelsConfigBytes>;
  try {
    config = parseParcelsConfigBytes(raw, configPath);
  } catch (error) {
    fail(error instanceof Error ? error.message : String(error));
  }

  const handle = await startParcelService(config);
  wireLogger.info('[wire:parcels] parcel receiver started', {
    listen: handle.url,
    socketPath: handle.socketPath,
    descriptorPath: handle.descriptorPath,
    ...(handle.declarationPath === undefined
      ? {}
      : { declarationPath: handle.declarationPath }),
    limitBytes: config.limitBytes,
    keepFreeBytes: config.keepFreeBytes,
    untakenMs: config.untakenMs,
    maxConcurrentUploads: config.maxConcurrentUploads,
  });
  console.error(
    `[wire:parcels] listening on ${handle.url}, wire service at ${handle.socketPath}`,
  );

  await new Promise<void>((resolve) => {
    let stopping = false;
    const shutdown = () => {
      if (stopping) return;
      stopping = true;
      void handle.stop().finally(resolve);
    };
    process.once('SIGINT', shutdown);
    process.once('SIGTERM', shutdown);
  });
  return 0;
}
