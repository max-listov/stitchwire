import { parseJsonBytes } from 'stitchkit/files';
import { thisPlace } from '../../connect/place.ts';
import { connectStep } from '../../connect/steps.ts';
import { out, readStdinBytes } from '../io.ts';
import type { CliStepRecorder } from '../step-outcome.ts';

/** A signed manifest and the rights of an application. The bundle in it is held to one mebibyte. */
const REQUEST_BYTES = 2 * 1024 * 1024;

/**
 * `stitchwire connect --request -`: one step of `connectMachines` of `@stitchwire/client/connect`, which
 * runs it on each machine. One JSON result on stdout; exit 0 when the step was done and 2 when not.
 */
export async function runConnect(
  argv: string[],
  record?: CliStepRecorder,
): Promise<number> {
  const usable = argv.length === 2 && argv[0] === '--request' && argv[1] === '-';
  const request = usable
    ? await readStdinBytes(REQUEST_BYTES)
        .then(parseJsonBytes)
        .catch(() => null)
    : null;
  const result = await connectStep(request, thisPlace);
  await out(`${JSON.stringify(result)}\n`);
  if (result.step === 'refused') {
    record?.({ state: 'refused', code: 'CONNECT_REFUSED' });
    return 2;
  }
  record?.({ state: 'succeeded' });
  return 0;
}
