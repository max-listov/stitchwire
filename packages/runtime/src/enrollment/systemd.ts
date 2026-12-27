/**
 * The installation of an enrollment as a service of its host. It is the same service that
 * `stitchwire service` installs and later updates, so an update never turns it into a stranger;
 * enrollment adds only which refusal each failure is.
 */

import { readFileSync } from 'node:fs';
import { homedir } from 'node:os';
import { dirname, join } from 'node:path';
import { SystemdUnitError } from 'stitchkit/service-host';
import type { EnrollmentNodeRequest } from '../../../contracts/src/enrollment/request.ts';
import type { Half, HalfStatus } from '../service/half.ts';
import {
  createSystemdHalf,
  describeUnit,
  newUnit,
  unitDirectory,
} from '../systemd/service.ts';
import { EnrollmentError } from './failure.ts';
import type { Supervision } from './installation.ts';

/** What of a request the service of its node depends on. */
type ServedNode = Pick<
  EnrollmentNodeRequest,
  'config' | 'agentSocket' | 'expectedVersion'
>;

/** A unit of this name that is somebody else's: from another place, or with another program or command. */
const FOREIGN = new Set(['FOREIGN_FRAGMENT', 'FOREIGN_DROP_IN', 'FOREIGN_OWNER']);

export function unitFile({ scope, unit }: Pick<Supervision, 'scope' | 'unit'>): string {
  return join(unitDirectory(scope, homedir()), unit);
}

function serviceOf(
  node: ServedNode,
  { scope, unit, destination }: Supervision,
  version = node.expectedVersion,
): Half {
  return createSystemdHalf(
    newUnit('agent', {
      ...{ scope, unit, config: node.config },
      stateDir: dirname(node.agentSocket),
    }),
    { program: destination, version },
  );
}

async function refusing<T>(work: () => Promise<T>): Promise<T> {
  try {
    return await work();
  } catch (cause) {
    if (cause instanceof EnrollmentError) throw cause;
    throw new EnrollmentError(
      cause instanceof SystemdUnitError && FOREIGN.has(cause.code)
        ? 'runtime-conflict'
        : 'supervisor-failed',
      { cause },
    );
  }
}

/**
 * The unit of this name is absent, or it runs this program with this configuration. Anything else is
 * refused before a write: a mask, a vendor unit or a drop-in with a command of its own would run what
 * enrollment never installed. Other settings in a drop-in are the owner's.
 */
export function checkUnit(
  node: ServedNode,
  supervision: Supervision,
): Promise<HalfStatus> {
  return refusing(async () => {
    const status = await serviceOf(node, supervision).status();
    if (status.installed) {
      const { scope, unit, destination } = supervision;
      const text = readFileSync(unitFile(supervision), 'utf8');
      const standing = describeUnit(text, { scope, unit }, destination);
      if (standing?.role !== 'agent' || standing.config !== node.config)
        throw new EnrollmentError('runtime-conflict');
    }
    return status;
  });
}

/**
 * Installs the service and waits until it answers as `version`, the one its program gives itself: a build
 * of the requested release never answers with the bare release. Repeated, it changes and restarts nothing.
 */
export async function installUnit(
  node: ServedNode,
  supervision: Supervision,
  version: string,
): Promise<void> {
  await checkUnit(node, supervision);
  await refusing(() => serviceOf(node, supervision, version).install());
}
