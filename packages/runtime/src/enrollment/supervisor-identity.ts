import {
  createDefaultProcessIdentityAdapter,
  type ProcessIdentityAdapter,
  verifySupervisedProcess,
} from 'stitchkit/service-host';
import type { EnrollmentNodeRequest } from '../../../contracts/src/enrollment/request.ts';
import { programOf } from '../systemd/service.ts';
import { codedCause, EnrollmentError } from './failure.ts';
import { keptSupervision, type Supervision } from './installation.ts';
import { checkUnit } from './systemd.ts';

/**
 * Whether this machine can say who owns a Unix door at all. StitchKit reads that from iproute2 `ss`, which a
 * minimal system lacks; no later observation brings it, so the answer is final and precedes every change.
 * An abstract name nobody listens on makes the reading without needing a door.
 */
export async function checkDoorInspection(
  adapter: Pick<
    ProcessIdentityAdapter,
    'readSocketInodesAtPath'
  > = createDefaultProcessIdentityAdapter(),
): Promise<void> {
  try {
    await adapter.readSocketInodesAtPath('@stitchwire-enrollment');
  } catch (cause) {
    throw new EnrollmentError('supervisor-failed', {
      cause: codedCause('SS_UNAVAILABLE', cause),
    });
  }
}

/**
 * Which installation manages this node's agent, measured by the record an earlier enrollment left
 * for this config; `null` when enrollment never installed one. The live unit must own this exact
 * Unix door: another healthy agent cannot certify its launch.
 */
export async function supervisorIdentity(
  request: EnrollmentNodeRequest,
): Promise<Supervision | null> {
  const supervision = keptSupervision(request.config);
  if (supervision === null) return null;
  const { installed, pid } = await checkUnit(request, supervision);
  if (!installed) throw new EnrollmentError('runtime-conflict');
  if (pid === null) throw new EnrollmentError('supervisor-failed');
  try {
    const program = programOf(supervision.destination, supervision.unit, 'agent');
    const observed = await verifySupervisedProcess({
      pid,
      expectedExe: program,
      expectedArgv: [program, 'agent', '--config', request.config],
      socketPath: request.agentSocket,
    });
    if (observed.status === 'runtime-unavailable')
      throw new EnrollmentError(observed.status, {
        cause: observed.cause ?? observed.reason,
      });
    if (observed.status !== 'verified')
      throw new EnrollmentError(observed.status, { cause: observed.reason });
    // The measured process still has to be the manager's current owner after inspecting its door.
    if ((await checkUnit(request, supervision)).pid !== pid)
      throw new EnrollmentError('runtime-conflict');
    return supervision;
  } catch (cause) {
    if (cause instanceof EnrollmentError) throw cause;
    throw new EnrollmentError('runtime-conflict', { cause });
  }
}
