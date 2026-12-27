import { existsSync, readFileSync, unlinkSync } from 'node:fs';
import type {
  EnrollmentArtifact,
  EnrollmentNodeRequest,
  EnrollmentSystemdSupervisor,
} from '../../packages/contracts/src/enrollment/request.ts';
import {
  requestedInstallation,
  type Supervision,
} from '../../packages/runtime/src/enrollment/installation.ts';
import { command } from '../../packages/runtime/src/enrollment/native.ts';
import { unitFile } from '../../packages/runtime/src/enrollment/systemd.ts';
import { programOf } from '../../packages/runtime/src/systemd/service.ts';

/**
 * Systemd acceptance runs next to whatever the host already supervises — on a fleet node, the live
 * `stitchwire-agent.service`. Every installation a check makes therefore has its own unit name, and
 * cleanup removes a unit only when this run created it.
 */
export function checkSupervisor(
  artifact: EnrollmentArtifact,
): EnrollmentSystemdSupervisor {
  return {
    kind: 'systemd',
    scope: 'system',
    unit: `stitchwire-check-${crypto.randomUUID().slice(0, 8)}.service`,
    artifact,
  };
}

export function systemdOf(request: EnrollmentNodeRequest): EnrollmentSystemdSupervisor {
  if (request.supervisor.kind !== 'systemd')
    throw new Error('a systemd check needs a systemd request');
  return request.supervisor;
}

function supervisionOf(request: EnrollmentNodeRequest): Supervision {
  const installation = requestedInstallation(request);
  if (installation === null) throw new Error('a systemd check needs a systemd request');
  return installation.supervision;
}

/** The file the service of a request starts: the installed program under the name of its process. */
export function startedProgram(request: EnrollmentNodeRequest): string {
  const { destination, unit } = supervisionOf(request);
  return programOf(destination, unit, 'agent');
}

/** The unit this run may remove: absent before it, and the file it leaves is the one enrollment wrote. */
export function ownedUnit(request: EnrollmentNodeRequest) {
  const supervision = supervisionOf(request);
  const file = unitFile(supervision);
  const before = existsSync(file) ? readFileSync(file) : null;
  return {
    name: supervision.unit,
    file,
    async remove(): Promise<void> {
      if (before !== null || !existsSync(file)) return;
      await command('/usr/bin/systemctl', ['disable', '--now', supervision.unit]);
      unlinkSync(file);
      await command('/usr/bin/systemctl', ['daemon-reload']);
      await command('/usr/bin/systemctl', ['reset-failed', supervision.unit]);
    },
  };
}

export async function mainPidOf(serviceUnit: string): Promise<string> {
  return (
    await command('/usr/bin/systemctl', [
      'show',
      serviceUnit,
      '--property',
      'MainPID',
      '--value',
    ])
  ).text;
}
