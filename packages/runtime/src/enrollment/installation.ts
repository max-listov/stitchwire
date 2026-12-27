import { existsSync } from 'node:fs';
import { join } from 'node:path';
import { z } from 'zod';
import {
  type EnrollmentArtifact,
  type EnrollmentNodeRequest,
  EnrollmentPathSchema,
  EnrollmentUnitSchema,
} from '../../../contracts/src/enrollment/request.ts';
import { Sha256Schema } from '../../../contracts/src/protocol/paths.ts';
import { unitNameOf } from '../systemd/service.ts';
import { EnrollmentError } from './failure.ts';
import { ENROLLMENT_REQUEST_BYTES, readValue, writePrivate } from './files.ts';
import { enrollmentRoot } from './journal.ts';

/**
 * The installation enrollment made for one configuration: its reservation and later its evidence. Up
 * to 0.67 it also named a Bun and the digest of the unit; both are read over, because an update of
 * the node changes them.
 */
const InstallationRecordSchema = z.object({
  v: z.literal(1),
  scope: z.enum(['system', 'user']),
  unit: EnrollmentUnitSchema,
  destination: EnrollmentPathSchema,
  sha256: Sha256Schema,
});

/** Which unit runs which program, in which scope. */
export type Supervision = Omit<z.infer<typeof InstallationRecordSchema>, 'v' | 'sha256'>;

/** A supervised installation a request asks for, resolved once: every later step reads these facts. */
export type Installation = {
  supervision: Supervision;
  artifact: EnrollmentArtifact;
};

function recordFile(config: string): string {
  return join(enrollmentRoot(config), 'runtime.json');
}

/** Null for an existing agent: enrollment installs nothing and supervises nothing for it. */
export function requestedInstallation(
  request: EnrollmentNodeRequest,
): Installation | null {
  const { supervisor } = request;
  if (supervisor.kind === 'existing') return null;
  const { artifact, scope, unit = unitNameOf('agent') } = supervisor;
  return {
    supervision: { scope, unit, destination: artifact.destination },
    artifact,
  };
}

/** The supervision enrollment once installed for this config, whatever the current request asks. */
export function keptSupervision(config: string): Supervision | null {
  const file = recordFile(config);
  if (!existsSync(file)) return null;
  const {
    v: _version,
    sha256: _installed,
    ...supervision
  } = readValue(file, InstallationRecordSchema, ENROLLMENT_REQUEST_BYTES);
  return supervision;
}

/**
 * One node has one supervisor: a second owner cannot install another service on its socket. A
 * record that differs from the request is a conflict; `reserved` says whether this exact
 * installation holds the configuration.
 */
export function installationReserved(
  config: string,
  installation: Installation,
): boolean {
  const file = recordFile(config);
  if (!existsSync(file)) return false;
  // Both sides in the schema's own key order: the comparison is of values, never of spellings.
  const wanted = InstallationRecordSchema.parse({
    v: 1,
    ...installation.supervision,
    sha256: installation.artifact.sha256,
  });
  if (
    JSON.stringify(
      readValue(file, InstallationRecordSchema, ENROLLMENT_REQUEST_BYTES),
    ) !== JSON.stringify(wanted)
  )
    throw new EnrollmentError('runtime-conflict');
  return true;
}

/** Reserve the installation before the configuration it will run is born. */
export function reserveInstallation(config: string, installation: Installation): void {
  if (installationReserved(config, installation)) return;
  writePrivate(
    recordFile(config),
    InstallationRecordSchema.parse({
      v: 1,
      ...installation.supervision,
      sha256: installation.artifact.sha256,
    }),
  );
}
