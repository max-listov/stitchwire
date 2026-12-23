import { lstatSync, mkdirSync } from 'node:fs';
import { dirname } from 'node:path';
import { readRegularFileSync } from 'stitchkit/files';
import {
  type EnrollmentArtifact,
  MAX_ENROLLMENT_ARTIFACT_BYTES,
  supportsBun,
} from '../../../contracts/src/enrollment/request.ts';
import { sha256 } from '../config/io.ts';
import { EnrollmentError } from './failure.ts';
import { readOwnedRegularFileSync, writeOnce } from './files.ts';
import type { Installation } from './installation.ts';
import { command } from './native.ts';

const INSTALLED_ARTIFACT_MODE = 0o700;

export function fileDigest(path: string): string {
  return sha256(readRegularFileSync(path, { limit: MAX_ENROLLMENT_ARTIFACT_BYTES }));
}

function installedArtifactDigest(path: string): string {
  return sha256(
    readOwnedRegularFileSync(
      path,
      INSTALLED_ARTIFACT_MODE,
      MAX_ENROLLMENT_ARTIFACT_BYTES,
    ),
  );
}

/**
 * Select and verify the runtime file preflight will execute: when `destination` already exists
 * (including a dangling symlink or directory), verify it in place as an installed `0700` regular
 * file matching `sha256` without requiring `source`; otherwise verify `source` (`fileDigest`),
 * which may carry a distribution mode such as `0755`.
 */
export function verifyArtifactPath(artifact: EnrollmentArtifact): string {
  try {
    if (lstatSync(artifact.destination, { throwIfNoEntry: false }) !== undefined) {
      if (installedArtifactDigest(artifact.destination) !== artifact.sha256)
        throw new EnrollmentError('artifact-mismatch');
      return artifact.destination;
    }
    if (fileDigest(artifact.source) !== artifact.sha256)
      throw new EnrollmentError('artifact-mismatch');
    return artifact.source;
  } catch (cause) {
    if (cause instanceof EnrollmentError) throw cause;
    throw new EnrollmentError('artifact-mismatch', { cause });
  }
}

/**
 * The delivered runtime is the requested bytes, runs under a supported Bun and reports the fleet's
 * exact version. These facts do not change while one operation waits, so they are measured once.
 */
export async function checkArtifact(
  installation: Installation,
  expectedVersion: string,
): Promise<void> {
  if (process.platform !== 'linux') throw new EnrollmentError('supervisor-failed');
  const { artifact, supervision } = installation;
  try {
    const bun = await command(supervision.bun, ['--version']);
    if (bun.code !== 0 || !supportsBun(bun.text))
      throw new EnrollmentError('version-mismatch');
    const source = verifyArtifactPath(artifact);
    const version = await command(supervision.bun, [source, '--version']);
    if (version.code !== 0 || version.text !== expectedVersion)
      throw new EnrollmentError('version-mismatch');
  } catch (cause) {
    if (cause instanceof EnrollmentError) throw cause;
    throw new EnrollmentError('artifact-mismatch', { cause });
  }
}

/**
 * Copy the runtime into place once; an interrupted copy resumes only on an existing `0700` regular
 * file with identical bytes.
 */
export function installArtifact(artifact: EnrollmentArtifact): void {
  try {
    if (lstatSync(artifact.destination, { throwIfNoEntry: false }) === undefined) {
      const bytes = readRegularFileSync(artifact.source, {
        limit: MAX_ENROLLMENT_ARTIFACT_BYTES,
      });
      if (sha256(bytes) !== artifact.sha256)
        throw new EnrollmentError('artifact-mismatch');
      mkdirSync(dirname(artifact.destination), { recursive: true, mode: 0o700 });
      writeOnce(artifact.destination, bytes, INSTALLED_ARTIFACT_MODE);
    }
    if (installedArtifactDigest(artifact.destination) !== artifact.sha256)
      throw new EnrollmentError('artifact-mismatch');
  } catch (cause) {
    if (cause instanceof EnrollmentError) throw cause;
    throw new EnrollmentError('artifact-mismatch', { cause });
  }
}
