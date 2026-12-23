/**
 * Shared bounded `--version` probe for release candidate packing and release smoke.
 *
 * Runs the artifact directly (not via `bun`, so standalone binaries and `#!/bin/sh` synthetic
 * fixtures behave identically) with explicit deadline and combined output bounds so a hung or
 * noisy artifact terminates cleanly and surfaces bounded diagnostic context.
 */

import { basename } from 'node:path';
import { NativeCommandError } from 'stitchkit/process';
import { z } from 'zod';
import { runBounded, saidLast } from './bounded-command.ts';

export const ArtifactVersionSchema = z.string().regex(/^\d+\.\d+\.\d+$/);

/**
 * Deadline for one `--version` probe: `--version` prints a single semver line and exits
 * immediately; 5s tolerates cold Bun startup while bounding a hung binary.
 */
const ARTIFACT_VERSION_TIMEOUT_MS = 5_000;

/**
 * Combined stdout+stderr byte ceiling for one `--version` probe so a noisy or broken artifact
 * cannot exhaust memory.
 */
export const ARTIFACT_VERSION_MAX_OUTPUT_BYTES = 8_192;

/**
 * Maximum characters kept from stdout, stderr, or process error detail in an operator-facing
 * version probe refusal so diagnostics remain readable and bounded.
 */
export const DIAGNOSTIC_EXCERPT_CHARS = 400;

export interface ArtifactVersionProbeOptions {
  /** Overrides `ARTIFACT_VERSION_TIMEOUT_MS` when a caller or test needs a tighter deadline. */
  timeoutMs?: number;
  /** Overrides `ARTIFACT_VERSION_MAX_OUTPUT_BYTES` when a caller or test needs a tighter byte cap. */
  maxOutputBytes?: number;
}

function boundExcerpt(text: string): string {
  return text.trim().slice(-DIAGNOSTIC_EXCERPT_CHARS);
}

function commandFailureDetail(error: NativeCommandError): string {
  if (error.cause instanceof Error && error.cause.message.trim().length > 0) {
    return boundExcerpt(error.cause.message);
  }
  return boundExcerpt(error.message);
}

function classifyNativeCommandError(
  name: string,
  error: NativeCommandError,
  timeoutMs: number,
  maxOutputBytes: number,
): Error {
  switch (error.code) {
    case 'COMMAND_LIMIT': {
      if (error.reason === 'deadline') {
        return new Error(
          `version probe for ${name} timed out after ${timeoutMs}ms (deadline)`,
          {
            cause: error,
          },
        );
      }
      if (error.reason === 'output-budget') {
        return new Error(
          `version probe for ${name} exceeded ${maxOutputBytes}-byte output limit (output-budget)`,
          { cause: error },
        );
      }
      const reason = error.reason ?? error.code;
      const detail = commandFailureDetail(error);
      return new Error(
        detail.length > 0
          ? `version probe for ${name} hit command limit (${reason}): ${detail}`
          : `version probe for ${name} hit command limit (${reason})`,
        { cause: error },
      );
    }
    case 'COMMAND_UNAVAILABLE': {
      const detail = commandFailureDetail(error);
      return new Error(
        detail.length > 0
          ? `version probe for ${name} could not start (COMMAND_UNAVAILABLE): ${detail}`
          : `version probe for ${name} could not start (COMMAND_UNAVAILABLE)`,
        { cause: error },
      );
    }
    case 'COMMAND_CLEANUP': {
      const detail = commandFailureDetail(error);
      return new Error(
        detail.length > 0
          ? `version probe for ${name} failed cleanup (COMMAND_CLEANUP): ${detail}`
          : `version probe for ${name} failed cleanup (COMMAND_CLEANUP)`,
        { cause: error },
      );
    }
  }
}

/**
 * Probe `binaryPath --version` under hard timeout and output bounds and validate exact `X.Y.Z`
 * semver output.
 */
export async function probeArtifactVersion(
  binaryPath: string,
  options: ArtifactVersionProbeOptions = {},
): Promise<string> {
  const name = basename(binaryPath);
  const timeoutMs = options.timeoutMs ?? ARTIFACT_VERSION_TIMEOUT_MS;
  const maxOutputBytes = options.maxOutputBytes ?? ARTIFACT_VERSION_MAX_OUTPUT_BYTES;

  let result: { exitCode: number | null; stdout: Uint8Array; stderr: Uint8Array };
  try {
    result = await runBounded(binaryPath, ['--version'], { timeoutMs, maxOutputBytes });
  } catch (error) {
    if (error instanceof NativeCommandError) {
      throw classifyNativeCommandError(name, error, timeoutMs, maxOutputBytes);
    }
    throw error;
  }

  if (result.exitCode !== 0) {
    const status =
      result.exitCode === null ? 'terminated by signal' : `exited ${result.exitCode}`;
    const stderrDetail = saidLast(result.stderr, DIAGNOSTIC_EXCERPT_CHARS);
    const detail =
      stderrDetail.length > 0
        ? stderrDetail
        : saidLast(result.stdout, DIAGNOSTIC_EXCERPT_CHARS);
    throw new Error(
      detail.length > 0
        ? `version probe for ${name} failed (${status}): ${detail}`
        : `version probe for ${name} failed (${status})`,
    );
  }

  const text = new TextDecoder().decode(result.stdout).trim();
  const parsed = ArtifactVersionSchema.safeParse(text);
  if (!parsed.success) {
    const stdoutExcerpt = saidLast(result.stdout, DIAGNOSTIC_EXCERPT_CHARS);
    const stderrExcerpt = saidLast(result.stderr, DIAGNOSTIC_EXCERPT_CHARS);
    const outputSummary =
      stdoutExcerpt.length > 0 ? JSON.stringify(stdoutExcerpt) : '<empty>';
    const stderrSuffix = stderrExcerpt.length > 0 ? `; stderr: ${stderrExcerpt}` : '';
    throw new Error(
      `version probe for ${name} returned invalid version: ${outputSummary}${stderrSuffix}`,
      {
        cause: parsed.error,
      },
    );
  }

  return parsed.data;
}
