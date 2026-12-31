import { expect, test } from 'bun:test';
import { readFileSync } from 'node:fs';
import type {
  EnrollmentAdmissionRequest,
  EnrollmentOperation,
  EnrollmentRequest,
} from '../packages/contracts/src/enrollment/request.ts';
import type { EnrollmentResult } from '../packages/contracts/src/enrollment/result.ts';
import { loadBrokerConfig, sha256 } from '../packages/runtime/src/config/io.ts';
import { updateConfig } from '../packages/runtime/src/config/update.ts';
import { brokerObservation } from '../packages/runtime/src/enrollment/observe.ts';
import { executeEnrollment } from '../packages/runtime/src/enrollment/operation.ts';
import { pastBusy } from './enrollment-lock.ts';
import { credentialsOf, proofOf, refusalOf } from './enrollment-results.ts';
import { enrollmentStand } from './enrollment-stand.ts';
import { PROCESS_START_CEILING_MS, until } from './support.ts';

// Synthetic single-character repeated tokens keep secret-shape audits clean.
const REVOKED_TOKEN = 'r'.repeat(40);
const ACTIVE_TOKEN = 'a'.repeat(40);
const THIRD_TOKEN = 't'.repeat(40);

const REVOKED_DIGEST = sha256(REVOKED_TOKEN);
const ACTIVE_DIGEST = sha256(ACTIVE_TOKEN);
const THIRD_DIGEST = sha256(THIRD_TOKEN);

const ADMISSION_OPERATIONS = ['plan', 'status', 'apply'] as const;

function admittedOf(result: EnrollmentResult): string[] | undefined {
  return result.status !== 'failed' && result.kind === 'admission'
    ? result.admitted
    : undefined;
}

/** Run enrollment directly through the runtime entry, retrying only transient fixture lock contention. */
function enroll(
  request: EnrollmentRequest,
  operation: EnrollmentOperation,
): Promise<EnrollmentResult> {
  return pastBusy(
    () => executeEnrollment(request, operation),
    (result) => result,
  );
}

function admissionRequest(
  base: EnrollmentAdmissionRequest,
  tokenSha256?: string,
): EnrollmentAdmissionRequest {
  const { tokenSha256: _existing, ...withoutDigest } = base;
  return tokenSha256 === undefined
    ? { ...withoutDigest, requestId: crypto.randomUUID() }
    : { ...withoutDigest, requestId: crypto.randomUUID(), tokenSha256 };
}

/**
 * Wait until the running broker has finished fleet table reconciliation and reports the expected
 * worker presence, so FleetKeeper is idle before byte-for-byte broker.json assertions run. A revoked
 * digest replaces the whole broker, and the one before it still looks aligned until it stops, so the
 * broker has to name the very file that is on disk.
 */
async function waitBrokerAligned(
  brokerConfig: string,
  url: string,
  expectedVersion: string,
  expectWorker: boolean,
): Promise<void> {
  const aligned = await until(async () => {
    try {
      const health = await brokerObservation({ url: url }, expectedVersion);
      const hasWorker = health.fleet.machines.some((node) => node.nodeId === 'worker');
      return (
        health.configSha256 === sha256(readFileSync(brokerConfig)) &&
        health.bundle.config === 'aligned' &&
        hasWorker === expectWorker
      );
    } catch {
      return false;
    }
  }, PROCESS_START_CEILING_MS);
  if (!aligned)
    throw new Error(
      `broker did not reach aligned state (expectWorker=${String(expectWorker)})`,
    );
}

/** Revoke digests and optionally seed the worker roster row through the real config transaction path. */
async function seedBroker(
  brokerConfig: string,
  url: string,
  expectedVersion: string,
  options: { revoked: string[]; workerDigests?: string[] },
): Promise<void> {
  await waitBrokerAligned(brokerConfig, url, expectedVersion, false);
  if (options.revoked.length > 0) {
    await updateConfig('broker', brokerConfig, {
      operation: 'revoke',
      tokenSha256s: options.revoked,
    });
  }
  if (options.workerDigests !== undefined) {
    const currentNodes = loadBrokerConfig(brokerConfig).nodes;
    await updateConfig('broker', brokerConfig, {
      operation: 'roster',
      expectedNodes: currentNodes,
      nodes: [
        ...currentNodes,
        { id: 'worker', tokenSha256s: options.workerDigests, note: '' },
      ],
    });
  }
  await waitBrokerAligned(
    brokerConfig,
    url,
    expectedVersion,
    options.workerDigests !== undefined,
  );
}

test('unlisted node with a revoked digest is refused at preflight across plan, status and apply without writing broker.json', async () => {
  const stand = await enrollmentStand();
  try {
    await seedBroker(stand.brokerConfig, stand.url, stand.admission.expectedVersion, {
      revoked: [REVOKED_DIGEST],
    });
    const before = readFileSync(stand.brokerConfig);
    for (const operation of ADMISSION_OPERATIONS) {
      const result = await enroll(
        admissionRequest(stand.admission, REVOKED_DIGEST),
        operation,
      );
      expect(refusalOf(result)).toMatchObject({
        code: 'credential-conflict',
        phase: 'preflight',
      });
      expect(result.firstFailure).toBeNull();
      expect(readFileSync(stand.brokerConfig)).toEqual(before);
    }
    expect(
      loadBrokerConfig(stand.brokerConfig).nodes.some((node) => node.id === 'worker'),
    ).toBe(false);
  } finally {
    await stand.stop();
  }
}, 30_000);

test('rostered node holding only a revoked digest refuses revoked and unlisted digests and reports planned without a digest', async () => {
  const stand = await enrollmentStand();
  try {
    await seedBroker(stand.brokerConfig, stand.url, stand.admission.expectedVersion, {
      revoked: [REVOKED_DIGEST],
      workerDigests: [REVOKED_DIGEST],
    });
    const before = readFileSync(stand.brokerConfig);

    for (const operation of ADMISSION_OPERATIONS) {
      const refused = await enroll(
        admissionRequest(stand.admission, REVOKED_DIGEST),
        operation,
      );
      expect(refusalOf(refused)).toMatchObject({
        code: 'credential-conflict',
        phase: 'preflight',
      });
      expect(readFileSync(stand.brokerConfig)).toEqual(before);
    }

    const withoutDigest = await enroll(admissionRequest(stand.admission), 'status');
    expect(withoutDigest.status).toBe('planned');
    expect(admittedOf(withoutDigest)).toEqual([]);
    expect(readFileSync(stand.brokerConfig)).toEqual(before);

    const unlistedActive = await enroll(
      admissionRequest(stand.admission, ACTIVE_DIGEST),
      'apply',
    );
    expect(refusalOf(unlistedActive)).toMatchObject({
      code: 'credential-conflict',
      phase: 'preflight',
    });
    expect(readFileSync(stand.brokerConfig)).toEqual(before);
    expect(
      loadBrokerConfig(stand.brokerConfig).nodes.filter((node) => node.id === 'worker'),
    ).toHaveLength(1);
  } finally {
    await stand.stop();
  }
}, 30_000);

test('active non-revoked digest passes plan, apply and status and lets the enrolled worker agent become ready', async () => {
  const stand = await enrollmentStand();
  try {
    await seedBroker(stand.brokerConfig, stand.url, stand.admission.expectedVersion, {
      revoked: [REVOKED_DIGEST],
    });
    const workerConfig = stand.config();
    stand.write(stand.worker.config, {
      ...workerConfig,
      brokers: workerConfig.brokers.map((broker) => ({ ...broker, token: ACTIVE_TOKEN })),
    });

    const prepared = await enroll(stand.request, 'prepare');
    expect(prepared.status).toBe('prepared');
    expect(credentialsOf(prepared)).toEqual([
      { broker: 'primary', sha256: ACTIVE_DIGEST },
    ]);

    const planned = await enroll(
      admissionRequest(stand.admission, ACTIVE_DIGEST),
      'plan',
    );
    expect(planned.status).toBe('planned');
    expect(admittedOf(planned)).toEqual([]);

    const applied = await enroll(
      admissionRequest(stand.admission, ACTIVE_DIGEST),
      'apply',
    );
    expect(applied.status).toBe('admitted');
    expect(admittedOf(applied)).toEqual([ACTIVE_DIGEST]);

    const checked = await enroll(
      admissionRequest(stand.admission, ACTIVE_DIGEST),
      'status',
    );
    expect(checked.status).toBe('admitted');
    expect(admittedOf(checked)).toEqual([ACTIVE_DIGEST]);

    await stand.startWorker();
    await stand.awaitProofRoute();
    const ready = await enroll(stand.request, 'apply');
    expect(ready.status).toBe('ready');
    expect(proofOf(ready)).toEqual({ httpStatus: 200 });
  } finally {
    await stand.stop();
  }
}, 30_000);

test('rotation overlap [revoked, active] refuses revoked and third digests while admitting only the active digest', async () => {
  const stand = await enrollmentStand();
  try {
    await seedBroker(stand.brokerConfig, stand.url, stand.admission.expectedVersion, {
      revoked: [REVOKED_DIGEST],
      workerDigests: [REVOKED_DIGEST, ACTIVE_DIGEST],
    });
    const before = readFileSync(stand.brokerConfig);

    for (const operation of ADMISSION_OPERATIONS) {
      const refusedRevoked = await enroll(
        admissionRequest(stand.admission, REVOKED_DIGEST),
        operation,
      );
      expect(refusalOf(refusedRevoked)).toMatchObject({
        code: 'credential-conflict',
        phase: 'preflight',
      });
      expect(readFileSync(stand.brokerConfig)).toEqual(before);
    }

    const plannedActive = await enroll(
      admissionRequest(stand.admission, ACTIVE_DIGEST),
      'plan',
    );
    expect(plannedActive.status).toBe('planned');
    expect(admittedOf(plannedActive)).toEqual([ACTIVE_DIGEST]);

    const statusActive = await enroll(
      admissionRequest(stand.admission, ACTIVE_DIGEST),
      'status',
    );
    expect(statusActive.status).toBe('admitted');
    expect(admittedOf(statusActive)).toEqual([ACTIVE_DIGEST]);

    const appliedActive = await enroll(
      admissionRequest(stand.admission, ACTIVE_DIGEST),
      'apply',
    );
    expect(appliedActive.status).toBe('admitted');
    expect(admittedOf(appliedActive)).toEqual([ACTIVE_DIGEST]);
    expect(readFileSync(stand.brokerConfig)).toEqual(before);

    const statusWithoutDigest = await enroll(admissionRequest(stand.admission), 'status');
    expect(statusWithoutDigest.status).toBe('admitted');
    expect(admittedOf(statusWithoutDigest)).toEqual([ACTIVE_DIGEST]);

    for (const operation of ADMISSION_OPERATIONS) {
      const refusedThird = await enroll(
        admissionRequest(stand.admission, THIRD_DIGEST),
        operation,
      );
      expect(refusalOf(refusedThird)).toMatchObject({
        code: 'credential-conflict',
        phase: 'preflight',
      });
      expect(readFileSync(stand.brokerConfig)).toEqual(before);
    }

    const broker = loadBrokerConfig(stand.brokerConfig);
    expect(broker.nodes.filter((node) => node.id === 'worker')).toHaveLength(1);
    expect(broker.revokedTokenSha256s).toContain(REVOKED_DIGEST);
  } finally {
    await stand.stop();
  }
}, 30_000);
