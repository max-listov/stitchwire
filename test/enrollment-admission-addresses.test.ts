import { expect, test } from 'bun:test';
import { loadBrokerConfig, sha256 } from '../packages/runtime/src/config/io.ts';
import { executeEnrollment } from '../packages/runtime/src/enrollment/operation.ts';
import { pastBusy } from './enrollment-lock.ts';
import { enrollmentStand } from './enrollment-stand.ts';

const WORKER_DIGEST = sha256('w'.repeat(40));

test('broker admission records requested IP addresses on initial apply and updates them when status sees drift', async () => {
  const stand = await enrollmentStand();
  try {
    const first = {
      ...stand.admission,
      requestId: crypto.randomUUID(),
      tokenSha256: WORKER_DIGEST,
      addresses: ['203.0.113.7'],
    };
    const applied = await pastBusy(
      () => executeEnrollment(first, 'apply'),
      (result) => result,
    );
    expect(applied.status).toBe('admitted');
    expect(
      loadBrokerConfig(stand.brokerConfig).nodes.find((node) => node.id === 'worker')
        ?.addresses,
    ).toEqual(['203.0.113.7']);

    // Status agrees when the requested addresses match the broker row.
    const aligned = await pastBusy(
      () => executeEnrollment({ ...first, requestId: crypto.randomUUID() }, 'status'),
      (result) => result,
    );
    expect(aligned.status).toBe('admitted');

    // Status reports `planned` when the requested addresses differ, and `apply` converges them.
    const rebound = {
      ...first,
      requestId: crypto.randomUUID(),
      addresses: ['203.0.113.8'],
    };
    const drifted = await pastBusy(
      () => executeEnrollment(rebound, 'status'),
      (result) => result,
    );
    expect(drifted.status).toBe('planned');

    const updated = await pastBusy(
      () => executeEnrollment({ ...rebound, requestId: crypto.randomUUID() }, 'apply'),
      (result) => result,
    );
    expect(updated.status).toBe('admitted');
    expect(
      loadBrokerConfig(stand.brokerConfig).nodes.find((node) => node.id === 'worker')
        ?.addresses,
    ).toEqual(['203.0.113.8']);
  } finally {
    await stand.stop();
  }
}, 30_000);
