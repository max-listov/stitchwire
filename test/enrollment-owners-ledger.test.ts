import { afterAll, describe, expect, test } from 'bun:test';
import {
  mkdirSync,
  mkdtempSync,
  readFileSync,
  realpathSync,
  rmSync,
  statSync,
  writeFileSync,
} from 'node:fs';
import { join } from 'node:path';
import { z } from 'zod';
import {
  type EnrollmentDescriptor,
  EnrollmentDescriptorSchema,
  type EnrollmentNodeRequest,
  type EnrollmentOperation,
} from '../packages/contracts/src/enrollment/request.ts';
import { createWireClient } from '../packages/local-client/src/client.ts';
import { EnrollmentError } from '../packages/runtime/src/enrollment/failure.ts';
import { ENROLLMENT_REQUEST_BYTES } from '../packages/runtime/src/enrollment/files.ts';
import { enrollmentRoot } from '../packages/runtime/src/enrollment/journal.ts';
import { executeEnrollment } from '../packages/runtime/src/enrollment/operation.ts';
import {
  OWNERS_LEDGER_READ_MAX_BYTES,
  OwnersLedger,
} from '../packages/runtime/src/enrollment/owners.ts';
import { proofOf, refusalOf } from './enrollment-results.ts';
import { SCENARIO_CEILING_MS } from './enrollment-scenarios/registry.ts';
import { enrollmentLimits, enrollmentStand } from './enrollment-stand.ts';
import { instanceOf } from './narrow.ts';

const LedgerSchema = z.record(
  z.string(),
  z.object({
    descriptors: z.array(EnrollmentDescriptorSchema),
    managed: z.array(EnrollmentDescriptorSchema),
    attached: z.boolean(),
  }),
);
type LedgerEntry = z.infer<typeof LedgerSchema>[string];

const unitRoot = realpathSync(mkdtempSync('/tmp/wire-owners-ledger-'));
afterAll(() => rmSync(unitRoot, { recursive: true, force: true }));

let caseCounter = 0;
function nextCaseDir(): string {
  const dir = join(unitRoot, `case-${++caseCounter}`);
  mkdirSync(dir, { recursive: true, mode: 0o700 });
  return dir;
}

function serialize(record: Record<string, LedgerEntry>): string {
  return `${JSON.stringify(record, null, 2)}\n`;
}

function writeLedger(configPath: string, content: string): string {
  const dir = enrollmentRoot(configPath);
  mkdirSync(dir, { recursive: true, mode: 0o700 });
  const file = join(dir, 'owners.json');
  writeFileSync(file, content, { mode: 0o600 });
  return file;
}

/**
 * Pad `base` with detached historical filler entries (empty `managed`, so they claim no paths in
 * `node.json`) until its exact serialized UTF-8 size equals `targetBytes`.
 */
function buildOwnersAtExactBytes(
  base: Record<string, LedgerEntry>,
  targetBytes: number,
  pathPrefix: string,
): string {
  const record: Record<string, LedgerEntry> = structuredClone(base);
  const bulkPad = 'a'.repeat(650);
  const bulkKey = (index: number) => `filler-${String(index).padStart(5, '0')}`;
  const bulkEntry = (index: number): LedgerEntry => ({
    descriptors: [
      { kind: 'service', path: `${pathPrefix}/${bulkKey(index)}-${bulkPad}.json` },
    ],
    managed: [],
    attached: false,
  });
  const baseBytes = Buffer.byteLength(serialize(record), 'utf8');
  const oneEntryBytes =
    Buffer.byteLength(serialize({ ...record, [bulkKey(0)]: bulkEntry(0) }), 'utf8') -
    baseBytes;
  const twoEntriesBytes =
    Buffer.byteLength(
      serialize({ ...record, [bulkKey(0)]: bulkEntry(0), [bulkKey(1)]: bulkEntry(1) }),
      'utf8',
    ) -
    baseBytes -
    oneEntryBytes;
  const bulkCount = Math.max(
    0,
    Math.floor((targetBytes - baseBytes - 400) / twoEntriesBytes),
  );
  for (let i = 0; i < bulkCount; i++) record[bulkKey(i)] = bulkEntry(i);

  let index = bulkCount;
  const tailEntry = (padLength: number): LedgerEntry => ({
    descriptors: [
      { kind: 'service', path: `${pathPrefix}/t-${'x'.repeat(padLength)}.json` },
    ],
    managed: [],
    attached: false,
  });
  while (
    Buffer.byteLength(serialize({ ...record, 'filler-tail': tailEntry(0) }), 'utf8') >
    targetBytes
  ) {
    if (index === 0) throw new Error(`base ledger already exceeds target ${targetBytes}`);
    index--;
    delete record[bulkKey(index)];
  }
  while (
    targetBytes -
      Buffer.byteLength(serialize({ ...record, 'filler-tail': tailEntry(0) }), 'utf8') >
    900
  ) {
    record[bulkKey(index)] = bulkEntry(index);
    index++;
  }
  const baseWithEmptyTail = Buffer.byteLength(
    serialize({ ...record, 'filler-tail': tailEntry(0) }),
    'utf8',
  );
  const padLength = targetBytes - baseWithEmptyTail;
  record['filler-tail'] = tailEntry(padLength);
  const text = serialize(record);
  const actual = Buffer.byteLength(text, 'utf8');
  if (actual !== targetBytes) {
    throw new Error(`expected ${targetBytes} bytes, built ${actual}`);
  }
  return text;
}

function captureError(fn: () => void): unknown {
  try {
    fn();
  } catch (error) {
    return error;
  }
  throw new Error('expected call to throw');
}

describe('OwnersLedger byte-budget invariants', () => {
  test('refuses steady-state growth past 1 MiB without mutating memory or disk', () => {
    const dir = nextCaseDir();
    const config = join(dir, 'node.json');
    const existing: EnrollmentDescriptor[] = [
      { kind: 'service', path: join(dir, 'existing.json') },
    ];
    const content = buildOwnersAtExactBytes(
      { existing: { descriptors: existing, managed: existing, attached: true } },
      ENROLLMENT_REQUEST_BYTES - 95,
      join(dir, 'f'),
    );
    const file = writeLedger(config, content);
    const beforeDisk = readFileSync(file);
    const ledger = OwnersLedger.read(config);

    const overflow: EnrollmentDescriptor[] = [
      { kind: 'service', path: join(dir, 'overflow.json') },
    ];
    const checkErr = captureError(() => ledger.checkWrite('overflow', overflow, true));
    expect(checkErr).toBeInstanceOf(EnrollmentError);
    expect(instanceOf(EnrollmentError, checkErr).code).toBe('state-invalid');
    expect(instanceOf(EnrollmentError, checkErr).cause).toBeInstanceOf(RangeError);

    const setErr = captureError(() => ledger.set('overflow', overflow, true));
    expect(setErr).toBeInstanceOf(EnrollmentError);
    expect(instanceOf(EnrollmentError, setErr).code).toBe('state-invalid');

    // Refusal mutates neither in-memory state nor on-disk bytes.
    expect(ledger.knows('overflow')).toBe(false);
    expect(ledger.bindings('overflow')).toEqual([]);
    expect(ledger.bindings('existing')).toEqual(existing);
    expect(readFileSync(file)).toEqual(beforeDisk);
  });

  test('measures real UTF-8 byte length rather than UTF-16 string length', () => {
    const dir = nextCaseDir();
    const config = join(dir, 'node.json');
    // Each CJK character is 1 UTF-16 code unit (.length) but 3 UTF-8 bytes.
    const multibyteSegment = '漢'.repeat(300);
    const utf8Entry = (index: number): LedgerEntry => ({
      descriptors: [
        {
          kind: 'service',
          path: `${dir}/u-${multibyteSegment}-${String(index).padStart(4, '0')}.json`,
        },
      ],
      managed: [],
      attached: false,
    });
    const record: Record<string, LedgerEntry> = {};
    const oneEntryBytes = Buffer.byteLength(
      serialize({ 'utf8-0000': utf8Entry(0) }),
      'utf8',
    );
    const count = Math.floor((ENROLLMENT_REQUEST_BYTES - 2000) / (oneEntryBytes - 4));
    for (let i = 0; i < count; i++)
      record[`utf8-${String(i).padStart(4, '0')}`] = utf8Entry(i);
    while (
      Buffer.byteLength(serialize(record), 'utf8') <
      ENROLLMENT_REQUEST_BYTES - 1500
    ) {
      const i = Object.keys(record).length;
      record[`utf8-${String(i).padStart(4, '0')}`] = utf8Entry(i);
    }
    const text = serialize(record);
    const utf8Bytes = Buffer.byteLength(text, 'utf8');
    expect(utf8Bytes).toBeLessThanOrEqual(ENROLLMENT_REQUEST_BYTES);
    expect(text.length).toBeLessThan(ENROLLMENT_REQUEST_BYTES / 2);

    const file = writeLedger(config, text);
    const beforeDisk = readFileSync(file);
    const ledger = OwnersLedger.read(config);
    const extra: EnrollmentDescriptor[] = [
      { kind: 'service', path: `${dir}/extra-${'漢'.repeat(350)}.json` },
      { kind: 'topic', path: `${dir}/extra-topic-${'漢'.repeat(350)}.json` },
    ];
    // Post-write JS .length would still be well under 1 MiB, while UTF-8 bytes exceed 1 MiB.
    const projectedText = serialize({
      ...record,
      'utf8-overflow': { descriptors: extra, managed: extra, attached: true },
    });
    expect(projectedText.length).toBeLessThan(ENROLLMENT_REQUEST_BYTES);
    expect(Buffer.byteLength(projectedText, 'utf8')).toBeGreaterThan(
      ENROLLMENT_REQUEST_BYTES,
    );

    const err = captureError(() => ledger.set('utf8-overflow', extra, true));
    expect(err).toBeInstanceOf(EnrollmentError);
    expect(instanceOf(EnrollmentError, err).code).toBe('state-invalid');
    expect(ledger.knows('utf8-overflow')).toBe(false);
    expect(readFileSync(file)).toEqual(beforeDisk);
  });

  test('allows near-1 MiB in-place replacement and exact-1 MiB detach while staying readable across set and confirm', () => {
    const dir = nextCaseDir();
    const config = join(dir, 'node.json');
    const oldPath = `${dir}/old-${'p'.repeat(400)}.json`;
    const newPath = `${dir}/new-${'q'.repeat(400)}.json`;
    const initial: EnrollmentDescriptor[] = [{ kind: 'service', path: oldPath }];
    const file = writeLedger(
      config,
      buildOwnersAtExactBytes(
        { alpha: { descriptors: initial, managed: initial, attached: true } },
        ENROLLMENT_REQUEST_BYTES,
        join(dir, 'f'),
      ),
    );
    expect(statSync(file).size).toBe(ENROLLMENT_REQUEST_BYTES);

    const ledger = OwnersLedger.read(config);
    const replacement: EnrollmentDescriptor[] = [{ kind: 'service', path: newPath }];
    // Transient intent union carries both paths (> 1 MiB, <= 4 MiB) and must remain readable before confirm.
    ledger.set('alpha', replacement, true);
    expect(statSync(file).size).toBeGreaterThan(ENROLLMENT_REQUEST_BYTES);
    expect(OwnersLedger.read(config).manages('alpha', oldPath)).toBe(true);
    expect(OwnersLedger.read(config).manages('alpha', newPath)).toBe(true);
    ledger.confirm('alpha');
    expect(statSync(file).size).toBe(ENROLLMENT_REQUEST_BYTES);

    // Exact 1 MiB detach: `set` flips `true` -> `false` (+1 byte), then `confirm` clears `managed`.
    ledger.set('alpha', ledger.bindings('alpha'), false);
    expect(statSync(file).size).toBe(ENROLLMENT_REQUEST_BYTES + 1);
    expect(OwnersLedger.read(config).attached('alpha')).toBe(false);
    ledger.confirm('alpha');
    expect(statSync(file).size).toBeLessThan(ENROLLMENT_REQUEST_BYTES);
    expect(OwnersLedger.read(config).manages('alpha', newPath)).toBe(false);

    // Exact 1 MiB detach of a zero-binding owner: `true` -> `false` leaves size at 1 MiB + 1 byte
    // after confirm and must still succeed and stay readable.
    const zeroDir = nextCaseDir();
    const zeroConfig = join(zeroDir, 'node.json');
    const zeroFile = writeLedger(
      zeroConfig,
      buildOwnersAtExactBytes(
        { zero: { descriptors: [], managed: [], attached: true } },
        ENROLLMENT_REQUEST_BYTES,
        join(zeroDir, 'f'),
      ),
    );
    expect(statSync(zeroFile).size).toBe(ENROLLMENT_REQUEST_BYTES);
    const zeroLedger = OwnersLedger.read(zeroConfig);
    zeroLedger.set('zero', [], false);
    zeroLedger.confirm('zero');
    expect(statSync(zeroFile).size).toBe(ENROLLMENT_REQUEST_BYTES + 1);
    expect(OwnersLedger.read(zeroConfig).attached('zero')).toBe(false);
  });

  test('recovers oversized ledgers up to 4 MiB, guards confirm, and rejects > 4 MiB or corrupt JSON', () => {
    const dir = nextCaseDir();
    const config = join(dir, 'node.json');
    const largeBindings: EnrollmentDescriptor[] = [0, 1, 2].map((i) => ({
      kind: 'service',
      path: `${dir}/large-${i}-${'m'.repeat(500)}.json`,
    }));
    const oversizedSize = ENROLLMENT_REQUEST_BYTES + 1200;
    const file = writeLedger(
      config,
      buildOwnersAtExactBytes(
        {
          zero: { descriptors: [], managed: [], attached: true },
          large: { descriptors: largeBindings, managed: largeBindings, attached: true },
        },
        oversizedSize,
        join(dir, 'f'),
      ),
    );
    const ledger = OwnersLedger.read(config);
    const beforeGrowth = readFileSync(file);

    // Growing an already-oversized ledger is refused without modifying disk or memory.
    const growErr = captureError(() =>
      ledger.set('extra', [{ kind: 'service', path: join(dir, 'extra.json') }], true),
    );
    expect(instanceOf(EnrollmentError, growErr).code).toBe('state-invalid');
    expect(ledger.knows('extra')).toBe(false);
    expect(readFileSync(file)).toEqual(beforeGrowth);

    // Detaching an owner with 0 managed bindings (+1 byte for true -> false) is allowed in recovery.
    ledger.set('zero', [], false);
    ledger.confirm('zero');
    expect(statSync(file).size).toBe(oversizedSize + 1);

    // Detaching the large owner shrinks the ledger back under 1 MiB.
    ledger.set('large', ledger.bindings('large'), false);
    ledger.confirm('large');
    expect(statSync(file).size).toBeLessThan(ENROLLMENT_REQUEST_BYTES);

    // Hard 4 MiB ceiling on confirm: crafted entry whose confirm would cross 4 MiB refuses cleanly.
    const unconfirmedDir = nextCaseDir();
    const unconfirmedConfig = join(unconfirmedDir, 'node.json');
    const unconfirmedBindings: EnrollmentDescriptor[] = [0, 1].map((i) => ({
      kind: 'service',
      path: `${unconfirmedDir}/u-${i}-${'z'.repeat(600)}.json`,
    }));
    const unconfirmedFile = writeLedger(
      unconfirmedConfig,
      buildOwnersAtExactBytes(
        {
          unconfirmed: { descriptors: unconfirmedBindings, managed: [], attached: true },
        },
        OWNERS_LEDGER_READ_MAX_BYTES - 200,
        join(unconfirmedDir, 'f'),
      ),
    );
    const unconfirmedBefore = readFileSync(unconfirmedFile);
    const unconfirmedLedger = OwnersLedger.read(unconfirmedConfig);
    const confirmErr = captureError(() => unconfirmedLedger.confirm('unconfirmed'));
    expect(confirmErr).toBeInstanceOf(EnrollmentError);
    expect(instanceOf(EnrollmentError, confirmErr).code).toBe('state-invalid');
    expect(
      unconfirmedLedger.manages('unconfirmed', unconfirmedBindings[0]?.path ?? ''),
    ).toBe(false);
    expect(readFileSync(unconfirmedFile)).toEqual(unconfirmedBefore);

    // Negative controls: > 4 MiB valid JSON and corrupted JSON both fail read as `state-invalid`.
    const hugeDir = nextCaseDir();
    const hugeConfig = join(hugeDir, 'node.json');
    writeLedger(
      hugeConfig,
      buildOwnersAtExactBytes({}, OWNERS_LEDGER_READ_MAX_BYTES + 1, join(hugeDir, 'f')),
    );
    expect(
      instanceOf(
        EnrollmentError,
        captureError(() => OwnersLedger.read(hugeConfig)),
      ).code,
    ).toBe('state-invalid');

    const corruptDir = nextCaseDir();
    const corruptConfig = join(corruptDir, 'node.json');
    writeLedger(corruptConfig, '{ "first": ');
    expect(
      instanceOf(
        EnrollmentError,
        captureError(() => OwnersLedger.read(corruptConfig)),
      ).code,
    ).toBe('state-invalid');
  });
});

describe('enrollment end-to-end owners ledger budget and recovery', () => {
  const run = (request: EnrollmentNodeRequest, operation: EnrollmentOperation) =>
    executeEnrollment({ ...request, requestId: crypto.randomUUID() }, operation);

  test(
    'refuses growth past 1 MiB in plan and apply before writes, and succeeds on exact-1 MiB detach',
    async () => {
      const stand = await enrollmentStand();
      try {
        expect((await executeEnrollment(stand.admission, 'apply')).status).toBe(
          'admitted',
        );
        await stand.startWorker();
        await stand.awaitProofRoute();
        expect((await executeEnrollment(stand.request, 'apply')).status).toBe('ready');

        const ownersPath = join(enrollmentRoot(stand.worker.config), 'owners.json');
        const initialOwners = LedgerSchema.parse(
          JSON.parse(readFileSync(ownersPath, 'utf8')),
        );

        // Boundary case: pad owners.json right below 1 MiB so adding `second` crosses 1 MiB.
        const nearCeiling = ENROLLMENT_REQUEST_BYTES - 95;
        writeFileSync(
          ownersPath,
          buildOwnersAtExactBytes(initialOwners, nearCeiling, join(stand.root, 'f')),
          { mode: 0o600 },
        );
        expect(statSync(ownersPath).size).toBe(nearCeiling);
        const ownersBefore = readFileSync(ownersPath);
        const configBefore = readFileSync(stand.worker.config);

        const secondRequest = {
          ...stand.request,
          owner: { id: 'second', descriptors: stand.second.bindings },
        };
        for (const operation of ['plan', 'apply'] as const) {
          expect(refusalOf(await run(secondRequest, operation))).toMatchObject({
            code: 'state-invalid',
            phase: 'preflight',
          });
          expect(readFileSync(ownersPath)).toEqual(ownersBefore);
          expect(readFileSync(stand.worker.config)).toEqual(configBefore);
        }

        // Existing owner's status and plan remain healthy.
        expect((await run(stand.request, 'status')).status).toBe('ready');
        expect((await run(stand.request, 'plan')).status).toBe('planned');
        expect(readFileSync(ownersPath)).toEqual(ownersBefore);

        // Boundary detach: exact 1 MiB ledger grows by +1 byte during `set` before shrinking on `confirm`.
        writeFileSync(
          ownersPath,
          buildOwnersAtExactBytes(
            initialOwners,
            ENROLLMENT_REQUEST_BYTES,
            join(stand.root, 'f'),
          ),
          { mode: 0o600 },
        );
        expect(statSync(ownersPath).size).toBe(ENROLLMENT_REQUEST_BYTES);

        expect((await run(stand.request, 'detach')).status).toBe('detached');
        expect(statSync(ownersPath).size).toBeLessThan(ENROLLMENT_REQUEST_BYTES);
        expect(OwnersLedger.read(stand.worker.config).attached('first')).toBe(false);
        expect((await run(stand.request, 'status')).status).toBe('detached');
      } finally {
        await stand.stop();
      }
    },
    SCENARIO_CEILING_MS,
  );

  test(
    'keeps valid oversized ledgers readable for other owners, refuses growth, recovers via detach, and rejects > 4 MiB or corrupt files',
    async () => {
      const stand = await enrollmentStand();
      const observer = createWireClient({ socketPath: stand.observer.socket });
      try {
        expect((await executeEnrollment(stand.admission, 'apply')).status).toBe(
          'admitted',
        );
        await stand.startWorker();
        await stand.awaitProofRoute();
        expect((await executeEnrollment(stand.request, 'apply')).status).toBe('ready');

        const ownersPath = join(enrollmentRoot(stand.worker.config), 'owners.json');
        const initialOwners = LedgerSchema.parse(
          JSON.parse(readFileSync(ownersPath, 'utf8')),
        );

        // Pre-write a valid oversized ledger (> 1 MiB, <= 4 MiB) holding real `first` + `large`.
        const largeDescriptors: EnrollmentDescriptor[] = [0, 1, 2].map((i) => ({
          kind: 'service',
          path: join(stand.root, `large-${i}-${'m'.repeat(450)}.json`),
        }));
        const oversizedBytes = ENROLLMENT_REQUEST_BYTES + 392;
        writeFileSync(
          ownersPath,
          buildOwnersAtExactBytes(
            {
              ...initialOwners,
              large: {
                descriptors: largeDescriptors,
                managed: largeDescriptors,
                attached: true,
              },
            },
            oversizedBytes,
            join(stand.root, 'f'),
          ),
          { mode: 0o600 },
        );
        expect(statSync(ownersPath).size).toBe(oversizedBytes);

        // Other owner's `status` and `plan` succeed and its service remains callable through the broker.
        const firstStatus = await run(stand.request, 'status');
        expect(firstStatus.status).toBe('ready');
        expect(proofOf(firstStatus)).toEqual({ httpStatus: 200 });
        expect((await run(stand.request, 'plan')).status).toBe('planned');
        const invoked = await observer.invokeService({
          to: 'worker',
          service: 'owner.first',
          revision: '1',
          operation: 'read',
          payload: '{}',
          timeoutMs: enrollmentLimits.timeoutMs,
        });
        expect(invoked.outcome.status).toBe('response');

        // Attempting to grow the oversized ledger further is refused and leaves disk untouched.
        const ownersBeforeGrow = readFileSync(ownersPath);
        const configBeforeGrow = readFileSync(stand.worker.config);
        const secondRequest = {
          ...stand.request,
          owner: { id: 'second', descriptors: stand.second.bindings },
        };
        for (const operation of ['plan', 'apply'] as const) {
          expect(refusalOf(await run(secondRequest, operation))).toMatchObject({
            code: 'state-invalid',
            phase: 'preflight',
          });
        }
        expect(readFileSync(ownersPath)).toEqual(ownersBeforeGrow);
        expect(readFileSync(stand.worker.config)).toEqual(configBeforeGrow);

        // Detaching the large owner brings `owners.json` back under 1 MiB.
        const detachLarge = await run(
          { ...stand.request, owner: { id: 'large', descriptors: [] } },
          'detach',
        );
        expect(detachLarge.status).toBe('detached');
        expect(statSync(ownersPath).size).toBeLessThan(ENROLLMENT_REQUEST_BYTES);

        // Subsequent plan, apply, and status work normally once back under 1 MiB.
        expect((await run(secondRequest, 'plan')).status).toBe('planned');
        expect((await run(secondRequest, 'apply')).status).toBe('ready');
        expect((await run(stand.request, 'status')).status).toBe('ready');

        // Negative controls: > 4 MiB ledger and corrupted JSON still fail with `state-invalid`.
        const invalidContents = [
          buildOwnersAtExactBytes(
            initialOwners,
            OWNERS_LEDGER_READ_MAX_BYTES + 128,
            join(stand.root, 'f'),
          ),
          '{ "first": ',
        ];
        for (const bad of invalidContents) {
          writeFileSync(ownersPath, bad, { mode: 0o600 });
          for (const operation of ['status', 'plan'] as const) {
            expect(refusalOf(await run(stand.request, operation))).toMatchObject({
              code: 'state-invalid',
              phase: 'preflight',
            });
          }
        }
      } finally {
        observer.close();
        await stand.stop();
      }
    },
    SCENARIO_CEILING_MS,
  );
});
