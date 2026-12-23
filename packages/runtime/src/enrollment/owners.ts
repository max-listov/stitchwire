import { existsSync, mkdirSync } from 'node:fs';
import { join } from 'node:path';
import { z } from 'zod';
import {
  type EnrollmentDescriptor,
  EnrollmentDescriptorSchema,
} from '../../../contracts/src/enrollment/request.ts';
import { writePrivateText } from '../config/private-file.ts';
import { ownEntry } from '../json.ts';
import { EnrollmentError } from './failure.ts';
import { ENROLLMENT_REQUEST_BYTES, readValue } from './files.ts';
import { enrollmentRoot } from './journal.ts';

/**
 * Maximum UTF-8 bytes accepted when reading or writing `owners.json`. Headroom above
 * `ENROLLMENT_REQUEST_BYTES` keeps transient intent unions, boundary detaches, and previously
 * written oversized ledgers readable for inspection, other owners, and shrinking/detach, while
 * corrupted or unbounded files still fail as `state-invalid`.
 */
export const OWNERS_LEDGER_READ_MAX_BYTES = 4 * ENROLLMENT_REQUEST_BYTES;

const OwnerEntrySchema = z.strictObject({
  /** What the owner last asked to bind. */
  descriptors: z.array(EnrollmentDescriptorSchema),
  /** What the configuration may still hold for it, until a read-back confirms the request. */
  managed: z.array(EnrollmentDescriptorSchema),
  attached: z.boolean(),
});
type OwnerEntry = z.infer<typeof OwnerEntrySchema>;
const OwnersSchema = z.record(z.string(), OwnerEntrySchema);
type Owners = z.infer<typeof OwnersSchema>;

/** Keep both kinds at the same path during an interrupted kind change until config confirms it. */
function union(bindings: EnrollmentDescriptor[]): EnrollmentDescriptor[] {
  return [
    ...new Map(
      bindings.map((binding) => [`${binding.kind}:${binding.path}`, binding]),
    ).values(),
  ];
}

/** Exact serialized text written to `owners.json`, matching `writePrivate`. */
function serializeOwners(owners: Owners): string {
  return `${JSON.stringify(owners, null, 2)}\n`;
}

function serializedOwnersBytes(owners: Owners): number {
  return Buffer.byteLength(serializeOwners(owners), 'utf8');
}

function withOwner(owners: Owners, owner: string, entry: OwnerEntry): Owners {
  return { ...owners, [owner]: entry };
}

/**
 * Which owner bound which descriptor path of one node configuration. The ledger belongs to the
 * configuration, not to a request: it is read fresh and written only under the configuration lock.
 */
export class OwnersLedger {
  private serializedBytes: number;

  private constructor(
    private readonly root: string,
    private readonly owners: Owners,
  ) {
    this.serializedBytes = serializedOwnersBytes(owners);
  }

  static read(config: string): OwnersLedger {
    const root = enrollmentRoot(config);
    const file = join(root, 'owners.json');
    return new OwnersLedger(
      root,
      existsSync(file) ? readValue(file, OwnersSchema, OWNERS_LEDGER_READ_MAX_BYTES) : {},
    );
  }

  knows(owner: string): boolean {
    return ownEntry(this.owners, owner) !== undefined;
  }

  attached(owner: string): boolean | undefined {
    return ownEntry(this.owners, owner)?.attached;
  }

  /** Whether this owner may still hold the path in the configuration, under either parser kind. */
  manages(owner: string, path: string, kind?: EnrollmentDescriptor['kind']): boolean {
    const managed = ownEntry(this.owners, owner)?.managed ?? [];
    return managed.some(
      (entry) => entry.path === path && (kind === undefined || entry.kind === kind),
    );
  }

  /** Whether any owner holds the path; an unclaimed binding was written without enrollment. */
  claimed(path: string): boolean {
    return Object.keys(this.owners).some((id) => this.manages(id, path));
  }

  managedByAnother(owner: string, path: string): boolean {
    return Object.keys(this.owners).some((id) => id !== owner && this.manages(id, path));
  }

  /** Everything the owner asked for or may still hold: the whole scope a detach must withdraw. */
  bindings(owner: string): EnrollmentDescriptor[] {
    const entry = ownEntry(this.owners, owner);
    return union([...(entry?.descriptors ?? []), ...(entry?.managed ?? [])]);
  }

  /**
   * Verify that writing `owner`'s intent (`set`) and confirmation (`confirm`) keeps `owners.json`
   * within its readable and steady-state byte budgets, without mutating in-memory or on-disk state.
   */
  checkWrite(
    owner: string,
    descriptors: EnrollmentDescriptor[],
    attached: boolean,
  ): void {
    const intent = this.intentEntry(owner, descriptors, attached);
    const confirmed: OwnerEntry = {
      descriptors,
      managed: attached ? descriptors : [],
      attached,
    };
    const intentBytes = serializedOwnersBytes(withOwner(this.owners, owner, intent));
    const confirmedBytes = serializedOwnersBytes(
      withOwner(this.owners, owner, confirmed),
    );
    if (
      intentBytes > OWNERS_LEDGER_READ_MAX_BYTES ||
      confirmedBytes > OWNERS_LEDGER_READ_MAX_BYTES
    )
      throw new EnrollmentError('state-invalid', {
        cause: new RangeError('owners ledger exceeds maximum readable size'),
      });
    if (confirmedBytes <= ENROLLMENT_REQUEST_BYTES) return;
    // Detaching a known owner with no managed bindings flips `true` -> `false` (+1 byte); allow it
    // at or above the steady-state ceiling while staying within `OWNERS_LEDGER_READ_MAX_BYTES`.
    if (!attached && this.knows(owner) && confirmedBytes <= this.serializedBytes + 1)
      return;
    // Already-oversized ledgers (1 MiB < size <= 4 MiB) still allow non-growing operations so
    // inspection, other owners and shrinking changes keep working.
    if (
      this.serializedBytes > ENROLLMENT_REQUEST_BYTES &&
      confirmedBytes <= this.serializedBytes
    )
      return;
    throw new EnrollmentError('state-invalid', {
      cause: new RangeError('owners ledger exceeds maximum size'),
    });
  }

  /** Intent precedes config: a crash after either write can be reconciled from the same owner. */
  set(owner: string, descriptors: EnrollmentDescriptor[], attached: boolean): void {
    this.checkWrite(owner, descriptors, attached);
    const next = this.intentEntry(owner, descriptors, attached);
    this.save(withOwner(this.owners, owner, next));
    this.owners[owner] = next;
  }

  /** The configuration was read back holding exactly the request: older claims are released. */
  confirm(owner: string): void {
    const entry = ownEntry(this.owners, owner);
    if (entry === undefined) throw new EnrollmentError('state-invalid');
    const next: OwnerEntry = {
      ...entry,
      managed: entry.attached ? entry.descriptors : [],
    };
    this.save(withOwner(this.owners, owner, next));
    entry.managed = next.managed;
  }

  private intentEntry(
    owner: string,
    descriptors: EnrollmentDescriptor[],
    attached: boolean,
  ): OwnerEntry {
    return {
      descriptors,
      managed: union([...(ownEntry(this.owners, owner)?.managed ?? []), ...descriptors]),
      attached,
    };
  }

  private save(next: Owners): void {
    const text = serializeOwners(next);
    const bytes = Buffer.byteLength(text, 'utf8');
    if (bytes > OWNERS_LEDGER_READ_MAX_BYTES)
      throw new EnrollmentError('state-invalid', {
        cause: new RangeError('owners ledger exceeds maximum readable size'),
      });
    mkdirSync(this.root, { recursive: true, mode: 0o700 });
    writePrivateText(join(this.root, 'owners.json'), text);
    this.serializedBytes = bytes;
  }
}
