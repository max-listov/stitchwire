import { createHmac, randomBytes, randomUUID, timingSafeEqual } from 'node:crypto';
import {
  existsSync,
  mkdirSync,
  readdirSync,
  readFileSync,
  rmSync,
  statfsSync,
  statSync,
} from 'node:fs';
import { rm } from 'node:fs/promises';
import { join } from 'node:path';
import { readJsonOnce } from 'stitchkit/files';
import { z } from 'zod';
import {
  MAX_PARCEL_PARTS,
  MAX_PART_BYTES,
  type ParcelFollowItem,
  type ParcelRefusal,
  type ParcelReserveInput,
  type ParcelReserveOutput,
} from '../../../contracts/src/parcels/contracts.ts';
import { MAX_CONFIG_FILE_BYTES } from '../config/io.ts';
import { writePrivateText } from '../config/private-file.ts';
import { wireLogger } from '../logger.ts';

const DROP_NAME = /^[0-9a-f-]{36}$/;
const SECRET_HEX = /^[0-9a-f]{64}$/;
const PART_INDEX_FILE = /^\d{1,7}$/;
const META_FILENAME = 'meta.json';

export type PartState = 'waiting' | 'ready' | 'released';
export type ParcelHttpVerb = 'PUT' | 'GET';

export interface ParcelPart {
  readonly bytes: number;
  state: PartState;
  /** Epoch milliseconds when this part landed on disk (`state === 'ready'`). */
  readyAt?: number;
}

export interface ParcelDrop {
  readonly id: string;
  /** Authenticated wire node that owns this parcel; other nodes cannot see, take, or release it. */
  readonly owner: string;
  readonly parcelId: string;
  until: number;
  readonly parts: Map<number, ParcelPart>;
}

const PersistedPartSchema = z.strictObject({
  index: z.number().int().min(0).max(1_048_575),
  bytes: z.number().int().min(1).max(MAX_PART_BYTES),
  state: z.enum(['waiting', 'ready', 'released']),
  readyAt: z.number().int().nonnegative().optional(),
});

const PersistedDropSchema = z.strictObject({
  version: z.literal(1),
  id: z.string().regex(DROP_NAME),
  owner: z.string().min(1).max(128),
  parcelId: z.string().regex(/^[A-Za-z0-9_-]{1,128}$/),
  until: z.number().int().nonnegative(),
  parts: z.array(PersistedPartSchema).min(1).max(MAX_PARCEL_PARTS),
});

export class ParcelRefused extends Error {
  constructor(
    readonly status: 409 | 410 | 413,
    readonly error: ParcelRefusal['error'],
    detail: string,
  ) {
    super(detail);
  }
}

export interface ParcelStoreOptions {
  readonly dir: string;
  readonly publicBaseUrl: string;
  readonly limitBytes: number;
  readonly keepFreeBytes: number;
  readonly untakenMs: number;
  readonly ttlMs: number;
  /** Optional clock override for deterministic tests. */
  readonly now?: () => number;
  /** Optional filesystem available-bytes reader (defaults to `statfsSync(root)`). */
  readonly diskFreeBytes?: () => number;
}

function loadOrCreateSecret(dir: string): Buffer {
  mkdirSync(dir, { recursive: true, mode: 0o700 });
  const secretPath = join(dir, 'secret');
  if (existsSync(secretPath)) {
    const raw = readFileSync(secretPath, 'utf8').trim();
    if (!SECRET_HEX.test(raw)) {
      throw new Error(
        `parcel signing secret at ${secretPath} is damaged (expected 64 hex chars)`,
      );
    }
    return Buffer.from(raw, 'hex');
  }
  const secret = randomBytes(32);
  writePrivateText(secretPath, `${secret.toString('hex')}\n`);
  return secret;
}

function readDiskAvailableBytes(path: string): number {
  try {
    const stat = statfsSync(path);
    return Number(stat.bavail) * Number(stat.bsize);
  } catch (error) {
    wireLogger.error('[wire:parcels] statfs failed; treating disk free space as zero', {
      path,
      error: String(error).slice(0, 200),
    });
    return 0;
  }
}

/**
 * Durable parcel store backed by `<dir>/parcels/<dropId>/meta.json` and a persistent `0600` HMAC
 * secret at `<dir>/secret`.
 *
 * - Survives process restarts without losing booked or ready parts, and keeps previously issued
 *   signed `putUrl`s valid.
 * - Cleans up orphan files and `.partial` leftovers at startup.
 * - Enforces both `limitBytes` and live filesystem `keepFreeBytes` before booking.
 * - Expires any drop whose oldest ready part sits untaken for `untakenMs`, while unreceived
 *   parcels live until their `reserve` booking deadline `until` — all via one `unref` timer.
 */
export class ParcelStore {
  readonly root: string;
  readonly limitBytes: number;
  private readonly keepFreeBytes: number;
  private readonly untakenMs: number;
  private readonly ttlMs: number;
  private readonly now: () => number;
  private readonly diskFreeBytes: () => number;
  private readonly secret: Buffer;
  private publicBaseUrl: string;
  private readonly drops = new Map<string, ParcelDrop>();
  /** Nodes that received `no-room`; notified via `room` once space frees up. */
  private readonly refusedForRoom = new Set<string>();
  private readonly followers = new Map<string, Set<(item: ParcelFollowItem) => void>>();
  /** Single one-shot timer armed to the earliest effective deadline across all held drops. */
  private expiryTimer: ReturnType<typeof setTimeout> | undefined;

  constructor(options: ParcelStoreOptions) {
    this.root = join(options.dir, 'parcels');
    this.limitBytes = options.limitBytes;
    this.keepFreeBytes = options.keepFreeBytes;
    this.untakenMs = options.untakenMs;
    this.ttlMs = options.ttlMs;
    this.now = options.now ?? Date.now;
    this.publicBaseUrl = options.publicBaseUrl.replace(/\/+$/, '');
    this.secret = loadOrCreateSecret(options.dir);
    mkdirSync(this.root, { recursive: true, mode: 0o700 });
    this.diskFreeBytes =
      options.diskFreeBytes ?? (() => readDiskAvailableBytes(this.root));
    this.recoverFromDisk();
    this.armExpiry();
  }

  setPublicBaseUrl(baseUrl: string): void {
    this.publicBaseUrl = baseUrl.replace(/\/+$/, '');
  }

  /** Total bytes currently reserved (`waiting`) or stored on disk (`ready`). */
  reservedBytes(): number {
    let total = 0;
    for (const drop of this.drops.values()) {
      for (const part of drop.parts.values()) {
        if (part.state !== 'released') total += part.bytes;
      }
    }
    return total;
  }

  /** Effective free bytes bounded by both `limitBytes` and live filesystem `keepFreeBytes`. */
  freeBytes(): number {
    let waitingBytes = 0;
    let readyBytes = 0;
    for (const drop of this.drops.values()) {
      for (const part of drop.parts.values()) {
        if (part.state === 'waiting') waitingBytes += part.bytes;
        else if (part.state === 'ready') readyBytes += part.bytes;
      }
    }
    const byLimit = Math.max(0, this.limitBytes - waitingBytes - readyBytes);
    // `readyBytes` already occupy blocks on the filesystem, so only `waitingBytes` are subtracted from disk availability.
    const byDisk = Math.max(0, this.diskFreeBytes() - this.keepFreeBytes - waitingBytes);
    return Math.min(byLimit, byDisk);
  }

  fileOf(drop: ParcelDrop, index: number): string {
    return join(this.root, drop.id, String(index));
  }

  hasDrop(id: string): boolean {
    return this.drops.has(id);
  }

  /** Looks up and authenticates a signed `PUT` or `GET` `/parcels/<dropId>/<index>?until=...&sig=...` request. */
  verify(
    verb: ParcelHttpVerb,
    dropId: string,
    index: number,
    untilRaw: string,
    sigRaw: string,
  ):
    | { ok: true; drop: ParcelDrop; part: ParcelPart }
    | { ok: false; status: 403 | 404; reason: string } {
    const drop = this.drops.get(dropId);
    const part = drop?.parts.get(index);
    if (drop === undefined || part === undefined) {
      return { ok: false, status: 404, reason: 'unknown' };
    }
    const said = Buffer.from(sigRaw);
    const expected = Buffer.from(this.sign(verb, drop, index, untilRaw));
    const untilMs = Number(untilRaw);
    if (
      said.byteLength !== expected.byteLength ||
      !timingSafeEqual(said, expected) ||
      !Number.isFinite(untilMs) ||
      untilMs <= this.now()
    ) {
      return { ok: false, status: 403, reason: 'signature' };
    }
    return { ok: true, drop, part };
  }

  /** Books room for a parcel or resumes an existing booking with the exact same part table. */
  reserve(owner: string, input: ParcelReserveInput): ParcelReserveOutput {
    const until = this.now() + Math.min(input.ttlSeconds * 1000, this.ttlMs);
    let drop = this.find(owner, input.parcelId);
    if (drop === undefined) {
      const asked = input.parts.reduce((sum, part) => sum + part.bytes, 0);
      if (asked > this.limitBytes) {
        throw new ParcelRefused(
          413,
          'too-large',
          `the limit is ${this.limitBytes} bytes`,
        );
      }
      const available = this.freeBytes();
      if (asked > available) {
        this.refusedForRoom.add(owner);
        wireLogger.info('[wire:parcels] reservation refused: no room', {
          owner,
          parcelId: input.parcelId,
          askedBytes: asked,
          freeBytes: available,
          limitBytes: this.limitBytes,
        });
        return { status: 'no-room', freeBytes: available, limitBytes: this.limitBytes };
      }
      drop = {
        id: randomUUID(),
        owner,
        parcelId: input.parcelId,
        until,
        parts: new Map(
          input.parts.map(({ index, bytes }) => [index, { bytes, state: 'waiting' }]),
        ),
      };
      mkdirSync(join(this.root, drop.id), { recursive: true, mode: 0o700 });
      this.persistDrop(drop);
      this.drops.set(drop.id, drop);
      wireLogger.info('[wire:parcels] parcel reserved', {
        owner,
        dropId: drop.id,
        parcelId: drop.parcelId,
        parts: drop.parts.size,
        bytes: asked,
      });
    } else {
      const held = drop.parts;
      if (
        held.size !== input.parts.length ||
        input.parts.some((part) => held.get(part.index)?.bytes !== part.bytes)
      ) {
        throw new ParcelRefused(
          409,
          'different-parts',
          'this parcel is booked with other parts: release it first, or name another one',
        );
      }
      const nextUntil = Math.max(drop.until, until);
      this.persistDrop(drop, { until: nextUntil });
      drop.until = nextUntil;
    }
    this.armExpiry();
    const booked = drop;
    return {
      status: 'reserved',
      parcelId: booked.parcelId,
      expiresAt: new Date(booked.until).toISOString(),
      parts: [...booked.parts].map(([index, part]) => ({
        index,
        bytes: part.bytes,
        state: part.state,
        putUrl: part.state === 'waiting' ? this.urlOf('PUT', booked, index) : null,
      })),
    };
  }

  /** Marks an uploaded part as ready on disk, arms the `untakenMs` deadline, and notifies its owner. */
  markReady(drop: ParcelDrop, index: number): PartState {
    const part = drop.parts.get(index);
    if (part === undefined) return 'released';
    if (part.state !== 'waiting') return part.state;
    const readyAt = this.now();
    // Persist metadata BEFORE mutating in-memory state so a failed disk write never leaves the
    // part marked `'ready'` (which would silently answer 200 on retry without notifying the owner).
    this.persistDrop(drop, {
      partOverride: { index, state: 'ready', readyAt },
    });
    part.state = 'ready';
    part.readyAt = readyAt;
    this.armExpiry();
    this.say(drop.owner, {
      kind: 'ready',
      parcelId: drop.parcelId,
      index,
      bytes: part.bytes,
      getUrl: this.urlOf('GET', drop, index),
    });
    wireLogger.info('[wire:parcels] part ready', {
      owner: drop.owner,
      dropId: drop.id,
      parcelId: drop.parcelId,
      index,
      bytes: part.bytes,
    });
    return 'ready';
  }

  /** Subscribes `owner` to parcel events; emits full current `state` synchronously on attach. */
  follow(owner: string, follower: (item: ParcelFollowItem) => void): () => void {
    const held = this.followers.get(owner) ?? new Set();
    held.add(follower);
    this.followers.set(owner, held);
    follower({
      kind: 'state',
      freeBytes: this.freeBytes(),
      parcels: [...this.drops.values()]
        .filter((drop) => drop.owner === owner)
        .map((drop) => ({
          parcelId: drop.parcelId,
          expiresAt: new Date(drop.until).toISOString(),
          parts: [...drop.parts].map(([index, { bytes, state }]) => ({
            index,
            bytes,
            state,
            getUrl: state === 'ready' ? this.urlOf('GET', drop, index) : null,
          })),
        })),
    });
    return () => {
      held.delete(follower);
      if (held.size === 0) this.followers.delete(owner);
    };
  }

  /** Resolves the on-disk path of a ready part owned by `owner`, refusing waiting or gone parts. */
  fileFor(owner: string, parcelId: string, index: number): string {
    const drop = this.find(owner, parcelId);
    const part = drop?.parts.get(index);
    if (drop === undefined || part === undefined || part.state === 'released') {
      throw new ParcelRefused(410, 'gone', 'this part is not held');
    }
    if (part.state === 'waiting') {
      throw new ParcelRefused(409, 'waiting', 'this part has not come yet');
    }
    return this.fileOf(drop, index);
  }

  /** Deletes named parts (or the whole parcel) immediately and notifies nodes waiting for room. */
  async release(
    owner: string,
    parcelId: string,
    indexes?: readonly number[],
  ): Promise<{ freeBytes: number }> {
    const drop = this.find(owner, parcelId);
    if (drop !== undefined) {
      const targets = indexes ?? [...drop.parts.keys()];
      let changed = false;
      for (const index of targets) {
        const part = drop.parts.get(index);
        if (part === undefined || part.state === 'released') continue;
        const was = part.state;
        part.state = 'released';
        part.readyAt = undefined;
        changed = true;
        if (was === 'ready') await rm(this.fileOf(drop, index), { force: true });
        wireLogger.info('[wire:parcels] part released', {
          owner: drop.owner,
          dropId: drop.id,
          parcelId: drop.parcelId,
          index,
          bytes: part.bytes,
        });
      }
      if ([...drop.parts.values()].every((part) => part.state === 'released')) {
        this.drops.delete(drop.id);
        await rm(join(this.root, drop.id), { recursive: true, force: true });
      } else if (changed) {
        this.persistDrop(drop);
      }
      this.armExpiry();
      this.notifyRoom();
    }
    return { freeBytes: this.freeBytes() };
  }

  /** Stops the expiry timer while keeping persisted parcels intact on disk for the next start. */
  stop(): void {
    clearTimeout(this.expiryTimer);
    this.expiryTimer = undefined;
  }

  private find(owner: string, parcelId: string): ParcelDrop | undefined {
    for (const drop of this.drops.values()) {
      if (drop.owner === owner && drop.parcelId === parcelId) return drop;
    }
    return undefined;
  }

  /** Earliest of the parcel's booking deadline and `readyAt + untakenMs` for any uncollected part. */
  private effectiveDeadline(drop: ParcelDrop): number {
    let deadline = drop.until;
    for (const part of drop.parts.values()) {
      if (part.state === 'ready' && part.readyAt !== undefined) {
        const untakenDeadline = part.readyAt + this.untakenMs;
        if (untakenDeadline < deadline) deadline = untakenDeadline;
      }
    }
    return deadline;
  }

  private sign(
    verb: ParcelHttpVerb,
    drop: ParcelDrop,
    index: number,
    until: string,
  ): string {
    return createHmac('sha256', this.secret)
      .update(`${verb}\n${drop.id}\n${index}\n${drop.parts.get(index)?.bytes}\n${until}`)
      .digest('hex');
  }

  private urlOf(verb: ParcelHttpVerb, drop: ParcelDrop, index: number): string {
    const until = String(drop.until);
    return `${this.publicBaseUrl}/parcels/${drop.id}/${index}?until=${until}&sig=${this.sign(verb, drop, index, until)}`;
  }

  private persistDrop(
    drop: ParcelDrop,
    override?: {
      readonly until?: number;
      readonly partOverride?: {
        readonly index: number;
        readonly state: PartState;
        readonly readyAt?: number;
      };
    },
  ): void {
    const metaPath = join(this.root, drop.id, META_FILENAME);
    const payload = {
      version: 1 as const,
      id: drop.id,
      owner: drop.owner,
      parcelId: drop.parcelId,
      until: override?.until ?? drop.until,
      parts: [...drop.parts].map(([index, part]) => {
        const effective =
          override?.partOverride !== undefined && override.partOverride.index === index
            ? override.partOverride
            : part;
        return {
          index,
          bytes: part.bytes,
          state: effective.state,
          ...(effective.readyAt === undefined ? {} : { readyAt: effective.readyAt }),
        };
      }),
    };
    writePrivateText(metaPath, `${JSON.stringify(payload, null, 2)}\n`);
  }

  private recoverFromDisk(): void {
    const current = this.now();
    for (const entry of readdirSync(this.root)) {
      const entryPath = join(this.root, entry);
      if (!DROP_NAME.test(entry)) {
        rmSync(entryPath, { recursive: true, force: true });
        continue;
      }
      const metaPath = join(entryPath, META_FILENAME);
      const reading = readJsonOnce(metaPath, PersistedDropSchema, {
        limit: MAX_CONFIG_FILE_BYTES,
      });
      if (reading.state !== 'read' || reading.value.id !== entry) {
        rmSync(entryPath, { recursive: true, force: true });
        continue;
      }
      const persisted = reading.value;
      const parts = new Map<number, ParcelPart>();
      let dirty = false;
      for (const item of persisted.parts) {
        if (item.state === 'ready') {
          const partPath = join(entryPath, String(item.index));
          let validFile = false;
          try {
            const st = statSync(partPath);
            validFile = st.isFile() && st.size === item.bytes;
          } catch {
            validFile = false;
          }
          if (validFile) {
            parts.set(item.index, {
              bytes: item.bytes,
              state: 'ready',
              readyAt: item.readyAt ?? current,
            });
          } else {
            parts.set(item.index, { bytes: item.bytes, state: 'waiting' });
            dirty = true;
          }
        } else {
          parts.set(item.index, { bytes: item.bytes, state: item.state });
        }
      }
      const drop: ParcelDrop = {
        id: persisted.id,
        owner: persisted.owner,
        parcelId: persisted.parcelId,
        until: persisted.until,
        parts,
      };
      if (
        [...parts.values()].every((part) => part.state === 'released') ||
        this.effectiveDeadline(drop) <= current
      ) {
        rmSync(entryPath, { recursive: true, force: true });
        continue;
      }
      // Remove any `.partial` uploads or stray files not belonging to a verified ready part.
      for (const child of readdirSync(entryPath)) {
        if (child === META_FILENAME) continue;
        const keep =
          PART_INDEX_FILE.test(child) && parts.get(Number(child))?.state === 'ready';
        if (!keep) rmSync(join(entryPath, child), { recursive: true, force: true });
      }
      if (dirty) this.persistDrop(drop);
      this.drops.set(drop.id, drop);
    }
  }

  private say(owner: string, item: ParcelFollowItem): void {
    for (const follower of this.followers.get(owner) ?? []) follower(item);
  }

  private notifyRoom(): void {
    if (this.refusedForRoom.size === 0) return;
    const freeNow = this.freeBytes();
    const refused = [...this.refusedForRoom];
    this.refusedForRoom.clear();
    for (const owner of refused) this.say(owner, { kind: 'room', freeBytes: freeNow });
  }

  /** One `unref` timer armed to the earliest drop/untaken deadline; zero timers in idle. */
  private armExpiry(): void {
    clearTimeout(this.expiryTimer);
    this.expiryTimer = undefined;
    let next = Number.POSITIVE_INFINITY;
    for (const drop of this.drops.values()) {
      const deadline = this.effectiveDeadline(drop);
      if (deadline < next) next = deadline;
    }
    if (!Number.isFinite(next)) return;
    this.expiryTimer = setTimeout(
      () => {
        this.expiryTimer = undefined;
        const current = this.now();
        let expiredAny = false;
        for (const drop of [...this.drops.values()]) {
          if (this.effectiveDeadline(drop) > current) continue;
          this.drops.delete(drop.id);
          rmSync(join(this.root, drop.id), { recursive: true, force: true });
          expiredAny = true;
          wireLogger.info('[wire:parcels] parcel expired', {
            owner: drop.owner,
            dropId: drop.id,
            parcelId: drop.parcelId,
          });
          this.say(drop.owner, { kind: 'expired', parcelId: drop.parcelId });
        }
        if (expiredAny) this.notifyRoom();
        this.armExpiry();
      },
      Math.max(0, next - this.now()),
    );
    this.expiryTimer.unref();
  }
}
