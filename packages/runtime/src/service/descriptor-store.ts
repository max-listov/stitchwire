import { stat } from 'node:fs/promises';
import { parseJsonBytes, RegularFileError, readRegularFile } from 'stitchkit/files';
import { SERVICE_MAX_DESCRIPTOR_BYTES } from '../../../contracts/src/service/contracts.ts';
import {
  type ServiceBinding,
  type ServiceDescriptor,
  ServiceDescriptorSchema,
} from '../../../contracts/src/service/policy-schema.ts';

export type DescriptorLoad =
  | { state: 'loaded'; descriptor: ServiceDescriptor }
  | { state: 'invalid' | 'unavailable'; detail: string };

/**
 * Maximum valid descriptors retained per store. Bounds memory across changing paths;
 * the oldest inserted entry is evicted on insert once this ceiling is reached.
 */
const MAX_CACHED_DESCRIPTORS = 256;

/**
 * Racy-stat safety window in nanoseconds (3 seconds). An in-place rewrite within a coarse
 * filesystem timestamp tick or under clock skew can keep identical stat metadata; within this
 * window (or when file timestamps sit in the future) bytes are re-read and compared before reuse.
 */
const RACY_STAMP_NS = 3_000_000_000n;

type FileStamp = {
  dev: bigint;
  ino: bigint;
  size: bigint;
  mtimeNs: bigint;
  ctimeNs: bigint;
};

type CachedDescriptor = FileStamp & {
  rawBytes: Uint8Array;
  descriptor: ServiceDescriptor;
};

function sameStamp(left: FileStamp, right: FileStamp): boolean {
  return (
    left.dev === right.dev &&
    left.ino === right.ino &&
    left.size === right.size &&
    left.mtimeNs === right.mtimeNs &&
    left.ctimeNs === right.ctimeNs
  );
}

async function readRegularStamp(path: string): Promise<FileStamp | null> {
  try {
    const metadata = await stat(path, { bigint: true });
    if (!metadata.isFile()) return null;
    return {
      dev: metadata.dev,
      ino: metadata.ino,
      size: metadata.size,
      mtimeNs: metadata.mtimeNs,
      ctimeNs: metadata.ctimeNs,
    };
  } catch {
    return null;
  }
}

function matchBinding(
  descriptor: ServiceDescriptor,
  binding: ServiceBinding,
): DescriptorLoad {
  if (descriptor.service !== binding.service)
    return {
      state: 'invalid',
      detail: `descriptor service '${descriptor.service}' does not match binding '${binding.service}'`,
    };
  return { state: 'loaded', descriptor };
}

/** Each invocation validates one bounded, stable regular-file snapshot. */
export class ServiceDescriptorStore {
  /** Bounded cache of valid parsed descriptors keyed by `descriptorPath`, fail-closed on any stat change or refusal. */
  private readonly cache = new Map<string, CachedDescriptor>();

  constructor(private readonly nowMs: () => number = Date.now) {}

  protected readFile(path: string, signal?: AbortSignal): Promise<Uint8Array> {
    return readRegularFile(path, {
      limit: SERVICE_MAX_DESCRIPTOR_BYTES,
      signal,
    });
  }

  private remember(path: string, entry: CachedDescriptor): void {
    if (!this.cache.has(path) && this.cache.size >= MAX_CACHED_DESCRIPTORS) {
      const oldest = this.cache.keys().next().value;
      if (oldest !== undefined) this.cache.delete(oldest);
    }
    this.cache.set(path, entry);
  }

  private parseAndCache(
    path: string,
    binding: ServiceBinding,
    body: Uint8Array,
    before: FileStamp | null,
    after: FileStamp | null,
  ): DescriptorLoad {
    const parsed = ServiceDescriptorSchema.safeParse(parseJsonBytes(body));
    if (!parsed.success) {
      this.cache.delete(path);
      return {
        state: 'invalid',
        detail: parsed.error.issues
          .map((issue) => `${issue.path.join('.')}: ${issue.message}`)
          .join('; '),
      };
    }
    const matched = matchBinding(parsed.data, binding);
    if (matched.state !== 'loaded') {
      this.cache.delete(path);
      return matched;
    }
    if (before !== null && after !== null && sameStamp(before, after)) {
      this.remember(path, { ...after, rawBytes: body, descriptor: parsed.data });
    } else {
      this.cache.delete(path);
    }
    return matched;
  }

  async load(binding: ServiceBinding, signal?: AbortSignal): Promise<DescriptorLoad> {
    try {
      signal?.throwIfAborted();
      const path = binding.descriptorPath;
      const before = await readRegularStamp(path);
      signal?.throwIfAborted();
      if (before === null) {
        // Non-regular or missing path: evict any cached snapshot and fall through to `readRegularFile`
        // so `not-regular -> invalid` and OS refusal causes remain authoritative.
        this.cache.delete(path);
      } else {
        const cached = this.cache.get(path);
        if (cached !== undefined && sameStamp(before, cached)) {
          const nowNs = BigInt(this.nowMs()) * 1_000_000n;
          if (
            nowNs - before.mtimeNs >= RACY_STAMP_NS &&
            nowNs - before.ctimeNs >= RACY_STAMP_NS
          ) {
            return matchBinding(cached.descriptor, binding);
          }
          const body = await this.readFile(path, signal);
          if (Buffer.compare(body, cached.rawBytes) === 0) {
            return matchBinding(cached.descriptor, binding);
          }
          const after = await readRegularStamp(path);
          signal?.throwIfAborted();
          return this.parseAndCache(path, binding, body, before, after);
        }
      }
      const body = await this.readFile(path, signal);
      const after = before === null ? null : await readRegularStamp(path);
      signal?.throwIfAborted();
      return this.parseAndCache(path, binding, body, before, after);
    } catch (error) {
      this.cache.delete(binding.descriptorPath);
      return {
        state:
          error instanceof RegularFileError && error.reason !== 'changed'
            ? 'invalid'
            : 'unavailable',
        // What the parser said is the cause of the refusal; without it the owner reads only "not JSON".
        detail:
          error instanceof RegularFileError
            ? `descriptor ${error.message}${error.cause === undefined ? '' : `: ${String(error.cause)}`}`
            : String(error),
      };
    }
  }
}
