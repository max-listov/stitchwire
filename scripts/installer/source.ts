import { createHash } from 'node:crypto';
import {
  closeSync,
  constants as fsConstants,
  fstatSync,
  fsyncSync,
  openSync,
  readSync,
  unlinkSync,
  writeSync,
} from 'node:fs';
import { join, resolve } from 'node:path';
import { InstallerAbortError, ReleaseSetError } from './cli.ts';
import {
  fetchBytes,
  fetchToFile,
  MAX_ARTIFACT_BYTES,
  MAX_METADATA_BYTES,
  type TransportOptions,
} from './transport.ts';

/**
 * Where a release set comes from: the published release over the network, or the same files in a
 * local folder. Both are read through this one shape, so a folder is checked by exactly the
 * signature and checksums a download is: the folder is a delivery path, never a trust root.
 */
export type ReleaseSource = {
  /** A URL or a folder path, for progress messages. */
  readonly origin: string;
  /** A small file (manifest, checksum list, signature), bounded by the metadata limit. */
  readMetadata(name: string): Promise<Uint8Array>;
  /** An artifact copied to `dest` (created exclusively, mode 0600), hashed on the way. */
  saveArtifact(name: string, dest: string): Promise<{ bytes: number; sha256: string }>;
  /**
   * Holds the files this machine will not install to the signed list as well. A folder has all of
   * them at hand, and one damaged file says the copy is not the release that was signed. Over the
   * network it does nothing: that would download every other platform's files to look at them.
   */
  verifyListed(sums: ReadonlyMap<string, string>): Promise<void>;
};

export function networkSource(
  baseUrl: string,
  transport: TransportOptions,
): ReleaseSource {
  return {
    origin: baseUrl,
    readMetadata: (name) => fetchBytes(`${baseUrl}/${name}`, transport),
    saveArtifact: (name, dest) => fetchToFile(`${baseUrl}/${name}`, dest, transport),
    verifyListed: async () => {},
  };
}

/** Release file names are flat: a name that could leave the folder is not one of them. */
const FILE_NAME_PATTERN = /^[A-Za-z0-9][A-Za-z0-9._-]*$/;
const CHUNK_BYTES = 1024 * 1024;

function openMember(
  folder: string,
  name: string,
  maxBytes: number,
): { fd: number; size: number } {
  if (!FILE_NAME_PATTERN.test(name))
    throw new ReleaseSetError(`release file name '${name}' is not a plain name`);
  const path = join(folder, name);
  let fd: number;
  try {
    // A link inside the folder could point anywhere; the set is regular files.
    fd = openSync(path, fsConstants.O_RDONLY | fsConstants.O_NOFOLLOW);
  } catch (cause) {
    throw new ReleaseSetError(`${path} cannot be opened as a regular file`, { cause });
  }
  const stat = fstatSync(fd);
  if (!stat.isFile()) {
    closeSync(fd);
    throw new ReleaseSetError(`${path} is not a regular file`);
  }
  if (stat.size > maxBytes) {
    closeSync(fd);
    throw new ReleaseSetError(`${path} exceeds the maximum size of ${maxBytes} bytes`);
  }
  return { fd, size: stat.size };
}

export function folderSource(folder: string, signal?: AbortSignal): ReleaseSource {
  const root = resolve(folder);
  const checkAbort = (): void => {
    if (signal?.aborted)
      throw new InstallerAbortError('copy interrupted', { cause: signal.reason });
  };
  return {
    origin: root,
    async readMetadata(name) {
      checkAbort();
      const { fd, size } = openMember(root, name, MAX_METADATA_BYTES);
      try {
        const bytes = new Uint8Array(size);
        let offset = 0;
        while (offset < size) {
          const read = readSync(fd, bytes, offset, size - offset, offset);
          if (read === 0) break;
          offset += read;
        }
        // A file that shrank while it was read is not the file that was listed.
        if (offset !== size)
          throw new ReleaseSetError(`${join(root, name)} changed while it was read`);
        return bytes;
      } finally {
        closeSync(fd);
      }
    },
    async verifyListed(sums) {
      for (const [name, wanted] of sums) {
        const { fd, size } = openMember(root, name, MAX_ARTIFACT_BYTES);
        try {
          const hash = createHash('sha256');
          const buffer = new Uint8Array(CHUNK_BYTES);
          let total = 0;
          while (total < size) {
            checkAbort();
            const read = readSync(fd, buffer, 0, buffer.byteLength, total);
            if (read === 0) break;
            total += read;
            hash.update(buffer.subarray(0, read));
          }
          const got = hash.digest('hex');
          if (got !== wanted)
            throw new ReleaseSetError(
              `${name} checksum mismatch (expected ${wanted}, got ${got})`,
            );
        } finally {
          closeSync(fd);
        }
      }
    },
    async saveArtifact(name, dest) {
      checkAbort();
      const { fd, size } = openMember(root, name, MAX_ARTIFACT_BYTES);
      let out: number | null = null;
      try {
        out = openSync(
          dest,
          fsConstants.O_WRONLY |
            fsConstants.O_CREAT |
            fsConstants.O_EXCL |
            fsConstants.O_NOFOLLOW,
          0o600,
        );
        const hash = createHash('sha256');
        const buffer = new Uint8Array(CHUNK_BYTES);
        let total = 0;
        while (true) {
          checkAbort();
          const read = readSync(fd, buffer, 0, buffer.byteLength, total);
          if (read === 0) break;
          total += read;
          if (total > MAX_ARTIFACT_BYTES)
            throw new ReleaseSetError(
              `${join(root, name)} exceeds the maximum size of ${MAX_ARTIFACT_BYTES} bytes`,
            );
          const chunk = buffer.subarray(0, read);
          hash.update(chunk);
          let written = 0;
          while (written < read)
            written += writeSync(out, chunk, written, read - written);
        }
        if (total !== size)
          throw new ReleaseSetError(`${join(root, name)} changed while it was copied`);
        fsyncSync(out);
        closeSync(out);
        out = null;
        return { bytes: total, sha256: hash.digest('hex') };
      } catch (error) {
        if (out !== null) {
          try {
            closeSync(out);
          } catch {
            // Best-effort close before removing the partial copy.
          }
          try {
            unlinkSync(dest);
          } catch {
            // The partial copy may not exist.
          }
        }
        throw error;
      } finally {
        closeSync(fd);
      }
    },
  };
}
