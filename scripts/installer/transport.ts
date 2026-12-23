import { createHash, X509Certificate } from 'node:crypto';
import {
  closeSync,
  constants as fsConstants,
  fsyncSync,
  openSync,
  readFileSync,
  statSync,
  unlinkSync,
  writeSync,
} from 'node:fs';
import { InstallerAbortError, InstallerError, ReleaseSetError } from './cli.ts';

/** Maximum HTTP redirect hops allowed per download to stop redirect loops cleanly. */
const MAX_REDIRECTS = 10;
/** Total deadline across redirects and transfer for release metadata (`manifest.json`, `SHA256SUMS`, `.sig`). */
const METADATA_TIMEOUT_MS = 30_000;
/** Total deadline across redirects and streaming transfer for runtime, sidecar, or macOS `.app` artifacts. */
const ARTIFACT_TIMEOUT_MS = 300_000;
/** Upper byte ceiling on release metadata responses (`manifest.json`, `SHA256SUMS`, `SHA256SUMS.sig`). */
export const MAX_METADATA_BYTES = 1 * 1024 * 1024;
/** Upper byte ceiling on artifact downloads (runtime binary, native sidecar, macOS `.app` archive). */
export const MAX_ARTIFACT_BYTES = 256 * 1024 * 1024;

const REDIRECT_STATUSES = new Set([301, 302, 303, 307, 308]);
const IPV4_LOOPBACK_PATTERN = /^127\.(\d{1,3})\.(\d{1,3})\.(\d{1,3})$/;
const CERT_BEGIN_MARKER = '-----BEGIN CERTIFICATE-----';
const CERT_END_MARKER = '-----END CERTIFICATE-----';
const CERT_PEM_BLOCK_PATTERN =
  /-----BEGIN CERTIFICATE-----[\r\n]+[A-Za-z0-9+/=\r\n]+-----END CERTIFICATE-----/g;

export type FetchLike = (input: string, init?: BunFetchRequestInit) => Promise<Response>;

export type TransportOptions = {
  caPem?: string;
  signal?: AbortSignal;
  fetchImpl?: FetchLike;
  metadataTimeoutMs?: number;
  artifactTimeoutMs?: number;
  maxMetadataBytes?: number;
  maxArtifactBytes?: number;
};

export function isLoopbackHost(hostname: string): boolean {
  if (hostname === 'localhost' || hostname === '[::1]') return true;
  const match = IPV4_LOOPBACK_PATTERN.exec(hostname);
  if (!match) return false;
  return match.slice(1).every((part) => {
    const octet = Number(part);
    return Number.isInteger(octet) && octet >= 0 && octet <= 255;
  });
}

/**
 * Validates `STITCHWIRE_RELEASE_BASE`: credentials, query strings and fragments (including empty
 * trailing `?` or `#`) are refused before protocol branching; `https://` is permitted anywhere and
 * plain `http://` only on strict loopback.
 */
export function validateReleaseBase(rawBase: string): string {
  let url: URL;
  try {
    url = new URL(rawBase);
  } catch (cause) {
    throw new InstallerError(
      'STITCHWIRE_RELEASE_BASE must be an https:// URL (http:// on loopback only)',
      {
        cause,
      },
    );
  }

  // Check credentials BEFORE protocol branching so https://user@host is refused too.
  if (url.username !== '' || url.password !== '') {
    throw new InstallerError('STITCHWIRE_RELEASE_BASE must not carry credentials');
  }
  // Check raw/href `?` and `#` too: WHATWG `new URL('https://host/p?').search` is '' while href keeps '?'.
  if (
    rawBase.includes('?') ||
    rawBase.includes('#') ||
    url.href.includes('?') ||
    url.href.includes('#') ||
    url.search !== '' ||
    url.hash !== ''
  ) {
    throw new InstallerError(
      'STITCHWIRE_RELEASE_BASE must not include a query string or fragment',
    );
  }

  if (url.protocol === 'https:') {
    return url.href.replace(/\/+$/, '');
  }
  if (url.protocol === 'http:') {
    if (isLoopbackHost(url.hostname)) {
      return url.href.replace(/\/+$/, '');
    }
    throw new InstallerError(
      'plain http:// is refused outside loopback (127.0.0.0/8, ::1, localhost); use an https:// STITCHWIRE_RELEASE_BASE',
    );
  }
  throw new InstallerError(
    'STITCHWIRE_RELEASE_BASE must be an https:// URL (http:// on loopback only)',
  );
}

export function resolveReleaseBase(params: {
  releaseBase: string | null;
  repo: string;
  pinnedVersion: string | null;
}): string {
  if (params.releaseBase !== null) {
    return validateReleaseBase(params.releaseBase);
  }
  if (params.pinnedVersion !== null) {
    return `https://github.com/${params.repo}/releases/download/v${params.pinnedVersion}`;
  }
  return `https://github.com/${params.repo}/releases/latest/download`;
}

/**
 * Loads and validates an explicit `CURL_CA_BUNDLE` PEM file if set. Bun honors `SSL_CERT_FILE` and
 * `NODE_EXTRA_CA_CERTS` natively without needing a `tls.ca` override.
 */
export function loadCustomCa(curlCaBundlePath: string | null): string | undefined {
  if (curlCaBundlePath === null) return undefined;
  let isRegularFile = false;
  try {
    isRegularFile = statSync(curlCaBundlePath).isFile();
  } catch (cause) {
    throw new InstallerError(`cannot read CURL_CA_BUNDLE (${curlCaBundlePath})`, {
      cause,
    });
  }
  if (!isRegularFile) {
    throw new InstallerError(
      `CURL_CA_BUNDLE (${curlCaBundlePath}) is not a regular file`,
    );
  }

  let pem: string;
  try {
    pem = readFileSync(curlCaBundlePath, 'utf8');
  } catch (cause) {
    throw new InstallerError(`cannot read CURL_CA_BUNDLE (${curlCaBundlePath})`, {
      cause,
    });
  }

  const blocks = pem.match(CERT_PEM_BLOCK_PATTERN) ?? [];
  const beginCount = pem.split(CERT_BEGIN_MARKER).length - 1;
  const endCount = pem.split(CERT_END_MARKER).length - 1;
  if (blocks.length === 0 || beginCount !== blocks.length || endCount !== blocks.length) {
    throw new InstallerError(
      `CURL_CA_BUNDLE (${curlCaBundlePath}) does not contain a valid PEM certificate`,
    );
  }

  for (const block of blocks) {
    try {
      new X509Certificate(block);
    } catch (cause) {
      throw new InstallerError(
        `CURL_CA_BUNDLE (${curlCaBundlePath}) contains an invalid X.509 certificate`,
        {
          cause,
        },
      );
    }
  }
  return blocks.join('\n');
}

function combineSignals(timeoutMs: number, shutdownSignal?: AbortSignal): AbortSignal {
  const timeoutSignal = AbortSignal.timeout(timeoutMs);
  return shutdownSignal
    ? AbortSignal.any([timeoutSignal, shutdownSignal])
    : timeoutSignal;
}

const LOCAL_SYSCALLS = new Set(['open', 'write', 'fsync', 'close']);

function classifyFetchFailure(
  initialUrl: string,
  err: unknown,
  shutdownSignal?: AbortSignal,
): Error {
  if (shutdownSignal?.aborted) {
    return new InstallerAbortError('download interrupted', {
      cause: shutdownSignal.reason,
    });
  }
  if (err instanceof InstallerError || err instanceof InstallerAbortError) return err;
  const detail = err instanceof Error ? err.message : String(err);
  // A full disk or an unwritable staging directory is this machine's fault, not the release's.
  if (err instanceof Error && LOCAL_SYSCALLS.has(String(Reflect.get(err, 'syscall'))))
    return new InstallerError(`cannot store ${initialUrl}: ${detail}`, { cause: err });
  return new ReleaseSetError(`cannot fetch ${initialUrl}: ${detail}`, { cause: err });
}

async function cancelBodySafely(body: ReadableStream<Uint8Array> | null): Promise<void> {
  if (body === null) return;
  try {
    await body.cancel();
  } catch {
    // Best-effort cancellation to release the underlying HTTP connection.
  }
}

async function openResponse(
  initialUrl: string,
  timeoutMs: number,
  options: TransportOptions,
): Promise<{ response: Response; combinedSignal: AbortSignal }> {
  const fetchFn = options.fetchImpl ?? fetch;
  const combinedSignal = combineSignals(timeoutMs, options.signal);
  let currentUrl: URL;
  try {
    currentUrl = new URL(initialUrl);
  } catch (cause) {
    throw new ReleaseSetError(`cannot fetch ${initialUrl}: invalid URL`, { cause });
  }

  for (let redirects = 0; ; redirects += 1) {
    if (options.signal?.aborted) {
      throw new InstallerAbortError('download interrupted', {
        cause: options.signal.reason,
      });
    }
    let response: Response;
    try {
      const init: BunFetchRequestInit = {
        method: 'GET',
        redirect: 'manual',
        signal: combinedSignal,
        ...(options.caPem !== undefined ? { tls: { ca: options.caPem } } : {}),
      };
      response = await fetchFn(currentUrl.href, init);
    } catch (err) {
      throw classifyFetchFailure(initialUrl, err, options.signal);
    }

    if (REDIRECT_STATUSES.has(response.status)) {
      await cancelBodySafely(response.body);
      if (redirects >= MAX_REDIRECTS) {
        throw new ReleaseSetError(
          `cannot fetch ${initialUrl}: too many redirects (limit ${MAX_REDIRECTS})`,
        );
      }
      const location = response.headers.get('location');
      if (!location) {
        throw new ReleaseSetError(
          `cannot fetch ${initialUrl}: redirect ${response.status} missing Location header`,
        );
      }
      let nextUrl: URL;
      try {
        nextUrl = new URL(location, currentUrl);
      } catch (cause) {
        throw new ReleaseSetError(
          `cannot fetch ${initialUrl}: invalid redirect Location '${location}'`,
          {
            cause,
          },
        );
      }
      // Check credentials BEFORE protocol check on every redirect hop.
      if (nextUrl.username !== '' || nextUrl.password !== '') {
        throw new ReleaseSetError(
          `cannot fetch ${initialUrl}: redirect target must not carry credentials`,
        );
      }
      // Every redirect hop must stay on https (parity with curl --proto-redir '=https').
      if (nextUrl.protocol !== 'https:') {
        const proto = nextUrl.protocol.replace(/:$/, '');
        throw new ReleaseSetError(
          `cannot fetch ${initialUrl}: redirect to protocol "${proto}" is not supported (redirects must use https)`,
        );
      }
      currentUrl = nextUrl;
      continue;
    }

    if (!response.ok) {
      await cancelBodySafely(response.body);
      throw new ReleaseSetError(`cannot fetch ${initialUrl}: HTTP ${response.status}`);
    }

    return { response, combinedSignal };
  }
}

async function checkDeclaredLengthOrCancel(
  initialUrl: string,
  response: Response,
  maxBytes: number,
): Promise<void> {
  const header = response.headers.get('content-length');
  if (header === null) return;
  const declared = Number(header);
  if (Number.isFinite(declared) && declared > maxBytes) {
    await cancelBodySafely(response.body);
    throw new ReleaseSetError(
      `cannot fetch ${initialUrl}: response exceeds maximum size of ${maxBytes} bytes`,
    );
  }
}

function throwIfSignalAborted(
  initialUrl: string,
  combinedSignal: AbortSignal,
  shutdownSignal?: AbortSignal,
): void {
  if (shutdownSignal?.aborted) {
    throw new InstallerAbortError('download interrupted', {
      cause: shutdownSignal.reason,
    });
  }
  if (combinedSignal.aborted) {
    throw classifyFetchFailure(
      initialUrl,
      combinedSignal.reason ?? new Error('request timed out'),
      shutdownSignal,
    );
  }
}

export async function fetchBytes(
  url: string,
  options: TransportOptions = {},
): Promise<Uint8Array> {
  const timeoutMs = options.metadataTimeoutMs ?? METADATA_TIMEOUT_MS;
  const maxBytes = options.maxMetadataBytes ?? MAX_METADATA_BYTES;
  const { response, combinedSignal } = await openResponse(url, timeoutMs, options);
  await checkDeclaredLengthOrCancel(url, response, maxBytes);

  if (response.body === null) {
    return new Uint8Array(0);
  }
  const reader = response.body.getReader();
  const onAbort = (): void => {
    void reader.cancel().catch(() => undefined);
  };
  if (combinedSignal.aborted) {
    onAbort();
  } else {
    combinedSignal.addEventListener('abort', onAbort, { once: true });
  }

  const chunks: Uint8Array[] = [];
  let total = 0;
  try {
    while (true) {
      throwIfSignalAborted(url, combinedSignal, options.signal);
      const { done, value } = await reader.read();
      throwIfSignalAborted(url, combinedSignal, options.signal);
      if (done) break;
      if (value.byteLength === 0) continue;
      total += value.byteLength;
      if (total > maxBytes) {
        throw new ReleaseSetError(
          `cannot fetch ${url}: response exceeds maximum size of ${maxBytes} bytes`,
        );
      }
      chunks.push(value);
    }
  } catch (err) {
    await reader.cancel().catch(() => undefined);
    throw classifyFetchFailure(url, err, options.signal);
  } finally {
    combinedSignal.removeEventListener('abort', onAbort);
    reader.releaseLock();
  }

  const out = new Uint8Array(total);
  let offset = 0;
  for (const chunk of chunks) {
    out.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return out;
}

export async function fetchToFile(
  url: string,
  destPath: string,
  options: TransportOptions = {},
): Promise<{ bytes: number; sha256: string }> {
  const timeoutMs = options.artifactTimeoutMs ?? ARTIFACT_TIMEOUT_MS;
  const maxBytes = options.maxArtifactBytes ?? MAX_ARTIFACT_BYTES;
  const { response, combinedSignal } = await openResponse(url, timeoutMs, options);
  await checkDeclaredLengthOrCancel(url, response, maxBytes);

  let fd: number;
  try {
    fd = openSync(
      destPath,
      fsConstants.O_WRONLY |
        fsConstants.O_CREAT |
        fsConstants.O_EXCL |
        fsConstants.O_NOFOLLOW,
      0o600,
    );
  } catch (err) {
    await cancelBodySafely(response.body);
    throw classifyFetchFailure(url, err, options.signal);
  }

  const hash = createHash('sha256');
  let total = 0;
  let closed = false;
  try {
    if (response.body !== null) {
      const reader = response.body.getReader();
      const onAbort = (): void => {
        void reader.cancel().catch(() => undefined);
      };
      if (combinedSignal.aborted) {
        onAbort();
      } else {
        combinedSignal.addEventListener('abort', onAbort, { once: true });
      }
      try {
        while (true) {
          throwIfSignalAborted(url, combinedSignal, options.signal);
          const { done, value } = await reader.read();
          throwIfSignalAborted(url, combinedSignal, options.signal);
          if (done) break;
          if (value.byteLength === 0) continue;
          total += value.byteLength;
          if (total > maxBytes) {
            throw new ReleaseSetError(
              `cannot fetch ${url}: response exceeds maximum size of ${maxBytes} bytes`,
            );
          }
          hash.update(value);
          let written = 0;
          while (written < value.byteLength) {
            written += writeSync(fd, value, written, value.byteLength - written);
          }
        }
      } catch (err) {
        await reader.cancel().catch(() => undefined);
        throw err;
      } finally {
        combinedSignal.removeEventListener('abort', onAbort);
        reader.releaseLock();
      }
    }
    fsyncSync(fd);
    closeSync(fd);
    closed = true;
    return { bytes: total, sha256: hash.digest('hex') };
  } catch (err) {
    if (!closed) {
      try {
        closeSync(fd);
      } catch {
        // Best-effort close before unlinking partial download.
      }
    }
    try {
      unlinkSync(destPath);
    } catch {
      // Partial file may not exist or already be removed.
    }
    throw classifyFetchFailure(url, err, options.signal);
  }
}
