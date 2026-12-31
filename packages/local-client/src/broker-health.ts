import { errnoOf } from 'stitchkit/primitives/errors';
import { z } from 'zod';
import { lazySchema } from '../../contracts/src/protocol/lazy-schema.ts';
import {
  type BrokerHealth,
  BrokerHealthSchema,
  BrokerHealthWithheldReaderSchema,
  brokerHealthUrl,
} from './contracts.ts';
import { WireClientError } from './errors.ts';
import { readJson } from './http.ts';

export const DEFAULT_BROKER_HEALTH_TIMEOUT_MS = 8_000;
export const DEFAULT_BROKER_HEALTH_MAX_BYTES = 8 * 1024 * 1024;

const ReadBrokerHealthOptionsSchema = lazySchema(() =>
  z
    .object({
      timeoutMs: z
        .number()
        .int()
        .min(500)
        .max(60_000)
        .default(DEFAULT_BROKER_HEALTH_TIMEOUT_MS),
      maxResponseBytes: z
        .number()
        .int()
        .min(1)
        .max(DEFAULT_BROKER_HEALTH_MAX_BYTES)
        .default(DEFAULT_BROKER_HEALTH_MAX_BYTES),
    })
    .strict(),
);

export type BrokerHealthFetch = (
  input: string | URL | Request,
  init?: RequestInit,
) => Promise<Response>;

export interface ReadBrokerHealthOptions {
  /** Total deadline for headers and body; defaults to 8 000 ms for cross-region TLS hops. */
  timeoutMs?: number;
  /** Maximum response payload bytes accepted; defaults to 8 MiB. */
  maxResponseBytes?: number;
  signal?: AbortSignal;
  /** Optional fetch implementation override (for tests or custom TLS transports). */
  fetch?: BrokerHealthFetch;
}

const UNAVAILABLE_CODES = new Set([
  'ECONNREFUSED',
  'ENOTFOUND',
  'EAI_AGAIN',
  'EHOSTUNREACH',
  'ENETUNREACH',
]);

/** Detect connection-refused/DNS errors across both Bun (direct `.code`) and Node/undici (`.cause` / `AggregateError.errors`). */
function isUnavailableNetworkError(error: unknown): boolean {
  const seen = new Set<unknown>();
  const queue: unknown[] = [error];
  while (queue.length > 0 && seen.size < 32) {
    const current = queue.shift();
    if (typeof current !== 'object' || current === null || seen.has(current)) continue;
    seen.add(current);
    try {
      const code = errnoOf(current);
      if (code !== undefined && UNAVAILABLE_CODES.has(code)) return true;
      const cause = Reflect.get(current, 'cause');
      if (cause !== undefined) queue.push(cause);
      if (current instanceof AggregateError && Array.isArray(current.errors)) {
        for (const inner of current.errors) queue.push(inner);
      }
    } catch {
      // Ignore hostile getters while inspecting foreign transport errors.
    }
  }
  return false;
}

/** Whether a `/health` payload is the withheld answer a broker gives a reader off its machine. */
const isWithheld = (payload: unknown): boolean =>
  typeof payload === 'object' &&
  payload !== null &&
  Reflect.get(payload, 'withheld') === true;

function validated<T extends z.ZodType>(schema: T, payload: unknown): z.output<T> {
  const parsed = schema.safeParse(payload);
  if (!parsed.success) {
    throw new WireClientError(
      'invalid-response',
      'Broker health payload failed schema validation',
      'unknown',
      {
        cause: parsed.error,
      },
    );
  }
  return parsed.data;
}

/**
 * Fetch and validate a broker's whole `/health` snapshot with bounded timeout and response size.
 * Accepts `ws://`, `wss://`, `http://` or `https://` lane URLs; refuses redirects and malformed payloads.
 *
 * A broker gives the whole snapshot only to a reader on its own machine. Anyone else is answered
 * with the withheld view, which this reader refuses as `permission`: read the snapshot through the
 * local agent instead (`WireClient.brokerHealth`), or ask only what the withheld view carries
 * (`readBrokerLiveness`).
 */
export function readBrokerHealth(
  laneUrl: string,
  options: ReadBrokerHealthOptions = {},
): Promise<BrokerHealth> {
  return readBrokerAnswer(laneUrl, options, (payload) => {
    if (isWithheld(payload)) {
      validated(BrokerHealthWithheldReaderSchema, payload);
      throw new WireClientError(
        'permission',
        'The broker gives its whole health only on its own machine; read it through the local agent',
        'unknown',
      );
    }
    return validated(BrokerHealthSchema, payload);
  });
}

/** What every reader of `/health` is told, wherever it reads from. */
export interface BrokerLiveness {
  ok: boolean;
  /** `true` when the broker withheld its snapshot from this reader. */
  withheld: boolean;
  /** `null` from a broker of an earlier release that does not state it. */
  brokerVersion: string | null;
  fleet: { latest: string };
  /** Absent from a broker of an earlier release that writes no bundle block. */
  bundle?: { serial: number | null };
}

/**
 * A broker's liveness, release and fleet edition from `/health`, read from anywhere: from the
 * withheld view a reader off the broker's machine gets, or from the whole snapshot.
 */
export function readBrokerLiveness(
  laneUrl: string,
  options: ReadBrokerHealthOptions = {},
): Promise<BrokerLiveness> {
  return readBrokerAnswer(laneUrl, options, (payload): BrokerLiveness => {
    if (isWithheld(payload)) {
      const view = validated(BrokerHealthWithheldReaderSchema, payload);
      return {
        ok: view.ok,
        withheld: true,
        brokerVersion: view.brokerVersion,
        fleet: view.fleet,
        bundle: view.bundle,
      };
    }
    const health = validated(BrokerHealthSchema, payload);
    return {
      ok: health.ok,
      withheld: false,
      brokerVersion: health.brokerVersion ?? null,
      fleet: { latest: health.fleet.latest },
      ...(health.bundle === undefined
        ? {}
        : { bundle: { serial: health.bundle.serial } }),
    };
  });
}

async function readBrokerAnswer<T>(
  laneUrl: string,
  options: ReadBrokerHealthOptions,
  read: (payload: unknown) => T,
): Promise<T> {
  const parsedOptions = ReadBrokerHealthOptionsSchema.safeParse({
    ...(options.timeoutMs === undefined ? {} : { timeoutMs: options.timeoutMs }),
    ...(options.maxResponseBytes === undefined
      ? {}
      : { maxResponseBytes: options.maxResponseBytes }),
  });
  if (!parsedOptions.success) {
    throw new WireClientError(
      'invalid-request',
      'Invalid readBrokerHealth options',
      'not-sent',
      {
        cause: parsedOptions.error,
      },
    );
  }
  let url: string;
  try {
    url = brokerHealthUrl(laneUrl);
  } catch (cause) {
    throw new WireClientError('invalid-request', 'Invalid broker lane URL', 'not-sent', {
      cause,
    });
  }
  const { timeoutMs, maxResponseBytes } = parsedOptions.data;
  if (options.signal?.aborted) {
    throw new WireClientError(
      'cancelled',
      'Broker health request cancelled',
      'not-sent',
      {
        cause: options.signal.reason,
      },
    );
  }
  const timeoutSignal = AbortSignal.timeout(timeoutMs);
  const signal =
    options.signal === undefined
      ? timeoutSignal
      : AbortSignal.any([options.signal, timeoutSignal]);
  const fetchFn = options.fetch ?? globalThis.fetch;
  let response: Response | undefined;
  try {
    response = await fetchFn(url, {
      method: 'GET',
      headers: { accept: 'application/json' },
      redirect: 'error',
      signal,
    });
    if (!response.ok) {
      throw new WireClientError(
        'http',
        `Broker health returned HTTP ${response.status}`,
        'unknown',
        {
          status: response.status,
        },
      );
    }
    if (response.body === null) {
      throw new WireClientError(
        'invalid-response',
        'Broker health response has no body',
        'unknown',
      );
    }
    const payload = await readJson(response, maxResponseBytes, {
      label: 'Broker health response',
      signal,
      abortError: () =>
        options.signal?.aborted
          ? new WireClientError(
              'cancelled',
              'Broker health request cancelled',
              'unknown',
              {
                cause: options.signal.reason,
              },
            )
          : new WireClientError('timeout', 'Broker health request timed out', 'unknown', {
              cause: timeoutSignal.reason,
            }),
    });
    return read(payload);
  } catch (error) {
    if (error instanceof WireClientError) throw error;
    if (options.signal?.aborted) {
      throw new WireClientError(
        'cancelled',
        'Broker health request cancelled',
        'unknown',
        {
          cause: error,
        },
      );
    }
    if (
      timeoutSignal.aborted ||
      (error instanceof Error && error.name === 'TimeoutError')
    ) {
      throw new WireClientError('timeout', 'Broker health request timed out', 'unknown', {
        cause: error,
      });
    }
    if (isUnavailableNetworkError(error)) {
      throw new WireClientError(
        'unavailable',
        'Broker health endpoint is unavailable',
        'not-sent',
        {
          cause: error,
        },
      );
    }
    throw new WireClientError('transport', 'Broker health request failed', 'unknown', {
      cause: error,
    });
  } finally {
    if (response?.body && !response.body.locked) {
      await response.body.cancel().catch(() => undefined);
    }
  }
}
