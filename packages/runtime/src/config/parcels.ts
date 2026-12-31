import { parseJsonBytes } from 'stitchkit/files';
import { z } from 'zod';
import {
  PARCEL_SERVICE,
  parcelDescriptor,
} from '../../../contracts/src/parcels/contracts.ts';
import { type NodeId, NodeIdSchema } from '../../../contracts/src/protocol/identity.ts';
import {
  AbsoluteFilePathSchema,
  UnixSocketPathSchema,
} from '../../../contracts/src/protocol/paths.ts';
import {
  type ServiceDeclaration,
  ServiceDeclarationSchema,
  serviceBindingLimitsFromDescriptor,
} from '../../../contracts/src/service/declaration.ts';
import { isLoopbackHost } from '../broker/handshake.ts';

const GIB = 1024 ** 3;
const HOUR_MS = 3_600_000;
const DAY_MS = 86_400_000;

/**
 * Configuration of `stitchwire parcels --config <file>`.
 *
 * The HTTP upload ingress binds loopback only (fronted by a TLS reverse proxy), persists parcel
 * metadata and its HMAC signing secret under `dir`, and exposes the wire service `stitchwire.parcels`
 * over a private Unix socket compatible with existing node agents.
 */
export const ParcelsConfigSchema = z.strictObject({
  /** Loopback bind address for incoming `PUT /parcels/...` requests. */
  host: z
    .string()
    .default('127.0.0.1')
    .refine(isLoopbackHost, 'parcels HTTP listener must bind a loopback address'),
  /** Loopback TCP port (`0` selects an ephemeral port). */
  port: z.number().int().min(0).max(65_535).default(8799),
  /** External origin used to build `putUrl` (without `/parcels` suffix). */
  publicBaseUrl: z.url({ protocol: /^https?$/ }).max(2_048),
  /** State directory holding `parcels/`, `secret` (`0600`), and `descriptor.json` (`0600`). */
  dir: AbsoluteFilePathSchema,
  /** Unix socket path for `stitchwire.parcels` service ingress (defaults to `<dir>/parcels.sock`). */
  socketPath: UnixSocketPathSchema.optional(),
  /** Optional drop-in service declaration file written atomically on startup (`0600`). */
  declarationPath: AbsoluteFilePathSchema.optional(),
  /** Authorized wire nodes granted access in `declarationPath`. */
  callers: z.array(NodeIdSchema).max(256).default([]),
  /** Maximum total bytes reserved and held across all parcels (default 4 GiB). */
  limitBytes: z
    .number()
    .int()
    .min(1)
    .default(4 * GIB),
  /** Minimum free bytes that must remain available on the underlying filesystem (default 5 GiB). */
  keepFreeBytes: z
    .number()
    .int()
    .min(0)
    .default(5 * GIB),
  /** How long a received part may sit untaken before the whole parcel expires (default 1 hour). */
  untakenMs: z.number().int().min(100).default(HOUR_MS),
  /** Ceiling for `ttlSeconds` requested in `parcel.reserve` (default 24 hours). */
  ttlMs: z.number().int().min(100).default(DAY_MS),
  /** Maximum silence allowed between chunks of an incoming upload body (default 60 s). */
  bodyIdleTimeoutMs: z.number().int().min(100).default(60_000),
  /** Maximum concurrent `PUT` uploads accepted before refusing with 503 (default 16). */
  maxConcurrentUploads: z.number().int().min(1).max(256).default(16),
});

export type ParcelsConfig = z.infer<typeof ParcelsConfigSchema>;

export function parseParcelsConfigBytes(bytes: Uint8Array, label: string): ParcelsConfig {
  let raw: unknown;
  try {
    raw = parseJsonBytes(bytes);
  } catch (error) {
    throw new Error(
      `parcels config at ${label} is not valid UTF-8 JSON: ${String(error)}`,
      { cause: error },
    );
  }
  const parsed = ParcelsConfigSchema.safeParse(raw);
  if (parsed.success) return parsed.data;
  const issues = parsed.error.issues
    .map((issue) => `  ${issue.path.join('.') || '(root)'}: ${issue.message}`)
    .join('\n');
  throw new Error(`invalid parcels config at ${label}:\n${issues}`, {
    cause: parsed.error,
  });
}

/**
 * Builds the `ServiceDeclaration` drop-in compatible with node agents (`0.70.0+`): `service-read`
 * covers `parcel.follow` and `parcel.take`, and explicit operation grants cover `parcel.reserve`
 * and `parcel.release`. Devices are never granted direct access.
 */
export function buildParcelDeclaration(input: {
  socketPath: string;
  descriptorPath: string;
  callers: readonly NodeId[];
}): ServiceDeclaration {
  const uniqueCallers = [...new Set(input.callers)];
  const derived = serviceBindingLimitsFromDescriptor(parcelDescriptor);
  return ServiceDeclarationSchema.parse({
    binding: {
      service: PARCEL_SERVICE,
      descriptorPath: input.descriptorPath,
      socketPath: input.socketPath,
      endpointPath: '/invoke',
      maxInflight: derived.maxInflight,
      limits: derived.limits,
      ...(derived.streamLimits === undefined
        ? {}
        : { streamLimits: derived.streamLimits }),
    },
    callers: uniqueCallers.flatMap((caller) => [
      { caller, scope: { kind: 'service-read' as const } },
      { caller, scope: { kind: 'operation' as const, operation: 'parcel.reserve' } },
      { caller, scope: { kind: 'operation' as const, operation: 'parcel.release' } },
    ]),
  });
}
