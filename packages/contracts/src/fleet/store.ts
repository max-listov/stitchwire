import { z } from 'zod';
import { IpAddressesSchema, NodeIdSchema } from '../protocol/identity.ts';
import { Sha256Schema } from '../protocol/paths.ts';
import { FleetBundleSchema, FleetFullPayloadSchema, FleetTrustSchema } from './bundle.ts';
import {
  expandFleetSourceManifest,
  FleetSourceManifestSchema,
} from './source-manifest.ts';

/**
 * Canonical schemas for the local-first StitchWire operator fleet store (`~/.config/stitchwire/fleet/`).
 *
 * Three JSON files declare the operator's fleet outside any source repository and carry no secrets:
 * - `fleet-access.json`: members, zones, access grants, topics, topic rules and namespaces (`FleetSourceManifestSchema`).
 * - `fleet-replicas.json`: broker and node runtimes, service units and optional outer IP bindings (`FleetInventorySchema`).
 * - `fleet-trust.json`: public Ed25519 keys trusted to verify signed bundles (`FleetTrustFileSchema`).
 *
 * Pure Zod contracts only — zero Node/Bun runtime I/O, safe for external orchestrators and backup tools.
 */

export const FLEET_MANIFEST_FILE = 'fleet-access.json';
export const FLEET_INVENTORY_FILE = 'fleet-replicas.json';
export const FLEET_TRUST_FILE = 'fleet-trust.json';
export const FLEET_STORE_FILES = [
  FLEET_MANIFEST_FILE,
  FLEET_INVENTORY_FILE,
  FLEET_TRUST_FILE,
] as const;
export type FleetStoreFile = (typeof FLEET_STORE_FILES)[number];

/** Canonical trust anchor file (`fleet-trust.json`): versioned list of trusted Ed25519 public keys. */
export const FleetTrustFileSchema = z.strictObject({
  version: z.literal(1),
  keys: FleetTrustSchema,
});
export type FleetTrustFile = z.infer<typeof FleetTrustFileSchema>;

/** Process supervisor layout of a declared runtime replica. */
export const FleetReplicaServiceSchema = z.strictObject({
  manager: z.enum(['systemd', 'launchd']),
  /** The systemd unit or launchd label that runs this replica on its own machine. */
  unit: z
    .string()
    .min(1)
    .regex(/^[A-Za-z0-9][A-Za-z0-9._@-]*$/),
});
export type FleetReplicaService = z.infer<typeof FleetReplicaServiceSchema>;

/** Transient marker attached to a node row while `node:admit` is in progress before activation. */
export const AdmissionMarkerSchema = z.strictObject({
  requestId: z.uuid(),
  fingerprint: Sha256Schema,
  since: z.iso.datetime(),
});
export type AdmissionMarker = z.infer<typeof AdmissionMarkerSchema>;

/** One broker or node runtime declared in `fleet-replicas.json`. */
export const FleetReplicaSchema = z
  .strictObject({
    id: NodeIdSchema,
    kind: z.enum(['broker', 'node']),
    host: z.string().regex(/^[a-zA-Z0-9][a-zA-Z0-9._-]*$/),
    path: z.string().min(1),
    /** Home of the runtime's owner on its own machine; `~` is resolvable only there. */
    root: z.string().min(1),
    service: FleetReplicaServiceSchema,
    /** Brokers answer a health endpoint; nodes do not, so the field is theirs alone. */
    health: z.url().optional(),
    /** The dial URL nodes use to reach this broker. */
    url: z.url().optional(),
    /**
     * Literal IP addresses binding an outer node's broker credential. Stored in the Wire inventory so
     * roster verification and publication stay autonomous without reading an external machine book.
     */
    addresses: IpAddressesSchema.optional(),
    /** Present only while a new node is being admitted and not yet activated. */
    admission: AdmissionMarkerSchema.optional(),
  })
  .refine(
    (replica) =>
      replica.kind === 'broker' ||
      (replica.health === undefined && replica.url === undefined),
    {
      message: 'only a broker declares a health endpoint and a dial address',
    },
  )
  .refine((replica) => replica.kind === 'node' || replica.admission === undefined, {
    message: 'only a node is admitted',
  })
  .refine((replica) => replica.kind === 'node' || replica.addresses === undefined, {
    message: 'only a node binds credential addresses',
  });
export type FleetReplica = z.infer<typeof FleetReplicaSchema>;

/** Canonical runtime inventory file (`fleet-replicas.json`). */
export const FleetInventorySchema = z
  .strictObject({
    version: z.literal(1),
    replicas: z.array(FleetReplicaSchema).min(1),
  })
  .refine(
    (value) =>
      new Set(value.replicas.map((row) => `${row.kind}:${row.id}`)).size ===
      value.replicas.length,
    { message: 'Duplicate runtime identity' },
  );
export type FleetInventory = z.infer<typeof FleetInventorySchema>;

/** Compare two optional IP address lists independent of ordering and IPv4-mapped IPv6 prefix. */
export function sameAddresses(
  left: readonly string[] | undefined,
  right: readonly string[] | undefined,
): boolean {
  const normalize = (list: readonly string[] | undefined) =>
    [...(list ?? [])]
      .map((address) => {
        const trimmed = address.trim().toLowerCase();
        return trimmed.startsWith('::ffff:') && trimmed.includes('.')
          ? trimmed.slice('::ffff:'.length)
          : trimmed;
      })
      .sort();
  return JSON.stringify(normalize(left)) === JSON.stringify(normalize(right));
}

/** True when any replica row still carries a transient `admission` marker (not safe for a clean backup). */
export function hasEnrollingReplicas(inventory: FleetInventory): boolean {
  return inventory.replicas.some((replica) => replica.admission !== undefined);
}

function canonicalSort(value: unknown): unknown {
  if (Array.isArray(value)) return value.map(canonicalSort);
  if (value !== null && typeof value === 'object') {
    const fields: Array<[string, unknown]> = Object.entries(value);
    return Object.fromEntries(
      fields
        .sort(([left], [right]) => (left < right ? -1 : left > right ? 1 : 0))
        .map(([key, field]) => [key, canonicalSort(field)]),
    );
  }
  return value;
}

/**
 * Check whether an authored `fleet-access.json` (plain or carrying `topicRules`) expands to the
 * exact manifest carried in a signed full `fleet-bundle.json` (schema-valid on both sides, ignoring
 * key order and omitted empty defaults).
 *
 * Returns `false` when either value fails schema validation, when the bundle is a reduced own-slice
 * copy (`full === null`), or when the authored manifest has unpublished edits.
 */
export function fleetManifestMatchesBundle(manifest: unknown, bundle: unknown): boolean {
  const parsedManifest = FleetSourceManifestSchema.safeParse(manifest);
  if (!parsedManifest.success) return false;
  const parsedBundle = FleetBundleSchema.safeParse(bundle);
  if (!parsedBundle.success || parsedBundle.data.full === null) return false;
  let payloadValue: unknown;
  try {
    payloadValue = JSON.parse(parsedBundle.data.full.payload);
  } catch {
    return false;
  }
  const parsedPayload = FleetFullPayloadSchema.safeParse(payloadValue);
  if (!parsedPayload.success) return false;
  return (
    JSON.stringify(canonicalSort(expandFleetSourceManifest(parsedManifest.data))) ===
    JSON.stringify(canonicalSort(parsedPayload.data.manifest))
  );
}
