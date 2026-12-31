/**
 * Canonical schemas and pure predicates for the local-first StitchWire operator fleet store
 * (`~/.config/stitchwire/fleet/`): `fleet-access.json`, `fleet-replicas.json` and `fleet-trust.json`.
 *
 * Contract only — zero Node/Bun runtime I/O, no credentials, no execution. External backup tools
 * and orchestrators import these schemas instead of maintaining hand-written copies.
 */
export {
  type FleetBundle,
  FleetBundleSchema,
  type FleetTrust,
  FleetTrustSchema,
} from '../../contracts/src/fleet/bundle.ts';
export {
  type FleetManifest,
  FleetManifestSchema,
} from '../../contracts/src/fleet/manifest.ts';
export {
  expandFleetSourceManifest,
  type FleetSourceManifest,
  type FleetSourceManifestInput,
  FleetSourceManifestSchema,
  type FleetTopicRule,
  FleetTopicRuleSchema,
  FleetTopicRuleTemplateSchema,
} from '../../contracts/src/fleet/source-manifest.ts';
export {
  type FleetRole,
  type FleetRoleAccess,
  FleetRoleAccessSchema,
  type FleetRoleName,
  FleetRoleNameSchema,
  type FleetRoleRef,
  FleetRoleRefSchema,
  FleetRoleSchema,
  type FleetSubscriber,
  FleetSubscriberSchema,
} from '../../contracts/src/fleet/source-roles.ts';
export {
  type AdmissionMarker,
  AdmissionMarkerSchema,
  FLEET_INVENTORY_FILE,
  FLEET_MANIFEST_FILE,
  FLEET_STORE_FILES,
  FLEET_TRUST_FILE,
  type FleetInventory,
  FleetInventorySchema,
  type FleetReplica,
  FleetReplicaSchema,
  type FleetReplicaService,
  FleetReplicaServiceSchema,
  type FleetStoreFile,
  type FleetTrustFile,
  FleetTrustFileSchema,
  fleetManifestMatchesBundle,
  hasEnrollingReplicas,
  sameAddresses,
} from '../../contracts/src/fleet/store.ts';
export {
  type IpAddress,
  IpAddressesSchema,
  IpAddressSchema,
  type NodeZone,
  NodeZoneSchema,
} from '../../contracts/src/protocol/identity.ts';
