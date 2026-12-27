/**
 * The steps one machine does for `connectMachines`: `stitchwire connect --request -` reads one of these
 * and answers with one result. What travels between the machines is in them, and all of it is public: a
 * signed manifest, a certificate, the digest of a token. The token and the keys stay where they were made.
 */

import { z } from 'zod';
import { FleetBundleSchema, FleetTrustSchema } from '../fleet/bundle.ts';
import { BrokerCertificateSchema } from '../protocol/certificate.ts';
import { NodeIdSchema } from '../protocol/identity.ts';
import { LaneUrlSchema } from '../protocol/lane-url.ts';
import {
  AbsoluteFilePathSchema,
  Sha256Schema,
  UnixSocketPathSchema,
} from '../protocol/paths.ts';
import { ConnectAccessSchema } from './access.ts';
import { ConnectFailureSchema } from './refusal.ts';

/** A host name or an address, as it stands in a URL without the port. */
export const ConnectAddressSchema = z
  .string()
  .max(253)
  .regex(/^(?:[A-Za-z0-9](?:[A-Za-z0-9.-]*[A-Za-z0-9])?|[0-9A-Fa-f:]*:[0-9A-Fa-f:.]*)$/);

const asked = { v: z.literal(1), name: NodeIdSchema };

const ConnectLookRequestSchema = z.strictObject({
  ...asked,
  step: z.literal('look'),
});
const ConnectSignRequestSchema = z.strictObject({
  ...asked,
  step: z.literal('sign'),
  members: z.array(NodeIdSchema).min(2),
  access: ConnectAccessSchema,
});
const ConnectHostRequestSchema = z.strictObject({
  ...asked,
  step: z.literal('host'),
  trust: FleetTrustSchema,
  bundle: FleetBundleSchema,
  access: ConnectAccessSchema,
});
const ConnectJoinRequestSchema = z.strictObject({
  ...asked,
  step: z.literal('join'),
  trust: FleetTrustSchema,
  bundle: FleetBundleSchema,
  broker: z.strictObject({
    id: NodeIdSchema,
    port: z.number().int().min(1).max(65_535),
    certificate: BrokerCertificateSchema,
    addresses: z.array(ConnectAddressSchema).max(32),
  }),
  access: ConnectAccessSchema,
});
const ConnectAdmitRequestSchema = z.strictObject({
  ...asked,
  step: z.literal('admit'),
  nodes: z.array(z.strictObject({ id: NodeIdSchema, tokenSha256: Sha256Schema })).min(1),
});
const ConnectStartRequestSchema = z.strictObject({
  ...asked,
  step: z.literal('start'),
});
const ConnectCheckRequestSchema = z.strictObject({
  ...asked,
  step: z.literal('check'),
  others: z.array(NodeIdSchema).min(1),
});
export const ConnectStepRequestSchema = z.discriminatedUnion('step', [
  ConnectLookRequestSchema,
  ConnectSignRequestSchema,
  ConnectHostRequestSchema,
  ConnectJoinRequestSchema,
  ConnectAdmitRequestSchema,
  ConnectStartRequestSchema,
  ConnectCheckRequestSchema,
]);
export type ConnectStepRequest = z.infer<typeof ConnectStepRequestSchema>;
export type ConnectStep = ConnectStepRequest['step'];

/** What a machine is before anything is changed. */
export const ConnectStandingSchema = z.discriminatedUnion('state', [
  /** No node and no broker is set up. */
  z.strictObject({ state: z.literal('free') }),
  /** In a fleet this operation made. */
  z.strictObject({
    state: z.literal('member'),
    name: NodeIdSchema.nullable(),
    publicKey: z.string(),
    /** It holds the key the fleet is signed with. */
    keepsKey: z.boolean(),
    /** The machine its broker stands on; null until it knows one. */
    broker: NodeIdSchema.nullable(),
  }),
  /** Set up in another way; `reason` says how. */
  z.strictObject({ state: z.literal('foreign'), reason: z.string() }),
]);
export type ConnectStanding = z.infer<typeof ConnectStandingSchema>;

/** How a program of this machine reaches its agent, and recognises a call that came through it. */
export const ConnectRuntimeSchema = z.strictObject({
  version: z.string(),
  agentSocket: UnixSocketPathSchema,
  /** The process every incoming command descends from: the file it runs and its first argument. */
  agentProcess: z.strictObject({
    executable: AbsoluteFilePathSchema,
    argument: z.string(),
  }),
});
export type ConnectRuntime = z.infer<typeof ConnectRuntimeSchema>;

export const ConnectStepResultSchema = z.discriminatedUnion('step', [
  z.strictObject({
    step: z.literal('look'),
    version: z.string(),
    platform: z.enum(['darwin', 'linux']),
    standing: ConnectStandingSchema,
  }),
  z.strictObject({
    step: z.literal('sign'),
    trust: FleetTrustSchema,
    bundle: FleetBundleSchema,
  }),
  z.strictObject({
    step: z.literal('host'),
    port: z.number().int(),
    certificate: BrokerCertificateSchema,
    addresses: z.array(ConnectAddressSchema),
    runtime: ConnectRuntimeSchema,
  }),
  z.strictObject({
    step: z.literal('join'),
    url: LaneUrlSchema,
    tokenSha256: Sha256Schema,
  }),
  z.strictObject({
    step: z.literal('admit'),
    /** Names another machine is connected under now; those nodes were not admitted. */
    taken: z.array(NodeIdSchema),
  }),
  z.strictObject({ step: z.literal('start'), runtime: ConnectRuntimeSchema }),
  z.strictObject({ step: z.literal('check') }),
  z.strictObject({ step: z.literal('refused'), failure: ConnectFailureSchema }),
]);
export type ConnectStepResult = z.infer<typeof ConnectStepResultSchema>;
