import { z } from 'zod';
import { DevicePermissionSchema } from '../device/contracts.ts';
import { MAX_STREAM_TIMEOUT_MS, MAX_STREAM_TOTAL_BYTES } from '../protocol/bounds.ts';
import { NodeIdSchema } from '../protocol/identity.ts';
import { lazySchema } from '../protocol/lazy-schema.ts';
import { AbsoluteFilePathSchema, UnixSocketPathSchema } from '../protocol/paths.ts';
import {
  SERVICE_MAX_INFLIGHT,
  SERVICE_MAX_RESPONSE_BYTES,
  SERVICE_MAX_TIMEOUT_MS,
  ServiceIdSchema,
  ServiceOperationIdSchema,
  ServiceRevisionSchema,
} from './contracts.ts';
import { OwnerRoutePathSchema } from './owner-route-path.ts';
import { SERVICE_MAX_REQUEST_BYTES } from './request-bounds.ts';

export const ServiceLimitsSchema = lazySchema(() =>
  z.strictObject({
    requestBytes: z.number().int().min(1).max(SERVICE_MAX_REQUEST_BYTES),
    responseBytes: z.number().int().min(1).max(SERVICE_MAX_RESPONSE_BYTES),
    timeoutMs: z.number().int().min(1).max(SERVICE_MAX_TIMEOUT_MS),
  }),
);
/**
 * Operation-level ceilings for streaming responses: the total payload can span up to the wire
 * stream ceiling (`MAX_STREAM_TOTAL_BYTES`), while `timeoutMs` still bounds only opening/header
 * wait (`SERVICE_MAX_TIMEOUT_MS`) so an unresponsive owner fails fast before headers arrive.
 */
export const ServiceStreamOperationLimitsSchema = lazySchema(() =>
  z.strictObject({
    requestBytes: z.number().int().min(1).max(SERVICE_MAX_REQUEST_BYTES),
    responseBytes: z.number().int().min(1).max(MAX_STREAM_TOTAL_BYTES),
    timeoutMs: z.number().int().min(1).max(SERVICE_MAX_TIMEOUT_MS),
  }),
);
/**
 * Optional service-binding ceiling dedicated to streaming operations (`response.kind === 'stream'`),
 * decoupling multi-megabyte and multi-minute streams from the unary `limits` ceiling.
 */
export const ServiceStreamLimitsSchema = lazySchema(() =>
  z.strictObject({
    responseBytes: z.number().int().min(1).max(MAX_STREAM_TOTAL_BYTES),
    lifetimeMs: z.number().int().min(1).max(MAX_STREAM_TIMEOUT_MS),
  }),
);
export type ServiceStreamLimits = z.infer<typeof ServiceStreamLimitsSchema>;
const inflight = lazySchema(() => z.number().int().min(1).max(SERVICE_MAX_INFLIGHT));
/**
 * What an operation does to the owner's state, in the only two words the fleet uses.
 *
 * It is a closed set on purpose. A grant of kind `service-read` admits every `read` operation of a
 * service without naming any of them, so the owner — who writes the descriptor — decides what
 * counts as reading, and the fleet operator never has to enumerate another project's operation
 * names. That delegation only works if both sides spell the word the same way: a descriptor that
 * says `act`, `demand` or `mutate` describes something the wire cannot classify, and any invariant
 * written over one vocabulary is silently inapplicable to the other.
 */
export const ServiceEffectSchema = lazySchema(() => z.enum(['read', 'write']));
export type ServiceEffect = z.infer<typeof ServiceEffectSchema>;
export const ServiceOperationSchema = lazySchema(() =>
  z
    .strictObject({
      id: ServiceOperationIdSchema,
      path: OwnerRoutePathSchema,
      effect: ServiceEffectSchema,
      limits: ServiceStreamOperationLimitsSchema,
      response: z.discriminatedUnion('kind', [
        z.strictObject({ kind: z.literal('unary') }),
        z.strictObject({
          kind: z.literal('stream'),
          lifetimeMs: z.number().int().min(1).max(MAX_STREAM_TIMEOUT_MS).optional(),
          idleTimeoutMs: z.number().int().min(0).max(MAX_STREAM_TIMEOUT_MS).optional(),
        }),
      ]),
    })
    .superRefine((operation, ctx) => {
      if (operation.response.kind !== 'unary') return;
      const unary = ServiceLimitsSchema.safeParse(operation.limits);
      if (!unary.success) {
        for (const issue of unary.error.issues) {
          ctx.addIssue({
            code: 'custom',
            path: ['limits', ...issue.path],
            message: issue.message,
          });
        }
      }
    }),
);
export const ServiceDescriptorSchema = lazySchema(() =>
  z
    .strictObject({
      service: ServiceIdSchema,
      revision: ServiceRevisionSchema,
      maxInflight: inflight,
      // No count: an owner contract decides how many operations it has, and the descriptor file's
      // byte limit (SERVICE_MAX_DESCRIPTOR_BYTES) is what bounds the node's work reading it.
      operations: z.array(ServiceOperationSchema).min(1),
    })
    .superRefine((value, ctx) => {
      const ids = new Set<string>();
      const paths = new Set<string>();
      for (const [index, operation] of value.operations.entries()) {
        if (ids.has(operation.id))
          ctx.addIssue({
            code: 'custom',
            path: ['operations', index, 'id'],
            message: 'duplicate operation',
          });
        if (paths.has(operation.path))
          ctx.addIssue({
            code: 'custom',
            path: ['operations', index, 'path'],
            message: 'duplicate route path',
          });
        ids.add(operation.id);
        paths.add(operation.path);
      }
    }),
);
export type ServiceDescriptor = z.infer<typeof ServiceDescriptorSchema>;

export const ServiceBindingSchema = lazySchema(() =>
  z.strictObject({
    service: ServiceIdSchema,
    descriptorPath: AbsoluteFilePathSchema,
    socketPath: UnixSocketPathSchema,
    endpointPath: OwnerRoutePathSchema,
    maxInflight: inflight,
    limits: ServiceLimitsSchema,
    /** Optional ceiling for streaming operations; absent falls back to `limits` without rewriting existing bindings. */
    streamLimits: ServiceStreamLimitsSchema.optional(),
  }),
);
export type ServiceBinding = z.infer<typeof ServiceBindingSchema>;

/** What a grant allows: every read of a service, or one operation of any effect. */
const ServiceReadScopeSchema = lazySchema(() =>
  z.strictObject({ kind: z.literal('service-read') }),
);
const ServiceOperationScopeSchema = lazySchema(() =>
  z.strictObject({
    kind: z.literal('operation'),
    operation: ServiceOperationIdSchema,
  }),
);
export const ServiceScopeSchema = lazySchema(() =>
  z.union([ServiceReadScopeSchema, ServiceOperationScopeSchema]),
);

/**
 * What a device may call on a service, with an optional named permission required when the device
 * was invited with a restricted permission set. Absent `permission`, `service-read` requires
 * `'read'` and `operation` requires the descriptor operation's `effect` (`'read'` or `'write'`).
 */
const DeviceServiceReadScopeSchema = lazySchema(() =>
  z.strictObject({
    kind: z.literal('service-read'),
    permission: DevicePermissionSchema.optional(),
  }),
);
const DeviceServiceOperationScopeSchema = lazySchema(() =>
  z.strictObject({
    kind: z.literal('operation'),
    operation: ServiceOperationIdSchema,
    permission: DevicePermissionSchema.optional(),
  }),
);
export const DeviceServiceScopeSchema = lazySchema(() =>
  z.union([DeviceServiceReadScopeSchema, DeviceServiceOperationScopeSchema]),
);
export type DeviceServiceScope = z.infer<typeof DeviceServiceScopeSchema>;

const ServiceGrantBaseSchema = lazySchema(() =>
  z.strictObject({
    caller: NodeIdSchema,
    target: NodeIdSchema,
    service: ServiceIdSchema,
  }),
);
export const ServiceGrantSchema = lazySchema(() =>
  z.union([
    ServiceGrantBaseSchema.extend({ scope: ServiceReadScopeSchema }),
    ServiceGrantBaseSchema.extend({ scope: ServiceOperationScopeSchema }),
  ]),
);
export type ServiceGrant = z.infer<typeof ServiceGrantSchema>;
/**
 * No count: a node declares the callers of every owner's declaration in one list, so any count here
 * is reached by adding services, not by a wrong file. What carries grants from elsewhere — owner
 * declarations, the fleet bundle, lane frames — is bounded in bytes; a configuration file is the
 * operator's own.
 */
export const ServiceGrantsSchema = lazySchema(() =>
  z.array(ServiceGrantSchema).superRefine((grants, ctx) => {
    const keys = new Set<string>();
    for (const [index, grant] of grants.entries()) {
      const key = JSON.stringify([
        grant.caller,
        grant.target,
        grant.service,
        grant.scope,
      ]);
      if (keys.has(key))
        ctx.addIssue({
          code: 'custom',
          path: [index],
          message: 'duplicate or conflicting operation grant',
        });
      keys.add(key);
    }
  }),
);
/** One service per binding and one budget per socket, for every schema that carries bindings. */
export function checkServiceBindings(
  value: { bindings: readonly ServiceBinding[] },
  ctx: z.RefinementCtx,
): void {
  const ids = new Set<string>();
  const sockets = new Set<string>();
  for (const [index, binding] of value.bindings.entries()) {
    if (ids.has(binding.service))
      ctx.addIssue({
        code: 'custom',
        path: ['bindings', index],
        message: 'duplicate service binding',
      });
    if (sockets.has(binding.socketPath))
      ctx.addIssue({
        code: 'custom',
        path: ['bindings', index],
        message: 'socket already has a service budget',
      });
    ids.add(binding.service);
    sockets.add(binding.socketPath);
  }
}

export const ServicePolicySchema = lazySchema(() =>
  z
    .strictObject({
      bindings: z.array(ServiceBindingSchema),
      grants: ServiceGrantsSchema,
      /** What the devices of this node may do, from the declarations of the services' owners. */
      devices: z
        .array(
          z.strictObject({
            service: ServiceIdSchema,
            scope: DeviceServiceScopeSchema,
          }),
        )
        .optional(),
    })
    .superRefine(checkServiceBindings),
);
export type ServicePolicy = z.infer<typeof ServicePolicySchema>;
