import { z } from 'zod';
import { NodeIdSchema } from '../protocol/identity.ts';
import { lazySchema } from '../protocol/lazy-schema.ts';
import { schemaParse } from '../protocol/schema-parse.ts';
import { serviceOperationTimeout } from './budgets.ts';
import { SERVICE_MAX_RESPONSE_BYTES, ServiceIdSchema } from './contracts.ts';
import {
  DeviceServiceScopeSchema,
  ServiceBindingSchema,
  type ServiceDescriptor,
  ServiceDescriptorSchema,
  ServiceGrantsSchema,
  ServiceLimitsSchema,
  ServiceScopeSchema,
  type ServiceStreamLimits,
  ServiceStreamLimitsSchema,
} from './policy-schema.ts';

/** The most services one node's owners may declare: each costs an admission key and a socket budget. */
export const MAX_DECLARED_SERVICES = 32;

/**
 * A prefix of service names the fleet lets one node serve, ending in a dot: `owner.` admits
 * `owner.delivery` and `owner.analytics.read`, never `owner` itself and never `ownerx.delivery`.
 */
export const ServiceNamespaceSchema = lazySchema(() =>
  z
    .string()
    .max(127)
    .regex(
      /^[a-z0-9][a-z0-9._-]*\.$/,
      'a service namespace is a service-name prefix ending in "."',
    ),
);

export function serviceInNamespace(namespace: string, service: string): boolean {
  return service.length > namespace.length && service.startsWith(namespace);
}

/** One node that may call the declared service, and what it may do there. */
const DeclaredCallerSchema = lazySchema(() =>
  z.strictObject({
    caller: NodeIdSchema,
    scope: ServiceScopeSchema,
  }),
);

/**
 * What an owner installs beside its service: where the node reaches it, and who may call it.
 *
 * The file is the owner's. The node reads it and tells the brokers who may call; nobody else edits
 * it, and adding a service or a reader is an edit here, not a request to whoever runs the fleet.
 */
export const ServiceDeclarationSchema = lazySchema(() =>
  z
    .strictObject({
      binding: ServiceBindingSchema,
      callers: z.array(DeclaredCallerSchema).default([]),
      /**
       * What a device paired with this machine may do here. Absent, nothing: a phone reaches only the
       * services whose owner named it a caller. Each entry may also name `permission` for devices
       * restricted at invite time; when omitted, `service-read` requires `read` and an operation
       * scope requires that operation's `effect` (`read` or `write`).
       */
      devices: z.array(DeviceServiceScopeSchema).optional(),
    })
    .superRefine((value, ctx) => {
      const seen = new Set<string>();
      for (const [index, entry] of value.callers.entries()) {
        const key = JSON.stringify([entry.caller, entry.scope]);
        if (seen.has(key))
          ctx.addIssue({
            code: 'custom',
            path: ['callers', index],
            message: 'duplicate caller scope',
          });
        seen.add(key);
      }
      const scopes = new Set<string>();
      for (const [index, scope] of (value.devices ?? []).entries()) {
        const key = JSON.stringify([
          scope.kind,
          scope.kind === 'operation' ? scope.operation : null,
          scope.permission ?? null,
        ]);
        if (scopes.has(key))
          ctx.addIssue({
            code: 'custom',
            path: ['devices', index],
            message: 'duplicate device scope',
          });
        scopes.add(key);
      }
    }),
);
export type ServiceDeclaration = z.infer<typeof ServiceDeclarationSchema>;
export type ServiceDeclarationInput = z.input<typeof ServiceDeclarationSchema>;

/**
 * The largest declaration file a node reads, and the only bound on how many callers it names. A
 * caller entry takes under a hundred bytes, and a caller granted write operations one by one takes
 * one entry per operation, so this admits several hundred; a bigger file is a wrong path, and the
 * node polls it every few seconds.
 */
export const SERVICE_MAX_DECLARATION_BYTES = 64 * 1024;

/**
 * Validates a parsed declaration the way the node agent does, with the same one-line reason.
 *
 * The agent calls exactly this function for every declaration file it polls, so an owner's tooling
 * that calls it before writing the file gets the verdict the node will reach, not a copy of it.
 */
export const parseServiceDeclaration = schemaParse(ServiceDeclarationSchema);

/** Binding ceilings derived directly from a validated `ServiceDescriptor`. */
export interface ServiceBindingLimitsFromDescriptor {
  readonly maxInflight: number;
  readonly limits: z.output<typeof ServiceLimitsSchema>;
  readonly streamLimits?: ServiceStreamLimits;
}

/**
 * Computes `ServiceBinding` concurrency, unary `limits`, and optional `streamLimits` from a
 * `ServiceDescriptor` so owners never duplicate or clamp per-operation limits by hand.
 *
 * - `limits.requestBytes` and `limits.timeoutMs` span every operation (stream operations keep
 *   opening/header wait within the unary ceiling).
 * - `limits.responseBytes` takes the widest unary operation (or clamps stream responses to
 *   `SERVICE_MAX_RESPONSE_BYTES` for stream-only services so `ServiceBindingSchema` stays valid).
 * - `streamLimits` is emitted whenever at least one streaming operation exists, spanning the
 *   widest stream response size and stream lifetime (`lifetimeMs ?? limits.timeoutMs`).
 */
export function serviceBindingLimitsFromDescriptor(
  descriptor: ServiceDescriptor,
): ServiceBindingLimitsFromDescriptor {
  const parsed = ServiceDescriptorSchema.parse(descriptor);
  const unaryOps = parsed.operations.filter(
    (operation) => operation.response.kind === 'unary',
  );
  const streamOps = parsed.operations.filter(
    (operation) => operation.response.kind === 'stream',
  );
  const requestBytes = Math.max(
    ...parsed.operations.map((operation) => operation.limits.requestBytes),
  );
  const timeoutMs = Math.max(
    ...parsed.operations.map((operation) => operation.limits.timeoutMs),
  );
  const responseBytes =
    unaryOps.length > 0
      ? Math.max(...unaryOps.map((operation) => operation.limits.responseBytes))
      : Math.min(
          SERVICE_MAX_RESPONSE_BYTES,
          Math.max(...streamOps.map((operation) => operation.limits.responseBytes)),
        );
  const limits = ServiceLimitsSchema.parse({
    requestBytes,
    responseBytes,
    timeoutMs,
  });
  if (streamOps.length === 0) {
    return { maxInflight: parsed.maxInflight, limits };
  }
  const streamLimits = ServiceStreamLimitsSchema.parse({
    responseBytes: Math.max(
      ...streamOps.map((operation) => operation.limits.responseBytes),
    ),
    lifetimeMs: Math.max(
      ...streamOps.map((operation) => serviceOperationTimeout(operation)),
    ),
  });
  return { maxInflight: parsed.maxInflight, limits, streamLimits };
}

/** Node → broker: the complete set of grants to call services on this node that its owners declare. */
export const ServiceDeclareSchema = lazySchema(() =>
  z.strictObject({
    target: NodeIdSchema,
    grants: ServiceGrantsSchema,
  }),
);
export type ServiceDeclare = z.infer<typeof ServiceDeclareSchema>;

export const ServiceDeclareRefusalSchema = lazySchema(() =>
  z.strictObject({
    service: ServiceIdSchema,
    caller: NodeIdSchema,
    detail: z.string().max(512),
  }),
);
export type ServiceDeclareRefusal = z.infer<typeof ServiceDeclareRefusalSchema>;

export const ServiceDeclareAckSchema = lazySchema(() =>
  z.strictObject({
    accepted: z.number().int().min(0),
    // The count follows the admitted declaration's byte budget, including all bounded owner files.
    refused: z.array(ServiceDeclareRefusalSchema),
  }),
);
export type ServiceDeclareAck = z.infer<typeof ServiceDeclareAckSchema>;
