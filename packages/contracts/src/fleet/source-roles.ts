import { z } from 'zod';
import { MAX_NODES } from '../protocol/bounds.ts';
import { CommandNameSchema, NodeIdSchema, SLUG_PATTERN } from '../protocol/identity.ts';
import { ServiceIdSchema } from '../service/contracts.ts';
import { type FleetManifest, ScopeSchema, TargetSchema } from './manifest.ts';

/** Maximum named roles declared in one authored source manifest. */
export const MAX_FLEET_ROLES = 32;
/** Maximum expanded subscribers on a topic or topic namespace. */
const MAX_EXPANDED_SUBSCRIBERS = 256;

const ROLE_REF_PREFIX = '@';
const ROLE_REF_PATTERN = /^@[a-z0-9][a-z0-9-]{0,62}$/;

/** Canonical role name in `fleet-access.json` (`roles.<name>`). */
export const FleetRoleNameSchema = z.string().min(1).max(63).regex(SLUG_PATTERN);
export type FleetRoleName = z.output<typeof FleetRoleNameSchema>;

/** Subscriber reference pointing at a declared role (`@<roleName>`). */
export const FleetRoleRefSchema = z.string().regex(ROLE_REF_PATTERN, {
  message:
    'role reference must be @<role-name> using lowercase letters, digits and hyphens',
});
export type FleetRoleRef = z.output<typeof FleetRoleRefSchema>;

/** One subscriber entry in an authored source manifest: either a node ID or `@<role>`. */
export const FleetSubscriberSchema = z.union([NodeIdSchema, FleetRoleRefSchema]);
export type FleetSubscriber = z.output<typeof FleetSubscriberSchema>;

/** Returns the role name when `entry` is a `@<role>` reference, or `null` for a plain node ID. */
export function parseRoleRef(entry: string): string | null {
  return entry.startsWith(ROLE_REF_PREFIX) ? entry.slice(ROLE_REF_PREFIX.length) : null;
}

/**
 * One access grant carried by a role (`roles.<name>.access[]`).
 *
 * Deliberately narrower than explicit per-pair `access`:
 * - Interactive `ssh` is omitted and must always be written as an explicit node-to-node pair.
 * - Wildcard target `*` is permitted only for reachability probing (`peer: true`); commands,
 *   services and streams must name concrete target nodes so a role can never grant execution or
 *   streaming on an unlisted host by accident.
 */
export const FleetRoleAccessSchema = z
  .strictObject({
    to: TargetSchema,
    services: z.record(ServiceIdSchema, z.array(ScopeSchema).min(1)).optional(),
    commands: z.array(CommandNameSchema).min(1).optional(),
    peer: z.literal(true).optional(),
    stream: z.literal(true).optional(),
  })
  .superRefine((entry, ctx) => {
    if (entry.to === '*' && Object.keys(entry.services ?? {}).length > 0) {
      ctx.addIssue({
        code: 'custom',
        path: ['to'],
        message: 'role service grants require a concrete target node',
      });
    }
    if (entry.to === '*' && entry.commands !== undefined) {
      ctx.addIssue({
        code: 'custom',
        path: ['to'],
        message: 'role command grants require a concrete target node',
      });
    }
    if (entry.to === '*' && entry.stream === true) {
      ctx.addIssue({
        code: 'custom',
        path: ['to'],
        message: 'role stream grants require a concrete target node',
      });
    }
    if (!entry.services && !entry.commands && !entry.peer && !entry.stream) {
      ctx.addIssue({
        code: 'custom',
        path: [],
        message: 'role access entry grants nothing',
      });
    }
  });
export type FleetRoleAccess = z.output<typeof FleetRoleAccessSchema>;

/**
 * Named role grouping equal inner members in an authored `fleet-access.json`.
 *
 * Expands completely into ordinary `access` pairs and `subscribers` lists before signing so the
 * signed `FleetManifest` carries no `roles` key and remains compatible with older runtimes.
 */
export const FleetRoleSchema = z.strictObject({
  members: z.array(NodeIdSchema).min(1).max(MAX_NODES),
  access: z.array(FleetRoleAccessSchema).max(256).default([]),
  /** Optional target nodes that this role is explicitly forbidden from targeting in `access`. */
  forbidTargets: z.array(NodeIdSchema).max(MAX_NODES).optional(),
});
export type FleetRole = z.output<typeof FleetRoleSchema>;

/** Validates `roles` definitions against `members`, zones, duplicates and `forbidTargets`. */
export function refineFleetRoles(
  members: Record<string, { copy: 'full' | 'own'; zone: 'inner' | 'outer' }>,
  roles: Record<string, FleetRole> | undefined,
  ctx: z.RefinementCtx,
): void {
  if (roles === undefined) return;
  const memberIds = new Set(Object.keys(members));
  const outer = (node: string): boolean =>
    Object.hasOwn(members, node) && members[node]?.zone === 'outer';

  for (const [roleName, role] of Object.entries(roles)) {
    const seenMembers = new Set<string>();
    for (const node of role.members) {
      if (!memberIds.has(node)) {
        ctx.addIssue({
          code: 'custom',
          path: ['roles', roleName, 'members'],
          message: `'${node}' is not a member`,
        });
        continue;
      }
      if (outer(node)) {
        ctx.addIssue({
          code: 'custom',
          path: ['roles', roleName, 'members'],
          message: `'${node}' is an outer node: roles admit only inner members`,
        });
      }
      if (seenMembers.has(node)) {
        ctx.addIssue({
          code: 'custom',
          path: ['roles', roleName, 'members'],
          message: `duplicate role member '${node}'`,
        });
      }
      seenMembers.add(node);
    }

    const forbidden = new Set<string>();
    for (const target of role.forbidTargets ?? []) {
      if (!memberIds.has(target)) {
        ctx.addIssue({
          code: 'custom',
          path: ['roles', roleName, 'forbidTargets'],
          message: `'${target}' is not a member`,
        });
        continue;
      }
      if (forbidden.has(target)) {
        ctx.addIssue({
          code: 'custom',
          path: ['roles', roleName, 'forbidTargets'],
          message: `duplicate forbidden target '${target}'`,
        });
      }
      forbidden.add(target);
    }

    const seenTargets = new Set<string>();
    for (const [index, entry] of role.access.entries()) {
      if (entry.to !== '*') {
        if (!memberIds.has(entry.to)) {
          ctx.addIssue({
            code: 'custom',
            path: ['roles', roleName, 'access', index, 'to'],
            message: `'${entry.to}' is not a member`,
          });
        }
        if (forbidden.has(entry.to)) {
          ctx.addIssue({
            code: 'custom',
            path: ['roles', roleName, 'access', index, 'to'],
            message: `role '${roleName}' forbids targeting '${entry.to}'`,
          });
        }
      }
      if (seenTargets.has(entry.to)) {
        ctx.addIssue({
          code: 'custom',
          path: ['roles', roleName, 'access', index],
          message: `duplicate role access target '${entry.to}'`,
        });
      }
      seenTargets.add(entry.to);
      for (const [service, scopes] of Object.entries(entry.services ?? {})) {
        if (new Set(scopes).size !== scopes.length) {
          ctx.addIssue({
            code: 'custom',
            path: ['roles', roleName, 'access', index, 'services', service],
            message: 'duplicate scope',
          });
        }
      }
      if (entry.commands && new Set(entry.commands).size !== entry.commands.length) {
        ctx.addIssue({
          code: 'custom',
          path: ['roles', roleName, 'access', index, 'commands'],
          message: 'duplicate command',
        });
      }
    }
  }
}

/**
 * Validates and resolves a source `subscribers` list (plain node IDs and `@<role>` references)
 * into concrete member node IDs.
 */
export function resolveSourceSubscribers(
  subscribers: readonly string[],
  members: Record<string, { copy: 'full' | 'own'; zone: 'inner' | 'outer' }>,
  roles: Record<string, FleetRole> | undefined,
  path: Array<string | number>,
  ctx?: z.RefinementCtx,
): string[] {
  const seenRaw = new Set<string>();
  const resolved: string[] = [];
  const seenResolved = new Set<string>();
  let usedRole = false;

  for (const entry of subscribers) {
    if (seenRaw.has(entry)) {
      ctx?.addIssue({
        code: 'custom',
        path,
        message: `duplicate subscriber '${entry}'`,
      });
      continue;
    }
    seenRaw.add(entry);
    const roleName = parseRoleRef(entry);
    if (roleName !== null) {
      usedRole = true;
      const role =
        roles !== undefined && Object.hasOwn(roles, roleName)
          ? roles[roleName]
          : undefined;
      if (role === undefined) {
        ctx?.addIssue({
          code: 'custom',
          path,
          message: `unknown role '${entry}'`,
        });
        continue;
      }
      for (const node of role.members) {
        if (!seenResolved.has(node)) {
          seenResolved.add(node);
          resolved.push(node);
        }
      }
      continue;
    }
    if (!Object.hasOwn(members, entry)) {
      ctx?.addIssue({
        code: 'custom',
        path,
        message: `'${entry}' is not a member`,
      });
      continue;
    }
    if (!seenResolved.has(entry)) {
      seenResolved.add(entry);
      resolved.push(entry);
    }
  }

  if (resolved.length > MAX_EXPANDED_SUBSCRIBERS) {
    ctx?.addIssue({
      code: 'custom',
      path,
      message: `expands to ${resolved.length} subscribers, exceeding limit ${MAX_EXPANDED_SUBSCRIBERS}`,
    });
  }

  return usedRole
    ? resolved.sort((left, right) => (left < right ? -1 : left > right ? 1 : 0))
    : resolved;
}

type AccessEntry = FleetManifest['access'][number];

function mergeAccessEntry(
  base: AccessEntry | undefined,
  addition: AccessEntry,
): AccessEntry {
  if (base === undefined) return addition;
  const commands =
    base.commands === undefined && addition.commands === undefined
      ? undefined
      : [...new Set([...(base.commands ?? []), ...(addition.commands ?? [])])].sort();
  let services: AccessEntry['services'];
  if (base.services !== undefined || addition.services !== undefined) {
    const merged: Record<string, Array<string>> = {};
    const names = new Set([
      ...Object.keys(base.services ?? {}),
      ...Object.keys(addition.services ?? {}),
    ]);
    for (const name of [...names].sort()) {
      const baseScopes =
        base.services !== undefined && Object.hasOwn(base.services, name)
          ? (base.services[name] ?? [])
          : [];
      const addScopes =
        addition.services !== undefined && Object.hasOwn(addition.services, name)
          ? (addition.services[name] ?? [])
          : [];
      merged[name] = [...new Set([...baseScopes, ...addScopes])].sort();
    }
    services = merged;
  }
  const peer = base.peer === true || addition.peer === true ? true : undefined;
  const stream = base.stream === true || addition.stream === true ? true : undefined;
  const ssh = base.ssh === true || addition.ssh === true ? true : undefined;
  return {
    from: base.from,
    to: base.to,
    ...(services === undefined ? {} : { services }),
    ...(commands === undefined ? {} : { commands }),
    ...(peer === undefined ? {} : { peer }),
    ...(stream === undefined ? {} : { stream }),
    ...(ssh === undefined ? {} : { ssh }),
  };
}

/**
 * Merges role-generated `(member, to)` access entries with explicit top-level `access` entries.
 * Preserves the author's exact `access` array order when no role generates any access entry.
 */
export function expandRoleAccess(
  explicit: readonly AccessEntry[],
  roles: Record<string, FleetRole> | undefined,
): AccessEntry[] {
  const roleList = roles === undefined ? [] : Object.values(roles);
  const hasRoleAccess = roleList.some((role) => role.access.length > 0);
  if (!hasRoleAccess) return [...explicit];

  const byPair = new Map<string, AccessEntry>();
  for (const entry of explicit) {
    byPair.set(`${entry.from} ${entry.to}`, entry);
  }
  for (const role of roleList) {
    for (const member of role.members) {
      for (const grant of role.access) {
        const key = `${member} ${grant.to}`;
        const addition: AccessEntry = {
          from: member,
          to: grant.to,
          ...(grant.services === undefined ? {} : { services: grant.services }),
          ...(grant.commands === undefined ? {} : { commands: grant.commands }),
          ...(grant.peer === undefined ? {} : { peer: grant.peer }),
          ...(grant.stream === undefined ? {} : { stream: grant.stream }),
        };
        byPair.set(key, mergeAccessEntry(byPair.get(key), addition));
      }
    }
  }
  return [...byPair.values()].sort((left, right) => {
    if (left.from !== right.from) return left.from < right.from ? -1 : 1;
    if (left.to !== right.to) return left.to < right.to ? -1 : 1;
    return 0;
  });
}
