import { z } from 'zod';
import { TopicNameSchema } from '../protocol/event.ts';
import { NodeIdSchema, NodeZoneSchema } from '../protocol/identity.ts';
import {
  isTopicInNamespace,
  namespacesOverlap,
  TopicDeclarationSchema,
  TopicNamespaceSchema,
} from '../protocol/topic.ts';
import {
  type FleetManifest,
  FleetManifestSchema,
  FleetMemberSchema,
  FleetTopicGrantSchema,
  type FleetTopicSchema,
  fleetManifestShape,
  refineFleetManifest,
} from './manifest.ts';
import {
  expandRoleAccess,
  FleetRoleNameSchema,
  FleetRoleSchema,
  FleetSubscriberSchema,
  MAX_FLEET_ROLES,
  parseRoleRef,
  refineFleetRoles,
  resolveSourceSubscribers,
} from './source-roles.ts';

/** Placeholder replaced by each matched member's `nodeId` when expanding a topic rule. */
const TOPIC_RULE_NODE_PLACEHOLDER = '{node}';
/** Maximum topic rules declared in one source manifest. */
const MAX_TOPIC_RULES = 64;

/** Replaces `@role` placeholders with valid probe node IDs before strict topic profile validation. */
function probeSubscribers(subscribers: readonly string[]): string[] {
  return subscribers.map((entry, index) =>
    parseRoleRef(entry) === null ? entry : `role-probe-${index}`,
  );
}

/** Source-level fleet topic accepting both node IDs and `@<role>` references in `subscribers`. */
const FleetSourceTopicSchema = z
  .looseObject({
    producer: NodeIdSchema,
    subscribers: z.array(FleetSubscriberSchema).min(1).max(256),
  })
  .superRefine((topic, ctx) => {
    const parsed = TopicDeclarationSchema.safeParse({
      ...topic,
      subscribers: probeSubscribers(topic.subscribers),
    });
    if (!parsed.success) {
      for (const issue of parsed.error.issues) {
        ctx.addIssue({ code: 'custom', path: issue.path, message: issue.message });
      }
    }
  });

/** Source-level topic namespace grant accepting both node IDs and `@<role>` references. */
const FleetSourceTopicNamespaceSchema = z.strictObject({
  producer: NodeIdSchema,
  ...FleetTopicGrantSchema.shape,
  subscribers: z.array(FleetSubscriberSchema).min(1).max(256),
});

/**
 * Topic name template carrying `{node}` (for example `release.{node}.lifecycle`).
 * Replacing `{node}` with a probe node id must already form a valid topic name.
 */
export const FleetTopicRuleTemplateSchema = z
  .string()
  .min(TOPIC_RULE_NODE_PLACEHOLDER.length + 1)
  .max(128)
  .refine((template) => template.includes(TOPIC_RULE_NODE_PLACEHOLDER), {
    message: `a topic rule template must include '${TOPIC_RULE_NODE_PLACEHOLDER}'`,
  })
  .refine(
    (template) =>
      TopicNameSchema.safeParse(template.replaceAll(TOPIC_RULE_NODE_PLACEHOLDER, 'node'))
        .success,
    {
      message: 'a topic rule template must expand to a valid topic name',
    },
  );

/**
 * A rule that generates one fleet topic per matching member when signing a bundle.
 *
 * Profile fields are validated through `TopicDeclarationSchema` (strict, so unknown keys and
 * contradictory settings such as `latest-wins` with retention are refused) while preserving only
 * the author's explicitly written profile keys in the expanded edition.
 */
export const FleetTopicRuleSchema = z
  .looseObject({
    subscribers: z.array(FleetSubscriberSchema).min(1).max(256),
    zones: z.array(NodeZoneSchema).min(1).max(2).optional(),
    exclude: z.record(NodeIdSchema, z.string().trim().min(1).max(200)).optional(),
  })
  .superRefine((rule, ctx) => {
    if (Object.hasOwn(rule, 'producer')) {
      ctx.addIssue({
        code: 'custom',
        path: ['producer'],
        message: 'a topic rule derives producer from each matched member',
      });
    }
    if (rule.zones !== undefined && new Set(rule.zones).size !== rule.zones.length) {
      ctx.addIssue({
        code: 'custom',
        path: ['zones'],
        message: 'duplicate zone',
      });
    }
    const {
      zones: _zones,
      exclude: _exclude,
      producer: _producer,
      ...topicProfile
    } = rule;
    const parsed = TopicDeclarationSchema.safeParse({
      ...topicProfile,
      producer: 'rule-probe',
      subscribers: probeSubscribers(rule.subscribers),
    });
    if (!parsed.success) {
      for (const issue of parsed.error.issues) {
        ctx.addIssue({ code: 'custom', path: issue.path, message: issue.message });
      }
    }
  });
export type FleetTopicRule = z.output<typeof FleetTopicRuleSchema>;

function matchingRuleMembers(
  members: Record<string, { copy: 'full' | 'own'; zone: 'inner' | 'outer' }>,
  rule: FleetTopicRule,
): string[] {
  const allowedZones = rule.zones === undefined ? null : new Set(rule.zones);
  const excluded = rule.exclude ?? {};
  return Object.entries(members)
    .filter(
      ([node, member]) =>
        (allowedZones === null || allowedZones.has(member.zone)) &&
        !Object.hasOwn(excluded, node),
    )
    .map(([node]) => node)
    .sort((left, right) => (left < right ? -1 : left > right ? 1 : 0));
}

function expandedTopicBody(
  rule: FleetTopicRule,
  producer: string,
  subscribers: string[],
): z.output<typeof FleetTopicSchema> {
  const { zones: _zones, exclude: _exclude, ...topicProfile } = rule;
  return { ...topicProfile, producer, subscribers };
}

/**
 * Source schema for an authored `fleet-access.json` file.
 *
 * Distinct from `FleetManifestSchema` (the signed edition schema carried inside `fleet-bundle.json`
 * and verified by older runtimes): `FleetSourceManifestSchema` additionally allows `roles` (plus
 * `@<role>` subscriber references) and `topicRules`, which `expandFleetSourceManifest` expands
 * into ordinary `access`, `topics`, and `topicNamespaces` entries before signing.
 */
export const FleetSourceManifestSchema = fleetManifestShape(FleetMemberSchema)
  .extend({
    topics: z.record(TopicNameSchema, FleetSourceTopicSchema).default({}),
    topicNamespaces: z
      .record(TopicNamespaceSchema, FleetSourceTopicNamespaceSchema)
      .default({}),
    roles: z
      .record(FleetRoleNameSchema, FleetRoleSchema)
      .refine((roles) => Object.keys(roles).length <= MAX_FLEET_ROLES, {
        message: `at most ${MAX_FLEET_ROLES} roles may be declared`,
      })
      .optional(),
    topicRules: z
      .record(FleetTopicRuleTemplateSchema, FleetTopicRuleSchema)
      .refine((rules) => Object.keys(rules).length <= MAX_TOPIC_RULES, {
        message: `at most ${MAX_TOPIC_RULES} topic rules may be declared`,
      })
      .optional(),
  })
  .superRefine((manifest, ctx) => {
    const members = new Set(Object.keys(manifest.members));
    const outer = (node: string): boolean =>
      Object.hasOwn(manifest.members, node) && manifest.members[node]?.zone === 'outer';

    // Validate roles first so `@role` checks below have complete role definitions.
    refineFleetRoles(manifest.members, manifest.roles, ctx);

    // Validate explicit access, serviceNamespaces, and members using the core manifest rules,
    // passing empty topics/topicNamespaces here because source topics/namespaces may carry `@role`.
    refineFleetManifest(
      {
        members: manifest.members,
        access: manifest.access,
        topics: {},
        topicNamespaces: {},
        serviceNamespaces: manifest.serviceNamespaces,
      },
      ctx,
    );

    for (const [topic, declaration] of Object.entries(manifest.topics)) {
      if (!members.has(declaration.producer)) {
        ctx.addIssue({
          code: 'custom',
          path: ['topics', topic, 'producer'],
          message: `'${declaration.producer}' is not a member`,
        });
      }
      const subscribers = resolveSourceSubscribers(
        declaration.subscribers,
        manifest.members,
        manifest.roles,
        ['topics', topic, 'subscribers'],
        ctx,
      );
      for (const subscriber of subscribers) {
        if (outer(subscriber) && subscriber !== declaration.producer) {
          ctx.addIssue({
            code: 'custom',
            path: ['topics', topic, 'subscribers'],
            message: `'${subscriber}' is an outer node: it reads only what it produces`,
          });
        }
      }
    }

    const prefixes = Object.keys(manifest.topicNamespaces);
    for (const [index, prefix] of prefixes.entries()) {
      const grant = manifest.topicNamespaces[prefix];
      if (grant === undefined) continue;
      if (!members.has(grant.producer)) {
        ctx.addIssue({
          code: 'custom',
          path: ['topicNamespaces', prefix, 'producer'],
          message: `'${grant.producer}' is not a member`,
        });
      }
      const subscribers = resolveSourceSubscribers(
        grant.subscribers,
        manifest.members,
        manifest.roles,
        ['topicNamespaces', prefix, 'subscribers'],
        ctx,
      );
      for (const subscriber of subscribers) {
        if (outer(subscriber) && subscriber !== grant.producer) {
          ctx.addIssue({
            code: 'custom',
            path: ['topicNamespaces', prefix, 'subscribers'],
            message: `'${subscriber}' is an outer node: it reads only what it produces`,
          });
        }
      }
      for (const other of prefixes.slice(index + 1)) {
        if (namespacesOverlap(prefix, other)) {
          ctx.addIssue({
            code: 'custom',
            path: ['topicNamespaces', prefix],
            message: `overlaps '${other}'`,
          });
        }
      }
    }

    const rules = manifest.topicRules;
    if (rules === undefined) return;
    const expandedOwner = new Map<string, string>();

    for (const [template, rule] of Object.entries(rules)) {
      const subscribers = resolveSourceSubscribers(
        rule.subscribers,
        manifest.members,
        manifest.roles,
        ['topicRules', template, 'subscribers'],
        ctx,
      );
      for (const excludedNode of Object.keys(rule.exclude ?? {})) {
        if (!members.has(excludedNode)) {
          ctx.addIssue({
            code: 'custom',
            path: ['topicRules', template, 'exclude', excludedNode],
            message: `'${excludedNode}' is not a member`,
          });
        }
      }

      const matched = matchingRuleMembers(manifest.members, rule);
      for (const subscriber of subscribers) {
        if (!outer(subscriber)) continue;
        const readsForeign =
          matched.length === 0 || matched.some((producer) => producer !== subscriber);
        if (readsForeign) {
          ctx.addIssue({
            code: 'custom',
            path: ['topicRules', template, 'subscribers'],
            message: `'${subscriber}' is an outer node: it reads only what it produces`,
          });
        }
      }

      for (const node of matched) {
        const topic = template.replaceAll(TOPIC_RULE_NODE_PLACEHOLDER, node);
        const validName = TopicNameSchema.safeParse(topic);
        if (!validName.success) {
          ctx.addIssue({
            code: 'custom',
            path: ['topicRules', template],
            message: `expanded topic '${topic}' for '${node}' is not a valid topic name`,
          });
          continue;
        }
        if (Object.hasOwn(manifest.topics, topic)) {
          ctx.addIssue({
            code: 'custom',
            path: ['topicRules', template],
            message: `expands to '${topic}', which is already declared in topics`,
          });
          continue;
        }
        const existingTemplate = expandedOwner.get(topic);
        if (existingTemplate !== undefined) {
          ctx.addIssue({
            code: 'custom',
            path: ['topicRules', template],
            message: `expands to '${topic}', which collides with rule '${existingTemplate}'`,
          });
          continue;
        }
        const overlappingNamespace = prefixes.find((prefix) =>
          isTopicInNamespace(prefix, topic),
        );
        if (overlappingNamespace !== undefined) {
          ctx.addIssue({
            code: 'custom',
            path: ['topicRules', template],
            message: `expands to '${topic}', which lies inside topicNamespace '${overlappingNamespace}'`,
          });
          continue;
        }
        expandedOwner.set(topic, template);
      }
    }
  });

export type FleetSourceManifest = z.output<typeof FleetSourceManifestSchema>;
export type FleetSourceManifestInput = z.input<typeof FleetSourceManifestSchema>;

/**
 * Expand an authored `FleetSourceManifest` (including any `roles`, `@<role>` subscriber
 * references, and `topicRules`) into a strict signed-edition `FleetManifest`
 * (`FleetManifestSchema`), omitting `roles` and `topicRules` so older runtimes read the signed
 * bundle unchanged.
 */
export function expandFleetSourceManifest(
  input: FleetSourceManifestInput | FleetSourceManifest,
): FleetManifest {
  const source = FleetSourceManifestSchema.parse(input);
  const access = expandRoleAccess(source.access, source.roles);

  const expandedTopics: Array<[string, z.output<typeof FleetTopicSchema>]> =
    Object.entries(source.topics).map(([topic, declaration]) => [
      topic,
      {
        ...declaration,
        subscribers: resolveSourceSubscribers(
          declaration.subscribers,
          source.members,
          source.roles,
          ['topics', topic, 'subscribers'],
        ),
      },
    ]);

  const rules = source.topicRules;
  const hasRules = rules !== undefined && Object.keys(rules).length > 0;
  if (hasRules) {
    for (const [template, rule] of Object.entries(rules)) {
      const subscribers = resolveSourceSubscribers(
        rule.subscribers,
        source.members,
        source.roles,
        ['topicRules', template, 'subscribers'],
      );
      for (const node of matchingRuleMembers(source.members, rule)) {
        const topic = template.replaceAll(TOPIC_RULE_NODE_PLACEHOLDER, node);
        expandedTopics.push([topic, expandedTopicBody(rule, node, subscribers)]);
      }
    }
    expandedTopics.sort(([left], [right]) => (left < right ? -1 : left > right ? 1 : 0));
  }

  const expandedTopicNamespaces = Object.fromEntries(
    Object.entries(source.topicNamespaces).map(([prefix, grant]) => [
      prefix,
      {
        ...grant,
        subscribers: resolveSourceSubscribers(
          grant.subscribers,
          source.members,
          source.roles,
          ['topicNamespaces', prefix, 'subscribers'],
        ),
      },
    ]),
  );

  return FleetManifestSchema.parse({
    version: source.version,
    members: source.members,
    access,
    topics: Object.fromEntries(expandedTopics),
    topicNamespaces: expandedTopicNamespaces,
    serviceNamespaces: source.serviceNamespaces,
  });
}
