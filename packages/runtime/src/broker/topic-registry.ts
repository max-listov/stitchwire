import type { NodeId } from '../../../contracts/src/protocol/identity.ts';
import {
  type EventDeclare,
  type EventDeclareAck,
  type EventDeclareRefusal,
  isTopicInNamespace,
  type TopicDeclaration,
  TopicDeclarationSchema,
  type TopicProfile,
} from '../../../contracts/src/protocol/topic.ts';
import type { BrokerConfig, TopicNamespaceGrant } from '../config/broker.ts';
import { ownEntry } from '../json.ts';

/** Where a topic came from: the fleet's configuration, or its owner's declaration. */
export type TopicSource = 'fleet' | 'owner';

export type TopicLookup =
  | { state: 'declared'; declaration: TopicDeclaration; source: TopicSource }
  /** Inside a granted namespace, but its producer has not declared it — yet, or any more. */
  | { state: 'undeclared'; namespace: string; producer: NodeId }
  | { state: 'unknown' };

interface RegisteredTopic {
  name: string;
  declaration: TopicDeclaration;
  source: TopicSource;
}

/**
 * Every topic this broker routes, from both places a topic can come from.
 *
 * Fleet topics are fixed by configuration. Owner topics arrive from their producer, inside a
 * namespace the configuration granted to that producer, and live until the same producer declares
 * again: each declaration replaces the previous one whole. Nothing here is persisted — after a
 * restart the producer's next connection declares again, and until then its names answer
 * `undeclared`, which a subscriber is told to wait out rather than give up on.
 */
export interface PreparedTopicRegistryConfig {
  readonly config: Pick<BrokerConfig, 'topics' | 'topicNamespaces'>;
  readonly declared: Map<NodeId, Map<string, TopicDeclaration>>;
  readonly removedTopics: readonly string[];
  readonly acks: Map<NodeId, EventDeclareAck>;
  readonly changedAcks: Map<NodeId, EventDeclareAck>;
}

export class TopicRegistry {
  private declared = new Map<NodeId, Map<string, TopicDeclaration>>();
  /** Last raw owner declaration per producer so namespace updates re-admit using original profiles. */
  private readonly rawDeclarations = new Map<NodeId, EventDeclare>();
  /** Last verdict sent to each declaring producer so unchanged editions avoid redundant notices. */
  private lastAcks = new Map<NodeId, EventDeclareAck>();

  constructor(private config: Pick<BrokerConfig, 'topics' | 'topicNamespaces'>) {}

  lookup(name: string): TopicLookup {
    const fleet = ownEntry(this.config.topics, name);
    if (fleet !== undefined)
      return { state: 'declared', declaration: fleet, source: 'fleet' };
    const namespace = this.namespaceOf(name);
    if (namespace === undefined) return { state: 'unknown' };
    const [prefix, grant] = namespace;
    const owned = this.declared.get(grant.producer)?.get(name);
    return owned === undefined
      ? { state: 'undeclared', namespace: prefix, producer: grant.producer }
      : { state: 'declared', declaration: owned, source: 'owner' };
  }

  resolve(name: string): TopicDeclaration | undefined {
    const found = this.lookup(name);
    return found.state === 'declared' ? found.declaration : undefined;
  }

  entries(): RegisteredTopic[] {
    const fleet = Object.entries(this.config.topics).map(
      ([name, declaration]): RegisteredTopic => ({ name, declaration, source: 'fleet' }),
    );
    const owned = [...this.declared.values()].flatMap((topics) =>
      [...topics].map(
        ([name, declaration]): RegisteredTopic => ({
          name,
          declaration,
          source: 'owner',
        }),
      ),
    );
    return [...fleet, ...owned].sort((left, right) =>
      left.name.localeCompare(right.name),
    );
  }

  /**
   * Replace everything this producer declared. Each name is judged on its own, so one bad entry
   * costs the owner that entry and a reason, not the whole file. Returns the names that stopped
   * existing, so the state kept for them can be released, and the topics that still exist under a
   * different declaration, so what was granted under the old one can be judged again.
   */
  declare(
    nodeId: NodeId,
    request: EventDeclare,
  ): {
    ack: EventDeclareAck;
    withdrawn: string[];
    changed: Map<string, TopicDeclaration>;
  } {
    const names = Object.keys(request.topics).sort();
    if (request.producer !== nodeId)
      return {
        ack: {
          accepted: [],
          refused: names.map((topic) => ({
            topic,
            detail: 'declaring identity does not match the authenticated socket',
          })),
        },
        withdrawn: [],
        changed: new Map(),
      };
    const accepted: string[] = [];
    const refused: EventDeclareRefusal[] = [];
    const next = new Map<string, TopicDeclaration>();
    const usage = new Map<string, { topics: number; retainedBytes: number }>();
    for (const name of names) {
      const topic = request.topics[name];
      if (topic === undefined) continue;
      const verdict = this.admit(this.config, nodeId, name, topic, usage);
      if (typeof verdict === 'string') refused.push({ topic: name, detail: verdict });
      else {
        next.set(name, verdict);
        accepted.push(name);
      }
    }
    const ack: EventDeclareAck = { accepted, refused };
    if (names.length === 0) {
      this.rawDeclarations.delete(nodeId);
      this.lastAcks.delete(nodeId);
    } else {
      this.rawDeclarations.set(nodeId, request);
      this.lastAcks.set(nodeId, ack);
    }
    const previous = this.declared.get(nodeId) ?? new Map<string, TopicDeclaration>();
    if (next.size === 0) this.declared.delete(nodeId);
    else this.declared.set(nodeId, next);
    const changed = new Map<string, TopicDeclaration>();
    for (const [name, declaration] of next) {
      const before = previous.get(name);
      if (before !== undefined && JSON.stringify(before) !== JSON.stringify(declaration))
        changed.set(name, declaration);
    }
    return {
      ack,
      withdrawn: [...previous.keys()].filter((name) => !next.has(name)),
      changed,
    };
  }

  /**
   * Phase 1: re-evaluate every live fleet and owner-declared topic against `nextConfig` without
   * mutating this registry.
   */
  prepareConfigUpdate(
    nextConfig: Pick<BrokerConfig, 'topics' | 'topicNamespaces'>,
  ): PreparedTopicRegistryConfig {
    const previousNames = new Set<string>(Object.keys(this.config.topics));
    for (const topics of this.declared.values()) {
      for (const name of topics.keys()) previousNames.add(name);
    }
    const nextDeclared = new Map<NodeId, Map<string, TopicDeclaration>>();
    const nextNames = new Set<string>(Object.keys(nextConfig.topics));
    const nextAcks = new Map<NodeId, EventDeclareAck>();
    const changedAcks = new Map<NodeId, EventDeclareAck>();
    for (const [nodeId, request] of this.rawDeclarations) {
      const names = Object.keys(request.topics).sort();
      const admitted = new Map<string, TopicDeclaration>();
      const accepted: string[] = [];
      const refused: EventDeclareRefusal[] = [];
      const usage = new Map<string, { topics: number; retainedBytes: number }>();
      for (const name of names) {
        const topic = request.topics[name];
        if (topic === undefined) continue;
        const verdict = this.admit(nextConfig, nodeId, name, topic, usage);
        if (typeof verdict === 'string') refused.push({ topic: name, detail: verdict });
        else {
          admitted.set(name, verdict);
          accepted.push(name);
          nextNames.add(name);
        }
      }
      if (admitted.size > 0) nextDeclared.set(nodeId, admitted);
      const ack: EventDeclareAck = { accepted, refused };
      nextAcks.set(nodeId, ack);
      if (JSON.stringify(this.lastAcks.get(nodeId)) !== JSON.stringify(ack)) {
        changedAcks.set(nodeId, ack);
      }
    }
    const removedTopics = [...previousNames].filter((name) => !nextNames.has(name));
    return {
      config: nextConfig,
      declared: nextDeclared,
      removedTopics,
      acks: nextAcks,
      changedAcks,
    };
  }

  /** Phase 2: commit prepared fleet topics and re-evaluated owner topics synchronously. */
  commitConfigUpdate(prepared: PreparedTopicRegistryConfig): void {
    this.config = prepared.config;
    this.declared = prepared.declared;
    this.lastAcks = prepared.acks;
  }

  private admit(
    config: Pick<BrokerConfig, 'topics' | 'topicNamespaces'>,
    nodeId: NodeId,
    name: string,
    topic: TopicProfile,
    usage: Map<string, { topics: number; retainedBytes: number }>,
  ): TopicDeclaration | string {
    if (ownEntry(config.topics, name) !== undefined)
      return 'the fleet configuration already declares this topic';
    const namespace = this.namespaceOf(name, config);
    if (namespace === undefined) return 'no namespace on this broker holds this name';
    const [prefix, grant] = namespace;
    if (grant.producer !== nodeId)
      return `namespace '${prefix}' is granted to ${grant.producer}`;
    const subscribers = topic.subscribers ?? grant.subscribers;
    const outside = subscribers.filter(
      (subscriber) => !grant.subscribers.includes(subscriber),
    );
    if (outside.length > 0)
      return `namespace '${prefix}' does not admit ${outside[0]} (${outside.length} outside subscriber(s))`;
    const used = usage.get(prefix) ?? { topics: 0, retainedBytes: 0 };
    if (used.topics + 1 > grant.maxTopics)
      return `namespace '${prefix}' holds at most ${grant.maxTopics} topics`;
    if (used.retainedBytes + topic.retain.maxBytes > grant.maxRetainedBytes)
      return `namespace '${prefix}' may retain at most ${grant.maxRetainedBytes} bytes in total`;
    usage.set(prefix, {
      topics: used.topics + 1,
      retainedBytes: used.retainedBytes + topic.retain.maxBytes,
    });
    return TopicDeclarationSchema.parse({ ...topic, producer: nodeId, subscribers });
  }

  /** Configuration refuses overlapping namespaces, so a name has at most one. */
  private namespaceOf(
    name: string,
    config: Pick<BrokerConfig, 'topicNamespaces'> = this.config,
  ): [string, TopicNamespaceGrant] | undefined {
    return Object.entries(config.topicNamespaces).find(([prefix]) =>
      isTopicInNamespace(prefix, name),
    );
  }
}
