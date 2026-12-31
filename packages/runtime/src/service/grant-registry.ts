import type { NodeId } from '../../../contracts/src/protocol/identity.ts';
import {
  type ServiceDeclare,
  type ServiceDeclareAck,
  type ServiceDeclareRefusal,
  serviceInNamespace,
} from '../../../contracts/src/service/declaration.ts';
import type { ServiceGrant } from '../../../contracts/src/service/policy-schema.ts';
import type { BrokerConfig } from '../config/broker.ts';
import { ownEntry } from '../json.ts';

/**
 * Every service grant this broker routes, from both places a grant can come from.
 *
 * Fleet grants are fixed by configuration. Declared grants arrive from the node that serves the
 * service: it may grant calls only to itself, and only for a service inside a namespace the
 * configuration gave it. Each declaration replaces that node's previous one whole. Nothing here is
 * persisted — after a restart the node's next connection declares again.
 *
 * A caller this broker does not register is accepted rather than refused: such a grant can never
 * be exercised here, and refusing it would warn forever on a node whose readers reach it through
 * another broker.
 */
export interface PreparedServiceGrantConfig {
  readonly config: Pick<BrokerConfig, 'serviceGrants' | 'serviceNamespaces'>;
  readonly declared: Map<NodeId, ServiceGrant[]>;
  readonly acks: Map<NodeId, ServiceDeclareAck>;
  readonly changedAcks: Map<NodeId, ServiceDeclareAck>;
}

export class ServiceGrantRegistry {
  private declared = new Map<NodeId, ServiceGrant[]>();
  /** Last raw owner declaration per node so namespace/zone updates re-evaluate refused grants too. */
  private readonly rawDeclarations = new Map<NodeId, ServiceDeclare>();
  /** Last verdict sent to each declaring node so unchanged editions avoid redundant wire notices. */
  private lastAcks = new Map<NodeId, ServiceDeclareAck>();
  /**
   * Frozen snapshot combining configured and declared grants. Kept stable across reads so
   * downstream WeakMap grant indexes stay warm and external callers cannot mutate the indexed
   * array; cleared on every declaration mutation.
   */
  private cached: readonly ServiceGrant[] | null = null;

  constructor(
    private config: Pick<BrokerConfig, 'serviceGrants' | 'serviceNamespaces'>,
    /** An outer node is granted no calls, so a declaration naming one as caller is refused for it. */
    private readonly isOuter: (node: NodeId) => boolean,
  ) {}

  /** Phase 1: re-evaluate every stored node declaration against new namespaces/zones without mutating. */
  prepareConfigUpdate(
    nextConfig: Pick<BrokerConfig, 'serviceGrants' | 'serviceNamespaces'>,
    nextIsOuter: (node: NodeId) => boolean,
  ): PreparedServiceGrantConfig {
    const nextDeclared = new Map<NodeId, ServiceGrant[]>();
    const nextAcks = new Map<NodeId, ServiceDeclareAck>();
    const changedAcks = new Map<NodeId, ServiceDeclareAck>();
    for (const [nodeId, request] of this.rawDeclarations) {
      const { accepted, ack } = this.evaluate(nextConfig, nextIsOuter, nodeId, request);
      if (accepted.length > 0) nextDeclared.set(nodeId, accepted);
      nextAcks.set(nodeId, ack);
      if (JSON.stringify(this.lastAcks.get(nodeId)) !== JSON.stringify(ack)) {
        changedAcks.set(nodeId, ack);
      }
    }
    return {
      config: nextConfig,
      declared: nextDeclared,
      acks: nextAcks,
      changedAcks,
    };
  }

  /** Phase 2: commit prepared service grants and namespaces synchronously. */
  commitConfigUpdate(prepared: PreparedServiceGrantConfig): void {
    this.config = prepared.config;
    this.declared = prepared.declared;
    this.lastAcks = prepared.acks;
    this.cached = null;
  }

  grants(): readonly ServiceGrant[] {
    if (this.cached === null) {
      const combined = [...this.config.serviceGrants];
      for (const entries of this.declared.values()) combined.push(...entries);
      this.cached = Object.freeze(combined);
    }
    return this.cached;
  }

  declare(nodeId: NodeId, request: ServiceDeclare): ServiceDeclareAck {
    if (request.target !== nodeId)
      return {
        accepted: 0,
        refused: request.grants.map((grant) => ({
          service: grant.service,
          caller: grant.caller,
          detail: 'declared target does not match the authenticated socket',
        })),
      };
    const { accepted, ack } = this.evaluate(this.config, this.isOuter, nodeId, request);
    if (request.grants.length === 0) {
      this.rawDeclarations.delete(nodeId);
      this.lastAcks.delete(nodeId);
    } else {
      this.rawDeclarations.set(nodeId, request);
      this.lastAcks.set(nodeId, ack);
    }
    if (accepted.length === 0) this.declared.delete(nodeId);
    else this.declared.set(nodeId, accepted);
    this.cached = null;
    return ack;
  }

  private evaluate(
    config: Pick<BrokerConfig, 'serviceGrants' | 'serviceNamespaces'>,
    isOuter: (node: NodeId) => boolean,
    nodeId: NodeId,
    request: ServiceDeclare,
  ): { accepted: ServiceGrant[]; ack: ServiceDeclareAck } {
    const refuse = (grant: ServiceGrant, detail: string): ServiceDeclareRefusal => ({
      service: grant.service,
      caller: grant.caller,
      detail,
    });
    const namespaces = ownEntry(config.serviceNamespaces, nodeId) ?? [];
    const accepted: ServiceGrant[] = [];
    const refused: ServiceDeclareRefusal[] = [];
    for (const grant of request.grants) {
      if (grant.target !== nodeId)
        refused.push(refuse(grant, 'node grants only to itself'));
      // Its own agent serves a call of an outer node to itself, so the broker has nothing to route:
      // it keeps no grant of an outer caller, and there is no refusal to report either.
      else if (isOuter(grant.caller) && grant.caller === nodeId) continue;
      else if (isOuter(grant.caller))
        refused.push(
          refuse(grant, `${grant.caller} is an outer node: it is granted no calls`),
        );
      else if (
        !namespaces.some((namespace) => serviceInNamespace(namespace, grant.service))
      )
        refused.push(
          refuse(
            grant,
            namespaces.length === 0
              ? 'no service namespace granted'
              : 'outside the service namespaces granted to this node',
          ),
        );
      else accepted.push(grant);
    }
    return { accepted, ack: { accepted: accepted.length, refused } };
  }
}
