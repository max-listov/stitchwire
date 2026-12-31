import {
  policyRefusal,
  type Refused,
  transportFailure,
  unclassifiedFailure,
} from '../../../../contracts/src/protocol/failure.ts';
import type { NodeId } from '../../../../contracts/src/protocol/identity.ts';
import { WIRE_PROTOCOL_CALLER_PROCESS_VERSION } from '../../../../contracts/src/protocol/protocol-version.ts';
import type { SshAdmission, SshOpen } from '../../../../contracts/src/protocol/ssh.ts';
import type { Audit } from '../audit.ts';
import type { Registry } from '../registry.ts';
import type { SshRouter } from '../ssh.ts';

export interface SshPlaneDeps {
  readonly audit: Audit;
  readonly registry: Registry;
  readonly ssh: SshRouter;
  readonly deviceNodes: (device: NodeId) => readonly NodeId[] | undefined;
}

export function handleSshOpen(
  deps: SshPlaneDeps,
  nodeId: NodeId,
  socketId: string,
  request: SshOpen,
  acknowledge: (admission: SshAdmission) => void,
): void {
  const refuse = (refused: Refused): void => {
    deps.audit.write({
      kind: 'ssh-open',
      sessionId: request.sessionId,
      from: nodeId,
      to: request.to,
      callerProcess: request.callerProcess ?? null,
      accepted: false,
      refusal: refused.refusal,
      transportCause: refused.transportCause,
      detail: refused.detail,
    });
    acknowledge({
      accepted: false,
      ...refused,
      limits: null,
      targetInitialWindowBytes: null,
    });
  };

  if (request.from !== nodeId) {
    refuse(
      unclassifiedFailure(
        'rejected',
        `ssh envelope claims '${request.from}' on a '${nodeId}' connection`,
      ),
    );
    return;
  }

  // Paired devices never hold SSH authority.
  if (deps.deviceNodes(nodeId) !== undefined) {
    refuse(policyRefusal(`paired device ${nodeId} may not open ssh sessions`));
    return;
  }

  const outer = deps.registry.outerRefusal(nodeId, 'open an ssh session');
  if (outer !== null) {
    refuse(policyRefusal(outer));
    return;
  }

  if (!deps.registry.mayOpenSsh(nodeId, request.to)) {
    refuse(policyRefusal(`ssh policy does not allow ${nodeId} -> ${request.to}`));
    return;
  }

  const callerProtocol = deps.registry.protocolVersionOf(socketId) ?? 1;
  if (callerProtocol < WIRE_PROTOCOL_CALLER_PROCESS_VERSION) {
    refuse(
      unclassifiedFailure(
        'rejected',
        `unsupported: caller ${nodeId} speaks protocol ${callerProtocol}; ssh requires protocol 2`,
      ),
    );
    return;
  }

  const target = deps.registry.serverFor(request.to);
  if (target === undefined) {
    refuse(
      transportFailure(
        'target-offline',
        `${request.to} holds no serving connection right now`,
      ),
    );
    return;
  }

  const targetProtocol = deps.registry.protocolVersionOf(target.socketId) ?? 1;
  if (targetProtocol < WIRE_PROTOCOL_CALLER_PROCESS_VERSION) {
    refuse(
      unclassifiedFailure(
        'rejected',
        `unsupported: target ${request.to} speaks protocol ${targetProtocol}; ssh requires protocol 2`,
      ),
    );
    return;
  }

  deps.ssh.open(
    request,
    socketId,
    target.socketId,
    acknowledge,
    () =>
      deps.registry.mayOpenSsh(nodeId, request.to) &&
      deps.registry.outerRefusal(nodeId, 'open an ssh session') === null,
  );
}
