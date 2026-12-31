import { LOCAL_API_VERSION } from '../../../../contracts/src/door/common.ts';
import {
  behindBy,
  comparableVersions,
  compareVersions,
  type ReleaseStanding,
} from '../../../../contracts/src/protocol/release.ts';
import { declarationChecks, serviceDeclarationChecks } from '../declaration-checks.ts';
import { localClient } from '../door.ts';
import { out } from '../io.ts';
import { renderNodes } from '../render.ts';
import type { CliStepRecorder } from '../step-outcome.ts';
import { subscriptionChecks } from '../subscription-checks.ts';

/**
 * Formats an agent's release standing line for `stitchwire status`.
 *
 * Explicitly distinguishes unconfirmed, level, behind, unrankable and ahead builds so a canary
 * build running ahead of an older compatible broker never reads as "level with the fleet".
 */
export function formatReleaseStanding(r: ReleaseStanding): string {
  if (r.latest === null) {
    return r.checkedAt === null
      ? 'nothing has tried to confirm the fleet release yet'
      : `NOT CONFIRMED — the last check failed at ${r.checkedAt}`;
  }
  if (r.current === r.latest) return 'level with the fleet';
  const behind = behindBy(r.current ?? '', r.latest);
  if (behind !== null) return `${behind.toUpperCase()} BEHIND ${r.latest}`;
  if (!comparableVersions(r.current, r.latest)) return `not comparable with ${r.latest}`;
  return compareVersions(r.current ?? '', r.latest) > 0
    ? `AHEAD of observed fleet ${r.latest}`
    : 'level with the fleet';
}

/** `stitchwire nodes` and `stitchwire status`: what the local agent reports about itself and the fleet. */
export async function runStatus(
  cmd: 'nodes' | 'status',
  json: boolean,
  record?: CliStepRecorder,
): Promise<number> {
  using wire = localClient();
  const status = await wire.status();
  record?.(
    status.connected
      ? { state: 'succeeded', output: status }
      : { state: 'failed', code: 'DISCONNECTED', output: status },
  );
  if (json) {
    await out(`${JSON.stringify(status)}\n`);
    return status.connected ? 0 : 1;
  }
  if (cmd === 'nodes') {
    renderNodes(status.nodes);
    return status.connected ? 0 : 1;
  }
  console.log(`node        ${status.nodeId}`);
  console.log(`brokers     ${status.lanes.length}`);
  for (const lane of status.lanes) {
    console.log(
      `  ${lane.id.padEnd(12)} ${lane.connected ? 'connected' : 'DOWN'}  ${lane.url}  ${lane.nodesVisible} node(s)`,
    );
    if (lane.lastFailure !== null)
      console.log(
        `  ${' '.repeat(12)} ${lane.lastFailure.reason}${
          lane.lastFailure.refused ? ' (refused, retrying)' : ''
        } since ${lane.lastFailure.at}`,
      );
  }
  console.log(`link        ${status.connected ? 'available' : 'DOWN'}`);
  console.log(`role        ${status.serves ? 'serving inbound calls' : 'caller only'}`);
  const allowLine =
    status.allow
      .map((a) => (a.present ? a.name : `${a.name} (NO ENDPOINT)`))
      .join(', ') || '(nothing — this node executes nothing)';
  console.log(`allowed     ${allowLine}`);
  const streamLine =
    status.streams
      .map((profile) => (profile.present ? profile.name : `${profile.name} (NO BINARY)`))
      .join(', ') || '(nothing — this node produces no streams)';
  console.log(`streams     ${streamLine}`);
  console.log(`publishes   ${status.events.publish.join(', ') || '(none)'}`);
  console.log(`subscribes  ${status.events.subscribe.join(', ') || '(none)'}`);
  for (const check of subscriptionChecks(status))
    console.log(`${check.code} ${check.detail}`);
  for (const check of declarationChecks(status))
    console.log(`${check.code} ${check.detail}`);
  for (const check of serviceDeclarationChecks(status))
    console.log(`${check.code} ${check.detail}`);
  console.log(`event pubs  ${status.events.pendingPublishes} pending`);
  if (status.devices?.damage != null)
    console.log(`devices     DAMAGED — ${status.devices.damage} (all devices refused)`);
  else if (status.devices && status.devices.pendingRevocations > 0)
    console.log(`devices     ${status.devices.pendingRevocations} pending revocation(s)`);
  // Two numbers, deliberately separate: the agent's release and the door's own version. A node on
  // a compatible wire protocol version stays connected during a rolling upgrade, while its release
  // standing below reports whether it is level, behind, or ahead of the observed broker release.
  console.log(`version     agent ${status.version}, door v${LOCAL_API_VERSION}`);
  console.log(
    `release     ${status.release.current ?? 'unknown'} — ${formatReleaseStanding(status.release)}`,
  );
  return status.connected ? 0 : 1;
}
