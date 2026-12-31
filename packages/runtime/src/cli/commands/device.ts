/** `stitchwire device invite|list|revoke`: the phones and tablets paired with this machine. */

import { parseArgs } from 'node:util';
import { renderUnicodeCompact } from 'uqr';
import type { LocalDeviceUnavailableReason } from '../../../../contracts/src/door/devices.ts';
import { localClient } from '../door.ts';
import { fail, out } from '../io.ts';
import type { CliStepRecorder } from '../step-outcome.ts';

const USAGE = `usage: stitchwire device invite [--node <id>]... [--allow <permission>]... [--allow-all] [--lane <id>] [--url <address>] [--for-device <id>] [--paired-at <iso>] [--json]
       stitchwire device list [--lane <id>] [--json]
       stitchwire device revoke <device> [--lane <id>] [--json]`;

const because = (one: {
  lane?: string | null;
  reason: LocalDeviceUnavailableReason;
  detail: string | null;
}): string =>
  `${one.lane ?? 'no broker'}: ${one.detail === null ? one.reason : `${one.reason}, ${one.detail}`}`;

export async function runDevice(
  argv: string[],
  record?: CliStepRecorder,
): Promise<number> {
  let parsed: {
    values: {
      json: boolean;
      lane?: string;
      url?: string;
      node?: string[];
      allow?: string[];
      'allow-all': boolean;
      'for-device'?: string;
      'paired-at'?: string;
    };
    positionals: string[];
  };
  try {
    parsed = parseArgs({
      args: argv,
      allowPositionals: true,
      options: {
        json: { type: 'boolean', default: false },
        lane: { type: 'string' },
        url: { type: 'string' },
        node: { type: 'string', multiple: true },
        allow: { type: 'string', multiple: true },
        'allow-all': { type: 'boolean', default: false },
        'for-device': { type: 'string' },
        'paired-at': { type: 'string' },
      },
    });
  } catch (error) {
    fail(`${error instanceof Error ? error.message : String(error)}\n${USAGE}`);
  }
  const { json, lane, url, node, allow } = parsed.values;
  const allowAll = parsed.values['allow-all'];
  const forDevice = parsed.values['for-device'];
  const pairedAt = parsed.values['paired-at'];
  const [action, device, ...extra] = parsed.positionals;
  if (
    extra.length > 0 ||
    (action !== 'invite' && action !== 'list' && action !== 'revoke') ||
    (device !== undefined) !== (action === 'revoke') ||
    (allow !== undefined && allowAll) ||
    (action !== 'invite' &&
      (url !== undefined ||
        node !== undefined ||
        allow !== undefined ||
        allowAll ||
        forDevice !== undefined ||
        pairedAt !== undefined))
  )
    fail(USAGE);
  const print = (value: object, text: string) =>
    out(json ? `${JSON.stringify(value)}\n` : `${text}\n`);
  const ofLane = lane === undefined ? {} : { lane };
  using wire = localClient();

  if (action === 'invite') {
    const invited = await wire.devices.invite({
      ...ofLane,
      ...(url === undefined ? {} : { url }),
      ...(node === undefined ? {} : { nodes: node }),
      ...(allow !== undefined
        ? { permissions: allow }
        : allowAll
          ? { permissions: null }
          : {}),
      ...(forDevice === undefined ? {} : { forDevice }),
      ...(pairedAt === undefined ? {} : { pairedAt }),
    });
    if (invited.status === 'unavailable') {
      record?.({ state: 'failed', code: 'DEVICE_INVITATION_UNAVAILABLE' });
      await print(
        invited,
        `no invitation (${invited.unanswered.map(because).join('; ')})`,
      );
      return 1;
    }
    // The step keeps no link: until it is used it lets a device in.
    record?.({
      state: 'succeeded',
      output: { invitation: invited.invitation, lanes: invited.lanes },
    });
    const skipped =
      invited.unanswered.length === 0
        ? ''
        : `\nnot included — ${invited.unanswered.map(because).join('; ')}`;
    await print(
      invited,
      `${renderUnicodeCompact(invited.link)}\n\n${invited.invitation} on ${invited.lanes.join(', ')} may pair until ${invited.expiresAt}: scan this in its application.${skipped}`,
    );
    return 0;
  }

  if (action === 'list') {
    const { devices, unanswered } = await wire.devices.list(ofLane);
    const complete = unanswered.length === 0;
    record?.(
      complete
        ? { state: 'succeeded', output: { devices: devices.length } }
        : { state: 'failed', code: 'DEVICE_LIST_INCOMPLETE' },
    );
    await print(
      { devices, unanswered },
      [
        ...devices.map((one) => {
          const onBrokers = one.brokers
            .filter((b) => b.paired)
            .map((b) => `${b.lane}${b.connected ? '*' : ''}`)
            .join(', ');
          const permsText =
            one.permissions == null ? 'full' : `allow ${one.permissions.join(',')}`;
          const seenText =
            one.lastSeenAt == null ? 'never seen' : `last seen ${one.lastSeenAt}`;
          return `${one.device}  ${one.connected ? 'connected' : 'away     '}  ${one.name}  (${one.nodes.join(', ')} through ${onBrokers}, ${permsText}, since ${one.pairedAt}, ${seenText})`;
        }),
        ...unanswered.map((one) => `not read — ${because(one)}`),
      ].join('\n') || 'no device may call this machine',
    );
    return complete ? 0 : 1;
  }

  const revoked = await wire.devices.revoke({ device: device ?? '', ...ofLane });
  const complete = revoked.status === 'revoked' && revoked.pending.length === 0;
  record?.(
    revoked.status === 'revoked'
      ? {
          state: 'succeeded',
          output: { revoked: revoked.revoked, pending: revoked.pending.length },
        }
      : {
          state: revoked.status === 'unknown' ? 'refused' : 'failed',
          code: revoked.status === 'unknown' ? 'UNKNOWN_DEVICE' : 'DEVICE_NOT_REVOKED',
        },
  );
  const text =
    revoked.status === 'revoked'
      ? revoked.pending.length === 0
        ? `${device} is out: its key opens nothing on ${revoked.revoked.join(', ')}`
        : `${device} is blocked here${revoked.revoked.length > 0 ? ` and revoked on ${revoked.revoked.join(', ')}` : ''}; pending reconnect on ${revoked.pending.map(because).join('; ')}`
      : revoked.status === 'unknown'
        ? 'no such device may call this machine'
        : `not revoked — ${revoked.unanswered.map(because).join('; ')}`;
  await print(revoked, text);
  return complete ? 0 : revoked.status === 'revoked' ? 0 : 1;
}
