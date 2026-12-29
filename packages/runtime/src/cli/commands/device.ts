/** `stitchwire device invite|list|revoke`: the phones and tablets paired with this machine. */

import { parseArgs } from 'node:util';
import { renderUnicodeCompact } from 'uqr';
import type { LocalDeviceUnavailableReason } from '../../../../contracts/src/door/devices.ts';
import { localClient } from '../door.ts';
import { fail, out } from '../io.ts';
import type { CliStepRecorder } from '../step-outcome.ts';

const USAGE = `usage: stitchwire device invite [--node <id>]... [--lane <id>] [--url <address>] [--json]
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
    values: { json: boolean; lane?: string; url?: string; node?: string[] };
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
      },
    });
  } catch (error) {
    fail(`${error instanceof Error ? error.message : String(error)}\n${USAGE}`);
  }
  const { json, lane, url, node } = parsed.values;
  const [action, device, ...extra] = parsed.positionals;
  if (
    extra.length > 0 ||
    (action !== 'invite' && action !== 'list' && action !== 'revoke') ||
    (device !== undefined) !== (action === 'revoke') ||
    (action !== 'invite' && (url !== undefined || node !== undefined))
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
    });
    if (invited.status === 'unavailable') {
      record?.({ state: 'failed', code: 'DEVICE_INVITATION_UNAVAILABLE' });
      await print(invited, `no invitation (${because(invited)})`);
      return 1;
    }
    // The step keeps no link: until it is used it lets a device in.
    record?.({ state: 'succeeded', output: { device: invited.device } });
    await print(
      invited,
      `${renderUnicodeCompact(invited.link)}\n\n${invited.device} may pair until ${invited.expiresAt}: scan this in its application.`,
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
        ...devices.map(
          (one) =>
            `${one.device}  ${one.connected ? 'connected' : 'away     '}  ${one.name}  (${one.nodes.join(', ')} through ${one.lane}, since ${one.pairedAt})`,
        ),
        ...unanswered.map((one) => `not read — ${because(one)}`),
      ].join('\n') || 'no device may call this machine',
    );
    return complete ? 0 : 1;
  }

  const revoked = await wire.devices.revoke({ device: device ?? '', ...ofLane });
  record?.(
    revoked.status === 'revoked'
      ? { state: 'succeeded' }
      : {
          state: revoked.status === 'unknown' ? 'refused' : 'failed',
          code: revoked.status === 'unknown' ? 'UNKNOWN_DEVICE' : 'DEVICE_NOT_REVOKED',
        },
  );
  await print(
    revoked,
    revoked.status === 'revoked'
      ? `${device} is out: its key opens nothing on ${revoked.lane}`
      : revoked.status === 'unknown'
        ? 'no such device may call this machine'
        : `not revoked — ${revoked.unanswered.map(because).join('; ')}`,
  );
  return revoked.status === 'revoked' ? 0 : 1;
}
