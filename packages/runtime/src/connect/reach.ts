import { existsSync } from 'node:fs';
import type { ConnectStepRequest } from '../../../contracts/src/connect/step.ts';
import { readBrokerLiveness } from '../../../local-client/src/broker-health.ts';
import { loadNodeConfig } from '../config/io.ts';
import { brokerFetch } from '../transport/pinned.ts';
import type { ConnectPlace } from './place.ts';
import { ConnectRefusal } from './refusal.ts';

type Broker = Extract<ConnectStepRequest, { step: 'join' }>['broker'];

/** A broker in the same house or across a continent answers in well under this; a closed port never does. */
const PROBE_MS = 4_000;

const urlOf = (address: string, port: number): string =>
  `https://${address.includes(':') ? `[${address}]` : address}:${port}`;

/**
 * The address this machine reaches the broker at. A machine has several and nobody knows which of them
 * the other one sees, so all are asked at once and the first in order that shows the right certificate
 * is taken. One that is in use already is asked first, so a repeated step changes nothing that works.
 */
export async function reachableUrl(place: ConnectPlace, broker: Broker): Promise<string> {
  const { nodeConfig } = place.files;
  const used = existsSync(nodeConfig)
    ? loadNodeConfig(nodeConfig).brokers[0]?.url
    : undefined;
  const urls = [
    ...new Set([
      ...(used === undefined ? [] : [used]),
      ...broker.addresses.map((address) => urlOf(address, broker.port)),
    ]),
  ];
  const answered = await Promise.all(
    urls.map((url) =>
      readBrokerLiveness(url, {
        timeoutMs: PROBE_MS,
        fetch: brokerFetch(broker.certificate),
      }).then(
        ({ ok }) => ok,
        () => false,
      ),
    ),
  );
  const found = urls.find((_, index) => answered[index]);
  // macOS gives the local network to the service and not to a command, so there only the service can say
  // whether the broker is out of reach.
  const chosen = found ?? (place.platform === 'darwin' ? urls[0] : undefined);
  if (chosen === undefined)
    throw new ConnectRefusal(
      'broker-unreachable',
      `The broker on ${broker.id} does not answer at ${broker.addresses.join(', ') || 'any address'}, port ${broker.port}. Check that a firewall lets the port through.`,
    );
  return chosen;
}
