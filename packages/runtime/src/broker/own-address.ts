import { existsSync, readFileSync } from 'node:fs';
import type { BrokerConfig } from '../config/broker.ts';
import { paths } from '../config/paths.ts';
import { loadEffectiveBrokerConfig } from '../config/settings.ts';

type Listening = Pick<BrokerConfig, 'host' | 'port' | 'tls'>;

/** Where a broker of this machine answers this machine, and the certificate it shows there. */
export function ownAddress({ host, port, tls }: Listening): {
  url: string;
  certificate?: string;
} {
  // One bound to every interface is reached on its own machine through loopback.
  const local = host === '0.0.0.0' ? '127.0.0.1' : host === '::' ? '::1' : host;
  const authority = `${local.includes(':') ? `[${local}]` : local}:${port}`;
  return tls === undefined
    ? { url: `http://${authority}` }
    : {
        url: `https://${authority}`,
        certificate: readFileSync(tls.certificate, 'utf8'),
      };
}

/** The certificate the broker of this machine shows at this address, when it is the one that is meant. */
export function certificateHere(url: string): string | undefined {
  if (!existsSync(paths.brokerConfig)) return undefined;
  const own = ownAddress(loadEffectiveBrokerConfig());
  const { protocol, port } = new URL(url);
  const isOwn = protocol !== 'http:' && port === new URL(own.url).port;
  return isOwn ? own.certificate : undefined;
}
