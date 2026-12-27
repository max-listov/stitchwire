import type { BrokerHealthFetch } from '../../../local-client/src/broker-health.ts';

/**
 * How a connection trusts exactly one certificate: the broker's own, named in the configuration of the
 * node. It replaces the public authorities, so a certificate they issued for the same address is refused
 * too. The name in it is not compared with the address: the broker has none, its address may change,
 * and the certificate alone already says who it is.
 */
const pinned = (certificate: string) => ({
  ca: certificate,
  checkServerIdentity: () => undefined,
});

/** Options of the WebSocket of a lane; none for a broker with a public name. */
export const laneTls = (certificate: string | undefined) =>
  certificate === undefined ? {} : pinned(certificate);

/** `fetch` to one broker, whether it has a public name or a certificate of its own. */
export function brokerFetch(certificate: string | undefined): BrokerHealthFetch {
  if (certificate === undefined) return (input, init) => fetch(input, init);
  return (input, init) => fetch(input, { ...init, tls: pinned(certificate) });
}
