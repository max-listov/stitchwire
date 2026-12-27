import { z } from 'zod';

const PEM_CERTIFICATE =
  /^-----BEGIN CERTIFICATE-----\n(?:[A-Za-z0-9+/=]{1,64}\n)+-----END CERTIFICATE-----\n?$/;

/**
 * The one certificate a broker without a public name shows, in PEM. It is public: whoever holds it can
 * recognise that broker and nothing more. Exactly one, because a second would be a second broker
 * trusted under the same name.
 */
export const BrokerCertificateSchema = z
  .string()
  .max(8 * 1024)
  .regex(PEM_CERTIFICATE, 'one certificate in PEM');

/** A certificate can only be shown on an encrypted lane; on another one it would promise a check nobody makes. */
export function certificateRefusal(endpoint: {
  url: string;
  certificate?: string | undefined;
}): string | null {
  if (endpoint.certificate === undefined || /^(https|wss):/i.test(endpoint.url))
    return null;
  return 'a certificate needs an https: or wss: address';
}
