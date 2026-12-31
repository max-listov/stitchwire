import { isIP } from 'node:net';
import { networkInterfaces } from 'node:os';

export interface LocalInterface {
  readonly address: string;
  readonly family: 'IPv4' | 'IPv6';
  readonly netmask: string;
  readonly internal: boolean;
}

function parseIpv4(ip: string): number | null {
  const parts = ip.split('.');
  if (parts.length !== 4) return null;
  let value = 0;
  for (const part of parts) {
    if (!/^\d{1,3}$/.test(part)) return null;
    const octet = Number(part);
    if (octet < 0 || octet > 255) return null;
    value = ((value << 8) | octet) >>> 0;
  }
  return value;
}

function parseIpv6(raw: string): bigint | null {
  const ip = raw.includes('%') ? raw.slice(0, raw.indexOf('%')) : raw;
  if (isIP(ip) !== 6) return null;
  const halves = ip.toLowerCase().split('::');
  if (halves.length > 2) return null;
  const expandHalf = (half: string): number[] | null => {
    if (half === '') return [];
    const tokens = half.split(':');
    const out: number[] = [];
    for (let i = 0; i < tokens.length; i += 1) {
      const token = tokens[i] ?? '';
      if (token.includes('.')) {
        if (i !== tokens.length - 1) return null;
        const v4 = parseIpv4(token);
        if (v4 === null) return null;
        out.push((v4 >>> 16) & 0xffff, v4 & 0xffff);
      } else {
        if (!/^[0-9a-f]{1,4}$/.test(token)) return null;
        out.push(Number.parseInt(token, 16));
      }
    }
    return out;
  };
  const left = expandHalf(halves[0] ?? '');
  const right = halves.length === 2 ? expandHalf(halves[1] ?? '') : [];
  if (left === null || right === null) return null;
  const missing = 8 - left.length - right.length;
  if (halves.length === 1 && missing !== 0) return null;
  if (halves.length === 2 && missing < 1) return null;
  const groups = [...left, ...Array<number>(missing).fill(0), ...right];
  if (groups.length !== 8) return null;
  let value = 0n;
  for (const group of groups) value = (value << 16n) | BigInt(group);
  return value;
}

export function isLoopbackIp(host: string): boolean {
  const clean = host.includes('%') ? host.slice(0, host.indexOf('%')) : host;
  const kind = isIP(clean);
  if (kind === 4) {
    const v4 = parseIpv4(clean);
    return v4 !== null && v4 >>> 24 === 127;
  }
  if (kind === 6) {
    const v6 = parseIpv6(clean);
    return v6 === 1n;
  }
  return false;
}

/** True for RFC 1918 private IPv4 and RFC 4193 IPv6 ULA (`fc00::/7`). Excludes public and link-local. */
function isPrivateLanIp(host: string): boolean {
  const clean = host.includes('%') ? host.slice(0, host.indexOf('%')) : host;
  const kind = isIP(clean);
  if (kind === 4) {
    const v4 = parseIpv4(clean);
    if (v4 === null) return false;
    const first = v4 >>> 24;
    const second = (v4 >>> 16) & 0xff;
    // 10.0.0.0/8, 172.16.0.0/12, 192.168.0.0/16
    return (
      first === 10 ||
      (first === 172 && second >= 16 && second <= 31) ||
      (first === 192 && second === 168)
    );
  }
  if (kind === 6) {
    const v6 = parseIpv6(clean);
    if (v6 === null) return false;
    const topByte = Number((v6 >> 120n) & 0xffn);
    // fc00::/7 (ULA)
    return (topByte & 0xfe) === 0xfc;
  }
  return false;
}

export function isAllowedDirectIp(host: string, allowLoopback: boolean): boolean {
  return isPrivateLanIp(host) || (allowLoopback && isLoopbackIp(host));
}

/** Enumerates local network interfaces eligible for direct LAN binding and subnet matching. */
export function localLanInterfaces(allowLoopback: boolean): LocalInterface[] {
  const interfaces = networkInterfaces();
  const result: LocalInterface[] = [];
  for (const entries of Object.values(interfaces)) {
    if (entries === undefined) continue;
    for (const entry of entries) {
      if (entry.family !== 'IPv4' && entry.family !== 'IPv6') continue;
      if (!isAllowedDirectIp(entry.address, allowLoopback)) continue;
      result.push({
        address: entry.address,
        family: entry.family,
        netmask: entry.netmask,
        internal: entry.internal,
      });
    }
  }
  return result.sort((left, right) => left.address.localeCompare(right.address));
}

/**
 * Resolves bind addresses for `direct.bind`: `'lan'` selects all non-internal private LAN
 * interfaces (plus `127.0.0.1` only when `allowLoopback` is true and no LAN IP was picked or
 * explicitly requested); an explicit array validates every address against the private/loopback
 * policy so a public interface can never be bound accidentally.
 */
export function resolveDirectBindHosts(
  bind: 'lan' | readonly string[],
  allowLoopback: boolean,
  interfaces: readonly LocalInterface[] = localLanInterfaces(allowLoopback),
): string[] {
  if (bind === 'lan') {
    const lan = interfaces
      .filter((entry) => !entry.internal && isPrivateLanIp(entry.address))
      .map((entry) => entry.address);
    if (lan.length > 0) return [...new Set(lan)].sort();
    return allowLoopback ? ['127.0.0.1'] : [];
  }
  const hosts: string[] = [];
  for (const host of bind) {
    if (!isAllowedDirectIp(host, allowLoopback)) {
      throw new Error(
        `direct.bind refuses non-private address '${host}' (allowLoopback=${allowLoopback})`,
      );
    }
    hosts.push(host);
  }
  return [...new Set(hosts)];
}

/**
 * Returns true ONLY when `host` belongs to the exact IPv4 or IPv6 subnet of one of our local
 * eligible interfaces. Prevents dialing a foreign host that happens to share a common RFC 1918
 * address (such as `192.168.1.5`) when this machine moved to another Wi-Fi network.
 */
export function isInLocalSubnet(
  host: string,
  interfaces: readonly LocalInterface[],
  allowLoopback: boolean,
): boolean {
  if (!isAllowedDirectIp(host, allowLoopback)) return false;
  if (allowLoopback && isLoopbackIp(host)) return true;
  const kind = isIP(host);
  if (kind === 4) {
    const target = parseIpv4(host);
    if (target === null) return false;
    for (const iface of interfaces) {
      if (iface.family !== 'IPv4') continue;
      const local = parseIpv4(iface.address);
      const mask = parseIpv4(iface.netmask);
      if (local === null || mask === null) continue;
      if ((target & mask) >>> 0 === (local & mask) >>> 0) return true;
    }
    return false;
  }
  if (kind === 6) {
    const target = parseIpv6(host);
    if (target === null) return false;
    for (const iface of interfaces) {
      if (iface.family !== 'IPv6') continue;
      const local = parseIpv6(iface.address);
      const mask = parseIpv6(iface.netmask);
      if (local === null || mask === null) continue;
      if ((target & mask) === (local & mask)) return true;
    }
    return false;
  }
  return false;
}
