import { createSocket } from 'node:dgram';
import { isIPv4 } from 'node:net';
import type { DirectEndpoint } from '../../../contracts/src/protocol/direct.ts';
import { wireLogger } from '../logger.ts';
import {
  encodeDirectAdvertisement,
  encodeDirectQuery,
  readDirectPacket,
} from './mdns-codec.ts';
import { isInLocalSubnet, isLoopbackIp, type LocalInterface } from './network.ts';

const MDNS_GROUP = '224.0.0.251';
const MDNS_PORT = 5353;
/** RFC 6762 §11: multicast DNS packets leave with TTL 255. */
const MDNS_TTL = 255;
/** RFC 6762 §8.3: an announcement is sent twice, one second apart, because Wi-Fi loses multicast. */
const ANNOUNCE_REPEAT_MS = 1_000;
/** RFC 6762 §6: a shared record is answered after 20-120 ms, so that peers do not answer at once. */
const RESPONSE_DELAY_MIN_MS = 20;
const RESPONSE_DELAY_SPREAD_MS = 100;
/** RFC 6762 §6: one record is not multicast on one interface more than once a second. */
const RESPONSE_MIN_INTERVAL_MS = 1_000;
/** A failed dial asks the network again. Several peers failing together ask once. */
const QUERY_MIN_INTERVAL_MS = 5_000;

/** One multicast socket bound to one private interface. */
export interface DiscoverySocket {
  send(packet: Buffer): void;
  /** Closes the socket, after one last packet when there is one to say. */
  close(farewell?: Buffer): void;
}

export type OpenDiscoverySocket = (
  address: string,
  onPacket: (packet: Buffer, fromAddress: string, fromPort: number) => void,
) => Promise<DiscoverySocket>;

export interface DirectDiscoveryDeps {
  readonly certSha256: string;
  readonly allowLoopback: boolean;
  readonly readInterfaces: () => readonly LocalInterface[];
  /** A device on this network says that it holds this certificate and listens here. A hint, not proof. */
  readonly onPeer: (certSha256: string, endpoint: DirectEndpoint) => void;
  readonly openSocket?: OpenDiscoverySocket;
}

interface DiscoveryLink {
  readonly endpoint: DirectEndpoint;
  readonly socket: DiscoverySocket;
  answerTimer: ReturnType<typeof setTimeout> | undefined;
  repeatTimer: ReturnType<typeof setTimeout> | undefined;
  lastAnswerAtMs: number;
}

const openMulticastSocket: OpenDiscoverySocket = (address, onPacket) =>
  new Promise((resolve, reject) => {
    // The system's own mDNS service holds port 5353 as well, so the port is shared with it.
    const socket = createSocket({ type: 'udp4', reuseAddr: true, reusePort: true });
    let opened = false;
    socket.on('error', (error) => {
      if (opened) {
        // The interface went away under the socket; the next network refresh opens it again.
        wireLogger.debug('[wire:direct] discovery socket failed', { address, error });
        return;
      }
      socket.close();
      reject(error);
    });
    socket.on('message', (packet, from) => onPacket(packet, from.address, from.port));
    socket.bind(MDNS_PORT, () => {
      try {
        socket.addMembership(MDNS_GROUP, address);
        socket.setMulticastInterface(address);
        socket.setMulticastTTL(MDNS_TTL);
        socket.setMulticastLoopback(true);
        socket.unref();
      } catch (error) {
        socket.close();
        reject(error);
        return;
      }
      opened = true;
      resolve({
        send: (packet) =>
          socket.send(packet, MDNS_PORT, MDNS_GROUP, (error) => {
            if (error)
              wireLogger.debug('[wire:direct] discovery send failed', { address, error });
          }),
        close: (farewell) => {
          if (farewell === undefined) socket.close();
          else socket.send(farewell, MDNS_PORT, MDNS_GROUP, () => socket.close());
        },
      });
    });
  });

/**
 * Finds direct peers on the local network without a broker, as DNS-SD service `_stitchwire._tcp`.
 *
 * Silent in idle: it speaks when a listener appears, when the machine wakes, when a dial fails and
 * when somebody asks. The instance is named by the certificate digest and never by the node name, so
 * the network does not learn what machine this is. An answer is only a place to dial: the pinned
 * certificate decides who is there, exactly as for a hint from a broker.
 */
export class DirectDiscovery {
  private readonly links = new Map<string, DiscoveryLink>();
  private lastQueryAtMs = Number.NEGATIVE_INFINITY;
  private stopped = false;
  private update: Promise<void> = Promise.resolve();

  constructor(private readonly deps: DirectDiscoveryDeps) {}

  /** Follows the listeners: one socket for each private IPv4 address that a direct listener holds. */
  listenOn(endpoints: readonly DirectEndpoint[]): Promise<void> {
    this.update = this.update.then(() => this.reconcile(endpoints));
    return this.update;
  }

  /** Asks the network who is there. Calls closer than `QUERY_MIN_INTERVAL_MS` are one question. */
  query(): void {
    const now = performance.now();
    if (this.stopped || now - this.lastQueryAtMs < QUERY_MIN_INTERVAL_MS) return;
    if (this.links.size === 0) return;
    this.lastQueryAtMs = now;
    const packet = encodeDirectQuery();
    for (const link of this.links.values()) link.socket.send(packet);
  }

  async stop(): Promise<void> {
    if (this.stopped) return;
    this.stopped = true;
    await this.update;
    for (const link of this.links.values()) this.closeLink(link);
    this.links.clear();
  }

  private async reconcile(endpoints: readonly DirectEndpoint[]): Promise<void> {
    if (this.stopped) return;
    const wanted = new Map(
      endpoints
        .filter((ep) => this.canCarry(ep.host))
        .map((ep) => [ep.host, ep] as const),
    );
    for (const [address, link] of [...this.links]) {
      if (wanted.get(address)?.port === link.endpoint.port) continue;
      this.closeLink(link);
      this.links.delete(address);
    }
    for (const [address, endpoint] of wanted) {
      if (this.links.has(address)) continue;
      try {
        const socket = await (this.deps.openSocket ?? openMulticastSocket)(
          address,
          (packet, from, port) => this.receive(address, packet, from, port),
        );
        if (this.stopped) {
          socket.close();
          return;
        }
        const link: DiscoveryLink = {
          endpoint,
          socket,
          answerTimer: undefined,
          repeatTimer: undefined,
          lastAnswerAtMs: Number.NEGATIVE_INFINITY,
        };
        this.links.set(address, link);
        this.announce(link);
        socket.send(encodeDirectQuery());
        this.lastQueryAtMs = performance.now();
      } catch (error) {
        // Discovery is an extra road: hints from brokers and the cache go on without it.
        wireLogger.warn('[wire:direct] discovery is not available on this address', {
          address,
          error,
        });
      }
    }
  }

  /** Loopback has nobody else on it, and Linux gives it no multicast: only a test's own socket uses it. */
  private canCarry(host: string): boolean {
    return isIPv4(host) && (this.deps.openSocket !== undefined || !isLoopbackIp(host));
  }

  private announce(link: DiscoveryLink): void {
    this.advertise(link);
    link.repeatTimer = setTimeout(() => {
      link.repeatTimer = undefined;
      this.advertise(link);
    }, ANNOUNCE_REPEAT_MS);
    link.repeatTimer.unref();
  }

  private advertise(link: DiscoveryLink): void {
    link.lastAnswerAtMs = performance.now();
    link.socket.send(this.packetFor(link, false));
  }

  private packetFor(link: DiscoveryLink, goodbye: boolean): Buffer {
    return encodeDirectAdvertisement(
      {
        certSha256: this.deps.certSha256,
        port: link.endpoint.port,
        address: link.endpoint.host,
      },
      goodbye,
    );
  }

  private receive(
    address: string,
    packet: Buffer,
    fromAddress: string,
    fromPort: number,
  ): void {
    const link = this.links.get(address);
    if (this.stopped || link === undefined || fromPort !== MDNS_PORT) return;
    // Every socket of a host hears the group on all its interfaces: only the one whose network the
    // packet came from takes it.
    const own = this.deps.readInterfaces().filter((iface) => iface.address === address);
    if (!isInLocalSubnet(fromAddress, own, this.deps.allowLoopback)) return;
    const read = readDirectPacket(packet);
    if (read === null) return;
    if (read.asksForPeers) this.answerSoon(link);
    for (const instance of read.instances) {
      if (instance.certSha256 === this.deps.certSha256) continue;
      // The sender's own address is dialed, not the one it writes: a device can point at itself only.
      this.deps.onPeer(instance.certSha256, { host: fromAddress, port: instance.port });
    }
  }

  private answerSoon(link: DiscoveryLink): void {
    // The second half of an announcement is on its way and answers everybody, our own question too.
    if (link.answerTimer !== undefined || link.repeatTimer !== undefined) return;
    const spread = RESPONSE_DELAY_MIN_MS + Math.random() * RESPONSE_DELAY_SPREAD_MS;
    const allowedIn = link.lastAnswerAtMs + RESPONSE_MIN_INTERVAL_MS - performance.now();
    link.answerTimer = setTimeout(
      () => {
        link.answerTimer = undefined;
        this.advertise(link);
      },
      Math.max(spread, allowedIn),
    );
    link.answerTimer.unref();
  }

  private closeLink(link: DiscoveryLink): void {
    clearTimeout(link.answerTimer);
    clearTimeout(link.repeatTimer);
    link.socket.close(this.packetFor(link, true));
  }
}
