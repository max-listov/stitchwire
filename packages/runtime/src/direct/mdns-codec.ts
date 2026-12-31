/**
 * The part of DNS wire format (RFC 1035, RFC 6762, RFC 6763) that direct-lane discovery speaks: one
 * query for the service type, and one response that carries PTR, SRV, TXT and A of a single instance.
 * Everything read here comes from any device on the network, so every length and pointer is bounded.
 */
const DIRECT_SERVICE_TYPE = '_stitchwire._tcp.local';

const TYPE_A = 1;
const TYPE_PTR = 12;
const TYPE_TXT = 16;
const TYPE_SRV = 33;
const TYPE_ANY = 255;
const CLASS_IN = 1;
/** Top bit of the class: "unicast answer wanted" in a question, "cache flush" in an answer. */
const CLASS_FLAG = 0x8000;
const FLAGS_RESPONSE = 0x8400;
/** RFC 6762 §10: 120 s for records that name a host or an address. */
const RECORD_TTL_SECONDS = 120;
/** A packet of ours has four records; one with more than this is not worth reading. */
const MAX_RECORDS = 64;
const MAX_NAME_BYTES = 255;
/** The first 128 bits of the certificate digest: a DNS label holds 63 bytes, the full digest is in TXT. */
const INSTANCE_LABEL_CHARS = 32;

export interface DirectAdvertisement {
  readonly certSha256: string;
  readonly port: number;
  readonly address: string;
}

export interface DiscoveredInstance {
  readonly certSha256: string;
  readonly port: number;
}

export interface DirectDiscoveryPacket {
  readonly asksForPeers: boolean;
  readonly instances: readonly DiscoveredInstance[];
}

function encodeName(name: string): Buffer {
  const parts: Buffer[] = [];
  for (const label of name.split('.')) {
    const bytes = Buffer.from(label, 'utf8');
    parts.push(Buffer.from([bytes.length]), bytes);
  }
  parts.push(Buffer.from([0]));
  return Buffer.concat(parts);
}

function header(flags: number, questions: number, answers: number): Buffer {
  const out = Buffer.alloc(12);
  out.writeUInt16BE(flags, 2);
  out.writeUInt16BE(questions, 4);
  out.writeUInt16BE(answers, 6);
  return out;
}

function record(
  name: string,
  type: number,
  recordClass: number,
  ttl: number,
  data: Buffer,
): Buffer {
  const fixed = Buffer.alloc(10);
  fixed.writeUInt16BE(type, 0);
  fixed.writeUInt16BE(recordClass, 2);
  fixed.writeUInt32BE(ttl, 4);
  fixed.writeUInt16BE(data.length, 8);
  return Buffer.concat([encodeName(name), fixed, data]);
}

export function encodeDirectQuery(): Buffer {
  const tail = Buffer.alloc(4);
  tail.writeUInt16BE(TYPE_PTR, 0);
  tail.writeUInt16BE(CLASS_IN, 2);
  return Buffer.concat([header(0, 1, 0), encodeName(DIRECT_SERVICE_TYPE), tail]);
}

/** `goodbye` sends the same records with TTL 0: the instance is leaving this network. */
export function encodeDirectAdvertisement(
  advertisement: DirectAdvertisement,
  goodbye = false,
): Buffer {
  const label = advertisement.certSha256.slice(0, INSTANCE_LABEL_CHARS);
  const instance = `${label}.${DIRECT_SERVICE_TYPE}`;
  const host = `${label}.local`;
  const ttl = goodbye ? 0 : RECORD_TTL_SECONDS;
  const service = Buffer.alloc(6);
  service.writeUInt16BE(advertisement.port, 4);
  const text = Buffer.concat(
    ['v=1', `fp=${advertisement.certSha256}`].map((entry) =>
      Buffer.concat([Buffer.from([entry.length]), Buffer.from(entry)]),
    ),
  );
  const own = CLASS_IN | CLASS_FLAG;
  return Buffer.concat([
    header(FLAGS_RESPONSE, 0, 4),
    record(DIRECT_SERVICE_TYPE, TYPE_PTR, CLASS_IN, ttl, encodeName(instance)),
    record(instance, TYPE_SRV, own, ttl, Buffer.concat([service, encodeName(host)])),
    record(instance, TYPE_TXT, own, ttl, text),
    record(
      host,
      TYPE_A,
      own,
      ttl,
      Buffer.from(advertisement.address.split('.').map(Number)),
    ),
  ]);
}

/** Reads a possibly compressed name. Pointers may only go backwards, so a loop cannot form. */
function readName(packet: Buffer, start: number): { name: string; next: number } | null {
  const labels: string[] = [];
  let at = start;
  let next = -1;
  let limit = start;
  let total = 0;
  for (;;) {
    const length = packet[at];
    if (length === undefined) return null;
    if ((length & 0xc0) === 0xc0) {
      const low = packet[at + 1];
      if (low === undefined) return null;
      const target = ((length & 0x3f) << 8) | low;
      if (target >= limit) return null;
      if (next === -1) next = at + 2;
      limit = target;
      at = target;
      continue;
    }
    if ((length & 0xc0) !== 0) return null;
    if (length === 0) {
      return { name: labels.join('.').toLowerCase(), next: next === -1 ? at + 1 : next };
    }
    total += length + 1;
    if (total > MAX_NAME_BYTES || at + 1 + length > packet.length) return null;
    labels.push(packet.toString('utf8', at + 1, at + 1 + length));
    at += 1 + length;
  }
}

function readFingerprint(data: Buffer): string | null {
  let at = 0;
  while (at < data.length) {
    const length = data[at] ?? 0;
    const entry = data.toString('latin1', at + 1, at + 1 + length);
    const match = /^fp=([0-9a-f]{64})$/.exec(entry);
    if (match?.[1] !== undefined) return match[1];
    at += 1 + length;
  }
  return null;
}

/** What a packet says about StitchWire peers, or `null` when it is malformed or about something else. */
export function readDirectPacket(packet: Buffer): DirectDiscoveryPacket | null {
  if (packet.length < 12) return null;
  const isResponse = (packet.readUInt16BE(2) & 0x8000) !== 0;
  const questions = packet.readUInt16BE(4);
  const records =
    packet.readUInt16BE(6) + packet.readUInt16BE(8) + packet.readUInt16BE(10);
  if (questions + records > MAX_RECORDS) return null;
  let at = 12;
  let asksForPeers = false;
  for (let i = 0; i < questions; i += 1) {
    const read = readName(packet, at);
    if (read === null || read.next + 4 > packet.length) return null;
    const type = packet.readUInt16BE(read.next);
    if (read.name === DIRECT_SERVICE_TYPE && (type === TYPE_PTR || type === TYPE_ANY))
      asksForPeers = !isResponse;
    at = read.next + 4;
  }
  if (!isResponse) return asksForPeers ? { asksForPeers, instances: [] } : null;

  const ports = new Map<string, number>();
  const fingerprints = new Map<string, string>();
  for (let i = 0; i < records; i += 1) {
    const read = readName(packet, at);
    if (read === null || read.next + 10 > packet.length) return null;
    const type = packet.readUInt16BE(read.next);
    const ttl = packet.readUInt32BE(read.next + 4);
    const dataAt = read.next + 10;
    const end = dataAt + packet.readUInt16BE(read.next + 8);
    if (end > packet.length) return null;
    // A departing instance (TTL 0) is no address to dial.
    if (ttl > 0 && read.name.endsWith(`.${DIRECT_SERVICE_TYPE}`)) {
      if (type === TYPE_SRV && end - dataAt >= 7) {
        const port = packet.readUInt16BE(dataAt + 4);
        if (port > 0) ports.set(read.name, port);
      } else if (type === TYPE_TXT) {
        const fingerprint = readFingerprint(packet.subarray(dataAt, end));
        if (fingerprint !== null) fingerprints.set(read.name, fingerprint);
      }
    }
    at = end;
  }
  const instances: DiscoveredInstance[] = [];
  for (const [name, certSha256] of fingerprints) {
    const port = ports.get(name);
    if (port !== undefined) instances.push({ certSha256, port });
  }
  return instances.length > 0 ? { asksForPeers: false, instances } : null;
}
