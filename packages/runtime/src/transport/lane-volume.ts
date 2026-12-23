import type { Socket } from 'socket.io';
import { z } from 'zod';
import { MAX_STREAM_TIMEOUT_MS } from '../../../contracts/src/protocol/bounds.ts';
import { type LaneFrameFacts, laneFrameFacts } from './lane-codec.ts';

const LaneVolumeRowSchema = z.object({
  connection: z.string(),
  nodeId: z.string(),
  direction: z.enum(['in', 'out']),
  event: z.string(),
  service: z.string().nullable(),
  topic: z.string().nullable(),
  frames: z.number().int().nonnegative(),
  compressedFrames: z.number().int().nonnegative(),
  encodedBytes: z.number().int().nonnegative(),
  decodedBytes: z.number().int().nonnegative(),
  startedAt: z.string(),
  endedAt: z.string(),
});
export type LaneVolumeRow = z.infer<typeof LaneVolumeRowSchema>;
export const MAX_LANE_VOLUME_BATCH_ROWS = 64;
export const LaneVolumeSchema = z.object({
  kind: z.literal('lane-volume'),
  connection: z.string(),
  nodeId: z.string(),
  rows: z
    .array(LaneVolumeRowSchema.omit({ connection: true, nodeId: true }))
    .min(1)
    .max(MAX_LANE_VOLUME_BATCH_ROWS),
});
export type LaneVolume = z.infer<typeof LaneVolumeSchema>;
export function laneVolumeRows(volume: LaneVolume): LaneVolumeRow[] {
  return volume.rows.map((row) => ({
    connection: volume.connection,
    nodeId: volume.nodeId,
    ...row,
  }));
}
type PendingRow = Omit<LaneVolumeRow, 'startedAt' | 'endedAt'> & {
  startedAt: number;
  endedAt: number;
};
type Route = { service: string; expires: number };
const MAX_GROUPS = 1024;
const MAX_ROUTES = 4096;
/** Packet counts are written to the journal at most once a minute. */
const LANE_VOLUME_FLUSH_MS = 60_000;
/** A call's later frames name only its id; its service is remembered for as long as the longest
 *  stream can live, plus one flush window so the last rows of a stream are still attributed. */
const ROUTE_TTL_MS = MAX_STREAM_TIMEOUT_MS + LANE_VOLUME_FLUSH_MS;

function field(value: unknown, key: string): unknown {
  return typeof value === 'object' && value !== null
    ? Reflect.get(value, key)
    : undefined;
}
function text(value: unknown): string | null {
  return typeof value === 'string' && value.length <= 128 ? value : null;
}

const NULL_KEY = Symbol('null');
type NullableKey = string | typeof NULL_KEY;
type TopicMap = Map<NullableKey, PendingRow>;
type ServiceMap = Map<NullableKey, TopicMap>;
type EventMap = Map<string, ServiceMap>;
type DirectionMaps = { in?: EventMap; out?: EventMap };
type NodeMap = Map<string, DirectionMaps>;

/** Bounded, periodic packet accounting. Payload content never enters the journal. */
export class LaneVolumeMeter {
  // Nested maps index `(connection, nodeId, direction, event, service, topic)` without allocating
  // concatenated key strings per frame; `NULL_KEY` keeps `null` strictly distinct from every string.
  private readonly groups = new Map<string, NodeMap>();
  // Flat list of pending rows mirroring `groups` for O(n) flush iteration and O(1) `MAX_GROUPS` checks.
  private readonly groupList: PendingRow[] = [];
  private readonly routes = new Map<string, Map<string, Route>>();
  // Total remembered route entries across all connections for O(1) `MAX_ROUTES` eviction checks.
  private routeCount = 0;
  private flushedAt = Date.now();
  constructor(private readonly write: (volume: LaneVolume) => void) {}

  flushDue(): void {
    if (Date.now() - this.flushedAt >= LANE_VOLUME_FLUSH_MS) this.flush();
  }

  record(
    connection: string,
    nodeId: string,
    direction: 'in' | 'out',
    frame: unknown,
  ): void {
    const facts = laneFrameFacts(frame);
    if (facts !== undefined) this.recordFacts(connection, nodeId, direction, facts);
  }

  private lookupRoute(connection: string, id: string, now: number): string | null {
    const route = this.routes.get(connection)?.get(id);
    return route !== undefined && route.expires > now ? route.service : null;
  }

  private rememberRoute(
    connection: string,
    id: string,
    service: string,
    expires: number,
  ): void {
    let byId = this.routes.get(connection);
    const exists = byId?.has(id) ?? false;
    if (!exists && this.routeCount >= MAX_ROUTES) {
      const oldestConn = this.routes.entries().next().value;
      if (oldestConn !== undefined) {
        const [connKey, connRoutes] = oldestConn;
        const oldestId = connRoutes.keys().next().value;
        if (oldestId !== undefined) {
          connRoutes.delete(oldestId);
          this.routeCount -= 1;
        }
        if (connRoutes.size === 0) this.routes.delete(connKey);
      }
      byId = this.routes.get(connection);
    }
    if (byId === undefined) {
      byId = new Map();
      this.routes.set(connection, byId);
    }
    if (!byId.has(id)) this.routeCount += 1;
    byId.set(id, { service, expires });
  }

  private lookupGroup(
    connection: string,
    nodeId: string,
    direction: 'in' | 'out',
    event: string,
    serviceKey: NullableKey,
    topicKey: NullableKey,
  ): PendingRow | undefined {
    return this.groups
      .get(connection)
      ?.get(nodeId)
      ?.[direction]?.get(event)
      ?.get(serviceKey)
      ?.get(topicKey);
  }

  private insertGroup(
    row: PendingRow,
    serviceKey: NullableKey,
    topicKey: NullableKey,
  ): void {
    let byNode = this.groups.get(row.connection);
    if (byNode === undefined) {
      byNode = new Map();
      this.groups.set(row.connection, byNode);
    }
    let byDir = byNode.get(row.nodeId);
    if (byDir === undefined) {
      byDir = {};
      byNode.set(row.nodeId, byDir);
    }
    let byEvent = byDir[row.direction];
    if (byEvent === undefined) {
      byEvent = new Map();
      byDir[row.direction] = byEvent;
    }
    let byService = byEvent.get(row.event);
    if (byService === undefined) {
      byService = new Map();
      byEvent.set(row.event, byService);
    }
    let byTopic = byService.get(serviceKey);
    if (byTopic === undefined) {
      byTopic = new Map();
      byService.set(serviceKey, byTopic);
    }
    byTopic.set(topicKey, row);
    this.groupList.push(row);
  }

  private recordFacts(
    connection: string,
    nodeId: string,
    direction: 'in' | 'out',
    facts: LaneFrameFacts,
  ): void {
    const now = Date.now();
    if (now - this.flushedAt >= LANE_VOLUME_FLUSH_MS) this.flush();
    const data = facts.packet.data;
    const event =
      facts.packet.type === 2 && Array.isArray(data)
        ? text(data[0])
        : `socket:${facts.packet.type}`;
    if (event === null) return;
    const payload: unknown = Array.isArray(data) ? data[1] : undefined;
    const routePayload: unknown = field(payload, 'open') ?? payload;
    const id = text(field(routePayload, 'id')) ?? text(field(routePayload, 'streamId'));
    let service = text(field(routePayload, 'service'));
    if (service === null) service = text(field(field(routePayload, 'source'), 'service'));
    if (id !== null && service !== null)
      this.rememberRoute(connection, id, service, now + ROUTE_TTL_MS);
    if (id !== null && service === null) service = this.lookupRoute(connection, id, now);
    const topic = text(field(payload, 'topic'));
    const serviceKey: NullableKey = service ?? NULL_KEY;
    const topicKey: NullableKey = topic ?? NULL_KEY;
    let row = this.lookupGroup(
      connection,
      nodeId,
      direction,
      event,
      serviceKey,
      topicKey,
    );
    if (row === undefined) {
      if (this.groupList.length >= MAX_GROUPS) this.flush();
      row = {
        connection,
        nodeId,
        direction,
        event,
        service,
        topic,
        frames: 0,
        compressedFrames: 0,
        encodedBytes: 0,
        decodedBytes: 0,
        startedAt: now,
        endedAt: now,
      };
      this.insertGroup(row, serviceKey, topicKey);
    }
    row.frames += 1;
    row.compressedFrames += Number(facts.compressed);
    row.encodedBytes += facts.encodedBytes;
    row.decodedBytes += facts.decodedBytes;
    row.endedAt = now;
  }

  flush(): void {
    const batches = new Map<string, Map<string, LaneVolume>>();
    for (const row of this.groupList) {
      let byNode = batches.get(row.connection);
      if (byNode === undefined) {
        byNode = new Map();
        batches.set(row.connection, byNode);
      }
      let batch = byNode.get(row.nodeId);
      if (batch === undefined) {
        batch = {
          kind: 'lane-volume',
          connection: row.connection,
          nodeId: row.nodeId,
          rows: [],
        };
        byNode.set(row.nodeId, batch);
      }
      const {
        connection: _connection,
        nodeId: _nodeId,
        startedAt,
        endedAt,
        ...counts
      } = row;
      batch.rows.push({
        ...counts,
        startedAt: new Date(startedAt).toISOString(),
        endedAt: new Date(endedAt).toISOString(),
      });
      if (batch.rows.length === MAX_LANE_VOLUME_BATCH_ROWS) {
        this.write(batch);
        byNode.delete(row.nodeId);
      }
    }
    for (const byNode of batches.values()) {
      for (const batch of byNode.values()) this.write(batch);
    }
    this.groups.clear();
    this.groupList.length = 0;
    this.flushedAt = Date.now();
    for (const [connKey, byId] of this.routes) {
      for (const [id, route] of byId) {
        if (route.expires <= this.flushedAt) {
          byId.delete(id);
          this.routeCount -= 1;
        }
      }
      if (byId.size === 0) this.routes.delete(connKey);
    }
  }
}

export function observeLaneVolume(
  connection: string,
  nodeId: string,
  conn: Socket['conn'],
  meter: LaneVolumeMeter,
): () => void {
  // Socket.IO's decoder consumes `data` before this listener; `packet` precedes decoding.
  const incoming = (data: unknown) => meter.record(connection, nodeId, 'in', data);
  const outgoing = (packet: { type: string; data?: unknown }) => {
    if (packet.type === 'message') meter.record(connection, nodeId, 'out', packet.data);
  };
  conn.on('data', incoming);
  conn.on('packetCreate', outgoing);
  return () => {
    conn.off('data', incoming);
    conn.off('packetCreate', outgoing);
    meter.flush();
  };
}
