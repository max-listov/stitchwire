import {
  policyRefusal,
  requestRefusal,
} from '../../../contracts/src/protocol/failure.ts';
import type { StreamAck } from '../../../contracts/src/protocol/stream.ts';
import { isValidJson, serviceFailure } from '../../../contracts/src/service/contracts.ts';
import type { Audit } from './audit.ts';
import type { DeviceIdentity, RefusedDevice } from './contracts.ts';
import type { DeviceRegistry } from './devices.ts';
import { handleStreamOpen, type StreamPlaneDeps } from './handlers/streams.ts';
import type { WireRealtime } from './sinks.ts';
import type { WireParts } from './wire-parts.ts';

type WireConnection = Parameters<Parameters<WireRealtime['onConnection']>[0]>[0];

/** A device is told why it is turned away; a node is not, and reads it in its own operator's journal. */
export function turnAway({ raw, events }: WireConnection, refused: RefusedDevice): void {
  events.emit('device:refused', { reason: refused.reason });
  raw.disconnect(true);
}

/**
 * What a device may say, and it is all here: a call of a service, a stream of a service, and the
 * frames that belong to them. No handler for anything else is bound to its connection, so a frame of
 * the fleet's own planes (commands, events, declarations, the roster) reaches nothing.
 */
export function bindDevice(
  connection: WireConnection,
  device: DeviceIdentity,
  deps: {
    audit: Audit;
    devices: DeviceRegistry;
    parts: Pick<WireParts, 'serviceRouter' | 'streams'>;
    streamPlane: StreamPlaneDeps;
    welcome: { brokerVersion: string; protocolVersion: number };
  },
): void {
  const { raw, events } = connection;
  const { audit, devices } = deps;
  const { serviceRouter, streams } = deps.parts;
  const id = device.nodeId;

  events.on('service:call', (call) => {
    // The envelope is checked here because no door of a node checked it on the way.
    // A device may never supply `devicePermissions`: only the broker stamps them from its registry.
    if (
      call.device !== true ||
      call.devicePermissions !== undefined ||
      !isValidJson(call.payload)
    ) {
      events.emit('service:result', {
        id: call.id,
        from: call.to,
        outcome: serviceFailure(
          call.devicePermissions !== undefined ? 'denied' : 'invalid-request',
        ),
      });
      return;
    }
    devices.touch(id);
    serviceRouter.call(raw.id, id, call);
  });
  events.on('service:cancel', (cancel) =>
    serviceRouter.cancel(raw.id, cancel.id, cancel.origin),
  );
  events.on('stream:open', (request, acknowledge) => {
    if (
      request.device !== true ||
      request.devicePermissions !== undefined ||
      request.source.kind !== 'service'
    ) {
      const refused =
        request.devicePermissions !== undefined
          ? policyRefusal('devicePermissions may only be set by the broker')
          : request.source.kind === 'service'
            ? requestRefusal('a device says that it is one')
            : policyRefusal('a device opens services only');
      acknowledge({ accepted: false, ...refused, limits: null });
      return;
    }
    devices.touch(id);
    handleStreamOpen(deps.streamPlane, id, raw.id, request, acknowledge);
  });
  events.on('stream:window', (window, acknowledge: (ack: StreamAck) => void) =>
    acknowledge(streams.window(raw.id, id, window)),
  );
  events.on('stream:cancel', (cancel, acknowledge: (ack: StreamAck) => void) =>
    acknowledge(streams.cancel(raw.id, id, cancel)),
  );

  devices.attach(id, raw.id, () => {
    // Said before the connection ends, so that a revoked phone does not take it for a lost network.
    if (devices.nodesOf(id) === undefined)
      events.emit('device:refused', { reason: 'unknown-device' });
    raw.disconnect(true);
  });
  raw.on('disconnect', () => {
    devices.detach(id, raw.id);
    serviceRouter.disconnect(raw.id);
    streams.disconnect(raw.id);
  });
  audit.write({
    kind: 'connect',
    nodeId: id,
    serves: false,
    version: device.version,
    protocolVersion: device.protocolVersion,
  });
  events.emit('broker:welcome', deps.welcome);
}
