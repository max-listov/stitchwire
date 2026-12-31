import { onWake } from 'stitchkit/local-service';

const listeners = new Set<() => void>();
let stopMonitor: (() => void) | undefined;

function dispatchWake(): void {
  for (const listener of [...listeners]) {
    try {
      listener();
    } catch {
      // One wake listener failing must not block other subsystems from catching up.
    }
  }
}

/**
 * Machine-wake notification built on StitchKit's `onWake` (a 1 s wall-clock monitor). Used ONLY
 * when direct LAN lanes are explicitly enabled (`direct.enabled: true`) so default/file-watching
 * processes arm zero wake timers in idle.
 */
export function subscribeWake(listener: () => void): () => void {
  listeners.add(listener);
  if (stopMonitor === undefined) {
    stopMonitor = onWake(dispatchWake);
  }
  return () => {
    listeners.delete(listener);
    if (listeners.size === 0 && stopMonitor !== undefined) {
      stopMonitor();
      stopMonitor = undefined;
    }
  };
}
