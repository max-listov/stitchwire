import { nowIso } from '../../../contracts/src/protocol/identity.ts';
import type { BrokerWelcome } from '../../../contracts/src/protocol/protocol-version.ts';

export interface LaneReleaseCheck {
  readonly at: string;
  readonly ok: boolean;
  readonly latest: string | null;
}

/**
 * Tracks a broker lane's confirmed release standing from `broker:welcome` across arbitrary
 * `onConnectionChange` / `broker:welcome` delivery orderings and reconnect cycles.
 *
 * - Never emits a contradictory `{ ok: true, latest: null }` before `broker:welcome` arrives.
 * - Never wipes a `broker:welcome` that arrived just ahead of `onConnectionChange(true)`.
 * - Clears prior-session `latest` on disconnect or connect error before a fresh `broker:welcome`.
 */
export class ReleaseWelcomeTracker {
  private lastCheck: LaneReleaseCheck | null = null;
  private pendingWelcome: BrokerWelcome | null = null;

  constructor(private readonly clock: () => string = nowIso) {}

  get current(): LaneReleaseCheck | null {
    return this.lastCheck;
  }

  onConnectError(): void {
    this.pendingWelcome = null;
    this.lastCheck = { at: this.clock(), ok: false, latest: null };
  }

  onWelcome(welcome: BrokerWelcome, connected: boolean): void {
    if (connected) {
      this.pendingWelcome = null;
      this.lastCheck = { at: this.clock(), ok: true, latest: welcome.brokerVersion };
      return;
    }
    this.pendingWelcome = welcome;
  }

  onConnectionChange(connected: boolean): void {
    if (!connected) {
      this.pendingWelcome = null;
      this.lastCheck = { at: this.clock(), ok: false, latest: null };
      return;
    }
    if (this.pendingWelcome !== null) {
      const welcome = this.pendingWelcome;
      this.pendingWelcome = null;
      this.lastCheck = { at: this.clock(), ok: true, latest: welcome.brokerVersion };
    }
  }
}
