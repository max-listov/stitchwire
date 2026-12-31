import { watchFile } from 'stitchkit/files';
import { type DropInScanResult, scanDropInFiles } from '../config/drop-in.ts';
import { watchDirectory } from '../config/watch-directory.ts';
import { wireLogger } from '../logger.ts';
import { UnansweredQuestions } from './unanswered.ts';

/**
 * Base spacing unit for retrying unanswered broker declaration acknowledgements (`6 × retryMs`,
 * i.e. 30 s in production). No periodic disk polling timer runs while idle.
 */
export const DECLARATION_POLL_MS = 5_000;

/** A broker lane as a declarer sees it: it can be asked only while connected. */
export interface DeclaringLane {
  readonly connected: boolean;
}

/**
 * What topic and service declarers have in common: explicit descriptor files and an optional
 * drop-in directory watched by OS filesystem events (zero periodic idle timer), the complete
 * current request sent to every connected broker lane on each connect and whenever it changes, the
 * broker's answer per lane kept for the node's status, and any unanswered send retried by a single
 * timer armed to the nearest deadline. Missed filesystem events are caught on startup, broker lane
 * reconnect, and sibling watch churn (`watching.onMissed`).
 *
 * A subclass says what the files mean (`refresh`), how a lane is asked (`ask`) and what an answer
 * is worth keeping (`report`).
 */
export abstract class PolledDeclarer<
  Lane extends DeclaringLane,
  Request,
  LaneResult extends { lane: string },
> {
  protected request: Request | null = null;
  protected fingerprint = '';
  protected readonly lanes = new Map<string, Lane>();
  private readonly results = new Map<string, LaneResult>();
  private readonly questions = new UnansweredQuestions();
  /** Single one-shot timer armed to the nearest unanswered-lane retry deadline; undefined in idle. */
  private retryTimer: ReturnType<typeof setTimeout> | undefined;
  /** Direct refresh is usable before start; a stopped instance must never resurrect its watches. */
  private lifecycle: 'idle' | 'running' | 'stopped' = 'idle';

  private boundStops: Array<() => void> = [];
  private dropInStop: (() => void) | undefined;
  private watchFailureLogged = false;
  /** Incremented on every in-place source reconfiguration so an in-flight `refresh()` discards stale reads. */
  protected configEpoch = 0;
  private stateListener: (() => void) | undefined;

  constructor(
    protected readonly pollMs: number,
    /** Explicit descriptor file paths bound in `node.json`. */
    protected bound: readonly string[],
    /** The drop-in directory read beside the bound files, or `undefined` for none. */
    protected dropInDir: string | undefined,
  ) {}

  /** Reads the files and, when the request they make changed, sends it to every connected lane. */
  abstract refresh(): Promise<void>;
  /** Puts the request to one lane; `null` when the lane gave no answer. */
  protected abstract ask(
    lane: string,
    connection: Lane,
    request: Request,
  ): Promise<LaneResult | null>;
  /** Called with each answer a lane gave. */
  protected abstract report(result: LaneResult): void;

  attach(id: string, lane: Lane): void {
    this.lanes.set(id, lane);
  }

  /** Registers an observer notified whenever declarations or broker acknowledgements change. */
  onStateChange(listener: () => void): void {
    this.stateListener = listener;
  }

  protected notifyStateChanged(): void {
    this.stateListener?.();
  }

  start(): void {
    this.lifecycle = 'running';
    this.armWatches();
    void this.refreshAndRetry();
  }

  stop(): void {
    this.lifecycle = 'stopped';
    this.closeWatches();
    this.clearRetryTimer();
  }

  /**
   * A lane that just connected is a broker that may know nothing, and disk changes missed while
   * offline must be caught before announcing: re-read disk once, then announce if unchanged.
   */
  laneChanged(id: string): void {
    this.results.delete(id);
    this.notifyStateChanged();
    if (!this.lanes.get(id)?.connected) {
      this.questions.forget(id);
      this.syncRetryTimer();
      return;
    }
    void this.onLaneReconnected(id);
  }

  private async onLaneReconnected(id: string): Promise<void> {
    const before = this.fingerprint;
    await this.refresh();
    if (this.stopped() || !this.lanes.get(id)?.connected) return;
    // When `refresh()` saw a disk change it already sent to every connected lane; otherwise send now.
    if (this.fingerprint === before) await this.sendTo(id);
    this.syncRetryTimer();
  }

  /** The answers the lanes gave, in lane order. */
  protected laneResults(): LaneResult[] {
    return [...this.results.values()].sort((left, right) =>
      left.lane.localeCompare(right.lane),
    );
  }

  /** The bound files and the drop-in directory's files, in force order. */
  protected scanSources(maxTotal: number): DropInScanResult {
    return scanDropInFiles(this.bound, this.dropInDir, maxTotal);
  }

  /** Updates the bound descriptor list and drop-in directory in place without stopping the declarer. */
  protected reconfigureSources(
    nextBound: readonly string[],
    nextDropInDir: string | undefined,
    _dropInPresent: boolean,
  ): void {
    this.configEpoch += 1;
    const boundChanged =
      nextBound.length !== this.bound.length ||
      nextBound.some((path, index) => path !== this.bound[index]);
    const dirChanged = this.dropInDir !== nextDropInDir;
    this.bound = nextBound;
    this.dropInDir = nextDropInDir;
    if (this.lifecycle === 'running' && (boundChanged || dirChanged)) {
      this.watchFailureLogged = false;
      this.closeWatches();
      this.armWatches();
    }
    this.syncRetryTimer();
  }

  /** Announces the current request to every connected lane after an in-place config update. */
  announceCurrent(): Promise<unknown> {
    return this.sendToAll();
  }

  /**
   * Records a broker-pushed verdict (after an in-place broker policy update) when no newer
   * declaration request is currently in flight on this lane.
   */
  protected applyExternalResult(id: string, result: LaneResult): void {
    if (this.stopped() || this.request === null || this.questions.isOpen(id)) return;
    if (!this.lanes.get(id)?.connected) return;
    this.results.set(id, result);
    this.report(result);
    this.notifyStateChanged();
    this.syncRetryTimer();
  }

  protected sendToAll(): Promise<unknown> {
    return Promise.all([...this.lanes.keys()].map((id) => this.sendTo(id)));
  }

  private armWatches(): void {
    if (this.lifecycle !== 'running') return;
    const onWatchEvent = () => {
      if (this.lifecycle !== 'running') return;
      this.watchFailureLogged = false;
      void this.refreshAndRetry();
    };
    const onWatchError = (path: string) => (cause: unknown) => {
      if (this.lifecycle !== 'running' || this.watchFailureLogged) return;
      this.watchFailureLogged = true;
      wireLogger.error(
        '[wire] cannot watch declaration source; retrying watch with backoff',
        {
          path,
          cause: String(cause).slice(0, 200),
        },
      );
    };
    for (const filePath of this.bound) {
      this.boundStops.push(
        watchFile(filePath, onWatchEvent, {
          keepAlive: false,
          onError: onWatchError(filePath),
        }),
      );
    }
    if (this.dropInDir !== undefined) {
      this.dropInStop = watchDirectory(this.dropInDir, onWatchEvent, {
        keepAlive: false,
        acceptName: (name) => !name.startsWith('.') && name.endsWith('.json'),
        onError: onWatchError(this.dropInDir),
      });
    }
  }

  private closeWatches(): void {
    for (const stop of this.boundStops) stop();
    this.boundStops = [];
    this.dropInStop?.();
    this.dropInStop = undefined;
  }

  private async refreshAndRetry(): Promise<void> {
    if (this.lifecycle !== 'running') return;
    const epoch = this.configEpoch;
    await this.refresh();
    if (epoch !== this.configEpoch || this.lifecycle !== 'running') return;
    for (const id of this.questions.due(this.pollMs)) void this.sendTo(id);
    this.syncRetryTimer();
  }

  /** Connected lanes that have not answered the current request: what the retry timer asks again. */
  get owing(): string[] {
    if (this.request === null) return [];
    return [...this.lanes].flatMap(([id, lane]) =>
      lane.connected && !this.results.has(id) ? [id] : [],
    );
  }

  /** Whether a single retry timer is currently armed for an unanswered declaration acknowledgement. */
  get polling(): boolean {
    return this.retryTimer !== undefined;
  }

  /** Whether a filesystem watch is currently armed for the configured drop-in directory. */
  get watchingForDropIn(): boolean {
    return this.dropInStop !== undefined;
  }

  private clearRetryTimer(): void {
    if (this.retryTimer !== undefined) {
      clearTimeout(this.retryTimer);
      this.retryTimer = undefined;
    }
  }

  private syncRetryTimer(): void {
    this.clearRetryTimer();
    if (this.lifecycle !== 'running') return;
    const delayMs = this.questions.nextDueIn(this.pollMs);
    if (delayMs === null) return;
    // One timer armed to the earliest unanswered lane deadline; never runs in idle.
    this.retryTimer = setTimeout(() => {
      this.retryTimer = undefined;
      if (this.lifecycle !== 'running') return;
      for (const id of this.questions.due(this.pollMs)) {
        if (this.lanes.get(id)?.connected) void this.sendTo(id);
      }
      this.syncRetryTimer();
    }, delayMs);
    this.retryTimer.unref();
  }

  private async sendTo(id: string): Promise<void> {
    if (this.stopped()) return;
    const lane = this.lanes.get(id);
    const request = this.request;
    if (lane === undefined || request === null) return;
    // Status must not mistake a prior edition's positive answer for this pending request.
    this.results.delete(id);
    this.syncRetryTimer();
    if (!lane.connected) return;
    const { answer: result, current } = await this.questions.track(id, () =>
      this.ask(id, lane, request),
    );
    if (this.stopped()) return;
    if (result !== null && current) {
      this.results.set(id, result);
      this.report(result);
      this.notifyStateChanged();
    }
    this.syncRetryTimer();
  }

  private stopped(): boolean {
    return this.lifecycle === 'stopped';
  }
}
