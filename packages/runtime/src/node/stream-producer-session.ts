import { createRemoteCreditWindow, type RemoteCreditWindow } from 'stitchkit/application';
import {
  NativeCommandError,
  type NativeCommandStream,
  streamNativeCommand,
} from 'stitchkit/process';
import type { StreamProfile } from '../../../contracts/src/node/profiles.ts';
import { MAX_STDIN_BYTES } from '../../../contracts/src/protocol/bounds.ts';
import {
  policyRefusal,
  type Refused,
  requestRefusal,
  unclassifiedFailure,
} from '../../../contracts/src/protocol/failure.ts';
import type {
  StreamAck,
  StreamChunk,
  StreamEnd,
  StreamError,
  StreamHead,
  StreamInvoke,
  StreamTerminalReason,
} from '../../../contracts/src/protocol/stream.ts';
import type { ServiceEffect } from '../../../contracts/src/service/policy-schema.ts';
import { wireLogger } from '../logger.ts';
import type { ServiceExecutor } from '../service/executor.ts';
import { validateCallerArgs } from './caller-args.ts';
import { childEnv, exitStatus, ORDINARY_STOP_GRACE_MS, startFailure } from './exec.ts';
import { ServiceStreamSource } from './service-stream-source.ts';
import { StreamChunkCoalescer } from './stream-chunk-coalescer.ts';
import {
  ProducerFailure,
  producerRefusal,
  serviceOutcomeRefusal,
  serviceStreamFailure,
} from './stream-failure.ts';
import { ProducerSourceReader } from './stream-producer-source.ts';
import {
  declaredStreamBytesFromHeaders,
  declaredSwftFileBytes,
  streamLimitDetail,
} from './stream-size-check.ts';

export interface ProducerTransport {
  /** The owner's status, for the stream of a device; a transport without devices is never asked. */
  head?(head: StreamHead): Promise<StreamAck>;
  chunk(chunk: StreamChunk): Promise<StreamAck>;
  end(end: StreamEnd): Promise<StreamAck>;
  error(error: StreamError): Promise<StreamAck>;
}

function validateRequest(invoke: StreamInvoke, profile: StreamProfile): string | null {
  const source = invoke.open.source;
  if (source.kind !== 'profile') return null;
  const callerArgsProblem = validateCallerArgs(source.args, profile.callerArgs);
  if (callerArgsProblem !== null) return callerArgsProblem;
  if (profile.stdin.mode === 'none' && source.stdin !== null)
    return 'profile does not accept stdin';
  if (
    profile.stdin.mode === 'text' &&
    source.stdin !== null &&
    Buffer.byteLength(source.stdin) > profile.stdin.maxBytes
  ) {
    return 'stdin exceeds profile byte limit';
  }
  if (invoke.open.timeoutMs > profile.timeoutMs) return 'timeout exceeds profile limit';
  if (
    source.cursor !== null &&
    (profile.format.mode !== 'ndjson' || !profile.format.stableCursor)
  ) {
    return 'resume is unsupported by this producer profile';
  }
  return null;
}

export class ProducerSession {
  /** Permission to send, given by the consumer only; what was sent never comes back by itself. */
  private readonly credit: RemoteCreditWindow;
  private readonly reader: ProducerSourceReader;
  private seq = 0;
  private totalBytes = 0;
  private lastCursor: string | null = null;
  private cancelled = false;
  private reportCancellation = false;
  private cancellationReason: StreamTerminalReason = 'cancelled';
  private command: NativeCommandStream | null = null;
  /** Ends the command's life with the session, whatever else has happened to it. */
  private readonly lifetime = new AbortController();
  private readonly serviceSource: ServiceStreamSource | null;
  private producerMaxBytes: number;
  /** stdout and stderr are read concurrently, but the wire is one ordered sequence. */
  private sendTail: Promise<void> = Promise.resolve();
  /** Chunks already dispatched on the wire whose broker ACKs have not yet settled. */
  private readonly inFlight = new Set<Promise<void>>();
  /** Chunks queued onto `sendTail` waiting for credit or dispatch. */
  private sendingCount = 0;
  private readonly coalescer: StreamChunkCoalescer;
  /**
   * First rejected or failed chunk ACK observed while pipelining. Stored separately from
   * `cancelled` so an ACK failure halts reading without suppressing `sendError()` in the session's
   * catch block or overwriting an external reported cancellation (`timeout`/`limit`).
   */
  private firstAckError: ProducerFailure | null = null;
  /** Wakes `drainInFlight()` immediately on a chunk ACK failure or external cancellation. */
  private readonly drainWake = Promise.withResolvers<void>();

  constructor(
    private readonly invoke: StreamInvoke,
    private readonly profile: StreamProfile | null,
    services: Pick<ServiceExecutor, 'openStream'> | undefined,
    private readonly transport: ProducerTransport,
    private readonly release: () => void,
    private readonly onDone: () => void,
  ) {
    this.credit = createRemoteCreditWindow({ capacity: invoke.limits.maxWindowBytes });
    const chunkLimit = Math.min(
      invoke.limits.maxChunkBytes,
      invoke.limits.maxWindowBytes,
    );
    this.coalescer = new StreamChunkCoalescer(
      chunkLimit,
      (channel, bytes, cursor) => this.enqueueSend(channel, bytes, cursor),
      () => this.inFlight.size > 0 || this.sendingCount > 0,
    );
    this.reader = new ProducerSourceReader(invoke, (channel, bytes, cursor) =>
      this.queueBytes(channel, bytes, cursor),
    );
    this.producerMaxBytes = profile?.maxBytes ?? invoke.limits.maxStreamBytes;
    this.serviceSource =
      invoke.open.source.kind === 'service' && services !== undefined
        ? new ServiceStreamSource(invoke, services)
        : null;
  }

  addCredit(bytes: number): void {
    if (this.cancelled) return;
    // A window closed by a failed chunk takes no grant either, and that failure is the one to report.
    const granted = this.credit.grant(bytes);
    if (granted.outcome === 'refused' && granted.reason === 'exceeds-window')
      void this.cancel('limit', true);
  }

  get open(): StreamInvoke['open'] {
    return this.invoke.open;
  }

  get serviceEffect(): ServiceEffect | undefined {
    return this.serviceSource?.effect();
  }

  async cancel(reason: StreamTerminalReason, report: boolean): Promise<void> {
    if (this.cancelled) return;
    this.cancelled = true;
    this.coalescer.discard();
    this.reportCancellation = report;
    this.cancellationReason = reason;
    this.credit.close();
    this.drainWake.resolve();
    await this.stopSources();
  }

  /** Terminates a live service stream immediately when its grant is revoked mid-flight. */
  async revoke(detail: string): Promise<void> {
    if (this.cancelled) return;
    this.cancelled = true;
    this.reportCancellation = false;
    this.cancellationReason = 'cancelled';
    this.credit.close();
    this.drainWake.resolve();
    await this.stopSources();
    await this.sendError('error', policyRefusal(detail), 'unknown');
  }

  async run(): Promise<void> {
    if (this.invoke.open.source.kind === 'service') {
      await this.runService();
      return;
    }
    if (this.profile === null) throw new Error('profile stream has no profile policy');
    const problem = validateRequest(this.invoke, this.profile);
    if (problem !== null) {
      await this.sendError(
        problem.includes('unsupported') ? 'unsupported' : 'error',
        requestRefusal(problem),
        'not-dispatched',
      );
      this.finish();
      return;
    }

    const source = this.invoke.open.source;
    const env = childEnv(this.invoke.open.from, this.profile);
    if (source.cursor !== null) env.STITCHWIRE_STREAM_CURSOR = source.cursor;
    // The leader's own status, whichever way it ended; a command that never started has none, and 1 stands for it.
    const status = Promise.withResolvers<number>();
    try {
      this.command = streamNativeCommand({
        executable: this.profile.bin,
        args: [...this.profile.argv, ...source.args],
        env,
        // As in `execute`: a caller's command has no right of the service.
        rights: 'own',
        cwd: this.profile.cwd,
        envPolicy: 'declared-only',
        ...(source.stdin === null
          ? {}
          : { stdin: new TextEncoder().encode(source.stdin) }),
        maxStdinBytes: MAX_STDIN_BYTES,
        signal: this.lifetime.signal,
        stop: { target: 'group', signal: 'SIGTERM', graceMs: ORDINARY_STOP_GRACE_MS },
        onLeaderSettled: (event) =>
          status.resolve(
            'exitCode' in event ? exitStatus(event.exitCode, event.signal) : 1,
          ),
      });
    } catch (error) {
      await this.sendError(
        'error',
        unclassifiedFailure('exec', startFailure(this.profile.bin, error)),
      );
      this.finish();
      return;
    }
    const command = this.command;
    const leaderStatus = Promise.race([
      status.promise,
      command.result.then(
        () => 1,
        () => 1,
      ),
    ]);

    const timeout = setTimeout(
      () => void this.cancel('timeout', true),
      this.invoke.open.timeoutMs,
    );
    try {
      const stdoutRun =
        this.profile.format.mode === 'ndjson'
          ? this.reader.readFramed(command.stdout, this.profile.format.stableCursor)
          : this.reader.readRaw(command.stdout, 'stdout');
      await Promise.all([
        command.result,
        stdoutRun,
        this.reader.readRaw(command.stderr, 'stderr'),
      ]);
      if (!this.cancelled) {
        await this.coalescer.flush();
        await this.sendTail;
        await this.drainInFlight();
      }
      const code = await leaderStatus;
      if (this.cancelled) {
        if (this.reportCancellation) {
          this.reportCancellation = false;
          await this.sendEnd(code, this.cancellationReason);
        }
        return;
      }
      await this.sendEnd(code, 'completed');
    } catch (error) {
      if (!this.cancelled) {
        const effectiveError = this.firstAckError ?? error;
        if (
          effectiveError instanceof NativeCommandError &&
          effectiveError.code === 'COMMAND_UNAVAILABLE'
        ) {
          await this.sendError(
            'error',
            unclassifiedFailure('exec', startFailure(this.profile.bin, effectiveError)),
          );
          return;
        }
        const reason =
          effectiveError instanceof ProducerFailure ? effectiveError.reason : 'error';
        await this.cancel(reason, false);
        await this.sendError(reason, producerRefusal(reason, String(effectiveError)));
        // A reported timeout or credit cancellation must still emit a terminal frame when it
        // wakes the credit wait by throwing before the normal completion branch.
      } else if (this.reportCancellation) {
        this.reportCancellation = false;
        await this.sendEnd(await leaderStatus, this.cancellationReason);
      }
    } finally {
      clearTimeout(timeout);
      this.finish();
    }
  }

  private async runService(): Promise<void> {
    const source = this.invoke.open.source;
    if (source.kind !== 'service') return;
    if (this.serviceSource === null)
      throw new Error('service stream execution is not configured');
    try {
      const dispatched = await this.serviceSource.open();
      if (this.cancelled) {
        if (this.reportCancellation) {
          this.reportCancellation = false;
          await this.sendEnd(0, this.cancellationReason);
        }
        return;
      }
      if (!dispatched.accepted) {
        const refused = serviceOutcomeRefusal(dispatched.outcome);
        await this.sendError(
          dispatched.outcome.status === 'failure' &&
            dispatched.outcome.code === 'unsupported'
            ? 'unsupported'
            : 'error',
          refused,
          dispatched.outcome.status === 'failure' &&
            dispatched.outcome.delivery === 'not-dispatched'
            ? 'not-dispatched'
            : 'unknown',
        );
        return;
      }
      this.producerMaxBytes = dispatched.resolved.limits.responseBytes;
      if (this.invoke.open.device === true)
        await this.sendHead(dispatched.response.status);
      // A device reads the refusal itself; the client of a node knows only that there was one.
      else if (!dispatched.response.ok || dispatched.response.body === null) {
        await this.sendError(
          'error',
          unclassifiedFailure('exec', 'owner refused service stream response'),
        );
        return;
      }
      const maxTotal = Math.min(this.producerMaxBytes, this.invoke.limits.maxStreamBytes);
      const declaredBytes = declaredStreamBytesFromHeaders(dispatched.response.headers);
      if (declaredBytes !== null && declaredBytes > maxTotal) {
        // tolerates: cancelling oversized owner body before transmitting any wire chunks
        await dispatched.response.body?.cancel().catch(() => {
          /* best-effort body cancel after pre-transfer limit refusal */
        });
        await this.sendError(
          'limit',
          serviceStreamFailure(
            'limit',
            streamLimitDetail(
              declaredBytes,
              maxTotal,
              this.invoke.limits.maxStreamBytes,
              this.producerMaxBytes,
            ),
          ),
        );
        return;
      }
      if (dispatched.response.body !== null)
        await this.reader.readRaw(
          dispatched.response.body,
          'data',
          dispatched.resolved.operation.response.kind === 'stream'
            ? dispatched.resolved.operation.response.idleTimeoutMs
            : undefined,
        );
      if (!this.cancelled) {
        await this.coalescer.flush();
        await this.sendTail;
        await this.drainInFlight();
      }
      if (!this.cancelled) {
        if (this.serviceSource.lifetimeExpired()) {
          await this.sendEnd(0, 'timeout', true);
        } else {
          await this.sendEnd(0, 'completed');
        }
      } else if (this.reportCancellation) {
        this.reportCancellation = false;
        await this.sendEnd(0, this.cancellationReason);
      }
    } catch (error) {
      if (!this.cancelled) {
        const effectiveError = this.firstAckError ?? error;
        const slowConsumer =
          effectiveError instanceof ProducerFailure &&
          effectiveError.reason === 'slow-consumer';
        if (
          this.firstAckError === null &&
          !slowConsumer &&
          this.serviceSource.lifetimeExpired()
        ) {
          // Planned post-header lifetime rotation: flush already-queued chunks before emitting
          // `stream:end` (`planned: true`) so callers resume cleanly without losing buffered frames.
          // tolerates: source already aborted by lifetime deadline; cleanup is best-effort before draining ACKs
          await this.serviceSource.cancel().catch(() => {});
          try {
            await this.coalescer.flush();
            await this.sendTail;
            await this.drainInFlight();
            if (!this.cancelled) {
              await this.sendEnd(0, 'timeout', true);
              return;
            }
          } catch (drainError) {
            const ackError = this.firstAckError ?? drainError;
            const drainReason =
              ackError instanceof ProducerFailure ? ackError.reason : 'error';
            await this.cancel(drainReason, false);
            await this.sendError(
              drainReason,
              serviceStreamFailure(drainReason, String(ackError)),
            );
            return;
          }
          if (this.reportCancellation) {
            this.reportCancellation = false;
            await this.sendEnd(0, this.cancellationReason);
          }
          return;
        }
        const reason =
          this.firstAckError !== null
            ? this.firstAckError.reason
            : this.serviceSource.timedOut()
              ? 'timeout'
              : effectiveError instanceof ProducerFailure
                ? effectiveError.reason
                : 'error';
        await this.cancel(reason, false);
        await this.sendError(
          reason,
          serviceStreamFailure(reason, String(effectiveError)),
        );
      } else if (this.reportCancellation) {
        this.reportCancellation = false;
        await this.sendEnd(0, this.cancellationReason);
      }
    } finally {
      await this.serviceSource.close();
      this.finish();
    }
  }

  private async sendHead(status: number): Promise<void> {
    const ack = await this.transport.head?.({
      streamId: this.invoke.open.streamId,
      from: this.invoke.open.to,
      status,
    });
    if (ack?.ok !== true)
      throw new ProducerFailure(
        'error',
        `broker rejected the head of a stream: ${ack?.detail ?? 'no such frame here'}`,
      );
  }

  private queueBytes(
    channel: 'stdout' | 'stderr' | 'data',
    bytes: Uint8Array,
    cursor: string | null,
  ): Promise<void> {
    if (this.firstAckError !== null) return Promise.reject(this.firstAckError);
    return this.coalescer.push(channel, bytes, cursor);
  }

  private enqueueSend(
    channel: 'stdout' | 'stderr' | 'data',
    bytes: Uint8Array,
    cursor: string | null,
  ): Promise<void> {
    if (this.firstAckError !== null) return Promise.reject(this.firstAckError);
    this.sendingCount += 1;
    const queued = this.sendTail
      .then(() => this.sendBytes(channel, bytes, cursor))
      .finally(() => {
        this.sendingCount -= 1;
        this.flushIfIdle();
      });
    // tolerates: the caller awaits `queued` and gets the failure; the tail only keeps the order
    this.sendTail = queued.catch(() => {});
    return queued;
  }

  private flushIfIdle(): void {
    if (
      this.cancelled ||
      this.firstAckError !== null ||
      this.inFlight.size > 0 ||
      this.sendingCount > 0 ||
      !this.coalescer.hasBuffered()
    ) {
      return;
    }
    const flushed = this.coalescer.flush();
    if (flushed !== null) {
      void flushed.catch((error: unknown) => {
        const failure =
          error instanceof ProducerFailure
            ? error
            : new ProducerFailure('error', `stream chunk flush failed: ${String(error)}`);
        if (!(error instanceof ProducerFailure)) failure.cause = error;
        this.recordAckFailure(failure);
      });
    }
  }

  private async sendBytes(
    channel: 'stdout' | 'stderr' | 'data',
    bytes: Uint8Array,
    cursor: string | null,
  ): Promise<void> {
    if (this.firstAckError !== null) throw this.firstAckError;
    const maxTotal = Math.min(this.producerMaxBytes, this.invoke.limits.maxStreamBytes);
    if (this.seq === 0) {
      const swftMinBytes = declaredSwftFileBytes(bytes);
      if (swftMinBytes !== null && swftMinBytes > maxTotal) {
        throw new ProducerFailure(
          'limit',
          streamLimitDetail(
            swftMinBytes,
            maxTotal,
            this.invoke.limits.maxStreamBytes,
            this.producerMaxBytes,
          ),
        );
      }
    }
    // Credit is spent before dispatch, so the next pipelined chunk cannot use it again while this
    // ACK is in flight.
    const spent = await this.credit.spend(bytes.byteLength, {
      timeoutMs: this.invoke.limits.slowConsumerTimeoutMs,
    });
    if (this.firstAckError !== null) throw this.firstAckError;
    // Credit may have come in the same turn as the cancellation: nothing is sent after that.
    if (this.cancelled)
      throw new ProducerFailure(this.cancellationReason, 'stream was cancelled');
    if (spent.outcome === 'refused')
      throw spent.reason === 'timed-out'
        ? new ProducerFailure('slow-consumer', 'consumer credit timed out')
        : new ProducerFailure('limit', `chunk was given no credit: ${spent.reason}`);
    if (this.totalBytes + bytes.byteLength > maxTotal) {
      const fitting = maxTotal - this.totalBytes;
      // Where one read ends is chance: a busy machine joins two writes of the owner into one. What
      // fits below the ceiling is delivered first, so the caller keeps every complete record it was
      // allowed. Only the plain bytes of a service: a framed record is whole or is not sent.
      if (channel === 'data' && this.serviceSource !== null && fitting > 0) {
        this.dispatchChunk(channel, bytes.subarray(0, fitting), cursor);
        await this.drainInFlight();
      }
      throw new ProducerFailure(
        'limit',
        `producer exceeded the stream total byte ceiling (${maxTotal} bytes)`,
      );
    }
    this.dispatchChunk(channel, bytes, cursor);
  }

  private dispatchChunk(
    channel: 'stdout' | 'stderr' | 'data',
    bytes: Uint8Array,
    cursor: string | null,
  ): void {
    // Totals, sequence and cursor too are accounted strictly before dispatching.
    this.totalBytes += bytes.byteLength;
    const seq = this.seq;
    this.seq += 1;
    if (cursor !== null) this.lastCursor = cursor;
    const chunk: StreamChunk = {
      streamId: this.invoke.open.streamId,
      from: this.invoke.open.to,
      seq,
      channel,
      encoding: 'raw',
      data: bytes,
      bytes: bytes.byteLength,
      cursor,
    };
    const pending = this.transport
      .chunk(chunk)
      .then(
        (ack) => {
          if (!ack.ok) {
            this.recordAckFailure(
              new ProducerFailure('error', `broker rejected stream chunk: ${ack.detail}`),
            );
          }
        },
        (error: unknown) => {
          const failure =
            error instanceof ProducerFailure
              ? error
              : new ProducerFailure(
                  'error',
                  `stream chunk transport failed: ${String(error)}`,
                );
          if (!(error instanceof ProducerFailure)) failure.cause = error;
          this.recordAckFailure(failure);
        },
      )
      .finally(() => {
        this.inFlight.delete(pending);
        this.flushIfIdle();
      });
    this.inFlight.add(pending);
  }

  /** Wait for every dispatched chunk ACK to settle before emitting `stream:end`. */
  private async drainInFlight(): Promise<void> {
    while (this.inFlight.size > 0 && this.firstAckError === null && !this.cancelled) {
      await Promise.race([Promise.all([...this.inFlight]), this.drainWake.promise]);
    }
    if (!this.cancelled && this.firstAckError !== null) throw this.firstAckError;
  }

  private recordAckFailure(failure: ProducerFailure): void {
    // External cancellation (`timeout`, over-grant `limit`, or consumer `cancel`) owns the terminal
    // outcome; late chunk rejections from an already-cancelled stream must not replace it.
    if (this.cancelled) return;
    this.coalescer.discard();
    if (this.firstAckError === null) {
      this.firstAckError = failure;
      this.drainWake.resolve();
    }
    this.credit.close();
    // Stop reading immediately without setting `this.cancelled`: the run loop still needs its
    // catch branch to emit `sendError()` for this local ACK failure.
    void this.stopSources();
  }

  private async stopSources(): Promise<void> {
    // A cleanup that fails is logged here: callers do not await a cancellation, so a rejection would
    // otherwise end the agent as an unhandled one.
    await this.command?.stop().catch((error: unknown) =>
      wireLogger.error('[wire] a stream producer command did not stop cleanly', {
        streamId: this.invoke.open.streamId,
        error: String(error),
      }),
    );
    await this.serviceSource?.cancel().catch((error: unknown) =>
      wireLogger.error('[wire] a service stream source did not stop cleanly', {
        streamId: this.invoke.open.streamId,
        error: String(error),
      }),
    );
  }

  private async sendEnd(
    code: number,
    reason: StreamTerminalReason,
    planned = false,
  ): Promise<void> {
    await this.transport.end({
      streamId: this.invoke.open.streamId,
      from: this.invoke.open.to,
      lastSeq: this.seq - 1,
      code,
      reason,
      cursor: this.lastCursor,
      ...(planned ? { planned: true as const } : {}),
    });
  }

  private async sendError(
    reason: StreamTerminalReason,
    refused: Refused,
    delivery: 'not-dispatched' | 'unknown' = 'unknown',
  ): Promise<void> {
    await this.transport.error({
      streamId: this.invoke.open.streamId,
      from: this.invoke.open.to,
      ...refused,
      reason,
      delivery,
    });
  }

  private finish(): void {
    this.lifetime.abort();
    this.release();
    this.onDone();
  }
}
