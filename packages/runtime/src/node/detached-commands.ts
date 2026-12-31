import { wireLogger } from '../logger.ts';
import type { RunningCommand } from './lane-rpc.ts';
import { SHUTDOWN_COMMAND_GRACE_MS } from './lane-rpc.ts';

/**
 * Process-scoped owner for remote commands whose agent half stopped during a full reload.
 *
 * A stopping half signals `withdrawal` immediately and hands its live command tasks here instead
 * of holding `agent.sock` and broker lanes offline for up to `SHUTDOWN_COMMAND_GRACE_MS`. Each
 * adopted batch keeps the exact SIGTERM -> SIGKILL grace bound in the background, and the process
 * awaits `drain()` after the reloader closes so no child process group is left orphaned on exit.
 */
export class DetachedCommandDrainer {
  private readonly active = new Set<Promise<void>>();
  private readonly adopted = new WeakSet<Promise<void>>();

  constructor(private readonly graceMs = SHUTDOWN_COMMAND_GRACE_MS) {}

  get pending(): number {
    return this.active.size;
  }

  adopt(
    running: ReadonlyMap<string, RunningCommand>,
    tasks: ReadonlySet<Promise<void>>,
  ): void {
    const newTasks = [...tasks].filter((task) => !this.adopted.has(task));
    if (newTasks.length === 0) return;
    for (const task of newTasks) this.adopted.add(task);

    const commands = [...running.values()];
    for (const command of commands) command.withdrawal.abort();

    const settled = Promise.allSettled(newTasks);
    const tracking = (async () => {
      let timer: ReturnType<typeof setTimeout> | undefined;
      const graceOver = new Promise<'grace-over'>((resolve) => {
        timer = setTimeout(() => resolve('grace-over'), this.graceMs);
        timer.unref?.();
      });
      const first = await Promise.race([settled, graceOver]);
      clearTimeout(timer);
      if (first === 'grace-over') {
        for (const command of commands) command.force.abort();
      }
      await settled;
    })()
      .catch((error: unknown) => {
        wireLogger.error('[wire] detached command drain failed', { error });
      })
      .finally(() => {
        this.active.delete(tracking);
      });

    this.active.add(tracking);
  }

  async drain(): Promise<void> {
    while (this.active.size > 0) {
      await Promise.allSettled([...this.active]);
    }
  }
}
