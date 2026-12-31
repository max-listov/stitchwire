import { appendFileSync } from 'node:fs';

/**
 * Passive process probe preloaded into benchmarked broker and agent children.
 * Installs zero timers or background polls; on SIGUSR2 it appends one JSON line with
 * cumulative CPU microseconds and live RSS bytes to `STITCHWIRE_BENCH_METRICS_FILE`.
 */
const metricsPath = Bun.env.STITCHWIRE_BENCH_METRICS_FILE;
if (metricsPath !== undefined && metricsPath.length > 0) {
  process.on('SIGUSR2', () => {
    const cpu = process.cpuUsage();
    const rssBytes = process.memoryUsage().rss;
    appendFileSync(
      metricsPath,
      `${JSON.stringify({ ts: Date.now(), cpuUs: cpu.user + cpu.system, rssBytes })}\n`,
    );
  });
}
