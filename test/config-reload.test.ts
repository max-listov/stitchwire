import { afterAll, expect, spyOn, test } from 'bun:test';
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { z } from 'zod';
import { startReloaded } from '../packages/runtime/src/cli/reloaded.ts';
import { until } from './support.ts';

const RevisionSchema = z.object({ revision: z.number() });

const text = new TextDecoder();

/**
 * A running half of the wire runs the configuration file as it is now.
 *
 * An owner's installer that adds a descriptor path, and the fleet bundle that rewrites a table, both
 * change the file under a running process; neither should need someone to restart the service. And
 * the two ways a change must NOT restart anything hold as well: a file that does not load, and a
 * file rewritten with the bytes already running.
 */

const root = mkdtempSync(join(tmpdir(), 'wire-config-reload-'));
afterAll(() => rmSync(root, { recursive: true, force: true }));

test('a changed file that loads is run in place; broken or identical bytes change nothing', async () => {
  const path = join(root, 'config.json');
  writeFileSync(path, JSON.stringify({ revision: 1 }));
  const started: number[] = [];
  const stopped: number[] = [];
  const load = (bytes: Uint8Array): { revision: number } => {
    const value = JSON.parse(text.decode(bytes));
    if (typeof value.revision !== 'number') throw new Error('revision is required');
    return value;
  };
  const running = await startReloaded({
    what: 'test',
    path,
    load,
    start: (config) => {
      started.push(config.revision);
      return { stop: async () => void stopped.push(config.revision) };
    },
    watchMs: 100,
  });

  writeFileSync(path, JSON.stringify({ revision: 2 }));
  expect(await until(() => started.includes(2), 3_000)).toBe(true);
  expect(stopped).toEqual([1]);
  expect(running.status().reloads).toBe(1);

  // The same bytes again, a file that does not parse, and one that parses but does not load.
  writeFileSync(path, JSON.stringify({ revision: 2 }));
  // Absence: each must change nothing over several watch periods, so the clock is the instrument.
  await Bun.sleep(400);
  writeFileSync(path, '{ not json');
  await Bun.sleep(400);
  writeFileSync(path, JSON.stringify({ revision: 'three' }));
  await Bun.sleep(400);
  expect(started).toEqual([1, 2]);
  expect(running.status().reloads).toBe(1);

  // An explicit request with nothing new on disk is not a restart either.
  writeFileSync(path, JSON.stringify({ revision: 2 }));
  await running.triggerReload();
  expect(running.status().reloads).toBe(1);

  writeFileSync(path, JSON.stringify({ revision: 3 }));
  expect(await until(() => started.includes(3), 3_000)).toBe(true);
  await running.shutdown();
  expect(stopped).toEqual([1, 2, 3]);
});

test('a file that cannot be read is refused once, and the running configuration stays', async () => {
  const path = join(root, 'unreadable.json');
  writeFileSync(path, JSON.stringify({ revision: 1 }));
  const started: number[] = [];
  const errors = spyOn(console, 'error').mockImplementation(() => {});
  try {
    const running = await startReloaded({
      what: 'test',
      path,
      load: (bytes) => RevisionSchema.parse(JSON.parse(text.decode(bytes))),
      start: (config) => {
        started.push(config.revision);
        return { stop: async () => {} };
      },
      watchMs: 60_000,
    });
    // A directory where the file was: the reader refuses it before a byte is read.
    rmSync(path);
    mkdirSync(path);
    for (let pass = 0; pass < 3; pass++) await running.triggerReload();
    const refusals = errors.mock.calls
      .map(([line]) => String(line))
      .filter((line) => line.includes('refused'));
    expect(refusals).toHaveLength(1);
    expect(refusals[0]).toContain('Not a regular file');
    expect([started, running.status().reloads]).toEqual([[1], 0]);
    // Positive control: a readable new edition at the same path is run.
    rmSync(path, { recursive: true });
    writeFileSync(path, JSON.stringify({ revision: 2 }));
    await running.triggerReload();
    expect([started, running.status().reloads]).toEqual([[1, 2], 1]);
    await running.shutdown();
  } finally {
    errors.mockRestore();
  }
});

test('a replacement during load hashes the same bytes it parsed instead of triggering a spurious reload', async () => {
  const path = join(root, 'concurrent-replace.json');
  writeFileSync(path, JSON.stringify({ revision: 1 }));
  const started: number[] = [];
  let replacedOnStart = false;
  let replacedOnReload = false;
  const running = await startReloaded({
    what: 'test',
    path,
    load: (bytes) => {
      const value = RevisionSchema.parse(JSON.parse(text.decode(bytes)));
      // Overwrite the file while `load` is running: a second read inside `load` would run the new
      // edition while `loaded` kept the old digest, causing a spurious reload on an unchanged file.
      if (value.revision === 1 && !replacedOnStart) {
        replacedOnStart = true;
        writeFileSync(path, JSON.stringify({ revision: 2 }));
      } else if (value.revision === 2 && !replacedOnReload) {
        replacedOnReload = true;
        writeFileSync(path, JSON.stringify({ revision: 3 }));
      }
      return value;
    },
    start: (config) => {
      started.push(config.revision);
      return { stop: async () => {} };
    },
    watchMs: 60_000,
  });
  // Initial start parsed revision 1 (from its single snapshot), NOT revision 2.
  expect([started, running.status().reloads]).toEqual([[1], 0]);
  // Next reload picks up revision 2 (written during initial load), then revision 3 (written during reload 1).
  await running.triggerReload();
  expect([started, running.status().reloads]).toEqual([[1, 2], 1]);
  await running.triggerReload();
  expect([started, running.status().reloads]).toEqual([[1, 2, 3], 2]);
  // Once the file stops changing, another reload does nothing.
  await running.triggerReload();
  expect([started, running.status().reloads]).toEqual([[1, 2, 3], 2]);
  await running.shutdown();
});

test('a file that does not load at the start is the failure of the start, in its own words', async () => {
  const path = join(root, 'broken-at-start.json');
  writeFileSync(path, JSON.stringify({ revision: 'one' }));
  const errors = spyOn(console, 'error').mockImplementation(() => {});
  try {
    await expect(
      startReloaded({
        ...{ what: 'test', path },
        load: () => {
          throw new Error('revision is not a number');
        },
        start: () => ({ stop: async () => {} }),
      }),
    ).rejects.toThrow(/^revision is not a number$/);
    expect(errors).not.toHaveBeenCalled();
  } finally {
    errors.mockRestore();
  }
});

test('a half that fails to stop is replaced all the same, and later editions still run', async () => {
  const path = join(root, 'stop-fails.json');
  writeFileSync(path, JSON.stringify({ revision: 1 }));
  const started: number[] = [];
  const running = await startReloaded({
    what: 'test',
    path,
    load: (bytes) => RevisionSchema.parse(JSON.parse(text.decode(bytes))),
    start: ({ revision }) => {
      started.push(revision);
      return {
        stop: async () => {
          if (revision === 1) throw new Error('stop failed');
        },
      };
    },
    watchMs: 60_000,
  });
  for (const revision of [2, 3]) {
    writeFileSync(path, JSON.stringify({ revision }));
    await running.triggerReload();
  }
  expect([started, running.status().reloads]).toEqual([[1, 2, 3], 2]);
  await running.shutdown();
});

test('a configuration that loads and does not start gives way to the one that ran', async () => {
  const path = join(root, 'start-fails.json');
  writeFileSync(path, JSON.stringify({ revision: 1 }));
  const started: number[] = [];
  const running = await startReloaded({
    what: 'test',
    path,
    load: (bytes) => RevisionSchema.parse(JSON.parse(text.decode(bytes))),
    start: ({ revision }) => {
      if (revision === 2) throw new Error('the port is taken');
      started.push(revision);
      return { stop: async () => {} };
    },
    watchMs: 60_000,
  });
  writeFileSync(path, JSON.stringify({ revision: 2 }));
  await running.triggerReload();
  // The same edition is not tried again on every look.
  await running.triggerReload();
  expect([started, running.status().hasActiveHandle]).toEqual([[1, 1], true]);
  writeFileSync(path, JSON.stringify({ revision: 3 }));
  await running.triggerReload();
  expect(started).toEqual([1, 1, 3]);
  await running.shutdown();
});
