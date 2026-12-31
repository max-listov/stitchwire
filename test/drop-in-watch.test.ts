import { afterAll, describe, expect, spyOn, test } from 'bun:test';
import {
  chmodSync,
  mkdirSync,
  renameSync,
  rmSync,
  symlinkSync,
  writeFileSync,
} from 'node:fs';
import { join } from 'node:path';
import { dropInDirs } from '../packages/runtime/src/config/drop-in.ts';
import { watchDirectory } from '../packages/runtime/src/config/watch-directory.ts';
import { wireLogger } from '../packages/runtime/src/logger.ts';
import { ServiceDeclarer } from '../packages/runtime/src/node/service-declarations.ts';
import { TopicDeclarer } from '../packages/runtime/src/node/topic-declarations.ts';
import { caseDirs, nodeConfig } from './drop-in-fixture.ts';
import { until } from './support.ts';

const cases = caseDirs('wire-drop-in-watch-');
afterAll(cases.remove);
const workDir = cases.next;

function writeAtomic(path: string, content: string): void {
  const tmp = `${path}.tmp.${Math.random().toString(36).slice(2)}`;
  writeFileSync(tmp, content, { mode: 0o600 });
  renameSync(tmp, path);
}

function serviceDeclaration(root: string, name: string): string {
  const descriptorPath = join(root, `${name}.descriptor.json`);
  writeFileSync(
    descriptorPath,
    JSON.stringify({
      service: name,
      revision: 'r1',
      maxInflight: 4,
      operations: [
        {
          id: 'ping',
          path: '/ping',
          effect: 'read',
          limits: { requestBytes: 1024, responseBytes: 1024, timeoutMs: 2000 },
          response: { kind: 'unary' },
        },
      ],
    }),
    { mode: 0o600 },
  );
  return JSON.stringify({
    binding: {
      service: name,
      descriptorPath,
      socketPath: join(root, `${name}.sock`),
      endpointPath: '/invoke',
      maxInflight: 4,
      limits: { requestBytes: 1024, responseBytes: 1024, timeoutMs: 2000 },
    },
    callers: [{ caller: 'reader', scope: { kind: 'service-read' } }],
  });
}

describe('drop-in directories are watched by filesystem events with zero idle polling', () => {
  test('without services.d/ and events.d/ no poll is scheduled; creating services.d/ and a file delivers it immediately', async () => {
    const conf = workDir();
    const dirs = dropInDirs(nodeConfig, join(conf, 'node.json'));
    expect(dirs).toEqual({
      services: join(conf, 'services.d'),
      events: join(conf, 'events.d'),
    });
    const served: string[][] = [];
    const services = new ServiceDeclarer(
      'worker',
      nodeConfig.services,
      (policy) => served.push(policy.bindings.map((binding) => binding.service)),
      60_000,
      dirs.services,
    );
    const topics = new TopicDeclarer('worker', nodeConfig.events, 60_000, dirs.events);
    services.start();
    topics.start();
    try {
      expect(services.polling).toBe(false);
      expect(topics.polling).toBe(false);
      expect(services.watchingForDropIn).toBe(true);
      expect(topics.watchingForDropIn).toBe(true);

      await Bun.sleep(250);
      mkdirSync(join(conf, 'services.d'), { mode: 0o700 });
      writeAtomic(
        join(conf, 'services.d', 'alpha.json'),
        serviceDeclaration(conf, 'owner.alpha'),
      );
      expect(
        await until(() => served.some((list) => list.includes('owner.alpha')), 5_000),
      ).toBe(true);
      expect(services.polling).toBe(false);
      expect(services.watchingForDropIn).toBe(true);
      expect(topics.polling).toBe(false);
      expect(topics.watchingForDropIn).toBe(true);
    } finally {
      services.stop();
      topics.stop();
    }
    expect(services.watchingForDropIn).toBe(false);
  });

  test('a directory and file created immediately after start are found by the catch-up look, and no period follows', async () => {
    const conf = workDir();
    const dir = join(conf, 'events.d');
    const topics = new TopicDeclarer('worker', nodeConfig.events, 60_000, dir);
    topics.start();
    try {
      mkdirSync(dir, { mode: 0o700 });
      writeAtomic(
        join(dir, 'one.json'),
        JSON.stringify({ topics: { 'example.one': { delivery: 'ordered' } } }),
      );
      expect(
        await until(
          () => topics.snapshot().descriptors.some((entry) => entry.state === 'loaded'),
          5_000,
        ),
      ).toBe(true);
      expect(topics.polling).toBe(false);
    } finally {
      topics.stop();
    }
    const idle = new TopicDeclarer(
      'worker',
      nodeConfig.events,
      100,
      join(workDir(), 'events.d'),
    );
    idle.start();
    try {
      await Bun.sleep(400);
      expect(idle.polling).toBe(false);
      expect(idle.watchingForDropIn).toBe(true);
    } finally {
      idle.stop();
    }
  });

  test('controls: an existing directory is watched without a polling timer, none configured is neither polled nor watched', async () => {
    const conf = workDir();
    mkdirSync(join(conf, 'events.d'), { mode: 0o700 });
    const present = new TopicDeclarer(
      'worker',
      nodeConfig.events,
      60_000,
      dropInDirs(nodeConfig, join(conf, 'node.json')).events,
    );
    // Another configuration file name has no default drop-in directory at all.
    const none = new TopicDeclarer(
      'worker',
      nodeConfig.events,
      60_000,
      dropInDirs(nodeConfig, join(conf, 'worker.json')).events,
    );
    present.start();
    none.start();
    try {
      expect(present.polling).toBe(false);
      expect(present.watchingForDropIn).toBe(true);
      expect(none.polling).toBe(false);
      expect(none.watchingForDropIn).toBe(false);
    } finally {
      present.stop();
      none.stop();
    }
  });

  test('a missing parent, deleted directory, and recreated directory with atomic rename are all heard', async () => {
    const conf = workDir();
    const dir = join(conf, 'deep', 'events.d');
    const topics = new TopicDeclarer('worker', nodeConfig.events, 60_000, dir);
    topics.start();
    try {
      expect(topics.watchingForDropIn).toBe(true);
      mkdirSync(join(conf, 'deep'), { mode: 0o700 });
      await Bun.sleep(100);
      mkdirSync(dir, { mode: 0o700 });
      writeAtomic(
        join(dir, 'first.json'),
        JSON.stringify({ topics: { 'example.first': { delivery: 'ordered' } } }),
      );
      expect(
        await until(
          () =>
            topics
              .snapshot()
              .descriptors.some(
                (entry) => entry.path.endsWith('first.json') && entry.state === 'loaded',
              ),
          5_000,
        ),
      ).toBe(true);

      // Remove directory completely: declarations clear.
      rmSync(dir, { recursive: true });
      expect(await until(() => topics.snapshot().descriptors.length === 0, 5_000)).toBe(
        true,
      );

      // Recreate directory at the same path and place a new file via atomic rename.
      mkdirSync(dir, { mode: 0o700 });
      writeAtomic(
        join(dir, 'reborn.json'),
        JSON.stringify({ topics: { 'example.reborn': { delivery: 'ordered' } } }),
      );
      expect(
        await until(
          () =>
            topics
              .snapshot()
              .descriptors.some(
                (entry) => entry.path.endsWith('reborn.json') && entry.state === 'loaded',
              ),
          5_000,
        ),
      ).toBe(true);
      expect(topics.polling).toBe(false);
    } finally {
      topics.stop();
    }
  });

  test('a directory removed and made again at once is still heard, though it may keep the inode number', async () => {
    const dir = join(workDir(), 'services.d');
    mkdirSync(dir, { mode: 0o700 });
    let heard = 0;
    const stop = watchDirectory(dir, () => {
      heard += 1;
    });
    try {
      writeFileSync(join(dir, 'first.json'), '{}');
      expect(await until(() => heard > 0)).toBe(true);
      heard = 0;
      rmSync(dir, { recursive: true });
      mkdirSync(dir, { mode: 0o700 });
      expect(await until(() => heard > 0)).toBe(true);
      // The change of the directory itself may still be settling, so each look writes one more file and
      // only what is heard after the directory went quiet counts.
      let quietSince = heard;
      expect(
        await until(async () => {
          await Bun.sleep(400);
          const quiet = heard === quietSince;
          quietSince = heard;
          return quiet;
        }),
      ).toBe(true);
      writeFileSync(join(dir, 'second.json'), '{}');
      expect(await until(() => heard > quietSince)).toBe(true);
    } finally {
      stop();
    }
  });

  test('a watched ancestor that is removed is heard from its parent, and recreating services.d loads new files', async () => {
    const conf = workDir();
    const deep = join(conf, 'deep');
    mkdirSync(deep, { mode: 0o700 });
    const served: string[][] = [];
    const services = new ServiceDeclarer(
      'worker',
      nodeConfig.services,
      (policy) => served.push(policy.bindings.map((binding) => binding.service)),
      60_000,
      join(deep, 'services.d'),
    );
    services.start();
    try {
      expect(services.watchingForDropIn).toBe(true);
      await Bun.sleep(250);
      rmSync(deep, { recursive: true });
      await Bun.sleep(100);
      expect(services.watchingForDropIn).toBe(true);
      expect(services.polling).toBe(false);
      mkdirSync(join(deep, 'services.d'), { recursive: true, mode: 0o700 });
      writeAtomic(
        join(deep, 'services.d', 'beta.json'),
        serviceDeclaration(conf, 'owner.beta'),
      );
      expect(
        await until(() => served.some((list) => list.includes('owner.beta')), 5_000),
      ).toBe(true);
    } finally {
      services.stop();
    }
  });

  test('a regular file or broken symlink at the drop-in path wakes the watch and surfaces a refusal', async () => {
    for (const [label, create] of [
      ['regular-file', (path: string) => writeFileSync(path, 'not a dir')],
      [
        'broken-symlink',
        (path: string) => symlinkSync(join(path, '..', 'missing-target'), path),
      ],
    ] as const) {
      const conf = workDir();
      const target = join(conf, 'services.d');
      const services = new ServiceDeclarer(
        'worker',
        nodeConfig.services,
        () => {},
        60_000,
        target,
      );
      services.start();
      try {
        expect(services.watchingForDropIn).toBe(true);
        expect(services.polling).toBe(false);
        await Bun.sleep(250);
        create(target);
        expect(
          await until(
            () =>
              services
                .snapshot()
                .descriptors.some(
                  (entry) => entry.path === target && entry.state === 'invalid',
                ),
            5_000,
          ),
        ).toBe(true);
        expect(services.watchingForDropIn, label).toBe(true);
        expect(services.polling, label).toBe(false);
      } finally {
        services.stop();
      }
    }
  });

  // Search-only (0100) lets the scan see the directory missing while `fs.watch` of the parent is
  // refused for want of read access. Root needs no read access, so it cannot be made to fail this way.
  test.skipIf(process.getuid?.() === 0)(
    'a watch that cannot be armed logs once and recovers once permissions are restored',
    async () => {
      const conf = workDir();
      const locked = join(conf, 'locked');
      mkdirSync(locked, { mode: 0o700 });
      const logged = spyOn(wireLogger, 'error');
      const topics = new TopicDeclarer(
        'worker',
        nodeConfig.events,
        50,
        join(locked, 'events.d'),
      );
      chmodSync(locked, 0o100);
      try {
        topics.start();
        const refusals = () =>
          logged.mock.calls.filter(([message]) =>
            String(message).includes('cannot watch declaration source'),
          );
        expect(await until(() => refusals().length >= 1, 5_000)).toBe(true);
        expect(refusals()).toHaveLength(1);
        chmodSync(locked, 0o700);
        mkdirSync(join(locked, 'events.d'), { mode: 0o700 });
        writeAtomic(
          join(locked, 'events.d', 'recovered.json'),
          JSON.stringify({ topics: { 'example.recovered': { delivery: 'ordered' } } }),
        );
        expect(
          await until(
            () =>
              topics
                .snapshot()
                .descriptors.some(
                  (entry) =>
                    entry.path.endsWith('recovered.json') && entry.state === 'loaded',
                ),
            5_000,
          ),
        ).toBe(true);
        expect(topics.polling).toBe(false);
      } finally {
        chmodSync(locked, 0o700);
        topics.stop();
        logged.mockRestore();
      }
    },
  );
});
