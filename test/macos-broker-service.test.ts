import { afterEach, beforeEach, describe, expect, test } from 'bun:test';
import { existsSync, statSync } from 'node:fs';
import { join } from 'node:path';
import { readLaunchdPlist } from 'stitchkit/service-host';
import { createBrokerService } from '../packages/runtime/src/macos/broker-service.ts';
import { macosServiceStand } from './macos-service-stand.ts';

describe.if(process.platform === 'darwin')('the broker as a macOS service', () => {
  let s: ReturnType<typeof macosServiceStand>;
  beforeEach(() => {
    s = macosServiceStand();
  });
  afterEach(() => s.close());

  const label = 'com.stitchwire.broker';
  const config = () => join(s.home, '.config/stitchwire/broker.json');
  const program = () =>
    join(s.home, `.local/libexec/${label}.programs/stitchwire-broker`);
  const service = (version = '1.0.0', answers: string | null = version) =>
    createBrokerService({
      ...{ version, config: config(), home: s.home, release: s.released(version) },
      stateDir: join(s.home, 'state'),
      read: async () => {
        if (s.mac.job === undefined || answers === null)
          throw new Error('nobody answers');
        return { version: answers, connected: null };
      },
      // As for the agent: long enough for a loaded machine, short enough where nobody answers.
      readyTimeoutMs: 1_000,
      ...{ runner: s.mac.runner, adapter: s.mac.launchd },
    });

  test('it runs under launchd from a file of its own name, without the rights of the app', async () => {
    expect(await service().status()).toMatchObject({ installed: false, running: false });
    expect(await service().install()).toMatchObject({ action: 'installed' });
    const job = await readLaunchdPlist({
      path: join(s.home, 'Library/LaunchAgents', `${label}.plist`),
    });
    expect(job).toMatchObject({
      Label: label,
      ProgramArguments: [program(), 'broker', '--config', config()],
      ProcessType: 'Interactive',
      Umask: 0o077,
    });
    expect(service().program).toBe(program());
    expect(statSync(program()).mode & 0o111).not.toBe(0);
    expect(await service().install()).toMatchObject({ action: 'unchanged' });
    expect(await service().isCurrent()).toBe(true);
    expect(await service('1.1.0').isCurrent()).toBe(false);
  });

  test('a new release that does not answer gives way to the one before', async () => {
    await service().install();
    await expect(service('1.1.0', null).install()).rejects.toThrow();
    expect(await service().isCurrent()).toBe(true);
    expect(await service().status()).toMatchObject({ installed: true, running: true });
    expect(await service().uninstall()).toBe(true);
    expect(await service().status()).toMatchObject({ installed: false });
    expect(existsSync(program())).toBe(false);
  });
});
