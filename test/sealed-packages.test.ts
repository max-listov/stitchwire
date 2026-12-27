import { expect, test } from 'bun:test';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { sealInstallableRelease } from 'stitchdevkit/release/installable';
import { sealedPackages } from '../scripts/npm-release.ts';
import { installer, RELEASE_FILES, release } from '../scripts/release/product.ts';

/** A sealed folder with the archives npm gets, each declaring what `declared` says of it. */
async function sealed<T>(
  declared: { runtime: string; client: string },
  run: (folder: string) => Promise<T>,
): Promise<T> {
  const folder = await mkdtemp(join(tmpdir(), 'wire-sealed-'));
  const archive = (name: string, version: string) =>
    new Bun.Archive(
      {
        'package/package.json': JSON.stringify({
          ...{ name, version },
          publishConfig: { access: 'public' },
        }),
      },
      { compress: 'gzip' },
    );
  try {
    await Bun.write(
      join(folder, RELEASE_FILES.runtimePackage),
      await archive('stitchwire', declared.runtime).bytes(),
    );
    await Bun.write(
      join(folder, RELEASE_FILES.clientPackage),
      await archive('@stitchwire/client', declared.client).bytes(),
    );
    for (const name of ['stitchwire-linux-x64', ...Object.values(RELEASE_FILES).slice(2)])
      await Bun.write(join(folder, name), name);
    await sealInstallableRelease({ folder, installer, release, partial: true });
    return await run(folder);
  } finally {
    await rm(folder, { recursive: true, force: true });
  }
}

const client = release.fields.client.version;

test('npm gets the two archives of a sealed release that name what they are published as', async () => {
  await sealed({ runtime: release.version, client }, async (folder) => {
    const { packages, signedWith, version } = await sealedPackages(folder, {
      unsigned: true,
    });
    expect({ signedWith, version }).toEqual({
      signedWith: [],
      version: release.version,
    });
    expect(packages.map((entry) => `${entry.name}@${entry.version}`)).toEqual([
      `stitchwire@${release.version}`,
      `@stitchwire/client@${client}`,
    ]);
    // The workflow passes no option: a folder without a signature is not a release there.
    await expect(sealedPackages(folder)).rejects.toThrow();
    await Bun.write(join(folder, RELEASE_FILES.clientPackage), 'another archive');
    await expect(sealedPackages(folder, { unsigned: true })).rejects.toThrow();
  });
});

test('an archive that names another version is not published', async () => {
  await sealed({ runtime: '0.0.1', client }, (folder) =>
    expect(sealedPackages(folder, { unsigned: true })).rejects.toThrow(
      `archive must declare stitchwire@${release.version}`,
    ),
  );
});
