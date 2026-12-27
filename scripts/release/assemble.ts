#!/usr/bin/env bun
/**
 * Put the files of a release into one flat folder, ready for `devkit installable seal`.
 *
 *   bun scripts/release/assemble.ts --out <folder> [--system <system>]… [--release [--identity <SHA-1>]]
 *   bun scripts/release/assemble.ts --out <folder> [--system <system>]… --build <metadata>
 *
 * `--system` builds for the named systems alone, which `seal --partial` takes: a build for one's own
 * machines and for a proof. A program for a Mac is built and signed on a Mac. With `--release` it gets
 * Apple's timestamp and the plain icon, and Apple notarizes it before it is packed.
 *
 * The npm archives and the dependency inventory come from `dist`, where their own checks have left them.
 * The notices name what the programs of this folder are really made of.
 *
 * `--build` makes the programs alone, and each calls itself `<version>+<metadata>`: a build of the tree for
 * one's own machines, which `install.sh` puts over that release and which the release replaces again.
 */

import { copyFile, mkdir, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { homedir, tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { parseArgs } from 'node:util';
import { notarizeRelease, releaseLicenses } from 'stitchdevkit/release/installable';
import { product } from '../../packages/client/src/product.ts';
import { SEMVER } from '../../packages/contracts/src/protocol/release.ts';
import { processEnv } from '../../packages/local-client/src/env.ts';
import { buildMacosRelease, packFolder } from './macos.ts';
import { RELEASE_FILES } from './product.ts';
import { buildProgram, isMacos, SYSTEMS, type System } from './program.ts';

const ROOT = resolve(import.meta.dir, '../..');
type ReleaseFile = (typeof RELEASE_FILES)[keyof typeof RELEASE_FILES];
const SOURCES: Record<Exclude<ReleaseFile, typeof RELEASE_FILES.notices>, string> = {
  [RELEASE_FILES.runtimePackage]: 'dist/runtime-package',
  [RELEASE_FILES.clientPackage]: 'dist/client',
  [RELEASE_FILES.license]: '.',
  [RELEASE_FILES.inventory]: 'dist',
};

/** Every program has a Bun inside, so the license of that Bun goes with it. */
async function bunLicense(): Promise<string> {
  const url = `https://raw.githubusercontent.com/oven-sh/bun/bun-v${Bun.version}/LICENSE.md`;
  const response = await fetch(url, { signal: AbortSignal.timeout(30_000) });
  if (!response.ok)
    throw new Error(`the license of Bun: ${url} answers ${response.status}`);
  return response.text();
}

type AssembleOptions = {
  out: string;
  systems: readonly System[];
  release: boolean;
  identity?: string;
  build?: string;
  say?: (line: string) => void;
};

type Inputs = readonly string[];

async function writeNotices(out: string, inputs: Inputs): Promise<void> {
  const [own, bun] = await Promise.all([
    readFile(join(ROOT, RELEASE_FILES.license), 'utf8'),
    bunLicense(),
  ]);
  const text = await releaseLicenses({
    ...{ root: ROOT, inputs, product: { title: 'StitchWire (MIT)', text: own } },
    bun: { version: Bun.version, text: bun },
  });
  await writeFile(join(out, RELEASE_FILES.notices), text);
}

async function assembleMac(system: System, options: AssembleOptions): Promise<Inputs> {
  const { out, release, identity, build } = options;
  // `.noindex` keeps Spotlight from offering the intermediate app as an installed one.
  const work = await mkdtemp(join(tmpdir(), 'stitchwire-release-'));
  try {
    const folder = join(work, 'macos.noindex');
    const built = await buildMacosRelease(folder, {
      ...{ system, release },
      ...(identity && { identity }),
      ...(build && { build }),
    });
    if (release)
      await notarizeRelease({
        ...{ id: product.id, paths: [built.app, built.program] },
        ...{ environment: processEnv, home: homedir() },
      });
    await packFolder(folder, join(out, `stitchwire-${system}.tar.gz`));
    return built.inputs;
  } finally {
    await rm(work, { recursive: true, force: true });
  }
}

/** The folder must not exist: what an earlier build left there would be sealed into this one. */
async function assemble(options: AssembleOptions): Promise<void> {
  const { out, systems, build, say = () => {} } = options;
  if (process.platform !== 'darwin' && systems.some(isMacos))
    throw new Error(
      'the program of a Mac is built and signed on a Mac: name --system linux-…',
    );
  await mkdir(out, { recursive: false });
  if (build === undefined)
    await Promise.all(
      Object.entries(SOURCES).map(([name, from]) =>
        copyFile(join(ROOT, from, name), join(out, name)),
      ),
    );
  // Together: a build mostly waits for the disk and the signature.
  const inputs = await Promise.all(
    systems.map(async (system) => {
      const files = isMacos(system)
        ? await assembleMac(system, options)
        : (
            await buildProgram({
              ...{ system, release: options.release },
              ...(build && { build }),
              outputPath: join(out, `stitchwire-${system}`),
            })
          ).inputs;
      say(`${system} is built`);
      return files;
    }),
  );
  if (build === undefined) await writeNotices(out, [...new Set(inputs.flat())]);
}

if (import.meta.main) {
  const { values } = parseArgs({
    args: Bun.argv.slice(2),
    options: {
      out: { type: 'string' },
      system: { type: 'string', multiple: true },
      release: { type: 'boolean', default: false },
      identity: { type: 'string' },
      build: { type: 'string' },
    },
  });
  if (values.out === undefined) throw new Error('name the folder with --out');
  const { build } = values;
  if (build !== undefined && (values.release || !SEMVER.test(`0.0.0+${build}`)))
    throw new Error(
      '--build takes SemVer build metadata such as dev.1, and a release has none',
    );
  const systems = (values.system ?? SYSTEMS).map((name) => {
    const system = SYSTEMS.find((known) => known === name);
    if (system === undefined)
      throw new Error(`there is no program for ${name}: ${SYSTEMS.join(', ')}`);
    return system;
  });
  const out = resolve(values.out);
  // Bun writes module paths relative to the current directory: from here none is of this machine.
  process.chdir(ROOT);
  await assemble({
    ...{ out, systems, release: values.release, say: console.log },
    ...(values.identity && { identity: values.identity }),
    ...(build && { build }),
  });
}
