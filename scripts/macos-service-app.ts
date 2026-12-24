#!/usr/bin/env bun
/**
 * Build the signed `StitchWire Service.app` from this checkout.
 *
 *   bun scripts/macos-service-app.ts --out <directory> [--identity <SHA-1>] [--version <X.Y.Z>]
 *   bun scripts/macos-service-app.ts --out-archive <file.tar.gz> [--notarize-profile <profile>] …
 *
 * It installs nothing: `stitchwire service install --app <directory>/StitchWire Service.app` does.
 * Signing needs a Developer ID Application certificate; there is no ad-hoc fallback, because macOS
 * keeps the Local Network permission by the signing team.
 */
import { resolve } from 'node:path';
import { parseArgs } from 'node:util';
import { createDefaultMacosCommandRunner } from 'stitchkit/service-host/macos';
import { packServiceApp } from './macos/archive.ts';
import { buildServiceApp } from './macos/service-app.ts';

if (process.platform !== 'darwin')
  throw new Error('macos-service-app.ts builds a macOS app and runs on macOS only');
const { values } = parseArgs({
  args: Bun.argv.slice(2),
  options: {
    out: { type: 'string' },
    'out-archive': { type: 'string' },
    'notarize-profile': { type: 'string' },
    identity: { type: 'string' },
    version: { type: 'string' },
  },
});
const { out, identity, version } = values;
const outArchive = values['out-archive'];
const notarizeProfile = values['notarize-profile'];
if ((out === undefined) === (outArchive === undefined))
  throw new Error('name either --out <directory> or --out-archive <file.tar.gz>');
if (outArchive !== undefined) {
  const packed = await packServiceApp({ identity, version, outArchive, notarizeProfile });
  console.log(JSON.stringify(packed, null, 2));
} else if (out !== undefined) {
  if (notarizeProfile !== undefined)
    throw new Error(
      '--notarize-profile goes with --out-archive: a release is what Apple checks',
    );
  const { appPath, signature } = await buildServiceApp(
    resolve(out),
    { identity, version, release: false },
    createDefaultMacosCommandRunner(),
  );
  const { cdHash, teamIdentifier } = signature;
  console.log(JSON.stringify({ app: appPath, cdHash, teamIdentifier }, null, 2));
}
