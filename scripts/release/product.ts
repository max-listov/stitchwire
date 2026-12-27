/**
 * StitchWire as DevKit releases and installs it (`devkit installable`): the one description its
 * `install.sh`, its manifest, its proof and its publication are made from.
 */

import type {
  InstallableReleaseDeclaration,
  ProductInstallerDeclaration,
} from 'stitchdevkit/release/installable';
import clientManifest from '../../packages/client/package.json' with { type: 'json' };
import { product } from '../../packages/client/src/product.ts';
import { LOCAL_API_VERSION } from '../../packages/contracts/src/door/common.ts';
import { PROCESS_PRODUCT } from '../../packages/runtime/src/macos/identity.ts';
import { RELEASE_VERSION } from '../../packages/runtime/src/release-version.ts';
import { SYSTEMS } from './program.ts';

export { product };

export const installer = {
  product,
  systems: [...SYSTEMS],
  settle: ['service', 'settle'],
  darwin: {
    program: 'stitchwire-{system}.tar.gz',
    entry: PROCESS_PRODUCT,
    // Releases up to 0.67 know no `settle`. After a failed first move their service is in its place again,
    // and this confirms that it runs.
    settleEarlier: ['service', 'install'],
  },
  linux: { program: 'stitchwire-{system}' },
} satisfies ProductInstallerDeclaration;

/** What a release holds beside the programs and `install.sh`. */
export const RELEASE_FILES = {
  runtimePackage: `stitchwire-${RELEASE_VERSION}.tgz`,
  clientPackage: `stitchwire-client-${clientManifest.version}.tgz`,
  license: 'LICENSE',
  notices: 'THIRD_PARTY_NOTICES.txt',
  inventory: 'dependency-inventory.json',
} as const;

const asset = (name: string, kind: string) => ({
  name,
  kind,
  platform: 'any',
  arch: 'any',
});

export const release = {
  version: RELEASE_VERSION,
  assets: [
    asset(RELEASE_FILES.runtimePackage, 'runtime-package'),
    asset(RELEASE_FILES.clientPackage, 'client'),
    asset(RELEASE_FILES.license, 'license'),
    asset(RELEASE_FILES.notices, 'third-party-notices'),
    asset(RELEASE_FILES.inventory, 'dependency-inventory'),
  ],
  fields: {
    client: {
      package: clientManifest.name,
      version: clientManifest.version,
      file: RELEASE_FILES.clientPackage,
      localDoor: LOCAL_API_VERSION,
    },
    /** Always true, and stated rather than computed: a rollback restores every machine or none. */
    flagDay: true,
  },
} satisfies InstallableReleaseDeclaration;
