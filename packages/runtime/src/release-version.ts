import type { ProductBuild } from 'stitchkit/products';
import manifest from '../../../package.json' with { type: 'json' };

/** SemVer build metadata that `buildProgram` writes into a program built outside a release. */
declare const STITCHWIRE_BUILD: string | undefined;
/** Build origin (`development` or `release`) embedded by `buildProgram`. */
declare const STITCHWIRE_BUILD_KIND: ProductBuild['kind'] | undefined;

/** Runtime identity, independent of the local door and optional SDK. */
export const RELEASE_VERSION: string =
  typeof STITCHWIRE_BUILD === 'undefined'
    ? manifest.version
    : `${manifest.version}+${STITCHWIRE_BUILD}`;

/** A working-tree build always reports `development`, whatever `RELEASE_VERSION` says. */
export const BUILD_INFO: ProductBuild = {
  kind:
    typeof STITCHWIRE_BUILD_KIND === 'undefined' ? 'development' : STITCHWIRE_BUILD_KIND,
};
