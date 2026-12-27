import { join } from 'node:path';
import {
  type MacosCommandRunner,
  verifySignedBundle,
} from 'stitchkit/service-host/macos';
import { PROCESS_PRODUCT, type ServiceNames } from './identity.ts';

/** Who signed a release and what exactly, for the services that are installed from its folder. */
export function releaseSignature(
  release: string,
  names: ServiceNames,
  runner: MacosCommandRunner,
) {
  const app = join(release, `${names.app} Service.app`);
  const program = join(release, PROCESS_PRODUCT);
  let team: string | undefined;
  const cdHashOf = async (bundlePath: string, expectedBundleId: string) =>
    (await verifySignedBundle({ bundlePath, expectedBundleId, runner })).cdHash;
  return {
    app,
    program,
    /** The team of this release tells its own programs from a stranger's. */
    async teamIdentifier(): Promise<string> {
      team ??= (
        await verifySignedBundle({
          bundlePath: app,
          expectedBundleId: names.bundleId,
          runner,
        })
      ).teamIdentifier;
      return team;
    },
    /** Whether each installed copy holds what this release has. */
    async isInstalledAs(
      copies: readonly (readonly [ours: string, installed: string, id: string])[],
    ): Promise<boolean> {
      const same = await Promise.all(
        copies.map(async ([ours, installed, id]) => {
          // A damaged one has no signature to read, and is as good as another.
          const [wanted, found] = await Promise.all([
            cdHashOf(ours, id),
            cdHashOf(installed, id).catch(() => null),
          ]);
          return wanted === found;
        }),
      );
      return same.every(Boolean);
    },
  };
}
