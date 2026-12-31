import { join } from 'node:path';
import { buildClientPackage } from 'stitchkit/files/packaging';
import manifest from '../../packages/client/package.json' with { type: 'json' };
import { root } from './run.ts';

/** Re-export only the installed contracts. The SDK stays external until StitchKit's browser build. */
export async function proveBrowserContracts(
  scratch: string,
  stitchkit: string,
  zod: string,
) {
  const entry = join(scratch, 'contracts.ts');
  const tsconfig = join(scratch, 'tsconfig.json');
  await Bun.write(entry, "export * from '@stitchwire/client/contracts';\n");
  await Bun.write(
    tsconfig,
    JSON.stringify({
      compilerOptions: { target: 'ES2022', module: 'Preserve', strict: true, types: [] },
      files: ['contracts.ts'],
    }),
  );
  const stitchkitPeer = stitchkit.startsWith('file:')
    ? (await Bun.file(join(scratch, 'node_modules/stitchkit/package.json')).json())
        .version
    : stitchkit;
  const result = await buildClientPackage({
    name: 'wire-contracts-consumer',
    version: '0.0.0',
    entries: { '.': entry },
    tsconfig,
    outDir: join(scratch, 'proof'),
    executables: { tsc: join(root, 'node_modules/.bin/tsc') },
    peerDependencies: {
      [manifest.name]: manifest.version,
      stitchkit: stitchkitPeer,
      zod,
    },
    forbiddenModules: ['stitchkit', 'stitchdevkit', 'bun:sqlite'],
    proof: {
      browserEntries: ['.'],
      exports: {
        '.': [
          'brokerHealthUrl',
          'isTopicAuthorized',
          'ServiceDeclarationSchema',
          'MAX_EVENT_BYTES',
          'SERVICE_MAX_RESPONSE_BYTES',
        ],
      },
    },
  });
  if (result.proof.browser?.entries[0] !== '.')
    throw new Error('Missing browser proof for contracts');
  console.log(
    JSON.stringify({
      entry: '@stitchwire/client/contracts',
      browser: result.proof.browser,
      exports: result.exports['.']?.length,
      peers: result.proof.externals,
    }),
  );
}
