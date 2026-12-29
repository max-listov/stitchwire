import { join } from 'node:path';
import { run } from './run.ts';

/**
 * An application that takes the Swift client from the installed npm package, built by SwiftPM. Only a
 * Mac has the system frameworks it uses; elsewhere the check says that it did not run.
 */
export async function proveSwift(scratch: string, installed: string): Promise<void> {
  if (process.platform !== 'darwin') {
    console.log('swift: NOT CHECKED, the Swift client builds on macOS only');
    return;
  }
  const consumer = join(scratch, 'swift-consumer');
  await Bun.write(
    join(consumer, 'Package.swift'),
    `// swift-tools-version: 6.0
import PackageDescription
let package = Package(
    name: "Consumer", platforms: [.macOS(.v14)],
    dependencies: [.package(name: "StitchWire", path: ${JSON.stringify(join(installed, 'swift'))})],
    targets: [.executableTarget(name: "Consumer", dependencies: ["StitchWire"])])
`,
  );
  await Bun.write(
    join(consumer, 'Sources/Consumer/main.swift'),
    `import StitchWire
do { _ = try WirePairing(link: "nothing") } catch WireError.notAPairingLink { print("read") }
`,
  );
  await run(['swift', 'build'], consumer);
  if ((await run([join(consumer, '.build/debug/Consumer')], consumer)).trim() !== 'read')
    throw new Error(
      'The Swift client of the package did not refuse a text that is no link',
    );
  console.log('swift: an application built with the packed Swift client');
}
