import { describe, expect, test } from 'bun:test';
import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import '@socket.io/bun-engine';
import { Socket } from '@socket.io/bun-engine/dist/socket.js';
import { z } from 'zod';

const ROOT = join(import.meta.dir, '..');
const PATCHED_VERSION = '0.1.2';

const RootPkgSchema = z.object({
  patchedDependencies: z.record(z.string(), z.string()).optional(),
});
const DepPkgSchema = z.object({ version: z.string() });

describe('@socket.io/bun-engine temporary debuglog patch', () => {
  test('guards against silently keeping the temporary patch after upgrading @socket.io/bun-engine', () => {
    const rootPkg = RootPkgSchema.parse(
      JSON.parse(readFileSync(join(ROOT, 'package.json'), 'utf8')),
    );
    const depPkg = DepPkgSchema.parse(
      JSON.parse(
        readFileSync(
          join(ROOT, 'node_modules/@socket.io/bun-engine/package.json'),
          'utf8',
        ),
      ),
    );

    // Temporary patch until an upstream @socket.io/bun-engine release avoids eager stringification
    // of binary packets in `Socket.sendPacket`. If the dependency version moves past 0.1.2, verify
    // whether upstream fixed it and remove the patch instead of carrying it forward blindly.
    expect(depPkg.version).toBe(PATCHED_VERSION);
    expect(
      rootPkg.patchedDependencies?.[`@socket.io/bun-engine@${PATCHED_VERSION}`],
    ).toBe(`patches/@socket.io%2Fbun-engine@${PATCHED_VERSION}.patch`);
  });

  test('does not stringify binary packet payloads in sendPacket when NODE_DEBUG is unset', () => {
    let stringified = false;
    const payload = Buffer.from([0x53, 0x57, 1, 0, 0, 0, 0, 4, 0xde, 0xad, 0xbe, 0xef]);
    const origToString = payload.toString.bind(payload);
    payload.toString = (...args: Parameters<Buffer['toString']>) => {
      stringified = true;
      return origToString(...args);
    };

    const flushed: Array<{ type: string; data: unknown }> = [];
    const writeBuffer: Array<{ type: string; data: unknown }> = [];
    const fakeSocket = {
      readyState: 'open',
      writeBuffer,
      emitReserved() {},
      flush() {
        flushed.push(...this.writeBuffer.splice(0));
      },
    };

    const sendPacket: unknown = Reflect.get(Socket.prototype, 'sendPacket');
    expect(typeof sendPacket).toBe('function');
    if (typeof sendPacket === 'function') {
      Reflect.apply(sendPacket, fakeSocket, ['message', payload]);
    }
    expect(flushed).toHaveLength(1);
    expect(flushed[0]?.data).toBe(payload);
    expect(stringified).toBe(false);
  });
});
