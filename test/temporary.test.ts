import { expect, test } from 'bun:test';
import { existsSync, statSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { temporaryFile } from './temporary.ts';

test('test files have a private directory and reject parent traversal', () => {
  const file = temporaryFile('owned');
  expect(statSync(dirname(file)).mode & 0o777).toBe(0o700);
  if (!process.getuid) throw new Error('Unix identity required');
  expect(statSync(dirname(file)).uid).toBe(process.getuid());
  for (const name of ['', '.', '..', '../foreign', '/tmp/foreign'])
    expect(() => temporaryFile(name)).toThrow('basename');
});

test('independent test processes cannot reuse another run and clean only their own files', async () => {
  const retained = temporaryFile('retained');
  await Bun.write(retained, 'owned by parent');
  const launch = async () => {
    const child = Bun.spawn(
      [
        process.execPath,
        '-e',
        `import { temporaryFile } from ${JSON.stringify(import.meta.resolve('./temporary.ts'))};
       const file = temporaryFile('same-name'); await Bun.write(file, 'owned'); console.log(file);`,
      ],
      { stdout: 'pipe', stderr: 'pipe' },
    );
    const file = (await new Response(child.stdout).text()).trim();
    expect(await child.exited).toBe(0);
    expect(file).not.toBe('');
    expect(existsSync(dirname(file))).toBe(false);
    return file;
  };
  const [first, second] = await Promise.all([launch(), launch()]);
  expect(first).not.toBe(second);
  expect(await Bun.file(retained).text()).toBe('owned by parent');
});

test('a test process leaves no directory behind', async () => {
  const written = temporaryFile('written');
  const probe = temporaryFile('leaves-nothing.test.ts');
  await Bun.write(
    probe,
    `import { test } from 'bun:test';
     import { temporaryFile } from ${JSON.stringify(import.meta.resolve('./temporary.ts'))};
     test('writes', async () => {
       const file = temporaryFile('same-name');
       await Bun.write(file, 'owned');
       await Bun.write(${JSON.stringify(written)}, file);
     });`,
  );
  const child = Bun.spawn([process.execPath, 'test', probe], {
    cwd: join(import.meta.dir, '..'),
    stdout: 'ignore',
    stderr: 'ignore',
  });
  expect(await child.exited).toBe(0);
  const file = await Bun.file(written).text();
  expect(file).not.toBe('');
  expect(existsSync(dirname(file))).toBe(false);
});
