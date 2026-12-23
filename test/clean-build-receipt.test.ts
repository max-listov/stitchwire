import { expect, test } from 'bun:test';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { parseBunTestReceipt } from '../scripts/clean-build-receipt.ts';

async function runBunTest(testFile: string): Promise<{ code: number; output: string }> {
  const child = Bun.spawn([process.execPath, 'test', testFile], {
    stdout: 'pipe',
    stderr: 'pipe',
  });
  const [code, stdout, stderr] = await Promise.all([
    child.exited,
    new Response(child.stdout).text(),
    new Response(child.stderr).text(),
  ]);
  // Mirror `scripts/check-clean-build.ts` stream combination (`stdout\nstderr`).
  return { code, output: `${stdout}\n${stderr}` };
}

test('parses clean Bun summaries with zero skips and platform-gated skips', () => {
  expect(parseBunTestReceipt('\n 1014 pass\n 0 fail\n 9800 expect() calls\n')).toEqual({
    pass: 1014,
    skip: 0,
    fail: 0,
    assertions: 9800,
  });

  expect(
    parseBunTestReceipt('\n 1013 pass\n 1 skip\n 0 fail\n 9743 expect() calls\n'),
  ).toEqual({
    pass: 1013,
    skip: 1,
    fail: 0,
    assertions: 9743,
  });

  expect(
    parseBunTestReceipt('\n 1007 pass\n 7 skip\n 0 fail\n 9400 expect() calls\n'),
  ).toEqual({
    pass: 1007,
    skip: 7,
    fail: 0,
    assertions: 9400,
  });

  // Summary anchored directly at start-of-string and end-of-string with tabs.
  expect(
    parseBunTestReceipt('\t12 pass\n\t2 skip\n\t0 fail\n\t34 expect() calls'),
  ).toEqual({
    pass: 12,
    skip: 2,
    fail: 0,
    assertions: 34,
  });
});

test('handles CRLF line endings and takes the final summary when earlier output contains noise', () => {
  const output = [
    'bun test v1.4.5',
    'fake test stdout trying to spoof the summary:',
    ' 999 pass',
    ' 0 fail',
    ' 9999 expect() calls',
    'real test output continues...',
    ' 1013 pass',
    ' 1 skip',
    ' 0 fail',
    ' 9743 expect() calls',
    'Ran 1014 tests across 85 files. [12.34s]',
  ].join('\r\n');

  expect(parseBunTestReceipt(output)).toEqual({
    pass: 1013,
    skip: 1,
    fail: 0,
    assertions: 9743,
  });

  // Adjacent summaries without a blank separator still resolve to the last summary.
  const adjacent = [
    ' 5 pass',
    ' 0 fail',
    ' 5 expect() calls',
    ' 10 pass',
    ' 2 skip',
    ' 0 fail',
    ' 25 expect() calls',
  ].join('\n');
  expect(parseBunTestReceipt(adjacent)).toEqual({
    pass: 10,
    skip: 2,
    fail: 0,
    assertions: 25,
  });
});

test('fails closed on failing counts, missing or truncated summaries, and zero work', () => {
  const rejected = [
    // Real failures with 0 skips and with skips > 0.
    '\n 1014 pass\n 1 fail\n 9800 expect() calls\n',
    '\n 1013 pass\n 1 skip\n 2 fail\n 9743 expect() calls\n',
    // Missing or incomplete summaries.
    '',
    'all checks finished without running tests\n',
    '\n 1014 pass\n',
    '\n 1014 pass\n 1 skip\n',
    '\n 1014 pass\n 9800 expect() calls\n',
    '\n 1014 pass\n 0 fail\n',
    // Blank line between summary lines must never be bridged across newlines.
    '\n 1014 pass\n\n 0 fail\n 9800 expect() calls\n',
    // Extra tokens on summary lines.
    '\nprefix 1014 pass\n 0 fail\n 9800 expect() calls\n',
    '\n 1014 pass extra\n 0 fail\n 9800 expect() calls\n',
    '\n 1014 pass\n 0 fail\n 9800 expect() calls extra\n',
    // Zero passing tests or zero assertions.
    '\n 0 pass\n 0 fail\n 1 expect() calls\n',
    '\n 0 pass\n 3 skip\n 0 fail\n 1 expect() calls\n',
    '\n 1014 pass\n 0 fail\n 0 expect() calls\n',
    '\n 1013 pass\n 1 skip\n 0 fail\n 0 expect() calls\n',
  ];

  for (const sample of rejected) {
    expect(() => parseBunTestReceipt(sample)).toThrow(
      'Missing successful full-test receipt',
    );
  }
});

test('fails closed on error or todo summary lines and spoofed earlier passing summaries', () => {
  const rejected = [
    // Unexpected `todo` or `error` lines interleaved anywhere in the summary block.
    '\n 10 pass\n 1 todo\n 0 fail\n 10 expect() calls\n',
    '\n 10 pass\n 1 skip\n 1 todo\n 0 fail\n 10 expect() calls\n',
    '\n 10 pass\n 1 error\n 0 fail\n 10 expect() calls\n',
    '\n 10 pass\n 0 fail\n 1 error\n 10 expect() calls\n',
    '\n 10 pass\n 1 skip\n 0 fail\n 2 errors\n 10 expect() calls\n',
    // Fake earlier passing summary followed by a real failing summary.
    [
      ' 50 pass',
      ' 0 fail',
      ' 100 expect() calls',
      'real run failed:',
      ' 10 pass',
      ' 1 fail',
      ' 11 expect() calls',
    ].join('\n'),
    // Fake earlier passing summary followed by a real failing summary with skips.
    [
      ' 50 pass',
      ' 0 fail',
      ' 100 expect() calls',
      ' 10 pass',
      ' 1 skip',
      ' 1 fail',
      ' 11 expect() calls',
    ].join('\n'),
    // Fake earlier passing summary followed by a real summary containing `todo` or `error`.
    [
      ' 50 pass',
      ' 0 fail',
      ' 100 expect() calls',
      ' 10 pass',
      ' 1 todo',
      ' 0 fail',
      ' 10 expect() calls',
    ].join('\n'),
    [
      ' 50 pass',
      ' 0 fail',
      ' 100 expect() calls',
      ' 10 pass',
      ' 0 fail',
      ' 1 error',
      ' 10 expect() calls',
    ].join('\n'),
  ];

  for (const sample of rejected) {
    expect(() => parseBunTestReceipt(sample)).toThrow(
      'Missing successful full-test receipt',
    );
  }
});

test('parses live bun test output with skips, without skips, and rejects a live failure', async () => {
  const root = mkdtempSync(join(tmpdir(), 'stitchwire-clean-receipt-'));
  try {
    const withSkip = join(root, 'with-skip.test.ts');
    writeFileSync(
      withSkip,
      [
        "import { expect, test } from 'bun:test';",
        "test('passes', () => { expect(1).toBe(1); });",
        "test.skip('platform-only skip', () => { expect(1).toBe(2); });",
        '',
      ].join('\n'),
    );
    const skipRun = await runBunTest(withSkip);
    expect(skipRun.code).toBe(0);
    expect(parseBunTestReceipt(skipRun.output)).toEqual({
      pass: 1,
      skip: 1,
      fail: 0,
      assertions: 1,
    });

    const withoutSkip = join(root, 'without-skip.test.ts');
    writeFileSync(
      withoutSkip,
      [
        "import { expect, test } from 'bun:test';",
        "test('passes', () => { expect(2).toBe(2); });",
        '',
      ].join('\n'),
    );
    const passRun = await runBunTest(withoutSkip);
    expect(passRun.code).toBe(0);
    expect(parseBunTestReceipt(passRun.output)).toEqual({
      pass: 1,
      skip: 0,
      fail: 0,
      assertions: 1,
    });

    const failing = join(root, 'failing.test.ts');
    writeFileSync(
      failing,
      [
        "import { expect, test } from 'bun:test';",
        "test('passes', () => { expect(1).toBe(1); });",
        "test('fails', () => { expect(1).toBe(2); });",
        '',
      ].join('\n'),
    );
    const failRun = await runBunTest(failing);
    expect(failRun.code).not.toBe(0);
    expect(() => parseBunTestReceipt(failRun.output)).toThrow('1 failed test(s)');

    const withTodo = join(root, 'with-todo.test.ts');
    writeFileSync(
      withTodo,
      [
        "import { expect, test } from 'bun:test';",
        "test('passes', () => { expect(1).toBe(1); });",
        "test.todo('unfinished', () => { expect(1).toBe(2); });",
        '',
      ].join('\n'),
    );
    const todoRun = await runBunTest(withTodo);
    expect(todoRun.code).toBe(0);
    expect(() => parseBunTestReceipt(todoRun.output)).toThrow(
      'Missing successful full-test receipt',
    );
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});
