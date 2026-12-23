export interface BunTestReceipt {
  pass: number;
  skip: number;
  fail: number;
  assertions: number;
}

/**
 * Matches Bun's test runner summary block using horizontal whitespace only (`[ \t]*`) and explicit
 * line breaks (`\r?\n`) so unexpected lines (such as `N todo` or `N error`) cannot be bridged
 * across newlines. The optional `skip` line accounts for platform-gated skips while preserving
 * strict line ordering (`pass` -> optional `skip` -> `fail` -> `expect() calls`).
 */
const BUN_TEST_SUMMARY =
  /(?:^|\r?\n)[ \t]*(\d+) pass\r?\n(?:[ \t]*(\d+) skip\r?\n)?[ \t]*(\d+) fail\r?\n[ \t]*(\d+) expect\(\) calls(?=\r?\n|$)/g;

/**
 * Detects a Bun-shaped summary block appearing after the last valid match (for example, a real
 * final summary containing `todo` or `error` lines, or a truncated summary) so an earlier fake
 * passing summary emitted by a test cannot spoof a clean receipt.
 */
const TRAILING_SUMMARY_BLOCK =
  /(?:^|\r?\n)[ \t]*\d+ pass\r?\n[ \t]*\d+ (?:skip|todo|fail|errors?|expect\(\) calls)(?=\r?\n|$)/;

/**
 * Parse and validate the final Bun test summary block from combined command output.
 *
 * Fails closed unless the final summary block reports zero failures, at least one passing test,
 * and at least one assertion, with no unexpected summary lines (such as `error` or `todo`).
 */
export function parseBunTestReceipt(output: string): BunTestReceipt {
  let lastMatch: RegExpExecArray | undefined;
  for (const entry of output.matchAll(BUN_TEST_SUMMARY)) {
    lastMatch = entry;
  }
  if (!lastMatch) {
    throw new Error('Missing successful full-test receipt');
  }

  const tail = output.slice((lastMatch.index ?? 0) + lastMatch[0].length);
  if (TRAILING_SUMMARY_BLOCK.test(tail)) {
    throw new Error(
      'Missing successful full-test receipt: trailing unmatched test summary',
    );
  }

  const passRaw = lastMatch[1];
  const skipRaw = lastMatch[2];
  const failRaw = lastMatch[3];
  const assertionsRaw = lastMatch[4];
  if (passRaw === undefined || failRaw === undefined || assertionsRaw === undefined) {
    throw new Error('Missing successful full-test receipt');
  }

  const pass = Number(passRaw);
  const skip = skipRaw === undefined ? 0 : Number(skipRaw);
  const fail = Number(failRaw);
  const assertions = Number(assertionsRaw);

  if (!Number.isSafeInteger(fail) || fail !== 0) {
    throw new Error(`Missing successful full-test receipt: ${fail} failed test(s)`);
  }
  if (!Number.isSafeInteger(pass) || pass <= 0) {
    throw new Error(
      `Missing successful full-test receipt: expected at least 1 passing test, got ${pass}`,
    );
  }
  if (!Number.isSafeInteger(skip) || skip < 0) {
    throw new Error(
      `Missing successful full-test receipt: invalid skipped test count ${skip}`,
    );
  }
  if (!Number.isSafeInteger(assertions) || assertions <= 0) {
    throw new Error(
      `Missing successful full-test receipt: expected at least 1 expect() call, got ${assertions}`,
    );
  }

  return { pass, skip, fail, assertions };
}
