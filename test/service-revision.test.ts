/**
 * Which revision of a service answers. A caller names the one it was built with, or leaves it out and
 * is answered by the one that stands. Two machines that disagree on the revision are driven through a
 * broker, and each act that passes without a revision is paired with the same act refused with one.
 */

import { afterAll, beforeAll, expect, test } from 'bun:test';
import { ServiceDescriptorSchema } from '../packages/contracts/src/service/policy-schema.ts';
import {
  createServiceFetch,
  WireServiceError,
} from '../packages/local-client/src/service.ts';
import { deviceStand, LONG_TEXT } from './device-stand.ts';

let stand: Awaited<ReturnType<typeof deviceStand>>;
beforeAll(async () => {
  stand = await deviceStand();
});
afterAll(() => stand.stop());

/** The caller's side of `owner.board`, as another build of it: other limits and one operation more. */
function otherBuild(revision?: 'exact' | 'any') {
  const [first, ...rest] = stand.boardDescriptor.operations;
  if (first === undefined) throw new Error('the stand declares operations');
  const descriptor = ServiceDescriptorSchema.parse({
    ...stand.boardDescriptor,
    revision: 'r6',
    operations: [
      { ...first, limits: { ...first.limits, timeoutMs: 30_000 } },
      ...rest,
      { ...first, id: 'retired', path: '/retired' },
    ],
  });
  const fetchOwner = createServiceFetch(stand.rackWire, {
    to: 'desk',
    baseUrl: 'http://owner.invalid',
    descriptor,
    ...(revision === undefined ? {} : { revision }),
  });
  return (path: string, signal?: AbortSignal) =>
    fetchOwner(`http://owner.invalid/${path}`, {
      method: 'POST',
      body: '{}',
      ...(signal === undefined ? {} : { signal }),
    });
}

async function refusalOf(answer: Promise<Response>) {
  try {
    await (await answer).text();
  } catch (error) {
    if (error instanceof WireServiceError) return error.outcome;
    throw error;
  }
  throw new Error('the call was answered');
}

test('a call that names another revision is refused, and one that names none is answered', async () => {
  const before = stand.calls.length;
  for (const exact of [otherBuild(), otherBuild('exact')])
    expect(await refusalOf(exact('text'))).toMatchObject({
      code: 'unsupported',
      delivery: 'not-dispatched',
    });
  expect(stand.calls.length).toBe(before);

  // The caller's own limit is longer than the one that stands: the wait is shortened, not refused.
  const answer = await otherBuild('any')('text');
  expect(answer.status).toBe(200);
  expect(await answer.json()).toEqual({ text: LONG_TEXT });
  expect(stand.calls.at(-1)).toMatchObject({ caller: 'rack', device: false });
});

test('a wait longer than the limit is still refused of a caller that names the revision', async () => {
  const call = {
    to: 'desk',
    service: 'owner.board',
    operation: 'text',
    payload: '{}',
    timeoutMs: 30_000,
  };
  const named = await stand.rackWire.invokeService({ ...call, revision: 'r7' });
  expect(named.outcome).toMatchObject({ status: 'failure', code: 'invalid-request' });
  const unnamed = await stand.rackWire.invokeService(call);
  expect(unnamed.outcome).toMatchObject({ status: 'response', httpStatus: 200 });
});

test('a stream opens the same way', async () => {
  expect(await refusalOf(otherBuild()('ticks'))).toMatchObject({
    delivery: 'not-dispatched',
  });
  const abort = new AbortController();
  const { body } = await otherBuild('any')('ticks', abort.signal);
  if (body === null) throw new Error('a stream has a body');
  const reader = body.pipeThrough(new TextDecoderStream()).getReader();
  let text = '';
  while (!text.includes('{"tick":2}')) {
    const next = await reader.read();
    if (next.done) throw new Error('the stream ended early');
    text += next.value;
  }
  expect(text.startsWith('{"tick":0}\n{"tick":1}\n')).toBe(true);
  abort.abort();
});

test('leaving the revision out opens nothing more: grants and operations hold', async () => {
  const before = stand.calls.length;
  expect(await refusalOf(otherBuild('any')('retired'))).toMatchObject({
    code: 'unsupported',
    delivery: 'not-dispatched',
  });
  // `rack` may read; a write is granted by name only.
  expect(await refusalOf(otherBuild('any')('rename'))).toMatchObject({
    code: 'denied',
    delivery: 'not-dispatched',
  });
  expect(stand.calls.length).toBe(before);
});
