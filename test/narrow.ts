import { z } from 'zod';

/**
 * Checked reads for tests. A cast tells the compiler what a value is and tells the reader nothing
 * when it is not: the assertion after it then fails on `undefined`. Each helper here proves the shape
 * first and names what came instead.
 */

const FieldsSchema = z.record(z.string(), z.unknown());
const SequencedSchema = z.looseObject({ seq: z.number() });

/** The value as an instance of `type`; anything else fails with the value it was. */
export function instanceOf<T>(
  type: abstract new (...args: never[]) => T,
  value: unknown,
): T {
  if (value instanceof type) return value;
  throw new Error(`expected ${type.name}, got ${Bun.inspect(value)}`, { cause: value });
}

/** The value itself, once it is known to be there. */
export function present<T>(value: T | null | undefined): T {
  if (value === undefined || value === null)
    throw new Error(`expected a value, got ${value}`);
  return value;
}

/** An object's fields, unread: each one is `unknown` until the test looks at it. */
export function fieldsOf(value: unknown): Record<string, unknown> {
  return FieldsSchema.parse(value);
}

/** The sequence number of a delivered frame. */
export function seqOf(value: unknown): number {
  return SequencedSchema.parse(value).seq;
}
