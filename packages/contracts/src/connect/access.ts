import { z } from 'zod';
import { CommandProfileSchema, StreamProfileSchema } from '../node/profiles.ts';
import { CommandNameSchema } from '../protocol/identity.ts';
import { StreamProfileNameSchema } from '../protocol/stream.ts';
import { ServiceNamespaceSchema } from '../service/declaration.ts';

const IN_HOME = /^~\//;

/** The same path on every machine: absolute, or in the home directory of its account. */
const PlacedPathSchema = z
  .string()
  .max(1024)
  .regex(/^(~?)\/[^\0]*$/, "a path is absolute or starts with '~/'");

/** The path on a machine with this home directory. */
export const placed = (path: string, home: string): string =>
  path.replace(IN_HOME, () => `${home}/`);

/**
 * A profile as a node keeps it, except that its program may stand in the home directory of an account
 * nobody has named yet. The rest is held to the rule of the node configuration here already, so a
 * mistake is refused before the first machine is touched.
 */
function placedProfile<
  T extends typeof CommandProfileSchema | typeof StreamProfileSchema,
>(profile: T) {
  return z.custom<z.input<T>>().superRefine((value, ctx) => {
    const parsed = z.looseObject({ bin: PlacedPathSchema }).safeParse(value);
    const checked = parsed.success
      ? profile.safeParse({ ...parsed.data, bin: placed(parsed.data.bin, '') })
      : parsed;
    for (const issue of checked.error?.issues ?? [])
      ctx.addIssue({ code: 'custom', path: issue.path, message: issue.message });
  });
}

/**
 * What an application needs between the machines of one person. It holds for every pair in both
 * directions, because every one of them is that person's. It is only ever added: what another
 * application was given, and what the machine had, stays.
 */
export const ConnectAccessSchema = z.strictObject({
  /** Commands each machine runs for the others. */
  commands: z.record(CommandNameSchema, placedProfile(CommandProfileSchema)).default({}),
  /** Streams each machine serves to the others. */
  streams: z
    .record(StreamProfileNameSchema, placedProfile(StreamProfileSchema))
    .default({}),
  /** Prefixes of the services an application declares itself, with who may call them. */
  serviceNamespaces: z.array(ServiceNamespaceSchema).max(16).default([]),
  /** Service declarations the application writes on each machine, now or later. */
  serviceDeclarations: z.array(PlacedPathSchema).max(16).default([]),
});
export type ConnectAccess = z.infer<typeof ConnectAccessSchema>;
