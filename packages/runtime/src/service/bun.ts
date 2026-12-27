import { existsSync } from 'node:fs';
import { join } from 'node:path';

/** Names, in the environment of the service, the Bun for commands that are Bun scripts. */
export const SERVICE_BUN = 'STITCHWIRE_BUN';

/** Links that stay when Bun is updated, in the order they are looked for. */
export const bunPlaces = (home: string): string[] => [
  join(home, '.bun/bin/bun'),
  '/opt/homebrew/bin/bun',
  '/usr/local/bin/bun',
];

/**
 * The Bun a service names for its commands, or nothing on a machine without one: the service itself is
 * a compiled program and needs none. One that is named already stays, and `PATH` is asked last,
 * because it depends on who runs the installation: another answer would restart the service.
 */
export function serviceBun(home: string, named?: string): Record<string, string> {
  const found = [named, ...bunPlaces(home), Bun.which('bun') ?? undefined].find(
    (path) => path !== undefined && existsSync(path),
  );
  return found === undefined ? {} : { [SERVICE_BUN]: found };
}
