import { readFile } from 'node:fs/promises';
import { basename, dirname, join } from 'node:path';
import { gunzipSync } from 'node:zlib';
import { listDiagnosticJournalFiles } from 'stitchkit/application/diagnostic-journal';
import { errnoOf } from '../packages/local-client/src/errno.ts';

/** One file of a journal: where it is, what it takes on the disk and what was written to it. */
export interface JournalFile {
  readonly file: string;
  readonly storedBytes: number;
  readonly content: Buffer;
}

/** How many times a listing may be overtaken: each generation changes its name once per rotation. */
const LISTINGS = 100;

/**
 * Every file of a journal, oldest first and the active one last, whichever form each has.
 *
 * Generations are compressed in the background, so a plain file that was listed can be an archive
 * by the time it is read. The listing is then taken again: a file that is really gone is missing
 * from the next one and shows in the assertion of the caller.
 */
export async function readJournalFiles(path: string): Promise<JournalFile[]> {
  for (let attempt = 1; ; attempt += 1) {
    // The listing resolves symlinks in the directory; a test compares with the path it chose.
    const files = (await listDiagnosticJournalFiles(path)).map((file) =>
      join(dirname(path), basename(file)),
    );
    try {
      return await Promise.all(
        files.map(async (file) => {
          const stored = await readFile(file);
          const content = file.endsWith('.gz') ? gunzipSync(stored) : stored;
          return { file, storedBytes: stored.byteLength, content };
        }),
      );
    } catch (error) {
      if (errnoOf(error) !== 'ENOENT' || attempt === LISTINGS) throw error;
    }
  }
}

/** The rolled generations alone, newest first, as an operator counts them. */
export async function readGenerations(path: string): Promise<JournalFile[]> {
  return (await readJournalFiles(path)).filter(({ file }) => file !== path).reverse();
}
