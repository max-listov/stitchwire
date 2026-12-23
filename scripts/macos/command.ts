import type {
  MacosCommandOptions,
  MacosCommandRunner,
} from 'stitchkit/service-host/macos';

/** Run a macOS utility and return its output; a non-zero exit is an error that carries what it printed. */
export async function runCommand(
  runner: MacosCommandRunner,
  executable: string,
  args: readonly string[],
  options?: MacosCommandOptions,
): Promise<string> {
  const result = await runner.runCommand(executable, args, options);
  if (result.exitCode !== 0) {
    const detail = result.stderr.trim() || result.stdout.trim() || 'no output';
    throw new Error(
      `${executable} ${args[0] ?? ''} failed (exit ${result.exitCode}): ${detail}`,
    );
  }
  return result.stdout;
}
