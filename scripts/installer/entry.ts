import { processEnv } from './env.ts';
import { runInstallerMain } from './main.ts';

const exitCode = await runInstallerMain(process.argv.slice(2), processEnv);
process.exit(exitCode);
