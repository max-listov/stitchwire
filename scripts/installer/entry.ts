import { runInstallerMain } from './main.ts';

const exitCode = await runInstallerMain(process.argv.slice(2), process.env);
process.exit(exitCode);
