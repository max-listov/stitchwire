/**
 * The process environment, read here and nowhere else in the installer. It is built into one script
 * that imports only `node:*` and this folder, so it cannot take the SDK's reading of the same thing.
 */
export const processEnv: Readonly<Record<string, string | undefined>> = process.env;
