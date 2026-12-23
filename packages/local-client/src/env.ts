/** The process environment, read here and nowhere else in the SDK; every reader takes it as a value. */
export const processEnv: Readonly<Record<string, string | undefined>> = process.env;
