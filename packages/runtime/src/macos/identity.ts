/**
 * What macOS knows the node's service by. The installed service, the app that is built for a release
 * and the program that moves one to the other name the same things, so they are spelled here once.
 */

/** The product, as in `StitchWire Service.app`. */
export const SERVICE_APP_NAME = 'StitchWire';
/** macOS keeps the Local Network permission by this identifier and the signing team: neither changes. */
export const SERVICE_BUNDLE_ID = 'com.stitchwire.app';
/** The launchd job that runs `stitchwire agent`. */
export const SERVICE_LABEL = 'com.stitchwire.agent';
/**
 * The team that signs the Bun its authors publish. The runtime is one file that Bun runs, so the
 * launcher in the service's app starts Bun and has to be told that it may. That Bun runs any script
 * this account can write: the app's rights are trusted exactly as far as the account itself.
 */
export const BUN_TEAM_ID = '7FRXF46ZSN';
