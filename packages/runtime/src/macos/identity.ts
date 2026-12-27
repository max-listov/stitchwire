/**
 * What macOS knows the node's service by. The installed service, the app and the program that are built
 * for a release and the code that moves one to the other name the same things, so they are spelled here
 * once.
 */

import { join, relative } from 'node:path';
import { programFolders } from 'stitchkit/program';
import { SERVICE_BUN } from '../service/bun.ts';

/** The product, as in `StitchWire Service.app`. */
export const SERVICE_APP_NAME = 'StitchWire';
/** macOS keeps the Local Network permission by this identifier and the signing team: neither changes. */
export const SERVICE_BUNDLE_ID = 'com.stitchwire.app';
/** The launchd job that runs the agent. */
export const SERVICE_LABEL = 'com.stitchwire.agent';
/** The launchd job that runs a broker, on a Mac that has one. */
const BROKER_LABEL = 'com.stitchwire.broker';
/**
 * What the program of the service is signed as. Never the identifier of the app: whoever starts the
 * program by its file would get the rights macOS keeps for the app.
 */
export const SERVICE_PROGRAM_ID = 'com.stitchwire.app.program';
/**
 * macOS shows a process by the name of its file: every process of the service starts with this, and the
 * program of a release has it alone.
 */
export const PROCESS_PRODUCT = 'stitchwire';
/** The one node configuration the service reads, in the home directory of the account. */
const SERVICE_CONFIG = relative(
  '/',
  join(
    programFolders({ name: PROCESS_PRODUCT, kind: 'user', root: '/' }).config,
    'node.json',
  ),
);
/** Names the state directory of the node when it is not the usual one. */
export const SERVICE_STATE_DIR = 'STITCHWIRE_STATE_DIR';
/**
 * What the signed launcher takes from the launchd job that starts it. Every program of the account can
 * write such a job, and what the launcher starts has the rights of the app. So the command is this one
 * alone, and no variable here names a program the service starts with those rights.
 */
export const SERVICE_LAUNCH = {
  commands: [['agent', '--config', { home: SERVICE_CONFIG }]],
  variables: [SERVICE_BUN, SERVICE_STATE_DIR],
} as const;
/** The team that signs the Bun its authors publish: releases up to 0.67 ran the agent through it. */
export const BUN_TEAM_ID = '7FRXF46ZSN';

/** One service of a Mac. A trial beside the installed one differs in every name. */
export type ServiceNames = {
  app: string;
  bundleId: string;
  programId: string;
  label: string;
  brokerLabel: string;
};
export const SERVICE_NAMES: ServiceNames = {
  app: SERVICE_APP_NAME,
  bundleId: SERVICE_BUNDLE_ID,
  programId: SERVICE_PROGRAM_ID,
  label: SERVICE_LABEL,
  brokerLabel: BROKER_LABEL,
};
