import { DOOR } from '../../contracts/src/door/paths.ts';

/**
 * Every path this SDK can call, taken from the single route table shared with the door contracts.
 *
 * Importing only the route constants keeps the client entry free of `defineContract` and the root
 * `stitchkit` package while still keeping both sides locked to one definition.
 */
export { DOOR };

export type DoorPath = (typeof DOOR)[keyof typeof DOOR];

/** The long-lived NDJSON streaming endpoints on the local door. */
export const STREAMING_DOOR_PATHS: readonly string[] = [
  DOOR.stream,
  DOOR.subscribe,
  DOOR.state,
];
