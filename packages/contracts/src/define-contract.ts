import { createContractFactory } from 'stitchkit';

/**
 * Every contract of the wire's own doors is declared here-bound: its scope is written out, and an
 * endpoint is served over HTTP only unless it says otherwise. `public` is the framework's word for
 * "no application role": who may use a door is decided by its socket, its broker token or its grant.
 */
export const { defineContract } = createContractFactory<'public'>().configure({
  toolExposure: { default: ['HTTP'] },
});
