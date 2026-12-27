/** What one machine does for `connectMachines`. Every step finds its own earlier work and goes on from it. */

import {
  type ConnectStepRequest,
  ConnectStepRequestSchema,
  type ConnectStepResult,
} from '../../../contracts/src/connect/step.ts';
import { firstIssue } from '../../../contracts/src/protocol/schema-parse.ts';
import { loadBrokerConfig } from '../config/io.ts';
import { admitNodes, brokerPort, ensureCertificate, keepAtBroker } from './broker.ts';
import { assertOurs, openedFor, standingOf } from './fleet.ts';
import { writeNode } from './node.ts';
import type { ConnectPlace } from './place.ts';
import { reachableUrl } from './reach.ts';
import { ConnectRefusal, connectFailure } from './refusal.ts';
import { assertAnswered, runAgent, runBroker } from './running.ts';
import { sign } from './sign.ts';

type Request<S extends ConnectStepRequest['step']> = Extract<
  ConnectStepRequest,
  { step: S }
>;

/** This machine as the broker of the fleet, and as its first node. */
async function host(
  place: ConnectPlace,
  request: Request<'host'>,
): Promise<ConnectStepResult> {
  const { name, trust } = request;
  assertOurs(place, name, trust);
  const opened = openedFor(name, request);
  const listening = await brokerPort(place);
  const certificate = ensureCertificate(place);
  const own = { id: name, url: `https://127.0.0.1:${listening.port}`, certificate };
  const { tokenSha256 } = await writeNode(place, request, opened, own);
  keepAtBroker(place, trust, opened);
  await admitNodes(place, trust, [{ id: name, tokenSha256 }], listening);
  await runBroker(place);
  const runtime = await runAgent(place);
  const addresses = place.addresses();
  return { step: 'host', port: listening.port, certificate, addresses, runtime };
}

async function join(
  place: ConnectPlace,
  request: Request<'join'>,
): Promise<ConnectStepResult> {
  assertOurs(place, request.name, request.trust);
  const opened = openedFor(request.name, request);
  const url = await reachableUrl(place, request.broker);
  const { id, certificate } = request.broker;
  const { tokenSha256 } = await writeNode(place, request, opened, {
    id,
    url,
    certificate,
  });
  return { step: 'join', url, tokenSha256 };
}

async function admit(
  place: ConnectPlace,
  request: Request<'admit'>,
): Promise<ConnectStepResult> {
  const { fleet } = loadBrokerConfig(place.files.brokerConfig);
  if (fleet === undefined)
    throw new ConnectRefusal('foreign-fleet', 'It runs a broker of another fleet.');
  assertOurs(place, request.name, fleet.trust);
  const taken = await admitNodes(place, fleet.trust, request.nodes);
  await runBroker(place);
  return { step: 'admit', taken };
}

async function perform(
  place: ConnectPlace,
  request: ConnectStepRequest,
): Promise<ConnectStepResult> {
  switch (request.step) {
    case 'look': {
      const { version, platform } = place;
      return { step: 'look', version, platform, standing: standingOf(place) };
    }
    case 'sign':
      return { step: 'sign', ...(await sign(place, request)) };
    case 'host':
      return host(place, request);
    case 'join':
      return join(place, request);
    case 'admit':
      return admit(place, request);
    case 'start':
      return { step: 'start', runtime: await runAgent(place) };
    case 'check':
      await assertAnswered(place, request.others);
      return { step: 'check' };
  }
}

export async function connectStep(
  value: unknown,
  place: () => ConnectPlace,
): Promise<ConnectStepResult> {
  try {
    const request = ConnectStepRequestSchema.safeParse(value);
    if (!request.success)
      throw new ConnectRefusal('invalid-request', firstIssue(request.error));
    const here = place();
    here.assertRunnable();
    return await perform(here, request.data);
  } catch (error) {
    return { step: 'refused', failure: connectFailure(error) };
  }
}
