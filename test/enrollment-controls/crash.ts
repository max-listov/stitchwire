import { existsSync, readFileSync, unlinkSync } from 'node:fs';
import { join } from 'node:path';
import { EnrollmentNodeRequestSchema } from '../../packages/contracts/src/enrollment/request.ts';
import { fileDigest } from '../../packages/runtime/src/enrollment/artifact.ts';
import { runEnrollmentCrash } from '../enrollment-crash-runner.ts';
import { credentialsOf, refusalOf } from '../enrollment-results.ts';
import { enrollmentStand, startedBy } from '../enrollment-stand.ts';
import { checkSupervisor, mainPidOf, ownedUnit, systemdOf } from './systemd.ts';

export async function crashControls(
  binary: string,
  runner: string,
  check: (condition: unknown, label: string) => void,
) {
  const stand = await enrollmentStand({
    entry: binary,
    workerId: `crash-${crypto.randomUUID().slice(0, 8)}`,
  });
  unlinkSync(stand.worker.config);
  unlinkSync(join(stand.root, `${stand.request.nodeId}-fleet.json`));
  const request = EnrollmentNodeRequestSchema.parse({
    ...stand.request,
    supervisor: checkSupervisor({
      source: binary,
      destination: join(stand.root, 'installed/bin/stitchwire'),
      sha256: fileDigest(binary),
    }),
  });
  const { artifact } = systemdOf(request);
  const unit = ownedUnit(request);
  async function crash(operation: string, cut: string) {
    const file = join(stand.root, 'crash-request.json');
    stand.write(file, request);
    const result = await runEnrollmentCrash(runner, file, operation, cut);
    check(result.exitCode === 73, `abrupt child exit after ${cut}`);
  }
  /** A real kill: the operation ends the moment `reached` holds, wherever its writes are then. */
  async function killedWhile(reached: () => boolean) {
    const file = join(stand.root, 'killed-request.json');
    stand.write(file, request);
    const child = Bun.spawn(
      [...startedBy(binary), 'enroll', 'apply', '--request', file],
      { stdout: 'ignore', stderr: 'ignore' },
    );
    while (!reached() && child.exitCode === null) await Bun.sleep(1);
    check(child.exitCode === null, 'the installation is cut off before it ends');
    child.kill('SIGKILL');
    await child.exited;
  }
  const mainPid = () => mainPidOf(unit.name);
  try {
    check(!existsSync(request.config), 'fresh credential control starts without config');
    await crash('prepare', 'credential');
    const token = stand.config().brokers[0]?.token;
    check(
      token !== undefined && token !== 'worker-secret-token',
      'fresh token exists before receipt',
    );
    const prepared = (await stand.cli(request, 'prepare')).result;
    check(
      prepared.status === 'prepared' && stand.config().brokers[0]?.token === token,
      'fresh credential resumes without rotation',
    );
    const admission = {
      ...stand.admission,
      tokenSha256: credentialsOf(prepared)[0]?.sha256,
    };
    check(
      (await stand.cli(admission, 'apply')).result.status === 'admitted',
      'fresh crash node admitted',
    );
    await crash('apply', 'artifact');
    check(
      existsSync(artifact.destination) && !existsSync(unit.file),
      'real artifact installed before unit',
    );
    await killedWhile(() => existsSync(unit.file));
    check(existsSync(unit.file), 'an installation cut off halfway leaves its unit');
    await crash('apply', 'supervisor');
    const pid = await mainPid();
    check(Number(pid) > 0, 'an installation cut off halfway is finished by the next one');
    const result = (await stand.cli(request, 'apply')).result;
    check((await mainPid()) === pid, 'a finished service is not started again');
    check(
      result.status === 'ready' &&
        result.runtime.installation?.sha256 === artifact.sha256,
      `standalone artifact resumes real installation: ${refusalOf(result)?.code ?? 'ok'}`,
    );
    check(
      stand.config().brokers[0]?.token === token,
      'installation resume preserves fresh credential',
    );
    check(
      !readFileSync(
        `${request.config}.enrollment/${request.requestId}.json`,
        'utf8',
      ).includes(token ?? ''),
      'crash recovery journal contains no token',
    );
  } finally {
    await unit.remove();
    await stand.stop();
  }
}
