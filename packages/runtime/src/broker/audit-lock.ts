import { hostname } from 'node:os';
import { readDiagnosticJournalLockDiagnosis } from 'stitchkit/application';
import { probeProcessOwner } from 'stitchkit/process';

/** Report the framework's evidence without treating PID presence as owner identity. */
export async function describeLock(
  path: string,
  lockPath: string,
  error: unknown,
): Promise<string> {
  const diagnosis = readDiagnosticJournalLockDiagnosis(error);
  const removal = `Preserve ${lockPath} and verify the recorded process identity and all writers before an operator removes a proven abandoned lock.`;
  if (diagnosis === undefined) {
    return `journal ${path} is locked by ${lockPath}, and the refusal carried no diagnosis — nothing about the holder was established. ${removal}`;
  }
  const { attribution, liveness, identity, owner } = diagnosis;
  if (owner === null) {
    return `journal ${path} is locked by ${lockPath}, whose owner record could not be read — nothing about the holder was established. ${removal}`;
  }
  const recorded = `the record names pid ${owner.pid}, acquiredAt ${owner.acquiredAt}`;
  if (attribution === 'this-machine') {
    if (identity === 'matched' && liveness === 'alive') {
      return `journal ${path} is locked by this machine's confirmed live owner — ${recorded}; boot and process-start identity match. Do not remove ${lockPath} while this writer is active.`;
    }
    if (identity === 'unavailable') {
      return `journal ${path} is locked by this machine's record — ${recorded}; process identity is unavailable, so ownership and safe reclamation are unknown. ${removal}`;
    }
    return liveness === 'alive'
      ? `journal ${path} is locked by this machine's record — ${recorded}; a process with this PID answers a liveness probe, which alone does not confirm the recorded owner. ${removal}`
      : `journal ${path} is locked by this machine's record — ${recorded}; liveness is "${liveness}". This refusal does not establish a live owner. ${removal}`;
  }
  if (attribution === 'another-machine') {
    return `journal ${path} is locked by another machine's record — ${recorded} under host name "${owner.host}", machine ${owner.machine ?? 'unrecorded'}. Its process was not probed and cannot be from here; whether this is a stale lock is unknown. ${removal}`;
  }
  // A record may belong to a renamed local host. This probe only describes the
  // local process table; it never authorizes lock reclamation.
  return `journal ${path} is locked by a record this machine cannot attribute to anyone — ${recorded} under host name "${owner.host}". This host reports its name as "${hostname()}". ${await describeLocalPid(owner.pid)} ${removal}`;
}

async function describeLocalPid(pid: number): Promise<string> {
  // A process that has exited and was never reaped still answers a signal; StitchKit calls it gone.
  const { liveness } = await probeProcessOwner(pid, undefined);
  switch (liveness) {
    case 'gone':
      return `No process with pid ${pid} runs on this machine; the recorded machine's identity must still be established.`;
    case 'alive':
      return `A process with pid ${pid} does run on this machine, though nothing ties it to this lock.`;
    case 'not-probed':
      return `Whether pid ${pid} still runs here could not be determined.`;
  }
}
