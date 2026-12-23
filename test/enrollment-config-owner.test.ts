import { afterAll, describe, expect, test } from 'bun:test';
import { type ChildProcess, spawn, spawnSync } from 'node:child_process';
import {
  chmodSync,
  chownSync,
  copyFileSync,
  lstatSync,
  mkdirSync,
  mkdtempSync,
  readdirSync,
  readFileSync,
  realpathSync,
  rmSync,
  statSync,
  symlinkSync,
  unlinkSync,
  writeFileSync,
} from 'node:fs';
import { dirname, join, resolve } from 'node:path';
import { LocalStatusSchema } from '../packages/contracts/src/door/status.ts';
import type { EnrollmentNodeRequest } from '../packages/contracts/src/enrollment/request.ts';
import type { FleetNodeTables } from '../packages/contracts/src/fleet/bundle.ts';
import {
  MAX_DECLARED_SERVICES,
  parseServiceDeclaration,
  SERVICE_MAX_DECLARATION_BYTES,
} from '../packages/contracts/src/service/declaration.ts';
import { errnoOf } from '../packages/local-client/src/errno.ts';
import { startBroker } from '../packages/runtime/src/broker/runtime.ts';
import { BrokerConfigSchema } from '../packages/runtime/src/config/broker.ts';
import {
  dropInOwner,
  readDeclarationSetSync,
  scanDropInFiles,
} from '../packages/runtime/src/config/drop-in.ts';
import { loadNodeConfig, sha256 } from '../packages/runtime/src/config/io.ts';
import { NodeConfigSchema } from '../packages/runtime/src/config/node.ts';
import { writePrivateText } from '../packages/runtime/src/config/private-file.ts';
import { attachOwner, checkOwner } from '../packages/runtime/src/enrollment/bindings.ts';
import {
  EnrollmentError,
  failureOf,
} from '../packages/runtime/src/enrollment/failure.ts';
import { writePrivate } from '../packages/runtime/src/enrollment/files.ts';
import { enrollmentRoot } from '../packages/runtime/src/enrollment/journal.ts';
import { executeEnrollment } from '../packages/runtime/src/enrollment/operation.ts';
import { OwnersLedger } from '../packages/runtime/src/enrollment/owners.ts';
import { openBundle, tablesFor } from '../packages/runtime/src/fleet/bundle.ts';
import { privateFile, service } from './drop-in-fixture.ts';
import { SCENARIO_CEILING_MS } from './enrollment-scenarios/registry.ts';
import { enrollmentStand } from './enrollment-stand.ts';
import { instanceOf } from './narrow.ts';
import { freePort, PROCESS_START_CEILING_MS, until } from './support.ts';

const unitRoot = realpathSync(mkdtempSync('/tmp/wire-config-owner-'));
afterAll(() => rmSync(unitRoot, { recursive: true, force: true }));

let caseCounter = 0;
function nextCaseDir(): string {
  const dir = join(unitRoot, `case-${++caseCounter}`);
  mkdirSync(dir, { recursive: true, mode: 0o700 });
  return dir;
}

function captureError(fn: () => void): unknown {
  try {
    fn();
  } catch (error) {
    return error;
  }
  throw new Error('expected call to throw');
}

function tmpFilesIn(dir: string): string[] {
  return readdirSync(dir).filter((name) => name.endsWith('.tmp'));
}

/**
 * Arrange for newly created files inside `dir` to inherit a different GID than `file` when the
 * host supports it (macOS `/tmp` inherits GID 0 while primary GID differs; Linux with multiple
 * groups inherits a setgid directory's group). This exercises the real `fchownSync` branch as a
 * non-root user without mocks.
 */
function arrangeDistinctParentGid(
  dir: string,
  file: string,
): { uid: number; gid: number; parentDiffers: boolean } | null {
  const uid = process.getuid?.();
  const gid = process.getgid?.();
  if (uid === undefined || gid === undefined) return null;
  if (statSync(dir).gid !== gid) {
    chownSync(file, uid, gid);
    return { uid, gid, parentDiffers: true };
  }
  const otherGid = process.getgroups?.().find((candidate) => candidate !== gid);
  if (otherGid !== undefined) {
    chownSync(dir, uid, otherGid);
    chmodSync(dir, 0o2700);
    chownSync(file, uid, gid);
    return { uid, gid, parentDiffers: true };
  }
  return { uid, gid, parentDiffers: false };
}

function resolveNobodyIds(): { uid: number; gid: number } {
  const parseId = (flag: '-u' | '-g'): number => {
    const out = spawnSync('id', [flag, 'nobody'], { encoding: 'utf8' });
    const trimmed = out.stdout?.trim() ?? '';
    return out.status === 0 && /^\d+$/.test(trimmed) ? Number(trimmed) : 65534;
  };
  return { uid: parseId('-u'), gid: parseId('-g') };
}

function readAsUser(path: string, uid: number, gid: number) {
  return spawnSync('/bin/sh', ['-c', 'cat "$1"', '_', path], {
    uid,
    gid,
    encoding: 'utf8',
  });
}

const isNonRoot = typeof process.getuid === 'function' && process.getuid() !== 0;
const isLinuxRoot =
  process.platform === 'linux' &&
  typeof process.getuid === 'function' &&
  process.getuid() === 0;

describe('atomic private enrollment file ownership preservation', () => {
  test.if(isNonRoot)(
    'real OS EPERM leaves existing node.json untouched with zero .tmp leftovers and maps to permission-denied',
    () => {
      const dir = nextCaseDir();
      const configPath = join(dir, 'node.json');
      const initialText = `${JSON.stringify({ nodeId: 'worker', revision: 1 }, null, 2)}\n`;
      writeFileSync(configPath, initialText, { mode: 0o600 });
      chmodSync(configPath, 0o600);

      const beforeBytes = readFileSync(configPath);
      const beforeStat = lstatSync(configPath);
      expect(beforeStat.mode & 0o777).toBe(0o600);

      const thrown = captureError(() =>
        writePrivateText(configPath, '{"changed":true}\n', { uid: 0, gid: 0 }),
      );
      expect(errnoOf(thrown)).toBe('EPERM');
      expect(failureOf(thrown, 'configuration')).toMatchObject({
        code: 'permission-denied',
        phase: 'configuration',
        systemCode: 'EPERM',
      });

      expect(tmpFilesIn(dir)).toEqual([]);
      expect(readdirSync(dir)).toEqual(['node.json']);

      const afterStat = lstatSync(configPath);
      expect(afterStat.ino).toBe(beforeStat.ino);
      expect(afterStat.mode & 0o777).toBe(0o600);
      expect(afterStat.uid).toBe(beforeStat.uid);
      expect(afterStat.gid).toBe(beforeStat.gid);
      expect(readFileSync(configPath)).toEqual(beforeBytes);

      // Absent target with unreachable owner also fails with EPERM and leaves no staging file.
      const absentPath = join(dir, 'absent.json');
      const absentErr = captureError(() =>
        writePrivateText(absentPath, '{"absent":true}\n', { uid: 0, gid: 0 }),
      );
      expect(errnoOf(absentErr)).toBe('EPERM');
      expect(readdirSync(dir)).toEqual(['node.json']);
    },
  );

  test('survives umask(0o777) with exact 0600 mode and zero .tmp leftovers', () => {
    const dir = nextCaseDir();
    const configPath = join(dir, 'node.json');
    const freshPath = join(dir, 'fresh.json');
    writeFileSync(configPath, `${JSON.stringify({ version: 1 }, null, 2)}\n`, {
      mode: 0o600,
    });
    chmodSync(configPath, 0o600);

    const savedUmask = process.umask(0o777);
    try {
      writePrivate(configPath, { version: 2 });
      writePrivate(freshPath, { fresh: true });
    } finally {
      process.umask(savedUmask);
    }

    expect(lstatSync(configPath).mode & 0o777).toBe(0o600);
    expect(JSON.parse(readFileSync(configPath, 'utf8'))).toEqual({ version: 2 });
    expect(lstatSync(freshPath).mode & 0o777).toBe(0o600);
    expect(JSON.parse(readFileSync(freshPath, 'utf8'))).toEqual({ fresh: true });
    expect(tmpFilesIn(dir)).toEqual([]);
    expect(readdirSync(dir).sort()).toEqual(['fresh.json', 'node.json']);
  });

  test('preserves existing (uid, gid) and 0600 on rewrites, keeps symlink/dot-file safety, and preserves owners.json', () => {
    const dir = nextCaseDir();
    const configPath = join(dir, 'node.json');
    writeFileSync(configPath, `${JSON.stringify({ revision: 1 }, null, 2)}\n`, {
      mode: 0o600,
    });
    chmodSync(configPath, 0o600);

    const arranged = arrangeDistinctParentGid(dir, configPath);
    if (arranged?.parentDiffers) {
      // Negative control proving a plain new file in this directory inherits a different GID.
      const probePath = join(dir, 'gid-probe.json');
      writeFileSync(probePath, '{}', { mode: 0o600 });
      const probeGid = statSync(probePath).gid;
      unlinkSync(probePath);
      expect(probeGid).not.toBe(arranged.gid);
    }

    const beforeStat = lstatSync(configPath);
    writePrivate(configPath, { revision: 2 });
    const afterStat = lstatSync(configPath);
    expect(afterStat.uid).toBe(beforeStat.uid);
    expect(afterStat.gid).toBe(beforeStat.gid);
    expect(afterStat.mode & 0o777).toBe(0o600);
    expect(JSON.parse(readFileSync(configPath, 'utf8'))).toEqual({ revision: 2 });
    expect(tmpFilesIn(dir)).toEqual([]);

    // OwnersLedger (`owners.json`) uses `writePrivateText` and preserves existing (uid, gid) + 0600.
    const ledgerDir = enrollmentRoot(configPath);
    mkdirSync(ledgerDir, { recursive: true, mode: 0o700 });
    const ownersPath = join(ledgerDir, 'owners.json');
    writeFileSync(ownersPath, '{}\n', { mode: 0o600 });
    chmodSync(ownersPath, 0o600);
    arrangeDistinctParentGid(ledgerDir, ownersPath);
    const ownersBefore = lstatSync(ownersPath);
    const ledger = OwnersLedger.read(configPath);
    ledger.set('alpha', [{ kind: 'service', path: join(dir, 'svc.json') }], true);
    ledger.confirm('alpha');
    const ownersAfter = lstatSync(ownersPath);
    expect(ownersAfter.uid).toBe(ownersBefore.uid);
    expect(ownersAfter.gid).toBe(ownersBefore.gid);
    expect(ownersAfter.mode & 0o777).toBe(0o600);
    expect(tmpFilesIn(ledgerDir)).toEqual([]);

    // Symlink target without explicit owner replaces the link entry atomically without mutating its referent.
    const referent = join(dir, 'referent.json');
    const referentText = '{"referent":"untouched"}\n';
    writeFileSync(referent, referentText, { mode: 0o600 });
    const linkPath = join(dir, 'link.json');
    symlinkSync(referent, linkPath);
    writePrivate(linkPath, { replaced: true });
    expect(lstatSync(linkPath).isFile()).toBe(true);
    expect(lstatSync(linkPath).mode & 0o777).toBe(0o600);
    expect(readFileSync(referent, 'utf8')).toBe(referentText);

    // Dot-file staging names (`.<base>.<hex>.tmp`) are ignored by the drop-in scanner.
    const dropInDir = join(dir, 'services.d');
    mkdirSync(dropInDir, { mode: 0o700 });
    writeFileSync(
      join(dropInDir, '.node.json.0123456789abcdef01234567.tmp'),
      '{not-json',
      { mode: 0o600 },
    );
    writeFileSync(join(dropInDir, '.hidden.json'), '{not-json', { mode: 0o600 });
    const scan = scanDropInFiles([], dropInDir, MAX_DECLARED_SERVICES);
    expect(scan.issue).toBeNull();
    expect(scan.entries).toEqual([]);
  });

  test(
    'attachOwner works end-to-end on an enrollment stand and recovers cleanly if writePrivate fails before rename',
    async () => {
      const stand = await enrollmentStand({ defaultDropIns: true });
      try {
        expect((await executeEnrollment(stand.admission, 'apply')).status).toBe(
          'admitted',
        );
        await stand.startWorker();
        await stand.awaitProofRoute();

        const configDir = dirname(stand.worker.config);
        arrangeDistinctParentGid(configDir, stand.worker.config);
        const beforeApplyStat = lstatSync(stand.worker.config);

        expect((await executeEnrollment(stand.request, 'apply')).status).toBe('ready');
        const afterApplyStat = lstatSync(stand.worker.config);
        expect(afterApplyStat.uid).toBe(beforeApplyStat.uid);
        expect(afterApplyStat.gid).toBe(beforeApplyStat.gid);
        expect(afterApplyStat.mode & 0o777).toBe(0o600);
        expect(tmpFilesIn(configDir)).toEqual([]);

        const secondRequest: EnrollmentNodeRequest = {
          ...stand.request,
          requestId: crypto.randomUUID(),
          owner: { id: 'second', descriptors: stand.second.bindings },
        };

        if (isNonRoot) {
          const opened = openBundle(stand.bundle, stand.trust, { requireFull: true });
          if (!opened.ok) throw new Error('stand bundle invalid');
          const tables = tablesFor(opened.opened, 'worker');
          if (tables === null) throw new Error('stand worker tables missing');

          const beforeFailBytes = readFileSync(stand.worker.config);
          const beforeFailStat = lstatSync(stand.worker.config);
          const ledger = OwnersLedger.read(stand.worker.config);

          // Lock the config directory so `writePrivate` fails before rename with a real OS `EACCES`
          // while `${config}.enrollment/` stays writable for `ledger.set`.
          chmodSync(configDir, 0o500);
          try {
            const err = captureError(() =>
              attachOwner(
                secondRequest,
                loadNodeConfig(stand.worker.config),
                tables,
                ledger,
                false,
                stand.agentConfig,
              ),
            );
            expect(errnoOf(err)).toBe('EACCES');
            expect(failureOf(err, 'configuration')).toMatchObject({
              code: 'permission-denied',
              phase: 'configuration',
              systemCode: 'EACCES',
            });
            expect(readFileSync(stand.worker.config)).toEqual(beforeFailBytes);
            expect(lstatSync(stand.worker.config).ino).toBe(beforeFailStat.ino);
            expect(lstatSync(stand.worker.config).mode & 0o777).toBe(0o600);
            expect(tmpFilesIn(configDir)).toEqual([]);
          } finally {
            chmodSync(configDir, 0o700);
          }

          // Intent was recorded before `writePrivate` failed; resuming via `executeEnrollment` reconciles cleanly.
          expect(OwnersLedger.read(stand.worker.config).knows('second')).toBe(true);
        }

        expect((await executeEnrollment(secondRequest, 'apply')).status).toBe('ready');
        const finalStat = lstatSync(stand.worker.config);
        expect(finalStat.uid).toBe(beforeApplyStat.uid);
        expect(finalStat.gid).toBe(beforeApplyStat.gid);
        expect(finalStat.mode & 0o777).toBe(0o600);
        expect(stand.config().services.descriptors).toEqual([
          stand.first.declarationPath,
          stand.second.declarationPath,
        ]);
        expect(tmpFilesIn(configDir)).toEqual([]);
      } finally {
        await stand.stop();
      }
    },
    SCENARIO_CEILING_MS,
  );

  test.if(isLinuxRoot)(
    'root rewriting nobody-owned node.json and owners.json preserves nobody ownership, 0600 mode, and live agent drop-in reload',
    async () => {
      const { uid: nobodyUid, gid: nobodyGid } = resolveNobodyIds();
      expect(nobodyUid).not.toBe(0);

      const outerDir = realpathSync(mkdtempSync('/tmp/wire-root-owner-'));
      chmodSync(outerDir, 0o755);
      const dir = join(outerDir, 'cfg');
      const stateDir = join(outerDir, 'state');
      const brokerDir = join(outerDir, 'broker');
      let broker: Awaited<ReturnType<typeof startBroker>> | null = null;
      let agent: ChildProcess | null = null;
      let agentExited: Promise<void> | null = null;
      let agentStderr = '';
      try {
        mkdirSync(dir, { mode: 0o700 });
        chownSync(dir, nobodyUid, nobodyGid);
        mkdirSync(stateDir, { mode: 0o700 });
        chownSync(stateDir, nobodyUid, nobodyGid);
        mkdirSync(brokerDir, { mode: 0o700 });

        const dropInDir = join(dir, 'services.d');
        mkdirSync(dropInDir, { mode: 0o700 });
        chownSync(dropInDir, nobodyUid, nobodyGid);

        const dropInPath = service(
          dir,
          join(dropInDir, 'dropin.json'),
          'owner.live',
          'live.sock',
        );
        const dropInDescriptor = join(dir, 'owner.live.descriptor.json');
        chownSync(dropInPath, nobodyUid, nobodyGid);
        chownSync(dropInDescriptor, nobodyUid, nobodyGid);

        const explicitPath = service(
          dir,
          join(dir, 'explicit.json'),
          'owner.explicit',
          'explicit.sock',
        );
        const explicitDescriptor = join(dir, 'owner.explicit.descriptor.json');
        chownSync(explicitPath, nobodyUid, nobodyGid);
        chownSync(explicitDescriptor, nobodyUid, nobodyGid);

        const conflictingPath = service(
          dir,
          join(dir, 'conflict.json'),
          'owner.live',
          'conflict.sock',
        );

        const token = 'a'.repeat(40);
        const port = freePort();
        broker = await startBroker(
          BrokerConfigSchema.parse({
            host: '127.0.0.1',
            port,
            auditPath: join(brokerDir, 'audit.jsonl'),
            nodes: [{ id: 'worker', tokenSha256s: [sha256(token)] }],
            serviceNamespaces: { worker: ['owner.'] },
          }),
        );

        const doorSock = join(stateDir, 'agent.sock');
        const liveNodeConfig = NodeConfigSchema.parse({
          nodeId: 'worker',
          brokers: [{ id: 'primary', url: `http://127.0.0.1:${broker.port}`, token }],
          agentSocket: doorSock,
          services: { bindings: [], grants: [], namespaces: ['owner.'], descriptors: [] },
          events: { namespaces: { publish: ['owner.'], subscribe: [] } },
        });
        const nodePath = privateFile(join(dir, 'node.json'), liveNodeConfig);
        chmodSync(nodePath, 0o600);
        chownSync(nodePath, nobodyUid, nobodyGid);

        const ledgerDir = enrollmentRoot(nodePath);
        mkdirSync(ledgerDir, { recursive: true, mode: 0o700 });
        chownSync(ledgerDir, nobodyUid, nobodyGid);
        const ownersPath = join(ledgerDir, 'owners.json');
        writeFileSync(ownersPath, '{}\n', { mode: 0o600 });
        chmodSync(ownersPath, 0o600);
        chownSync(ownersPath, nobodyUid, nobodyGid);

        // Ensure the non-root child can execute Bun even when root's Bun lives inside 0700 /root.
        let bunBin = process.execPath;
        if (
          spawnSync(bunBin, ['--version'], { uid: nobodyUid, gid: nobodyGid }).status !==
          0
        ) {
          bunBin = join(outerDir, 'bun');
          copyFileSync(process.execPath, bunBin);
          chmodSync(bunBin, 0o755);
        }

        const cliEntry = resolve(import.meta.dir, '../packages/runtime/src/cli/main.ts');
        agent = spawn(bunBin, [cliEntry, 'agent', '--config', nodePath], {
          uid: nobodyUid,
          gid: nobodyGid,
          cwd: resolve(import.meta.dir, '..'),
          env: {
            PATH: '/usr/bin:/bin',
            HOME: stateDir,
            STITCHWIRE_STATE_DIR: stateDir,
          },
          stdio: ['ignore', 'ignore', 'pipe'],
        });
        agent.stderr?.on('data', (chunk) => {
          agentStderr += String(chunk);
        });
        agentExited = new Promise<void>((done) => {
          agent?.once('exit', () => done());
        });

        const readNobodyStatus = () => {
          const out = spawnSync(bunBin, [cliEntry, 'status', '--json'], {
            uid: nobodyUid,
            gid: nobodyGid,
            cwd: resolve(import.meta.dir, '..'),
            env: {
              PATH: '/usr/bin:/bin',
              HOME: stateDir,
              STITCHWIRE_STATE_DIR: stateDir,
              STITCHWIRE_AGENT_SOCKET: doorSock,
            },
            encoding: 'utf8',
          });
          if (out.status !== 0) {
            throw new Error(`status exit=${out.status}: ${out.stderr}`);
          }
          return LocalStatusSchema.parse(JSON.parse(out.stdout));
        };
        const hasLoaded = (
          status: ReturnType<typeof readNobodyStatus>,
          targetPath: string,
        ): boolean =>
          status.services.declarations.descriptors.some(
            (entry) => entry.path === targetPath && entry.state === 'loaded',
          );

        let lastStatus: unknown = null;
        let lastError: unknown = null;
        const started = await until(
          () => {
            try {
              const s = readNobodyStatus();
              lastStatus = {
                connected: s.connected,
                descriptors: s.services.declarations.descriptors,
              };
              return s.connected && hasLoaded(s, dropInPath);
            } catch (error) {
              lastError = String(error);
              return false;
            }
          },
          PROCESS_START_CEILING_MS,
          100,
        );
        if (!started) {
          throw new Error(
            `nobody agent did not become ready with drop-in: lastStatus=${JSON.stringify(lastStatus)} lastError=${String(lastError)} stderr=${agentStderr}`,
          );
        }

        const tables: FleetNodeTables = {
          services: { grants: [], namespaces: ['owner.'] },
          events: {
            publish: [],
            subscribe: [],
            namespaces: { publish: ['owner.'], subscribe: [] },
          },
        };
        const request: Pick<EnrollmentNodeRequest, 'config' | 'owner'> = {
          config: nodePath,
          owner: { id: 'first', descriptors: [{ kind: 'service', path: explicitPath }] },
        };

        expect(dropInOwner(nodePath)).toBe(nobodyUid);
        const confirmed = attachOwner(
          request,
          loadNodeConfig(nodePath),
          tables,
          OwnersLedger.read(nodePath),
          false,
          nodePath,
        );
        expect(confirmed.services.descriptors).toEqual([explicitPath]);

        // Both `node.json` and `owners.json` keep `nobody` UID/GID and exact `0600` after root rewrites.
        const nodeStat = lstatSync(nodePath);
        expect(nodeStat.uid).toBe(nobodyUid);
        expect(nodeStat.gid).toBe(nobodyGid);
        expect(nodeStat.mode & 0o777).toBe(0o600);
        expect(tmpFilesIn(dir)).toEqual([]);

        const ownersStat = lstatSync(ownersPath);
        expect(ownersStat.uid).toBe(nobodyUid);
        expect(ownersStat.gid).toBe(nobodyGid);
        expect(ownersStat.mode & 0o777).toBe(0o600);
        expect(tmpFilesIn(ledgerDir)).toEqual([]);

        // Wait for the running `nobody` agent's supervisor poll (`CONFIG_WATCH_MS`) to reload
        // `node.json` in place and verify it keeps both the new explicit binding and
        // `services.d/dropin.json` loaded.
        const reloaded = await until(
          () => {
            try {
              const s = readNobodyStatus();
              lastStatus = {
                connected: s.connected,
                descriptors: s.services.declarations.descriptors,
              };
              return (
                s.connected && hasLoaded(s, explicitPath) && hasLoaded(s, dropInPath)
              );
            } catch (error) {
              lastError = String(error);
              return false;
            }
          },
          PROCESS_START_CEILING_MS,
          100,
        );
        if (!reloaded) {
          throw new Error(
            `nobody agent did not reload root-rewritten node.json: lastStatus=${JSON.stringify(lastStatus)} lastError=${String(lastError)} stderr=${agentStderr}`,
          );
        }

        // `dropInOwner` still resolves to `nobodyUid`, drop-ins still load, and conflicting bindings still fail.
        expect(dropInOwner(nodePath)).toBe(nobodyUid);
        const loadedDropIns = readDeclarationSetSync(
          [],
          dropInDir,
          MAX_DECLARED_SERVICES,
          parseServiceDeclaration,
          SERVICE_MAX_DECLARATION_BYTES,
          dropInOwner(nodePath),
        );
        expect(loadedDropIns.issue).toBeNull();
        expect(loadedDropIns.files).toHaveLength(1);
        expect(loadedDropIns.files[0]?.reading.state).toBe('read');

        const conflictRequest: Pick<EnrollmentNodeRequest, 'config' | 'owner'> = {
          config: nodePath,
          owner: {
            id: 'taker',
            descriptors: [{ kind: 'service', path: conflictingPath }],
          },
        };
        const conflictErr = captureError(() =>
          checkOwner(
            conflictRequest,
            loadNodeConfig(nodePath),
            tables,
            OwnersLedger.read(nodePath),
            false,
            nodePath,
          ),
        );
        expect(conflictErr).toBeInstanceOf(EnrollmentError);
        expect(instanceOf(EnrollmentError, conflictErr).code).toBe('declaration-invalid');

        // Direct `writePrivate` on a `nobody`-owned file also preserves ownership.
        const extraPath = join(dir, 'extra.json');
        writeFileSync(extraPath, '{"v":1}\n', { mode: 0o600 });
        chownSync(extraPath, nobodyUid, nobodyGid);
        writePrivate(extraPath, { v: 2 });
        const extraStat = lstatSync(extraPath);
        expect(extraStat.uid).toBe(nobodyUid);
        expect(extraStat.gid).toBe(nobodyGid);
        expect(extraStat.mode & 0o777).toBe(0o600);

        // Non-root `nobody` can still read the rewritten `node.json` and `owners.json`.
        const nobodyNodeRead = readAsUser(nodePath, nobodyUid, nobodyGid);
        expect(nobodyNodeRead.status).toBe(0);
        expect(JSON.parse(nobodyNodeRead.stdout).services.descriptors).toEqual([
          explicitPath,
        ]);

        const nobodyOwnersRead = readAsUser(ownersPath, nobodyUid, nobodyGid);
        expect(nobodyOwnersRead.status).toBe(0);
        expect(JSON.parse(nobodyOwnersRead.stdout).first?.attached).toBe(true);

        // Negative control: `nobody` cannot read a `0600` `root:root` file in the same directory.
        const rootOnlyPath = join(dir, 'root-only.json');
        writeFileSync(rootOnlyPath, '{"secret":true}\n', { mode: 0o600 });
        chmodSync(rootOnlyPath, 0o600);
        chownSync(rootOnlyPath, 0, 0);
        const nobodyDenied = readAsUser(rootOnlyPath, nobodyUid, nobodyGid);
        expect(nobodyDenied.status).not.toBe(0);
      } finally {
        if (agent !== null && agent.exitCode === null && agent.signalCode === null) {
          agent.kill('SIGTERM');
          const done = await Promise.race([
            (agentExited ?? Promise.resolve()).then(() => true),
            Bun.sleep(3_000).then(() => false),
          ]);
          if (!done) {
            agent.kill('SIGKILL');
            await agentExited;
          }
        }
        await broker?.stop();
        rmSync(outerDir, { recursive: true, force: true });
      }
    },
    SCENARIO_CEILING_MS,
  );
});
