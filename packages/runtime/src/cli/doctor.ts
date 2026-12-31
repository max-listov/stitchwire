import { existsSync, statSync } from 'node:fs';
import { z } from 'zod';
import { localContract } from '../../../contracts/src/door/local-contract.ts';
import { doorPath } from '../../../contracts/src/door/paths.ts';
import { laneUrlRefusal } from '../../../contracts/src/protocol/lane-url.ts';
import { StatusResultSchema } from '../../../local-client/src/contracts.ts';
import { certificateHere } from '../broker/own-address.ts';
import { loadNodeConfig } from '../config/io.ts';
import { paths } from '../config/paths.ts';
import { loadEffectiveBrokerConfig } from '../config/settings.ts';
import { brokerChecks } from './doctor-broker.ts';
import { nodeChecks } from './doctor-node.ts';
import {
  DiagnosticReadError,
  readBrokerObservation,
  readDoctorObservation,
  readLaneObservation,
} from './doctor-read.ts';
import { type DiagnosticCheck, doctorReport } from './doctor-report.ts';
import { probeNodeServiceIngress } from './doctor-services.ts';
import { agentSocketPath } from './door.ts';
import { out } from './io.ts';
import type { CliStepRecorder } from './step-outcome.ts';

function journalChecks(): DiagnosticCheck[] {
  if (!existsSync(paths.brokerConfig)) return [];
  try {
    const broker = loadEffectiveBrokerConfig();
    const bytes = statSync(broker.auditPath).size;
    return [
      {
        code: 'local.journal',
        level: bytes > broker.auditRotate.maxBytes ? 'fail' : 'ok',
        detail: `activeBytes=${bytes}, maxBytes=${broker.auditRotate.maxBytes}`,
      },
    ];
  } catch {
    return [
      {
        code: 'local.journal',
        level: 'unknown',
        detail: 'Configured local broker journal cannot be inspected',
      },
    ];
  }
}

/**
 * Formats a Zod-backed refusal from a configuration or socket path read using only the first
 * issue's path and message: never the input value, which may be a token or a URL with credentials.
 */
function schemaInputError(subject: string, error: unknown): DiagnosticReadError | null {
  const issue =
    error instanceof Error && error.cause instanceof z.ZodError
      ? error.cause.issues[0]
      : undefined;
  if (issue === undefined) return null;
  return new DiagnosticReadError(
    'diagnostic.input',
    `${subject} is invalid at ${issue.path.join('.') || '(root)'}: ${issue.message}`,
    { cause: error },
  );
}

/** The door socket for this diagnostic run, from `--config` or the default configuration/override. */
function diagnosticSocket(config: string | undefined): string {
  try {
    return config ? loadNodeConfig(config).agentSocket : agentSocketPath();
  } catch (error) {
    const schemaError = schemaInputError(
      config ? 'Selected configuration' : 'Default configuration or agent socket',
      error,
    );
    if (schemaError !== null) throw schemaError;
    throw error;
  }
}

export async function runDoctor(
  argv: string[],
  record?: CliStepRecorder,
): Promise<number> {
  const checks: DiagnosticCheck[] = [];
  let broker: string | undefined;
  let lane: string | undefined;
  let brokerVersion: string | undefined;
  let config: string | undefined;
  let servicesOnly = false;
  let json = false;
  try {
    for (let i = 0; i < argv.length; i++) {
      const arg = argv[i];
      if (arg === '--json' && !json) json = true;
      else if (arg === '--services' && !servicesOnly) servicesOnly = true;
      else if (arg === '--broker' && broker === undefined)
        broker = z.string().min(1).parse(argv[++i]);
      else if (arg === '--lane' && lane === undefined)
        lane = z.string().min(1).parse(argv[++i]);
      else if (arg === '--config' && config === undefined)
        config = z.string().min(1).parse(argv[++i]);
      else throw new Error('Invalid option');
    }
    if (broker && (config || lane || servicesOnly)) throw new Error('Conflicting scope');
    if (servicesOnly && lane) throw new Error('Conflicting scope');
    if (servicesOnly) {
      const configPath = config ?? paths.nodeConfig;
      try {
        checks.push(...(await probeNodeServiceIngress(configPath)));
      } catch (error) {
        const schemaError = schemaInputError(
          config ? 'Selected configuration' : 'Default configuration',
          error,
        );
        if (schemaError !== null) throw schemaError;
        throw new DiagnosticReadError(
          'diagnostic.input',
          `Cannot inspect local service bindings from ${configPath}: ${error instanceof Error ? error.message : String(error)}`,
          { cause: error },
        );
      }
    } else if (lane) {
      const health = await readLaneObservation(diagnosticSocket(config), lane);
      brokerVersion = health.brokerVersion;
      checks.push(...brokerChecks(health));
    } else if (broker) {
      const refusal = laneUrlRefusal(broker);
      if (refusal !== null)
        throw new DiagnosticReadError(
          'diagnostic.input',
          `Refused broker endpoint: ${refusal}`,
        );
      const health = await readBrokerObservation(broker, certificateHere(broker));
      brokerVersion = health.brokerVersion;
      checks.push(...brokerChecks(health));
    } else {
      const socket = diagnosticSocket(config);
      try {
        checks.push(
          ...nodeChecks(
            await readDoctorObservation(
              `http://localhost${doorPath(localContract, 'status')}`,
              StatusResultSchema,
              socket,
            ),
            config ?? paths.nodeConfig,
          ),
        );
      } finally {
        checks.push(...journalChecks());
      }
    }
  } catch (error) {
    checks.push({
      code: error instanceof DiagnosticReadError ? error.code : 'diagnostic.input',
      level: 'unknown',
      detail:
        error instanceof DiagnosticReadError
          ? error.message
          : 'Invalid diagnostic arguments, endpoint policy or selected configuration',
    });
  }
  const report = doctorReport(
    broker || lane ? 'broker' : 'node',
    checks,
    brokerVersion === undefined ? undefined : { brokerVersion },
  );
  if (argv.includes('--json')) await out(`${JSON.stringify(report)}\n`);
  else
    await out(
      [
        `doctor ${report.scope}: ${report.verdict}`,
        ...report.checks.map(
          (check) => `${check.level.toUpperCase()} ${check.code}: ${check.detail}`,
        ),
        '',
      ].join('\n'),
    );
  if (report.verdict === 'ok') record?.({ state: 'succeeded' });
  else record?.({ state: 'failed', code: `DOCTOR_${report.verdict.toUpperCase()}` });
  return report.exitCode;
}
