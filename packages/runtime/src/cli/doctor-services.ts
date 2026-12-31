import {
  MAX_DECLARED_SERVICES,
  parseServiceDeclaration,
  SERVICE_MAX_DECLARATION_BYTES,
} from '../../../contracts/src/service/declaration.ts';
import type { ServiceBinding } from '../../../contracts/src/service/policy-schema.ts';
import {
  declarationReadingDetail,
  dropInDirs,
  dropInOwner,
  readDeclarationSetSync,
} from '../config/drop-in.ts';
import { loadEffectiveNodeConfig } from '../config/settings.ts';
import { probeServiceIngress } from '../service/ingress-compat.ts';
import type { DiagnosticCheck } from './doctor-report.ts';

/**
 * Resolves all local service bindings configured on a node (`services.bindings`,
 * `services.descriptors`, and `services.d/` drop-ins) and probes each Unix socket without invoking
 * any operation handler.
 *
 * Works offline before installing or starting a new agent binary, including on fleet-managed nodes
 * whose granted namespaces live in a signed bundle rather than `node.json`.
 */
export async function probeNodeServiceIngress(
  nodeConfigPath: string,
): Promise<DiagnosticCheck[]> {
  const node = loadEffectiveNodeConfig(nodeConfigPath);
  const dropIn = dropInDirs(node, nodeConfigPath).services;
  const set = readDeclarationSetSync(
    node.services.descriptors,
    dropIn,
    MAX_DECLARED_SERVICES,
    parseServiceDeclaration,
    SERVICE_MAX_DECLARATION_BYTES,
    dropInOwner(nodeConfigPath),
  );
  const checks: DiagnosticCheck[] = [];
  if (set.issue !== null) {
    checks.push({
      code: 'services.ingress',
      level: 'unknown',
      detail: `${set.issue.path}: ${set.issue.detail}`,
    });
  }
  const seenServices = new Set<string>();
  const bindings: ServiceBinding[] = [];
  for (const binding of node.services.bindings) {
    if (seenServices.has(binding.service)) continue;
    seenServices.add(binding.service);
    bindings.push(binding);
  }
  for (const file of set.files) {
    if (file.reading.state !== 'read') {
      checks.push({
        code: 'services.ingress',
        level: 'unknown',
        detail: `${file.path}: ${
          file.reading.state === 'missing'
            ? 'service declaration file is missing'
            : declarationReadingDetail(file.reading)
        }`,
      });
      continue;
    }
    const binding = file.reading.value.binding;
    if (seenServices.has(binding.service)) continue;
    seenServices.add(binding.service);
    bindings.push(binding);
  }

  if (bindings.length === 0 && checks.length === 0) {
    return [
      {
        code: 'services.ingress',
        level: 'ok',
        detail: 'No local service bindings configured on this node',
      },
    ];
  }

  const probed = await Promise.all(
    bindings.map(async (binding): Promise<DiagnosticCheck> => {
      const verdict = await probeServiceIngress(binding);
      const level =
        verdict.state === 'compatible'
          ? 'ok'
          : verdict.state === 'legacy'
            ? 'warn'
            : 'unknown';
      return {
        code: 'services.ingress',
        level,
        detail: `${binding.service} (${binding.socketPath}): ${verdict.detail}`,
      };
    }),
  );
  checks.push(...probed);
  return checks;
}
