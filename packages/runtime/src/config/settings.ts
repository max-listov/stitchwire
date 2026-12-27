/**
 * Operational node and broker settings managed through StitchKit's `defineSettings`.
 *
 * Credentials, node rosters, broker lanes, fleet trust keys and policy grants remain in
 * `node.json` and `broker.json`. Operator tuning knobs live in `<config>/settings.json` so
 * `stitchwire settings` can inspect, validate, apply, journal and roll them back through one
 * command, and both the node agent and the broker read the exact same overlay.
 */

import { existsSync } from 'node:fs';
import { dirname, join } from 'node:path';
import {
  defineSettings,
  type ProgramFolders,
  type ProgramSettings,
  type SettingValues,
} from 'stitchkit/program';
import { z } from 'zod';
import { NodeAdmissionOverridesSchema } from '../../../contracts/src/node/profiles.ts';
import { MAX_STREAM_TIMEOUT_MS } from '../../../contracts/src/protocol/bounds.ts';
import { defaultProgramFolders } from '../../../local-client/src/paths.ts';
import {
  AuditRotationOverridesSchema,
  BrokerAdmissionOverridesSchema,
  type BrokerConfig,
  BrokerConfigSchema,
} from './broker.ts';
import {
  loadBrokerConfig,
  loadNodeConfig,
  parseBrokerConfigBytes,
  parseNodeConfigBytes,
} from './io.ts';
import { type NodeConfig, NodeConfigSchema } from './node.ts';
import { paths } from './paths.ts';

export const WIRE_SETTING_SCHEMAS = {
  'node-serves': z.boolean().optional(),
  'node-default-timeout-ms': z
    .number()
    .int()
    .min(1_000)
    .max(MAX_STREAM_TIMEOUT_MS)
    .optional(),
  'node-fleet-poll-ms': z.number().int().min(200).max(300_000).optional(),
  'node-admission': NodeAdmissionOverridesSchema,
  'broker-host': z.string().min(1).optional(),
  'broker-port': z.number().int().min(1).max(65_535).optional(),
  'broker-fleet-poll-ms': z.number().int().min(200).max(300_000).optional(),
  'broker-audit-queue-limit': z.number().int().min(1).max(65_536).optional(),
  'broker-audit-rotate': AuditRotationOverridesSchema,
  'broker-admission': BrokerAdmissionOverridesSchema,
} as const;

type WireSettingSchemas = typeof WIRE_SETTING_SCHEMAS;
type WireSettingsValues = SettingValues<WireSettingSchemas>;

/** Path to `settings.json` stored beside a `node.json` or `broker.json` file. */
export function settingsFileBeside(configPath: string): string {
  return join(dirname(configPath), 'settings.json');
}

function definedEntries(
  record: Readonly<Record<string, unknown>>,
): Record<string, unknown> {
  return Object.fromEntries(
    Object.entries(record).filter(([, value]) => value !== undefined),
  );
}

/**
 * Overlays explicitly set values from `settings.json` onto a parsed `NodeConfig` and validates the
 * combined result through `NodeConfigSchema`. Unset settings leave `node.json` untouched.
 */
function applyNodeSettings(config: NodeConfig, values: WireSettingsValues): NodeConfig {
  const serves = values['node-serves'];
  const defaultTimeoutMs = values['node-default-timeout-ms'];
  const fleetPollMs = values['node-fleet-poll-ms'];
  const admissionOverrides = definedEntries(values['node-admission']);
  const hasAdmission = Object.keys(admissionOverrides).length > 0;
  const hasFleetPoll = fleetPollMs !== undefined && config.fleet !== undefined;

  if (
    serves === undefined &&
    defaultTimeoutMs === undefined &&
    !hasFleetPoll &&
    !hasAdmission
  ) {
    return config;
  }

  return NodeConfigSchema.parse({
    ...config,
    ...(serves !== undefined && { serves }),
    ...(defaultTimeoutMs !== undefined && { defaultTimeoutMs }),
    ...(hasFleetPoll &&
      config.fleet !== undefined && {
        fleet: { ...config.fleet, pollMs: fleetPollMs },
      }),
    ...(hasAdmission && {
      admission: { ...config.admission, ...admissionOverrides },
    }),
  });
}

/**
 * Overlays explicitly set values from `settings.json` onto a parsed `BrokerConfig` and validates
 * the combined result through `BrokerConfigSchema` (including topic and retention budget checks).
 */
function applyBrokerSettings(
  config: BrokerConfig,
  values: WireSettingsValues,
): BrokerConfig {
  const host = values['broker-host'];
  const port = values['broker-port'];
  const fleetPollMs = values['broker-fleet-poll-ms'];
  const auditQueueLimit = values['broker-audit-queue-limit'];
  const auditRotateOverrides = definedEntries(values['broker-audit-rotate']);
  const admissionOverrides = definedEntries(values['broker-admission']);
  const hasAuditRotate = Object.keys(auditRotateOverrides).length > 0;
  const hasAdmission = Object.keys(admissionOverrides).length > 0;
  const hasFleetPoll = fleetPollMs !== undefined && config.fleet !== undefined;

  if (
    host === undefined &&
    port === undefined &&
    !hasFleetPoll &&
    auditQueueLimit === undefined &&
    !hasAuditRotate &&
    !hasAdmission
  ) {
    return config;
  }

  return BrokerConfigSchema.parse({
    ...config,
    ...(host !== undefined && { host }),
    ...(port !== undefined && { port }),
    ...(hasFleetPoll &&
      config.fleet !== undefined && {
        fleet: { ...config.fleet, pollMs: fleetPollMs },
      }),
    ...(auditQueueLimit !== undefined && { auditQueueLimit }),
    ...(hasAuditRotate && {
      auditRotate: { ...config.auditRotate, ...auditRotateOverrides },
    }),
    ...(hasAdmission && {
      admission: { ...config.admission, ...admissionOverrides },
    }),
  });
}

function foldersForConfigDir(configDir: string): ProgramFolders {
  const current = defaultProgramFolders();
  if (current.config === configDir) return current;
  return Object.freeze({
    ...current,
    config: configDir,
    state: configDir,
    socket(file: string): string {
      return join(configDir, file);
    },
  });
}

function readOptionalConfig<T>(
  path: string,
  load: (filePath: string) => T,
): T | undefined {
  if (!existsSync(path)) return undefined;
  return load(path);
}

/**
 * Defines StitchWire's settings backed by `<folders.config>/settings.json`, locked and journaled
 * under `<folders.state>`. After every write, `confirm` reads back the effective node and broker
 * configurations with the exact same overlay functions the daemons run, rolling back on refusal.
 */
export function defineWireSettings(
  options: { readonly folders?: ProgramFolders } = {},
): ProgramSettings<WireSettingSchemas> {
  const folders = options.folders ?? defaultProgramFolders();
  const nodePath = join(folders.config, 'node.json');
  const brokerPath = join(folders.config, 'broker.json');

  return defineSettings<WireSettingSchemas>({
    folders,
    confirm: (values) => {
      try {
        const node = readOptionalConfig(nodePath, loadNodeConfig);
        if (node !== undefined) applyNodeSettings(node, values);
        const broker = readOptionalConfig(brokerPath, loadBrokerConfig);
        if (broker !== undefined) applyBrokerSettings(broker, values);
        return undefined;
      } catch (error) {
        return error instanceof Error ? error.message : String(error);
      }
    },
    settings: {
      'node-serves': {
        schema: WIRE_SETTING_SCHEMAS['node-serves'],
        changes:
          'Whether this node answers inbound calls and streams from other nodes (false makes it caller-only)',
      },
      'node-default-timeout-ms': {
        schema: WIRE_SETTING_SCHEMAS['node-default-timeout-ms'],
        changes:
          'Default deadline in milliseconds for outbound calls and streams when --timeout is omitted',
      },
      'node-fleet-poll-ms': {
        schema: WIRE_SETTING_SCHEMAS['node-fleet-poll-ms'],
        changes:
          'How often the node checks its fleet bundle copy and sources for a newer edition, in milliseconds',
        check: (value) => {
          if (value === undefined) return undefined;
          if (!existsSync(nodePath)) return undefined;
          try {
            if (loadNodeConfig(nodePath).fleet === undefined) {
              return {
                warn: 'node.json has no fleet section yet; this value will apply once fleet tracking is enabled',
              };
            }
          } catch {
            // Confirm will report a broken node.json on write.
          }
          return undefined;
        },
      },
      'node-admission': {
        schema: WIRE_SETTING_SCHEMAS['node-admission'],
        default: {},
        changes:
          'Per-node concurrency, rate and buffer limits for inbound calls, streams and events',
      },
      'broker-host': {
        schema: WIRE_SETTING_SCHEMAS['broker-host'],
        changes:
          'Bind address the broker listens on (loopback behind a reverse proxy by default)',
      },
      'broker-port': {
        schema: WIRE_SETTING_SCHEMAS['broker-port'],
        changes: 'TCP port the broker listens on',
      },
      'broker-fleet-poll-ms': {
        schema: WIRE_SETTING_SCHEMAS['broker-fleet-poll-ms'],
        changes:
          'How often the broker checks its fleet bundle copy for a newer edition, in milliseconds',
        check: (value) => {
          if (value === undefined) return undefined;
          if (!existsSync(brokerPath)) return undefined;
          try {
            if (loadBrokerConfig(brokerPath).fleet === undefined) {
              return {
                warn: 'broker.json has no fleet section yet; this value will apply once fleet tracking is enabled',
              };
            }
          } catch {
            // Confirm will report a broken broker.json on write.
          }
          return undefined;
        },
      },
      'broker-audit-queue-limit': {
        schema: WIRE_SETTING_SCHEMAS['broker-audit-queue-limit'],
        changes: 'Maximum queued broker audit records waiting to flush to disk',
      },
      'broker-audit-rotate': {
        schema: WIRE_SETTING_SCHEMAS['broker-audit-rotate'],
        default: {},
        changes:
          'Size ceiling in bytes before the broker audit log rolls over and how many compressed generations are kept',
      },
      'broker-admission': {
        schema: WIRE_SETTING_SCHEMAS['broker-admission'],
        default: {},
        changes:
          'Broker-wide and per-node concurrency, frame, stream, topic and retention limits',
      },
    },
  });
}

function readSettingsBeside(configPath: string): WireSettingsValues | null {
  if (!existsSync(settingsFileBeside(configPath))) return null;
  return defineWireSettings({ folders: foldersForConfigDir(dirname(configPath)) }).read();
}

/** Parses `node.json` bytes and overlays any companion `settings.json` in the same directory. */
export function parseEffectiveNodeConfigBytes(
  bytes: Uint8Array,
  path = paths.nodeConfig,
): NodeConfig {
  const base = parseNodeConfigBytes(bytes, path);
  const values = readSettingsBeside(path);
  return values === null ? base : applyNodeSettings(base, values);
}

/** Parses `broker.json` bytes and overlays any companion `settings.json` in the same directory. */
export function parseEffectiveBrokerConfigBytes(
  bytes: Uint8Array,
  path = paths.brokerConfig,
): BrokerConfig {
  const base = parseBrokerConfigBytes(bytes, path);
  const values = readSettingsBeside(path);
  return values === null ? base : applyBrokerSettings(base, values);
}

/** Loads `node.json` and overlays any companion `settings.json` in the same directory. */
export function loadEffectiveNodeConfig(path = paths.nodeConfig): NodeConfig {
  const base = loadNodeConfig(path);
  const values = readSettingsBeside(path);
  return values === null ? base : applyNodeSettings(base, values);
}

/** Loads `broker.json` and overlays any companion `settings.json` in the same directory. */
export function loadEffectiveBrokerConfig(path = paths.brokerConfig): BrokerConfig {
  const base = loadBrokerConfig(path);
  const values = readSettingsBeside(path);
  return values === null ? base : applyBrokerSettings(base, values);
}
