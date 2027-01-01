import { assertSerializable } from '../../kernel-client/src/index.js';
import type {
  AgentDefinition,
  AgentSpecShape,
  DefineAgentConfig,
  DefinedEffects,
  EffectHandlers,
} from './types.js';

export class SchemaMigrationError extends Error {
  readonly fromVersion: number;
  readonly toVersion: number;
  constructor(entityKey: string, fromVersion: number, toVersion: number, reason: string) {
    super(`Schema migration failed for ${entityKey} (v${fromVersion} -> v${toVersion}): ${reason}`);
    this.name = 'SchemaMigrationError';
    this.fromVersion = fromVersion;
    this.toVersion = toVersion;
  }
}

export function defineAgent<Spec extends AgentSpecShape>(
  config: DefineAgentConfig<Spec>,
): AgentDefinition<Spec> {
  // Validate initial hot state is serializable at definition time
  const init = config.initial();
  assertSerializable(init, `${config.type}.initial`);
  return { ...config };
}

export function defineEffects<Spec extends AgentSpecShape>(
  agent: AgentDefinition<Spec>,
  handlers: EffectHandlers<Spec>,
): DefinedEffects<Spec> {
  return { agent, handlers };
}

/**
 * Static schema & migration check helper (used in CI / `durable schema check` and tests).
 * Verifies:
 * 1. Every version step from 1..schemaVersion-1 has a registered migration function.
 * 2. If sample v1..v(N-1) fixtures or `oldInitial` are provided, runs the migration chain and
 *    verifies all required keys of the new `initial()` exist on the migrated output.
 */
export interface SchemaCheckResult {
  ok: boolean;
  errors: string[];
}

export function checkSchemaUpgrade<Spec extends AgentSpecShape>(
  agent: AgentDefinition<Spec>,
  opts?: {
    fromVersion?: number;
    sampleOldState?: Record<string, unknown>;
  },
): SchemaCheckResult {
  const errors: string[] = [];
  const startVer = opts?.fromVersion ?? 1;

  for (let v = startVer; v < agent.schemaVersion; v++) {
    if (!agent.migrations || typeof agent.migrations[v] !== 'function') {
      errors.push(`Missing migration function for ${agent.type}: v${v} -> v${v + 1}`);
    }
  }

  if (errors.length === 0 && opts?.sampleOldState) {
    try {
      const migrated = runSchemaMigrations(
        `${agent.type}:schema-check`,
        opts.sampleOldState,
        startVer,
        agent,
      );
      const expectedKeys = Object.keys(agent.initial());
      for (const k of expectedKeys) {
        if (!(k in migrated) || migrated[k] === undefined) {
          errors.push(`Migrated state for ${agent.type} v${agent.schemaVersion} is missing required hot field "${k}"`);
        }
      }
      if (agent.validateHot) {
        agent.validateHot(migrated);
      }
    } catch (err) {
      errors.push((err as Error).message);
    }
  }

  return { ok: errors.length === 0, errors };
}

/**
 * Lazy schema migration runner executed on cold wake whenever persisted `schema_version < agent.schemaVersion`.
 */
export function runSchemaMigrations<Spec extends AgentSpecShape>(
  entityKey: string,
  persistedHot: Record<string, unknown>,
  persistedVersion: number,
  agent: AgentDefinition<Spec>,
): Record<string, unknown> {
  if (persistedVersion === agent.schemaVersion) {
    return persistedHot;
  }
  if (persistedVersion > agent.schemaVersion) {
    throw new SchemaMigrationError(
      entityKey,
      persistedVersion,
      agent.schemaVersion,
      'persisted schemaVersion is newer than worker schemaVersion (downgrade not supported)',
    );
  }
  let cur = structuredClone(persistedHot);
  for (let v = persistedVersion; v < agent.schemaVersion; v++) {
    const fn = agent.migrations?.[v];
    if (!fn) {
      throw new SchemaMigrationError(
        entityKey,
        persistedVersion,
        agent.schemaVersion,
        `no migration registered from v${v} to v${v + 1}`,
      );
    }
    cur = fn(cur);
    assertSerializable(cur, `${entityKey}.migration[v${v}->v${v + 1}]`);
  }

  // Verify every top-level key present in initial() exists after migration (catches forgotten fields!)
  const expectedKeys = Object.keys(agent.initial());
  for (const k of expectedKeys) {
    if (!(k in cur) || cur[k] === undefined) {
      throw new SchemaMigrationError(
        entityKey,
        persistedVersion,
        agent.schemaVersion,
        `migrated hot state is missing required field "${k}"`,
      );
    }
  }

  if (agent.validateHot) {
    agent.validateHot(cur);
  }
  return cur;
}
