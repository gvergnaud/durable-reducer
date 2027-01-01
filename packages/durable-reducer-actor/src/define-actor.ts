import { assertSerializable } from '../../kernel-client/src/index.js';
import type {
  ActorDefinition,
  ActorSpecShape,
  DefineActorConfig,
} from './types.js';

export class ActorSchemaMigrationError extends Error {
  constructor(entityKey: string, fromVersion: number, toVersion: number, reason: string) {
    super(`Actor schema migration failed for ${entityKey} (v${fromVersion} -> v${toVersion}): ${reason}`);
    this.name = 'ActorSchemaMigrationError';
  }
}

export class NonDeterminismError extends Error {
  constructor(entityKey: string, details: string) {
    super(`NonDeterminismError on ${entityKey}: ${details}`);
    this.name = 'NonDeterminismError';
  }
}

export class JournalCapExceededError extends Error {
  constructor(entityKey: string, cap: number) {
    super(`Turn micro-journal cap (${cap}) exceeded on ${entityKey}: call ctx.continueWith() for long turns`);
    this.name = 'JournalCapExceededError';
  }
}

export class TurnCancelledError extends Error {
  readonly turnId: string;
  constructor(turnId: string) {
    super(`Turn "${turnId}" was cancelled`);
    this.name = 'TurnCancelledError';
    this.turnId = turnId;
  }
}

export function defineActor<Spec extends ActorSpecShape>(
  config: DefineActorConfig<Spec>,
): ActorDefinition<Spec> {
  const init = config.initial();
  assertSerializable(init, `${config.type}.initial`);
  return { ...config };
}

export function runActorMigrations<Spec extends ActorSpecShape>(
  entityKey: string,
  persistedHot: Record<string, unknown>,
  persistedVersion: number,
  actor: ActorDefinition<Spec>,
): Record<string, unknown> {
  if (persistedVersion === actor.schemaVersion) {
    return persistedHot;
  }
  if (persistedVersion > actor.schemaVersion) {
    throw new ActorSchemaMigrationError(
      entityKey,
      persistedVersion,
      actor.schemaVersion,
      'persisted schemaVersion is newer than worker schemaVersion',
    );
  }
  let cur = structuredClone(persistedHot);
  for (let v = persistedVersion; v < actor.schemaVersion; v++) {
    const fn = actor.migrations?.[v];
    if (!fn) {
      throw new ActorSchemaMigrationError(
        entityKey,
        persistedVersion,
        actor.schemaVersion,
        `no migration registered from v${v} to v${v + 1}`,
      );
    }
    cur = fn(cur);
    assertSerializable(cur, `${entityKey}.migration[v${v}->v${v + 1}]`);
  }

  // Verify every top-level key present in initial() exists after migration
  const expectedKeys = Object.keys(actor.initial());
  for (const k of expectedKeys) {
    if (!(k in cur) || cur[k] === undefined) {
      throw new ActorSchemaMigrationError(
        entityKey,
        persistedVersion,
        actor.schemaVersion,
        `migrated hot state is missing required field "${k}"`,
      );
    }
  }

  if (actor.validateHot) {
    actor.validateHot(cur);
  }
  return cur;
}
