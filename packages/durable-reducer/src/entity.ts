// Entity definitions and the pure reducer loop. `applyBatch` is what a worker
// runs for an activation, and again to replay the log on rehydration; it must
// build the outcome the same way both times, since its JSON is hashed.

import type {
  ActionHandlers,
  EffectHandlers,
  EntityRef,
  EntitySpec,
  Fx,
  StateOf,
  UpdateHandlers,
  UpdateName,
} from './types.js';
import type { Item, Outcome, WireEffect, WireSend, WireTimer, WireUpdateResult } from './wire.js';

type UpdatesField<S extends EntitySpec> = [UpdateName<S>] extends [never]
  ? { updates?: UpdateHandlers<S> }
  : { updates: UpdateHandlers<S> };

export type EntityOptions<S extends EntitySpec> = {
  /** The entity type: routes its actions to workers that define it. */
  type: string;
  initial: () => StateOf<S>;
  /** One handler per action: exhaustive by construction. */
  actions: ActionHandlers<S>;
  /** Version of the state's shape, stored with each snapshot. Default 1. */
  schema?: number;
  /** `migrations[n]` turns a schema `n` state into a schema `n + 1` state. */
  migrations?: Record<number, (state: any) => unknown>;
} & UpdatesField<S>;

export interface EntityDef<S extends EntitySpec> extends EntityRef<S> {
  readonly type: string;
  readonly schema: number;
  readonly initial: () => StateOf<S>;
  readonly actions: ActionHandlers<S>;
  readonly updates: UpdateHandlers<S>;
  readonly migrations: Record<number, (state: any) => unknown>;
}

export function defineEntity<S extends EntitySpec>(options: EntityOptions<S>): EntityDef<S> {
  if (!options.type || options.type.includes('/')) throw new Error(`bad entity type ${JSON.stringify(options.type)}`);
  return {
    type: options.type,
    schema: options.schema ?? 1,
    initial: options.initial,
    actions: options.actions,
    updates: (options.updates ?? {}) as UpdateHandlers<S>,
    migrations: options.migrations ?? {},
  };
}

/** A typed reference to an entity type, without its code (for clients). */
export function entityRef<S extends EntitySpec>(type: string): EntityRef<S> {
  return { type };
}

export interface EffectsDef<S extends EntitySpec> {
  readonly type: string;
  readonly handlers: EffectHandlers<S>;
}

/** The effect handlers of an entity type: one per effect, exhaustive. */
export function defineEffects<S extends EntitySpec>(entity: EntityRef<S>, handlers: EffectHandlers<S>): EffectsDef<S> {
  return { type: entity.type, handlers };
}

// ---------------------------------------------------------------------------
// Runtime (untyped inside; the types above guard the edges)
// ---------------------------------------------------------------------------

export type AnyEntityDef = EntityDef<any>;
export type AnyEffectsDef = EffectsDef<any>;

const DEFAULT_RETRY = { maxAttempts: 5, initialBackoffMs: 200, maxBackoffMs: 30_000 };
const DEFAULT_TIMEOUT_MS = 30_000;

class Collector implements Fx<any> {
  effects: WireEffect[] = [];
  timers: WireTimer[] = [];
  cancels: string[] = [];
  sends: WireSend[] = [];

  constructor(readonly self: { type: string; id: string }) {}

  run(effect: string, input: unknown, options: any = {}): void {
    const retry = { ...DEFAULT_RETRY, ...options.retry };
    this.effects.push({
      name: effect,
      input: input ?? null,
      on_ok: options.onOk,
      on_err: options.onErr,
      retry: {
        max_attempts: retry.maxAttempts,
        initial_backoff_ms: retry.initialBackoffMs,
        max_backoff_ms: retry.maxBackoffMs,
      },
      timeout_ms: options.timeoutMs ?? DEFAULT_TIMEOUT_MS,
    });
  }

  after(key: string, ms: number, action: string, payload: unknown): void {
    this.timers.push({ key, after_ms: Math.max(0, Math.round(ms)), action: { type: action, payload: payload ?? null } });
  }

  cancel(key: string): void {
    this.cancels.push(key);
  }

  send(to: EntityRef<any>, id: string, action: string, payload: unknown): void {
    this.sends.push({ to: { type: to.type, id }, action: { type: action, payload: payload ?? null } });
  }
}

function message(e: unknown): string {
  return e instanceof Error ? e.message : String(e);
}

/**
 * Run the reducer over a batch of inbox items. A handler that throws leaves
 * the state as it was before that item: the item is recorded as rejected (or
 * the update answered with the error).
 */
export function applyBatch(
  def: AnyEntityDef,
  self: { type: string; id: string },
  state: unknown,
  items: Item[],
): { state: unknown; outcome: Outcome } {
  const outcome: Outcome = { effects: [], timers: [], cancel_timers: [], sends: [], update_results: [], rejected: [] };
  for (const item of items) {
    const fx = new Collector(self);
    const { type, payload } = item.action;
    if (item.update_id !== undefined && item.update_id !== null) {
      const handler = (def.updates as Record<string, Function>)[type];
      let result: WireUpdateResult;
      try {
        if (!handler) throw new Error(`no update handler for ${type}`);
        const [next, value] = handler(state, payload, fx);
        state = next;
        result = { update_id: item.update_id, status: 'ok', result: value ?? null };
        merge(outcome, fx);
      } catch (e) {
        result = { update_id: item.update_id, status: 'err', error: message(e) };
      }
      outcome.update_results.push(result);
    } else {
      const handler = (def.actions as Record<string, Function>)[type];
      try {
        if (!handler) throw new Error(`no action handler for ${type}`);
        state = handler(state, payload, fx);
        merge(outcome, fx);
      } catch (e) {
        outcome.rejected.push({ seq: item.seq, error: message(e) });
      }
    }
  }
  return { state, outcome };
}

function merge(outcome: Outcome, fx: Collector): void {
  outcome.effects.push(...fx.effects);
  outcome.timers.push(...fx.timers);
  outcome.cancel_timers.push(...fx.cancels);
  outcome.sends.push(...fx.sends);
}

/** Bring a snapshot's state up to the definition's schema. */
export function migrate(def: AnyEntityDef, state: unknown, from: number): unknown {
  if (from > def.schema) {
    throw new Error(`${def.type}: snapshot schema ${from} is newer than this worker's (${def.schema})`);
  }
  for (let v = from; v < def.schema; v++) {
    const step = def.migrations[v];
    if (!step) throw new Error(`${def.type}: no migration from schema ${v} to ${v + 1}`);
    state = step(state);
  }
  return state;
}
