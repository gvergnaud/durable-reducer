// The typed surface. An entity is described once by a spec type; every
// handler, effect route, client call and update result is checked against it.
//
//   interface CounterSpec {
//     state: { count: number };
//     actions: { add: { n: number }; saved: { at: string } };
//     updates: { get: { input: {}; output: number } };
//     effects: { save: { input: { count: number }; output: { at: string } } };
//   }

export interface EntitySpec {
  state: unknown;
  actions: Record<string, unknown>;
  updates?: Record<string, { input: unknown; output: unknown }>;
  effects?: Record<string, { input: unknown; output: unknown }>;
}

type Empty = Record<never, never>;

export type StateOf<S extends EntitySpec> = S['state'];
export type ActionsOf<S extends EntitySpec> = S['actions'];
export type UpdatesOf<S extends EntitySpec> = S['updates'] extends Record<string, { input: unknown; output: unknown }>
  ? S['updates']
  : Empty;
export type EffectsOf<S extends EntitySpec> = S['effects'] extends Record<string, { input: unknown; output: unknown }>
  ? S['effects']
  : Empty;

export type InputOf<T> = T extends { input: infer I } ? I : never;
export type OutputOf<T> = T extends { output: infer O } ? O : never;

export type ActionName<S extends EntitySpec> = keyof ActionsOf<S> & string;
export type UpdateName<S extends EntitySpec> = keyof UpdatesOf<S> & string;
export type EffectName<S extends EntitySpec> = keyof EffectsOf<S> & string;

/** The payload of the `onErr` action of an effect that gave up. */
export interface EffectFailure<Input> {
  error: string;
  attempts: number;
  input: Input;
}

/** The actions of `S` whose payload accepts a value of type `P`. */
export type ActionsAccepting<S extends EntitySpec, P> = {
  [K in ActionName<S>]: [P] extends [ActionsOf<S>[K]] ? K : never;
}[ActionName<S>];

export interface RetryPolicy {
  maxAttempts: number;
  initialBackoffMs: number;
  maxBackoffMs: number;
}

export interface RunOptions<S extends EntitySpec, E extends EffectName<S>> {
  /** Action appended with the effect's output as payload. */
  onOk?: ActionsAccepting<S, OutputOf<EffectsOf<S>[E]>>;
  /** Action appended with an `EffectFailure` when the effect gives up. */
  onErr?: ActionsAccepting<S, EffectFailure<InputOf<EffectsOf<S>[E]>>>;
  retry?: Partial<RetryPolicy>;
  timeoutMs?: number;
}

/** A typed reference to an entity type, for clients and cross-entity sends. */
export interface EntityRef<S extends EntitySpec> {
  readonly type: string;
  /** Phantom: carries the spec type only. */
  readonly __spec?: S;
}

/** What a handler can ask for besides the new state. Collected, not run. */
export interface Fx<S extends EntitySpec> {
  /** Run an effect on a worker after the transition commits (at least once). */
  run<E extends EffectName<S>>(effect: E, input: InputOf<EffectsOf<S>[E]>, options?: RunOptions<S, E>): void;
  /** A durable timer: append `action` after `ms`. Same key replaces it. */
  after<A extends ActionName<S>>(key: string, ms: number, action: A, payload: ActionsOf<S>[A]): void;
  cancel(key: string): void;
  /** Send an action to another entity, exactly once, with this commit. */
  send<T extends EntitySpec, A extends ActionName<T>>(to: EntityRef<T>, id: string, action: A, payload: ActionsOf<T>[A]): void;
  /** The entity this transition runs for. */
  readonly self: { readonly type: string; readonly id: string };
}

export type ActionHandlers<S extends EntitySpec> = {
  [K in ActionName<S>]: (state: StateOf<S>, payload: ActionsOf<S>[K], fx: Fx<S>) => StateOf<S>;
};

export type UpdateHandlers<S extends EntitySpec> = {
  [K in UpdateName<S>]: (
    state: StateOf<S>,
    input: InputOf<UpdatesOf<S>[K]>,
    fx: Fx<S>,
  ) => readonly [StateOf<S>, OutputOf<UpdatesOf<S>[K]>];
};

export interface EffectContext {
  /** Stable across attempts: `{entity}/{version}/{index}`. Use it to dedupe. */
  readonly idempotencyKey: string;
  readonly attempt: number;
  readonly entity: { readonly type: string; readonly id: string };
  /** Push the deadline back for long effects. */
  heartbeat(): Promise<void>;
}

export type EffectHandlers<S extends EntitySpec> = {
  [E in EffectName<S>]: (
    input: InputOf<EffectsOf<S>[E]>,
    ctx: EffectContext,
  ) => Promise<OutputOf<EffectsOf<S>[E]>> | OutputOf<EffectsOf<S>[E]>;
};

/** Throw it from an effect handler to give up at once (no retry). */
export class NonRetryableError extends Error {
  override name = 'NonRetryableError';
}

/** A server or client error, with the server's code (`stale_lease`, ...). */
export class DurableError extends Error {
  override name = 'DurableError';
  constructor(
    readonly code: string,
    message: string,
  ) {
    super(message);
  }
}

/** The update's handler threw: no state change, this is its error. */
export class UpdateRejectedError extends Error {
  override name = 'UpdateRejectedError';
}

export function toDurableError(e: unknown): DurableError {
  const message = e instanceof Error ? e.message : String(e);
  const m = /^\[(\w+)\]\s*(.*)$/s.exec(message);
  return m ? new DurableError(m[1]!, m[2]!) : new DurableError('unknown', message);
}
