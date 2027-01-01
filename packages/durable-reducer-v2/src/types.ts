import type {
  BlobRef,
  LogCursor,
  LogReadResponse,
  PromiseRef,
  RetryPolicy,
  Serializable,
} from '../../kernel-client/src/index.js';

export interface EffectErrorPayload {
  error: string;
  attempts: number;
  effect_id: string;
  raw?: unknown;
}

export interface PromiseTimeoutPayload {
  promise_id: string;
  timedOut: true;
}

export interface AgentSpecShape {
  schemaVersion: number;
  hot: Record<string, unknown>;
  logs: Record<string, unknown>;
  actions: Record<string, unknown>;
  updates: Record<string, { input: unknown; output: unknown }>;
  effects: Record<string, { input: unknown; output: unknown }>;
}

/**
 * Enforces that all `hot` and `logs` fields declared in an AgentSpec are strictly Serializable
 * (no closures, functions, symbols, Map, Set, Date, etc.).
 */
export type ValidatedHot<S extends AgentSpecShape> = Serializable<S['hot']> & Record<string, unknown>;

export type ActionKeysAccepting<Actions extends Record<string, unknown>, Payload> = {
  [K in keyof Actions & string]: Payload extends Actions[K] ? K : never;
}[keyof Actions & string];

export interface LogHandle<Entry> {
  append(entry: Serializable<Entry>): void;
  appendMany(entries: ReadonlyArray<Serializable<Entry>>): void;
  trimBefore(beforeSeq: number): void;
  readonly cursor: LogCursor;
}

export interface RunEffectOptions<
  Spec extends AgentSpecShape,
  K extends keyof Spec['effects'] & string,
> {
  scope?: string;
  /** Action invoked when the effect succeeds (compile-time checked against effect output type). */
  onOk: ActionKeysAccepting<Spec['actions'], Spec['effects'][K]['output']>;
  /**
   * Action invoked when the effect fails after retries.
   * Required at compile time so unhandled effect/tool errors cannot slip through!
   */
  onErr: ActionKeysAccepting<Spec['actions'], EffectErrorPayload>;
  retry?: RetryPolicy;
  timeoutMs?: number;
}

export interface PromiseOptions<Spec extends AgentSpecShape, T> {
  scope?: string;
  onResolve: ActionKeysAccepting<Spec['actions'], T>;
  onTimeout?: ActionKeysAccepting<Spec['actions'], PromiseTimeoutPayload>;
  timeoutMs?: number;
}

export interface FxHandle<Spec extends AgentSpecShape> {
  run<K extends keyof Spec['effects'] & string>(
    kind: K,
    input: Serializable<Spec['effects'][K]['input']>,
    opts: RunEffectOptions<Spec, K>,
  ): string;

  cancelScope(scope: string): void;

  promise<T>(
    name: string,
    opts: PromiseOptions<Spec, T>,
  ): PromiseRef<T>;

  timer<A extends keyof Spec['actions'] & string>(
    name: string,
    delayMs: number,
    action: A,
    payload: Serializable<Spec['actions'][A]>,
    opts?: { scope?: string },
  ): string;

  /** Atomically spawn or send an action to another entity (e.g. sub-agent). */
  spawn(
    targetEntityType: string,
    targetEntityId: string,
    actionKind: string,
    payload: unknown,
  ): void;

  /** Atomically resolve a durable promise (e.g. child entity replying to parent). */
  resolvePromise(promiseId: string, payload: unknown): void;
}

export interface TxContext<Spec extends AgentSpecShape> {
  readonly entityId: string;
  readonly entityType: string;
  readonly version: number;
  /** Draft-Proxy backed hot state: mutations record minimal HotOp[] in O(mutations). */
  readonly hot: ValidatedHot<Spec>;
  /** Access a typed named append log. */
  log<L extends keyof Spec['logs'] & string>(name: L): LogHandle<Spec['logs'][L]>;
  /** Emit durable effects, promises, timers, scopes, and child spawns atomically. */
  readonly fx: FxHandle<Spec>;
}

export type ActionHandlers<Spec extends AgentSpecShape> = {
  [K in keyof Spec['actions'] & string]: (
    tx: TxContext<Spec>,
    payload: Spec['actions'][K],
  ) => void;
};

export type UpdateHandlers<Spec extends AgentSpecShape> = {
  [K in keyof Spec['updates'] & string]: (
    tx: TxContext<Spec>,
    input: Spec['updates'][K]['input'],
  ) => Spec['updates'][K]['output'];
};

export type MigrationFn = (oldHot: Record<string, unknown>) => Record<string, unknown>;

export interface DefineAgentConfig<Spec extends AgentSpecShape> {
  type: string;
  schemaVersion: Spec['schemaVersion'];
  /**
   * Migrations keyed by source version: `migrations[1]` upgrades v1 -> v2, etc.
   * Validated lazily on cold wake and statically by `checkSchemaMigrations`.
   */
  migrations?: Record<number, MigrationFn>;
  /** Optional runtime validator for hot state (throws if invalid; checked after migrations to catch unmigrated fields). */
  validateHot?: (hot: Record<string, unknown>) => void;
  initial: () => ValidatedHot<Spec>;
  actions: ActionHandlers<Spec>;
  updates: UpdateHandlers<Spec>;
}

export interface AgentDefinition<Spec extends AgentSpecShape> extends DefineAgentConfig<Spec> {
  readonly __spec?: Spec;
}

export interface EffectExecutionContext<Spec extends AgentSpecShape> {
  readonly entityId: string;
  readonly entityType: string;
  readonly effectId: string;
  readonly idempotencyKey: string;
  readonly attempt: number;
  readonly signal: AbortSignal;
  readLog<L extends keyof Spec['logs'] & string>(
    name: L,
    opts?: { fromSeq?: number; limit?: number },
  ): Promise<LogReadResponse<Spec['logs'][L]>>;
  readonly blobs: {
    put(data: Uint8Array | string): Promise<BlobRef>;
    get(sha256: string): Promise<Uint8Array>;
    getText(sha256: string): Promise<string>;
  };
  readonly stream: {
    emit(payload: unknown): void;
  };
}

export type EffectHandlers<Spec extends AgentSpecShape> = {
  [K in keyof Spec['effects'] & string]: (
    input: Spec['effects'][K]['input'],
    ctx: EffectExecutionContext<Spec>,
  ) => Promise<Serializable<Spec['effects'][K]['output']>>;
};

export interface DefinedEffects<Spec extends AgentSpecShape> {
  readonly agent: AgentDefinition<Spec>;
  readonly handlers: EffectHandlers<Spec>;
}
