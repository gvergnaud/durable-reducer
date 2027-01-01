import type {
  BlobRef,
  LogCursor,
  LogReadResponse,
  RetryPolicy,
  Serializable,
} from '../../kernel-client/src/index.js';

export interface ActorSpecShape {
  schemaVersion: number;
  hot: Record<string, unknown>;
  logs: Record<string, unknown>;
  handlers: Record<string, { input: unknown; output: unknown; mode?: 'exclusive' | 'shared' }>;
}

export type ValidatedActorHot<S extends ActorSpecShape> = Serializable<S['hot']> & Record<string, unknown>;

export interface StepExecutionContext<Spec extends ActorSpecShape> {
  readonly entityId: string;
  readonly entityType: string;
  readonly stepName: string;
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

export interface StepOptions {
  retry?: RetryPolicy;
  timeoutMs?: number;
}

export interface WaitPromiseOptions {
  timeoutMs?: number;
  /** Optional explicit promise ID (useful if sharing ID externally before waiting) */
  promiseId?: string;
  /** Optional callback invoked right when the promise is created (for notifying external systems) */
  onCreated?: (promiseId: string) => void;
}

export type WaitPromiseResult<T> =
  | { resolved: true; timedOut: false; value: T }
  | { resolved: false; timedOut: true; value?: undefined };

export interface ActorLogHandle<Entry> {
  append(entry: Serializable<Entry>): void;
  appendMany(entries: ReadonlyArray<Serializable<Entry>>): void;
  trimBefore(beforeSeq: number): void;
  read(opts?: { fromSeq?: number; limit?: number }): Promise<LogReadResponse<Entry>>;
  readonly cursor: LogCursor;
}

export interface ContinueWithSentinel {
  readonly __continueWith: true;
  readonly handler: string;
  readonly input: unknown;
}

export interface ActorContext<Spec extends ActorSpecShape> {
  readonly entityId: string;
  readonly entityType: string;
  readonly turnId: string;
  readonly signal: AbortSignal;
  readonly journalLength: number;
  /** Draft-Proxy backed hot state: mutations record minimal HotOp[] in O(mutations). */
  readonly hot: ValidatedActorHot<Spec>;
  /** Named append logs */
  log<L extends keyof Spec['logs'] & string>(name: L): ActorLogHandle<Spec['logs'][L]>;
  /** Execute a durable side-effect step; result is stored in __turn_journal for mid-turn recovery. */
  step<R>(
    name: string,
    fn: (stepCtx: StepExecutionContext<Spec>) => Promise<Serializable<R>>,
    opts?: StepOptions,
  ): Promise<R>;
  /** Suspend durably waiting for an external promise (passivates cleanly; auto-pins build). */
  waitPromise<T>(name: string, opts?: WaitPromiseOptions): Promise<WaitPromiseResult<T>>;
  /** Suspend durably for `ms` milliseconds on the kernel's virtual/durable timer wheel. */
  sleep(ms: number, name?: string): Promise<void>;
  /** Deterministic UUID scoped to this turn. */
  uuid(): string;
  /** Deterministic timestamp (ms) scoped to this turn. */
  now(): number;
  /** Atomically trim __turn_journal, unpin build, and tail-call another handler. */
  continueWith<H extends keyof Spec['handlers'] & string>(
    handler: H,
    input: Serializable<Spec['handlers'][H]['input']>,
  ): ContinueWithSentinel;
  /** Drain any steering messages pushed by shared handlers while this turn ran. */
  drainSteering<T = string>(): T[];
  /** Check if this turn has been cancelled by a shared `cancel` handler. */
  isCancelled(): boolean;
  /** Atomically spawn/send an action to another entity (e.g. 2-level sub-agent). */
  spawn(targetEntityType: string, targetEntityId: string, handlerKind: string, payload: unknown): void;
  /** Atomically resolve a durable promise (e.g. child replying to parent). */
  resolvePromise(promiseId: string, payload: unknown): void;
  /** Schedule a durable timer that invokes one of this actor's handlers. */
  scheduleTimer<H extends keyof Spec['handlers'] & string>(
    name: string,
    delayMs: number,
    handler: H,
    input: Serializable<Spec['handlers'][H]['input']>,
  ): void;
  /** Create a deterministic promise ID (e.g. to pass to a spawned child before calling waitPromise). */
  makePromiseId(name: string): string;
}

export interface SharedActorContext<Spec extends ActorSpecShape> {
  readonly entityId: string;
  readonly entityType: string;
  /** Read/mutate hot state via minimal HotOp proxy without blocking an active exclusive turn. */
  readonly hot: ValidatedActorHot<Spec>;
  /** Push a steering message onto the entity's steering queue for `ctx.drainSteering()`. */
  pushSteering(message: unknown): void;
  /** Cancel the currently active exclusive turn (aborts in-flight steps & ignores late completions). */
  cancelActiveTurn(): boolean;
  /** Check whether an exclusive turn is currently running or suspended. */
  isTurnActive(): boolean;
  /** Read currently active turn ID, if any. */
  readonly activeTurnId: string | null;
}

export type ExclusiveHandlerFn<Spec extends ActorSpecShape, I, O> = (
  ctx: ActorContext<Spec>,
  input: I,
) => Promise<Serializable<O> | ContinueWithSentinel>;

export interface SharedHandlerDef<Spec extends ActorSpecShape, I, O> {
  mode: 'shared';
  run: (ctx: SharedActorContext<Spec>, input: I) => Serializable<O>;
}

export type ActorHandlerMap<Spec extends ActorSpecShape> = {
  [K in keyof Spec['handlers'] & string]: Spec['handlers'][K]['mode'] extends 'shared'
    ? SharedHandlerDef<Spec, Spec['handlers'][K]['input'], Spec['handlers'][K]['output']>
    : ExclusiveHandlerFn<Spec, Spec['handlers'][K]['input'], Spec['handlers'][K]['output']>;
};

export type ActorMigrationFn = (oldHot: Record<string, unknown>) => Record<string, unknown>;

export interface DefineActorConfig<Spec extends ActorSpecShape> {
  type: string;
  schemaVersion: Spec['schemaVersion'];
  migrations?: Record<number, ActorMigrationFn>;
  validateHot?: (hot: Record<string, unknown>) => void;
  /** Safety cap on entries inside logs.__turn_journal per turn (default: 200). */
  maxJournalEntries?: number;
  initial: () => ValidatedActorHot<Spec>;
  handlers: ActorHandlerMap<Spec>;
}

export interface ActorDefinition<Spec extends ActorSpecShape> extends DefineActorConfig<Spec> {
  readonly __spec?: Spec;
}
