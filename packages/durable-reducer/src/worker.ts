// A worker: polls activations for its entity types, runs the reducer on the
// state it keeps in memory, commits; and polls effects, runs their handlers,
// reports results. The server owns durability; a worker can die at any time.

import { randomUUID } from 'node:crypto';
import { applyBatch, migrate, type AnyEffectsDef, type AnyEntityDef } from './entity.js';
import { native, type NativeClient } from './native.js';
import { NonRetryableError, toDurableError, type EffectContext } from './types.js';
import type { Activation, CommitReply, CompleteReply, EffectTask, Rehydration } from './wire.js';

export interface WorkerOptions {
  url: string;
  entities: AnyEntityDef[];
  effects?: AnyEffectsDef[];
  name?: string;
  /** Concurrent activation pollers. Default 4. */
  reducerConcurrency?: number;
  /** Concurrent effect runners. Default 8. */
  effectConcurrency?: number;
  /** Long-poll duration. Shorter means a faster `stop()`. Default 5000. */
  pollWaitMs?: number;
  /** How long a call retries while the server is unreachable. Default 30000. */
  retryForMs?: number;
  /** Entity states kept in memory. Least recently used are dropped. Default 10000. */
  maxCachedEntities?: number;
  /**
   * An entity with no activation for this long leaves the cache, its state
   * handed to the server as a snapshot first: one that sleeps on a timer for
   * days holds no memory while it waits, and wakes from its snapshot.
   * Default 300000.
   */
  cacheIdleMs?: number;
  /**
   * Run the effects of this worker's own commits at once, and apply their
   * results on the lease the completion gets back, instead of waiting for the
   * server to dispatch each (Temporal's eager activities). The effects stay in
   * the durable outbox: one this worker never completes is retried by any
   * worker at its deadline. Default true.
   */
  eager?: boolean;
  log?: (event: string, detail?: Record<string, unknown>) => void;
}

export interface WorkerStats {
  activations: number;
  commits: number;
  rejectedCommits: number;
  cacheHits: number;
  rehydrations: number;
  replayedTransitions: number;
  snapshotsSent: number;
  effectsRun: number;
  effectsFailed: number;
  nondeterminism: number;
  /** Effects this worker's own commits claimed and it ran with no dispatch hop. */
  eagerEffects: number;
  /** Effect results this worker applied itself, on the lease its completion got back. */
  eagerActivations: number;
  /** States dropped from the cache after `cacheIdleMs` without an activation (each handed over as a snapshot first). */
  idleEvictions: number;
}

interface Cached {
  version: number;
  state: unknown;
  touched: number;
}

export class NonDeterminismError extends Error {
  override name = 'NonDeterminismError';
}

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

export class Worker {
  readonly name: string;
  readonly stats: WorkerStats = {
    activations: 0,
    commits: 0,
    rejectedCommits: 0,
    cacheHits: 0,
    rehydrations: 0,
    replayedTransitions: 0,
    snapshotsSent: 0,
    effectsRun: 0,
    effectsFailed: 0,
    nondeterminism: 0,
    eagerEffects: 0,
    eagerActivations: 0,
    idleEvictions: 0,
  };
  private readonly eager: boolean;
  private readonly eagerRuns = new Set<Promise<void>>();
  private readonly client: NativeClient;
  private readonly defs = new Map<string, AnyEntityDef>();
  private readonly effects = new Map<string, AnyEffectsDef>();
  private readonly cache = new Map<string, Cached>();
  private running = false;
  private loops: Promise<void>[] = [];

  constructor(private readonly options: WorkerOptions) {
    this.name = options.name ?? `worker-${randomUUID().slice(0, 8)}`;
    this.client = new native.NativeClient(options.url, options.retryForMs ?? 30_000);
    for (const def of options.entities) this.defs.set(def.type, def);
    for (const fx of options.effects ?? []) this.effects.set(fx.type, fx);
    this.eager = options.eager ?? true;
  }

  start(): this {
    if (this.running) return this;
    this.running = true;
    const reducers = this.options.reducerConcurrency ?? 4;
    const runners = this.effects.size > 0 ? (this.options.effectConcurrency ?? 8) : 0;
    for (let i = 0; i < reducers; i++) this.loops.push(this.loop(() => this.pollActivation()));
    for (let i = 0; i < runners; i++) this.loops.push(this.loop(() => this.pollEffect()));
    return this;
  }

  /**
   * Stop polling, finish what is in flight, then (by default) hand the
   * server a snapshot of every state held in memory, so the next worker
   * replays nothing (deploys, scale-down).
   */
  async stop({ snapshot = true }: { snapshot?: boolean } = {}): Promise<void> {
    this.running = false;
    await Promise.all(this.loops);
    await Promise.allSettled([...this.eagerRuns]);
    this.loops = [];
    if (!snapshot) return;
    for (const [key, cached] of this.cache) await this.handOver(key, cached);
    this.cache.clear();
  }

  /** The `type/id` of each state held in memory. */
  get cachedEntities(): string[] {
    return [...this.cache.keys()];
  }

  /** Give the server this state as a snapshot, so the next activation, here or elsewhere, replays nothing. */
  private async handOver(key: string, cached: Cached): Promise<void> {
    const [type, id] = splitKey(key);
    const def = this.defs.get(type);
    if (!def || cached.version === 0) return;
    try {
      if (await this.client.snapshot(type, id, cached.version, def.schema, JSON.stringify(cached.state))) {
        this.stats.snapshotsSent++;
      }
    } catch {
      // The entity moved on since: its newer owner has the state.
    }
  }

  /** Drop the states no activation touched for `cacheIdleMs`, oldest first (the cache is in touch order). */
  private async evictIdle(): Promise<void> {
    const horizon = Date.now() - (this.options.cacheIdleMs ?? 300_000);
    for (const [key, cached] of this.cache) {
      if (cached.touched > horizon) return;
      this.cache.delete(key);
      this.stats.idleEvictions++;
      await this.handOver(key, cached);
    }
  }

  private log(event: string, detail?: Record<string, unknown>) {
    this.options.log?.(event, { worker: this.name, ...detail });
  }

  private async loop(once: () => Promise<void>): Promise<void> {
    let backoff = 50;
    while (this.running) {
      try {
        await once();
        backoff = 50;
      } catch (e) {
        this.log('loop_error', { error: String(e) });
        await sleep(backoff);
        backoff = Math.min(backoff * 2, 2_000);
      }
    }
  }

  // --- activations ----------------------------------------------------------

  private async pollActivation(): Promise<void> {
    const raw = await this.client.pollActivation(this.name, [...this.defs.keys()], this.options.pollWaitMs ?? 5_000);
    if (raw) await this.activate(JSON.parse(raw) as Activation);
    await this.evictIdle();
  }

  private async activate(act: Activation): Promise<void> {
    this.stats.activations++;
    const def = this.defs.get(act.entity.type);
    if (!def) return; // not ours: the lease expires
    const key = `${act.entity.type}/${act.entity.id}`;
    const cached = this.cache.get(key);
    let state: unknown;
    if (cached && cached.version === act.version) {
      this.stats.cacheHits++;
      state = cached.state;
    } else {
      try {
        state = await this.rehydrate(def, act);
      } catch (e) {
        if (e instanceof NonDeterminismError) {
          this.stats.nondeterminism++;
          this.log('nondeterminism', { entity: key, error: e.message });
          await this.client.block(act.entity.type, act.entity.id, e.message).catch(() => {});
          return;
        }
        throw e;
      }
    }

    const { state: next, outcome } = applyBatch(def, act.entity, state, act.items);
    const outcomeJson = JSON.stringify(outcome);
    const snapshot = act.snapshot_required ? `,"state":{"schema":${def.schema},"state":${JSON.stringify(next) ?? 'null'}}` : '';
    const eager =
      this.eager && this.effects.has(act.entity.type)
        ? `,"eager":${JSON.stringify({ worker: this.name, types: [...this.effects.keys()] })}`
        : '';
    const request =
      `{"entity":${JSON.stringify(act.entity)},"token":${act.token},"base_version":${act.version},` +
      `"through_seq":${act.through_seq},"outcome":${outcomeJson},"outcome_hash":"${native.hash(canonicalJson(outcome))}"${snapshot}${eager}}`;
    let reply: CommitReply;
    try {
      reply = JSON.parse(await this.client.commit(request)) as CommitReply;
    } catch (e) {
      const err = toDurableError(e);
      this.stats.rejectedCommits++;
      this.log('commit_rejected', { entity: key, code: err.code, error: err.message });
      if (this.cache.get(key)?.version === act.version) this.cache.delete(key);
      if (err.code === 'unavailable' || err.code === 'stale_lease' || err.code === 'version_conflict') return;
      throw err;
    }
    this.stats.commits++;
    if (act.snapshot_required) this.stats.snapshotsSent++;
    const current = this.cache.get(key);
    if (!current || current.version < reply.version) {
      this.cache.delete(key);
      this.cache.set(key, { version: reply.version, state: next, touched: Date.now() });
      this.evict();
    }
    for (const task of reply.effects ?? []) this.startEager(task);
  }

  /** Run an effect this worker's own commit claimed (eager), in the background. */
  private startEager(task: EffectTask): void {
    this.stats.eagerEffects++;
    const run: Promise<void> = this.runEffect(task)
      .catch((e: unknown) => {
        // Its deadline brings the effect back to any worker.
        this.log('eager_effect_error', { effect_id: task.effect_id, error: String(e) });
      })
      .finally(() => this.eagerRuns.delete(run));
    this.eagerRuns.add(run);
  }

  /** Snapshot + log since, replayed; every replayed outcome must hash the same. */
  private async rehydrate(def: AnyEntityDef, act: Activation): Promise<unknown> {
    const r = JSON.parse(await this.client.rehydrate(act.entity.type, act.entity.id)) as Rehydration;
    if (r.version !== act.version) throw new Error(`rehydration at v${r.version}, activation at v${act.version}`);
    this.stats.rehydrations++;
    let state = r.snapshot ? migrate(def, r.snapshot.state, r.snapshot.schema) : def.initial();
    for (const entry of r.log) {
      const replay = applyBatch(def, act.entity, state, entry.items);
      const hash = native.hash(canonicalJson(replay.outcome));
      if (hash !== entry.outcome_hash) {
        throw new NonDeterminismError(
          `replay of ${act.entity.type}/${act.entity.id} v${entry.version} produced a different outcome ` +
            `(the reducer changed or is not pure)`,
        );
      }
      state = replay.state;
      this.stats.replayedTransitions++;
    }
    return state;
  }

  private evict() {
    const max = this.options.maxCachedEntities ?? 10_000;
    while (this.cache.size > max) {
      const oldest = this.cache.keys().next().value;
      if (oldest === undefined) break;
      this.cache.delete(oldest);
    }
  }

  // --- effects --------------------------------------------------------------

  private async pollEffect(): Promise<void> {
    const raw = await this.client.pollEffect(this.name, [...this.effects.keys()], this.options.pollWaitMs ?? 5_000);
    if (!raw) return;
    await this.runEffect(JSON.parse(raw) as EffectTask);
  }

  private async runEffect(task: EffectTask): Promise<void> {
    this.stats.effectsRun++;
    const handler = (this.effects.get(task.entity.type)?.handlers as Record<string, Function> | undefined)?.[task.name];
    let result: unknown;
    const heartbeatEvery = Math.max(500, Math.floor((task.deadline - Date.now()) / 3));
    const timer = setInterval(() => {
      this.client.heartbeatEffect(task.effect_id, task.attempt).catch(() => {});
    }, heartbeatEvery);
    try {
      if (!handler) throw new NonRetryableError(`no handler for effect ${task.entity.type}.${task.name}`);
      const ctx: EffectContext = {
        idempotencyKey: task.effect_id,
        attempt: task.attempt,
        entity: task.entity,
        heartbeat: async () => {
          await this.client.heartbeatEffect(task.effect_id, task.attempt);
        },
      };
      const output = await handler(task.input, ctx);
      result = { status: 'ok', output: output ?? null };
    } catch (e) {
      this.stats.effectsFailed++;
      result = {
        status: 'err',
        error: e instanceof Error ? e.message : String(e),
        retryable: !(e instanceof NonRetryableError),
      };
    } finally {
      clearInterval(timer);
    }
    if (!this.eager) {
      await this.client.completeEffect(task.effect_id, task.attempt, JSON.stringify(result));
      return;
    }
    // Eager: when the result makes the entity ready and nobody leases it, the lease comes back in the
    // same call and this worker applies the result itself, with no dispatch hop.
    const reply = JSON.parse(
      await this.client.completeEffectEager(task.effect_id, task.attempt, JSON.stringify(result), this.name, [
        ...this.defs.keys(),
      ]),
    ) as CompleteReply;
    if (reply.activation) {
      this.stats.eagerActivations++;
      await this.activate(reply.activation);
    }
  }
}

/**
 * JSON with object keys sorted: what is hashed at commit and on replay. The
 * hash must not depend on key order, which may differ between a live state
 * and one rebuilt from JSON (integer-like keys, other languages).
 */
export function canonicalJson(value: unknown): string {
  return JSON.stringify(value, (_key, v: unknown) =>
    v !== null && typeof v === 'object' && !Array.isArray(v)
      ? Object.fromEntries(Object.entries(v as Record<string, unknown>).sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0)))
      : v,
  );
}

function splitKey(key: string): [string, string] {
  const i = key.indexOf('/');
  return [key.slice(0, i), key.slice(i + 1)];
}
