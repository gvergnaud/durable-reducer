import { createHash } from 'node:crypto';
import {
  applyHotOps,
  assertSerializable,
  cloneDurable,
} from './hot-ops.js';
import {
  formatEntityKey,
  parseEntityKey,
  type ActivateFrame,
  type BlobRef,
  type CommitFrame,
  type DispatchEffectFrame,
  type EffectResultFrame,
  type EffectSpec,
  type HotStateResponse,
  type InboxItem,
  type KernelClient,
  type LogCursor,
  type LogEntry,
  type LogReadResponse,
  type RegisterFrame,
  type ServerToWorkerFrame,
  type StreamChunkFrame,
  type WorkerConnection,
  type WorkerToServerFrame,
} from './protocol.js';

export interface FaultInjectionConfig {
  /** Disconnect worker immediately after committing this 1-based global commit count. */
  crashAfterCommit?: number;
  /** Disconnect worker after commit N for a specific entity_key. */
  crashEntityAfterCommit?: { entityKey: string; afterCommits: number };
  /** Inject a duplicate EffectResult delivery for testing idempotency/deduplication. */
  duplicateEffectResults?: boolean;
  /** Drop CommitAck once (simulating network drop after durable commit). */
  dropCommitAckAt?: number;
  /** Inject an out-of-order late EffectResult after a scope is cancelled. */
  injectLateStaleEffect?: boolean;
}

export interface KernelMetrics {
  commitCount: number;
  commitWireBytes: number;
  hotOpCount: number;
  hotOpBytes: number;
  logAppendCount: number;
  logOpBytes: number;
  turnJournalAppendBytes: number;
  turnJournalTrimCount: number;
  effectsDispatched: number;
  effectsRetried: number;
  droppedStaleEffects: number;
  droppedDuplicateEffects: number;
  crashesInjected: number;
  streamChunksEmitted: number;
  coldWakes: number;
}

interface StoredLog {
  first_seq: number;
  next_seq: number;
  entries: Array<LogEntry<unknown>>;
}

interface PendingEffect {
  spec: EffectSpec;
  entity_key: string;
  idempotency_key: string;
  attempt: number;
  completed: boolean;
  cancelled: boolean;
  dispatched_to_worker?: string;
  deadline_ms?: number;
}

interface PendingPromise {
  promise_id: string;
  entity_key: string;
  scope?: string;
  on_resolve?: string;
  on_timeout?: string;
  deadline_ms?: number;
  resolved: boolean;
}

interface PendingTimer {
  timer_id: string;
  entity_key: string;
  scope?: string;
  fire_at_ms: number;
  action_kind: string;
  payload: unknown;
  fired: boolean;
}

interface PendingUpdate {
  update_id: string;
  resolve: (value: unknown) => void;
  reject: (err: Error) => void;
}

interface EntityRecord {
  entity_key: string;
  entity_type: string;
  entity_id: string;
  version: number;
  schema_version: number;
  lsn: number;
  hot_state: Record<string, unknown>;
  /** Serialized wire snapshot (JSON string) used for realistic cold-wake hydration */
  persisted_hot_json: string;
  logs: Map<string, StoredLog>;
  cancelled_scopes: Set<string>;
  inbox: InboxItem[];
  pinned_build: string | null;
  active_worker_id: string | null;
  fence_token: number;
  commit_count: number;
  in_flight_effects: Map<string, PendingEffect>;
  completed_effects: Set<string>;
}

interface ConnectedWorker {
  worker_id: string;
  entity_types: Set<string>;
  build_id: string;
  max_in_flight_transitions: number;
  max_in_flight_effects: number;
  handlers: Set<(frame: ServerToWorkerFrame) => void>;
  closed: boolean;
}

export class VirtualClock {
  private _nowMs: number;

  constructor(startMs = 1_700_000_000_000) {
    this._nowMs = startMs;
  }

  now(): number {
    return this._nowMs;
  }

  advance(deltaMs: number): number {
    if (deltaMs < 0) throw new Error('VirtualClock cannot move backwards');
    this._nowMs += deltaMs;
    return this._nowMs;
  }

  set(ms: number): void {
    this._nowMs = ms;
  }
}

export class InMemoryKernel implements KernelClient {
  readonly clock: VirtualClock;
  private entities = new Map<string, EntityRecord>();
  private blobs = new Map<string, Uint8Array>();
  private promises = new Map<string, PendingPromise>();
  private timers = new Map<string, PendingTimer>();
  private pendingUpdates = new Map<string, PendingUpdate>();
  private workers = new Map<string, ConnectedWorker>();
  private streamSubscribers = new Map<string, Set<(chunk: StreamChunkFrame) => void>>();
  private globalLsn = 0;
  private seqGen = 0;
  private faults: FaultInjectionConfig = {};
  private onCrashCallbacks: Array<(workerId: string, entityKey: string) => void> = [];

  metrics: KernelMetrics = this.emptyMetrics();

  constructor(opts?: { startTimeMs?: number; faults?: FaultInjectionConfig }) {
    this.clock = new VirtualClock(opts?.startTimeMs);
    if (opts?.faults) this.faults = { ...opts.faults };
  }

  private emptyMetrics(): KernelMetrics {
    return {
      commitCount: 0,
      commitWireBytes: 0,
      hotOpCount: 0,
      hotOpBytes: 0,
      logAppendCount: 0,
      logOpBytes: 0,
      turnJournalAppendBytes: 0,
      turnJournalTrimCount: 0,
      effectsDispatched: 0,
      effectsRetried: 0,
      droppedStaleEffects: 0,
      droppedDuplicateEffects: 0,
      crashesInjected: 0,
      streamChunksEmitted: 0,
      coldWakes: 0,
    };
  }

  resetMetrics(): void {
    this.metrics = this.emptyMetrics();
  }

  setFaults(faults: FaultInjectionConfig): void {
    this.faults = { ...faults };
  }

  onWorkerCrash(cb: (workerId: string, entityKey: string) => void): () => void {
    this.onCrashCallbacks.push(cb);
    return () => {
      const idx = this.onCrashCallbacks.indexOf(cb);
      if (idx !== -1) this.onCrashCallbacks.splice(idx, 1);
    };
  }

  private nextId(prefix: string): string {
    this.seqGen += 1;
    return `${prefix}_${this.seqGen}`;
  }

  private getOrCreateEntity(entityType: string, entityId: string): EntityRecord {
    const entityKey = formatEntityKey(entityType, entityId);
    let rec = this.entities.get(entityKey);
    if (!rec) {
      rec = {
        entity_key: entityKey,
        entity_type: entityType,
        entity_id: entityId,
        version: 0,
        schema_version: 0,
        lsn: 0,
        hot_state: {},
        persisted_hot_json: '{}',
        logs: new Map(),
        cancelled_scopes: new Set(),
        inbox: [],
        pinned_build: null,
        active_worker_id: null,
        fence_token: 0,
        commit_count: 0,
        in_flight_effects: new Map(),
        completed_effects: new Set(),
      };
      this.entities.set(entityKey, rec);
    }
    return rec;
  }

  private getLogCursors(rec: EntityRecord): Record<string, LogCursor> {
    const cursors: Record<string, LogCursor> = {};
    for (const [name, log] of rec.logs.entries()) {
      cursors[name] = { first_seq: log.first_seq, next_seq: log.next_seq };
    }
    return cursors;
  }

  // -------------------------------------------------------------------------
  // Seed / Inspect / Passivate Helpers (for tests & benchmarks)
  // -------------------------------------------------------------------------

  /** Seed raw v1 or pre-populated entity hot state directly into storage (for migration & cold-wake tests). */
  seedEntity(
    entityType: string,
    entityId: string,
    opts: {
      version?: number;
      schemaVersion: number;
      hotState: Record<string, unknown>;
      pinnedBuild?: string | null;
      logs?: Record<string, unknown[]>;
    },
  ): void {
    const rec = this.getOrCreateEntity(entityType, entityId);
    rec.version = opts.version ?? 1;
    rec.schema_version = opts.schemaVersion;
    rec.hot_state = cloneDurable(opts.hotState, 'seed.hotState');
    rec.persisted_hot_json = JSON.stringify(rec.hot_state);
    rec.pinned_build = opts.pinnedBuild ?? null;
    rec.active_worker_id = null;
    if (opts.logs) {
      for (const [logName, items] of Object.entries(opts.logs)) {
        const stored: StoredLog = { first_seq: 0, next_seq: 0, entries: [] };
        for (const item of items) {
          stored.entries.push({ seq: stored.next_seq, payload: cloneDurable(item, `seed.logs.${logName}`) });
          stored.next_seq += 1;
        }
        rec.logs.set(logName, stored);
      }
    }
  }

  /** Evict entity from worker RAM (passivate) so the next message triggers a real cold wake. */
  passivate(entityType: string, entityId: string): void {
    const rec = this.entities.get(formatEntityKey(entityType, entityId));
    if (!rec) return;
    rec.active_worker_id = null;
    // Persist snapshot so cold wake must JSON.parse from persisted_hot_json
    rec.persisted_hot_json = JSON.stringify(rec.hot_state);
  }

  passivateAll(): void {
    for (const rec of this.entities.values()) {
      rec.active_worker_id = null;
      rec.persisted_hot_json = JSON.stringify(rec.hot_state);
    }
  }

  /** Compute total durable storage bytes currently retained for an entity (hot + logs, excluding blobs). */
  getEntityStorageBytes(entityType: string, entityId: string): {
    hotBytes: number;
    logBytes: number;
    turnJournalBytes: number;
    totalBytes: number;
  } {
    const rec = this.entities.get(formatEntityKey(entityType, entityId));
    if (!rec) return { hotBytes: 0, logBytes: 0, turnJournalBytes: 0, totalBytes: 0 };
    const hotBytes = Buffer.byteLength(rec.persisted_hot_json, 'utf8');
    let logBytes = 0;
    let turnJournalBytes = 0;
    for (const [name, log] of rec.logs.entries()) {
      let bytes = 0;
      for (const e of log.entries) {
        bytes += Buffer.byteLength(JSON.stringify(e), 'utf8');
      }
      logBytes += bytes;
      if (name === '__turn_journal') turnJournalBytes = bytes;
    }
    return { hotBytes, logBytes, turnJournalBytes, totalBytes: hotBytes + logBytes };
  }

  private hasRunnableActiveTurn(rec: EntityRecord): boolean {
    const active = rec.hot_state.__activeTurn as
      | { waitingPromiseId?: string; waitingTimerId?: string }
      | null
      | undefined;
    return Boolean(active && !active.waitingPromiseId && !active.waitingTimerId);
  }

  /** Force-crash a worker (drops connection, revokes active leases, re-activates entities on surviving workers). */
  crashWorker(workerId: string): void {
    const w = this.workers.get(workerId);
    if (!w) return;
    w.closed = true;
    this.workers.delete(workerId);
    this.metrics.crashesInjected += 1;

    // Revoke leases held by crashed worker & re-dispatch any in-flight effects
    for (const rec of this.entities.values()) {
      if (rec.active_worker_id === workerId) {
        rec.active_worker_id = null;
        for (const cb of this.onCrashCallbacks) cb(workerId, rec.entity_key);
        // Re-activate if inbox has pending work or an active coroutine turn needs recovery
        if (rec.inbox.length > 0 || this.hasRunnableActiveTurn(rec)) {
          this.scheduleActivation(rec);
        }
      }
      for (const fx of rec.in_flight_effects.values()) {
        if (fx.dispatched_to_worker === workerId && !fx.completed && !fx.cancelled) {
          fx.dispatched_to_worker = undefined;
          fx.attempt += 1;
          this.metrics.effectsRetried += 1;
          this.dispatchEffectToWorker(rec, fx);
        }
      }
    }
  }

  /** Inject an out-of-order late EffectResult (for chaos / stale-result testing). */
  injectLateEffectResult(
    entityType: string,
    entityId: string,
    effectId: string,
    scope: string | undefined,
    ok: boolean,
    payload: unknown,
  ): void {
    const frame: EffectResultFrame = {
      type: 'EffectResult',
      entity_key: formatEntityKey(entityType, entityId),
      effect_id: effectId,
      scope,
      ok,
      payload,
    };
    this.handleEffectResult(frame);
  }

  /** Advance virtual clock and fire all due timers and promise/effect timeouts. */
  async advanceTime(deltaMs: number): Promise<void> {
    const now = this.clock.advance(deltaMs);
    await this.processTimeouts(now);
  }

  private async processTimeouts(now: number): Promise<void> {
    // 1. Fire due timers in deterministic order
    const dueTimers = [...this.timers.values()]
      .filter((t) => !t.fired && t.fire_at_ms <= now)
      .sort((a, b) => a.fire_at_ms - b.fire_at_ms);

    for (const timer of dueTimers) {
      timer.fired = true;
      this.timers.delete(timer.timer_id);
      const rec = this.entities.get(timer.entity_key);
      if (!rec) continue;
      if (timer.scope && rec.cancelled_scopes.has(timer.scope)) continue;
      this.enqueueInbox(rec, {
        id: this.nextId('inb'),
        item_type: 'timer',
        kind: timer.action_kind,
        payload: timer.payload,
        scope: timer.scope,
        timer_id: timer.timer_id,
      });
    }

    // 2. Fire timed-out promises
    for (const p of [...this.promises.values()]) {
      if (p.resolved || p.deadline_ms === undefined || p.deadline_ms > now) continue;
      p.resolved = true;
      this.promises.delete(p.promise_id);
      const rec = this.entities.get(p.entity_key);
      if (!rec) continue;
      if (p.scope && rec.cancelled_scopes.has(p.scope)) continue;
      this.enqueueInbox(rec, {
        id: this.nextId('inb'),
        item_type: 'promise_timeout',
        kind: p.on_timeout ?? p.on_resolve ?? '__promise_timeout',
        payload: { promise_id: p.promise_id, timedOut: true },
        promise_id: p.promise_id,
        scope: p.scope,
      });
    }

    // 3. Fire timed-out effects
    for (const rec of this.entities.values()) {
      for (const fx of [...rec.in_flight_effects.values()]) {
        if (fx.completed || fx.cancelled || fx.deadline_ms === undefined || fx.deadline_ms > now) continue;
        const maxAttempts = fx.spec.retry?.max_attempts ?? 1;
        if (fx.attempt < maxAttempts) {
          fx.attempt += 1;
          fx.deadline_ms = now + (fx.spec.timeout_ms ?? 60_000);
          this.metrics.effectsRetried += 1;
          this.dispatchEffectToWorker(rec, fx);
        } else {
          fx.completed = true;
          rec.in_flight_effects.delete(fx.spec.effect_id);
          rec.completed_effects.add(fx.spec.effect_id);
          this.enqueueInbox(rec, {
            id: this.nextId('inb'),
            item_type: 'effect_err',
            kind: fx.spec.on_err ?? '__effect_err',
            payload: { error: `Effect "${fx.spec.kind}" timed out after ${fx.attempt} attempt(s)`, attempts: fx.attempt, effect_id: fx.spec.effect_id },
            effect_id: fx.spec.effect_id,
            scope: fx.spec.scope,
          });
        }
      }
    }
  }

  /** Wait until all currently queued microtasks / in-flight effects & inbox items settle. */
  async drain(maxTicks = 500): Promise<void> {
    const isBusy = () =>
      [...this.entities.values()].some(
        (e) => e.inbox.length > 0 || e.in_flight_effects.size > 0 || this.hasRunnableActiveTurn(e),
      );
    for (let i = 0; i < maxTicks; i++) {
      await new Promise<void>((r) => setImmediate(r));
      if (!isBusy()) {
        await new Promise<void>((r) => setImmediate(r));
        if (!isBusy()) return;
      }
    }
  }

  // -------------------------------------------------------------------------
  // KernelClient Data-Plane Methods
  // -------------------------------------------------------------------------

  async putBlob(bytes: Uint8Array | string): Promise<BlobRef> {
    const buf = typeof bytes === 'string' ? Buffer.from(bytes, 'utf8') : bytes;
    const sha256 = createHash('sha256').update(buf).digest('hex');
    if (!this.blobs.has(sha256)) {
      this.blobs.set(sha256, new Uint8Array(buf));
    }
    return { sha256, size: buf.byteLength };
  }

  async getBlob(sha256: string): Promise<Uint8Array> {
    const buf = this.blobs.get(sha256);
    if (!buf) throw new Error(`Blob not found: ${sha256}`);
    return new Uint8Array(buf);
  }

  async getBlobText(sha256: string): Promise<string> {
    const buf = await this.getBlob(sha256);
    return Buffer.from(buf).toString('utf8');
  }

  async readLog<T = unknown>(
    entityType: string,
    entityId: string,
    logName: string,
    opts?: { fromSeq?: number; limit?: number },
  ): Promise<LogReadResponse<T>> {
    const rec = this.entities.get(formatEntityKey(entityType, entityId));
    if (!rec) return { first_seq: 0, next_seq: 0, entries: [] };
    const log = rec.logs.get(logName);
    if (!log) return { first_seq: 0, next_seq: 0, entries: [] };

    const fromSeq = opts?.fromSeq ?? log.first_seq;
    const limit = opts?.limit ?? 200;
    const entries: Array<LogEntry<T>> = [];
    for (const e of log.entries) {
      if (e.seq < fromSeq) continue;
      entries.push({ seq: e.seq, payload: structuredClone(e.payload) as T });
      if (entries.length >= limit) break;
    }
    return { first_seq: log.first_seq, next_seq: log.next_seq, entries };
  }

  async sendAction(entityType: string, entityId: string, kind: string, payload: unknown): Promise<void> {
    assertSerializable(payload, `action.${kind}`);
    const rec = this.getOrCreateEntity(entityType, entityId);
    this.enqueueInbox(rec, {
      id: this.nextId('inb'),
      item_type: 'action',
      kind,
      payload: cloneDurable(payload, `action.${kind}`),
    });
  }

  async sendUpdate<T = unknown>(entityType: string, entityId: string, kind: string, payload: unknown): Promise<T> {
    assertSerializable(payload, `update.${kind}`);
    const rec = this.getOrCreateEntity(entityType, entityId);
    const updateId = this.nextId('upd');
    return new Promise<T>((resolve, reject) => {
      this.pendingUpdates.set(updateId, {
        update_id: updateId,
        resolve: resolve as (v: unknown) => void,
        reject,
      });
      this.enqueueInbox(rec, {
        id: this.nextId('inb'),
        item_type: 'update',
        kind,
        payload: cloneDurable(payload, `update.${kind}`),
        update_id: updateId,
      });
    });
  }

  async resolvePromise(promiseId: string, payload: unknown): Promise<void> {
    assertSerializable(payload, `promise.${promiseId}`);
    const p = this.promises.get(promiseId);
    if (!p || p.resolved) return; // Idempotent!
    p.resolved = true;
    this.promises.delete(promiseId);
    const rec = this.entities.get(p.entity_key);
    if (!rec) return;
    if (p.scope && rec.cancelled_scopes.has(p.scope)) {
      this.metrics.droppedStaleEffects += 1;
      return;
    }
    this.enqueueInbox(rec, {
      id: this.nextId('inb'),
      item_type: 'promise_resolved',
      kind: p.on_resolve ?? '__promise_resolved',
      payload: cloneDurable(payload, `promise.${promiseId}`),
      promise_id: promiseId,
      scope: p.scope,
    });
  }

  async getHotState(entityType: string, entityId: string): Promise<HotStateResponse> {
    const rec = this.entities.get(formatEntityKey(entityType, entityId));
    if (!rec) {
      return { version: 0, schema_version: 0, hot_state: {}, log_cursors: {}, pinned_build: null };
    }
    return {
      version: rec.version,
      schema_version: rec.schema_version,
      hot_state: structuredClone(rec.hot_state),
      log_cursors: this.getLogCursors(rec),
      pinned_build: rec.pinned_build,
    };
  }

  subscribeStream(
    entityType: string,
    entityId: string,
    onChunk: (chunk: StreamChunkFrame) => void,
  ): () => void {
    const key = formatEntityKey(entityType, entityId);
    let set = this.streamSubscribers.get(key);
    if (!set) {
      set = new Set();
      this.streamSubscribers.set(key, set);
    }
    set.add(onChunk);
    return () => {
      set?.delete(onChunk);
    };
  }

  // -------------------------------------------------------------------------
  // Worker Bidi Stream Connection
  // -------------------------------------------------------------------------

  async connectWorker(registration: Omit<RegisterFrame, 'type'>): Promise<WorkerConnection> {
    const worker: ConnectedWorker = {
      worker_id: registration.worker_id,
      entity_types: new Set(registration.entity_types),
      build_id: registration.build_id,
      max_in_flight_transitions: registration.max_in_flight_transitions,
      max_in_flight_effects: registration.max_in_flight_effects,
      handlers: new Set(),
      closed: false,
    };
    this.workers.set(worker.worker_id, worker);

    // Check if any waiting entities can now be activated on this worker
    queueMicrotask(() => {
      for (const rec of this.entities.values()) {
        if (rec.active_worker_id === null && (rec.inbox.length > 0 || this.hasRunnableActiveTurn(rec))) {
          this.tryActivate(rec);
        }
        for (const fx of rec.in_flight_effects.values()) {
          if (!fx.dispatched_to_worker && !fx.completed && !fx.cancelled) {
            this.dispatchEffectToWorker(rec, fx);
          }
        }
      }
    });

    return {
      send: (frame: WorkerToServerFrame) => {
        if (worker.closed) return;
        this.handleWorkerFrame(worker, frame);
      },
      onFrame: (handler: (frame: ServerToWorkerFrame) => void) => {
        worker.handlers.add(handler);
        return () => {
          worker.handlers.delete(handler);
        };
      },
      close: async () => {
        if (worker.closed) return;
        worker.closed = true;
        this.workers.delete(worker.worker_id);
        for (const rec of this.entities.values()) {
          if (rec.active_worker_id === worker.worker_id) {
            rec.active_worker_id = null;
          }
        }
      },
    };
  }

  private emitToWorker(worker: ConnectedWorker, frame: ServerToWorkerFrame): void {
    if (worker.closed) return;
    queueMicrotask(() => {
      if (worker.closed) return;
      for (const h of worker.handlers) {
        h(frame);
      }
    });
  }

  private pickWorkerForEntity(rec: EntityRecord): ConnectedWorker | undefined {
    for (const w of this.workers.values()) {
      if (w.closed) continue;
      if (!w.entity_types.has(rec.entity_type)) continue;
      if (rec.pinned_build !== null && w.build_id !== rec.pinned_build) continue;
      return w;
    }
    return undefined;
  }

  private enqueueInbox(rec: EntityRecord, item: InboxItem): void {
    rec.inbox.push(item);
    if (rec.active_worker_id) {
      const worker = this.workers.get(rec.active_worker_id);
      if (worker && !worker.closed) {
        this.emitToWorker(worker, {
          type: 'InboxBatch',
          entity_key: rec.entity_key,
          fence_token: rec.fence_token,
          items: [item],
        });
        return;
      }
      rec.active_worker_id = null;
    }
    this.scheduleActivation(rec);
  }

  private scheduleActivation(rec: EntityRecord): void {
    queueMicrotask(() => this.tryActivate(rec));
  }

  private tryActivate(rec: EntityRecord): void {
    if (rec.active_worker_id !== null) return;
    if (rec.inbox.length === 0 && !this.hasRunnableActiveTurn(rec)) return;
    const worker = this.pickWorkerForEntity(rec);
    if (!worker) return;

    rec.active_worker_id = worker.worker_id;
    rec.fence_token += 1;
    this.metrics.coldWakes += 1;

    // Realistic cold wake: hydrate ONLY hot_state from persisted snapshot (never logs/blobs!)
    const hydratedHot = JSON.parse(rec.persisted_hot_json) as Record<string, unknown>;
    const frame: ActivateFrame = {
      type: 'Activate',
      entity_key: rec.entity_key,
      fence_token: rec.fence_token,
      version: rec.version,
      schema_version: rec.schema_version,
      hot_state: hydratedHot,
      log_cursors: this.getLogCursors(rec),
      cancelled_scopes: [...rec.cancelled_scopes],
      inbox: [...rec.inbox],
      pinned_build: rec.pinned_build,
    };
    this.emitToWorker(worker, frame);
  }

  private dispatchEffectToWorker(rec: EntityRecord, fx: PendingEffect): void {
    if (fx.completed || fx.cancelled) return;
    const worker =
      (rec.active_worker_id ? this.workers.get(rec.active_worker_id) : undefined) ??
      this.pickWorkerForEntity(rec);
    if (!worker || worker.closed) return;

    fx.dispatched_to_worker = worker.worker_id;
    this.metrics.effectsDispatched += 1;

    const frame: DispatchEffectFrame = {
      type: 'DispatchEffect',
      entity_key: rec.entity_key,
      effect_id: fx.spec.effect_id,
      scope: fx.spec.scope,
      kind: fx.spec.kind,
      payload: structuredClone(fx.spec.payload),
      idempotency_key: fx.idempotency_key,
      attempt: fx.attempt,
    };
    this.emitToWorker(worker, frame);
  }

  // -------------------------------------------------------------------------
  // Worker -> Server Frame Handling
  // -------------------------------------------------------------------------

  private handleWorkerFrame(worker: ConnectedWorker, frame: WorkerToServerFrame): void {
    switch (frame.type) {
      case 'Register': {
        worker.build_id = frame.build_id;
        worker.entity_types = new Set(frame.entity_types);
        break;
      }
      case 'StreamChunk': {
        // Ephemeral stream plane: lock-free, bypasses entity mutex and WAL completely!
        this.metrics.streamChunksEmitted += 1;
        const subs = this.streamSubscribers.get(frame.entity_key);
        if (subs) {
          for (const cb of subs) cb(frame);
        }
        break;
      }
      case 'EffectResult': {
        this.handleEffectResult(frame);
        break;
      }
      case 'Commit': {
        this.handleCommit(worker, frame);
        break;
      }
    }
  }

  private handleEffectResult(frame: EffectResultFrame): void {
    const rec = this.entities.get(frame.entity_key);
    if (!rec) return;

    // Runtime generation / scope fencing: drop late completions for cancelled scopes!
    if (frame.scope && rec.cancelled_scopes.has(frame.scope)) {
      this.metrics.droppedStaleEffects += 1;
      return;
    }

    // Deduplicate duplicate effect deliveries
    if (rec.completed_effects.has(frame.effect_id)) {
      this.metrics.droppedDuplicateEffects += 1;
      return;
    }

    const pending = rec.in_flight_effects.get(frame.effect_id);
    if (!pending) {
      // Stale or unknown effect
      this.metrics.droppedStaleEffects += 1;
      return;
    }

    if (pending.cancelled) {
      this.metrics.droppedStaleEffects += 1;
      return;
    }

    if (!frame.ok) {
      const maxAttempts = pending.spec.retry?.max_attempts ?? 1;
      if (pending.attempt < maxAttempts) {
        pending.attempt += 1;
        this.metrics.effectsRetried += 1;
        this.dispatchEffectToWorker(rec, pending);
        return;
      }
    }

    pending.completed = true;
    rec.in_flight_effects.delete(frame.effect_id);
    rec.completed_effects.add(frame.effect_id);

    const inboxItem: InboxItem = frame.ok
      ? {
          id: this.nextId('inb'),
          item_type: 'effect_ok',
          kind: pending.spec.on_ok ?? '__effect_ok',
          payload: cloneDurable(frame.payload, 'effect_ok'),
          effect_id: frame.effect_id,
          scope: frame.scope,
        }
      : {
          id: this.nextId('inb'),
          item_type: 'effect_err',
          kind: pending.spec.on_err ?? '__effect_err',
          payload: cloneDurable(
            {
              error: typeof frame.payload === 'string' ? frame.payload : (frame.payload as { error?: string })?.error ?? String(frame.payload),
              attempts: pending.attempt,
              effect_id: frame.effect_id,
              raw: frame.payload,
            },
            'effect_err',
          ),
          effect_id: frame.effect_id,
          scope: frame.scope,
        };

    this.enqueueInbox(rec, inboxItem);

    // Fault injection: duplicate effect result delivery
    if (this.faults.duplicateEffectResults) {
      this.handleEffectResult(frame);
    }
  }

  private handleCommit(worker: ConnectedWorker, frame: CommitFrame): void {
    const { entityType, entityId } = parseEntityKey(frame.entity_key);
    const rec = this.getOrCreateEntity(entityType, entityId);

    // 1. Check fence token & expected version
    if (rec.active_worker_id !== worker.worker_id || frame.fence_token !== rec.fence_token) {
      this.emitToWorker(worker, {
        type: 'CommitErr',
        request_id: frame.request_id,
        entity_key: frame.entity_key,
        code: 'STALE_FENCE',
        message: `Fence mismatch: got ${frame.fence_token}, active ${rec.fence_token}`,
      });
      return;
    }

    if (frame.expected_version !== rec.version) {
      this.emitToWorker(worker, {
        type: 'CommitErr',
        request_id: frame.request_id,
        entity_key: frame.entity_key,
        code: 'VERSION_CONFLICT',
        message: `Expected version ${frame.expected_version}, actual ${rec.version}`,
      });
      return;
    }

    // Measure exact wire bytes for metrics
    const wireBytes = Buffer.byteLength(JSON.stringify(frame), 'utf8');
    const hotOpBytes = Buffer.byteLength(JSON.stringify(frame.hot_ops), 'utf8');
    const logOpBytes = Buffer.byteLength(JSON.stringify(frame.log_ops), 'utf8');

    // 2. Apply HotOps atomically
    try {
      for (const op of frame.hot_ops) {
        if ('value' in op) assertSerializable(op.value, `hot_op.${op.path.join('.')}`);
      }
      applyHotOps(rec.hot_state, frame.hot_ops);
    } catch (err) {
      this.emitToWorker(worker, {
        type: 'CommitErr',
        request_id: frame.request_id,
        entity_key: frame.entity_key,
        code: 'INVALID_HOT_OP',
        message: (err as Error).message,
      });
      return;
    }

    // 3. Apply LogOps atomically
    for (const lop of frame.log_ops) {
      let log = rec.logs.get(lop.log);
      if (!log) {
        log = { first_seq: 0, next_seq: 0, entries: [] };
        rec.logs.set(lop.log, log);
      }
      if (lop.op === 'append') {
        for (const entry of lop.entries) {
          const clean = cloneDurable(entry, `log.${lop.log}`);
          log.entries.push({ seq: log.next_seq, payload: clean });
          log.next_seq += 1;
          this.metrics.logAppendCount += 1;
          if (lop.log === '__turn_journal') {
            this.metrics.turnJournalAppendBytes += Buffer.byteLength(JSON.stringify(clean), 'utf8');
          }
        }
      } else if (lop.op === 'trim_before') {
        if (lop.before_seq > log.first_seq) {
          log.first_seq = Math.min(lop.before_seq, log.next_seq);
          log.entries = log.entries.filter((e) => e.seq >= log.first_seq);
          if (lop.log === '__turn_journal') {
            this.metrics.turnJournalTrimCount += 1;
          }
        }
      }
    }

    // 4. Advance version, LSN, schema_version, pinned_build, persist hot JSON
    rec.version += 1;
    this.globalLsn += 1;
    rec.lsn = this.globalLsn;
    rec.schema_version = frame.schema_version;
    if (frame.pinned_build !== undefined) {
      rec.pinned_build = frame.pinned_build;
    }
    rec.persisted_hot_json = JSON.stringify(rec.hot_state);
    rec.commit_count += 1;

    // Update metrics
    this.metrics.commitCount += 1;
    this.metrics.commitWireBytes += wireBytes;
    this.metrics.hotOpCount += frame.hot_ops.length;
    this.metrics.hotOpBytes += hotOpBytes;
    this.metrics.logOpBytes += logOpBytes;

    // 5. Consume processed inbox items
    if (frame.consumed_inbox_ids && frame.consumed_inbox_ids.length > 0) {
      const consumed = new Set(frame.consumed_inbox_ids);
      rec.inbox = rec.inbox.filter((item) => !consumed.has(item.id));
    } else if (rec.inbox.length > 0) {
      rec.inbox.shift();
    }

    // 6. Process cancel_scopes (generation fencing + in-flight cancellation)
    for (const scope of frame.cancel_scopes) {
      rec.cancelled_scopes.add(scope);
      // Cancel in-flight effects in this scope
      for (const fx of rec.in_flight_effects.values()) {
        if (fx.spec.scope === scope && !fx.completed) {
          fx.cancelled = true;
          rec.in_flight_effects.delete(fx.spec.effect_id);
          const targetWorker = fx.dispatched_to_worker ? this.workers.get(fx.dispatched_to_worker) : undefined;
          if (targetWorker && !targetWorker.closed) {
            this.emitToWorker(targetWorker, {
              type: 'CancelEffect',
              entity_key: rec.entity_key,
              effect_id: fx.spec.effect_id,
              scope,
            });
          }
          // Fault injection: simulate a late completion arriving AFTER cancellation
          if (this.faults.injectLateStaleEffect) {
            queueMicrotask(() => {
              this.handleEffectResult({
                type: 'EffectResult',
                entity_key: rec.entity_key,
                effect_id: fx.spec.effect_id,
                scope,
                ok: true,
                payload: { stale: true, fromCancelledScope: scope },
              });
            });
          }
        }
      }
      // Remove any already-queued inbox items from this cancelled scope
      rec.inbox = rec.inbox.filter((item) => item.scope !== scope);
      // Cancel promises & timers in this scope
      for (const p of this.promises.values()) {
        if (p.entity_key === rec.entity_key && p.scope === scope) {
          p.resolved = true;
          this.promises.delete(p.promise_id);
        }
      }
      for (const t of this.timers.values()) {
        if (t.entity_key === rec.entity_key && t.scope === scope) {
          t.fired = true;
          this.timers.delete(t.timer_id);
        }
      }
    }

    // 7. Register new promises
    for (const p of frame.promises) {
      this.promises.set(p.promise_id, {
        promise_id: p.promise_id,
        entity_key: rec.entity_key,
        scope: p.scope,
        on_resolve: p.on_resolve,
        on_timeout: p.on_timeout,
        deadline_ms: p.timeout_ms !== undefined ? this.clock.now() + p.timeout_ms : undefined,
        resolved: false,
      });
    }

    // 8. Register new timers
    for (const t of frame.timers) {
      this.timers.set(t.timer_id, {
        timer_id: t.timer_id,
        entity_key: rec.entity_key,
        scope: t.scope,
        fire_at_ms: this.clock.now() + t.fire_after_ms,
        action_kind: t.action_kind,
        payload: cloneDurable(t.payload, `timer.${t.timer_id}`),
        fired: false,
      });
    }

    // 9. Resolve update replies
    for (const r of frame.replies) {
      const pending = this.pendingUpdates.get(r.update_id);
      if (pending) {
        this.pendingUpdates.delete(r.update_id);
        if (r.ok) pending.resolve(r.payload);
        else pending.reject(new Error(typeof r.payload === 'string' ? r.payload : JSON.stringify(r.payload)));
      }
    }

    // 10. Atomic cross-entity sends / spawns
    if (frame.sends) {
      for (const s of frame.sends) {
        const parsed = parseEntityKey(s.entity_key);
        const target = this.getOrCreateEntity(parsed.entityType, parsed.entityId);
        this.enqueueInbox(target, {
          id: this.nextId('inb'),
          item_type: 'action',
          kind: s.kind,
          payload: cloneDurable(s.payload, `send.${s.kind}`),
        });
      }
    }

    // 11. Atomic promise resolutions (e.g. child agent replying to parent promise)
    if (frame.resolve_promises) {
      for (const rp of frame.resolve_promises) {
        void this.resolvePromise(rp.promise_id, rp.payload);
      }
    }

    // 12. Dispatch newly emitted effects
    const newEffects: PendingEffect[] = [];
    for (let i = 0; i < frame.effects.length; i++) {
      const spec = frame.effects[i]!;
      const idempotency_key = `${rec.entity_key}:${rec.version}:${i}:${spec.effect_id}`;
      const pendingFx: PendingEffect = {
        spec,
        entity_key: rec.entity_key,
        idempotency_key,
        attempt: 1,
        completed: false,
        cancelled: false,
        deadline_ms: spec.timeout_ms !== undefined ? this.clock.now() + spec.timeout_ms : undefined,
      };
      rec.in_flight_effects.set(spec.effect_id, pendingFx);
      newEffects.push(pendingFx);
    }

    // 13. Fault injection: crash worker right after durable commit (before or after ack)
    const shouldCrashGlobal =
      this.faults.crashAfterCommit !== undefined && this.metrics.commitCount === this.faults.crashAfterCommit;
    const shouldCrashEntity =
      this.faults.crashEntityAfterCommit !== undefined &&
      this.faults.crashEntityAfterCommit.entityKey === rec.entity_key &&
      rec.commit_count === this.faults.crashEntityAfterCommit.afterCommits;

    if (shouldCrashGlobal || shouldCrashEntity) {
      if (shouldCrashGlobal) this.faults.crashAfterCommit = undefined;
      if (shouldCrashEntity) this.faults.crashEntityAfterCommit = undefined;
      // Crash worker immediately (effects stay durable in rec.in_flight_effects and get dispatched to surviving worker!)
      queueMicrotask(() => {
        this.crashWorker(worker.worker_id);
        for (const fx of newEffects) {
          if (!fx.dispatched_to_worker) this.dispatchEffectToWorker(rec, fx);
        }
      });
      return;
    }

    // 14. Send CommitAck (unless fault-injected dropped ack)
    if (this.faults.dropCommitAckAt !== undefined && this.metrics.commitCount === this.faults.dropCommitAckAt) {
      this.faults.dropCommitAckAt = undefined;
    } else {
      this.emitToWorker(worker, {
        type: 'CommitAck',
        request_id: frame.request_id,
        entity_key: rec.entity_key,
        version: rec.version,
        lsn: rec.lsn,
        log_cursors: this.getLogCursors(rec),
      });
    }

    // 15. Dispatch effects after ack is queued
    for (const fx of newEffects) {
      this.dispatchEffectToWorker(rec, fx);
    }
  }
}
