import {
  applyHotOps,
  cloneDurable,
  createHotDraft,
  parseEntityKey,
  type CommitAckFrame,
  type CommitFrame,
  type CrossEntitySendSpec,
  type HotOp,
  type InboxItem,
  type KernelClient,
  type LogCursor,
  type LogOp,
  type PromiseResolveOp,
  type PromiseSpec,
  type Serializable,
  type ServerToWorkerFrame,
  type TimerSpec,
  type UpdateReplySpec,
  type WorkerConnection,
} from '../../kernel-client/src/index.js';
import {
  JournalCapExceededError,
  NonDeterminismError,
  TurnCancelledError,
  runActorMigrations,
} from './define-actor.js';
import type {
  ActorContext,
  ActorDefinition,
  ActorSpecShape,
  ContinueWithSentinel,
  ExclusiveHandlerFn,
  SharedActorContext,
  SharedHandlerDef,
  StepExecutionContext,
  StepOptions,
  ValidatedActorHot,
  WaitPromiseOptions,
  WaitPromiseResult,
} from './types.js';

const TURN_JOURNAL_LOG = '__turn_journal';
const ACTIVE_TURN_KEY = '__activeTurn';
const STEERING_QUEUE_KEY = '__steeringQueue';
const INTERNAL_RESUME_KIND = '__actor_resume';

interface TurnJournalEntry {
  key: string;
  kind: 'step' | 'promise' | 'sleep' | 'uuid' | 'now' | 'steer' | 'spawn' | 'timer';
  ok: boolean;
  value: unknown;
}

interface ActiveTurnState {
  turnId: string;
  handler: string;
  input: unknown;
  updateId?: string;
  startedAtMs: number;
  waitingPromiseId?: string;
  waitingPromiseKey?: string;
  waitingTimerId?: string;
  waitingTimerKey?: string;
  cancelled?: boolean;
}

class SuspendTurnSignal {
  readonly reason: 'promise' | 'sleep';
  constructor(reason: 'promise' | 'sleep') {
    this.reason = reason;
  }
}

interface ResidentActor {
  entityKey: string;
  entityType: string;
  entityId: string;
  fenceToken: number;
  version: number;
  schemaVersion: number;
  hotState: Record<string, unknown>;
  logCursors: Record<string, LogCursor>;
  inbox: InboxItem[];
  exclusiveRunning: boolean;
  needsMigrationCommit: boolean;
  /** Serializes commits on this entity so parallel Promise.all steps never race expected_version */
  commitChain: Promise<void>;
  /** AbortController for the currently active turn's in-flight steps */
  activeTurnAbort: AbortController | null;
  /** Live in-memory active turn id (even before first commit finishes) */
  liveTurnId: string | null;
  /** Local cancelled flag set by shared `cancel` handler */
  liveCancelled: boolean;
  /** Turn counter for deterministic IDs */
  turnSeq: number;
}

export interface ActorWorkerOptions {
  workerId: string;
  buildId: string;
  /** Optional clock provider (pass `kernel.clock` in tests for deterministic `ctx.now()`). */
  clock?: { now(): number };
  maxInFlightTransitions?: number;
  maxInFlightEffects?: number;
  onError?: (err: Error, context: string) => void;
}

function isSharedHandler(h: unknown): h is SharedHandlerDef<ActorSpecShape, unknown, unknown> {
  return typeof h === 'object' && h !== null && (h as { mode?: string }).mode === 'shared';
}

function isContinueWith(v: unknown): v is ContinueWithSentinel {
  return typeof v === 'object' && v !== null && (v as { __continueWith?: boolean }).__continueWith === true;
}

/**
 * Track 2 Runtime Worker: Turn-Scoped Micro-Journal Coroutines on Partitioned Kernel v2.
 *
 * Key invariants:
 * - Exclusive async handlers persist step outputs in `logs.__turn_journal` and auto-pin `pinned_build`.
 * - Handler return or `ctx.continueWith` atomically trims `logs.__turn_journal` via `trim_before`
 *   and clears `pinned_build: null` — zero replay and zero journal overhead between turns!
 * - Shared handlers (`mode: 'shared'`) run immediately even while an exclusive turn is active/suspended.
 */
export class ActorWorker {
  private readonly kernel: KernelClient;
  private readonly opts: ActorWorkerOptions;
  private readonly actors = new Map<string, ActorDefinition<ActorSpecShape>>();
  private readonly entities = new Map<string, ResidentActor>();
  private readonly pendingCommits = new Map<
    string,
    { resolve: (ack: CommitAckFrame) => void; reject: (err: Error) => void }
  >();
  private readonly streamSubSeqs = new Map<string, number>();
  private conn: WorkerConnection | null = null;
  private reqSeq = 0;
  private stopping = false;

  constructor(kernel: KernelClient, opts: ActorWorkerOptions) {
    this.kernel = kernel;
    this.opts = opts;
  }

  register<Spec extends ActorSpecShape>(actor: ActorDefinition<Spec>): this {
    this.actors.set(actor.type, actor as unknown as ActorDefinition<ActorSpecShape>);
    return this;
  }

  async start(): Promise<void> {
    this.stopping = false;
    this.conn = await this.kernel.connectWorker({
      worker_id: this.opts.workerId,
      entity_types: [...this.actors.keys()],
      build_id: this.opts.buildId,
      max_in_flight_transitions: this.opts.maxInFlightTransitions ?? 64,
      max_in_flight_effects: this.opts.maxInFlightEffects ?? 64,
    });
    this.conn.onFrame((frame) => this.onServerFrame(frame));
  }

  async stop(): Promise<void> {
    this.stopping = true;
    for (const r of this.entities.values()) {
      r.activeTurnAbort?.abort();
    }
    for (const p of this.pendingCommits.values()) {
      p.reject(new Error('ActorWorker stopped'));
    }
    this.pendingCommits.clear();
    this.entities.clear();
    if (this.conn) {
      await this.conn.close();
      this.conn = null;
    }
  }

  evictLocalCache(): void {
    this.entities.clear();
  }

  releaseEntity(entityType: string, entityId: string): void {
    const key = `${entityType}:${entityId}`;
    const resident = this.entities.get(key);
    if (!resident) return;
    this.entities.delete(key);
    this.conn?.send({ type: 'Release', entity_key: key, fence_token: resident.fenceToken });
  }

  releaseAll(): void {
    for (const [key, resident] of [...this.entities.entries()]) {
      if (resident.exclusiveRunning) continue;
      this.entities.delete(key);
      this.conn?.send({ type: 'Release', entity_key: key, fence_token: resident.fenceToken });
    }
  }

  private nowMs(): number {
    return this.opts.clock ? this.opts.clock.now() : Date.now();
  }

  private onServerFrame(frame: ServerToWorkerFrame): void {
    switch (frame.type) {
      case 'Activate': {
        const { entityType, entityId } = parseEntityKey(frame.entity_key);
        const actor = this.actors.get(entityType);
        if (!actor) return;

        let hotState: Record<string, unknown>;
        let needsMigrationCommit = false;
        if (frame.version === 0 && Object.keys(frame.hot_state).length === 0) {
          hotState = structuredClone(actor.initial());
        } else if (frame.schema_version !== actor.schemaVersion) {
          try {
            hotState = runActorMigrations(
              frame.entity_key,
              frame.hot_state,
              frame.schema_version,
              actor,
            );
            needsMigrationCommit = true;
          } catch (err) {
            this.reportError(err as Error, `migration:${frame.entity_key}`);
            return;
          }
        } else {
          hotState = frame.hot_state;
        }

        const resident: ResidentActor = {
          entityKey: frame.entity_key,
          entityType,
          entityId,
          fenceToken: frame.fence_token,
          version: frame.version,
          schemaVersion: actor.schemaVersion,
          hotState,
          logCursors: { ...frame.log_cursors },
          inbox: [...frame.inbox],
          exclusiveRunning: false,
          needsMigrationCommit,
          commitChain: Promise.resolve(),
          activeTurnAbort: null,
          liveTurnId: null,
          liveCancelled: false,
          turnSeq: typeof hotState.__actorTurnSeq === 'number' ? hotState.__actorTurnSeq : 0,
        };
        this.entities.set(frame.entity_key, resident);
        this.dispatchIncoming(resident);
        break;
      }

      case 'InboxBatch': {
        const resident = this.entities.get(frame.entity_key);
        if (!resident || resident.fenceToken !== frame.fence_token) return;
        resident.inbox.push(...frame.items);
        this.dispatchIncoming(resident);
        break;
      }

      case 'Deactivate': {
        const r = this.entities.get(frame.entity_key);
        r?.activeTurnAbort?.abort();
        this.entities.delete(frame.entity_key);
        break;
      }

      case 'CommitAck': {
        const p = this.pendingCommits.get(frame.request_id);
        if (p) {
          this.pendingCommits.delete(frame.request_id);
          p.resolve(frame);
        }
        break;
      }

      case 'CommitErr': {
        const p = this.pendingCommits.get(frame.request_id);
        if (p) {
          this.pendingCommits.delete(frame.request_id);
          p.reject(new Error(`CommitErr [${frame.code}]: ${frame.message}`));
        }
        break;
      }
    }
  }

  /**
   * Partition incoming inbox items:
   * - Shared handlers run IMMEDIATELY (non-exclusive, never blocked by a running turn).
   * - Internal resume events (promise resolved / sleep timer fired) record into __turn_journal & resume.
   * - Exclusive handlers run strictly one at a time in FIFO order.
   */
  private dispatchIncoming(resident: ResidentActor): void {
    const actor = this.actors.get(resident.entityType);
    if (!actor) return;

    // 1. Drain and run any shared handlers immediately!
    const remaining: InboxItem[] = [];
    for (const item of resident.inbox) {
      const def = actor.handlers[item.kind];
      if (def && isSharedHandler(def)) {
        void this.runSharedHandler(resident, def, item).catch((err) => this.reportError(err as Error, `shared:${resident.entityKey}:${item.kind}`));
      } else {
        remaining.push(item);
      }
    }
    resident.inbox = remaining;

    // 2. Drive the exclusive turn loop if not already active
    if (!resident.exclusiveRunning) {
      void this.driveExclusiveLoop(resident);
    }
  }

  private async runSharedHandler(
    resident: ResidentActor,
    def: SharedHandlerDef<ActorSpecShape, unknown, unknown>,
    item: InboxItem,
  ): Promise<void> {
    await this.serializedCommit(resident, async () => {
      const draftSession = createHotDraft(resident.hotState);
      const cancelScopes: string[] = [];
      let steeringPushed = false;

      const sharedCtx: SharedActorContext<ActorSpecShape> = {
        entityId: resident.entityId,
        entityType: resident.entityType,
        hot: draftSession.draft as ValidatedActorHot<ActorSpecShape>,
        pushSteering(message: unknown) {
          const clean = cloneDurable(message, 'steer');
          const d = draftSession.draft as Record<string, unknown>;
          if (!Array.isArray(d[STEERING_QUEUE_KEY])) {
            d[STEERING_QUEUE_KEY] = [clean];
          } else {
            (d[STEERING_QUEUE_KEY] as unknown[]).push(clean);
          }
          steeringPushed = true;
        },
        cancelActiveTurn() {
          const active = draftSession.draft[ACTIVE_TURN_KEY] as ActiveTurnState | null | undefined;
          const turnId = resident.liveTurnId ?? active?.turnId ?? null;
          if (!turnId) return false;
          resident.liveCancelled = true;
          resident.activeTurnAbort?.abort();
          cancelScopes.push(turnId);
          if (active) {
            active.cancelled = true;
          }
          return true;
        },
        isTurnActive() {
          return resident.liveTurnId !== null || Boolean(resident.hotState[ACTIVE_TURN_KEY]);
        },
        get activeTurnId() {
          const active = resident.hotState[ACTIVE_TURN_KEY] as ActiveTurnState | null | undefined;
          return resident.liveTurnId ?? active?.turnId ?? null;
        },
      };

      const replies: UpdateReplySpec[] = [];
      try {
        const output = def.run(sharedCtx, item.payload);
        if (item.item_type === 'update' && item.update_id) {
          replies.push({
            update_id: item.update_id,
            ok: true,
            payload: cloneDurable(output, `shared.${item.kind}.output`),
          });
        }
      } catch (err) {
        if (item.item_type === 'update' && item.update_id) {
          replies.push({
            update_id: item.update_id,
            ok: false,
            payload: (err as Error).message,
          });
        } else {
          this.reportError(err as Error, `shared:${resident.entityKey}:${item.kind}`);
        }
      }

      const rawOps = draftSession.getOps();
      let hotOps: HotOp[];
      if (resident.version === 0 || resident.needsMigrationCommit) {
        hotOps = [{ op: 'set', path: [], value: draftSession.snapshot() }];
      } else {
        hotOps = rawOps;
      }

      // If cancelling a suspended (hibernated) turn, clean up its journal & unpin immediately!
      const logOps: LogOp[] = [];
      let pinnedBuild: string | null | undefined = undefined;
      if (cancelScopes.length > 0 && !resident.exclusiveRunning) {
        const active = resident.hotState[ACTIVE_TURN_KEY] as ActiveTurnState | null | undefined;
        if (active) {
          hotOps.push({ op: 'set', path: [ACTIVE_TURN_KEY], value: null });
          const jCursor = resident.logCursors[TURN_JOURNAL_LOG];
          if (jCursor && jCursor.next_seq > jCursor.first_seq) {
            logOps.push({ op: 'trim_before', log: TURN_JOURNAL_LOG, before_seq: jCursor.next_seq });
          }
          pinnedBuild = null;
        }
      }

      const ack = await this.sendCommit(resident, {
        hotOps,
        logOps,
        effects: [],
        cancelScopes,
        promises: [],
        timers: [],
        replies,
        sends: [],
        resolvePromises: [],
        pinnedBuild,
        active: pinnedBuild === null ? false : undefined,
        consumedInboxIds: [item.id],
      });

      resident.version = ack.version;
      applyHotOps(resident.hotState, hotOps);
      if (steeringPushed && !Array.isArray(resident.hotState[STEERING_QUEUE_KEY])) {
        resident.hotState[STEERING_QUEUE_KEY] = draftSession.snapshot()[STEERING_QUEUE_KEY];
      }
      resident.logCursors = { ...ack.log_cursors };
      resident.needsMigrationCommit = false;
    });

    // If cancellation freed a suspended turn, drive next queued exclusive item!
    if (!resident.exclusiveRunning && resident.inbox.length > 0) {
      void this.driveExclusiveLoop(resident);
    }
  }

  private async driveExclusiveLoop(resident: ResidentActor): Promise<void> {
    if (resident.exclusiveRunning) return;
    resident.exclusiveRunning = true;
    try {
      const actor = this.actors.get(resident.entityType);
      if (!actor) return;

      while (true) {
        // 1. Check for persisted active turn needing resume or recovery!
        const persistedActive = resident.hotState[ACTIVE_TURN_KEY] as ActiveTurnState | null | undefined;
        if (persistedActive) {
          // Check if waiting on a promise or sleep timer
          if (persistedActive.waitingPromiseId || persistedActive.waitingTimerId) {
            const resumeIdx = resident.inbox.findIndex(
              (i) =>
                i.kind === INTERNAL_RESUME_KIND ||
                (persistedActive.waitingPromiseId && i.promise_id === persistedActive.waitingPromiseId) ||
                (persistedActive.waitingTimerId && i.timer_id === persistedActive.waitingTimerId),
            );
            if (resumeIdx === -1) {
              // Still suspended waiting on external promise/timer -> exit loop cleanly (passivatable!)
              break;
            }
            const resumeItem = resident.inbox.splice(resumeIdx, 1)[0]!;
            await this.recordResumeAndContinue(resident, persistedActive, resumeItem);
          }

          // Run/replay the active turn to completion or next suspension
          const latestActive = resident.hotState[ACTIVE_TURN_KEY] as ActiveTurnState | null | undefined;
          if (!latestActive) continue;
          const suspended = await this.executeExclusiveTurn(resident, actor, latestActive, undefined);
          if (suspended) break;
          continue;
        }

        // 2. Otherwise pull next exclusive inbox item
        if (resident.inbox.length === 0) break;
        const item = resident.inbox.shift()!;

        // Ignore orphaned resume events for already-cancelled/finished turns
        if (item.kind === INTERNAL_RESUME_KIND) {
          await this.serializedCommit(resident, async () => {
            const ack = await this.sendCommit(resident, {
              hotOps: [],
              logOps: [],
              effects: [],
              cancelScopes: [],
              promises: [],
              timers: [],
              replies: [],
              sends: [],
              resolvePromises: [],
              consumedInboxIds: [item.id],
            });
            resident.version = ack.version;
            resident.logCursors = { ...ack.log_cursors };
          });
          continue;
        }

        const def = actor.handlers[item.kind];
        if (!def || isSharedHandler(def)) {
          if (item.item_type === 'update' && item.update_id) {
            await this.replyUpdateError(resident, item, `Unknown exclusive handler "${item.kind}"`);
          }
          continue;
        }

        resident.turnSeq += 1;
        const turnState: ActiveTurnState = {
          turnId: `t${resident.turnSeq}`,
          handler: item.kind,
          input: item.payload,
          updateId: item.update_id,
          startedAtMs: this.nowMs(),
        };

        const suspended = await this.executeExclusiveTurn(resident, actor, turnState, item);
        if (suspended) break;
      }
    } catch (err) {
      this.reportError(err as Error, `exclusive:${resident.entityKey}`);
      this.entities.delete(resident.entityKey);
    } finally {
      resident.exclusiveRunning = false;
      resident.liveTurnId = null;
      resident.activeTurnAbort = null;
      resident.liveCancelled = false;
    }
  }

  private async recordResumeAndContinue(
    resident: ResidentActor,
    active: ActiveTurnState,
    resumeItem: InboxItem,
  ): Promise<void> {
    await this.serializedCommit(resident, async () => {
      let entry: TurnJournalEntry;
      if (active.waitingPromiseKey) {
        const timedOut = resumeItem.item_type === 'promise_timeout';
        entry = {
          key: active.waitingPromiseKey,
          kind: 'promise',
          ok: true,
          value: timedOut
            ? { resolved: false, timedOut: true }
            : { resolved: true, timedOut: false, value: resumeItem.payload },
        };
      } else {
        entry = {
          key: active.waitingTimerKey ?? `sleep:${resumeItem.timer_id}`,
          kind: 'sleep',
          ok: true,
          value: { fired: true },
        };
      }

      const nextActive: ActiveTurnState = {
        ...active,
        waitingPromiseId: undefined,
        waitingPromiseKey: undefined,
        waitingTimerId: undefined,
        waitingTimerKey: undefined,
      };
      const hotOps: HotOp[] = [{ op: 'set', path: [ACTIVE_TURN_KEY], value: nextActive }];
      const logOps: LogOp[] = [{ op: 'append', log: TURN_JOURNAL_LOG, entries: [entry] }];

      const ack = await this.sendCommit(resident, {
        hotOps,
        logOps,
        effects: [],
        cancelScopes: [],
        promises: [],
        timers: [],
        replies: [],
        sends: [],
        resolvePromises: [],
        pinnedBuild: this.opts.buildId,
        active: true,
        consumedInboxIds: [resumeItem.id],
      });
      resident.version = ack.version;
      resident.hotState[ACTIVE_TURN_KEY] = nextActive;
      resident.logCursors = { ...ack.log_cursors };
    });
  }

  /**
   * Execute (or replay-and-resume) one exclusive turn.
   * Returns `true` if the turn suspended cleanly (waiting on promise/sleep), `false` if completed/cancelled.
   */
  private async executeExclusiveTurn(
    resident: ResidentActor,
    actor: ActorDefinition<ActorSpecShape>,
    turnState: ActiveTurnState,
    initialInboxItem: InboxItem | undefined,
  ): Promise<boolean> {
    const handlerDef = actor.handlers[turnState.handler];
    if (!handlerDef || isSharedHandler(handlerDef)) {
      throw new Error(`Handler "${turnState.handler}" is not an exclusive handler`);
    }
    const handlerFn = handlerDef as ExclusiveHandlerFn<ActorSpecShape, unknown, unknown>;
    const maxJournal = actor.maxJournalEntries ?? 200;

    // Load current turn's micro-journal (EMPTY on fresh turns = 0 reads on fresh turn!)
    const journalByKey = new Map<string, TurnJournalEntry>();
    const journalCursor = resident.logCursors[TURN_JOURNAL_LOG];
    const hasExistingJournal =
      journalCursor !== undefined && journalCursor.next_seq > journalCursor.first_seq;

    if (hasExistingJournal) {
      const res = await this.kernel.readLog<TurnJournalEntry>(
        resident.entityType,
        resident.entityId,
        TURN_JOURNAL_LOG,
        { fromSeq: journalCursor.first_seq, limit: maxJournal + 50 },
      );
      for (const e of res.entries) {
        journalByKey.set(e.payload.key, e.payload);
      }
    }

    let journalCount = journalByKey.size;
    let activeTurnCommitted = Boolean(resident.hotState[ACTIVE_TURN_KEY]);
    let consumedInitialItem = !initialInboxItem;

    const abortController = new AbortController();
    resident.activeTurnAbort = abortController;
    resident.liveTurnId = turnState.turnId;
    resident.liveCancelled = Boolean(turnState.cancelled);

    // Buffered ops accumulated between durable boundaries (flushed atomically with next step/suspend/return!)
    let currentDraft = createHotDraft(resident.hotState);
    let pendingLogOps: LogOp[] = [];
    let pendingSends: CrossEntitySendSpec[] = [];
    let pendingResolvePromises: PromiseResolveOp[] = [];
    let pendingTimers: TimerSpec[] = [];
    let pendingJournalEntries: TurnJournalEntry[] = [];

    let uuidCounter = 0;
    let nowCounter = 0;
    let steerCounter = 0;
    let sleepCounter = 0;
    let stepSeqCounter = 0;

    // Track local optimistic log cursors
    const localCursors: Record<string, LogCursor> = {};
    for (const [k, c] of Object.entries(resident.logCursors)) {
      localCursors[k] = { ...c };
    }

    const checkNotCancelled = () => {
      if (resident.liveCancelled || abortController.signal.aborted) {
        throw new TurnCancelledError(turnState.turnId);
      }
    };

    const assertJournalCap = () => {
      if (journalCount > maxJournal) {
        throw new JournalCapExceededError(resident.entityKey, maxJournal);
      }
    };

    const flushStepCommit = async (opts: {
      journalEntry?: TurnJournalEntry;
      promises?: PromiseSpec[];
      timers?: TimerSpec[];
      updateActiveTurn?: ActiveTurnState;
    }): Promise<void> => {
      await this.serializedCommit(resident, async () => {
        const hotOps: HotOp[] = [];
        const draftOps = currentDraft.getOps();
        const isFirstWrite = resident.version === 0 || resident.needsMigrationCommit;

        if (!activeTurnCommitted) {
          (currentDraft.draft as Record<string, unknown>).__actorTurnSeq = resident.turnSeq;
          (currentDraft.draft as Record<string, unknown>)[ACTIVE_TURN_KEY] = opts.updateActiveTurn ?? turnState;
          activeTurnCommitted = true;
        } else if (opts.updateActiveTurn) {
          (currentDraft.draft as Record<string, unknown>)[ACTIVE_TURN_KEY] = opts.updateActiveTurn;
        }

        if (isFirstWrite) {
          hotOps.push({ op: 'set', path: [], value: currentDraft.snapshot() });
        } else {
          hotOps.push(...draftOps);
          // Also include activeTurn update ops recorded above
          const allOps = currentDraft.getOps();
          for (let i = draftOps.length; i < allOps.length; i++) {
            hotOps.push(allOps[i]!);
          }
        }

        const logOps: LogOp[] = [...pendingLogOps];
        const jEntries = [...pendingJournalEntries];
        if (opts.journalEntry) jEntries.push(opts.journalEntry);
        if (jEntries.length > 0) {
          logOps.push({ op: 'append', log: TURN_JOURNAL_LOG, entries: jEntries });
        }

        const sends = [...pendingSends];
        const resPromises = [...pendingResolvePromises];
        const timers = [...pendingTimers, ...(opts.timers ?? [])];

        // Clear buffers before awaiting commit so concurrent Promise.all siblings start fresh buffers
        const snapshotHot = currentDraft.snapshot();
        currentDraft = createHotDraft(snapshotHot);
        pendingLogOps = [];
        pendingJournalEntries = [];
        pendingSends = [];
        pendingResolvePromises = [];
        pendingTimers = [];

        const consumed = !consumedInitialItem && initialInboxItem ? [initialInboxItem.id] : [];
        consumedInitialItem = true;

        const ack = await this.sendCommit(resident, {
          hotOps,
          logOps,
          effects: [],
          cancelScopes: [],
          promises: opts.promises ?? [],
          timers,
          replies: [],
          sends,
          resolvePromises: resPromises,
          pinnedBuild: this.opts.buildId, // Auto-pin while __turn_journal is non-empty!
          active: !(opts.updateActiveTurn?.waitingPromiseId || opts.updateActiveTurn?.waitingTimerId),
          consumedInboxIds: consumed,
        });

        resident.version = ack.version;
        applyHotOps(resident.hotState, hotOps);
        resident.logCursors = { ...ack.log_cursors };
        resident.needsMigrationCommit = false;
        // Preserve any concurrent steering messages pushed by shared handlers
        currentDraft = createHotDraft(resident.hotState);
      });
    };

    const ctx: ActorContext<ActorSpecShape> = {
      entityId: resident.entityId,
      entityType: resident.entityType,
      turnId: turnState.turnId,
      signal: abortController.signal,
      get journalLength() {
        return journalCount;
      },
      get hot() {
        return currentDraft.draft as ValidatedActorHot<ActorSpecShape>;
      },

      log: (name: string) => {
        if (!localCursors[name]) {
          localCursors[name] = { first_seq: 0, next_seq: 0 };
        }
        const cursor = localCursors[name]!;
        return {
          get cursor() {
            return { ...cursor };
          },
          append(entry: unknown) {
            const clean = cloneDurable(entry, `log.${name}.append`);
            pendingLogOps.push({ op: 'append', log: name, entries: [clean] });
            cursor.next_seq += 1;
          },
          appendMany(entries: readonly unknown[]) {
            if (entries.length === 0) return;
            const clean = entries.map((e, i) => cloneDurable(e, `log.${name}.append[${i}]`));
            pendingLogOps.push({ op: 'append', log: name, entries: clean });
            cursor.next_seq += clean.length;
          },
          trimBefore(beforeSeq: number) {
            pendingLogOps.push({ op: 'trim_before', log: name, before_seq: beforeSeq });
            cursor.first_seq = Math.max(cursor.first_seq, Math.min(beforeSeq, cursor.next_seq));
          },
          read: async (opts) => {
            // Flush any buffered log appends before reading so reads see own writes!
            if (pendingLogOps.some((op) => op.log === name)) {
              await flushStepCommit({});
            }
            return this.kernel.readLog(resident.entityType, resident.entityId, name, opts);
          },
        };
      },

      uuid: () => {
        uuidCounter += 1;
        const key = `uuid:${uuidCounter}`;
        const existing = journalByKey.get(key);
        if (existing) {
          if (existing.kind !== 'uuid') {
            throw new NonDeterminismError(resident.entityKey, `Expected uuid at ${key}, found ${existing.kind}`);
          }
          return existing.value as string;
        }
        const val = `${turnState.turnId}:u${uuidCounter}`;
        const entry: TurnJournalEntry = { key, kind: 'uuid', ok: true, value: val };
        journalByKey.set(key, entry);
        journalCount += 1;
        assertJournalCap();
        pendingJournalEntries.push(entry);
        return val;
      },

      now: () => {
        nowCounter += 1;
        const key = `now:${nowCounter}`;
        const existing = journalByKey.get(key);
        if (existing) {
          if (existing.kind !== 'now') {
            throw new NonDeterminismError(resident.entityKey, `Expected now at ${key}, found ${existing.kind}`);
          }
          return existing.value as number;
        }
        const val = this.nowMs();
        const entry: TurnJournalEntry = { key, kind: 'now', ok: true, value: val };
        journalByKey.set(key, entry);
        journalCount += 1;
        assertJournalCap();
        pendingJournalEntries.push(entry);
        return val;
      },

      drainSteering: <T = string>() => {
        steerCounter += 1;
        const key = `steer:${steerCounter}`;
        const existing = journalByKey.get(key);
        if (existing) {
          if (existing.kind !== 'steer') {
            throw new NonDeterminismError(resident.entityKey, `Expected steer at ${key}, found ${existing.kind}`);
          }
          return structuredClone(existing.value) as T[];
        }
        const liveQueue = resident.hotState[STEERING_QUEUE_KEY];
        const drained: T[] = Array.isArray(liveQueue) ? (structuredClone(liveQueue) as T[]) : [];
        if (drained.length > 0) {
          resident.hotState[STEERING_QUEUE_KEY] = [];
          (currentDraft.draft as Record<string, unknown>)[STEERING_QUEUE_KEY] = [];
        }
        const entry: TurnJournalEntry = { key, kind: 'steer', ok: true, value: drained };
        journalByKey.set(key, entry);
        journalCount += 1;
        assertJournalCap();
        pendingJournalEntries.push(entry);
        return drained;
      },

      isCancelled: () => resident.liveCancelled || abortController.signal.aborted,

      continueWith: (handler, input) => ({
        __continueWith: true,
        handler,
        input: cloneDurable(input, `continueWith.${handler}`),
      }),

      makePromiseId: (name: string) => `pr_${resident.entityId}_${turnState.turnId}_${name}`,

      spawn: (targetEntityType, targetEntityId, handlerKind, payload) => {
        const key = `spawn:${targetEntityType}:${targetEntityId}:${handlerKind}`;
        if (journalByKey.has(key)) return; // Already spawned before crash/suspend!
        const entry: TurnJournalEntry = { key, kind: 'spawn', ok: true, value: true };
        journalByKey.set(key, entry);
        journalCount += 1;
        assertJournalCap();
        pendingJournalEntries.push(entry);
        pendingSends.push({
          entity_key: `${targetEntityType}:${targetEntityId}`,
          kind: handlerKind,
          payload: cloneDurable(payload, `spawn.${targetEntityType}:${targetEntityId}`),
        });
      },

      resolvePromise: (promiseId, payload) => {
        pendingResolvePromises.push({
          promise_id: promiseId,
          payload: cloneDurable(payload, `resolvePromise.${promiseId}`),
        });
      },

      scheduleTimer: (name, delayMs, handler, input) => {
        const key = `timer:${name}`;
        if (journalByKey.has(key)) return;
        const entry: TurnJournalEntry = { key, kind: 'timer', ok: true, value: true };
        journalByKey.set(key, entry);
        journalCount += 1;
        assertJournalCap();
        pendingJournalEntries.push(entry);
        pendingTimers.push({
          timer_id: `tm_${resident.entityId}_${turnState.turnId}_${name}`,
          fire_after_ms: delayMs,
          action_kind: handler,
          payload: cloneDurable(input, `timer.${name}`),
        });
      },

      step: async <R>(
        name: string,
        fn: (stepCtx: StepExecutionContext<ActorSpecShape>) => Promise<Serializable<R>>,
        opts?: StepOptions,
      ): Promise<R> => {
        checkNotCancelled();
        stepSeqCounter += 1;
        const key = `step:${name}`;
        const existing = journalByKey.get(key);
        if (existing) {
          if (existing.kind !== 'step') {
            throw new NonDeterminismError(resident.entityKey, `Expected step at "${key}", found "${existing.kind}"`);
          }
          if (!existing.ok) {
            throw new Error(String(existing.value));
          }
          return structuredClone(existing.value) as R;
        }

        // Read-your-own-writes helper: merges durable kernel log with uncommitted pendingLogOps
        // so we don't pay an extra pre-step flush commit on every step!
        const readLogWithOverlay = async (
          logName: string,
          readOpts?: { fromSeq?: number; limit?: number },
        ) => {
          const base = await this.kernel.readLog(resident.entityType, resident.entityId, logName, readOpts);
          const pendingForLog = pendingLogOps.filter((op) => op.log === logName);
          if (pendingForLog.length === 0) return base;
          const entries = [...base.entries];
          let nextSeq = base.next_seq;
          let firstSeq = base.first_seq;
          const fromSeq = readOpts?.fromSeq ?? firstSeq;
          const limit = readOpts?.limit ?? 200;
          for (const op of pendingForLog) {
            if (op.op === 'append') {
              for (const payload of op.entries) {
                if (nextSeq >= fromSeq && entries.length < limit) {
                  entries.push({ seq: nextSeq, payload });
                }
                nextSeq += 1;
              }
            } else if (op.op === 'trim_before') {
              firstSeq = Math.max(firstSeq, Math.min(op.before_seq, nextSeq));
            }
          }
          return { first_seq: firstSeq, next_seq: nextSeq, entries };
        };

        const maxAttempts = opts?.retry?.max_attempts ?? 1;
        let lastErr: Error | undefined;
        let result: unknown;
        let succeeded = false;

        for (let attempt = 1; attempt <= maxAttempts; attempt++) {
          checkNotCancelled();
          const idempotencyKey = `${resident.entityKey}:${turnState.turnId}:${name}`;
          const durableSeq = resident.version;
          const stepCtx: StepExecutionContext<ActorSpecShape> = {
            entityId: resident.entityId,
            entityType: resident.entityType,
            stepName: name,
            idempotencyKey,
            attempt,
            signal: abortController.signal,
            readLog: (logName, readOpts) => readLogWithOverlay(logName, readOpts),
            blobs: {
              put: (data) => this.kernel.putBlob(data),
              get: (sha256) => this.kernel.getBlob(sha256),
              getText: (sha256) => this.kernel.getBlobText(sha256),
            },
            stream: {
              emit: (payload: unknown) => {
                const subKey = `${turnState.turnId}:${name}`;
                const next = (this.streamSubSeqs.get(subKey) ?? 0) + 1;
                this.streamSubSeqs.set(subKey, next);
                this.conn?.send({
                  type: 'StreamChunk',
                  entity_key: resident.entityKey,
                  durable_seq: durableSeq,
                  sub_seq: next,
                  payload,
                });
              },
            },
          };

          try {
            result = await fn(stepCtx);
            succeeded = true;
            break;
          } catch (err) {
            lastErr = err as Error;
            if (abortController.signal.aborted || resident.liveCancelled) {
              throw new TurnCancelledError(turnState.turnId);
            }
          }
        }

        checkNotCancelled();

        if (!succeeded) {
          // Record durable step failure in journal so replay sees the exact same error
          const errMsg = lastErr?.message ?? 'Step failed';
          const entry: TurnJournalEntry = { key, kind: 'step', ok: false, value: errMsg };
          journalByKey.set(key, entry);
          journalCount += 1;
          assertJournalCap();
          await flushStepCommit({ journalEntry: entry });
          throw lastErr!;
        }

        const cleanResult = cloneDurable(result, `step.${name}.result`);
        const entry: TurnJournalEntry = { key, kind: 'step', ok: true, value: cleanResult };
        journalByKey.set(key, entry);
        journalCount += 1;
        assertJournalCap();
        await flushStepCommit({ journalEntry: entry });
        return cleanResult as R;
      },

      waitPromise: async <T>(name: string, opts?: WaitPromiseOptions): Promise<WaitPromiseResult<T>> => {
        checkNotCancelled();
        const key = `promise:${name}`;
        const existing = journalByKey.get(key);
        if (existing) {
          if (existing.kind !== 'promise') {
            throw new NonDeterminismError(resident.entityKey, `Expected promise at "${key}", found "${existing.kind}"`);
          }
          return structuredClone(existing.value) as WaitPromiseResult<T>;
        }

        const promiseId = opts?.promiseId ?? `pr_${resident.entityId}_${turnState.turnId}_${name}`;
        const nextActive: ActiveTurnState = {
          ...turnState,
          waitingPromiseId: promiseId,
          waitingPromiseKey: key,
        };

        await flushStepCommit({
          promises: [
            {
              promise_id: promiseId,
              scope: turnState.turnId,
              on_resolve: INTERNAL_RESUME_KIND,
              on_timeout: INTERNAL_RESUME_KIND,
              timeout_ms: opts?.timeoutMs,
            },
          ],
          updateActiveTurn: nextActive,
        });

        opts?.onCreated?.(promiseId);
        // Cleanly suspend coroutine & free JS stack (true hibernation!)
        throw new SuspendTurnSignal('promise');
      },

      sleep: async (ms: number, name?: string): Promise<void> => {
        checkNotCancelled();
        sleepCounter += 1;
        const key = `sleep:${name ?? sleepCounter}`;
        const existing = journalByKey.get(key);
        if (existing) {
          if (existing.kind !== 'sleep') {
            throw new NonDeterminismError(resident.entityKey, `Expected sleep at "${key}", found "${existing.kind}"`);
          }
          return;
        }

        const timerId = `tm_sleep_${resident.entityId}_${turnState.turnId}_${sleepCounter}`;
        const nextActive: ActiveTurnState = {
          ...turnState,
          waitingTimerId: timerId,
          waitingTimerKey: key,
        };

        await flushStepCommit({
          timers: [
            {
              timer_id: timerId,
              scope: turnState.turnId,
              fire_after_ms: ms,
              action_kind: INTERNAL_RESUME_KIND,
              payload: { sleepKey: key },
            },
          ],
          updateActiveTurn: nextActive,
        });

        throw new SuspendTurnSignal('sleep');
      },
    };

    try {
      const result = await handlerFn(ctx, turnState.input);

      // Runtime safety fence: even if user code's try/catch swallowed TurnCancelledError,
      // a cancelled turn MUST NEVER commit completion!
      if (resident.liveCancelled || abortController.signal.aborted) {
        throw new TurnCancelledError(turnState.turnId);
      }

      // Final atomic commit: clear __activeTurn, trim __turn_journal to empty, unpin build!
      await this.serializedCommit(resident, async () => {
        const draftOps = currentDraft.getOps();
        const isFirstWrite = resident.version === 0 || resident.needsMigrationCommit;

        (currentDraft.draft as Record<string, unknown>).__actorTurnSeq = resident.turnSeq;
        (currentDraft.draft as Record<string, unknown>)[ACTIVE_TURN_KEY] = null;

        const hotOps: HotOp[] = [];
        if (isFirstWrite) {
          hotOps.push({ op: 'set', path: [], value: currentDraft.snapshot() });
        } else {
          hotOps.push(...currentDraft.getOps());
        }

        const logOps: LogOp[] = [...pendingLogOps];
        // Atomically wipe logs.__turn_journal via trim_before!
        const jCursor = resident.logCursors[TURN_JOURNAL_LOG];
        if (jCursor && jCursor.next_seq > jCursor.first_seq) {
          logOps.push({ op: 'trim_before', log: TURN_JOURNAL_LOG, before_seq: jCursor.next_seq });
        }

        const sends = [...pendingSends];
        const replies: UpdateReplySpec[] = [];

        if (isContinueWith(result)) {
          sends.push({
            entity_key: resident.entityKey,
            kind: result.handler,
            payload: result.input,
          });
          if (turnState.updateId) {
            replies.push({ update_id: turnState.updateId, ok: true, payload: { continued: result.handler } });
          }
        } else if (turnState.updateId) {
          replies.push({
            update_id: turnState.updateId,
            ok: true,
            payload: cloneDurable(result, `handler.${turnState.handler}.output`),
          });
        }

        const consumed = !consumedInitialItem && initialInboxItem ? [initialInboxItem.id] : [];
        consumedInitialItem = true;

        const snapshotHot = currentDraft.snapshot();
        const ack = await this.sendCommit(resident, {
          hotOps,
          logOps,
          effects: [],
          cancelScopes: [],
          promises: [],
          timers: [...pendingTimers],
          replies,
          sends,
          resolvePromises: [...pendingResolvePromises],
          pinnedBuild: null, // Unpin build on turn completion!
          consumedInboxIds: consumed,
        });

        resident.version = ack.version;
        applyHotOps(resident.hotState, hotOps);
        resident.logCursors = { ...ack.log_cursors };
        resident.needsMigrationCommit = false;
      });

      return false;
    } catch (err) {
      if (err instanceof SuspendTurnSignal) {
        return true; // Suspended cleanly!
      }

      // Cancelled or unhandled error: clear activeTurn, trim __turn_journal, unpin build!
      const isCancel = err instanceof TurnCancelledError;
      await this.serializedCommit(resident, async () => {
        const hotOps: HotOp[] = [{ op: 'set', path: [ACTIVE_TURN_KEY], value: null }];
        const logOps: LogOp[] = [];
        const jCursor = resident.logCursors[TURN_JOURNAL_LOG];
        if (jCursor && jCursor.next_seq > jCursor.first_seq) {
          logOps.push({ op: 'trim_before', log: TURN_JOURNAL_LOG, before_seq: jCursor.next_seq });
        }
        const replies: UpdateReplySpec[] = [];
        if (turnState.updateId) {
          replies.push({
            update_id: turnState.updateId,
            ok: false,
            payload: isCancel ? 'Turn cancelled' : (err as Error).message,
          });
        }
        const consumed = !consumedInitialItem && initialInboxItem ? [initialInboxItem.id] : [];
        consumedInitialItem = true;

        const ack = await this.sendCommit(resident, {
          hotOps,
          logOps,
          effects: [],
          cancelScopes: isCancel ? [turnState.turnId] : [],
          promises: [],
          timers: [],
          replies,
          sends: [],
          resolvePromises: [],
          pinnedBuild: null,
          active: false,
          consumedInboxIds: consumed,
        });

        resident.version = ack.version;
        resident.hotState[ACTIVE_TURN_KEY] = null;
        resident.logCursors = { ...ack.log_cursors };
      });

      if (!isCancel) {
        this.reportError(err as Error, `actor:${resident.entityKey}:${turnState.handler}`);
      }
      return false;
    }
  }

  private async replyUpdateError(resident: ResidentActor, item: InboxItem, msg: string): Promise<void> {
    await this.serializedCommit(resident, async () => {
      const ack = await this.sendCommit(resident, {
        hotOps: [],
        logOps: [],
        effects: [],
        cancelScopes: [],
        promises: [],
        timers: [],
        replies: [{ update_id: item.update_id!, ok: false, payload: msg }],
        sends: [],
        resolvePromises: [],
        consumedInboxIds: [item.id],
      });
      resident.version = ack.version;
      resident.logCursors = { ...ack.log_cursors };
    });
  }

  private serializedCommit(resident: ResidentActor, fn: () => Promise<void>): Promise<void> {
    const next = resident.commitChain.then(fn, fn);
    resident.commitChain = next.catch(() => {});
    return next;
  }

  private sendCommit(
    resident: ResidentActor,
    data: {
      hotOps: HotOp[];
      logOps: LogOp[];
      effects: [];
      cancelScopes: string[];
      promises: PromiseSpec[];
      timers: TimerSpec[];
      replies: UpdateReplySpec[];
      sends: CrossEntitySendSpec[];
      resolvePromises: PromiseResolveOp[];
      pinnedBuild?: string | null;
      active?: boolean;
      consumedInboxIds: string[];
    },
  ): Promise<CommitAckFrame> {
    if (!this.conn) return Promise.reject(new Error('ActorWorker not connected'));
    this.reqSeq += 1;
    const requestId = `areq_${this.opts.workerId}_${this.reqSeq}`;
    const frame: CommitFrame = {
      type: 'Commit',
      request_id: requestId,
      entity_key: resident.entityKey,
      fence_token: resident.fenceToken,
      expected_version: resident.version,
      schema_version: resident.schemaVersion,
      hot_ops: data.hotOps,
      log_ops: data.logOps,
      effects: data.effects,
      cancel_scopes: data.cancelScopes,
      promises: data.promises,
      timers: data.timers,
      replies: data.replies,
      pinned_build: data.pinnedBuild,
      sends: data.sends.length > 0 ? data.sends : undefined,
      resolve_promises: data.resolvePromises.length > 0 ? data.resolvePromises : undefined,
      consumed_inbox_ids: data.consumedInboxIds,
      active: data.active,
    };

    return new Promise<CommitAckFrame>((resolve, reject) => {
      this.pendingCommits.set(requestId, { resolve, reject });
      this.conn!.send(frame);
    });
  }

  private reportError(err: Error, context: string): void {
    if (this.stopping) return;
    if (this.opts.onError) {
      this.opts.onError(err, context);
    } else {
      throw err;
    }
  }
}
