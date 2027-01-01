import {
  cloneDurable,
  createHotDraft,
  parseEntityKey,
  type CommitAckFrame,
  type CommitErrFrame,
  type CommitFrame,
  type CrossEntitySendSpec,
  type DispatchEffectFrame,
  type EffectSpec,
  type HotOp,
  type InboxItem,
  type KernelClient,
  type LogCursor,
  type LogOp,
  type PromiseResolveOp,
  type PromiseSpec,
  type ServerToWorkerFrame,
  type TimerSpec,
  type UpdateReplySpec,
  type WorkerConnection,
} from '../../kernel-client/src/index.js';
import { runSchemaMigrations } from './define-agent.js';
import type {
  AgentDefinition,
  AgentSpecShape,
  DefinedEffects,
  EffectExecutionContext,
  TxContext,
  ValidatedHot,
} from './types.js';

interface ResidentEntity {
  entityKey: string;
  entityType: string;
  entityId: string;
  fenceToken: number;
  version: number;
  schemaVersion: number;
  hotState: Record<string, unknown>;
  logCursors: Record<string, LogCursor>;
  cancelledScopes: Set<string>;
  inbox: InboxItem[];
  processing: boolean;
  needsMigrationCommit: boolean;
}

export interface ReducerV2WorkerOptions {
  workerId: string;
  buildId: string;
  maxInFlightTransitions?: number;
  maxInFlightEffects?: number;
  onError?: (err: Error, context: string) => void;
}

/**
 * Track 1 Runtime Worker: binds one or more Reducer 2.0 agents + effects
 * to ANY KernelClient (`InMemoryKernel` or `RemoteKernelClient`).
 */
export class ReducerV2Worker {
  private readonly kernel: KernelClient;
  private readonly opts: ReducerV2WorkerOptions;
  private readonly agents = new Map<string, AgentDefinition<AgentSpecShape>>();
  private readonly effects = new Map<string, DefinedEffects<AgentSpecShape>>();
  private readonly entities = new Map<string, ResidentEntity>();
  private readonly pendingCommits = new Map<
    string,
    { resolve: (ack: CommitAckFrame) => void; reject: (err: Error) => void }
  >();
  private readonly activeEffectControllers = new Map<string, AbortController>();
  private readonly streamSubSeqs = new Map<string, number>();
  private conn: WorkerConnection | null = null;
  private reqSeq = 0;
  private stopping = false;

  constructor(kernel: KernelClient, opts: ReducerV2WorkerOptions) {
    this.kernel = kernel;
    this.opts = opts;
  }

  register<Spec extends AgentSpecShape>(
    agent: AgentDefinition<Spec>,
    definedEffects?: DefinedEffects<Spec>,
  ): this {
    this.agents.set(agent.type, agent as unknown as AgentDefinition<AgentSpecShape>);
    if (definedEffects) {
      this.effects.set(agent.type, definedEffects as unknown as DefinedEffects<AgentSpecShape>);
    }
    return this;
  }

  async start(): Promise<void> {
    this.stopping = false;
    this.conn = await this.kernel.connectWorker({
      worker_id: this.opts.workerId,
      entity_types: [...this.agents.keys()],
      build_id: this.opts.buildId,
      max_in_flight_transitions: this.opts.maxInFlightTransitions ?? 64,
      max_in_flight_effects: this.opts.maxInFlightEffects ?? 64,
    });
    this.conn.onFrame((frame) => this.onServerFrame(frame));
  }

  async stop(): Promise<void> {
    this.stopping = true;
    for (const ac of this.activeEffectControllers.values()) ac.abort();
    this.activeEffectControllers.clear();
    for (const p of this.pendingCommits.values()) {
      p.reject(new Error('Worker stopped'));
    }
    this.pendingCommits.clear();
    this.entities.clear();
    if (this.conn) {
      await this.conn.close();
      this.conn = null;
    }
  }

  /** Evict worker's local entity cache (useful in cold-wake tests). */
  evictLocalCache(): void {
    this.entities.clear();
  }

  /** Release an entity's lease back to the server so it can passivate into Postgres. */
  releaseEntity(entityType: string, entityId: string): void {
    const key = `${entityType}:${entityId}`;
    const resident = this.entities.get(key);
    if (!resident) return;
    this.entities.delete(key);
    this.conn?.send({ type: 'Release', entity_key: key, fence_token: resident.fenceToken });
  }

  /** Release all idle resident entities back to the server. */
  releaseAll(): void {
    for (const [key, resident] of [...this.entities.entries()]) {
      if (resident.processing) continue;
      this.entities.delete(key);
      this.conn?.send({ type: 'Release', entity_key: key, fence_token: resident.fenceToken });
    }
  }

  private onServerFrame(frame: ServerToWorkerFrame): void {
    switch (frame.type) {
      case 'Activate': {
        const { entityType, entityId } = parseEntityKey(frame.entity_key);
        const agent = this.agents.get(entityType);
        if (!agent) return;

        let hotState: Record<string, unknown>;
        let needsMigrationCommit = false;
        if (frame.version === 0 && Object.keys(frame.hot_state).length === 0) {
          hotState = structuredClone(agent.initial());
        } else if (frame.schema_version !== agent.schemaVersion) {
          try {
            hotState = runSchemaMigrations(
              frame.entity_key,
              frame.hot_state,
              frame.schema_version,
              agent,
            );
            needsMigrationCommit = true;
          } catch (err) {
            this.reportError(err as Error, `migration:${frame.entity_key}`);
            return;
          }
        } else {
          hotState = frame.hot_state;
        }

        const resident: ResidentEntity = {
          entityKey: frame.entity_key,
          entityType,
          entityId,
          fenceToken: frame.fence_token,
          version: frame.version,
          schemaVersion: agent.schemaVersion,
          hotState,
          logCursors: { ...frame.log_cursors },
          cancelledScopes: new Set(frame.cancelled_scopes),
          inbox: [...frame.inbox],
          processing: false,
          needsMigrationCommit,
        };
        this.entities.set(frame.entity_key, resident);
        void this.processInbox(resident);
        break;
      }

      case 'InboxBatch': {
        const resident = this.entities.get(frame.entity_key);
        if (!resident || resident.fenceToken !== frame.fence_token) return;
        resident.inbox.push(...frame.items);
        void this.processInbox(resident);
        break;
      }

      case 'DispatchEffect': {
        void this.executeEffect(frame);
        break;
      }

      case 'CancelEffect': {
        const ac = this.activeEffectControllers.get(frame.effect_id);
        if (ac) {
          ac.abort();
          this.activeEffectControllers.delete(frame.effect_id);
        }
        break;
      }

      case 'Deactivate': {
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

  private async processInbox(resident: ResidentEntity): Promise<void> {
    if (resident.processing) return;
    resident.processing = true;
    try {
      const agent = this.agents.get(resident.entityType);
      if (!agent) return;

      while (resident.inbox.length > 0) {
        const item = resident.inbox.shift()!;

        // Client-side generation fence double-check (kernel also fences server-side)
        if (item.scope && resident.cancelledScopes.has(item.scope)) {
          await this.commitEmptyConsume(resident, item);
          continue;
        }

        const draftSession = createHotDraft(resident.hotState);
        const logOps: LogOp[] = [];
        const effects: EffectSpec[] = [];
        const cancelScopes: string[] = [];
        const promises: PromiseSpec[] = [];
        const timers: TimerSpec[] = [];
        const replies: UpdateReplySpec[] = [];
        const sends: CrossEntitySendSpec[] = [];
        const resolvePromises: PromiseResolveOp[] = [];
        let fxCounter = 0;

        // Track optimistic log cursors inside this transition
        const localCursors: Record<string, LogCursor> = {};
        for (const [k, c] of Object.entries(resident.logCursors)) {
          localCursors[k] = { ...c };
        }

        const tx: TxContext<AgentSpecShape> = {
          entityId: resident.entityId,
          entityType: resident.entityType,
          version: resident.version,
          hot: draftSession.draft as ValidatedHot<AgentSpecShape>,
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
                logOps.push({ op: 'append', log: name, entries: [clean] });
                cursor.next_seq += 1;
              },
              appendMany(entries: readonly unknown[]) {
                if (entries.length === 0) return;
                const clean = entries.map((e, i) => cloneDurable(e, `log.${name}.append[${i}]`));
                logOps.push({ op: 'append', log: name, entries: clean });
                cursor.next_seq += clean.length;
              },
              trimBefore(beforeSeq: number) {
                logOps.push({ op: 'trim_before', log: name, before_seq: beforeSeq });
                cursor.first_seq = Math.max(cursor.first_seq, Math.min(beforeSeq, cursor.next_seq));
              },
            };
          },
          fx: {
            run(kind, input, opts) {
              fxCounter += 1;
              const effectId = `fx_${resident.entityId}_v${resident.version + 1}_${fxCounter}`;
              const cleanInput = cloneDurable(input, `fx.${kind}`);
              effects.push({
                effect_id: effectId,
                scope: opts.scope,
                kind,
                payload: cleanInput,
                on_ok: opts.onOk,
                on_err: opts.onErr,
                retry: opts.retry,
                timeout_ms: opts.timeoutMs,
              });
              return effectId;
            },
            cancelScope(scope: string) {
              cancelScopes.push(scope);
              resident.cancelledScopes.add(scope);
            },
            promise<T>(name: string, opts: { scope?: string; onResolve: string; onTimeout?: string; timeoutMs?: number }) {
              fxCounter += 1;
              const promiseId = `pr_${resident.entityId}_v${resident.version + 1}_${fxCounter}_${name}`;
              promises.push({
                promise_id: promiseId,
                scope: opts.scope,
                on_resolve: opts.onResolve,
                on_timeout: opts.onTimeout,
                timeout_ms: opts.timeoutMs,
              });
              return { id: promiseId } as { readonly id: string; readonly __type?: T };
            },
            timer(name, delayMs, action, payload, opts) {
              fxCounter += 1;
              const timerId = `tm_${resident.entityId}_v${resident.version + 1}_${fxCounter}_${name}`;
              timers.push({
                timer_id: timerId,
                scope: opts?.scope,
                fire_after_ms: delayMs,
                action_kind: action,
                payload: cloneDurable(payload, `timer.${name}`),
              });
              return timerId;
            },
            spawn(targetEntityType, targetEntityId, actionKind, payload) {
              sends.push({
                entity_key: `${targetEntityType}:${targetEntityId}`,
                kind: actionKind,
                payload: cloneDurable(payload, `spawn.${targetEntityType}:${targetEntityId}`),
              });
            },
            resolvePromise(promiseId, payload) {
              resolvePromises.push({
                promise_id: promiseId,
                payload: cloneDurable(payload, `resolvePromise.${promiseId}`),
              });
            },
          },
        };

        try {
          if (item.item_type === 'update') {
            const handler = agent.updates[item.kind];
            if (!handler) {
              replies.push({
                update_id: item.update_id!,
                ok: false,
                payload: `Unknown update kind "${item.kind}" on agent "${agent.type}"`,
              });
            } else {
              const out = handler(tx, item.payload);
              replies.push({
                update_id: item.update_id!,
                ok: true,
                payload: cloneDurable(out, `update.${item.kind}.output`),
              });
            }
          } else {
            const handler = agent.actions[item.kind];
            if (!handler) {
              throw new Error(`Unknown action kind "${item.kind}" on agent "${agent.type}"`);
            }
            handler(tx, item.payload);
          }
        } catch (err) {
          if (item.item_type === 'update' && item.update_id) {
            replies.push({
              update_id: item.update_id,
              ok: false,
              payload: (err as Error).message,
            });
            await this.sendCommit(resident, {
              hotOps: [],
              logOps: [],
              effects: [],
              cancelScopes: [],
              promises: [],
              timers: [],
              replies,
              sends: [],
              resolvePromises: [],
              consumedInboxIds: [item.id],
            });
          } else {
            this.reportError(err as Error, `transition:${resident.entityKey}:${item.kind}`);
          }
          continue;
        }

        // On first transition (v0 -> v1) or after schema migration, persist full initial/migrated hot_state
        let hotOps: HotOp[];
        if (resident.version === 0 || resident.needsMigrationCommit) {
          hotOps = [{ op: 'set', path: [], value: draftSession.snapshot() }];
        } else {
          hotOps = draftSession.getOps();
        }

        const ack = await this.sendCommit(resident, {
          hotOps,
          logOps,
          effects,
          cancelScopes,
          promises,
          timers,
          replies,
          sends,
          resolvePromises,
          consumedInboxIds: [item.id],
        });

        resident.version = ack.version;
        resident.hotState = draftSession.snapshot();
        resident.logCursors = { ...ack.log_cursors };
        resident.needsMigrationCommit = false;
      }
    } catch (err) {
      this.reportError(err as Error, `processInbox:${resident.entityKey}`);
      // Evict local resident on fence/version error so server can cleanly re-activate
      this.entities.delete(resident.entityKey);
    } finally {
      resident.processing = false;
    }
  }

  private async commitEmptyConsume(resident: ResidentEntity, item: InboxItem): Promise<void> {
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
  }

  private sendCommit(
    resident: ResidentEntity,
    data: {
      hotOps: HotOp[];
      logOps: LogOp[];
      effects: EffectSpec[];
      cancelScopes: string[];
      promises: PromiseSpec[];
      timers: TimerSpec[];
      replies: UpdateReplySpec[];
      sends: CrossEntitySendSpec[];
      resolvePromises: PromiseResolveOp[];
      consumedInboxIds: string[];
    },
  ): Promise<CommitAckFrame> {
    if (!this.conn) return Promise.reject(new Error('Worker not connected'));
    this.reqSeq += 1;
    const requestId = `req_${this.opts.workerId}_${this.reqSeq}`;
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
      sends: data.sends.length > 0 ? data.sends : undefined,
      resolve_promises: data.resolvePromises.length > 0 ? data.resolvePromises : undefined,
      consumed_inbox_ids: data.consumedInboxIds,
    };

    return new Promise<CommitAckFrame>((resolve, reject) => {
      this.pendingCommits.set(requestId, { resolve, reject });
      this.conn!.send(frame);
    });
  }

  private async executeEffect(frame: DispatchEffectFrame): Promise<void> {
    const { entityType, entityId } = parseEntityKey(frame.entity_key);
    const fxDef = this.effects.get(entityType);
    if (!fxDef) {
      this.conn?.send({
        type: 'EffectResult',
        entity_key: frame.entity_key,
        effect_id: frame.effect_id,
        scope: frame.scope,
        ok: false,
        payload: { error: `No effects registered for entity type "${entityType}"` },
      });
      return;
    }

    const handler = fxDef.handlers[frame.kind];
    if (!handler) {
      this.conn?.send({
        type: 'EffectResult',
        entity_key: frame.entity_key,
        effect_id: frame.effect_id,
        scope: frame.scope,
        ok: false,
        payload: { error: `Unknown effect kind "${frame.kind}" on "${entityType}"` },
      });
      return;
    }

    const ac = new AbortController();
    this.activeEffectControllers.set(frame.effect_id, ac);
    const resident = this.entities.get(frame.entity_key);
    const durableSeq = resident?.version ?? 0;

    const ctx: EffectExecutionContext<AgentSpecShape> = {
      entityId,
      entityType,
      effectId: frame.effect_id,
      idempotencyKey: frame.idempotency_key,
      attempt: frame.attempt,
      signal: ac.signal,
      readLog: (name, opts) => this.kernel.readLog(entityType, entityId, name, opts),
      blobs: {
        put: (data) => this.kernel.putBlob(data),
        get: (sha256) => this.kernel.getBlob(sha256),
        getText: (sha256) => this.kernel.getBlobText(sha256),
      },
      stream: {
        emit: (payload: unknown) => {
          const prev = this.streamSubSeqs.get(frame.effect_id) ?? 0;
          const next = prev + 1;
          this.streamSubSeqs.set(frame.effect_id, next);
          this.conn?.send({
            type: 'StreamChunk',
            entity_key: frame.entity_key,
            durable_seq: durableSeq,
            sub_seq: next,
            payload,
          });
        },
      },
    };

    try {
      const result = await handler(frame.payload, ctx);
      this.activeEffectControllers.delete(frame.effect_id);
      this.streamSubSeqs.delete(frame.effect_id);
      if (ac.signal.aborted) return;
      this.conn?.send({
        type: 'EffectResult',
        entity_key: frame.entity_key,
        effect_id: frame.effect_id,
        scope: frame.scope,
        ok: true,
        payload: cloneDurable(result, `effect.${frame.kind}.result`),
      });
    } catch (err) {
      this.activeEffectControllers.delete(frame.effect_id);
      this.streamSubSeqs.delete(frame.effect_id);
      if (ac.signal.aborted) return;
      this.conn?.send({
        type: 'EffectResult',
        entity_key: frame.entity_key,
        effect_id: frame.effect_id,
        scope: frame.scope,
        ok: false,
        payload: { error: (err as Error).message ?? String(err) },
      });
    }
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
