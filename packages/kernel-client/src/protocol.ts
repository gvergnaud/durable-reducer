/**
 * Shared Partitioned Kernel v2 Wire & Client Contract.
 * Must match Track 0 (Rust + Postgres server) and TS Tracks 1 and 2 verbatim.
 */

// ---------------------------------------------------------------------------
// Strict Compile-Time Serializability Helpers
// ---------------------------------------------------------------------------

export type JsonPrimitive = string | number | boolean | null;

export type JsonValue =
  | JsonPrimitive
  | JsonValue[]
  | { [key: string]: JsonValue | undefined };

/**
 * Compile-time constraint that rejects functions, symbols, bigints, and non-plain objects
 * (Map, Set, RegExp, Date, Promise, etc.) from durable state (`hot`, `logs`, step results),
 * while preserving mutability of arrays for Draft-Proxy mutations (`tx.hot.queue.push(x)`).
 */
export type Serializable<T> =
  0 extends 1 & T ? T :
  [unknown] extends [T] ? T :
  T extends (...args: never[]) => unknown ? never :
  T extends symbol ? never :
  T extends bigint ? never :
  T extends Date | RegExp | Map<unknown, unknown> | Set<unknown> | Promise<unknown> ? never :
  T extends JsonPrimitive | undefined ? T :
  T extends (infer U)[] ? Serializable<U>[] :
  T extends readonly (infer U)[] ? readonly Serializable<U>[] :
  T extends object ? { [K in keyof T]: Serializable<T[K]> } :
  never;

/** Helper assertion type used in AgentSpec / ActorSpec constraints. */
export type AssertSerializable<T> = [T] extends [Serializable<T>] ? T : never;

// ---------------------------------------------------------------------------
// Primitives & References
// ---------------------------------------------------------------------------

export interface BlobRef {
  readonly sha256: string;
  readonly size: number;
}

export interface PromiseRef<T = unknown> {
  readonly id: string;
  readonly __type?: T;
}

export interface LogCursor {
  first_seq: number;
  next_seq: number;
}

export interface LogEntry<T = unknown> {
  seq: number;
  payload: T;
}

export interface LogReadResponse<T = unknown> {
  first_seq: number;
  next_seq: number;
  entries: Array<LogEntry<T>>;
}

export function formatEntityKey(entityType: string, entityId: string): string {
  return `${entityType}:${entityId}`;
}

export function parseEntityKey(entityKey: string): { entityType: string; entityId: string } {
  const idx = entityKey.indexOf(':');
  if (idx === -1) {
    throw new Error(`Invalid entity_key "${entityKey}": expected "<entity_type>:<entity_id>"`);
  }
  return {
    entityType: entityKey.slice(0, idx),
    entityId: entityKey.slice(idx + 1),
  };
}

// ---------------------------------------------------------------------------
// HotOps & LogOps (Exact Kernel v2 Contract)
// ---------------------------------------------------------------------------

export type HotOp =
  | { op: 'set'; path: string[]; value: unknown }
  | { op: 'del'; path: string[] }
  | { op: 'inc'; path: string[]; delta: number }
  | { op: 'push'; path: string[]; value: unknown }
  | { op: 'append_str'; path: string[]; suffix: string };

export type LogOp =
  | { op: 'append'; log: string; entries: unknown[] }
  | { op: 'trim_before'; log: string; before_seq: number };

// ---------------------------------------------------------------------------
// Commit Outputs (Effects, Promises, Timers, Replies, Spawns)
// ---------------------------------------------------------------------------

export interface RetryPolicy {
  max_attempts: number;
  backoff_ms?: number;
}

export interface EffectSpec {
  effect_id: string;
  scope?: string;
  kind: string;
  payload: unknown;
  on_ok?: string;
  on_err?: string;
  retry?: RetryPolicy;
  timeout_ms?: number;
}

export interface PromiseSpec {
  promise_id: string;
  scope?: string;
  on_resolve?: string;
  on_timeout?: string;
  timeout_ms?: number;
}

export interface TimerSpec {
  timer_id: string;
  scope?: string;
  fire_after_ms: number;
  action_kind: string;
  payload: unknown;
}

export interface UpdateReplySpec {
  update_id: string;
  ok: boolean;
  payload: unknown;
}

/**
 * Atomic cross-entity action/spawn delivery emitted by a transition commit.
 * On servers that represent spawns as outbox sends, this delivers directly to `entity_key`.
 */
export interface CrossEntitySendSpec {
  entity_key: string;
  kind: string;
  payload: unknown;
}

export interface PromiseResolveOp {
  promise_id: string;
  payload: unknown;
}

// ---------------------------------------------------------------------------
// Inbox Items
// ---------------------------------------------------------------------------

export interface InboxItem {
  id: string;
  item_type: 'action' | 'update' | 'effect_ok' | 'effect_err' | 'promise_resolved' | 'promise_timeout' | 'timer';
  kind: string;
  payload: unknown;
  update_id?: string;
  effect_id?: string;
  scope?: string;
  promise_id?: string;
  timer_id?: string;
}

// ---------------------------------------------------------------------------
// HTTP Endpoints (v2) DTOs
// ---------------------------------------------------------------------------

export interface HotStateResponse {
  version: number;
  schema_version: number;
  hot_state: Record<string, unknown>;
  log_cursors: Record<string, LogCursor>;
  pinned_build?: string | null;
}

export interface ActionRequest {
  kind: string;
  payload: unknown;
}

export interface UpdateRequest {
  kind: string;
  payload: unknown;
}

export interface ResolvePromiseRequest {
  payload: unknown;
}

// ---------------------------------------------------------------------------
// Multiplexed Worker Bidi Stream (`WS /v2/worker/stream`) Frames
// ---------------------------------------------------------------------------

export interface RegisterFrame {
  type: 'Register';
  worker_id: string;
  entity_types: string[];
  build_id: string;
  max_in_flight_transitions: number;
  max_in_flight_effects: number;
}

export interface CommitFrame {
  type: 'Commit';
  request_id: string;
  entity_key: string;
  fence_token: number;
  expected_version: number;
  schema_version: number;
  hot_ops: HotOp[];
  log_ops: LogOp[];
  effects: EffectSpec[];
  cancel_scopes: string[];
  promises: PromiseSpec[];
  timers: TimerSpec[];
  replies: UpdateReplySpec[];
  pinned_build?: string | null;
  /** Optional atomic cross-entity actions / sub-agent spawns */
  sends?: CrossEntitySendSpec[];
  /** Optional atomic promise resolutions (e.g. child replying to parent promise) */
  resolve_promises?: PromiseResolveOp[];
  /** Number of inbox items consumed by this commit (defaults to 1 if omitted) */
  consumed_inbox_ids?: string[];
  active?: boolean;
  release?: boolean;
}

export interface EffectResultFrame {
  type: 'EffectResult';
  entity_key: string;
  effect_id: string;
  scope?: string;
  ok: boolean;
  payload: unknown;
}

export interface StreamChunkFrame {
  type: 'StreamChunk';
  entity_key: string;
  durable_seq: number;
  sub_seq: number;
  payload: unknown;
}

export interface ReleaseFrame {
  type: 'Release';
  entity_key: string;
  fence_token: number;
}

export interface HeartbeatFrame {
  type: 'Heartbeat';
}

export interface ReleaseFrame {
  type: 'Release';
  entity_key: string;
  fence_token: number;
}

export type WorkerToServerFrame =
  | RegisterFrame
  | CommitFrame
  | EffectResultFrame
  | StreamChunkFrame
  | HeartbeatFrame
  | ReleaseFrame;

export interface ActivateFrame {
  type: 'Activate';
  entity_key: string;
  fence_token: number;
  version: number;
  schema_version: number;
  hot_state: Record<string, unknown>;
  log_cursors: Record<string, LogCursor>;
  cancelled_scopes: string[];
  inbox: InboxItem[];
  pinned_build?: string | null;
}

export interface InboxBatchFrame {
  type: 'InboxBatch';
  entity_key: string;
  fence_token: number;
  items: InboxItem[];
}

export interface DispatchEffectFrame {
  type: 'DispatchEffect';
  entity_key: string;
  effect_id: string;
  scope?: string;
  kind: string;
  payload: unknown;
  idempotency_key: string;
  attempt: number;
}

export interface CancelEffectFrame {
  type: 'CancelEffect';
  entity_key: string;
  effect_id: string;
  scope?: string;
}

export interface CommitAckFrame {
  type: 'CommitAck';
  request_id: string;
  entity_key: string;
  version: number;
  lsn: number;
  log_cursors: Record<string, LogCursor>;
}

export interface CommitErrFrame {
  type: 'CommitErr';
  request_id: string;
  entity_key: string;
  code: string;
  message: string;
}

export interface DeactivateFrame {
  type: 'Deactivate';
  entity_key: string;
  reason: string;
}

export type ServerToWorkerFrame =
  | ActivateFrame
  | InboxBatchFrame
  | DispatchEffectFrame
  | CancelEffectFrame
  | CommitAckFrame
  | CommitErrFrame
  | DeactivateFrame;

// ---------------------------------------------------------------------------
// Unified Kernel Transport & Client Interface
// ---------------------------------------------------------------------------

export interface WorkerConnection {
  send(frame: WorkerToServerFrame): void;
  onFrame(handler: (frame: ServerToWorkerFrame) => void): () => void;
  close(): Promise<void>;
}

export interface KernelClient {
  // Data-plane HTTP v2 operations
  putBlob(bytes: Uint8Array | string): Promise<BlobRef>;
  getBlob(sha256: string): Promise<Uint8Array>;
  getBlobText(sha256: string): Promise<string>;
  readLog<T = unknown>(
    entityType: string,
    entityId: string,
    log: string,
    opts?: { fromSeq?: number; limit?: number },
  ): Promise<LogReadResponse<T>>;
  sendAction(entityType: string, entityId: string, kind: string, payload: unknown): Promise<void>;
  sendUpdate<T = unknown>(entityType: string, entityId: string, kind: string, payload: unknown): Promise<T>;
  resolvePromise(promiseId: string, payload: unknown): Promise<void>;
  getHotState(entityType: string, entityId: string): Promise<HotStateResponse>;
  subscribeStream(
    entityType: string,
    entityId: string,
    onChunk: (chunk: StreamChunkFrame) => void,
  ): () => void;

  // Worker bidi stream
  connectWorker(registration: Omit<RegisterFrame, 'type'>): Promise<WorkerConnection>;
}
