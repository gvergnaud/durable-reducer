// The JSON shapes exchanged with the server (crates/engine/src/model.rs).

export interface EntityKey {
  type: string;
  id: string;
}

export interface WireAction {
  type: string;
  payload: unknown;
}

export type Source =
  | { kind: 'client' }
  | { kind: 'timer'; key: string }
  | { kind: 'effect'; effect_id: string }
  | { kind: 'entity'; from: EntityKey };

export interface Item {
  seq: number;
  action: WireAction;
  update_id?: string | null;
  source: Source;
}

export interface WireEffect {
  name: string;
  input: unknown;
  on_ok?: string | undefined;
  on_err?: string | undefined;
  retry: { max_attempts: number; initial_backoff_ms: number; max_backoff_ms: number };
  timeout_ms: number;
}

export interface WireTimer {
  key: string;
  after_ms: number;
  action: WireAction;
}

export interface WireSend {
  to: EntityKey;
  action: WireAction;
}

export type WireUpdateResult =
  | { update_id: string; status: 'ok'; result: unknown }
  | { update_id: string; status: 'err'; error: string };

export interface Outcome {
  effects: WireEffect[];
  timers: WireTimer[];
  cancel_timers: string[];
  sends: WireSend[];
  update_results: WireUpdateResult[];
  rejected: { seq: number; error: string }[];
}

export interface Activation {
  entity: EntityKey;
  token: number;
  version: number;
  items: Item[];
  through_seq: number;
  snapshot_required: boolean;
  lease_expires_at: number;
}

export interface Snapshot {
  version: number;
  schema: number;
  state: unknown;
}

export interface Rehydration {
  entity: EntityKey;
  version: number;
  snapshot: Snapshot | null;
  log: { version: number; items: Item[]; outcome_hash: string }[];
}

export interface CommitReply {
  version: number;
  duplicate: boolean;
  /** Eager: the effects this commit scheduled, claimed for the committing worker. */
  effects?: EffectTask[];
}

/** An effect completion; with eager, the entity's lease when the result made it ready. */
export interface CompleteReply {
  accepted: boolean;
  activation?: Activation;
}

export interface EffectTask {
  effect_id: string;
  entity: EntityKey;
  name: string;
  input: unknown;
  attempt: number;
  deadline: number;
}

export type UpdateReply =
  | { state: 'pending'; seq: number }
  | {
      state: 'done';
      version: number;
      outcome: { status: 'ok'; result: unknown } | { status: 'err'; error: string };
    };

export interface JournalEntry {
  at: number;
  version: number;
  event: string;
  detail?: unknown;
}

export interface EntityView {
  entity: EntityKey;
  version: number;
  inbox: Item[];
  snapshot: Snapshot | null;
  log_len: number;
  blocked: string | null;
  leased: boolean;
  effects: unknown[];
  timers: unknown[];
}
