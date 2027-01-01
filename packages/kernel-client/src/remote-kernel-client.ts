import WebSocket from 'ws';
import {
  parseEntityKey, type BlobRef, type CommitFrame, type HotStateResponse, type InboxItem,
  type KernelClient, type LogReadResponse, type RegisterFrame, type ServerToWorkerFrame,
  type StreamChunkFrame, type WorkerConnection, type WorkerToServerFrame,
} from './protocol.js';

export interface WireCodec {
  readonly contentType: 'json' | 'cbor';
  encode(frame: unknown): string | Uint8Array;
  decode(raw: string | Buffer | ArrayBuffer | Buffer[]): unknown;
}

export const jsonWireCodec: WireCodec = {
  contentType: 'json',
  encode: (frame) => JSON.stringify(frame),
  decode(raw) {
    const str = typeof raw === 'string' ? raw
      : Buffer.isBuffer(raw) ? raw.toString('utf8')
      : Array.isArray(raw) ? Buffer.concat(raw).toString('utf8')
      : Buffer.from(raw).toString('utf8');
    return JSON.parse(str) as unknown;
  },
};

export interface RemoteKernelClientOptions {
  baseUrl: string;
  headers?: Record<string, string>;
  codec?: WireCodec;
}

export interface BuildsUpdateBody {
  current?: string | null;
  ramp?: { build: string; percent: number } | null;
  retire?: string[];
}

function toWireKey(key: string): string {
  const { entityType, entityId } = parseEntityKey(key);
  return `${entityType}/${entityId}`;
}

function fromWireKey(key: string): string {
  const slash = key.indexOf('/');
  return slash !== -1 ? `${key.slice(0, slash)}:${key.slice(slash + 1)}` : key;
}

interface RawRustItem {
  seq?: number;
  action?: { type: string; payload?: unknown };
  update_id?: string;
  source?: { kind: string; key?: string; effect_id?: string; promise_id?: string; timed_out?: boolean };
  id?: string;
}

function translateInboxItem(raw: RawRustItem): InboxItem {
  if (raw.action && raw.seq !== undefined) {
    const src = raw.source;
    let itemType: InboxItem['item_type'] = raw.update_id ? 'update' : 'action';
    let effectId: string | undefined;
    let promiseId: string | undefined;
    let timerId: string | undefined;
    if (src?.kind === 'effect') { itemType = 'effect_ok'; effectId = src.effect_id; }
    else if (src?.kind === 'promise') { itemType = src.timed_out ? 'promise_timeout' : 'promise_resolved'; promiseId = src.promise_id; }
    else if (src?.kind === 'timer') { itemType = 'timer'; timerId = src.key; }
    return {
      id: String(raw.seq), item_type: itemType, kind: raw.action.type, payload: raw.action.payload,
      update_id: raw.update_id, effect_id: effectId, promise_id: promiseId, timer_id: timerId,
    };
  }
  return raw as unknown as InboxItem;
}

function translateServerFrame(raw: Record<string, unknown>): ServerToWorkerFrame {
  switch (raw.type) {
    case 'Activate':
      return {
        type: 'Activate',
        entity_key: fromWireKey(String(raw.entity_key)),
        fence_token: Number(raw.fence_token),
        version: Number(raw.version),
        schema_version: Number(raw.schema_version ?? 0),
        hot_state: raw.hot_state && typeof raw.hot_state === 'object' && !Array.isArray(raw.hot_state)
          ? (raw.hot_state as Record<string, unknown>) : {},
        log_cursors: (raw.log_cursors as Record<string, { first_seq: number; next_seq: number }>) ?? {},
        cancelled_scopes: Array.isArray(raw.cancelled_scopes) ? (raw.cancelled_scopes as string[]) : [],
        inbox: (Array.isArray(raw.inbox) ? (raw.inbox as RawRustItem[]) : []).map(translateInboxItem),
      };
    case 'InboxBatch':
      return {
        type: 'InboxBatch',
        entity_key: fromWireKey(String(raw.entity_key)),
        fence_token: Number(raw.fence_token),
        items: (Array.isArray(raw.items) ? (raw.items as RawRustItem[]) : []).map(translateInboxItem),
      };
    case 'Deactivate':
      return { type: 'Deactivate', entity_key: fromWireKey(String(raw.entity_key)), reason: String(raw.reason ?? 'evicted') };
    case 'DispatchEffect':
      return {
        type: 'DispatchEffect',
        entity_key: fromWireKey(String(raw.entity_key)),
        effect_id: String(raw.effect_id),
        kind: String(raw.kind),
        payload: raw.payload,
        scope: typeof raw.scope === 'string' ? raw.scope : undefined,
        attempt: Number(raw.attempt ?? 1),
        idempotency_key: String(raw.idempotency_key ?? raw.effect_id),
      };
    case 'CancelEffect':
      return {
        type: 'CancelEffect',
        entity_key: fromWireKey(String(raw.entity_key)),
        effect_id: String(raw.effect_id),
        scope: typeof raw.scope === 'string' ? raw.scope : undefined,
      };
    case 'CommitAck':
      return {
        type: 'CommitAck',
        request_id: String(raw.request_id),
        entity_key: fromWireKey(String(raw.entity_key)),
        version: Number(raw.version),
        lsn: Number(raw.lsn),
        log_cursors: (raw.log_cursors as Record<string, { first_seq: number; next_seq: number }>) ?? {},
      };
    case 'CommitErr':
      return {
        type: 'CommitErr',
        request_id: String(raw.request_id),
        entity_key: fromWireKey(String(raw.entity_key)),
        code: (raw.code as 'stale_fence' | 'version_conflict' | 'invalid') ?? 'invalid',
        message: String(raw.message ?? 'commit error'),
      };
    default:
      return raw as unknown as ServerToWorkerFrame;
  }
}

export class RemoteKernelClient implements KernelClient {
  private readonly baseUrl: string;
  private readonly wsBaseUrl: string;
  private readonly headers: Record<string, string>;
  private readonly codec: WireCodec;

  constructor(opts: RemoteKernelClientOptions) {
    this.baseUrl = opts.baseUrl.replace(/\/+$/, '');
    this.wsBaseUrl = this.baseUrl.replace(/^http:\/\//, 'ws://').replace(/^https:\/\//, 'wss://');
    this.headers = opts.headers ?? {};
    this.codec = opts.codec ?? jsonWireCodec;
  }

  private enc(s: string): string { return encodeURIComponent(s); }

  private async requestJson<T>(method: string, path: string, body?: unknown): Promise<T> {
    const res = await fetch(`${this.baseUrl}${path}`, {
      method,
      headers: { ...this.headers, ...(body !== undefined ? { 'content-type': 'application/json' } : {}) },
      body: body !== undefined ? JSON.stringify(body) : undefined,
    });
    if (!res.ok) throw new Error(`Kernel HTTP ${method} ${path} failed (${res.status}): ${await res.text().catch(() => '')}`);
    const ct = res.headers.get('content-type') ?? '';
    if (ct.includes('application/json')) return (await res.json()) as T;
    const text = await res.text();
    return (text ? JSON.parse(text) : undefined) as T;
  }

  async putBlob(bytes: Uint8Array | string): Promise<BlobRef> {
    const body = typeof bytes === 'string' ? Buffer.from(bytes, 'utf8') : Buffer.from(bytes);
    const res = await fetch(`${this.baseUrl}/v2/blobs`, {
      method: 'POST', headers: { ...this.headers, 'content-type': 'application/octet-stream' }, body,
    });
    if (!res.ok) throw new Error(`POST /v2/blobs failed (${res.status}): ${await res.text()}`);
    return (await res.json()) as BlobRef;
  }

  async getBlob(sha256: string): Promise<Uint8Array> {
    const res = await fetch(`${this.baseUrl}/v2/blobs/${this.enc(sha256)}`, { method: 'GET', headers: this.headers });
    if (!res.ok) throw new Error(`GET /v2/blobs/${sha256} failed (${res.status}): ${await res.text()}`);
    return new Uint8Array(await res.arrayBuffer());
  }

  async getBlobText(sha256: string): Promise<string> {
    return Buffer.from(await this.getBlob(sha256)).toString('utf8');
  }

  async readLog<T = unknown>(entityType: string, entityId: string, log: string, opts?: { fromSeq?: number; limit?: number }): Promise<LogReadResponse<T>> {
    const params = new URLSearchParams();
    if (opts?.fromSeq !== undefined) params.set('from_seq', String(opts.fromSeq));
    if (opts?.limit !== undefined) params.set('limit', String(opts.limit));
    const qs = params.toString();
    return this.requestJson<LogReadResponse<T>>('GET', `/v2/entities/${this.enc(entityType)}/${this.enc(entityId)}/logs/${this.enc(log)}${qs ? `?${qs}` : ''}`);
  }

  async sendAction(entityType: string, entityId: string, kind: string, payload: unknown): Promise<void> {
    await this.requestJson<unknown>('POST', `/v2/entities/${this.enc(entityType)}/${this.enc(entityId)}/actions`, { kind, payload });
  }

  async sendUpdate<T = unknown>(entityType: string, entityId: string, kind: string, payload: unknown): Promise<T> {
    const reply = await this.requestJson<unknown>('POST', `/v2/entities/${this.enc(entityType)}/${this.enc(entityId)}/updates`, { kind, payload });
    if (reply && typeof reply === 'object' && ('state' in reply || 'status' in reply)) {
      const r = reply as { state?: string; status?: string; outcome?: { status: 'ok'; result: T } | { status: 'err'; error: string }; update_id?: string };
      const st = r.state ?? r.status;
      if (st === 'done' && r.outcome) {
        if (r.outcome.status === 'ok') return r.outcome.result;
        throw new Error(r.outcome.error);
      }
      if (st === 'pending') throw new Error(`Update ${r.update_id ?? ''} timed out while pending`);
    }
    return reply as T;
  }

  async resolvePromise(promiseId: string, payload: unknown): Promise<void> {
    await this.requestJson<unknown>('POST', `/v2/promises/${this.enc(promiseId)}/resolve`, { payload });
  }

  async getHotState(entityType: string, entityId: string): Promise<HotStateResponse> {
    return this.requestJson<HotStateResponse>('GET', `/v2/entities/${this.enc(entityType)}/${this.enc(entityId)}/hot`);
  }

  async setBuilds(body: BuildsUpdateBody): Promise<unknown> {
    return this.requestJson<unknown>('POST', '/v1/builds', body);
  }

  async getMetricsText(): Promise<string> {
    const res = await fetch(`${this.baseUrl}/metrics`, { method: 'GET', headers: this.headers });
    if (!res.ok) throw new Error(`GET /metrics failed (${res.status})`);
    return res.text();
  }

  subscribeStream(entityType: string, entityId: string, onChunk: (chunk: StreamChunkFrame) => void): () => void {
    const url = `${this.wsBaseUrl}/v2/entities/${this.enc(entityType)}/${this.enc(entityId)}/stream`;
    const ws = new WebSocket(url, { headers: this.headers });
    ws.on('message', (data) => {
      try {
        const text = typeof data === 'string' ? data : Buffer.isBuffer(data) ? data.toString('utf8') : String(data);
        const p = JSON.parse(text) as Record<string, unknown>;
        onChunk({
          type: 'StreamChunk',
          entity_key: fromWireKey(String(p.entity_key ?? `${entityType}/${entityId}`)),
          durable_seq: Number(p.durable_seq ?? 0),
          sub_seq: Number(p.sub_seq ?? 0),
          payload: p.payload,
        });
      } catch {}
    });
    return () => { if (ws.readyState === WebSocket.OPEN || ws.readyState === WebSocket.CONNECTING) ws.close(); };
  }

  async connectWorker(registration: Omit<RegisterFrame, 'type'>): Promise<WorkerConnection> {
    const ws = new WebSocket(`${this.wsBaseUrl}/v2/worker/stream`, { headers: this.headers });
    const handlers = new Set<(frame: ServerToWorkerFrame) => void>();
    const lastConsumedSeq = new Map<string, number>();

    await new Promise<void>((resolve, reject) => {
      const onOpen = () => { ws.off('error', onError); resolve(); };
      const onError = (err: Error) => { ws.off('open', onOpen); reject(err); };
      ws.once('open', onOpen);
      ws.once('error', onError);
    });

    ws.on('message', (raw) => {
      const frame = translateServerFrame(this.codec.decode(raw as Buffer) as Record<string, unknown>);
      if (frame.type === 'Activate') {
        if (frame.inbox.length > 0) {
          const firstSeq = Number(frame.inbox[0]!.id);
          if (Number.isFinite(firstSeq) && firstSeq >= 1) lastConsumedSeq.set(frame.entity_key, firstSeq - 1);
          else lastConsumedSeq.delete(frame.entity_key);
        } else {
          lastConsumedSeq.delete(frame.entity_key);
        }
      }
      else if (frame.type === 'Deactivate') lastConsumedSeq.delete(frame.entity_key);
      for (const h of handlers) h(frame);
    });

    const translateOutbound = (frame: WorkerToServerFrame): Record<string, unknown> => {
      switch (frame.type) {
        case 'Register': return { ...frame };
        case 'Commit': {
          const c = frame as CommitFrame;
          let throughSeq = lastConsumedSeq.get(c.entity_key);
          for (const id of c.consumed_inbox_ids ?? []) {
            const n = Number(id);
            if (Number.isFinite(n) && (throughSeq === undefined || n > throughSeq)) throughSeq = n;
          }
          if (throughSeq !== undefined) lastConsumedSeq.set(c.entity_key, throughSeq);
          const out: Record<string, unknown> = {
            type: 'Commit', request_id: c.request_id, entity_key: toWireKey(c.entity_key),
            fence_token: c.fence_token, expected_version: c.expected_version,
            schema_version: c.schema_version,
            ...(throughSeq !== undefined ? { through_seq: throughSeq } : {}),
            hot_ops: c.hot_ops, log_ops: c.log_ops,
            effects: c.effects.map((e) => ({
              scope: e.scope, kind: e.kind, payload: e.payload ?? null, idempotency_key: e.effect_id,
              on_ok: e.on_ok, on_err: e.on_err,
              ...(e.retry ? { retry: e.retry } : {}),
              ...(e.timeout_ms !== undefined ? { timeout_ms: e.timeout_ms } : {}),
            })),
            cancel_scopes: c.cancel_scopes,
            promises: c.promises.map((p) => ({
              id: p.promise_id, name: p.promise_id, scope: p.scope,
              on_resolve: p.on_resolve, on_timeout: p.on_timeout, timeout_ms: p.timeout_ms,
            })),
            timers: c.timers.map((t) => ({ key: t.timer_id, after_ms: t.fire_after_ms, kind: t.action_kind, payload: t.payload ?? null })),
            replies: c.replies.map((r) => ({
              update_id: r.update_id, ok: r.ok, payload: r.payload ?? null,
              ...(r.ok ? {} : { error: typeof r.payload === 'string' ? r.payload : JSON.stringify(r.payload) }),
            })),
            sends: (c.sends ?? []).map((s) => {
              const t = parseEntityKey(s.entity_key);
              return { to: { type: t.entityType, id: t.entityId }, action: { type: s.kind, payload: s.payload ?? null } };
            }),
            resolve_promises: (c.resolve_promises ?? []).map((rp) => ({ promise_id: rp.promise_id, payload: rp.payload ?? null })),
          };
          if (c.pinned_build !== undefined) out.pinned_build = c.pinned_build;
          if (c.active !== undefined) out.active = c.active;
          if (c.release !== undefined) out.release = c.release;
          return out;
        }
        case 'EffectResult':
          return { type: 'EffectResult', entity_key: toWireKey(frame.entity_key), effect_id: frame.effect_id, ok: frame.ok, payload: frame.payload ?? null, retryable: false };
        case 'StreamChunk':
          return { type: 'StreamChunk', entity_key: toWireKey(frame.entity_key), durable_seq: frame.durable_seq, sub_seq: frame.sub_seq, payload: frame.payload ?? null };
        case 'Heartbeat': return { type: 'Heartbeat' };
        case 'Release':
          lastConsumedSeq.delete(frame.entity_key);
          return { type: 'Release', entity_key: toWireKey(frame.entity_key), fence_token: frame.fence_token };
      }
    };

    ws.send(this.codec.encode({ type: 'Register', ...registration }));
    return {
      send: (frame) => { if (ws.readyState === WebSocket.OPEN) ws.send(this.codec.encode(translateOutbound(frame))); },
      onFrame: (handler) => { handlers.add(handler); return () => { handlers.delete(handler); }; },
      close: async () => {
        if (ws.readyState === WebSocket.CLOSED) return;
        await new Promise<void>((resolve) => { ws.once('close', () => resolve()); ws.close(); });
      },
    };
  }
}
