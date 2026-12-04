// The napi-rs binding (crates/node). Everything crosses as JSON strings; this
// file only types the raw functions. Build it with `npm run build:native`.

import { createRequire } from 'node:module';

export interface NativeClient {
  health(): Promise<string>;
  send(type: string, id: string, action: string, idempotencyKey?: string | null): Promise<string>;
  updateOnce(type: string, id: string, action: string, updateId: string, waitMs: number): Promise<string>;
  pollActivation(worker: string, types: string[], waitMs: number): Promise<string | null>;
  rehydrate(type: string, id: string): Promise<string>;
  commit(request: string): Promise<string>;
  snapshot(type: string, id: string, version: number, schema: number, state: string): Promise<boolean>;
  block(type: string, id: string, reason: string): Promise<void>;
  unblock(type: string, id: string): Promise<void>;
  pollEffect(worker: string, types: string[], waitMs: number): Promise<string | null>;
  completeEffect(effectId: string, attempt: number, result: string): Promise<boolean>;
  completeEffectEager(effectId: string, attempt: number, result: string, worker: string, types: string[]): Promise<string>;
  heartbeatEffect(effectId: string, attempt: number): Promise<boolean>;
  entity(type: string, id: string): Promise<string | null>;
  journal(type: string, id: string): Promise<string>;
}

export interface DevServerOptions {
  dataDir: string;
  port?: number;
  snapshotEvery?: number;
  leaseTtlMs?: number;
  maxBatch?: number;
  checkpointEvery?: number;
}

export interface NativeDevServer {
  readonly url: string;
  readonly recoveredRecords: number;
  stop(): Promise<void>;
}

interface Binding {
  hash(text: string): string;
  NativeClient: new (url: string, retryForMs?: number | null) => NativeClient;
  DevServer: { start(options: DevServerOptions): Promise<NativeDevServer> };
}

const require = createRequire(import.meta.url);

function load(): Binding {
  const path = process.env.DURABLE_REDUCER_NATIVE ?? new URL('../../native/durable_reducer.node', import.meta.url).pathname;
  try {
    return require(path) as Binding;
  } catch (e) {
    throw new Error(`durable-reducer: cannot load the native binding at ${path}; run \`npm run build:native\`. ${String(e)}`);
  }
}

export const native: Binding = load();
