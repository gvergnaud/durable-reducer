// The typed client: send actions and run updates against entities.

import { randomUUID } from 'node:crypto';
import { native, type DevServerOptions, type NativeClient, type NativeDevServer } from './native.js';
import {
  DurableError,
  UpdateRejectedError,
  toDurableError,
  type ActionName,
  type InputOf,
  type OutputOf,
  type ActionsOf,
  type EntityRef,
  type EntitySpec,
  type UpdateName,
  type UpdatesOf,
} from './types.js';
import type { EntityView, JournalEntry, UpdateReply } from './wire.js';

export interface ClientOptions {
  /** How long a call retries while the server is unreachable. Default 30000. */
  retryForMs?: number;
}

export class Client {
  private readonly native: NativeClient;

  constructor(url: string, options: ClientOptions = {}) {
    this.native = new native.NativeClient(url, options.retryForMs ?? 30_000);
  }

  entity<S extends EntitySpec>(ref: EntityRef<S>, id: string): EntityHandle<S> {
    return new EntityHandle<S>(this.native, ref.type, id);
  }
}

async function call<T>(f: () => Promise<T>): Promise<T> {
  try {
    return await f();
  } catch (e) {
    throw toDurableError(e);
  }
}

export class EntityHandle<S extends EntitySpec> {
  constructor(
    private readonly native: NativeClient,
    readonly type: string,
    readonly id: string,
  ) {}

  /**
   * Append an action to the entity's inbox. Resolves once it is durable.
   * Pass an idempotency key to make retries across processes safe; one is
   * generated otherwise (retries inside this call are always safe).
   */
  async send<A extends ActionName<S>>(
    action: A,
    payload: ActionsOf<S>[A],
    options: { idempotencyKey?: string } = {},
  ): Promise<{ seq: number; duplicate: boolean }> {
    const body = JSON.stringify({ type: action, payload: payload ?? null });
    return JSON.parse(await call(() => this.native.send(this.type, this.id, body, options.idempotencyKey ?? null)));
  }

  /**
   * Run an update: its handler's result, once the transition that ran it is
   * durable. The update id makes it exactly once: call again with the same
   * id (after a timeout, a crash) to get the same result.
   */
  async update<U extends UpdateName<S>>(
    update: U,
    input: InputOf<UpdatesOf<S>[U]>,
    options: { updateId?: string; timeoutMs?: number } = {},
  ): Promise<OutputOf<UpdatesOf<S>[U]>> {
    const updateId = options.updateId ?? randomUUID();
    const body = JSON.stringify({ type: update, payload: input ?? null });
    const deadline = Date.now() + (options.timeoutMs ?? 60_000);
    for (;;) {
      const wait = Math.max(0, Math.min(deadline - Date.now(), 20_000));
      const reply = JSON.parse(
        await call(() => this.native.updateOnce(this.type, this.id, body, updateId, wait)),
      ) as UpdateReply;
      if (reply.state === 'done') {
        if (reply.outcome.status === 'err') throw new UpdateRejectedError(reply.outcome.error);
        return reply.outcome.result as OutputOf<UpdatesOf<S>[U]>;
      }
      if (Date.now() >= deadline) {
        throw new DurableError('timeout', `update ${updateId} is durable but still pending; call again with this updateId`);
      }
    }
  }

  /** The server's view: version, inbox, snapshot, outbox, timers. */
  async inspect(): Promise<EntityView | null> {
    const raw = await call(() => this.native.entity(this.type, this.id));
    return raw ? (JSON.parse(raw) as EntityView) : null;
  }

  /** The recent history of the entity, for debugging. */
  async journal(): Promise<JournalEntry[]> {
    return JSON.parse(await call(() => this.native.journal(this.type, this.id)));
  }

  /** Resume an entity blocked after a non-determinism was detected. */
  async unblock(): Promise<void> {
    await call(() => this.native.unblock(this.type, this.id));
  }
}

export type DevServer = NativeDevServer;

/** Start a server inside this process (development and tests). */
export function startDevServer(options: DevServerOptions): Promise<DevServer> {
  return native.DevServer.start(options);
}
