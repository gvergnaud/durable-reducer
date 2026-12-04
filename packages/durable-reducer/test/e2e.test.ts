// End to end: the TypeScript SDK, the napi binding and an embedded server.

import { after, before, describe, test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdirSync, rmSync } from 'node:fs';
import { join } from 'node:path';
import {
  Client,
  NonRetryableError,
  UpdateRejectedError,
  Worker,
  defineEffects,
  defineEntity,
  startDevServer,
  type DevServer,
  type EffectFailure,
} from '../src/index.js';

const dataRoot = join(process.cwd(), '.durable-data', `e2e-${process.pid}`);
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

async function until(what: string, check: () => Promise<boolean>, timeoutMs = 10_000) {
  const deadline = Date.now() + timeoutMs;
  while (!(await check())) {
    if (Date.now() > deadline) throw new Error(`timed out waiting for ${what}`);
    await sleep(20);
  }
}

// --- the entities under test -------------------------------------------------

interface AccountSpec {
  state: { balance: number; history: string[]; receipts: string[]; failures: string[]; reminders: number };
  actions: {
    deposit: { id: string; amount: number; receipt?: boolean; remindInMs?: number };
    transfer: { id: string; to: string; amount: number };
    receipt: { id: string; printedBy: string };
    receiptFailed: EffectFailure<{ id: string; mode: 'ok' | 'flaky' | 'broken' }>;
    remind: {};
    explode: {};
  };
  updates: {
    balance: { input: {}; output: number };
    withdraw: { input: { amount: number }; output: { balance: number } };
    state: { input: {}; output: AccountSpec['state'] };
  };
  effects: {
    print: { input: { id: string; mode: 'ok' | 'flaky' | 'broken' }; output: { id: string; printedBy: string } };
  };
}

const accountActions = (tag: string) =>
  ({
    deposit: (s, p, fx) => {
      if (p.receipt) {
        const mode = p.id.includes('broken') ? 'broken' : p.id.includes('flaky') ? 'flaky' : 'ok';
        fx.run('print', { id: p.id, mode }, {
          onOk: 'receipt',
          onErr: 'receiptFailed',
          retry: { maxAttempts: 4, initialBackoffMs: 10, maxBackoffMs: 50 },
        });
      }
      if (p.remindInMs !== undefined) fx.after('remind', p.remindInMs, 'remind', {});
      return { ...s, balance: s.balance + p.amount, history: [...s.history, `${tag}${p.id}`] };
    },
    transfer: (s, p, fx) => {
      fx.send(account, p.to, 'deposit', { id: `${p.id}>rx`, amount: p.amount });
      return { ...s, balance: s.balance - p.amount, history: [...s.history, p.id] };
    },
    receipt: (s, p) => ({ ...s, receipts: [...s.receipts, p.id] }),
    receiptFailed: (s, p) => ({ ...s, failures: [...s.failures, `${p.input.id}:${p.attempts}`] }),
    remind: (s) => ({ ...s, reminders: s.reminders + 1 }),
    explode: () => {
      throw new Error('kaboom');
    },
  }) satisfies Parameters<typeof defineEntity<AccountSpec>>[0]['actions'];

const updates: Parameters<typeof defineEntity<AccountSpec>>[0]['updates'] = {
  balance: (s) => [s, s.balance],
  state: (s) => [s, s],
  withdraw: (s, { amount }) => {
    if (amount > s.balance) throw new Error(`insufficient funds: ${s.balance}`);
    return [{ ...s, balance: s.balance - amount }, { balance: s.balance - amount }];
  },
};

const account = defineEntity<AccountSpec>({
  type: 'account',
  initial: () => ({ balance: 0, history: [], receipts: [], failures: [], reminders: 0 }),
  actions: accountActions(''),
  updates,
});

const flakyAttempts = new Map<string, number>();
const printer = defineEffects(account, {
  print: async ({ id, mode }, ctx) => {
    if (mode === 'broken') throw new NonRetryableError('printer on fire');
    if (mode === 'flaky') {
      const n = (flakyAttempts.get(id) ?? 0) + 1;
      flakyAttempts.set(id, n);
      if (n < 3) throw new Error(`jammed (attempt ${ctx.attempt})`);
    }
    return { id, printedBy: ctx.idempotencyKey };
  },
});

// --- harness ------------------------------------------------------------------

let server: DevServer;
let client: Client;
let dir: string;

function worker(extra: Partial<ConstructorParameters<typeof Worker>[0]> = {}) {
  return new Worker({ url: server.url, entities: [account], effects: [printer], pollWaitMs: 200, ...extra }).start();
}

let port = 0;

/** Open (or reopen, on the same port, like a restarted server) the server. */
async function openServer(snapshotEvery = 4) {
  server = await startDevServer({ dataDir: dir, port, snapshotEvery, leaseTtlMs: 2_000 });
  port = Number(new URL(server.url).port);
  client = new Client(server.url, { retryForMs: 10_000 });
}

describe('durable-reducer end to end', () => {
  before(async () => {
    dir = join(dataRoot, 'main');
    rmSync(dataRoot, { recursive: true, force: true });
    mkdirSync(dir, { recursive: true });
    await openServer();
  });
  after(async () => {
    await server.stop();
    rmSync(dataRoot, { recursive: true, force: true });
  });

  test('actions, updates, effects and timers', async () => {
    const w = worker();
    const a = client.entity(account, 'alice');
    await a.send('deposit', { id: 'd1', amount: 100, receipt: true, remindInMs: 50 });
    await a.send('deposit', { id: 'd2', amount: 20 });
    assert.equal(await a.update('balance', {}), 120);
    assert.deepEqual(await a.update('withdraw', { amount: 70 }), { balance: 50 });
    await assert.rejects(a.update('withdraw', { amount: 1_000 }), UpdateRejectedError);
    await until('receipt and reminder', async () => {
      const s = await a.update('balance', {});
      const j = await a.journal();
      return s === 50 && j.some((e) => e.event === 'timer_fired') && j.some((e) => e.event === 'effect_ok');
    });
    const view = await a.inspect();
    assert.equal(view?.inbox.length, 0);
    assert.equal(view?.effects.length, 0);
    await w.stop();
  });

  for (const eager of [true, false]) {
    test(`effects ${eager ? 'run eagerly on the committing worker' : 'go through dispatch'}, same outcome`, async () => {
      const w = worker({ eager });
      try {
        const e = client.entity(account, `erin-${eager}`);
        // One at a time: nothing else leases the entity when the receipt's result comes back.
        for (let i = 0; i < 5; i++) {
          await e.send('deposit', { id: `e${i}`, amount: 1, receipt: true });
          await until(`receipt ${i}`, async () => (await e.journal()).filter((j) => j.event === 'effect_ok').length === i + 1);
        }
        assert.equal(await e.update('balance', {}), 5);
        if (eager) {
          assert.equal(w.stats.eagerEffects, 5, 'every receipt claimed at its commit');
          assert.ok(w.stats.eagerActivations >= 1, 'results applied on the returned lease');
        } else {
          assert.equal(w.stats.eagerEffects, 0);
          assert.equal(w.stats.eagerActivations, 0);
        }
      } finally {
        await w.stop();
      }
    });
  }

  test('an update is exactly once: same id, same result, applied once', async () => {
    const w = worker();
    const b = client.entity(account, 'bob');
    await b.send('deposit', { id: 'd1', amount: 10 });
    const first = await b.update('withdraw', { amount: 3 }, { updateId: 'w-1' });
    const again = await b.update('withdraw', { amount: 3 }, { updateId: 'w-1' });
    assert.deepEqual(first, { balance: 7 });
    assert.deepEqual(again, { balance: 7 });
    assert.equal(await b.update('balance', {}), 7);
    await w.stop();
  });

  test('a throwing handler rejects its item and leaves the state alone', async () => {
    const w = worker();
    const c = client.entity(account, 'carol');
    await c.send('deposit', { id: 'd1', amount: 5 });
    await c.send('explode', {});
    await c.send('deposit', { id: 'd2', amount: 5 });
    assert.equal(await c.update('balance', {}), 10);
    const committed = (await c.journal()).filter((e) => e.event === 'committed');
    assert.ok(committed.some((e) => JSON.stringify(e.detail).includes('kaboom')));
    await w.stop();
  });

  test('effects retry with backoff, and give up into onErr', async () => {
    const w = worker();
    const d = client.entity(account, 'dave');
    await d.send('deposit', { id: 'flaky-1', amount: 1, receipt: true });
    await d.send('deposit', { id: 'broken-1', amount: 1, receipt: true });
    await until('effects settle', async () => ((await d.inspect())?.effects.length ?? 1) === 0 && (await d.inspect())?.inbox.length === 0);
    const journal = await d.journal();
    assert.ok(journal.some((e) => e.event === 'effect_retry'), 'flaky effect retried');
    assert.ok(journal.some((e) => e.event === 'effect_failed'), 'broken effect gave up');
    assert.equal(flakyAttempts.get('flaky-1'), 3);
    await w.stop();
  });

  test('sends between entities are delivered exactly once', async () => {
    const w = worker();
    const e = client.entity(account, 'erin');
    const f = client.entity(account, 'frank');
    await e.send('deposit', { id: 'd1', amount: 50 });
    await e.send('transfer', { id: 't1', to: 'frank', amount: 20 });
    assert.equal(await e.update('balance', {}), 30);
    await until('frank credited', async () => (await f.update('balance', {})) === 20);
    await w.stop();
  });

  test('a crashed worker loses nothing: the next one rehydrates and replays', async () => {
    const w1 = worker();
    const g = client.entity(account, 'grace');
    for (let i = 0; i < 6; i++) await g.send('deposit', { id: `d${i}`, amount: 1 });
    assert.equal(await g.update('balance', {}), 6);
    await w1.stop({ snapshot: false }); // as if killed: its memory is gone
    const w2 = worker();
    await g.send('deposit', { id: 'd6', amount: 1 });
    assert.equal(await g.update('balance', {}), 7);
    assert.ok(w2.stats.rehydrations >= 1, 'rehydrated');
    assert.ok(w2.stats.replayedTransitions >= 1, 'replayed the log since the snapshot');
    await w2.stop();
  });

  test('a graceful stop hands in snapshots: the next worker replays nothing', async () => {
    const w1 = worker();
    const h = client.entity(account, 'heidi');
    for (let i = 0; i < 3; i++) await h.send('deposit', { id: `d${i}`, amount: 2 });
    assert.equal(await h.update('balance', {}), 6);
    await w1.stop();
    assert.ok(w1.stats.snapshotsSent >= 1);
    const w2 = worker();
    assert.equal(await h.update('balance', {}), 6);
    assert.equal(w2.stats.replayedTransitions, 0);
    await w2.stop();
  });

  test('an entity sleeping on a timer leaves the cache and wakes from its snapshot', async () => {
    const w = worker({ cacheIdleMs: 300, pollWaitMs: 100 });
    try {
      const s = client.entity(account, 'sleeper');
      await s.send('deposit', { id: 'd1', amount: 5, remindInMs: 2_000 });
      await until('the deposit to be cached', async () => w.cachedEntities.includes('account/sleeper'));
      const loaded = w.stats.rehydrations;
      await until('the idle entity to leave the cache', async () => w.cachedEntities.length === 0);
      assert.equal(w.stats.idleEvictions, 1);
      assert.equal((await s.inspect())?.timers.length, 1, 'the timer waits on the server, not in the worker');
      await until('the timer to wake the entity', async () => w.cachedEntities.includes('account/sleeper'));
      assert.equal(w.stats.rehydrations, loaded + 1);
      assert.equal(w.stats.replayedTransitions, 0);
    } finally {
      await w.stop({ snapshot: false });
    }
  });

  test('a server restart keeps everything, including a pending update', async () => {
    const i = client.entity(account, 'ivan');
    await i.send('deposit', { id: 'd1', amount: 9 });
    // No worker yet: the update is durable but pending.
    await assert.rejects(i.update('withdraw', { amount: 4 }, { updateId: 'ivan-w', timeoutMs: 100 }), /pending/);
    await server.stop();
    await openServer();
    assert.ok(server.recoveredRecords > 0);
    const w = worker();
    assert.deepEqual(await i.update('withdraw', { amount: 4 }, { updateId: 'ivan-w' }), { balance: 5 });
    await w.stop();
  });

  test('a changed reducer is caught on replay and blocks the entity', async () => {
    const w1 = worker();
    const j = client.entity(account, 'judy');
    await j.send('deposit', { id: 'd1', amount: 1, receipt: true });
    await j.update('balance', {});
    await w1.stop({ snapshot: false });
    // A deploy that changed what the reducer emits, without a snapshot.
    const changed = defineEntity<AccountSpec>({
      type: 'account',
      initial: account.initial,
      actions: { ...accountActions(''), deposit: (s, p) => ({ ...s, balance: s.balance + p.amount * 2 }) },
      updates,
    });
    const w2 = new Worker({ url: server.url, entities: [changed], pollWaitMs: 200 }).start();
    await j.send('deposit', { id: 'd2', amount: 1 });
    await until('blocked', async () => (await j.inspect())?.blocked != null);
    assert.equal(w2.stats.nondeterminism, 1);
    await w2.stop({ snapshot: false });
    // The fixed code is back: unblock and carry on.
    const w3 = worker();
    await j.unblock();
    assert.equal(await j.update('balance', {}), 2);
    await w3.stop();
  });

  test('snapshots migrate to the new schema', async () => {
    const w1 = worker();
    const k = client.entity(account, 'kim');
    await k.send('deposit', { id: 'd1', amount: 3 });
    await k.update('balance', {});
    await w1.stop(); // snapshot at schema 1
    const v2 = defineEntity<AccountSpec>({
      type: 'account',
      schema: 2,
      migrations: { 1: (s: AccountSpec['state']) => ({ ...s, balance: s.balance * 100 }) },
      initial: account.initial,
      actions: accountActions(''),
      updates,
    });
    const w2 = new Worker({ url: server.url, entities: [v2], effects: [printer], pollWaitMs: 200 }).start();
    assert.equal(await k.update('balance', {}), 300);
    await w2.stop();
  });

  test('a rebuilt state replays like the live one (key order)', async () => {
    // Regression: a snapshot came back with its keys sorted, so an update
    // returning the state replayed to another hash and the entity was blocked.
    const orderDir = join(dataRoot, 'order');
    mkdirSync(orderDir, { recursive: true });
    const s = await startDevServer({ dataDir: orderDir, snapshotEvery: 3, leaseTtlMs: 2_000 });
    const c = new Client(s.url, { retryForMs: 10_000 }).entity(account, 'order');
    const w1 = new Worker({ url: s.url, entities: [account], pollWaitMs: 200 }).start();
    await c.send('deposit', { id: 'd1', amount: 1 });
    await c.update('balance', {});
    await c.update('balance', {}); // v3: the snapshot
    const live = await c.update('state', {}); // v4: in the log, its result is the state
    await w1.stop({ snapshot: false });
    const w2 = new Worker({ url: s.url, entities: [account], pollWaitMs: 200 }).start();
    assert.equal(await c.update('balance', {}, { timeoutMs: 10_000 }), 1);
    assert.ok(w2.stats.replayedTransitions >= 1);
    assert.equal(w2.stats.nondeterminism, 0);
    assert.deepEqual(Object.keys(await c.update('state', {})), Object.keys(live), 'key order survives the snapshot');
    await w2.stop({ snapshot: false });
    await s.stop();
  });
});
