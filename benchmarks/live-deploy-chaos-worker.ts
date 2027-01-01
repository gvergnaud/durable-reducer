import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { RemoteKernelClient } from '../packages/kernel-client/src/index.js';
import { ReducerV2Worker, defineAgent, defineEffects } from '../packages/durable-reducer-v2/src/index.js';
import { ActorWorker, defineActor } from '../packages/durable-reducer-actor/src/index.js';

const args = process.argv.slice(2);
const getArg = (name: string, def: string) => { const i = args.indexOf(name); return i !== -1 && args[i + 1] ? args[i + 1]! : def; };
const BASE_URL = getArg('--url', 'http://127.0.0.1:7242');
const WORKER_ID = getArg('--worker-id', `worker-${process.pid}`);
const BUILD_ID = getArg('--build', 'v1') as 'v1' | 'v2';
const SCHEMA_VER = BUILD_ID === 'v2' ? 2 : 1;
const SLOW_MS = Number(getArg('--slow-ms', '2200'));
const EVENT_LOG = getArg('--event-log', path.join(os.tmpdir(), 'durable_chaos_events.jsonl'));

function logEvent(ev: Record<string, unknown>) {
  fs.appendFileSync(EVENT_LOG, JSON.stringify({ ts: Date.now(), workerId: WORKER_ID, buildId: BUILD_ID, ...ev }) + '\n');
}
const sleep = (ms: number, signal?: AbortSignal) => new Promise<void>((resolve) => {
  const t = setTimeout(resolve, ms);
  signal?.addEventListener('abort', () => { clearTimeout(t); resolve(); }, { once: true });
});

const client = new RemoteKernelClient({ baseUrl: BASE_URL });
const t1Initial = () => SCHEMA_VER === 2
  ? { phase: 'idle', turns: 0, pendingApprovalId: null as string | null, committedSteps: [] as string[], lastBuild: BUILD_ID, migratedFromV1: false, v2Tag: 'native-v2' }
  : { phase: 'idle', turns: 0, pendingApprovalId: null as string | null, committedSteps: [] as string[], lastBuild: BUILD_ID };
const t1Migrations: Record<number, (s: Record<string, unknown>) => Record<string, unknown>> =
  SCHEMA_VER === 2 ? { 1: (s) => ({ ...s, migratedFromV1: true, v2Tag: 'upgraded-v2' }) } : {};

const t1Agent = defineAgent<any>({
  type: 'chaos_t1', schemaVersion: SCHEMA_VER, initial: t1Initial, migrations: t1Migrations,
  actions: {
    startTurn(tx: any, p: { tag: string; mode: 'fast' | 'midturn' | 'approval' }) {
      tx.hot.phase = 'step1'; tx.hot.lastBuild = BUILD_ID;
      tx.log('turns').append({ event: 'start', tag: p.tag, build: BUILD_ID });
      if (p.mode === 'approval') {
        tx.hot.phase = 'awaiting_approval';
        const pr = tx.fx.promise(`appr_${p.tag}`, { onResolve: 'onApproved', timeoutMs: 60_000 });
        tx.hot.pendingApprovalId = pr.id;
        logEvent({ kind: 'approval_created', track: 't1', entityId: tx.entityId, promiseId: pr.id, tag: p.tag });
        return;
      }
      tx.fx.run('workStep', { tag: p.tag, step: 1, slow: false }, { scope: p.tag, onOk: 'onStep1Ok', onErr: 'onErr' });
    },
    onStep1Ok(tx: any, r: { tag: string; stepKey: string }) {
      if (!tx.hot.committedSteps.includes(r.stepKey)) tx.hot.committedSteps.push(r.stepKey);
      tx.hot.phase = 'step2'; tx.hot.lastBuild = BUILD_ID;
      const slow = tx.entityId.startsWith('midturn_') && BUILD_ID === 'v1' && WORKER_ID === 'worker-a-v1';
      tx.fx.run('workStep', { tag: r.tag, step: 2, slow }, { scope: r.tag, onOk: 'onStep2Ok', onErr: 'onErr' });
    },
    onStep2Ok(tx: any, r: { tag: string; stepKey: string }) {
      if (!tx.hot.committedSteps.includes(r.stepKey)) tx.hot.committedSteps.push(r.stepKey);
      tx.hot.phase = 'idle'; tx.hot.turns += 1; tx.hot.lastBuild = BUILD_ID;
      tx.log('turns').append({ event: 'done', tag: r.tag, build: BUILD_ID, turns: tx.hot.turns });
      logEvent({ kind: 'turn_done', track: 't1', entityId: tx.entityId, tag: r.tag, turns: tx.hot.turns });
    },
    onApproved(tx: any, decision: { approved: boolean }) {
      tx.hot.pendingApprovalId = null; tx.hot.phase = 'idle'; tx.hot.turns += 1; tx.hot.lastBuild = BUILD_ID;
      const key = `${tx.entityId}:approved:${tx.hot.turns}`;
      if (!tx.hot.committedSteps.includes(key)) tx.hot.committedSteps.push(key);
      tx.log('turns').append({ event: 'approved', approved: decision.approved, build: BUILD_ID });
      logEvent({ kind: 'approval_done', track: 't1', entityId: tx.entityId, turns: tx.hot.turns });
    },
    onErr(tx: any, err: unknown) { tx.hot.phase = 'error'; logEvent({ kind: 'error', track: 't1', entityId: tx.entityId, err: String(err) }); },
  },
  updates: {
    status(tx: any) {
      return {
        phase: tx.hot.phase, turns: tx.hot.turns, pendingApprovalId: tx.hot.pendingApprovalId,
        committedSteps: tx.hot.committedSteps, lastBuild: tx.hot.lastBuild, schemaVersion: SCHEMA_VER,
        migratedFromV1: tx.hot.migratedFromV1 ?? false, v2Tag: tx.hot.v2Tag ?? null,
      };
    },
  },
});

const t1Effects = defineEffects<any>(t1Agent, {
  async workStep(input: { tag: string; step: number; slow: boolean }, ctx: any) {
    const stepKey = `${ctx.entityId}:${input.tag}:s${input.step}`;
    logEvent({ kind: 'effect_start', track: 't1', entityId: ctx.entityId, stepKey, idempotencyKey: ctx.idempotencyKey, attempt: ctx.attempt });
    if (input.slow && WORKER_ID === 'worker-a-v1') { logEvent({ kind: 'midturn_armed', track: 't1', entityId: ctx.entityId, tag: input.tag }); await sleep(SLOW_MS, ctx.signal); }
    logEvent({ kind: 'effect_end', track: 't1', entityId: ctx.entityId, stepKey, idempotencyKey: ctx.idempotencyKey });
    return { tag: input.tag, stepKey };
  },
});

const t2Actor = defineActor<any>({
  type: 'chaos_t2', schemaVersion: SCHEMA_VER, initial: t1Initial, migrations: t1Migrations,
  handlers: {
    async startTurn(ctx: any, p: { tag: string; mode: 'fast' | 'midturn' | 'approval' }) {
      ctx.hot.lastBuild = BUILD_ID;
      ctx.log('turns').append({ event: 'start', tag: p.tag, build: BUILD_ID });
      if (p.mode === 'approval') {
        const pid = ctx.makePromiseId(`appr_${p.tag}`);
        ctx.hot.phase = 'awaiting_approval';
        ctx.hot.pendingApprovalId = pid;
        const res = await ctx.waitPromise(`appr_${p.tag}`, {
          promiseId: pid,
          timeoutMs: 60_000,
          onCreated: (id: string) => {
            logEvent({ kind: 'approval_created', track: 't2', entityId: ctx.entityId, promiseId: id, tag: p.tag });
          },
        });
        ctx.hot.pendingApprovalId = null; ctx.hot.phase = 'idle'; ctx.hot.turns += 1; ctx.hot.lastBuild = BUILD_ID;
        const key = `${ctx.entityId}:approved:${ctx.hot.turns}`;
        if (!ctx.hot.committedSteps.includes(key)) ctx.hot.committedSteps.push(key);
        ctx.log('turns').append({ event: 'approved', approved: Boolean(res.value?.approved), build: BUILD_ID });
        logEvent({ kind: 'approval_done', track: 't2', entityId: ctx.entityId, turns: ctx.hot.turns });
        return null;
      }

      ctx.hot.phase = 'step1';
      const s1Key = await ctx.step(`s1_${p.tag}`, async (sc: any) => {
        const k = `${ctx.entityId}:${p.tag}:s1`;
        logEvent({ kind: 'step_exec', track: 't2', entityId: ctx.entityId, stepKey: k, idempotencyKey: sc.idempotencyKey });
        return k;
      });
      if (!ctx.hot.committedSteps.includes(s1Key)) ctx.hot.committedSteps.push(s1Key);

      ctx.hot.phase = 'step2';
      const s2Key = await ctx.step(`s2_${p.tag}`, async (sc: any) => {
        const k = `${ctx.entityId}:${p.tag}:s2`;
        logEvent({ kind: 'step_exec', track: 't2', entityId: ctx.entityId, stepKey: k, idempotencyKey: sc.idempotencyKey });
        if (ctx.entityId.startsWith('midturn_') && BUILD_ID === 'v1' && WORKER_ID === 'worker-a-v1') {
          logEvent({ kind: 'midturn_armed', track: 't2', entityId: ctx.entityId, tag: p.tag });
          await sleep(SLOW_MS, sc.signal);
        }
        return k;
      });
      if (!ctx.hot.committedSteps.includes(s2Key)) ctx.hot.committedSteps.push(s2Key);

      ctx.hot.phase = 'idle'; ctx.hot.turns += 1; ctx.hot.lastBuild = BUILD_ID;
      ctx.log('turns').append({ event: 'done', tag: p.tag, build: BUILD_ID, turns: ctx.hot.turns });
      logEvent({ kind: 'turn_done', track: 't2', entityId: ctx.entityId, tag: p.tag, turns: ctx.hot.turns });
      return null;
    },
    status: {
      mode: 'shared',
      run(ctx: any) {
        return {
          phase: ctx.hot.phase, turns: ctx.hot.turns, pendingApprovalId: ctx.hot.pendingApprovalId,
          committedSteps: ctx.hot.committedSteps, lastBuild: ctx.hot.lastBuild, schemaVersion: SCHEMA_VER,
          migratedFromV1: ctx.hot.migratedFromV1 ?? false, v2Tag: ctx.hot.v2Tag ?? null,
        };
      },
    },
  },
});

async function main() {
  const w1 = new ReducerV2Worker(client, {
    workerId: `${WORKER_ID}-t1`, buildId: BUILD_ID,
    onError: (err, ctx) => logEvent({ kind: 'worker_error', track: 't1', ctx, name: err.name, message: err.message }),
  });
  w1.register(t1Agent, t1Effects);
  const w2 = new ActorWorker(client, {
    workerId: `${WORKER_ID}-t2`, buildId: BUILD_ID,
    onError: (err, ctx) => logEvent({ kind: 'worker_error', track: 't2', ctx, name: err.name, message: err.message }),
  });
  w2.register(t2Actor);
  await w1.start();
  await w2.start();
  logEvent({ kind: 'worker_ready', pid: process.pid });

  process.on('SIGTERM', async () => { await Promise.allSettled([w1.stop(), w2.stop()]); process.exit(0); });
  process.on('SIGUSR1', () => { w1.releaseAll(); w2.releaseAll(); logEvent({ kind: 'released_all' }); });
}
main().catch((err) => { logEvent({ kind: 'fatal', name: err?.name, message: err?.message ?? String(err) }); process.exit(1); });
