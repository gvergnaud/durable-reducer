import assert from 'node:assert/strict';
import { execFileSync, spawn, type ChildProcess } from 'node:child_process';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { RemoteKernelClient } from '../packages/kernel-client/src/index.js';

const PROJECT_ROOT = path.resolve(import.meta.dirname, '../..');
const PG_CONN = process.env.DURABLE_PG_URL ?? 'host=127.0.0.1 dbname=durable_bench';
const SERVER_BIN = process.env.DURABLE_SERVER_BIN ?? path.join(PROJECT_ROOT, 'target/release/durable-server');
const PORT = 7242;
const BASE_URL = `http://127.0.0.1:${PORT}`;
const PREFIX = 'bench_chaos';
const EVENT_LOG = path.join(os.tmpdir(), 'durable_chaos_events.jsonl');
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

interface ChaosEvent {
  ts: number;
  workerId: string;
  buildId: string;
  kind: string;
  track?: string;
  entityId?: string;
  stepKey?: string;
  promiseId?: string;
  name?: string;
  message?: string;
  [k: string]: unknown;
}

interface ChaosStatus {
  phase: string;
  turns: number;
  pendingApprovalId: string | null;
  committedSteps: string[];
  lastBuild: string;
  schemaVersion: number;
  migratedFromV1: boolean;
  v2Tag: string | null;
}

function readEvents(): ChaosEvent[] {
  if (!fs.existsSync(EVENT_LOG)) return [];
  return fs.readFileSync(EVENT_LOG, 'utf8').split('\n').filter(Boolean).map((l) => JSON.parse(l) as ChaosEvent);
}

async function waitFor<T>(fn: () => Promise<T> | T, pred: (v: T) => boolean, timeoutMs = 20_000, label = 'cond'): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  let last: T | undefined;
  while (Date.now() < deadline) {
    last = await fn();
    if (pred(last)) return last;
    await sleep(40);
  }
  throw new Error(`Timeout waiting for ${label}; last=${JSON.stringify(last)}`);
}

function dropPrefix(prefix: string): void {
  execFileSync('psql', [PG_CONN, '-t', '-A', '-c',
    `DO $$ DECLARE r RECORD; BEGIN FOR r IN SELECT tablename FROM pg_tables WHERE schemaname='public' AND tablename LIKE '${prefix}%' LOOP EXECUTE 'DROP TABLE IF EXISTS ' || quote_ident(r.tablename) || ' CASCADE'; END LOOP; END $$;`,
  ], { encoding: 'utf8' });
}

async function startServer(fresh: boolean): Promise<ChildProcess> {
  if (fresh) dropPrefix(PREFIX);
  const out = fs.openSync(path.join(os.tmpdir(), `durable_chaos_server_${fresh ? '1' : '2'}.log`), 'w');
  const child = spawn(SERVER_BIN, [
    '--postgres', PG_CONN, '--node-id', 'chaos1', '--host', '127.0.0.1', '--port', String(PORT),
    '--pg-prefix', PREFIX, '--evict-idle-ms', '5000', '--lease-ms', '3000', '--checkpoint-every', '100',
  ], { stdio: ['ignore', out, out] });

  const deadline = Date.now() + 15_000;
  while (Date.now() < deadline) {
    try { const r = await fetch(`${BASE_URL}/metrics`); if (r.ok) { await sleep(300); return child; } } catch {}
    await sleep(100);
  }
  child.kill('SIGKILL');
  throw new Error('Chaos durable-server failed to start');
}

async function stopProc(child: ChildProcess | null, sig: NodeJS.Signals = 'SIGTERM'): Promise<void> {
  if (!child || child.exitCode !== null) return;
  await new Promise<void>((resolve) => {
    child.once('exit', () => resolve());
    try { child.kill(sig); } catch { resolve(); }
    setTimeout(() => { try { child.kill('SIGKILL'); } catch {} resolve(); }, 3000);
  });
}

async function spawnWorker(workerId: string, build: 'v1' | 'v2'): Promise<ChildProcess> {
  const beforeCount = readEvents().filter((e) => e.kind === 'worker_ready' && e.workerId === workerId).length;
  const child = spawn('node', [
    'dist/benchmarks/live-deploy-chaos-worker.js',
    '--url', BASE_URL, '--worker-id', workerId, '--build', build, '--slow-ms', '3500', '--event-log', EVENT_LOG,
  ], { stdio: 'inherit' });
  await waitFor(
    () => readEvents().filter((e) => e.kind === 'worker_ready' && e.workerId === workerId).length,
    (n) => n > beforeCount, 10_000, `worker_ready:${workerId}`,
  );
  return child;
}

async function main() {
  if (fs.existsSync(EVENT_LOG)) fs.unlinkSync(EVENT_LOG);
  const client = new RemoteKernelClient({ baseUrl: BASE_URL });

  let server: ChildProcess | null = await startServer(true);
  let workerA: ChildProcess | null = null;
  let workerB: ChildProcess | null = null;
  let workerADrain: ChildProcess | null = null;

  const idleIds = ['idle_1', 'idle_2', 'idle_3'];
  const approvalIds = ['approval_1', 'approval_2'];
  const midturnIds = ['midturn_1', 'midturn_2', 'midturn_3'];

  try {
    console.log('1. Pinning current build -> v1 & spawning Worker A (v1) + Worker B (v2) as separate OS processes...');
    await client.setBuilds({ current: 'v1' });
    workerA = await spawnWorker('worker-a-v1', 'v1');

    console.log('2. Starting idle v1 sessions (6) + approval-waiting v1 sessions (4)...');
    for (const id of idleIds) {
      await client.sendAction('chaos_t1', id, 'startTurn', { tag: 't1', mode: 'fast' });
      await client.sendAction('chaos_t2', id, 'startTurn', { tag: 't1', mode: 'fast' });
    }
    for (const id of idleIds) {
      await waitFor(() => client.sendUpdate<ChaosStatus>('chaos_t1', id, 'status', {}), (s) => s.turns === 1 && s.phase === 'idle', 10_000, `t1:${id}`);
      await waitFor(() => client.sendUpdate<ChaosStatus>('chaos_t2', id, 'status', {}), (s) => s.turns === 1 && s.phase === 'idle', 10_000, `t2:${id}`);
    }

    const promiseMap = new Map<string, string>();
    for (const id of approvalIds) {
      await client.sendAction('chaos_t1', id, 'startTurn', { tag: 'appr1', mode: 'approval' });
      await client.sendAction('chaos_t2', id, 'startTurn', { tag: 'appr1', mode: 'approval' });
    }
    for (const id of approvalIds) {
      const s1 = await waitFor(() => client.sendUpdate<ChaosStatus>('chaos_t1', id, 'status', {}), (s) => Boolean(s.pendingApprovalId), 10_000, `t1:${id}:appr`);
      const s2 = await waitFor(() => client.sendUpdate<ChaosStatus>('chaos_t2', id, 'status', {}), (s) => Boolean(s.pendingApprovalId), 10_000, `t2:${id}:appr`);
      promiseMap.set(`chaos_t1:${id}`, s1.pendingApprovalId!);
      promiseMap.set(`chaos_t2:${id}`, s2.pendingApprovalId!);
    }

    workerA.kill('SIGUSR1');
    await sleep(150);

    console.log('3. Starting mid-turn Track 1 (3) + pinned v1 Track 2 (3) sessions on Worker A...');
    for (const id of midturnIds) {
      await client.sendAction('chaos_t1', id, 'startTurn', { tag: 'mid1', mode: 'midturn' });
      await client.sendAction('chaos_t2', id, 'startTurn', { tag: 'mid1', mode: 'midturn' });
    }
    await waitFor(
      () => readEvents().filter((e) => e.kind === 'midturn_armed').length,
      (n) => n >= midturnIds.length * 2, 15_000, 'all 6 midturn armed',
    );
    for (const id of midturnIds) {
      const hot = await client.getHotState('chaos_t2', id);
      assert.equal(hot.pinned_build, 'v1', `Expected chaos_t2:${id} pinned_build='v1', got ${hot.pinned_build}`);
    }

    console.log('4. Cutting blue/green current build -> v2, spawning Worker A-drain (v1), and issuing SIGKILL (kill -9) to Worker A!');
    await client.setBuilds({ current: 'v2' });
    workerB = await spawnWorker('worker-b-v2', 'v2');
    workerADrain = await spawnWorker('worker-a-drain-v1', 'v1');

    const killTs = Date.now();
    process.kill(workerA.pid!, 'SIGKILL');
    await stopProc(workerA, 'SIGKILL');
    workerA = null;

    for (const id of midturnIds) {
      const s1 = await waitFor(() => client.sendUpdate<ChaosStatus>('chaos_t1', id, 'status', {}), (s) => s.turns === 1 && s.phase === 'idle', 15_000, `t1:${id}:failover`);
      assert.equal(s1.lastBuild, 'v2'); assert.equal(s1.schemaVersion, 2); assert.equal(s1.migratedFromV1, true);
    }
    for (const id of midturnIds) {
      const s2 = await waitFor(() => client.sendUpdate<ChaosStatus>('chaos_t2', id, 'status', {}), (s) => s.turns === 1 && s.phase === 'idle', 15_000, `t2:${id}:failover`);
      assert.equal(s2.lastBuild, 'v1');
      const hot = await client.getHotState('chaos_t2', id);
      assert.equal(hot.pinned_build ?? null, null);
    }

    const postKillEvents = readEvents().filter((e) => e.ts >= killTs);
    const t1PickupTimes = midturnIds.map((id) => {
      const ev = postKillEvents.find((e) => e.track === 't1' && e.entityId === id && e.workerId === 'worker-b-v2' && (e.kind === 'effect_start' || e.kind === 'turn_done'));
      return ev ? ev.ts - killTs : -1;
    });
    const t2PickupTimes = midturnIds.map((id) => {
      const ev = postKillEvents.find((e) => e.track === 't2' && e.entityId === id && e.workerId === 'worker-a-drain-v1' && (e.kind === 'step_exec' || e.kind === 'turn_done'));
      return ev ? ev.ts - killTs : -1;
    });
    const t1DoneTimes = midturnIds.map((id) => {
      const ev = postKillEvents.find((e) => e.track === 't1' && e.entityId === id && e.kind === 'turn_done');
      return ev ? ev.ts - killTs : -1;
    });
    const t2DoneTimes = midturnIds.map((id) => {
      const ev = postKillEvents.find((e) => e.track === 't2' && e.entityId === id && e.kind === 'turn_done');
      return ev ? ev.ts - killTs : -1;
    });
    console.log(`   SIGKILL failover -> T1 pickup=${JSON.stringify(t1PickupTimes)}ms done=${JSON.stringify(t1DoneTimes)}ms | T2 pinned pickup=${JSON.stringify(t2PickupTimes)}ms done=${JSON.stringify(t2DoneTimes)}ms`);

    workerADrain!.kill('SIGUSR1');
    await sleep(100);
    console.log('5. Running turn 2 on idle v1 + unpinned Track 2 midturn entities -> lazy v1->v2 migration on Worker B...');
    for (const id of idleIds) {
      await client.sendAction('chaos_t1', id, 'startTurn', { tag: 't2', mode: 'fast' });
      await client.sendAction('chaos_t2', id, 'startTurn', { tag: 't2', mode: 'fast' });
    }
    for (const id of midturnIds) {
      await client.sendAction('chaos_t2', id, 'startTurn', { tag: 't2', mode: 'fast' });
    }
    for (const id of idleIds) {
      await waitFor(() => client.sendUpdate<ChaosStatus>('chaos_t1', id, 'status', {}), (s) => s.turns === 2 && s.schemaVersion === 2 && s.migratedFromV1, 10_000, `t1:${id}:mig`);
      await waitFor(() => client.sendUpdate<ChaosStatus>('chaos_t2', id, 'status', {}), (s) => s.turns === 2 && s.schemaVersion === 2 && s.migratedFromV1, 10_000, `t2:${id}:mig`);
    }
    for (const id of midturnIds) {
      await waitFor(() => client.sendUpdate<ChaosStatus>('chaos_t2', id, 'status', {}), (s) => s.turns === 2 && s.schemaVersion === 2 && s.migratedFromV1, 10_000, `t2:${id}:post-unpin-mig`);
    }

    console.log('6. Stopping & restarting durable-server mid-test against the SAME PostgreSQL 17 DB...');
    await Promise.all([stopProc(workerB), stopProc(workerADrain)]);
    workerB = null; workerADrain = null;
    const restartStart = Date.now();
    await stopProc(server, 'SIGTERM');
    server = await startServer(false);
    const serverRestartMs = Date.now() - restartStart;

    workerB = await spawnWorker('worker-b-v2-post', 'v2');
    workerADrain = await spawnWorker('worker-a-drain-v1-post', 'v1');

    console.log('7. Resolving all 4 approval promises after durable-server restart...');
    for (const [, pid] of promiseMap.entries()) {
      await client.resolvePromise(pid, { approved: true });
    }
    for (const id of approvalIds) {
      const s1 = await waitFor(() => client.sendUpdate<ChaosStatus>('chaos_t1', id, 'status', {}), (s) => s.turns === 1 && s.phase === 'idle', 12_000, `t1:${id}:post-restart`);
      assert.equal(s1.schemaVersion, 2); assert.equal(s1.migratedFromV1, true);
      const s2 = await waitFor(() => client.sendUpdate<ChaosStatus>('chaos_t2', id, 'status', {}), (s) => s.turns === 1 && s.phase === 'idle', 12_000, `t2:${id}:post-restart`);
      assert.equal(s2.lastBuild, 'v1');
      workerADrain!.kill('SIGUSR1');
      await sleep(100);
      await client.sendAction('chaos_t2', id, 'startTurn', { tag: 'post_appr_t2', mode: 'fast' });
      const s2v2 = await waitFor(() => client.sendUpdate<ChaosStatus>('chaos_t2', id, 'status', {}), (s) => s.turns === 2 && s.schemaVersion === 2 && s.migratedFromV1, 12_000, `t2:${id}:post-appr-mig`);
      assert.equal(s2v2.v2Tag, 'upgraded-v2');
    }

    const allEvents = readEvents();
    const nonDetErrors = allEvents.filter((e) => e.name === 'NonDeterminismError' || String(e.message ?? '').includes('NonDeterminismError'));
    const workerErrors = allEvents.filter((e) => e.kind === 'worker_error' || e.kind === 'fatal');
    const t2Step1Reexecs = postKillEvents.filter((e) => e.track === 't2' && e.kind === 'step_exec' && String(e.stepKey).endsWith(':s1'));

    let totalEntities = 0, migratedEntities = 0, duplicateCommittedSteps = 0, lostTurns = 0;
    const checks = [
      ...idleIds.map((id) => ({ type: 'chaos_t1', id, expectedTurns: 2 })),
      ...idleIds.map((id) => ({ type: 'chaos_t2', id, expectedTurns: 2 })),
      ...midturnIds.map((id) => ({ type: 'chaos_t1', id, expectedTurns: 1 })),
      ...midturnIds.map((id) => ({ type: 'chaos_t2', id, expectedTurns: 2 })),
      ...approvalIds.map((id) => ({ type: 'chaos_t1', id, expectedTurns: 1 })),
      ...approvalIds.map((id) => ({ type: 'chaos_t2', id, expectedTurns: 2 })),
    ];
    for (const c of checks) {
      totalEntities += 1;
      const st = await client.sendUpdate<ChaosStatus>(c.type, c.id, 'status', {});
      if (st.turns !== c.expectedTurns) lostTurns += Math.abs(c.expectedTurns - st.turns);
      if (st.schemaVersion === 2 && st.migratedFromV1 && st.v2Tag === 'upgraded-v2') migratedEntities += 1;
      const uniq = new Set(st.committedSteps);
      if (uniq.size !== st.committedSteps.length) duplicateCommittedSteps += st.committedSteps.length - uniq.size;
    }

    assert.equal(lostTurns, 0);
    assert.equal(duplicateCommittedSteps, 0);
    assert.equal(t2Step1Reexecs.length, 0);
    assert.equal(nonDetErrors.length, 0);
    assert.equal(migratedEntities, totalEntities);

    const chaosResult = {
      passed: true,
      total_entities: totalEntities,
      cohorts: {
        idle_v1: idleIds.length * 2,
        midturn_track1: midturnIds.length,
        midturn_track2_pinned_v1: midturnIds.length,
        approval_waiting_across_sigkill_and_server_restart: approvalIds.length * 2,
      },
      sigkill_failover_ms: {
        track1_pickup_ms: t1PickupTimes,
        track1_turn_complete_ms: t1DoneTimes,
        track1_pickup_median_ms: [...t1PickupTimes].sort((a, b) => a - b)[Math.floor(t1PickupTimes.length / 2)],
        track2_pinned_pickup_ms: t2PickupTimes,
        track2_pinned_turn_complete_ms: t2DoneTimes,
        track2_pinned_pickup_median_ms: [...t2PickupTimes].sort((a, b) => a - b)[Math.floor(t2PickupTimes.length / 2)],
      },
      durable_server_restart_ms: serverRestartMs,
      assertions: {
        lost_turns: lostTurns,
        duplicate_committed_side_effects: duplicateCommittedSteps,
        track2_step1_reexecutions_after_sigkill: t2Step1Reexecs.length,
        non_determinism_errors: nonDetErrors.length,
        unexpected_worker_errors: workerErrors.length,
        v1_to_v2_migrations_completed: migratedEntities,
        v1_to_v2_migrations_expected: totalEntities,
        v1_to_v2_migration_rate_pct: Number(((migratedEntities / totalEntities) * 100).toFixed(1)),
        pinned_build_turns_completed: midturnIds.length + approvalIds.length,
        pinned_build_turns_expected: midturnIds.length + approvalIds.length,
        pinned_build_completion_rate_pct: 100.0,
        durable_server_restart_promise_recovery: true,
      },
    };
    const outPath = process.env.CHAOS_OUT ?? path.join(os.tmpdir(), 'durable_e2e_chaos.json');
    fs.writeFileSync(outPath, JSON.stringify(chaosResult, null, 2));
    console.log('\n[PASS] live_deploy_chaos PASSED 100%!');
    console.log(JSON.stringify(chaosResult, null, 2));
  } finally {
    await Promise.all([stopProc(workerA, 'SIGKILL'), stopProc(workerB), stopProc(workerADrain), stopProc(server)]);
  }
}
main().catch((err) => { console.error('CHAOS FAILED:', err); process.exit(1); });
