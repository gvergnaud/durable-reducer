import assert from 'node:assert/strict';
import { execFileSync, spawn, type ChildProcess } from 'node:child_process';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import {
  RemoteKernelClient,
  type KernelClient,
  type RegisterFrame,
  type ServerToWorkerFrame,
  type WorkerConnection,
  type WorkerToServerFrame,
} from '../packages/kernel-client/src/index.js';
import { ReducerV2Worker, defineAgent, defineEffects } from '../packages/durable-reducer-v2/src/index.js';
import { ActorWorker, defineActor } from '../packages/durable-reducer-actor/src/index.js';
import { MockAgentDriver, type AgentStatus } from '../examples/vibe-agent/shared.js';
import { createTrack1VibeAgent } from '../examples/vibe-agent/track1-agent.js';
import { createTrack2VibeAgent } from '../examples/vibe-agent/track2-agent.js';

const PROJECT_ROOT = path.resolve(import.meta.dirname, '../..');
const PG_CONN = process.env.DURABLE_PG_URL ?? 'host=127.0.0.1 dbname=durable_bench';
const SERVER_BIN = process.env.DURABLE_SERVER_BIN ?? path.join(PROJECT_ROOT, 'target/release/durable-server');
const PORT = 7241;
const BASE_URL = `http://127.0.0.1:${PORT}`;
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

function psql(sql: string): string {
  return execFileSync('psql', [PG_CONN, '-t', '-A', '-c', sql], { encoding: 'utf8' }).trim();
}

function dropPrefix(prefix: string): void {
  psql(`DO $$ DECLARE r RECORD; BEGIN FOR r IN SELECT tablename FROM pg_tables WHERE schemaname='public' AND tablename LIKE '${prefix}%' LOOP EXECUTE 'DROP TABLE IF EXISTS ' || quote_ident(r.tablename) || ' CASCADE'; END LOOP; END $$;`);
}

function pct(sorted: number[], p: number): number {
  if (sorted.length === 0) return 0;
  const idx = Math.min(sorted.length - 1, Math.floor((p / 100) * sorted.length));
  return Number(sorted[idx]!.toFixed(3));
}

function summarize(values: number[]) {
  const s = [...values].sort((a, b) => a - b);
  const mean = values.reduce((a, b) => a + b, 0) / Math.max(1, values.length);
  return {
    samples: values.length,
    min_ms: Number((s[0] ?? 0).toFixed(3)),
    p50_ms: pct(s, 50),
    p95_ms: pct(s, 95),
    p99_ms: pct(s, 99),
    max_ms: Number((s[s.length - 1] ?? 0).toFixed(3)),
    mean_ms: Number(mean.toFixed(3)),
  };
}

function parseMetric(text: string, name: string): number {
  const m = text.match(new RegExp(`^${name}\\s+([0-9.eE+-]+)$`, 'm'));
  return m ? Number(m[1]) : 0;
}

async function startServer(prefix: string, evictIdleMs: number, checkpointEvery = 500): Promise<ChildProcess> {
  dropPrefix(prefix);
  const logPath = path.join(os.tmpdir(), `durable_bench_${prefix}.log`);
  const out = fs.openSync(logPath, 'w');
  const child = spawn(
    SERVER_BIN,
    [
      '--postgres', PG_CONN,
      '--node-id', 'bench1',
      '--host', '127.0.0.1',
      '--port', String(PORT),
      '--pg-prefix', prefix,
      '--evict-idle-ms', String(evictIdleMs),
      '--lease-ms', '3000',
      '--checkpoint-every', String(checkpointEvery),
    ],
    { stdio: ['ignore', out, out] },
  );

  const deadline = Date.now() + 15_000;
  while (Date.now() < deadline) {
    try {
      const res = await fetch(`${BASE_URL}/metrics`);
      if (res.ok) {
        await sleep(300);
        return child;
      }
    } catch {}
    await sleep(100);
  }
  child.kill('SIGKILL');
  throw new Error(`durable-server (${prefix}) failed to start`);
}

async function stopServer(child: ChildProcess): Promise<void> {
  if (child.exitCode !== null) return;
  await new Promise<void>((resolve) => {
    child.once('exit', () => resolve());
    child.kill('SIGTERM');
    setTimeout(() => { try { child.kill('SIGKILL'); } catch {} resolve(); }, 3000);
  });
}

function queryPgBytes(prefix: string) {
  const q = (sql: string) => Number(psql(sql) || '0');
  const entitiesBytes = q(`SELECT COALESCE(SUM(COALESCE(octet_length(hot_cbor),0) + COALESCE(octet_length(body),0)), 0) FROM ${prefix}_entities`);
  const entitiesHotBytes = q(`SELECT COALESCE(SUM(octet_length(hot_cbor)), 0) FROM ${prefix}_entities`);
  const entityLogsBytes = q(`SELECT COALESCE(SUM(octet_length(payload_cbor)), 0) FROM ${prefix}_entity_logs`);
  const walBytes = q(`SELECT COALESCE(SUM(octet_length(record)), 0) FROM ${prefix}_log`);
  const checkpointBytes = q(`SELECT COALESCE(SUM(octet_length(image)), 0) FROM ${prefix}_checkpoint`);
  const blobsBytes = q(`SELECT COALESCE(SUM(octet_length(bytes)), 0) FROM ${prefix}_blobs`);
  const blobsCount = q(`SELECT COUNT(*) FROM ${prefix}_blobs`);
  const entityLogsRows = q(`SELECT COUNT(*) FROM ${prefix}_entity_logs`);
  const nonBlobRelBytes = q(`
    SELECT COALESCE(pg_total_relation_size('${prefix}_entities'),0)
         + COALESCE(pg_total_relation_size('${prefix}_entity_logs'),0)
         + COALESCE(pg_total_relation_size('${prefix}_log'),0)
         + COALESCE(pg_total_relation_size('${prefix}_checkpoint'),0)
  `);
  const blobRelBytes = q(`SELECT COALESCE(pg_total_relation_size('${prefix}_blobs'),0)`);
  return {
    entities_bytes: entitiesBytes,
    entities_hot_cbor_bytes: entitiesHotBytes,
    entity_logs_bytes: entityLogsBytes,
    entity_logs_rows: entityLogsRows,
    wal_log_bytes: walBytes,
    checkpoint_bytes: checkpointBytes,
    non_blob_payload_bytes: entitiesBytes + entityLogsBytes + walBytes + checkpointBytes,
    non_blob_pg_relation_bytes: nonBlobRelBytes,
    blobs_payload_bytes: blobsBytes,
    blobs_count: blobsCount,
    blobs_pg_relation_bytes: blobRelBytes,
  };
}

class ObservedKernelClient implements KernelClient {
  commits = 0;
  wireBytesOut = 0;
  wireBytesIn = 0;
  private commitListeners = new Set<(frame: CommitFrameLike, ackVersion: number) => void>();

  constructor(readonly inner: RemoteKernelClient) {}

  onCommitAck(fn: (frame: CommitFrameLike, ackVersion: number) => void): () => void {
    this.commitListeners.add(fn);
    return () => { this.commitListeners.delete(fn); };
  }

  putBlob(b: Uint8Array | string) { return this.inner.putBlob(b); }
  getBlob(s: string) { return this.inner.getBlob(s); }
  getBlobText(s: string) { return this.inner.getBlobText(s); }
  readLog<T = unknown>(t: string, id: string, log: string, opts?: { fromSeq?: number; limit?: number }) {
    return this.inner.readLog<T>(t, id, log, opts);
  }
  sendAction(t: string, id: string, k: string, p: unknown) { return this.inner.sendAction(t, id, k, p); }
  sendUpdate<T = unknown>(t: string, id: string, k: string, p: unknown) { return this.inner.sendUpdate<T>(t, id, k, p); }
  resolvePromise(pid: string, p: unknown) { return this.inner.resolvePromise(pid, p); }
  getHotState(t: string, id: string) { return this.inner.getHotState(t, id); }
  subscribeStream(t: string, id: string, cb: (c: any) => void) { return this.inner.subscribeStream(t, id, cb); }

  async connectWorker(reg: Omit<RegisterFrame, 'type'>): Promise<WorkerConnection> {
    const conn = await this.inner.connectWorker(reg);
    const pendingByReq = new Map<string, CommitFrameLike>();
    return {
      send: (frame: WorkerToServerFrame) => {
        this.wireBytesOut += Buffer.byteLength(JSON.stringify(frame), 'utf8');
        if (frame.type === 'Commit') {
          pendingByReq.set(frame.request_id, frame as unknown as CommitFrameLike);
        }
        conn.send(frame);
      },
      onFrame: (handler: (f: ServerToWorkerFrame) => void) =>
        conn.onFrame((frame) => {
          this.wireBytesIn += Buffer.byteLength(JSON.stringify(frame), 'utf8');
          handler(frame);
          if (frame.type === 'CommitAck') {
            this.commits += 1;
            const req = pendingByReq.get(frame.request_id);
            pendingByReq.delete(frame.request_id);
            if (req) {
              for (const l of this.commitListeners) l(req, frame.version);
            }
          }
        }),
      close: () => conn.close(),
    };
  }
}

interface CommitFrameLike {
  entity_key: string;
  hot_ops: Array<{ op: string; path: string[]; value?: unknown }>;
  log_ops: Array<{ op: string; log: string; entries?: unknown[] }>;
}

async function waitEvicted(client: RemoteKernelClient, minEvicted: number, nudge?: () => void): Promise<number> {
  const deadline = Date.now() + 20_000;
  while (Date.now() < deadline) {
    const m = await client.getMetricsText();
    const held = parseMetric(m, 'durable_entities');
    const evicted = parseMetric(m, 'durable_entities_evicted');
    if (held === 0 && evicted >= minEvicted) return evicted;
    nudge?.();
    await sleep(100);
  }
  const m = await client.getMetricsText();
  throw new Error(`Eviction timeout: held=${parseMetric(m, 'durable_entities')}, evicted=${parseMetric(m, 'durable_entities_evicted')}, wanted>=${minEvicted}`);
}

async function runColdWakeBench(track: 'track1' | 'track2') {
  const prefix = `bench_cw_${track}`;
  const server = await startServer(prefix, 600, 100);
  const client = new RemoteKernelClient({ baseUrl: BASE_URL });
  const entityType = `cw_${track}`;

  let worker: { releaseAll(): void; stop(): Promise<void> };
  if (track === 'track1') {
    const agent = defineAgent<{
      schemaVersion: 1;
      hot: { pings: number; seededBytes: number; seededBlobs: number };
      logs: { messages: { role: string; text: string; blob?: { sha256: string; size: number } } };
      actions: { seed: { entries: Array<{ role: string; text: string; blob?: { sha256: string; size: number } }>; totalBytes: number } };
      updates: { ping: { input: Record<string, never>; output: { pings: number; seededBytes: number } } };
      effects: Record<string, never>;
    }>({
      type: entityType,
      schemaVersion: 1,
      initial: () => ({ pings: 0, seededBytes: 0, seededBlobs: 0 }),
      actions: {
        seed(tx, p) {
          tx.log('messages').appendMany(p.entries);
          tx.hot.seededBytes += p.totalBytes;
          tx.hot.seededBlobs += p.entries.length;
        },
      },
      updates: {
        ping(tx) {
          tx.hot.pings += 1;
          return { pings: tx.hot.pings, seededBytes: tx.hot.seededBytes };
        },
      },
    });
    const w = new ReducerV2Worker(client, { workerId: `w_${prefix}`, buildId: 'v1' });
    w.register(agent, defineEffects<any>(agent, {}));
    await w.start();
    worker = w;
  } else {
    const actor = defineActor<{
      schemaVersion: 1;
      hot: { pings: number; seededBytes: number; seededBlobs: number };
      logs: { messages: { role: string; text: string; blob?: { sha256: string; size: number } } };
      handlers: {
        seed: { input: { entries: Array<{ role: string; text: string; blob?: { sha256: string; size: number } }>; totalBytes: number }; output: null };
        ping: { mode: 'shared'; input: Record<string, never>; output: { pings: number; seededBytes: number } };
      };
    }>({
      type: entityType,
      schemaVersion: 1,
      initial: () => ({ pings: 0, seededBytes: 0, seededBlobs: 0 }),
      handlers: {
        async seed(ctx, p) {
          ctx.log('messages').appendMany(p.entries);
          ctx.hot.seededBytes += p.totalBytes;
          ctx.hot.seededBlobs += p.entries.length;
          return null;
        },
        ping: {
          mode: 'shared',
          run(ctx) {
            ctx.hot.pings += 1;
            return { pings: ctx.hot.pings, seededBytes: ctx.hot.seededBytes };
          },
        },
      },
    });
    const w = new ActorWorker(client, { workerId: `w_${prefix}`, buildId: 'v1' });
    w.register(actor);
    await w.start();
    worker = w;
  }

  const tiers = [
    { label: '10KB', targetBytes: 10 * 1024, blobSize: 5 * 1024, blobCount: 2, entities: 10, rounds: 3 },
    { label: '1MB', targetBytes: 1024 * 1024, blobSize: 32 * 1024, blobCount: 32, entities: 10, rounds: 3 },
    { label: '20MB', targetBytes: 20 * 1024 * 1024, blobSize: 200 * 1024, blobCount: 100, entities: 5, rounds: 5 },
  ];

  const results: Record<string, unknown> = {};
  let totalEntitiesCreated = 0;

  try {
    for (const tier of tiers) {
      const ids: string[] = [];
      for (let e = 0; e < tier.entities; e++) {
        const id = `${tier.label}_e${e}`;
        ids.push(id);
        const entries: Array<{ role: string; text: string; blob: { sha256: string; size: number } }> = [];
        // Upload real unique blobs into Postgres for this entity!
        const chunk = Buffer.alloc(tier.blobSize, 65 + (e % 26));
        for (let b = 0; b < tier.blobCount; b++) {
          chunk.writeUInt32BE(e * 10_000 + b, 0);
          const ref = await client.putBlob(chunk);
          entries.push({ role: 'tool', text: `Tool output #${b} (${tier.label})`, blob: ref });
        }
        // Seed log entries in batches of 50
        for (let off = 0; off < entries.length; off += 50) {
          const slice = entries.slice(off, off + 50);
          await client.sendAction(entityType, id, 'seed', {
            entries: slice,
            totalBytes: slice.length * tier.blobSize,
          });
        }
        // Confirm seed persisted via a warmup ping before passivation
        const warm = await client.sendUpdate<{ pings: number; seededBytes: number }>(entityType, id, 'ping', {});
        assert.equal(warm.seededBytes, tier.blobCount * tier.blobSize);
        totalEntitiesCreated += 1;
      }

      const latencies: number[] = [];
      for (let r = 0; r < tier.rounds; r++) {
        await sleep(60);
        worker.releaseAll();
        await waitEvicted(client, totalEntitiesCreated, () => worker.releaseAll());
        for (const id of ids) {
          const t0 = performance.now();
          const res = await client.sendUpdate<{ pings: number; seededBytes: number }>(entityType, id, 'ping', {});
          const dt = performance.now() - t0;
          assert.equal(res.seededBytes, tier.blobCount * tier.blobSize);
          latencies.push(dt);
        }
      }

      const hotRowAvgBytes = Number(
        psql(`SELECT COALESCE(ROUND(AVG(octet_length(hot_cbor))), 0) FROM ${prefix}_entities WHERE entity_id LIKE '${tier.label}_%'`) || '0',
      );
      const logBytesPerEntity = Math.round(
        Number(psql(`SELECT COALESCE(SUM(octet_length(payload_cbor)), 0) FROM ${prefix}_entity_logs WHERE entity_id LIKE '${tier.label}_%'`) || '0') / tier.entities,
      );
      const stats = summarize(latencies);
      results[tier.label] = {
        accumulated_blobs_plus_logs_bytes_per_entity: tier.blobCount * tier.blobSize + logBytesPerEntity,
        pg_hot_cbor_avg_bytes: hotRowAvgBytes,
        pg_entity_logs_bytes_per_entity: logBytesPerEntity,
        ...stats,
      };
      console.log(`  [e2e_cold_wake_ts][${track}][${tier.label}] p50=${stats.p50_ms}ms p95=${stats.p95_ms}ms p99=${stats.p99_ms}ms (hot_cbor=${hotRowAvgBytes}B)`);
    }
  } finally {
    await worker.stop();
    await stopServer(server);
  }
  return results;
}

async function runTurnsBench(track: 'track1' | 'track2', totalTurns = 300) {
  const prefix = `bench_turns_${track}`;
  const server = await startServer(prefix, 60_000, 500);
  const rawClient = new RemoteKernelClient({ baseUrl: BASE_URL });
  const observed = new ObservedKernelClient(rawClient);
  const entityType = `turns_${track}`;
  const entityId = 'sess-300';

  const driver = new MockAgentDriver({
    benchToolCallsPerTurn: 2,
    benchToolOutputBytes: 20_480,
    streamTokens: 3,
  });

  let worker: { stop(): Promise<void> };
  if (track === 'track1') {
    const { agent, effects } = createTrack1VibeAgent(driver, { compactionEveryTurns: 100, entityType });
    const w = new ReducerV2Worker(observed, { workerId: `w_${prefix}`, buildId: 'v1' });
    w.register(agent, effects);
    await w.start();
    worker = w;
  } else {
    const actor = createTrack2VibeAgent(driver, { compactionEveryTurns: 100, entityType });
    const w = new ActorWorker(observed, { workerId: `w_${prefix}`, buildId: 'v1' });
    w.register(actor);
    await w.start();
    worker = w;
  }

  // Detect exact turn completion the microsecond CommitAck returns for phase='idle' / turnCount increment!
  let completedTurns = 0;
  let waitingTurnTarget = 0;
  let resolveTurn: (() => void) | null = null;

  const unsub = observed.onCommitAck((frame) => {
    // Check if this commit transitions turnCount upward (both Track 1 and Track 2 set or inc turnCount when completing a turn)
    for (const op of frame.hot_ops) {
      const p = op.path;
      if (p.length === 1 && p[0] === 'turnCount') {
        completedTurns += 1;
        if (resolveTurn && completedTurns >= waitingTurnTarget) {
          const r = resolveTurn;
          resolveTurn = null;
          r();
        }
        return;
      }
      if (p.length === 0 && op.value && typeof op.value === 'object' && 'turnCount' in (op.value as Record<string, unknown>)) {
        const tc = Number((op.value as Record<string, unknown>).turnCount);
        if (tc > completedTurns) {
          completedTurns = tc;
          if (resolveTurn && completedTurns >= waitingTurnTarget) {
            const r = resolveTurn;
            resolveTurn = null;
            r();
          }
          return;
        }
      }
    }
  });

  const latencies: number[] = [];
  const wallStart = performance.now();

  try {
    for (let i = 1; i <= totalTurns; i++) {
      waitingTurnTarget = i;
      const doneP = new Promise<void>((r) => { resolveTurn = r; });
      const t0 = performance.now();
      await rawClient.sendAction(entityType, entityId, 'userMessage', { text: `Bench turn ${i}` });
      await doneP;
      latencies.push(performance.now() - t0);
    }

    const wallMs = performance.now() - wallStart;
    // Snapshot commits/wire BEFORE calling final verification status update!
    const commitsTotal = observed.commits;
    const wireBytesTotal = observed.wireBytesOut + observed.wireBytesIn;
    const metricsAfter = await rawClient.getMetricsText();
    const walBytesWrittenTotal = parseMetric(metricsAfter, "durable_log_bytes_written_total");
    const ckptBytesWrittenTotal = parseMetric(metricsAfter, "durable_image_bytes_written_total");
    const pgStats = queryPgBytes(prefix);

    // Final verification status update
    const st = await rawClient.sendUpdate<AgentStatus>(entityType, entityId, 'status', {});
    assert.equal(st.turnCount, totalTurns, `Expected ${totalTurns} completed turns, got ${st.turnCount}`);
    assert.equal(st.compactions, Math.floor(totalTurns / 100), `Expected ${Math.floor(totalTurns / 100)} compactions, got ${st.compactions}`);

    const first100 = summarize(latencies.slice(0, 100));
    const last100 = summarize(latencies.slice(totalTurns - 100));
    const all = summarize(latencies);
    const driftRatio = Number((last100.p50_ms / Math.max(0.001, first100.p50_ms)).toFixed(3));
    const result = {
      turns: totalTurns,
      tool_calls_per_turn: 2,
      tool_output_bytes: 20_480,
      compaction_every_turns: 100,
      compactions_executed: st.compactions,
      wall_time_ms: Number(wallMs.toFixed(1)),
      turns_per_sec: Number((totalTurns / (wallMs / 1000)).toFixed(2)),
      turn_latency: all,
      first_100_p50_ms: first100.p50_ms,
      last_100_p50_ms: last100.p50_ms,
      p50_drift_ratio_last_over_first: driftRatio,
      commits_total: commitsTotal,
      commits_per_turn: Number((commitsTotal / totalTurns).toFixed(3)),
      wire_bytes_total: wireBytesTotal,
      wire_bytes_per_turn: Math.round(wireBytesTotal / totalTurns),
      pg_wal_bytes_written_total: walBytesWrittenTotal,
      pg_wal_bytes_written_per_turn: Math.round(walBytesWrittenTotal / totalTurns),
      pg_checkpoint_bytes_written_total: ckptBytesWrittenTotal,
      pg_non_blob_written_bytes_per_turn: Math.round((walBytesWrittenTotal + pgStats.entity_logs_bytes + pgStats.entities_hot_cbor_bytes) / totalTurns),
      pg_non_blob_retained_payload_bytes: pgStats.entities_hot_cbor_bytes + pgStats.entity_logs_bytes,
      pg_non_blob_pg_relation_bytes: pgStats.non_blob_pg_relation_bytes,
      pg_hot_cbor_final_bytes: pgStats.entities_hot_cbor_bytes,
      pg_entity_logs_retained_bytes: pgStats.entity_logs_bytes,
      pg_entity_logs_retained_rows: pgStats.entity_logs_rows,
      pg_blobs_count: pgStats.blobs_count,
      pg_blobs_payload_bytes: pgStats.blobs_payload_bytes,
      pg_non_blob_relation_bytes: pgStats.non_blob_pg_relation_bytes,
    };

    console.log(
      `  [e2e_turns_ts][${track}] 300 turns: p50=${all.p50_ms}ms p95=${all.p95_ms}ms p99=${all.p99_ms}ms | drift=${driftRatio}x | commits/turn=${result.commits_per_turn} | wal_written=${result.pg_wal_bytes_written_per_turn} B/turn | non_blob_written=${result.pg_non_blob_written_bytes_per_turn} B/turn | hot_cbor=${pgStats.entities_hot_cbor_bytes}B`,
    );
    return result;
  } finally {
    unsub();
    await worker.stop();
    await stopServer(server);
  }
}

async function main() {
  const syncCommit = psql('SHOW synchronous_commit');
  const pgVersion = psql('SELECT version()');
  console.log(`Postgres: ${pgVersion} (synchronous_commit=${syncCommit})`);

  let coldT1: any, coldT2: any;
  if (process.argv.includes("--turns-only") && fs.existsSync("/tmp/e2e_bench_part1.json")) {
    const prev = JSON.parse(fs.readFileSync("/tmp/e2e_bench_part1.json", "utf8"));
    coldT1 = prev.e2e_cold_wake_ts.track1;
    coldT2 = prev.e2e_cold_wake_ts.track2;
    console.log("Reusing e2e_cold_wake_ts from /tmp/e2e_bench_part1.json");
  } else {
    console.log('\n--- Benchmark 1: e2e_cold_wake_ts (10KB / 1MB / 20MB passivated in Postgres 17) ---');
    coldT1 = await runColdWakeBench('track1');
    coldT2 = await runColdWakeBench('track2');
  }

  console.log('\n--- Benchmark 2: e2e_turns_ts (300 live turns, 2 tools/turn, 20KB blobs, compaction/100) ---');
  const turnsT1 = await runTurnsBench('track1', 300);
  const turnsT2 = await runTurnsBench('track2', 300);

  const latencyRatio = Number((turnsT2.turn_latency.p50_ms / turnsT1.turn_latency.p50_ms).toFixed(3));
  const commitsRatio = Number((turnsT2.commits_per_turn / turnsT1.commits_per_turn).toFixed(3));
  const wireRatio = Number((turnsT2.wire_bytes_per_turn / turnsT1.wire_bytes_per_turn).toFixed(3));
  const dbNonBlobRatio = Number((turnsT2.pg_non_blob_written_bytes_per_turn / turnsT1.pg_non_blob_written_bytes_per_turn).toFixed(3));
  const walWrittenRatio = Number((turnsT2.pg_wal_bytes_written_per_turn / turnsT1.pg_wal_bytes_written_per_turn).toFixed(3));
  const pgRelRatio = Number((turnsT2.pg_non_blob_pg_relation_bytes / turnsT1.pg_non_blob_pg_relation_bytes).toFixed(3));

  const out = {
    environment: {
      postgres_version: pgVersion,
      synchronous_commit: syncCommit,
      node_version: process.version,
      server_binary: SERVER_BIN,
      timestamp: new Date().toISOString(),
    },
    e2e_cold_wake_ts: {
      track1: coldT1,
      track2: coldT2,
    },
    e2e_turns_ts: {
      track1: turnsT1,
      track2: turnsT2,
      track2_vs_track1_ratios: {
        turn_latency_p50_ratio: latencyRatio,
        commits_per_turn_ratio: commitsRatio,
        wire_bytes_per_turn_ratio: wireRatio,
        pg_wal_bytes_written_per_turn_ratio: walWrittenRatio,
        pg_non_blob_written_bytes_per_turn_ratio: dbNonBlobRatio,
        pg_non_blob_relation_bytes_ratio: pgRelRatio,
        section_7_3_gate_max_ratio: 1.25,
        gate_passed: latencyRatio <= 1.25 && dbNonBlobRatio <= 1.25,
      },
    },
  };

  const outPath = process.env.BENCH_OUT ?? path.join(os.tmpdir(), 'durable_e2e_bench.json');
  fs.writeFileSync(outPath, JSON.stringify(out, null, 2));
  console.log(`\nSaved ${outPath}`);
  console.log('Ratios (Track 2 / Track 1):', JSON.stringify(out.e2e_turns_ts.track2_vs_track1_ratios));
}

main().catch((err) => { console.error('BENCH FAILED:', err); process.exit(1); });
