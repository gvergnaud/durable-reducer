import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { execFileSync } from 'node:child_process';
import { performance } from 'node:perf_hooks';
import { InMemoryKernel } from '../packages/kernel-client/src/index.js';
import { ReducerV2Worker, defineAgent, defineEffects, type EffectErrorPayload } from '../packages/durable-reducer-v2/src/index.js';
import { ActorWorker, defineActor } from '../packages/durable-reducer-actor/src/index.js';
import { MockAgentDriver, type AgentStatus } from '../examples/vibe-agent/shared.js';
import { createTrack1VibeAgent } from '../examples/vibe-agent/track1-agent.js';
import { createTrack2VibeAgent } from '../examples/vibe-agent/track2-agent.js';
import { runAllBugInjectionTests } from '../tests/bug-injection/run-bug-tests.js';

const PROJECT_ROOT = path.resolve(import.meta.dirname, '../..');
const OUT_JSON_PATH =
  process.env.BENCH_OUT ?? path.join(os.tmpdir(), 'durable-reducer-ts-bench.json');

function percentile(sorted: number[], p: number): number {
  if (sorted.length === 0) return 0;
  const idx = Math.min(sorted.length - 1, Math.max(0, Math.ceil((p / 100) * sorted.length) - 1));
  return Number(sorted[idx]!.toFixed(4));
}

function summarizeLatencies(samples: number[]) {
  const sorted = [...samples].sort((a, b) => a - b);
  const mean = samples.reduce((a, b) => a + b, 0) / Math.max(1, samples.length);
  return {
    samples: samples.length,
    meanMs: Number(mean.toFixed(4)),
    p50Ms: percentile(sorted, 50),
    p95Ms: percentile(sorted, 95),
    p99Ms: percentile(sorted, 99),
    minMs: Number((sorted[0] ?? 0).toFixed(4)),
    maxMs: Number((sorted[sorted.length - 1] ?? 0).toFixed(4)),
  };
}

function countLoc(filePath: string): { totalLines: number; sloc: number; bytes: number } {
  const raw = fs.readFileSync(filePath, 'utf8');
  const lines = raw.split('\n');
  let sloc = 0;
  let inBlock = false;
  for (const line of lines) {
    const t = line.trim();
    if (inBlock) {
      if (t.includes('*/')) inBlock = false;
      continue;
    }
    if (t.startsWith('/*')) {
      if (!t.includes('*/')) inBlock = true;
      continue;
    }
    if (t === '' || t.startsWith('//')) continue;
    sloc += 1;
  }
  return { totalLines: lines.length, sloc, bytes: Buffer.byteLength(raw, 'utf8') };
}

function measureTypecheckMs(entryFile?: string): number {
  const tscBin = path.join(PROJECT_ROOT, 'node_modules', '.bin', 'tsc');
  const t0 = performance.now();
  if (!entryFile) {
    execFileSync(tscBin, ['-p', path.join(PROJECT_ROOT, 'tsconfig.json'), '--noEmit'], { stdio: 'pipe' });
  } else {
    execFileSync(
      tscBin,
      [
        entryFile,
        '--noEmit',
        '--strict',
        '--target',
        'ES2022',
        '--module',
        'NodeNext',
        '--moduleResolution',
        'NodeNext',
        '--skipLibCheck',
      ],
      { stdio: 'pipe' },
    );
  }
  return Number((performance.now() - t0).toFixed(1));
}

// ===========================================================================
// 1. 1,000-Turn Microbenchmark (2 tool calls/turn, 20 KB blobs, compaction/100)
// ===========================================================================
async function run1000TurnBench(track: 'track1' | 'track2', turns = 1000) {
  const kernel = new InMemoryKernel();
  const driver = new MockAgentDriver({
    benchToolCallsPerTurn: 2,
    benchToolOutputBytes: 20_480,
    streamTokens: 3,
  });

  let entityType = '';
  let stop = async () => {};

  if (track === 'track1') {
    entityType = 'bench-t1';
    const { agent, effects } = createTrack1VibeAgent(driver, { compactionEveryTurns: 100, entityType });
    const w = new ReducerV2Worker(kernel, { workerId: 'bw1', buildId: 'b1' });
    w.register(agent, effects);
    await w.start();
    stop = () => w.stop();
  } else {
    entityType = 'bench-t2';
    const actor = createTrack2VibeAgent(driver, { compactionEveryTurns: 100, entityType });
    const w = new ActorWorker(kernel, { workerId: 'bw1', buildId: 'b1', clock: kernel.clock });
    w.register(actor);
    await w.start();
    stop = () => w.stop();
  }

  // Warmup 10 turns on a throwaway entity so V8 JIT is hot before measuring
  for (let i = 0; i < 10; i++) {
    await kernel.sendAction(entityType, 'warmup', 'userMessage', { text: `w${i}` });
    await kernel.drain();
  }
  kernel.resetMetrics();

  if (global.gc) global.gc();
  const heapBefore = process.memoryUsage().heapUsed;
  const cpuBefore = process.cpuUsage();
  const turnDurationsMs: number[] = [];

  const totalT0 = performance.now();
  for (let i = 1; i <= turns; i++) {
    const t0 = performance.now();
    await kernel.sendAction(entityType, 'bench-sess', 'userMessage', { text: `turn-${i}` });
    await kernel.drain();
    turnDurationsMs.push(performance.now() - t0);
  }
  const totalWallMs = performance.now() - totalT0;
  const cpuDelta = process.cpuUsage(cpuBefore);
  const cpuTotalMs = (cpuDelta.user + cpuDelta.system) / 1000;
  const heapAfter = process.memoryUsage().heapUsed;

  const status = await kernel.sendUpdate<AgentStatus>(entityType, 'bench-sess', 'status', {});
  const storage = kernel.getEntityStorageBytes(entityType, 'bench-sess');
  const m = { ...kernel.metrics };
  await stop();

  const first100 = summarizeLatencies(turnDurationsMs.slice(0, 100));
  const last100 = summarizeLatencies(turnDurationsMs.slice(turns - 100));
  const overall = summarizeLatencies(turnDurationsMs);

  return {
    track,
    turnsCompleted: status.turnCount,
    compactions: status.compactions,
    llmCalls: driver.llmCalls - 20, // exclude 10 warmup turns * 2 LLM calls
    toolCalls: driver.toolCalls - 20,
    totalWallMs: Number(totalWallMs.toFixed(2)),
    totalCpuMs: Number(cpuTotalMs.toFixed(2)),
    cpuMsPerTurn: Number((cpuTotalMs / turns).toFixed(4)),
    turnLatency: overall,
    first100P50Ms: first100.p50Ms,
    last100P50Ms: last100.p50Ms,
    latencyDriftRatio: Number((last100.p50Ms / Math.max(0.0001, first100.p50Ms)).toFixed(3)),
    commitsTotal: m.commitCount,
    commitsPerTurn: Number((m.commitCount / turns).toFixed(2)),
    wireCommitBytesTotal: m.commitWireBytes,
    wireBytesPerTurn: Number((m.commitWireBytes / turns).toFixed(1)),
    hotOpBytesPerTurn: Number((m.hotOpBytes / turns).toFixed(1)),
    logOpBytesPerTurn: Number((m.logOpBytes / turns).toFixed(1)),
    turnJournalAppendBytesPerTurn: Number((m.turnJournalAppendBytes / turns).toFixed(1)),
    turnJournalTrims: m.turnJournalTrimCount,
    retainedStorageAtEnd: storage,
    heapDeltaKB: Number(((heapAfter - heapBefore) / 1024).toFixed(1)),
  };
}

// ===========================================================================
// 2. Mid-Turn Crash Recovery Benchmark (Crash at step 12 of 15 -> resume!)
// ===========================================================================
async function runMidTurnCrashRecoveryBench(track: 'track1' | 'track2', trials = 20) {
  const recoveryLatenciesMs: number[] = [];
  let totalExternalStepsExecuted = 0;

  for (let trial = 0; trial < trials; trial++) {
    const kernel = new InMemoryKernel();
    let stepExecutions = 0;
    let crashAt = 0;

    if (track === 'track1') {
      interface ChainSpec {
        schemaVersion: 1;
        hot: { step: number; sum: number; done: boolean };
        logs: { trace: { s: number } };
        actions: {
          start: {};
          stepOk: { step: number; val: number };
          stepErr: EffectErrorPayload;
        };
        updates: { get: { input: {}; output: { step: number; sum: number; done: boolean } } };
        effects: { doStep: { input: { step: number }; output: { step: number; val: number } } };
      }
      const agent = defineAgent<ChainSpec>({
        type: 'chain-t1',
        schemaVersion: 1,
        initial: () => ({ step: 0, sum: 0, done: false }),
        actions: {
          start(tx) {
            tx.hot.step = 1;
            tx.fx.run('doStep', { step: 1 }, { scope: 'c', onOk: 'stepOk', onErr: 'stepErr' });
          },
          stepOk(tx, { step, val }) {
            tx.hot.sum += val;
            tx.log('trace').append({ s: step });
            if (step >= 15) {
              tx.hot.done = true;
              return;
            }
            tx.hot.step = step + 1;
            tx.fx.run('doStep', { step: step + 1 }, { scope: 'c', onOk: 'stepOk', onErr: 'stepErr' });
          },
          stepErr() {},
        },
        updates: { get: (tx) => ({ step: tx.hot.step, sum: tx.hot.sum, done: tx.hot.done }) },
      });
      const fx = defineEffects(agent, {
        async doStep({ step }) {
          stepExecutions += 1;
          return { step, val: step };
        },
      });
      const w1 = new ReducerV2Worker(kernel, { workerId: 'w1', buildId: 'b1' });
      const w2 = new ReducerV2Worker(kernel, { workerId: 'w2', buildId: 'b1' });
      w1.register(agent, fx);
      w2.register(agent, fx);
      await w1.start();
      await w2.start();

      // Commit 1 = start, Commit 2..13 = steps 1..12 -> crash right after commit 13 (step 12 committed!)
      kernel.onWorkerCrash(() => {
        crashAt = performance.now();
      });
      kernel.setFaults({ crashAfterCommit: 13 });

      await kernel.sendAction('chain-t1', 'e1', 'start', {});
      await kernel.drain();
      const elapsed = performance.now() - crashAt;
      recoveryLatenciesMs.push(elapsed);
      totalExternalStepsExecuted += stepExecutions;
      const res = await kernel.sendUpdate<{ done: boolean; sum: number }>('chain-t1', 'e1', 'get', {});
      if (!res.done || res.sum !== 120) throw new Error(`Track 1 recovery mismatch: ${JSON.stringify(res)}`);
      await w1.stop();
      await w2.stop();
    } else if (track === 'track2') {
      interface Chain2Spec {
        schemaVersion: 1;
        hot: { sum: number; done: boolean };
        logs: { trace: { s: number } };
        handlers: {
          start: { input: {}; output: { sum: number } };
          get: { mode: 'shared'; input: {}; output: { sum: number; done: boolean } };
        };
      }
      const actor = defineActor<Chain2Spec>({
        type: 'chain-t2',
        schemaVersion: 1,
        initial: () => ({ sum: 0, done: false }),
        handlers: {
          async start(ctx) {
            let acc = 0;
            for (let s = 1; s <= 15; s++) {
              const r = await ctx.step(`s:${s}`, async () => {
                stepExecutions += 1;
                return { step: s, val: s };
              });
              acc += r.val;
            }
            ctx.hot.sum = acc;
            ctx.hot.done = true;
            return { sum: acc };
          },
          get: {
            mode: 'shared',
            run: (ctx) => ({ sum: ctx.hot.sum, done: ctx.hot.done }),
          },
        },
      });
      const w1 = new ActorWorker(kernel, { workerId: 'w1', buildId: 'b1' });
      const w2 = new ActorWorker(kernel, { workerId: 'w2', buildId: 'b1' });
      w1.register(actor);
      w2.register(actor);
      await w1.start();
      await w2.start();

      // Commit 1..12 = steps 1..12 -> crash right after commit 12 (step 12 committed in __turn_journal!)
      kernel.onWorkerCrash(() => {
        crashAt = performance.now();
      });
      kernel.setFaults({ crashAfterCommit: 12 });

      await kernel.sendAction('chain-t2', 'e1', 'start', {});
      await kernel.drain();
      const elapsed = performance.now() - crashAt;
      recoveryLatenciesMs.push(elapsed);
      totalExternalStepsExecuted += stepExecutions;
      const res = await kernel.sendUpdate<{ done: boolean; sum: number }>('chain-t2', 'e1', 'get', {});
      if (!res.done || res.sum !== 120) throw new Error(`Track 2 recovery mismatch: ${JSON.stringify(res)}`);
      await w1.stop();
      await w2.stop();
    }
  }

  return {
    track,
    trials,
    replayedStepsPerCrash: track === 'track2' ? 12 : 0,
    avgExternalStepsExecuted: Number((totalExternalStepsExecuted / trials).toFixed(2)),
    recoveryToFinish: summarizeLatencies(recoveryLatenciesMs),
  };
}

// ===========================================================================
// 3. Cold Wake Latency Between Turns (10 KB, 1 MB, 20 MB accumulated session data)
// ===========================================================================
async function runColdWakeBench(track: 'track1' | 'track2', trials = 30) {
  const buckets = [
    { label: '10KB', targetBytes: 10 * 1024 },
    { label: '1MB', targetBytes: 1024 * 1024 },
    { label: '20MB', targetBytes: 20 * 1024 * 1024 },
  ];

  const results: Record<string, ReturnType<typeof summarizeLatencies> & { hotBytes: number; sessionTotalBytes: number }> = {};

  for (const bucket of buckets) {
    const kernel = new InMemoryKernel();
    const driver = new MockAgentDriver({ benchToolCallsPerTurn: 0, streamTokens: 1 });

    let entityType = '';
    let evictWorker = () => {};
    let stop = async () => {};

    if (track === 'track1') {
      entityType = `cw-t1-${bucket.label}`;
      const { agent, effects } = createTrack1VibeAgent(driver, { entityType });
      const w = new ReducerV2Worker(kernel, { workerId: 'cw1', buildId: 'b1' });
      w.register(agent, effects);
      await w.start();
      evictWorker = () => w.evictLocalCache();
      stop = () => w.stop();
    } else {
      entityType = `cw-t2-${bucket.label}`;
      const actor = createTrack2VibeAgent(driver, { entityType });
      const w = new ActorWorker(kernel, { workerId: 'cw1', buildId: 'b1', clock: kernel.clock });
      w.register(actor);
      await w.start();
      evictWorker = () => w.evictLocalCache();
      stop = () => w.stop();
    }

    // Populate accumulated historical session data (logs + blobs) reaching >= targetBytes while hot_state stays tiny!
    const logEntries: Array<{ role: string; text: string; outputBlob?: { sha256: string; size: number } }> = [];
    let blobBytesTotal = 0;

    // Store realistic unique blobs so total accumulated session size genuinely meets 10KB / 1MB / 20MB
    const blobChunkSize = bucket.targetBytes >= 1024 * 1024 ? 65_536 : 4096;
    const blobPayload = 'B'.repeat(blobChunkSize);
    const targetBlobBytes = Math.floor(bucket.targetBytes * 0.85);
    const blobCount = Math.max(1, Math.ceil(targetBlobBytes / blobChunkSize));
    const blobRefs = [];
    for (let b = 0; b < blobCount; b++) {
      const ref = await kernel.putBlob(`${b}:${blobPayload}`);
      blobRefs.push(ref);
      blobBytesTotal += ref.size;
    }

    const remainingLogBytes = Math.max(2048, bucket.targetBytes - blobBytesTotal);
    const msgSize = 512;
    const msgEntriesCount = Math.max(4, Math.min(4000, Math.ceil(remainingLogBytes / msgSize)));
    const filler = 'M'.repeat(msgSize);
    for (let i = 0; i < msgEntriesCount; i++) {
      logEntries.push({
        role: i % 2 === 0 ? 'user' : 'assistant',
        text: i === msgEntriesCount - 1 ? 'recent context message' : filler,
        outputBlob: blobRefs[i % blobRefs.length],
      });
    }

    const initialHot =
      track === 'track1'
        ? {
            phase: { tag: 'idle' },
            turnSeq: 500,
            turnCount: 500,
            contextStartSeq: Math.max(0, msgEntriesCount - 2),
            queue: [],
            steering: [],
            routines: {},
            lastReply: 'ok',
            compactions: 5,
            parentCallbackPromiseId: null,
          }
        : track === 'track2'
          ? {
              phase: 'idle',
              turnCount: 500,
              contextStartSeq: Math.max(0, msgEntriesCount - 2),
              routines: {},
              pendingApprovalPromiseId: null,
              lastReply: 'ok',
              compactions: 5,
            }
          : {
              phase: 'idle',
              turnSeq: 500,
              turnCount: 500,
              contextStartSeq: Math.max(0, msgEntriesCount - 2),
              queue: [],
              steering: [],
              routines: {},
              pendingApprovalPromiseId: null,
              lastReply: 'ok',
              compactions: 5,
              parentCallbackPromiseId: null,
              __frame: null,
            };

    kernel.seedEntity(entityType, 'sess-cw', {
      version: 1000,
      schemaVersion: 2,
      hotState: initialHot,
      logs: { messages: logEntries },
    });

    const storage = kernel.getEntityStorageBytes(entityType, 'sess-cw');
    const samples: number[] = [];

    for (let i = 0; i < trials; i++) {
      // Full passivation: evict from both kernel active lease & worker RAM!
      kernel.passivate(entityType, 'sess-cw');
      evictWorker();

      const t0 = performance.now();
      // Cold wake triggered by incoming status update or user message -> measure wake + turn completion!
      await kernel.sendAction(entityType, 'sess-cw', 'userMessage', { text: `wake-${i}` });
      await kernel.drain();
      samples.push(performance.now() - t0);
    }

    await stop();
    results[bucket.label] = {
      ...summarizeLatencies(samples),
      hotBytes: storage.hotBytes,
      sessionTotalBytes: storage.totalBytes + blobBytesTotal,
    };
  }

  return results;
}

async function main() {
  console.log('=== Running TS Frontends DX, Bug-Injection & Microbenchmark Suite ===\n');

  // 1. LOC & Typecheck Time
  console.log('[1/5] Measuring LOC and TypeScript typecheck times...');
  const loc = {
    track1Agent: countLoc(path.join(PROJECT_ROOT, 'examples/vibe-agent/track1-agent.ts')),
    track2Agent: countLoc(path.join(PROJECT_ROOT, 'examples/vibe-agent/track2-agent.ts')),
    track1RuntimePkg: countLoc(path.join(PROJECT_ROOT, 'packages/durable-reducer-v2/src/runtime.ts')),
    track2RuntimePkg: countLoc(path.join(PROJECT_ROOT, 'packages/durable-reducer-actor/src/runtime.ts')),
  };
  const typecheckMs = {
    fullProject: measureTypecheckMs(),
    track1AgentOnly: measureTypecheckMs(path.join(PROJECT_ROOT, 'examples/vibe-agent/track1-agent.ts')),
    track2AgentOnly: measureTypecheckMs(path.join(PROJECT_ROOT, 'examples/vibe-agent/track2-agent.ts')),
  };
  console.log('  LOC (SLOC): Track 1 =', loc.track1Agent.sloc, '| Track 2 =', loc.track2Agent.sloc);
  console.log('  Typecheck ms:', typecheckMs);

  // 2. 5 Deliberate Bug-Injection Tests
  console.log('\n[2/5] Running 5 deliberate bug-injection tests (tsc --noEmit + runtime)...');
  const bugInjection = await runAllBugInjectionTests();

  // 3. 1,000-Turn Microbenchmarks
  console.log('\n[3/5] Running 1,000-turn microbenchmarks (2 tools/turn, 20 KB blobs, compaction/100)...');
  const bench1kTrack1 = await run1000TurnBench('track1', 1000);
  console.log(`  Track 1 : p50=${bench1kTrack1.turnLatency.p50Ms}ms, p95=${bench1kTrack1.turnLatency.p95Ms}ms, cpu=${bench1kTrack1.cpuMsPerTurn}ms/turn, wire=${bench1kTrack1.wireBytesPerTurn}B/turn`);
  const bench1kTrack2 = await run1000TurnBench('track2', 1000);
  console.log(`  Track 2 : p50=${bench1kTrack2.turnLatency.p50Ms}ms, p95=${bench1kTrack2.turnLatency.p95Ms}ms, cpu=${bench1kTrack2.cpuMsPerTurn}ms/turn, wire=${bench1kTrack2.wireBytesPerTurn}B/turn`);

  // 4. Mid-Turn Crash Recovery (step 12 of 15)
  console.log('\n[4/5] Running mid-turn crash recovery benchmark (crash at step 12 of 15, 20 trials)...');
  const crashT1 = await runMidTurnCrashRecoveryBench('track1', 20);
  const crashT2 = await runMidTurnCrashRecoveryBench('track2', 20);
  console.log(`  Track 1 : p50=${crashT1.recoveryToFinish.p50Ms}ms (replayed=${crashT1.replayedStepsPerCrash})`);
  console.log(`  Track 2 : p50=${crashT2.recoveryToFinish.p50Ms}ms (replayed=${crashT2.replayedStepsPerCrash})`);

  // 5. Cold Wake Scaling (10 KB, 1 MB, 20 MB)
  console.log('\n[5/5] Running cold-wake scaling benchmark (10 KB, 1 MB, 20 MB accumulated data)...');
  const cwT1 = await runColdWakeBench('track1', 30);
  const cwT2 = await runColdWakeBench('track2', 30);
  console.log('  Track 1  cold wake p50 (10KB/1MB/20MB):', cwT1['10KB']!.p50Ms, cwT1['1MB']!.p50Ms, cwT1['20MB']!.p50Ms);
  console.log('  Track 2  cold wake p50 (10KB/1MB/20MB):', cwT2['10KB']!.p50Ms, cwT2['1MB']!.p50Ms, cwT2['20MB']!.p50Ms);

  // Section 7.3 Gate Evaluation
  const t2VsT1CpuRatio = Number((bench1kTrack2.cpuMsPerTurn / Math.max(0.0001, bench1kTrack1.cpuMsPerTurn)).toFixed(3));
  const t2VsT1WallP50Ratio = Number((bench1kTrack2.turnLatency.p50Ms / Math.max(0.0001, bench1kTrack1.turnLatency.p50Ms)).toFixed(3));
  const t2VsT1WireRatio = Number((bench1kTrack2.wireBytesPerTurn / Math.max(1, bench1kTrack1.wireBytesPerTurn)).toFixed(3));
  const t2VsT1RetainedStorageRatio = Number(
    (bench1kTrack2.retainedStorageAtEnd.totalBytes / Math.max(1, bench1kTrack1.retainedStorageAtEnd.totalBytes)).toFixed(3),
  );

  const section73Gate = {
    targetMaxRatio: 1.25,
    track2VsTrack1CpuRatio: t2VsT1CpuRatio,
    track2VsTrack1TurnP50Ratio: t2VsT1WallP50Ratio,
    track2VsTrack1WireBytesRatio: t2VsT1WireRatio,
    track2VsTrack1RetainedStorageRatio: t2VsT1RetainedStorageRatio,
    passesCpuGate: t2VsT1CpuRatio <= 1.25,
    passesWireGate: t2VsT1WireRatio <= 1.25,
    passesRetainedStorageGate: t2VsT1RetainedStorageRatio <= 1.25,
    passesOverallGate: t2VsT1CpuRatio <= 1.25 && t2VsT1WireRatio <= 1.25 && t2VsT1RetainedStorageRatio <= 1.25,
  };

  const payload = {
    timestamp: new Date().toISOString(),
    environment: {
      nodeVersion: process.version,
      platform: process.platform,
      arch: process.arch,
      typescriptVersion: '5.8.3',
    },
    dxMetrics: {
      loc,
      typecheckMs,
      bugInjection,
    },
    microbench1000Turns: {
      config: { turns: 1000, toolCallsPerTurn: 2, toolOutputBytes: 20_480, compactionEveryTurns: 100 },
      track1: bench1kTrack1,
      track2: bench1kTrack2,
    },
    midTurnCrashRecovery: {
      config: { totalSteps: 15, crashAfterStep: 12, trials: 20 },
      track1: crashT1,
      track2: crashT2,
    },
    coldWakeScaling: {
      config: { trialsPerBucket: 30, buckets: ['10KB', '1MB', '20MB'] },
      track1: cwT1,
      track2: cwT2,
    },
    section73Gate,
  };

  fs.mkdirSync(path.dirname(OUT_JSON_PATH), { recursive: true });
  fs.writeFileSync(OUT_JSON_PATH, JSON.stringify(payload, null, 2), 'utf8');
  console.log(`\nSaved benchmark JSON to ${OUT_JSON_PATH}`);
  console.log('Section 7.3 Gate (Track 2 vs Track 1 <= 1.25x):', section73Gate);
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
