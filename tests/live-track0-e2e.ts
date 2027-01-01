import assert from 'node:assert/strict';
import { RemoteKernelClient, type StreamChunkFrame } from '../packages/kernel-client/src/index.js';
import { ReducerV2Worker } from '../packages/durable-reducer-v2/src/index.js';
import { ActorWorker } from '../packages/durable-reducer-actor/src/index.js';
import { MockAgentDriver, type AgentStatus, type ChatMessage } from '../examples/vibe-agent/shared.js';
import { createTrack1VibeAgent } from '../examples/vibe-agent/track1-agent.js';
import { createTrack2VibeAgent } from '../examples/vibe-agent/track2-agent.js';

const BASE_URL = process.env.TRACK0_URL ?? 'http://127.0.0.1:7233';
const RUN_TAG = `r${Date.now()}`;
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

async function waitFor<T>(fn: () => Promise<T>, pred: (v: T) => boolean, timeoutMs = 15_000, label = 'condition'): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  let last: T | undefined;
  while (Date.now() < deadline) {
    last = await fn();
    if (pred(last)) return last;
    await sleep(30);
  }
  throw new Error(`Timed out waiting for ${label}; last=${JSON.stringify(last)}`);
}

function parseMetric(text: string, name: string): number {
  const m = text.match(new RegExp(`^${name}\\s+([0-9.eE+-]+)$`, 'm'));
  return m ? Number(m[1]) : 0;
}

interface LiveTrackHarness {
  label: string;
  entityType: string;
  client: RemoteKernelClient;
  driver: MockAgentDriver;
  releaseEntity(entityId: string): void;
  stop(): Promise<void>;
}

async function createLiveHarness(
  track: 'track1' | 'track2',
  suffix: string,
  driverOpts?: ConstructorParameters<typeof MockAgentDriver>[0],
  compactionEveryTurns = 3,
): Promise<LiveTrackHarness> {
  const client = new RemoteKernelClient({ baseUrl: BASE_URL });
  const driver = new MockAgentDriver(driverOpts);
  const entityType = `live_${track}_${RUN_TAG}_${suffix}`;

  if (track === 'track1') {
    const { agent, effects } = createTrack1VibeAgent(driver, { compactionEveryTurns, entityType });
    const worker = new ReducerV2Worker(client, { workerId: `w_${entityType}`, buildId: 'v1' });
    worker.register(agent, effects);
    await worker.start();
    return {
      label: 'Track 1 (Reducer 2.0)', entityType, client, driver,
      releaseEntity: (id) => worker.releaseEntity(entityType, id),
      stop: () => worker.stop(),
    };
  }
  const actor = createTrack2VibeAgent(driver, { compactionEveryTurns, entityType });
  const worker = new ActorWorker(client, { workerId: `w_${entityType}`, buildId: 'v1' });
  worker.register(actor);
  await worker.start();
  return {
    label: 'Track 2 (Turn Micro-Journal)', entityType, client, driver,
    releaseEntity: (id) => worker.releaseEntity(entityType, id),
    stop: () => worker.stop(),
  };
}

async function runSuite(track: 'track1' | 'track2') {
  console.log(`\n=== Live Track 0 + Postgres 17 E2E: ${track} ===`);

  // 1 + 5. Multi-step LLM + parallel tools + 20KB PG blob offload + WS /stream
  {
    const h = await createLiveHarness(track, 's1', { benchToolOutputBytes: 22_000, streamTokens: 5 });
    const id = 'sess-s1';
    const chunks: StreamChunkFrame[] = [];
    const unsub = h.client.subscribeStream(h.entityType, id, (c) => chunks.push(c));
    await sleep(120);
    try {
      const commitsBefore = parseMetric(await h.client.getMetricsText(), 'durable_commits_total');
      await h.client.sendAction(h.entityType, id, 'userMessage', { text: 'PARALLEL_TOOLS run live' });
      const status = await waitFor(
        () => h.client.sendUpdate<AgentStatus>(h.entityType, id, 'status', {}),
        (s) => s.phase === 'idle' && s.turnCount === 1, 15_000, `${track}:s1-complete`,
      );
      assert.equal(status.turnCount, 1);
      assert.ok(chunks.length >= 2, `Expected >=2 WS stream chunks, got ${chunks.length}`);
      const msgs = await h.client.readLog<ChatMessage>(h.entityType, id, 'messages', { fromSeq: 0, limit: 50 });
      const blobMsg = msgs.entries.find((e) => e.payload.outputBlob !== undefined);
      assert.ok(blobMsg?.payload.outputBlob && blobMsg.payload.outputBlob.size >= 20_000);
      const fetched = await h.client.getBlobText(blobMsg.payload.outputBlob.sha256);
      assert.equal(Buffer.byteLength(fetched, 'utf8'), blobMsg.payload.outputBlob.size);
      const commitsDelta = parseMetric(await h.client.getMetricsText(), 'durable_commits_total') - commitsBefore;
      console.log(`  [PASS] 1+5. Parallel tools + ${blobMsg.payload.outputBlob.size}B PG blob + WS stream (${chunks.length} tokens, ${commitsDelta} commits)`);
    } finally {
      unsub();
      await h.stop();
    }
  }

  // 2. Human approval promise + REAL PG eviction/passivation + cold wake
  {
    const h = await createLiveHarness(track, 's2');
    const id = 'sess-s2';
    try {
      await h.client.sendAction(h.entityType, id, 'userMessage', { text: 'APPROVAL_EMAIL send now' });
      const waiting = await waitFor(
        () => h.client.sendUpdate<AgentStatus>(h.entityType, id, 'status', {}),
        (s) => s.phase === 'awaiting_approval' && Boolean(s.pendingApprovalPromiseId), 10_000, `${track}:s2-waiting`,
      );
      const approvalId = waiting.pendingApprovalPromiseId!;
      h.releaseEntity(id);
      await sleep(2800);
      const evicted = parseMetric(await h.client.getMetricsText(), 'durable_entities_evicted');
      assert.ok(evicted >= 1, `Expected durable_entities_evicted >= 1, got ${evicted}`);

      const t0 = performance.now();
      await h.client.resolvePromise(approvalId, { approved: true, reason: 'approved by gabriel' });
      const done = await waitFor(
        () => h.client.sendUpdate<AgentStatus>(h.entityType, id, 'status', {}),
        (s) => s.phase === 'idle' && s.turnCount === 1, 10_000, `${track}:s2-resumed`,
      );
      assert.equal(done.pendingApprovalPromiseId, null);
      console.log(`  [PASS] 2. Approval promise + PG passivation (evicted=${evicted}) + cold wake (${(performance.now() - t0).toFixed(1)} ms)`);
    } finally {
      await h.stop();
    }
  }

  // 3. Mid-turn steering + turn cancellation (cancelScope dropping late tool result at Rust kernel!)
  {
    let releaseSteerTool!: () => void;
    let steerToolStarted!: () => void;
    const steerStartedP = new Promise<void>((r) => { steerToolStarted = r; });
    const steerGateP = new Promise<void>((r) => { releaseSteerTool = r; });
    const hSteer = await createLiveHarness(track, 's3a', {
      onToolStart: async (call) => { if (call.args.tag === 'steer') { steerToolStarted(); await steerGateP; } },
    });
    try {
      await hSteer.client.sendAction(hSteer.entityType, 'sess-steer', 'userMessage', { text: 'STEER_TEST go' });
      await steerStartedP;
      await hSteer.client.sendAction(hSteer.entityType, 'sess-steer', 'steer', { text: 'focus on Rust kernel' });
      await sleep(80);
      releaseSteerTool();
      const steered = await waitFor(
        () => hSteer.client.sendUpdate<AgentStatus>(hSteer.entityType, 'sess-steer', 'status', {}),
        (s) => s.phase === 'idle' && s.turnCount === 1, 10_000, `${track}:s3-steered`,
      );
      assert.ok(steered.lastReply?.includes('focus on Rust kernel'), `Expected steer text, got ${steered.lastReply}`);
    } finally {
      await hSteer.stop();
    }

    let cancelToolsStarted = 0;
    let resolveBothStarted!: () => void;
    const bothStartedP = new Promise<void>((r) => { resolveBothStarted = r; });
    const hCancel = await createLiveHarness(track, 's3b', {
      onToolStart: async (call, signal) => {
        if (call.args.tag?.startsWith('cancel')) {
          cancelToolsStarted += 1;
          if (cancelToolsStarted >= 2) resolveBothStarted();
          await new Promise<void>((r) => {
            const t = setTimeout(r, 400);
            signal.addEventListener('abort', () => { clearTimeout(t); r(); }, { once: true });
          });
        }
      },
    });
    try {
      await hCancel.client.sendAction(hCancel.entityType, 'sess-cancel', 'userMessage', { text: 'CANCEL_TEST go' });
      await bothStartedP;
      await hCancel.client.sendAction(hCancel.entityType, 'sess-cancel', 'cancelTurn', {});
      await sleep(550);
      const st = await hCancel.client.sendUpdate<AgentStatus>(hCancel.entityType, 'sess-cancel', 'status', {});
      assert.equal(st.phase, 'idle');
      assert.equal(st.turnCount, 0);
      await hCancel.client.sendAction(hCancel.entityType, 'sess-cancel', 'userMessage', { text: 'hello after cancel' });
      const st2 = await waitFor(
        () => hCancel.client.sendUpdate<AgentStatus>(hCancel.entityType, 'sess-cancel', 'status', {}),
        (s) => s.phase === 'idle' && s.turnCount === 1, 10_000, `${track}:s3-after-cancel`,
      );
      assert.equal(st2.turnCount, 1);
      console.log(`  [PASS] 3. Mid-turn steering + cancelScope fencing (aborted=${hCancel.driver.abortedTools}, post-cancel turnCount=1)`);
    } finally {
      await hCancel.stop();
    }
  }

  // 4. Recurring timer routine + 2-level sub-agent delegation
  {
    const h = await createLiveHarness(track, 's4');
    try {
      await h.client.sendAction(h.entityType, 'sess-routine', 'registerRoutine', { name: 'heartbeat', everyMs: 300, prompt: 'routine ping' });
      const rDone = await waitFor(
        () => h.client.sendUpdate<AgentStatus>(h.entityType, 'sess-routine', 'status', {}),
        (s) => s.turnCount >= 2, 8_000, `${track}:s4-routine`,
      );
      await h.client.sendAction(h.entityType, 'parent-1', 'userMessage', { text: 'SUBAGENT_TEST delegate' });
      const delegated = await waitFor(
        () => h.client.sendUpdate<AgentStatus>(h.entityType, 'parent-1', 'status', {}),
        (s) => s.phase === 'idle' && s.turnCount === 1, 12_000, `${track}:s4-delegation`,
      );
      assert.ok(delegated.lastReply?.includes('Leaf subagent completed!'), `Expected leaf reply, got ${delegated.lastReply}`);
      console.log(`  [PASS] 4. Recurring timer routine (${rDone.turnCount} ticks) + 2-level sub-agent delegation`);
    } finally {
      await h.stop();
    }
  }

  // 6. Log prefix compaction (trim_before + contextStartSeq on Postgres!)
  {
    const h = await createLiveHarness(track, 's6', undefined, 3);
    const id = 'sess-s6';
    try {
      for (let i = 1; i <= 5; i++) {
        await h.client.sendAction(h.entityType, id, 'userMessage', { text: `Compaction turn ${i}` });
        await waitFor(
          () => h.client.sendUpdate<AgentStatus>(h.entityType, id, 'status', {}),
          (s) => s.phase === 'idle' && s.turnCount === i, 10_000, `${track}:s6-turn-${i}`,
        );
      }
      const st = await h.client.sendUpdate<AgentStatus>(h.entityType, id, 'status', {});
      const msgs = await h.client.readLog<ChatMessage>(h.entityType, id, 'messages', { fromSeq: 0, limit: 100 });
      assert.ok(msgs.first_seq > 0, `Expected trimmed first_seq > 0, got ${msgs.first_seq}`);
      assert.ok(st.compactions >= 1 && st.contextStartSeq > 0);
      console.log(`  [PASS] 6. Log prefix compaction (first_seq=${msgs.first_seq}, next_seq=${msgs.next_seq}, compactions=${st.compactions}, contextStartSeq=${st.contextStartSeq})`);
    } finally {
      await h.stop();
    }
  }
}

async function main() {
  console.log(`Connecting to live Track 0 durable-server at ${BASE_URL}...`);
  await runSuite('track1');
  await runSuite('track2');
  console.log('\nALL LIVE TRACK 0 + POSTGRES 17 E2E SCENARIOS PASSED FOR TRACK 1 AND TRACK 2!');
}

main().catch((err) => { console.error('LIVE E2E FAILED:', err); process.exit(1); });
