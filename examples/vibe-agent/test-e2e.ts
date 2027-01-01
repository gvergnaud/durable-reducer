import assert from 'node:assert/strict';
import { InMemoryKernel, type StreamChunkFrame } from '../../packages/kernel-client/src/index.js';
import { ReducerV2Worker } from '../../packages/durable-reducer-v2/src/index.js';
import { ActorWorker } from '../../packages/durable-reducer-actor/src/index.js';
import {
  APPROVAL_TIMEOUT_MS,
  MockAgentDriver,
  type AgentStatus,
  type ChatMessage,
  type MockDriverOptions,
} from './shared.js';
import { createTrack1VibeAgent } from './track1-agent.js';
import { createTrack2VibeAgent } from './track2-agent.js';

type TrackName = 'Track 1 (Reducer 2.0)' | 'Track 2 (Turn Micro-Journal)';

interface Harness {
  name: TrackName;
  entityType: string;
  kernel: InMemoryKernel;
  driver: MockAgentDriver;
  spawnExtraWorker(workerId: string, buildId?: string): Promise<{ stop(): Promise<void> }>;
  stopAll(): Promise<void>;
}

async function createHarness(
  track: 'track1' | 'track2',
  driverOpts?: MockDriverOptions,
  compactionEveryTurns = 3,
): Promise<Harness> {
  const kernel = new InMemoryKernel();
  const driver = new MockAgentDriver(driverOpts);
  const workers: Array<{ stop(): Promise<void> }> = [];

  if (track === 'track1') {
    const entityType = 'vibe-agent-t1';
    const { agent, effects } = createTrack1VibeAgent(driver, { compactionEveryTurns, entityType });
    const spawnExtraWorker = async (workerId: string, buildId = 'build-v2') => {
      const w = new ReducerV2Worker(kernel, { workerId, buildId });
      w.register(agent, effects);
      await w.start();
      workers.push(w);
      return w;
    };
    await spawnExtraWorker('w1');
    return {
      name: 'Track 1 (Reducer 2.0)',
      entityType,
      kernel,
      driver,
      spawnExtraWorker,
      stopAll: async () => {
        for (const w of workers) await w.stop();
      },
    };
  }

  const entityType = 'vibe-agent-t2';
  const actor = createTrack2VibeAgent(driver, { compactionEveryTurns, entityType });
  const spawnExtraWorker = async (workerId: string, buildId = 'build-v2') => {
    const w = new ActorWorker(kernel, { workerId, buildId, clock: kernel.clock });
    w.register(actor);
    await w.start();
    workers.push(w);
    return w;
  };
  await spawnExtraWorker('w1');
  return {
    name: 'Track 2 (Turn Micro-Journal)',
    entityType,
    kernel,
    driver,
    spawnExtraWorker,
    stopAll: async () => {
      for (const w of workers) await w.stop();
    },
  };
}

async function runIdenticalSuite(track: 'track1' | 'track2'): Promise<void> {
  // 1. Multi-step LLM loop + parallel tools + 20KB blob offloading + out-of-band token streaming
  {
    const h = await createHarness(track);
    const chunks: StreamChunkFrame[] = [];
    const unsub = h.kernel.subscribeStream(h.entityType, 'sess-1', (c) => chunks.push(c));

    await h.kernel.sendAction(h.entityType, 'sess-1', 'userMessage', { text: 'PARALLEL_TOOLS run' });
    await h.kernel.drain();

    const status = await h.kernel.sendUpdate<AgentStatus>(h.entityType, 'sess-1', 'status', {});
    assert.equal(status.phase, 'idle');
    assert.equal(status.turnCount, 1);
    assert.ok(status.lastReply?.includes('Completed(PARALLEL_TOOLS run)'));
    assert.ok(chunks.length >= 3, `${h.name}: expected streamed token chunks, got ${chunks.length}`);

    const msgs = await h.kernel.readLog<ChatMessage>(h.entityType, 'sess-1', 'messages');
    const blobMsg = msgs.entries.find((e) => e.payload.outputBlob !== undefined);
    assert.ok(blobMsg?.payload.outputBlob, `${h.name}: expected 20KB tool output externalized to blob`);
    const blobText = await h.kernel.getBlobText(blobMsg!.payload.outputBlob!.sha256);
    assert.equal(blobText.length, 20_480);

    // Track 2 invariant: __turn_journal MUST be empty (trimmed) & pinned_build MUST be null between turns!
    if (track === 'track2') {
      const j = await h.kernel.readLog(h.entityType, 'sess-1', '__turn_journal');
      assert.equal(j.entries.length, 0, 'Track 2 __turn_journal must be atomically trimmed after turn return');
      const hot = await h.kernel.getHotState(h.entityType, 'sess-1');
      assert.equal(hot.pinned_build, null, 'Track 2 pinned_build must be cleared after turn return');
    }

    unsub();
    await h.stopAll();
  }

  // 2. Human approval promise (approved after passivation + 24h timeout path)
  {
    const h = await createHarness(track);
    // 2a: Approved path across passivation!
    await h.kernel.sendAction(h.entityType, 'sess-appr', 'userMessage', { text: 'APPROVAL_EMAIL send now' });
    await h.kernel.drain();

    const waiting = await h.kernel.sendUpdate<AgentStatus>(h.entityType, 'sess-appr', 'status', {});
    assert.equal(waiting.phase, 'awaiting_approval');
    assert.ok(waiting.pendingApprovalPromiseId, `${h.name}: expected pendingApprovalPromiseId`);

    // Verify Track 2 auto-pinned build while hibernating mid-turn!
    if (track === 'track2') {
      const hot = await h.kernel.getHotState(h.entityType, 'sess-appr');
      assert.equal(hot.pinned_build, 'build-v2', 'Track 2 must auto-pin build while hibernated mid-turn');
    }

    // Passivate entity completely (simulate 12h hibernation in DB, 0 RAM!)
    h.kernel.passivate(h.entityType, 'sess-appr');
    await h.kernel.advanceTime(12 * 3600 * 1000);
    await h.kernel.resolvePromise(waiting.pendingApprovalPromiseId!, { approved: true });
    await h.kernel.drain();

    const done = await h.kernel.sendUpdate<AgentStatus>(h.entityType, 'sess-appr', 'status', {});
    assert.equal(done.phase, 'idle');
    assert.equal(done.turnCount, 1);
    assert.ok(done.lastReply?.includes('Email sent to bob@mistral.ai'));

    // 2b: 24h timeout path!
    await h.kernel.sendAction(h.entityType, 'sess-timeout', 'userMessage', { text: 'APPROVAL_EMAIL slow' });
    await h.kernel.drain();
    const w2 = await h.kernel.sendUpdate<AgentStatus>(h.entityType, 'sess-timeout', 'status', {});
    assert.equal(w2.phase, 'awaiting_approval');
    await h.kernel.advanceTime(APPROVAL_TIMEOUT_MS + 1000);
    await h.kernel.drain();
    const afterTimeout = await h.kernel.sendUpdate<AgentStatus>(h.entityType, 'sess-timeout', 'status', {});
    assert.equal(afterTimeout.phase, 'idle');
    assert.ok(afterTimeout.lastReply?.includes('Approval timed out after 24h'));

    await h.stopAll();
  }

  // 3. Mid-turn steering (user steers WHILE tool is running!)
  {
    let releaseTool!: () => void;
    let toolStartedResolve!: () => void;
    const toolStarted = new Promise<void>((r) => {
      toolStartedResolve = r;
    });

    const h = await createHarness(track, {
      onToolStart: async (call) => {
        if (call.name === 'slow_tool') {
          toolStartedResolve();
          await new Promise<void>((r) => {
            releaseTool = r;
          });
        }
      },
    });

    await h.kernel.sendAction(h.entityType, 'sess-steer', 'userMessage', { text: 'STEER_TEST go' });
    await toolStarted;

    // Send mid-turn steering message WHILE slow_tool is in-flight!
    await h.kernel.sendAction(h.entityType, 'sess-steer', 'steer', { text: 'focus on Rust kernel' });
    await new Promise((r) => setImmediate(r));
    await new Promise((r) => setImmediate(r));

    // Release tool -> next LLM step must see the steering message!
    releaseTool();
    await h.kernel.drain();

    const status = await h.kernel.sendUpdate<AgentStatus>(h.entityType, 'sess-steer', 'status', {});
    assert.equal(status.phase, 'idle');
    assert.ok(
      status.lastReply?.includes('[steered: focus on Rust kernel]'),
      `${h.name}: expected steered reply, got: ${status.lastReply}`,
    );

    await h.stopAll();
  }

  // 4. Turn cancellation (kills in-flight parallel tools & ignores late stale completions!)
  {
    let toolsStarted = 0;
    let bothStartedResolve!: () => void;
    const bothStarted = new Promise<void>((r) => {
      bothStartedResolve = r;
    });

    const h = await createHarness(track, {
      onToolStart: async (call, signal) => {
        if (call.name === 'slow_tool') {
          toolsStarted += 1;
          if (toolsStarted === 2) bothStartedResolve();
          await new Promise<void>((resolve) => {
            signal.addEventListener('abort', () => resolve(), { once: true });
          });
        }
      },
    });

    h.kernel.setFaults({ injectLateStaleEffect: true });
    await h.kernel.sendAction(h.entityType, 'sess-cancel', 'userMessage', { text: 'CANCEL_TEST go' });
    await bothStarted;

    // Cancel turn mid-flight!
    await h.kernel.sendAction(h.entityType, 'sess-cancel', 'cancelTurn', {});
    await h.kernel.drain();

    assert.equal(h.driver.abortedTools, 2, `${h.name}: both in-flight tools must receive AbortSignal`);
    const st = await h.kernel.sendUpdate<AgentStatus>(h.entityType, 'sess-cancel', 'status', {});
    assert.equal(st.phase, 'idle');
    assert.equal(st.turnCount, 0, `${h.name}: cancelled turn must not increment turnCount`);

    // Verify entity cleanly processes a subsequent turn!
    await h.kernel.sendAction(h.entityType, 'sess-cancel', 'userMessage', { text: 'hello after cancel' });
    await h.kernel.drain();
    const st2 = await h.kernel.sendUpdate<AgentStatus>(h.entityType, 'sess-cancel', 'status', {});
    assert.equal(st2.turnCount, 1);
    assert.ok(st2.lastReply?.includes('Completed(hello after cancel)'));

    await h.stopAll();
  }

  // 5. Recurring routine (scheduled timer firing twice via virtual clock)
  {
    const h = await createHarness(track);
    await h.kernel.sendAction(h.entityType, 'sess-routine', 'registerRoutine', {
      name: 'morning-brief',
      everyMs: 3_600_000,
      prompt: 'Check inbox summary',
    });
    await h.kernel.drain();

    await h.kernel.advanceTime(3_600_000);
    await h.kernel.drain();
    const s1 = await h.kernel.sendUpdate<AgentStatus>(h.entityType, 'sess-routine', 'status', {});
    assert.equal(s1.turnCount, 1);
    assert.ok(s1.lastReply?.includes('Check inbox summary'));

    await h.kernel.advanceTime(3_600_000);
    await h.kernel.drain();
    const s2 = await h.kernel.sendUpdate<AgentStatus>(h.entityType, 'sess-routine', 'status', {});
    assert.equal(s2.turnCount, 2);

    await h.stopAll();
  }

  // 6. 2-level sub-agent delegation (Parent -> Child -> Grandchild -> resolves back to Parent!)
  {
    const h = await createHarness(track);
    await h.kernel.sendAction(h.entityType, 'parent-1', 'userMessage', { text: 'SUBAGENT_TEST delegate' });
    await h.kernel.drain();

    const st = await h.kernel.sendUpdate<AgentStatus>(h.entityType, 'parent-1', 'status', {});
    assert.equal(st.phase, 'idle');
    assert.equal(st.turnCount, 1);
    assert.ok(
      st.lastReply?.includes('Leaf subagent completed!'),
      `${h.name}: parent should receive 2-level grandchild result, got: ${st.lastReply}`,
    );

    await h.stopAll();
  }

  // 7. Periodic transcript compaction (`trim_before` + `contextStartSeq`)
  {
    const h = await createHarness(track, undefined, 3);
    for (let i = 1; i <= 4; i++) {
      await h.kernel.sendAction(h.entityType, 'sess-compact', 'userMessage', { text: `turn ${i}` });
      await h.kernel.drain();
    }
    const st = await h.kernel.sendUpdate<AgentStatus>(h.entityType, 'sess-compact', 'status', {});
    assert.equal(st.turnCount, 4);
    assert.equal(st.compactions, 1, `${h.name}: expected 1 compaction after 3 turns`);
    assert.ok(st.contextStartSeq > 0, `${h.name}: contextStartSeq must advance after compaction`);
    const log = await h.kernel.readLog<ChatMessage>(h.entityType, 'sess-compact', 'messages', { fromSeq: 0 });
    assert.ok(log.first_seq > 0, `${h.name}: trim_before must advance first_seq`);

    await h.stopAll();
  }

  // 8. Mid-turn worker crash recovery (Worker 1 crashes after commit #2 -> Worker 2 resumes cleanly!)
  {
    const h = await createHarness(track);
    await h.spawnExtraWorker('w2');
    h.kernel.setFaults({ crashAfterCommit: 2 });

    await h.kernel.sendAction(h.entityType, 'sess-crash', 'userMessage', { text: 'PARALLEL_TOOLS survive crash' });
    await h.kernel.drain();

    assert.equal(h.kernel.metrics.crashesInjected, 1, `${h.name}: crash fault must trigger`);
    const st = await h.kernel.sendUpdate<AgentStatus>(h.entityType, 'sess-crash', 'status', {});
    assert.equal(st.phase, 'idle');
    assert.equal(st.turnCount, 1);
    assert.ok(st.lastReply?.includes('Completed(PARALLEL_TOOLS survive crash)'));

    await h.stopAll();
  }

  // 9. Lazy schema migration (v1 persisted entity wakes under v2 worker!)
  {
    const h = await createHarness(track);
    const v1Base =
      track === 'track1'
        ? {
            phase: { tag: 'idle' },
            turnSeq: 3,
            turnCount: 3,
            contextStartSeq: 0,
            queue: [],
            routines: {},
            lastReply: 'from-v1',
          }
        : track === 'track2'
          ? {
              phase: 'idle',
              turnCount: 3,
              contextStartSeq: 0,
              routines: {},
              lastReply: 'from-v1',
            }
          : {
              phase: 'idle',
              turnSeq: 3,
              turnCount: 3,
              contextStartSeq: 0,
              queue: [],
              routines: {},
              lastReply: 'from-v1',
            };
    h.kernel.seedEntity(h.entityType, 'sess-mig', {
      version: 5,
      schemaVersion: 1,
      hotState: v1Base,
    });

    await h.kernel.sendAction(h.entityType, 'sess-mig', 'userMessage', { text: 'hello v2' });
    await h.kernel.drain();

    const st = await h.kernel.sendUpdate<AgentStatus>(h.entityType, 'sess-mig', 'status', {});
    assert.equal(st.turnCount, 4);
    assert.equal(st.compactions, 0);
    const hotRaw = await h.kernel.getHotState(h.entityType, 'sess-mig');
    assert.equal(hotRaw.schema_version, 2);

    await h.stopAll();
  }

  console.log(`  [PASS] All 9 E2E + crash-recovery + migration scenarios passed on ${track}!`);
}

async function main() {
  console.log('Running Full Parity Vibe-Style Agent E2E + Chaos Suite across Track 1 and Track 2...');
  await runIdenticalSuite('track1');
  await runIdenticalSuite('track2');
  console.log('BOTH FRONTENDS PASSED 100% IDENTICAL E2E + CRASH-RECOVERY SUITE!');
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
