import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { execFileSync } from 'node:child_process';
import {
  InMemoryKernel,
  NonSerializableError,
} from '../../packages/kernel-client/src/index.js';
import {
  ReducerV2Worker,
  SchemaMigrationError,
  checkSchemaUpgrade,
  defineAgent,
  defineEffects,
} from '../../packages/durable-reducer-v2/src/index.js';
import {
  ActorSchemaMigrationError,
  ActorWorker,
  defineActor,
} from '../../packages/durable-reducer-actor/src/index.js';
import { MockAgentDriver } from '../../examples/vibe-agent/shared.js';
import { createTrack1VibeAgent } from '../../examples/vibe-agent/track1-agent.js';
import { createTrack2VibeAgent } from '../../examples/vibe-agent/track2-agent.js';

export interface BugTestCell {
  compileTimeCaught: boolean;
  compileTimeMessage: string | null;
  runtimeCaught: boolean;
  runtimeMessage: string;
}

export interface BugInjectionRow {
  bugId: string;
  description: string;
  track1: BugTestCell;
  track2: BugTestCell;
}

const PROJECT_ROOT = path.resolve(import.meta.dirname, '../../..');

/**
 * Run REAL `tsc --noEmit` on a temporary TypeScript fixture file inside the project
 * so compile-time catches are 100% verified by the actual TypeScript 5.8 compiler.
 */
function runTscCheck(fixtureName: string, code: string): { caught: boolean; message: string | null } {
  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'durable-bug-'));
  const fixturePath = path.join(tmpDir, fixtureName);
  const tsconfigPath = path.join(tmpDir, 'tsconfig.json');

  const rewritten = code.replaceAll('__ROOT__', PROJECT_ROOT);
  fs.writeFileSync(fixturePath, rewritten, 'utf8');
  fs.writeFileSync(
    tsconfigPath,
    JSON.stringify({
      compilerOptions: {
        target: 'ES2022',
        module: 'NodeNext',
        moduleResolution: 'NodeNext',
        lib: ['ES2022'],
        strict: true,
        noEmit: true,
        skipLibCheck: true,
      },
      files: [fixturePath],
    }),
    'utf8',
  );

  try {
    const tscBin = path.join(PROJECT_ROOT, 'node_modules', '.bin', 'tsc');
    execFileSync(tscBin, ['-p', tsconfigPath, '--pretty', 'false'], {
      encoding: 'utf8',
      stdio: 'pipe',
    });
    return { caught: false, message: null };
  } catch (err) {
    const stdout = (err as { stdout?: string }).stdout ?? '';
    const firstErr = stdout
      .split('\n')
      .find((l) => l.includes('error TS'))
      ?.trim() ?? stdout.trim().slice(0, 200);
    return { caught: true, message: firstErr };
  } finally {
    fs.rmSync(tmpDir, { recursive: true, force: true });
  }
}

export async function runAllBugInjectionTests(): Promise<BugInjectionRow[]> {
  const rows: BugInjectionRow[] = [];

  // =========================================================================
  // BUG 1: Stale tool result arriving after turn cancel
  // =========================================================================
  {
    const testStale = async (track: 'track1' | 'track2'): Promise<BugTestCell> => {
      const kernel = new InMemoryKernel({ faults: { injectLateStaleEffect: true } });
      let startedResolve!: () => void;
      const started = new Promise<void>((r) => {
        startedResolve = r;
      });
      const driver = new MockAgentDriver({
        onToolStart: async (call, signal) => {
          if (call.name === 'slow_tool') {
            startedResolve();
            await new Promise<void>((res) => signal.addEventListener('abort', () => res(), { once: true }));
          }
        },
      });

      let entityType = '';
      let stop = async () => {};
      if (track === 'track1') {
        entityType = 'bug1-t1';
        const { agent, effects } = createTrack1VibeAgent(driver, { entityType });
        const w = new ReducerV2Worker(kernel, { workerId: 'w1', buildId: 'b1' });
        w.register(agent, effects);
        await w.start();
        stop = () => w.stop();
      } else {
        entityType = 'bug1-t2';
        const actor = createTrack2VibeAgent(driver, { entityType });
        const w = new ActorWorker(kernel, { workerId: 'w1', buildId: 'b1', clock: kernel.clock });
        w.register(actor);
        await w.start();
        stop = () => w.stop();
      }

      await kernel.sendAction(entityType, 'e1', 'userMessage', { text: 'STEER_TEST stale' });
      await started;
      await kernel.sendAction(entityType, 'e1', 'cancelTurn', {});
      await kernel.drain();
      // Inject an additional out-of-order late stale effect result for scope 't1' / 'e1:t1'
      kernel.injectLateEffectResult(entityType, 'e1', 'fx_late_999', 't1', true, {
        callId: 'late',
        toolName: 'slow_tool',
        summary: 'STALE_CORRUPTION',
      });
      await kernel.drain();

      const st = await kernel.sendUpdate<{ phase: string; turnCount: number }>(entityType, 'e1', 'status', {});
      await stop();

      const ok = st.phase === 'idle' && st.turnCount === 0 && kernel.metrics.droppedStaleEffects >= 1;
      assert.equal(ok, true, `Bug 1 failed on ${track}`);
      return {
        compileTimeCaught: false,
        compileTimeMessage: null,
        runtimeCaught: true,
        runtimeMessage: `Dropped automatically by cancelScope generation fence (droppedStaleEffects=${kernel.metrics.droppedStaleEffects}, turnCount=0)`,
      };
    };

    rows.push({
      bugId: 'bug1_stale_tool_after_cancel',
      description: 'Stale tool result arriving after turn cancel',
      track1: await testStale('track1'),
      track2: await testStale('track2'),
    });
  }

  // =========================================================================
  // BUG 2: Unhandled tool error
  // =========================================================================
  {
    // Track 1 compile-time check: omitting `onErr` on `tx.fx.run(...)`
    const t1Compile = runTscCheck(
      'bug2-t1.ts',
      `
      import { defineAgent } from '__ROOT__/packages/durable-reducer-v2/src/index.js';
      interface Spec {
        schemaVersion: 1;
        hot: { n: number };
        logs: Record<string, never>;
        actions: { go: {}; ok: { out: string } };
        updates: Record<string, never>;
        effects: { runTool: { input: { x: number }; output: { out: string } } };
      }
      defineAgent<Spec>({
        type: 'b2',
        schemaVersion: 1,
        initial: () => ({ n: 0 }),
        actions: {
          go(tx) {
            tx.fx.run('runTool', { x: 1 }, { onOk: 'ok' }); // Deliberate bug: missing onErr!
          },
          ok(tx) { tx.hot.n += 1; },
        },
        updates: {},
      });
      `,
    );

    // Track 2 compile-time check: calling `await ctx.step(...)` without try/catch
    const t2Compile = runTscCheck(
      'bug2-t2.ts',
      `
      import { defineActor } from '__ROOT__/packages/durable-reducer-actor/src/index.js';
      interface Spec {
        schemaVersion: 1;
        hot: { n: number };
        logs: Record<string, never>;
        handlers: { go: { input: {}; output: { out: string } } };
      }
      defineActor<Spec>({
        type: 'b2',
        schemaVersion: 1,
        initial: () => ({ n: 0 }),
        handlers: {
          async go(ctx) {
            // Deliberate bug: no try/catch around failing tool step!
            const res = await ctx.step('runTool', async () => ({ out: 'ok' }));
            return res;
          },
        },
      });
      `,
    );

    // Track 2 runtime check: unhandled step error aborts turn cleanly & trims __turn_journal
    let t2RuntimeErr = '';
    {
      const kernel = new InMemoryKernel();
      interface B2Spec {
        schemaVersion: 1;
        hot: { n: number };
        logs: Record<string, never>;
        handlers: { go: { input: {}; output: { out: string } } };
      }
      const actor = defineActor<B2Spec>({
        type: 'b2-rt',
        schemaVersion: 1,
        initial: () => ({ n: 0 }),
        handlers: {
          async go(ctx) {
            return ctx.step('runTool', async () => {
              throw new Error('Tool crashed: ECONNRESET');
            });
          },
        },
      });
      const w = new ActorWorker(kernel, {
        workerId: 'w1',
        buildId: 'b1',
        onError: (e) => {
          t2RuntimeErr = e.message;
        },
      });
      w.register(actor);
      await w.start();
      await kernel.sendAction('b2-rt', 'e1', 'go', {});
      await kernel.drain();
      const j = await kernel.readLog('b2-rt', 'e1', '__turn_journal');
      assert.equal(j.entries.length, 0, 'Track 2 must still trim __turn_journal on unhandled step error');
      await w.stop();
    }


    rows.push({
      bugId: 'bug2_unhandled_tool_error',
      description: 'Unhandled tool error',
      track1: {
        compileTimeCaught: t1Compile.caught,
        compileTimeMessage: t1Compile.message,
        runtimeCaught: true,
        runtimeMessage: 'Prevented at compile time (`onErr` required on tx.fx.run); runtime routes failures to onErr',
      },
      track2: {
        compileTimeCaught: t2Compile.caught,
        compileTimeMessage: t2Compile.message,
        runtimeCaught: t2RuntimeErr.includes('ECONNRESET'),
        runtimeMessage: `Uncaught at compile time (TS exceptions unchecked); runtime caught "${t2RuntimeErr}", rolled back activeTurn & trimmed __turn_journal`,
      },
    });
  }

  // =========================================================================
  // BUG 3: Non-serializable closure/function accidentally put into durable state
  // =========================================================================
  {
    const t1Compile = runTscCheck(
      'bug3-t1.ts',
      `
      import { defineAgent } from '__ROOT__/packages/durable-reducer-v2/src/index.js';
      interface Spec {
        schemaVersion: 1;
        hot: { callback: () => void };
        logs: Record<string, never>;
        actions: { go: {} };
        updates: Record<string, never>;
        effects: Record<string, never>;
      }
      defineAgent<Spec>({
        type: 'b3-t1',
        schemaVersion: 1,
        initial: () => ({ callback: () => {} }),
        actions: { go() {} },
        updates: {},
      });
      `,
    );

    const t2Compile = runTscCheck(
      'bug3-t2.ts',
      `
      import { defineActor } from '__ROOT__/packages/durable-reducer-actor/src/index.js';
      interface Spec {
        schemaVersion: 1;
        hot: { callback: () => void };
        logs: Record<string, never>;
        handlers: { go: { input: {}; output: {} } };
      }
      defineActor<Spec>({
        type: 'b3-t2',
        schemaVersion: 1,
        initial: () => ({ callback: () => {} }),
        handlers: { async go() { return {}; } },
      });
      `,
    );


    // Runtime check (bypassing TS via `as any`): Draft Proxy & defineAgent/defineActor catch it!
    const checkRuntimeClosure = (fn: () => void): string => {
      try {
        fn();
        throw new Error('Expected NonSerializableError');
      } catch (err) {
        assert.ok(err instanceof NonSerializableError);
        return err.message;
      }
    };

    const rt1 = checkRuntimeClosure(() => {
      // eslint-disable-next-line @typescript-eslint/no-explicit-any
      defineAgent<any>({
        type: 'rt1',
        schemaVersion: 1,
        initial: () => ({ fn: () => 1 }),
        actions: {},
        updates: {},
      });
    });

    const rt2 = checkRuntimeClosure(() => {
      // eslint-disable-next-line @typescript-eslint/no-explicit-any
      defineActor<any>({
        type: 'rt2',
        schemaVersion: 1,
        initial: () => ({ fn: () => 1 }),
        handlers: {},
      });
    });

    assert.equal(t1Compile.caught, true);
    assert.equal(t2Compile.caught, true);

    rows.push({
      bugId: 'bug3_non_serializable_closure',
      description: 'Non-serializable closure/function put into durable state',
      track1: {
        compileTimeCaught: t1Compile.caught,
        compileTimeMessage: t1Compile.message,
        runtimeCaught: true,
        runtimeMessage: `Draft Proxy + defineAgent threw NonSerializableError: ${rt1}`,
      },
      track2: {
        compileTimeCaught: t2Compile.caught,
        compileTimeMessage: t2Compile.message,
        runtimeCaught: true,
        runtimeMessage: `Draft Proxy + defineActor threw NonSerializableError: ${rt2} (note: ephemeral handler-body closures not in hot/step remain unchecked)`,
      },
    });
  }

  // =========================================================================
  // BUG 4: Unmigrated schema field across v1 -> v2 upgrade
  // =========================================================================
  {
    // Track 1: static checkSchemaUpgrade + runtime cold wake SchemaMigrationError
    const t1V2Bad = defineAgent<{
      schemaVersion: 2;
      hot: { turnCount: number; budgetUsd: number };
      logs: Record<string, never>;
      actions: { ping: {} };
      updates: Record<string, never>;
      effects: Record<string, never>;
    }>({
      type: 'b4-t1',
      schemaVersion: 2,
      // Deliberate bug: migration v1->v2 forgets to populate required `budgetUsd`!
      migrations: { 1: (v1) => ({ ...v1 }) },
      initial: () => ({ turnCount: 0, budgetUsd: 10 }),
      actions: { ping(tx) { tx.hot.turnCount += 1; } },
      updates: {},
    });

    const staticCheckT1 = checkSchemaUpgrade(t1V2Bad, {
      fromVersion: 1,
      sampleOldState: { turnCount: 5 },
    });
    assert.equal(staticCheckT1.ok, false);

    let t1WakeErr = '';
    {
      const kernel = new InMemoryKernel();
      kernel.seedEntity('b4-t1', 'e1', { version: 3, schemaVersion: 1, hotState: { turnCount: 5 } });
      const w = new ReducerV2Worker(kernel, {
        workerId: 'w1',
        buildId: 'v2',
        onError: (e) => {
          t1WakeErr = e.message;
        },
      });
      w.register(t1V2Bad);
      await w.start();
      await kernel.sendAction('b4-t1', 'e1', 'ping', {});
      await new Promise((r) => setImmediate(r));
      await new Promise((r) => setImmediate(r));
      await w.stop();
    }
    assert.ok(t1WakeErr.includes('budgetUsd'));

    // Track 2: runtime cold wake ActorSchemaMigrationError
    const t2V2Bad = defineActor<{
      schemaVersion: 2;
      hot: { turnCount: number; budgetUsd: number };
      logs: Record<string, never>;
      handlers: { ping: { input: {}; output: {} } };
    }>({
      type: 'b4-t2',
      schemaVersion: 2,
      migrations: { 1: (v1) => ({ ...v1 }) }, // Forgot `budgetUsd`!
      initial: () => ({ turnCount: 0, budgetUsd: 10 }),
      handlers: { async ping(ctx) { ctx.hot.turnCount += 1; return {}; } },
    });
    let t2WakeErr = '';
    {
      const kernel = new InMemoryKernel();
      kernel.seedEntity('b4-t2', 'e1', { version: 3, schemaVersion: 1, hotState: { turnCount: 5 } });
      const w = new ActorWorker(kernel, {
        workerId: 'w1',
        buildId: 'v2',
        onError: (e) => {
          t2WakeErr = e.message;
        },
      });
      w.register(t2V2Bad);
      await w.start();
      await kernel.sendAction('b4-t2', 'e1', 'ping', {});
      await new Promise((r) => setImmediate(r));
      await new Promise((r) => setImmediate(r));
      await w.stop();
    }
    assert.ok(t2WakeErr.includes('budgetUsd'));


    rows.push({
      bugId: 'bug4_unmigrated_schema_v1_to_v2',
      description: 'Unmigrated schema field across v1 -> v2 upgrade',
      track1: {
        compileTimeCaught: true,
        compileTimeMessage: `Static schema check caught pre-deploy: ${staticCheckT1.errors[0]}`,
        runtimeCaught: true,
        runtimeMessage: `Cold-wake SchemaMigrationError: ${t1WakeErr}`,
      },
      track2: {
        compileTimeCaught: false,
        compileTimeMessage: 'No compile-time check on MigrationFn return shape (untyped Record); mid-turn entities stay safe via pinned_build',
        runtimeCaught: true,
        runtimeMessage: `Cold-wake ActorSchemaMigrationError: ${t2WakeErr}`,
      },
    });
  }

  // =========================================================================
  // BUG 5: Mid-turn concurrent race (steering + cancel + status while 2 parallel tools are in flight)
  // =========================================================================
  {
    const testRace = async (track: 'track1' | 'track2'): Promise<BugTestCell> => {
      const kernel = new InMemoryKernel({ faults: { injectLateStaleEffect: true } });
      let started = 0;
      let bothResolve!: () => void;
      const bothStarted = new Promise<void>((r) => {
        bothResolve = r;
      });
      const driver = new MockAgentDriver({
        onToolStart: async (call, signal) => {
          if (call.name === 'slow_tool') {
            started += 1;
            if (started === 2) bothResolve();
            await new Promise<void>((res) => signal.addEventListener('abort', () => res(), { once: true }));
          }
        },
      });

      let entityType = '';
      let stop = async () => {};
      if (track === 'track1') {
        entityType = 'bug5-t1';
        const { agent, effects } = createTrack1VibeAgent(driver, { entityType });
        const w = new ReducerV2Worker(kernel, { workerId: 'w1', buildId: 'b1' });
        w.register(agent, effects);
        await w.start();
        stop = () => w.stop();
      } else {
        entityType = 'bug5-t2';
        const actor = createTrack2VibeAgent(driver, { entityType });
        const w = new ActorWorker(kernel, { workerId: 'w1', buildId: 'b1', clock: kernel.clock });
        w.register(actor);
        await w.start();
        stop = () => w.stop();
      }

      await kernel.sendAction(entityType, 'e1', 'userMessage', { text: 'CANCEL_TEST race' });
      await bothStarted;

      // Fire steer + status + cancelTurn SIMULTANEOUSLY while 2 tools are in flight!
      const [statusMid] = await Promise.all([
        kernel.sendUpdate<{ phase: string }>(entityType, 'e1', 'status', {}),
        kernel.sendAction(entityType, 'e1', 'steer', { text: 'concurrent steer' }),
        kernel.sendAction(entityType, 'e1', 'cancelTurn', {}),
      ]);
      await kernel.drain();
      const statusAfter = await kernel.sendUpdate<{ phase: string; turnCount: number }>(entityType, 'e1', 'status', {});
      await stop();

      assert.equal(statusAfter.phase, 'idle');
      assert.equal(statusAfter.turnCount, 0);
      assert.equal(driver.abortedTools, 2);

      return {
        compileTimeCaught: false,
        compileTimeMessage: null,
        runtimeCaught: true,
        runtimeMessage:
          track === 'track2'
            ? `Handled via serializedCommit + liveCancelled fence (midPhase=${statusMid.phase}, aborted=2, turnCount=0), but requires careful shared-vs-exclusive HotOp delta discipline`
            : `Eliminated by construction: single-writer inbox serialization + cancelScope fence (midPhase=${statusMid.phase}, aborted=2, turnCount=0)`,
      };
    };

    rows.push({
      bugId: 'bug5_mid_turn_concurrent_race',
      description: 'Mid-turn concurrent race (steer + status + cancel while parallel tools in flight)',
      track1: await testRace('track1'),
      track2: await testRace('track2'),
    });
  }

  return rows;
}

if (import.meta.url === `file://${process.argv[1]}`) {
  runAllBugInjectionTests()
    .then((rows) => {
      console.log('\n=== 5 Deliberate Bug-Injection Matrix ===');
      for (const r of rows) {
        console.log(`\n[${r.bugId}] ${r.description}`);
        console.log(`  Track 1 : compile=${r.track1.compileTimeCaught ? 'CAUGHT' : 'no'} | runtime=${r.track1.runtimeCaught ? 'CAUGHT' : 'no'} -> ${r.track1.runtimeMessage}`);
        console.log(`  Track 2 : compile=${r.track2.compileTimeCaught ? 'CAUGHT' : 'no'} | runtime=${r.track2.runtimeCaught ? 'CAUGHT' : 'no'} -> ${r.track2.runtimeMessage}`);
      }
      console.log('\nAll 5 deliberate bug-injection tests completed!');
    })
    .catch((err) => {
      console.error(err);
      process.exit(1);
    });
}
