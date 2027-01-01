import type { BlobRef, PromiseRef } from '../../packages/kernel-client/src/index.js';
import {
  defineAgent,
  defineEffects,
  type EffectErrorPayload,
  type PromiseTimeoutPayload,
  type TxContext,
} from '../../packages/durable-reducer-v2/src/index.js';
import {
  APPROVAL_TIMEOUT_MS,
  COMPACTION_EVERY_TURNS,
  type AgentStatus,
  type ApprovalDecision,
  type ChatMessage,
  type LlmResponse,
  type MockAgentDriver,
  type RoutineConfig,
  type ToolCall,
  type ToolResult,
} from './shared.js';

type Phase =
  | { tag: 'idle' }
  | { tag: 'thinking'; turnId: string; step: number }
  | { tag: 'running_tools'; turnId: string; step: number; pending: Record<string, ToolCall> }
  | {
      tag: 'awaiting_approval';
      turnId: string;
      step: number;
      call: ToolCall;
      remainingCalls: ToolCall[];
      promise: PromiseRef<ApprovalDecision>;
    }
  | {
      tag: 'awaiting_subagent';
      turnId: string;
      step: number;
      call: ToolCall;
      promise: PromiseRef<{ reply: string }>;
    };

export interface VibeTrack1Spec {
  schemaVersion: 2;
  hot: {
    phase: Phase;
    turnSeq: number;
    turnCount: number;
    contextStartSeq: number;
    queue: string[];
    steering: string[];
    routines: Record<string, RoutineConfig>;
    lastReply: string | null;
    compactions: number;
    parentCallbackPromiseId: string | null;
  };
  logs: {
    messages: ChatMessage;
    events: { kind: string; turnId?: string; detail?: string };
  };
  actions: {
    userMessage: { text: string; replyPromiseId?: string };
    steer: { text: string };
    llmDone: LlmResponse;
    llmFailed: EffectErrorPayload;
    toolDone: ToolResult;
    toolFailed: EffectErrorPayload;
    approvalResolved: ApprovalDecision;
    approvalTimedOut: PromiseTimeoutPayload;
    subagentDone: { reply: string };
    subagentTimedOut: PromiseTimeoutPayload;
    registerRoutine: { name: string; everyMs: number; prompt: string };
    routineDue: { name: string };
    cancelTurn: {};
  };
  updates: {
    status: { input: {}; output: AgentStatus };
  };
  effects: {
    callLlm: { input: { contextStartSeq: number; turnId: string; step: number }; output: LlmResponse };
    runTool: { input: { call: ToolCall }; output: ToolResult };
  };
}

export function createTrack1VibeAgent(
  driver: MockAgentDriver,
  opts?: { compactionEveryTurns?: number; entityType?: string },
) {
  const entityType = opts?.entityType ?? 'vibe-agent-t1';
  const compactionEvery = opts?.compactionEveryTurns ?? COMPACTION_EVERY_TURNS;

  function maybeCompact(tx: TxContext<VibeTrack1Spec>): void {
    if (tx.hot.turnCount > 0 && tx.hot.turnCount % compactionEvery === 0) {
      const nextSeq = tx.log('messages').cursor.next_seq;
      if (nextSeq > tx.hot.contextStartSeq + 2) {
        const trimSeq = nextSeq - 1;
        tx.log('messages').trimBefore(trimSeq);
        tx.log('messages').append({
          role: 'compaction',
          text: `Compacted through seq ${trimSeq}`,
          coversThroughSeq: trimSeq,
        });
        tx.hot.contextStartSeq = trimSeq;
        tx.hot.compactions += 1;
      }
    }
  }

  function startTurn(tx: TxContext<VibeTrack1Spec>, text: string, replyPromiseId?: string): void {
    tx.hot.turnSeq += 1;
    const turnId = `t${tx.hot.turnSeq}`;
    if (replyPromiseId) tx.hot.parentCallbackPromiseId = replyPromiseId;
    tx.log('messages').append({ role: 'user', text });
    tx.log('events').append({ kind: 'turn_start', turnId });
    tx.hot.phase = { tag: 'thinking', turnId, step: 0 };
    tx.fx.run(
      'callLlm',
      { contextStartSeq: tx.hot.contextStartSeq, turnId, step: 0 },
      { scope: turnId, onOk: 'llmDone', onErr: 'llmFailed', retry: { max_attempts: 2 } },
    );
  }

  function finishOrDequeue(tx: TxContext<VibeTrack1Spec>, finalReply?: string): void {
    if (finalReply !== undefined) {
      tx.hot.lastReply = finalReply;
      tx.hot.turnCount += 1;
      maybeCompact(tx);
      if (tx.hot.parentCallbackPromiseId) {
        tx.fx.resolvePromise(tx.hot.parentCallbackPromiseId, { reply: finalReply });
        tx.hot.parentCallbackPromiseId = null;
      }
    }
    tx.hot.phase = { tag: 'idle' };
    const next = tx.hot.queue.shift();
    if (next !== undefined) {
      startTurn(tx, next);
    }
  }

  function dispatchTools(
    tx: TxContext<VibeTrack1Spec>,
    turnId: string,
    step: number,
    calls: ToolCall[],
  ): void {
    const subCall = calls.find((c) => c.name === 'delegate_subagent');
    if (subCall) {
      const promise = tx.fx.promise<{ reply: string }>(`sub_${subCall.id}`, {
        scope: turnId,
        onResolve: 'subagentDone',
        onTimeout: 'subagentTimedOut',
        timeoutMs: 60_000,
      });
      const childId = subCall.args.childId ?? `child-${subCall.id}`;
      tx.fx.spawn(entityType, childId, 'userMessage', {
        text: subCall.args.task ?? 'LEAF_TASK',
        replyPromiseId: promise.id,
      });
      tx.hot.phase = { tag: 'awaiting_subagent', turnId, step, call: subCall, promise };
      return;
    }

    const pending: Record<string, ToolCall> = {};
    for (const call of calls) {
      pending[call.id] = call;
      tx.fx.run(
        'runTool',
        { call },
        { scope: turnId, onOk: 'toolDone', onErr: 'toolFailed', retry: { max_attempts: 2 }, timeoutMs: 60_000 },
      );
    }
    tx.hot.phase = { tag: 'running_tools', turnId, step, pending };
  }

  function advanceToNextLlmStep(tx: TxContext<VibeTrack1Spec>, turnId: string, nextStep: number): void {
    // Inject any mid-turn steering messages collected while tools ran
    if (tx.hot.steering.length > 0) {
      const steers = [...tx.hot.steering];
      tx.hot.steering = [];
      tx.log('messages').appendMany(steers.map((s) => ({ role: 'steer' as const, text: s })));
    }
    tx.hot.phase = { tag: 'thinking', turnId, step: nextStep };
    tx.fx.run(
      'callLlm',
      { contextStartSeq: tx.hot.contextStartSeq, turnId, step: nextStep },
      { scope: turnId, onOk: 'llmDone', onErr: 'llmFailed', retry: { max_attempts: 2 } },
    );
  }

  const agent = defineAgent<VibeTrack1Spec>({
    type: entityType,
    schemaVersion: 2,
    migrations: {
      1: (v1) => ({ ...v1, compactions: v1.compactions ?? 0, steering: v1.steering ?? [], parentCallbackPromiseId: null }),
    },
    initial: () => ({
      phase: { tag: 'idle' },
      turnSeq: 0,
      turnCount: 0,
      contextStartSeq: 0,
      queue: [],
      steering: [],
      routines: {},
      lastReply: null,
      compactions: 0,
      parentCallbackPromiseId: null,
    }),
    actions: {
      userMessage(tx, { text, replyPromiseId }) {
        if (tx.hot.phase.tag !== 'idle') {
          tx.hot.queue.push(text);
          return;
        }
        startTurn(tx, text, replyPromiseId);
      },
      steer(tx, { text }) {
        if (tx.hot.phase.tag === 'idle') {
          startTurn(tx, text);
          return;
        }
        tx.hot.steering.push(text);
      },
      llmDone(tx, res) {
        if (tx.hot.phase.tag !== 'thinking') return;
        const { turnId, step } = tx.hot.phase;
        if (res.reply !== undefined && (!res.toolCalls || res.toolCalls.length === 0)) {
          tx.log('messages').append({ role: 'assistant', text: res.reply });
          tx.log('events').append({ kind: 'turn_done', turnId });
          finishOrDequeue(tx, res.reply);
          return;
        }
        const calls = res.toolCalls ?? [];
        const approvalCall = calls.find((c) => c.name === 'send_email');
        if (approvalCall) {
          const promise = tx.fx.promise<ApprovalDecision>('approval', {
            scope: turnId,
            onResolve: 'approvalResolved',
            onTimeout: 'approvalTimedOut',
            timeoutMs: APPROVAL_TIMEOUT_MS,
          });
          tx.hot.phase = {
            tag: 'awaiting_approval',
            turnId,
            step,
            call: approvalCall,
            remainingCalls: calls.filter((c) => c.id !== approvalCall.id),
            promise,
          };
          return;
        }
        dispatchTools(tx, turnId, step, calls);
      },
      llmFailed(tx, err) {
        if (tx.hot.phase.tag !== 'thinking') return;
        tx.log('events').append({ kind: 'llm_error', turnId: tx.hot.phase.turnId, detail: err.error });
        finishOrDequeue(tx, `Error: ${err.error}`);
      },
      approvalResolved(tx, decision) {
        if (tx.hot.phase.tag !== 'awaiting_approval') return;
        const { turnId, step, call, remainingCalls } = tx.hot.phase;
        if (!decision.approved) {
          tx.log('messages').append({ role: 'tool', text: `Approval denied: ${decision.reason ?? 'user denied'}` });
          if (remainingCalls.length > 0) {
            dispatchTools(tx, turnId, step, remainingCalls);
          } else {
            advanceToNextLlmStep(tx, turnId, step + 1);
          }
          return;
        }
        dispatchTools(tx, turnId, step, [call, ...remainingCalls]);
      },
      approvalTimedOut(tx) {
        if (tx.hot.phase.tag !== 'awaiting_approval') return;
        const { turnId, step } = tx.hot.phase;
        tx.log('messages').append({ role: 'tool', text: 'Approval timed out after 24h' });
        advanceToNextLlmStep(tx, turnId, step + 1);
      },
      toolDone(tx, res) {
        if (tx.hot.phase.tag !== 'running_tools') return;
        const { turnId, step } = tx.hot.phase;
        delete tx.hot.phase.pending[res.callId];
        tx.log('messages').append({ role: 'tool', text: res.summary, outputBlob: res.outputBlob });
        if (Object.keys(tx.hot.phase.pending).length === 0) {
          advanceToNextLlmStep(tx, turnId, step + 1);
        }
      },
      toolFailed(tx, err) {
        if (tx.hot.phase.tag !== 'running_tools') return;
        const { turnId, step } = tx.hot.phase;
        tx.log('messages').append({ role: 'tool', text: `Tool error: ${err.error}` });
        tx.hot.phase.pending = {};
        advanceToNextLlmStep(tx, turnId, step + 1);
      },
      subagentDone(tx, { reply }) {
        if (tx.hot.phase.tag !== 'awaiting_subagent') return;
        const { turnId, step } = tx.hot.phase;
        tx.log('messages').append({ role: 'tool', text: `Subagent result: ${reply}` });
        advanceToNextLlmStep(tx, turnId, step + 1);
      },
      subagentTimedOut(tx) {
        if (tx.hot.phase.tag !== 'awaiting_subagent') return;
        const { turnId, step } = tx.hot.phase;
        tx.log('messages').append({ role: 'tool', text: 'Subagent timed out' });
        advanceToNextLlmStep(tx, turnId, step + 1);
      },
      registerRoutine(tx, { name, everyMs, prompt }) {
        tx.hot.routines[name] = { everyMs, prompt };
        tx.fx.timer(`routine_${name}`, everyMs, 'routineDue', { name });
      },
      routineDue(tx, { name }) {
        const routine = tx.hot.routines[name];
        if (!routine) return;
        // Reschedule next recurring fire
        tx.fx.timer(`routine_${name}`, routine.everyMs, 'routineDue', { name });
        if (tx.hot.phase.tag !== 'idle') {
          tx.hot.queue.push(routine.prompt);
        } else {
          startTurn(tx, routine.prompt);
        }
      },
      cancelTurn(tx) {
        if (tx.hot.phase.tag === 'idle') return;
        const turnId = tx.hot.phase.turnId;
        tx.fx.cancelScope(turnId);
        tx.log('events').append({ kind: 'turn_cancelled', turnId });
        finishOrDequeue(tx);
      },
    },
    updates: {
      status(tx) {
        return {
          phase: tx.hot.phase.tag,
          turnCount: tx.hot.turnCount,
          queued: tx.hot.queue.length,
          contextStartSeq: tx.hot.contextStartSeq,
          pendingApprovalPromiseId:
            tx.hot.phase.tag === 'awaiting_approval' ? tx.hot.phase.promise.id : null,
          lastReply: tx.hot.lastReply,
          compactions: tx.hot.compactions,
        };
      },
    },
  });

  const effects = defineEffects(agent, {
    async callLlm({ contextStartSeq, turnId, step }, ctx) {
      const logRes = await ctx.readLog('messages', { fromSeq: contextStartSeq, limit: 200 });
      return driver.callLlm(logRes.entries, {
        turnId,
        step,
        signal: ctx.signal,
        emitToken: (delta) => ctx.stream.emit({ type: 'token', turnId, delta }),
      });
    },
    async runTool({ call }, ctx) {
      return driver.executeTool(call, {
        idempotencyKey: ctx.idempotencyKey,
        signal: ctx.signal,
        putBlob: (data) => ctx.blobs.put(data),
      });
    },
  });

  return { agent, effects };
}
