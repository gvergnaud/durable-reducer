import { defineActor, type ActorContext } from '../../packages/durable-reducer-actor/src/index.js';
import {
  APPROVAL_TIMEOUT_MS,
  COMPACTION_EVERY_TURNS,
  type AgentStatus,
  type ApprovalDecision,
  type ChatMessage,
  type LlmResponse,
  type MockAgentDriver,
  type RoutineConfig,
  type ToolResult,
} from './shared.js';

export interface VibeTrack2Spec {
  schemaVersion: 2;
  hot: {
    phase: string;
    turnCount: number;
    contextStartSeq: number;
    routines: Record<string, RoutineConfig>;
    pendingApprovalPromiseId: string | null;
    lastReply: string | null;
    compactions: number;
  };
  logs: {
    messages: ChatMessage;
    events: { kind: string; turnId?: string; detail?: string };
  };
  handlers: {
    userMessage: { input: { text: string; replyPromiseId?: string }; output: { reply: string } };
    registerRoutine: { input: { name: string; everyMs: number; prompt: string }; output: { ok: boolean } };
    routineDue: { input: { name: string }; output: { reply: string } };
    steer: { mode: 'shared'; input: { text: string }; output: { queued: boolean } };
    cancelTurn: { mode: 'shared'; input: {}; output: { cancelled: boolean } };
    status: { mode: 'shared'; input: {}; output: AgentStatus };
  };
}

export function createTrack2VibeAgent(
  driver: MockAgentDriver,
  opts?: { compactionEveryTurns?: number; entityType?: string },
) {
  const entityType = opts?.entityType ?? 'vibe-agent-t2';
  const compactionEvery = opts?.compactionEveryTurns ?? COMPACTION_EVERY_TURNS;

  async function runTurn(
    ctx: ActorContext<VibeTrack2Spec>,
    text: string,
    replyPromiseId?: string,
  ): Promise<{ reply: string }> {
    const turnId = ctx.uuid();
    ctx.hot.phase = 'thinking';
    ctx.log('messages').append({ role: 'user', text });
    ctx.log('events').append({ kind: 'turn_start', turnId });

    let finalReply = '';
    for (let step = 0; step < 30; step++) {
      // Inject any mid-turn steering messages pushed by shared `steer` handler
      const steers = ctx.drainSteering<string>();
      if (steers.length > 0) {
        ctx.log('messages').appendMany(steers.map((s) => ({ role: 'steer' as const, text: s })));
      }

      ctx.hot.phase = 'thinking';
      let llmRes: LlmResponse;
      try {
        llmRes = await ctx.step(
          `llm:${step}`,
          async (stepCtx) => {
            const logRes = await stepCtx.readLog('messages', { fromSeq: ctx.hot.contextStartSeq, limit: 200 });
            return driver.callLlm(logRes.entries, {
              turnId,
              step,
              signal: stepCtx.signal,
              emitToken: (delta) => stepCtx.stream.emit({ type: 'token', turnId, delta }),
            });
          },
          { retry: { max_attempts: 2 } },
        );
      } catch (err) {
        finalReply = `Error: ${(err as Error).message}`;
        ctx.log('events').append({ kind: 'llm_error', turnId, detail: finalReply });
        break;
      }

      if (llmRes.reply !== undefined && (!llmRes.toolCalls || llmRes.toolCalls.length === 0)) {
        finalReply = llmRes.reply;
        ctx.log('messages').append({ role: 'assistant', text: finalReply });
        ctx.log('events').append({ kind: 'turn_done', turnId });
        break;
      }

      const calls = llmRes.toolCalls ?? [];

      // 2-level sub-agent delegation via atomic spawn + waitPromise
      const subCall = calls.find((c) => c.name === 'delegate_subagent');
      if (subCall) {
        ctx.hot.phase = 'awaiting_subagent';
        const childId = subCall.args.childId ?? `child-${subCall.id}`;
        const promiseId = ctx.makePromiseId(`sub_${subCall.id}`);
        ctx.spawn(entityType, childId, 'userMessage', {
          text: subCall.args.task ?? 'LEAF_TASK',
          replyPromiseId: promiseId,
        });
        const subRes = await ctx.waitPromise<{ reply: string }>(`sub_${subCall.id}`, {
          promiseId,
          timeoutMs: 60_000,
        });
        ctx.log('messages').append({
          role: 'tool',
          text: subRes.resolved ? `Subagent result: ${subRes.value.reply}` : 'Subagent timed out',
        });
        continue;
      }

      // Human approval gate (24h timeout, hibernates cleanly!)
      const approvalCall = calls.find((c) => c.name === 'send_email');
      let executableCalls = calls;
      if (approvalCall) {
        const promiseId = ctx.makePromiseId(`approve_${approvalCall.id}`);
        ctx.hot.phase = 'awaiting_approval';
        ctx.hot.pendingApprovalPromiseId = promiseId;
        const decision = await ctx.waitPromise<ApprovalDecision>(`approve_${approvalCall.id}`, {
          promiseId,
          timeoutMs: APPROVAL_TIMEOUT_MS,
        });
        ctx.hot.pendingApprovalPromiseId = null;
        if (decision.timedOut) {
          ctx.log('messages').append({ role: 'tool', text: 'Approval timed out after 24h' });
          continue;
        }
        if (!decision.value.approved) {
          ctx.log('messages').append({
            role: 'tool',
            text: `Approval denied: ${decision.value.reason ?? 'user denied'}`,
          });
          executableCalls = calls.filter((c) => c.id !== approvalCall.id);
          if (executableCalls.length === 0) continue;
        }
      }

      // Parallel tool execution with native Promise.all!
      ctx.hot.phase = 'running_tools';
      const outputs: ToolResult[] = await Promise.all(
        executableCalls.map(async (call) => {
          try {
            return await ctx.step(
              `tool:${call.id}`,
              async (stepCtx) =>
                driver.executeTool(call, {
                  idempotencyKey: stepCtx.idempotencyKey,
                  signal: stepCtx.signal,
                  putBlob: (data) => stepCtx.blobs.put(data),
                }),
              { retry: { max_attempts: 2 }, timeoutMs: 60_000 },
            );
          } catch (err) {
            if (ctx.isCancelled()) throw err;
            return {
              callId: call.id,
              toolName: call.name,
              summary: `Tool error: ${(err as Error).message}`,
              error: (err as Error).message,
            };
          }
        }),
      );

      ctx.log('messages').appendMany(
        outputs.map((o) => ({ role: 'tool' as const, text: o.summary, outputBlob: o.outputBlob })),
      );
    }

    // Complete turn, compact transcript periodically, resolve parent sub-agent callback if any
    ctx.hot.turnCount += 1;
    ctx.hot.lastReply = finalReply;
    ctx.hot.phase = 'idle';
    if (ctx.hot.turnCount % compactionEvery === 0) {
      const nextSeq = ctx.log('messages').cursor.next_seq;
      if (nextSeq > ctx.hot.contextStartSeq + 2) {
        const trimSeq = nextSeq - 1;
        ctx.log('messages').trimBefore(trimSeq);
        ctx.log('messages').append({
          role: 'compaction',
          text: `Compacted through seq ${trimSeq}`,
          coversThroughSeq: trimSeq,
        });
        ctx.hot.contextStartSeq = trimSeq;
        ctx.hot.compactions += 1;
      }
    }
    if (replyPromiseId) {
      ctx.resolvePromise(replyPromiseId, { reply: finalReply });
    }
    return { reply: finalReply };
  }

  return defineActor<VibeTrack2Spec>({
    type: entityType,
    schemaVersion: 2,
    migrations: {
      1: (v1) => ({ ...v1, compactions: v1.compactions ?? 0, pendingApprovalPromiseId: null }),
    },
    initial: () => ({
      phase: 'idle',
      turnCount: 0,
      contextStartSeq: 0,
      routines: {},
      pendingApprovalPromiseId: null,
      lastReply: null,
      compactions: 0,
    }),
    handlers: {
      async userMessage(ctx, { text, replyPromiseId }) {
        return runTurn(ctx, text, replyPromiseId);
      },
      async registerRoutine(ctx, { name, everyMs, prompt }) {
        ctx.hot.routines[name] = { everyMs, prompt };
        ctx.scheduleTimer(`routine_${name}`, everyMs, 'routineDue', { name });
        return { ok: true };
      },
      async routineDue(ctx, { name }) {
        const routine = ctx.hot.routines[name];
        if (!routine) return { reply: '' };
        ctx.scheduleTimer(`routine_${name}`, routine.everyMs, 'routineDue', { name });
        return runTurn(ctx, routine.prompt);
      },
      steer: {
        mode: 'shared',
        run(ctx, { text }) {
          ctx.pushSteering(text);
          return { queued: true };
        },
      },
      cancelTurn: {
        mode: 'shared',
        run(ctx) {
          const cancelled = ctx.cancelActiveTurn();
          if (cancelled) {
            ctx.hot.phase = 'idle';
            ctx.hot.pendingApprovalPromiseId = null;
          }
          return { cancelled };
        },
      },
      status: {
        mode: 'shared',
        run(ctx) {
          return {
            phase: ctx.hot.phase,
            turnCount: ctx.hot.turnCount,
            queued: 0,
            contextStartSeq: ctx.hot.contextStartSeq,
            pendingApprovalPromiseId: ctx.hot.pendingApprovalPromiseId,
            lastReply: ctx.hot.lastReply,
            compactions: ctx.hot.compactions,
          };
        },
      },
    },
  });
}
