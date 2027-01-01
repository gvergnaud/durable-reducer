import type { BlobRef } from '../../packages/kernel-client/src/index.js';

export interface ToolCall {
  id: string;
  name: 'search' | 'read_file' | 'send_email' | 'delegate_subagent' | 'big_output' | 'slow_tool';
  args: Record<string, string>;
}

export interface ToolResult {
  callId: string;
  toolName: string;
  summary: string;
  outputBlob?: BlobRef;
  denied?: boolean;
  error?: string;
}

export interface LlmResponse {
  reply?: string;
  toolCalls?: ToolCall[];
}

export interface ChatMessage {
  role: 'user' | 'assistant' | 'tool' | 'compaction' | 'steer';
  text: string;
  outputBlob?: BlobRef;
  coversThroughSeq?: number;
}

export interface ApprovalDecision {
  approved: boolean;
  reason?: string;
}

export interface RoutineConfig {
  everyMs: number;
  prompt: string;
}

export interface AgentStatus {
  phase: string;
  turnCount: number;
  queued: number;
  contextStartSeq: number;
  pendingApprovalPromiseId: string | null;
  lastReply: string | null;
  compactions: number;
}

export const APPROVAL_TIMEOUT_MS = 86_400_000; // 24 hours
export const BLOB_THRESHOLD_BYTES = 16_384; // 16 KB
export const COMPACTION_EVERY_TURNS = 5; // Configurable override via driver/spec

/**
 * Deterministic mock LLM & Tool Driver shared by Track 1, Track 2, and Track 3a
 * so all 3 frontends run the exact same scenarios, fault injections, and benchmarks.
 */
export interface MockDriverOptions {
  /** Number of tool calls per turn in benchmark mode (default uses scripted prompts) */
  benchToolCallsPerTurn?: number;
  /** Size in bytes of tool output in benchmark mode (e.g. 20_480 for 20 KB) */
  benchToolOutputBytes?: number;
  /** Number of tokens streamed per LLM call */
  streamTokens?: number;
  /** Optional gate to pause a specific tool call in-flight (for deterministic mid-turn steer/cancel tests) */
  onToolStart?: (call: ToolCall, signal: AbortSignal) => Promise<void> | void;
}

export class MockAgentDriver {
  llmCalls = 0;
  toolCalls = 0;
  abortedTools = 0;
  readonly opts: MockDriverOptions;
  private benchPayload: string;

  constructor(opts?: MockDriverOptions) {
    this.opts = opts ?? {};
    const size = this.opts.benchToolOutputBytes ?? 20_480;
    this.benchPayload = 'X'.repeat(size);
  }

  async callLlm(
    messages: ReadonlyArray<{ seq: number; payload: ChatMessage }>,
    opts: {
      turnId: string;
      step: number;
      signal: AbortSignal;
      emitToken: (delta: string) => void;
    },
  ): Promise<LlmResponse> {
    this.llmCalls += 1;
    const tokenCount = this.opts.streamTokens ?? 3;

    // Benchmark mode: deterministic 1 tool-round (N parallel tools) -> final reply
    if (this.opts.benchToolCallsPerTurn !== undefined) {
      if (opts.step === 0 && this.opts.benchToolCallsPerTurn > 0) {
        const calls: ToolCall[] = [];
        for (let i = 0; i < this.opts.benchToolCallsPerTurn; i++) {
          calls.push({ id: `${opts.turnId}_tc_${i}`, name: 'big_output', args: { idx: String(i) } });
        }
        return { toolCalls: calls };
      }
      for (let t = 0; t < tokenCount; t++) {
        opts.emitToken(`tok${t} `);
      }
      return { reply: `Bench reply for ${opts.turnId}` };
    }

    // Scripted E2E scenario mode: inspect latest user/steer/tool messages
    const lastUser = [...messages].reverse().find((m) => m.payload.role === 'user')?.payload.text ?? '';
    const steerMsgs = messages.filter((m) => m.payload.role === 'steer').map((m) => m.payload.text);
    const toolMsgsInTurn = messages.filter((m) => m.payload.role === 'tool');

    if (opts.step === 0) {
      if (lastUser.includes('PARALLEL_TOOLS')) {
        return {
          toolCalls: [
            { id: `${opts.turnId}_c1`, name: 'search', args: { q: 'durable-reducer' } },
            { id: `${opts.turnId}_c2`, name: 'big_output', args: { file: 'report.txt' } },
          ],
        };
      }
      if (lastUser.includes('APPROVAL_EMAIL')) {
        return {
          toolCalls: [
            { id: `${opts.turnId}_email`, name: 'send_email', args: { to: 'bob@mistral.ai', body: 'Ship it' } },
          ],
        };
      }
      if (lastUser.includes('STEER_TEST')) {
        return {
          toolCalls: [{ id: `${opts.turnId}_slow`, name: 'slow_tool', args: { tag: 'steer' } }],
        };
      }
      if (lastUser.includes('CANCEL_TEST')) {
        return {
          toolCalls: [
            { id: `${opts.turnId}_slow1`, name: 'slow_tool', args: { tag: 'cancel1' } },
            { id: `${opts.turnId}_slow2`, name: 'slow_tool', args: { tag: 'cancel2' } },
          ],
        };
      }
      if (lastUser.includes('SUBAGENT_TEST')) {
        return {
          toolCalls: [
            { id: `${opts.turnId}_sub`, name: 'delegate_subagent', args: { childId: `child-${opts.turnId}`, task: 'SUBAGENT_CHILD_LEVEL2' } },
          ],
        };
      }
      if (lastUser.includes('SUBAGENT_CHILD_LEVEL2')) {
        return {
          toolCalls: [
            { id: `${opts.turnId}_grandchild`, name: 'delegate_subagent', args: { childId: `grandchild-${opts.turnId}`, task: 'LEAF_TASK' } },
          ],
        };
      }
      if (lastUser.includes('LEAF_TASK')) {
        opts.emitToken('leaf-ok');
        return { reply: 'Leaf subagent completed!' };
      }
    }

    // Step >= 1 or simple prompt -> stream tokens and return final reply!
    const tokens = ['Done', ': ', lastUser.slice(0, 24)];
    for (const tok of tokens) {
      opts.emitToken(tok);
    }
    const steerNote = steerMsgs.length > 0 ? ` [steered: ${steerMsgs.join('|')}]` : '';
    const lastTool = toolMsgsInTurn[toolMsgsInTurn.length - 1]?.payload.text ?? '';
    const toolNote = lastTool ? ` [lastTool: ${lastTool.slice(0, 200)}]` : '';
    return { reply: `Completed(${lastUser})${steerNote}${toolNote}` };
  }

  async executeTool(
    call: ToolCall,
    ctx: {
      idempotencyKey: string;
      signal: AbortSignal;
      putBlob: (data: string) => Promise<BlobRef>;
    },
  ): Promise<ToolResult> {
    this.toolCalls += 1;
    const onAbort = () => {
      this.abortedTools += 1;
    };
    ctx.signal.addEventListener('abort', onAbort, { once: true });

    try {
      if (this.opts.onToolStart) {
        await this.opts.onToolStart(call, ctx.signal);
      }
      if (ctx.signal.aborted) {
        throw new Error('Tool aborted');
      }

      if (call.name === 'big_output') {
        const raw = this.benchPayload;
        const outputBlob = raw.length >= BLOB_THRESHOLD_BYTES ? await ctx.putBlob(raw) : undefined;
        return {
          callId: call.id,
          toolName: call.name,
          summary: `big_output(${raw.length}B)`,
          outputBlob,
        };
      }

      if (call.name === 'send_email') {
        return {
          callId: call.id,
          toolName: call.name,
          summary: `Email sent to ${call.args.to ?? 'unknown'}`,
        };
      }

      return {
        callId: call.id,
        toolName: call.name,
        summary: `tool:${call.name}(${JSON.stringify(call.args)})`,
      };
    } finally {
      ctx.signal.removeEventListener('abort', onAbort);
    }
  }
}
