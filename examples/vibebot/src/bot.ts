// A Vibebot-like bot as a durable reducer. Today a Vibebot bot is a Temporal
// workflow holding BotState; here the same logic is a pure reducer: user
// messages and routines come in as actions, the LLM and tools are effects,
// approvals and status reads are updates.

import { defineEffects, defineEntity, type EffectFailure, type Fx as EntityFx } from 'durable-reducer';

export interface Message {
  role: 'user' | 'assistant' | 'tool' | 'system';
  text: string;
}

export interface ToolCall {
  tool: 'get_weather' | 'send_email';
  args: Record<string, string>;
}

export interface BotState {
  status: 'idle' | 'thinking' | 'running_tool' | 'awaiting_approval';
  turn: number;
  conversation: Message[];
  /** Messages that arrived while a turn was running. */
  queue: string[];
  pendingApproval: ToolCall | null;
  routines: Record<string, { everyMs: number; prompt: string; runs: number }>;
  posted: number;
}

type LlmInput = { turn: number; conversation: Message[] };
type LlmOutput = { turn: number; text: string } | { turn: number; toolCall: ToolCall };
type ToolInput = { turn: number; call: ToolCall };

export interface BotSpec {
  state: BotState;
  actions: {
    userMessage: { text: string };
    llmReplied: LlmOutput;
    llmFailed: EffectFailure<LlmInput>;
    toolDone: { turn: number; tool: string; output: string };
    toolFailed: EffectFailure<ToolInput>;
    routineDue: { name: string };
    posted: { messageId: string };
  };
  updates: {
    status: { input: {}; output: { status: BotState['status']; turn: number; messages: number; queued: number } };
    transcript: { input: {}; output: Message[] };
    approve: { input: { approved: boolean }; output: { resumed: boolean } };
    scheduleRoutine: { input: { name: string; everyMs: number; prompt: string }; output: { scheduled: string } };
    cancelRoutine: { input: { name: string }; output: { cancelled: boolean } };
  };
  effects: {
    callLlm: { input: LlmInput; output: LlmOutput };
    runTool: { input: ToolInput; output: { turn: number; tool: string; output: string } };
    postMessage: { input: { text: string }; output: { messageId: string } };
  };
}

const NEEDS_APPROVAL: ToolCall['tool'][] = ['send_email'];

type Fx = EntityFx<BotSpec>;

/** Start a turn on `text`, or queue it if a turn is running. */
function startOrQueue(s: BotState, text: string, fx: Fx, role: Message['role'] = 'user'): BotState {
  if (s.status !== 'idle') return { ...s, queue: [...s.queue, text] };
  const conversation = [...s.conversation, { role, text }];
  const turn = s.turn + 1;
  fx.run('callLlm', { turn, conversation }, { onOk: 'llmReplied', onErr: 'llmFailed', timeoutMs: 3_000 });
  return { ...s, status: 'thinking', turn, conversation };
}

function finishTurn(s: BotState, fx: Fx): BotState {
  const [next, ...rest] = s.queue;
  const idle: BotState = { ...s, status: 'idle', pendingApproval: null, queue: rest };
  return next === undefined ? idle : startOrQueue(idle, next, fx);
}

function runTool(s: BotState, call: ToolCall, fx: Fx): BotState {
  fx.run('runTool', { turn: s.turn, call }, { onOk: 'toolDone', onErr: 'toolFailed', retry: { maxAttempts: 3 } });
  return { ...s, status: 'running_tool', pendingApproval: null };
}

export const bot = defineEntity<BotSpec>({
  type: 'bot',
  initial: () => ({
    status: 'idle',
    turn: 0,
    conversation: [],
    queue: [],
    pendingApproval: null,
    routines: {},
    posted: 0,
  }),
  actions: {
    userMessage: (s, { text }, fx) => startOrQueue(s, text, fx),

    llmReplied: (s, reply, fx) => {
      if (reply.turn !== s.turn || s.status !== 'thinking') return s; // a stale result
      if ('text' in reply) {
        fx.run('postMessage', { text: reply.text }, { onOk: 'posted' });
        return finishTurn({ ...s, conversation: [...s.conversation, { role: 'assistant', text: reply.text }] }, fx);
      }
      if (NEEDS_APPROVAL.includes(reply.toolCall.tool)) {
        fx.run('postMessage', { text: `May I run ${reply.toolCall.tool}(${JSON.stringify(reply.toolCall.args)})?` });
        return { ...s, status: 'awaiting_approval', pendingApproval: reply.toolCall };
      }
      return runTool(s, reply.toolCall, fx);
    },

    llmFailed: (s, failure, fx) => {
      if (failure.input.turn !== s.turn) return s;
      const text = `Sorry, the model failed after ${failure.attempts} attempts.`;
      return finishTurn({ ...s, conversation: [...s.conversation, { role: 'system', text }] }, fx);
    },

    toolDone: (s, done, fx) => {
      if (done.turn !== s.turn || s.status !== 'running_tool') return s;
      const conversation = [...s.conversation, { role: 'tool' as const, text: `${done.tool}: ${done.output}` }];
      fx.run('callLlm', { turn: s.turn, conversation }, { onOk: 'llmReplied', onErr: 'llmFailed' });
      return { ...s, status: 'thinking', conversation };
    },

    toolFailed: (s, failure, fx) => {
      if (failure.input.turn !== s.turn) return s;
      const conversation = [...s.conversation, { role: 'tool' as const, text: `${failure.input.call.tool} failed: ${failure.error}` }];
      fx.run('callLlm', { turn: s.turn, conversation }, { onOk: 'llmReplied', onErr: 'llmFailed' });
      return { ...s, status: 'thinking', conversation };
    },

    routineDue: (s, { name }, fx) => {
      const routine = s.routines[name];
      if (!routine) return s;
      fx.after(`routine:${name}`, routine.everyMs, 'routineDue', { name });
      const routines = { ...s.routines, [name]: { ...routine, runs: routine.runs + 1 } };
      return startOrQueue({ ...s, routines }, `[routine ${name}] ${routine.prompt}`, fx);
    },

    posted: (s) => ({ ...s, posted: s.posted + 1 }),
  },
  updates: {
    status: (s) => [s, { status: s.status, turn: s.turn, messages: s.conversation.length, queued: s.queue.length }],
    transcript: (s) => [s, s.conversation],

    approve: (s, { approved }, fx) => {
      if (s.status !== 'awaiting_approval' || !s.pendingApproval) throw new Error('nothing to approve');
      if (approved) return [runTool(s, s.pendingApproval, fx), { resumed: true }];
      const conversation = [...s.conversation, { role: 'system' as const, text: 'The user denied the tool call.' }];
      return [finishTurn({ ...s, conversation }, fx), { resumed: false }];
    },

    scheduleRoutine: (s, { name, everyMs, prompt }, fx) => {
      fx.after(`routine:${name}`, everyMs, 'routineDue', { name });
      return [{ ...s, routines: { ...s.routines, [name]: { everyMs, prompt, runs: 0 } } }, { scheduled: name }];
    },

    cancelRoutine: (s, { name }, fx) => {
      fx.cancel(`routine:${name}`);
      const { [name]: removed, ...routines } = s.routines;
      return [{ ...s, routines }, { cancelled: removed !== undefined }];
    },
  },
});

// --- effects: a fake LLM, fake tools, a fake chat ---------------------------------

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
export const LLM_LATENCY_MS = Number(process.env.LLM_LATENCY_MS ?? 300);

/** Every side effect seen, keyed by idempotency key, so a demo can count them. */
export const sideEffects: { key: string; kind: string }[] = [];

export const botEffects = defineEffects(bot, {
  callLlm: async ({ turn, conversation }): Promise<LlmOutput> => {
    await sleep(LLM_LATENCY_MS);
    const last = conversation[conversation.length - 1]!;
    if (last.role === 'tool' || last.role === 'system') return { turn, text: `Done. (${last.text})` };
    if (/weather/i.test(last.text)) return { turn, toolCall: { tool: 'get_weather', args: { city: 'Paris' } } };
    if (/email/i.test(last.text)) return { turn, toolCall: { tool: 'send_email', args: { to: 'bastien@example.com' } } };
    return { turn, text: `You said: ${last.text}` };
  },
  runTool: async ({ turn, call }, ctx) => {
    sideEffects.push({ key: ctx.idempotencyKey, kind: call.tool });
    await sleep(50);
    const output = call.tool === 'get_weather' ? '12°C, light rain' : `sent (idempotency key ${ctx.idempotencyKey})`;
    return { turn, tool: call.tool, output };
  },
  postMessage: async ({ text }, ctx) => {
    sideEffects.push({ key: ctx.idempotencyKey, kind: 'post' });
    return { messageId: `${ctx.idempotencyKey}:${text.length}` };
  },
});
