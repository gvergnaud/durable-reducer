// The Vibebot demo, and a process-level crash test. The server binary and
// the workers are separate processes; the demo SIGKILLs a worker in the
// middle of an LLM call and the server in the middle of a tool call, then
// checks that the conversation came out whole, in order, and that every side
// effect kept one idempotency key.
//
//   cargo build --release -p durable-server
//   (cd ../../packages/durable-reducer && npm run all)
//   pnpm build && pnpm demo

import { spawn, type ChildProcess } from 'node:child_process';
import { existsSync, readFileSync, rmSync, mkdirSync } from 'node:fs';
import { createServer } from 'node:net';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import assert from 'node:assert/strict';
import { Client } from 'durable-reducer';
import { bot, type BotState } from './bot.js';

const here = fileURLToPath(new URL('.', import.meta.url));
const root = join(here, '..', '..', '..');
const serverBin = join(root, 'target', 'release', 'durable-server');
const dataDir = join(here, '..', '.data');
const effectsLog = join(dataDir, 'side-effects.jsonl');
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const t0 = Date.now();
const say = (m: string) => console.log(`${String(Date.now() - t0).padStart(6)} ms  ${m}`);

async function freePort(): Promise<number> {
  return new Promise((resolve) => {
    const s = createServer().listen(0, '127.0.0.1', () => {
      const port = (s.address() as { port: number }).port;
      s.close(() => resolve(port));
    });
  });
}

function startServer(port: number): ChildProcess {
  return spawn(serverBin, ['--data-dir', join(dataDir, 'server'), '--port', String(port), '--snapshot-every', '8', '--lease-ttl-ms', '3000'], {
    stdio: ['ignore', 'ignore', 'inherit'],
    env: { ...process.env, RUST_LOG: 'warn' },
  });
}

function startWorker(url: string, name: string): ChildProcess {
  return spawn(process.execPath, [join(here, 'worker-main.js')], {
    stdio: ['ignore', 'ignore', 'inherit'],
    env: { ...process.env, DURABLE_URL: url, WORKER_NAME: name, SIDE_EFFECTS_LOG: effectsLog },
  });
}

async function kill9(p: ChildProcess) {
  const exited = new Promise((r) => p.once('exit', r));
  p.kill('SIGKILL');
  await exited;
}

async function main() {
  if (!existsSync(serverBin)) throw new Error(`build the server first: cargo build --release -p durable-server`);
  rmSync(dataDir, { recursive: true, force: true });
  mkdirSync(dataDir, { recursive: true });
  const port = await freePort();
  const url = `http://127.0.0.1:${port}`;
  let server = startServer(port);
  let worker = startWorker(url, 'worker-a');
  const client = new Client(url, { retryForMs: 30_000 });
  const me = client.entity(bot, 'gabriel');

  const waitFor = async (what: string, ok: (s: { status: BotState['status']; queued: number; messages: number }) => boolean) => {
    const deadline = Date.now() + 30_000;
    for (;;) {
      const s = await me.update('status', {});
      if (ok(s)) return s;
      if (Date.now() > deadline) throw new Error(`timed out waiting for ${what}: ${JSON.stringify(s)}`);
      await sleep(100);
    }
  };

  await me.send('userMessage', { text: 'hello' });
  say('sent "hello"');
  await waitFor('first reply', (s) => s.status === 'idle' && s.messages === 2);
  say('bot replied');

  await me.send('userMessage', { text: "what's the weather in Paris?" });
  await me.send('userMessage', { text: 'then send an email to Bastien about it' });
  say('sent two messages; the second one queues behind the first turn');
  await sleep(120); // the LLM call (300 ms) is in flight on worker-a
  await kill9(worker);
  say('kill -9 worker-a in the middle of the LLM call');
  worker = startWorker(url, 'worker-b');
  say('started worker-b: it rehydrates the bot; the LLM effect times out and runs again');

  await waitFor('the tool call', (s) => s.status === 'running_tool' || s.messages >= 5);
  await kill9(server);
  say('kill -9 the server while the weather tool runs');
  await sleep(200);
  server = startServer(port);
  say('restarted the server: it recovers from its log');

  const pending = await waitFor('the approval request', (s) => s.status === 'awaiting_approval');
  say(`bot asks to approve send_email (status ${pending.status})`);
  const approval = await me.update('approve', { approved: true }, { updateId: 'approve-email-1' });
  const again = await me.update('approve', { approved: true }, { updateId: 'approve-email-1' });
  assert.deepEqual(again, approval, 'the same update id returns the same result');
  say(`approved (an update, sent twice with one id: ran once, result ${JSON.stringify(approval)})`);
  await waitFor('the end of the turn', (s) => s.status === 'idle' && s.queued === 0);

  await me.update('scheduleRoutine', { name: 'digest', everyMs: 400, prompt: 'post the daily digest' });
  say('scheduled a routine every 400 ms (a durable timer)');
  await sleep(1_000);
  await me.update('cancelRoutine', { name: 'digest' });
  await waitFor('the routines to settle', (s) => s.status === 'idle' && s.queued === 0);
  say('cancelled the routine');

  const transcript = await me.update('transcript', {});
  console.log('\ntranscript');
  for (const m of transcript) console.log(`  ${m.role.padEnd(9)} ${m.text}`);

  // --- checks --------------------------------------------------------------
  const texts = transcript.map((m) => `${m.role}: ${m.text}`);
  const at = (needle: string) => {
    const i = texts.findIndex((t) => t.includes(needle));
    assert.ok(i >= 0, `missing "${needle}"`);
    return i;
  };
  assert.ok(at('user: hello') < at('assistant: You said: hello'));
  assert.ok(at('assistant: You said: hello') < at("user: what's the weather"));
  assert.ok(at("user: what's the weather") < at('tool: get_weather: 12°C'));
  assert.ok(at('tool: get_weather') < at('user: then send an email'));
  assert.ok(at('user: then send an email') < at('tool: send_email: sent'));
  assert.ok(texts.filter((t) => t.startsWith('user: [routine digest]')).length >= 2, 'the routine ran');
  for (const needle of ['user: hello', "user: what's the weather", 'user: then send an email']) {
    assert.equal(texts.filter((t) => t === texts[at(needle)]).length, 1, `"${needle}" appears once`);
  }

  const effects = readFileSync(effectsLog, 'utf8').trim().split('\n').map((l) => JSON.parse(l) as { key: string; kind: string });
  const emails = effects.filter((e) => e.kind === 'send_email');
  const emailKeys = new Set(emails.map((e) => e.key));
  assert.equal(emailKeys.size, 1, 'one email, one idempotency key');
  const weatherKeys = new Set(effects.filter((e) => e.kind === 'get_weather').map((e) => e.key));
  console.log(
    `\nside effects: ${effects.length} executions; send_email ran ${emails.length}x under 1 key, ` +
      `get_weather under ${weatherKeys.size} key(s) (at least once; a provider dedupes on the key)`,
  );

  const journal = await me.journal();
  const view = await me.inspect();
  console.log(`entity: version ${view?.version}, log since snapshot ${view?.log_len}, journal ${journal.length} entries`);

  worker.kill('SIGTERM');
  await new Promise((r) => worker.once('exit', r));
  server.kill('SIGINT');
  await new Promise((r) => server.once('exit', r));
  rmSync(dataDir, { recursive: true, force: true });
  say('ok: conversation whole and in order after a worker kill -9 and a server kill -9');
}

main().catch((e) => {
  console.error(e);
  process.exit(1);
});
