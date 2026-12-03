// A worker process for the bot: reducer + effects. SIGTERM stops it
// gracefully (it hands in snapshots); SIGKILL is the crash case.

import { appendFileSync } from 'node:fs';
import { Worker } from 'durable-reducer';
import { bot, botEffects, sideEffects } from './bot.js';

const url = process.env.DURABLE_URL ?? 'http://127.0.0.1:7233';
const log = process.env.SIDE_EFFECTS_LOG;

// Record every side effect as it happens (sync, so a SIGKILL right after
// still leaves it on disk): the demo counts executions per idempotency key.
const push = sideEffects.push.bind(sideEffects);
sideEffects.push = (...items) => {
  if (log) for (const i of items) appendFileSync(log, `${JSON.stringify({ ...i, worker: process.env.WORKER_NAME })}\n`);
  return push(...items);
};

const worker = new Worker({
  url,
  name: process.env.WORKER_NAME,
  entities: [bot],
  effects: [botEffects],
  pollWaitMs: 500,
}).start();

process.on('SIGTERM', async () => {
  await worker.stop();
  console.log(`${worker.name} stopped: ${JSON.stringify(worker.stats)}`);
  process.exit(0);
});
console.log(`${worker.name} polling ${url}`);
