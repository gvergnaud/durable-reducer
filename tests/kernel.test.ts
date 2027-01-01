import assert from 'node:assert/strict';
import http from 'node:http';
import { createHash } from 'node:crypto';
import { WebSocketServer } from 'ws';
import {
  InMemoryKernel,
  NonSerializableError,
  RemoteKernelClient,
  applyHotOps,
  createHotDraft,
  type CommitFrame,
  type ServerToWorkerFrame,
  type WorkerToServerFrame,
} from '../packages/kernel-client/src/index.js';
import {
  ReducerV2Worker,
  defineAgent,
  defineEffects,
} from '../packages/durable-reducer-v2/src/index.js';

async function runTests() {
  console.log('Running kernel-client tests...');

  // 1. Draft-Proxy HotOp recording (O(mutations), zero full-state diff)
  {
    const base = {
      phase: { tag: 'idle' as string, pending: { a: 1, b: 2 } as Record<string, number> },
      turnSeq: 5,
      note: 'hello',
      queue: ['m1'],
    };
    const session = createHotDraft(base);
    session.draft.turnSeq += 1;
    session.draft.note += ' world';
    session.draft.queue.push('m2');
    delete session.draft.phase.pending['a'];
    session.draft.phase.tag = 'thinking';

    const ops = session.getOps();
    assert.deepEqual(ops, [
      { op: 'inc', path: ['turnSeq'], delta: 1 },
      { op: 'append_str', path: ['note'], suffix: ' world' },
      { op: 'push', path: ['queue'], value: 'm2' },
      { op: 'del', path: ['phase', 'pending', 'a'] },
      { op: 'set', path: ['phase', 'tag'], value: 'thinking' },
    ]);

    // Applying those HotOps to a fresh copy of `base` produces identical state!
    const replica = structuredClone(base) as Record<string, unknown>;
    applyHotOps(replica, ops);
    assert.deepEqual(replica, session.snapshot());

    // Non-serializable closure rejected immediately at runtime!
    assert.throws(() => {
      (session.draft as Record<string, unknown>).bad = () => 123;
    }, NonSerializableError);
    console.log('  [PASS] Draft-Proxy HotOp recorder & serializability guard');
  }

  // 2. InMemoryKernel: blobs, logs, trim_before, cancelScope fencing, timers, promises, fault injection
  {
    const kernel = new InMemoryKernel();
    const b1 = await kernel.putBlob('hello world payload');
    const b2 = await kernel.putBlob('hello world payload');
    assert.equal(b1.sha256, b2.sha256);
    assert.equal(await kernel.getBlobText(b1.sha256), 'hello world payload');

    interface MiniSpec {
      schemaVersion: 1;
      hot: { count: number; lastErr: string | null; scope: string | null; done: string[] };
      logs: { events: { msg: string } };
      actions: {
        start: { scope: string };
        fxOk: { result: string };
        fxErr: { error: string; attempts: number; effect_id: string };
        cancel: {};
        tick: { n: number };
      };
      updates: { get: { input: {}; output: { count: number; done: string[] } } };
      effects: { slowWork: { input: { tag: string }; output: { result: string } } };
    }

    const miniAgent = defineAgent<MiniSpec>({
      type: 'mini',
      schemaVersion: 1,
      initial: () => ({ count: 0, lastErr: null, scope: null, done: [] }),
      actions: {
        start(tx, { scope }) {
          tx.hot.scope = scope;
          tx.log('events').append({ msg: `start:${scope}` });
          tx.fx.run('slowWork', { tag: scope }, { scope, onOk: 'fxOk', onErr: 'fxErr' });
          tx.fx.timer('t1', 5_000, 'tick', { n: 42 }, { scope });
        },
        fxOk(tx, { result }) {
          tx.hot.count += 1;
          tx.hot.done.push(result);
          tx.log('events').append({ msg: `ok:${result}` });
        },
        fxErr(tx, { error }) {
          tx.hot.lastErr = error;
        },
        cancel(tx) {
          if (tx.hot.scope) {
            tx.fx.cancelScope(tx.hot.scope);
            tx.hot.scope = null;
          }
        },
        tick(tx, { n }) {
          tx.hot.count += n;
        },
      },
      updates: {
        get(tx) {
          return { count: tx.hot.count, done: [...tx.hot.done] };
        },
      },
    });

    let resolveSlow!: (v: { result: string }) => void;
    let aborted = false;
    const miniFx = defineEffects(miniAgent, {
      async slowWork({ tag }, ctx) {
        ctx.signal.addEventListener('abort', () => {
          aborted = true;
        });
        return new Promise((resolve) => {
          resolveSlow = resolve;
          if (tag === 'fast') resolve({ result: 'fast-ok' });
        });
      },
    });

    const worker = new ReducerV2Worker(kernel, { workerId: 'w1', buildId: 'b1' });
    worker.register(miniAgent, miniFx);
    await worker.start();

    // Start slow effect in scope 's1', then cancel before it resolves, then inject a late stale EffectResult!
    kernel.setFaults({ injectLateStaleEffect: true });
    await kernel.sendAction('mini', 'e1', 'start', { scope: 's1' });
    await new Promise((r) => setImmediate(r));
    await new Promise((r) => setImmediate(r));

    await kernel.sendAction('mini', 'e1', 'cancel', {});
    await kernel.drain();
    assert.equal(aborted, true, 'AbortSignal should fire on CancelEffect');
    // Also inject another explicit late stale result
    kernel.injectLateEffectResult('mini', 'e1', 'fx_e1_v1_1', 's1', true, { result: 'STALE' });
    await kernel.advanceTime(10_000); // Timer in cancelled scope 's1' must NOT fire!
    await kernel.drain();

    const state = await kernel.sendUpdate<{ count: number; done: string[] }>('mini', 'e1', 'get', {});
    assert.equal(state.count, 0, 'Cancelled scope timer & stale effect must never apply');
    assert.deepEqual(state.done, []);
    assert.ok(kernel.metrics.droppedStaleEffects >= 1, 'Kernel must track dropped stale effects');

    // Also test non-cancelled run + duplicate effect delivery fault injection!
    kernel.setFaults({ duplicateEffectResults: true });
    await kernel.sendAction('mini', 'e1', 'start', { scope: 'fast' });
    await kernel.drain();
    const state2 = await kernel.sendUpdate<{ count: number; done: string[] }>('mini', 'e1', 'get', {});
    assert.equal(state2.count, 1, 'Duplicate EffectResult must be deduplicated');
    assert.deepEqual(state2.done, ['fast-ok']);
    assert.ok(kernel.metrics.droppedDuplicateEffects >= 1);

    await worker.stop();
    console.log('  [PASS] InMemoryKernel cancelScope fencing, virtual clock timers, deduplication');
  }

  // 3. RemoteKernelClient loopback test over real HTTP + WebSocket `/v2/...` endpoints!
  {
    const blobs = new Map<string, Buffer>();
    const hotStates = new Map<string, { version: number; schema_version: number; hot_state: Record<string, unknown> }>();
    const pendingUpdates = new Map<string, (val: unknown) => void>();
    let workerWs: import('ws').WebSocket | null = null;

    const server = http.createServer((req, res) => {
      const url = new URL(req.url ?? '/', 'http://127.0.0.1');
      const chunks: Buffer[] = [];
      req.on('data', (c) => chunks.push(c));
      req.on('end', () => {
        const body = Buffer.concat(chunks);
        if (req.method === 'POST' && url.pathname === '/v2/blobs') {
          const sha256 = createHash('sha256').update(body).digest('hex');
          blobs.set(sha256, body);
          res.writeHead(200, { 'content-type': 'application/json' });
          res.end(JSON.stringify({ sha256, size: body.byteLength }));
          return;
        }
        if (req.method === 'GET' && url.pathname.startsWith('/v2/blobs/')) {
          const sha = url.pathname.slice('/v2/blobs/'.length);
          const buf = blobs.get(sha);
          if (!buf) {
            res.writeHead(404);
            res.end('not found');
            return;
          }
          res.writeHead(200, { 'content-type': 'application/octet-stream' });
          res.end(buf);
          return;
        }
        const updateMatch = url.pathname.match(/^\/v2\/entities\/([^/]+)\/([^/]+)\/updates$/);
        if (req.method === 'POST' && updateMatch) {
          const [, eType, eId] = updateMatch;
          const { kind, payload } = JSON.parse(body.toString('utf8')) as { kind: string; payload: unknown };
          const key = `${eType}/${eId}`;
          const cur = hotStates.get(key) ?? { version: 0, schema_version: 1, hot_state: {} };
          const updId = 'upd_remote_1';
          pendingUpdates.set(updId, (out) => {
            res.writeHead(200, { 'content-type': 'application/json' });
            res.end(JSON.stringify(out));
          });
          const activate: ServerToWorkerFrame = {
            type: 'Activate',
            entity_key: key,
            fence_token: 1,
            version: cur.version,
            schema_version: cur.schema_version,
            hot_state: cur.hot_state,
            log_cursors: {},
            cancelled_scopes: [],
            inbox: [{ seq: 1, action: { type: kind, payload }, update_id: updId, source: { kind: 'client' } }] as unknown as ServerToWorkerFrame['type'] extends never ? never : any,
          };
          workerWs?.send(JSON.stringify(activate));
          return;
        }
        res.writeHead(404);
        res.end('unknown');
      });
    });

    const wss = new WebSocketServer({ server, path: '/v2/worker/stream' });
    wss.on('connection', (ws) => {
      workerWs = ws;
      ws.on('message', (raw) => {
        const frame = JSON.parse(raw.toString()) as WorkerToServerFrame;
        if (frame.type === 'Commit') {
          const c = frame as CommitFrame;
          const cur = hotStates.get(c.entity_key) ?? { version: 0, schema_version: c.schema_version, hot_state: {} };
          applyHotOps(cur.hot_state, c.hot_ops);
          cur.version += 1;
          hotStates.set(c.entity_key, cur);
          ws.send(
            JSON.stringify({
              type: 'CommitAck',
              request_id: c.request_id,
              entity_key: c.entity_key,
              version: cur.version,
              lsn: cur.version,
              log_cursors: {},
            } satisfies ServerToWorkerFrame),
          );
          for (const r of c.replies) {
            pendingUpdates.get(r.update_id)?.(r.payload);
            pendingUpdates.delete(r.update_id);
          }
        }
      });
    });

    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
    const port = (server.address() as { port: number }).port;
    const remote = new RemoteKernelClient({ baseUrl: `http://127.0.0.1:${port}` });

    // Blob round-trip over HTTP
    const ref = await remote.putBlob('remote-blob-bytes');
    assert.equal(await remote.getBlobText(ref.sha256), 'remote-blob-bytes');

    // Run real Track 1 ReducerV2Worker over WS /v2/worker/stream + HTTP /v2/entities/.../updates!
    interface EchoSpec {
      schemaVersion: 1;
      hot: { calls: number };
      logs: Record<string, never>;
      actions: Record<string, never>;
      updates: { ping: { input: { msg: string }; output: { pong: string; calls: number } } };
      effects: Record<string, never>;
    }
    const echoAgent = defineAgent<EchoSpec>({
      type: 'echo',
      schemaVersion: 1,
      initial: () => ({ calls: 0 }),
      actions: {},
      updates: {
        ping(tx, { msg }) {
          tx.hot.calls += 1;
          return { pong: `echo:${msg}`, calls: tx.hot.calls };
        },
      },
    });
    const worker = new ReducerV2Worker(remote, { workerId: 'rw1', buildId: 'b1' });
    worker.register(echoAgent);
    await worker.start();

    const resp = await remote.sendUpdate<{ pong: string; calls: number }>('echo', 'e1', 'ping', { msg: 'v2' });
    assert.deepEqual(resp, { pong: 'echo:v2', calls: 1 });

    await worker.stop();
    wss.close();
    server.close();
    console.log('  [PASS] RemoteKernelClient live HTTP + WebSocket /v2/worker/stream loopback');
  }

  console.log('All kernel-client tests PASSED!');
}

runTests().catch((err) => {
  console.error(err);
  process.exit(1);
});
