# Partitioned Durable Kernel v2

Kernel v2 extends `durable-reducer` so long-lived entities (such as AI agent sessions with megabytes of history and tool outputs) stay fast to wake, cheap to write, and safe to stream and upgrade without changing v1 compatibility.

## Why v2

In v1, an entity's entire state is stored as one JSON document. When a session grows to 10-20 MB of messages and tool outputs, every cold wake reads the full row, every turn rewrites a large snapshot, and streaming tokens through durable actions competes with durable commits.

v2 splits entity state into three storage planes and replaces polling with a single multiplexed WebSocket per worker.

## Architecture

### 1. Partitioned Storage (`hot`, `logs`, `blobs`)

| Plane | Postgres table | Purpose |
|---|---|---|
| **Hot state** | `durable_v2_entities` | Small control state encoded in CBOR, updated via `HotOp[]` deltas (`Set`, `Delete`, `Increment`, `Merge`, `Replace`). Always small (< 1 KB typical), so cold wake is O(1). |
| **Named append logs** | `durable_v2_entity_logs` | Indexed append-only streams (`messages`, `events`, `__turn_journal`, ...) with cursor reads (`after_seq`, `limit`) and prefix compaction (`trim_before`). |
| **Content-addressed blobs** | `durable_v2_blobs` | Large immutable payloads (tool outputs, files, attachments) keyed by SHA-256 and referenced by `{ sha256, size }` from `hot` or `logs`. |

### 2. Multiplexed Worker Stream & Instant Failover

Workers connect once over WebSocket (`GET /v2/worker/stream`) and multiplex activations, heartbeats, commits, and effect results across all entities on that socket.

- **Instant lease revocation:** When a worker's WebSocket closes (e.g. `SIGKILL`), the server revokes its active leases immediately instead of waiting for a 30-second lease timeout.
- **Scope cancellation fencing:** `cancelScope(scope)` increments a generation counter in the kernel; any late effect result from an older generation is dropped automatically.
- **Build routing & `pinned_build`:** Entities can pin themselves to a worker `build_id` mid-turn so rolling deploys let in-flight turns drain on old workers while new or idle sessions wake on new workers and run schema migrations.

### 3. Decoupled Ephemeral Stream Plane

Token deltas and progress chunks flow over a lock-free in-memory broadcast plane (`POST /v2/streams/.../publish`, `GET /v2/streams/.../subscribe`). Streaming never touches Postgres or the durable commit path.

## Dual TypeScript Frontends

Both frontends share `@durable-reducer/kernel-client` (`packages/kernel-client`), which provides the v2 wire types, `InMemoryKernel` (for fast deterministic tests), and `RemoteKernelClient` (HTTP + multiplexed WS against `durable-server`).

### Reducer 2.0 (`packages/durable-reducer-v2`)

Explicit state transitions with zero replay. Every effect requires typed `onOk` and `onErr` handlers, and state types are checked for serializability at compile time. Best for core harnesses and strict compile-time contracts.

```ts
import { defineAgent } from './packages/durable-reducer-v2/src/index.js';

export const agent = defineAgent({
  type: 'agent',
  schemaVersion: 2,
  initial: () => ({ phase: 'idle' as const, turnCount: 0 }),
  migrations: { 1: (s) => ({ ...s, turnCount: s.turnCount ?? 0 }) },
  actions: {
    userMessage(tx, msg: { text: string }) {
      tx.log('messages').append({ role: 'user', text: msg.text });
      tx.hot.phase = 'thinking';
      tx.fx.run('callLlm', { text: msg.text }, {
        scope: 'turn',
        onOk: 'llmDone',
        onErr: 'llmFailed',
      });
    },
    cancel(tx) {
      tx.fx.cancelScope('turn');
      tx.hot.phase = 'idle';
    },
  },
  updates: {
    status: (tx) => ({ phase: tx.hot.phase, turnCount: tx.hot.turnCount }),
  },
});
```

### Turn Micro-Journal (`packages/durable-reducer-actor`)

Imperative `async/await` handlers using `ctx.step()` and `ctx.waitPromise()`. Step results are appended to a turn-scoped `__turn_journal` log and trimmed back to zero when the turn completes, so replay is bounded to the current turn only. Mid-turn entities automatically pin to the worker's `buildId`.

```ts
import { defineActor } from './packages/durable-reducer-actor/src/index.js';

export const actor = defineActor({
  type: 'agent-actor',
  buildId: 'v2',
  schemaVersion: 2,
  initial: () => ({ phase: 'idle' as const, turnCount: 0 }),
  handlers: {
    async userMessage(ctx, msg: { text: string }) {
      ctx.log('messages').append({ role: 'user', text: msg.text });
      const plan = await ctx.step('callLlm', () => callLlm(msg.text));
      const blobs = await Promise.all(
        plan.tools.map((t, i) => ctx.step(`tool:${i}`, () => runToolToBlob(t))),
      );
      ctx.hot.turnCount += 1;
      return { blobs };
    },
  },
  shared: {
    status: (ctx) => ({ phase: ctx.hot.phase, turnCount: ctx.hot.turnCount }),
  },
});
```

## Verified PostgreSQL 17 Benchmarks

Measured against local PostgreSQL 17.12 (`synchronous_commit = on`) with release-mode `durable-server`:

| Workload / Metric | v1 Baseline | Kernel v2 | Gain |
|---|---:|---:|---:|
| Cold wake p50 / p95 (20 MB session) | 346.7 / 685.0 ms | **2.3 / 17.8 ms** | **151x faster p50** |
| Server RSS on 20 MB cold wake | 343.2 MB | **11.7 MB** | **29.5x lower** |
| Non-blob WAL written / turn (1,000 turns) | 172.4 KB/turn | **2.84 KB/turn** | **60.6x smaller** |
| 1,000-session thundering herd wall time | 4,317 ms | **499 ms** | **8.6x faster** |
| Durable commit p99 delta at 10k tokens/s | +19.3% | **-26.6%** | **Zero interference** |
| Worker crash failover (30 s lease TTL) | ~30,000 ms | **0.80 ms p50** (kernel) / **59-89 ms** (OS `SIGKILL`) | **~37,500x faster** |

### Reducer 2.0 vs. Turn Micro-Journal (300 Live Turns on Postgres 17)

Both TypeScript frontends ran the same agent workload (2 parallel tool calls/turn, 20 KB tool outputs offloaded to blobs, compaction every 100 turns):

- **Commits / turn:** 5.0 vs. 5.0 (`1.00x`)
- **PG WAL written / turn:** 5,569 B vs. 5,553 B (`1.00x`)
- **PG non-blob relation size:** 1.84 MB vs. 2.12 MB (`1.16x`)
- **Turn p50 latency:** 87.9 ms vs. 72.9 ms (`0.83x`)
- **Live deploy + `SIGKILL` chaos:** 16/16 schema `v1 -> v2` migrations, 5/5 pinned mid-turn drains, 0 lost or duplicated turns.

## Running v2 Tests

```sh
# Rust workspace (unit, simulation, and v2 server tests)
cargo test --release --workspace

# TypeScript typecheck, kernel, E2E, and bug-injection suites
npm ci
npm run typecheck
npm test

# Live E2E against a running durable-server (default http://127.0.0.1:7233)
npm run test:live
```
