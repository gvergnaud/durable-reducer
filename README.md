# durable-reducer

A durable state container, as an alternative to Temporal workflows. Each entity
is a reducer:

```
(state, action) -> (state', effects[])
```

A Rust server stores entities durably (its own write-ahead log, fsync before
every reply) and schedules them; workers run the reducer and the effects, like
Temporal's server/worker split. Inputs are **actions** (fire and forget, like
signals) and **updates** (request/response, the result comes back once the
transition is durable). Outputs are **effects**: a worker runs them, and their
results come back as actions. The state stays in the worker's memory; it is
serialized only for snapshots. No event history that grows, no full replay, no
continue-as-new, no 2 MB payload limit.

Design, guarantees and trade-offs: [docs/design.md](docs/design.md).
Partitioned Kernel v2 and dual TypeScript SDKs: [docs/v2-partitioned-kernel.md](docs/v2-partitioned-kernel.md).

## The TypeScript API

Describe the entity once; handlers, effect routing, client calls and update
results are all checked against it.

```ts
import { defineEntity, defineEffects, Worker, Client, type EffectFailure } from 'durable-reducer';

interface CounterSpec {
  state: { count: number; savedAt: string[] };
  actions: {
    add: { n: number };
    saved: { at: string };
    saveFailed: EffectFailure<{ count: number }>;
  };
  updates: { get: { input: {}; output: number } };
  effects: { save: { input: { count: number }; output: { at: string } } };
}

export const counter = defineEntity<CounterSpec>({
  type: 'counter',
  initial: () => ({ count: 0, savedAt: [] }),
  actions: {                                // one handler per action, or it does not compile
    add: (s, { n }, fx) => {
      // onOk must name an action whose payload accepts the effect's output
      fx.run('save', { count: s.count + n }, { onOk: 'saved', onErr: 'saveFailed' });
      fx.after('reminder', 60_000, 'add', { n: 0 }); // a durable timer
      return { ...s, count: s.count + n };
    },
    saved: (s, { at }) => ({ ...s, savedAt: [...s.savedAt, at] }),
    saveFailed: (s) => s,
  },
  updates: {
    get: (s) => [s, s.count],              // [new state, result]
  },
});

export const counterEffects = defineEffects(counter, {
  save: async ({ count }, ctx) => ({ at: await store(count, ctx.idempotencyKey) }),
});

new Worker({ url, entities: [counter], effects: [counterEffects] }).start();

const c = new Client(url).entity(counter, 'c1');
await c.send('add', { n: 2 });
const n: number = await c.update('get', {});
```

## Python: reducers, effects and a client

The same model in Python, through a PyO3 binding over the same Rust client
(transport, retries while the server restarts, idempotency keys; the GIL is
released while it waits). Calling a declared action, update or effect builds a
typed message, so mypy and pyright check every payload and the routing of
effect results:

```python
from typing import TypedDict
from durable_reducer import Client, EffectContext, EffectFailure, Entity, Fx, Worker

class State(TypedDict):
    count: int
    saved: list[str]

class Add(TypedDict):
    n: int

class SaveInput(TypedDict):
    count: int

class Saved(TypedDict):
    at: str

counter = Entity[State]("counter", initial=lambda: {"count": 0, "saved": []})

@counter.action
def add(s: State, p: Add, fx: Fx) -> State:
    # on_ok must take the effect's output (Saved), on_err an EffectFailure of its input
    fx.run(save({"count": s["count"] + p["n"]}), on_ok=saved, on_err=save_failed)
    fx.after("reminder", 60_000, add({"n": 0}))          # a durable timer
    return {**s, "count": s["count"] + p["n"]}

@counter.action
def saved(s: State, p: Saved, fx: Fx) -> State:
    return {**s, "saved": [*s["saved"], p["at"]]}

@counter.action
def save_failed(s: State, p: EffectFailure[SaveInput], fx: Fx) -> State:
    return s

@counter.update
def get(s: State, _: None, fx: Fx) -> tuple[State, int]:
    return s, s["count"]                                   # (new state, result)

@counter.effect
async def save(input: SaveInput, ctx: EffectContext) -> Saved:
    return {"at": await store(input, key=ctx.idempotency_key)}

Worker(url, entities=[counter]).run_forever()             # SIGTERM: graceful, snapshots

c = Client(url).entity(counter, "c1")
c.send(add({"n": 2}))
n: int = c.update(get(None))
```

Names work too, untyped (`c.send("userMessage", {...})`), to drive entities
written in TypeScript. `AsyncClient` is the asyncio client; `DevServer.start(dir)`
runs a server in-process for tests. Build with
`cd packages/python && maturin develop --uv -r`. An entity type is served by
workers of one language (outcome hashes are per language).

More in [examples/vibebot](examples/vibebot/src/bot.ts): a Vibebot-like bot
(LLM and tool calls as effects, approvals as updates, routines as timers).

## Partitioned Kernel v2 & Dual TypeScript SDKs

Kernel v2 splits entity state into three planes so multi-megabyte sessions wake in O(1) and stream without stalling commits:

- **Hot state** (`hot_cbor` + `HotOp[]` deltas): small control state kept under ~1 KB.
- **Named append logs** (`entity_logs` + `trim_before`): indexed streams with prefix compaction.
- **Content-addressed blobs** (`blobs`): immutable SHA-256 payloads for large tool outputs and attachments.
- **Multiplexed WebSocket worker stream** (`/v2/worker/stream`): instant lease revocation on worker disconnect, `cancelScope` generation fencing, `pinned_build` rolling-upgrade routing, and a decoupled lock-free token stream plane.

Two TypeScript frontends share `@durable-reducer/kernel-client`:

- **Reducer 2.0 (`packages/durable-reducer-v2`)**: explicit transitions, zero replay, compile-time `onErr` and serializability checks.
- **Turn Micro-Journal (`packages/durable-reducer-actor`)**: `async/await` handlers with `ctx.step()` and `ctx.waitPromise()`, turn-scoped journal trimmed to zero after each turn.

Against PostgreSQL 17 (`synchronous_commit = on`), v2 cuts 20 MB cold-wake p50 from 346.7 ms to 2.3 ms (151x), non-blob WAL writes from 172.4 KB/turn to 2.84 KB/turn (60.6x), and worker-crash failover from a 30 s lease timeout to 0.80 ms at the kernel (59-89 ms across OS `SIGKILL`). Full details and benchmarks: [docs/v2-partitioned-kernel.md](docs/v2-partitioned-kernel.md).

## Layout

| path | what |
|---|---|
| `crates/engine` | the deterministic core (`decide`, `apply`), the shell (gated replies, group commit, roles), the `Store` port with the WAL (real and simulated disk) and a simulated shared database |
| `crates/postgres` | the Postgres store: log, checkpoint and leader lease tables |
| `crates/server` | the HTTP server (one node, or a node of a cluster on Postgres), auth, the `durable-server` binary, `examples/bench.rs` |
| `crates/client` | the Rust client (retries, idempotency, failover across a cluster, bearer token) |
| `crates/node` | the napi-rs binding: the client, the outcome hash, an embedded dev server |
| `crates/python` + `packages/python` | the PyO3 binding and the Python SDK: entities, worker, client (sync and asyncio), embedded dev server |
| `packages/durable-reducer` | the TypeScript SDK |
| `examples/vibebot` | the bot, a worker process, a demo that kills the worker and the server |
| `packages/kernel-client` | shared v2 wire types, `InMemoryKernel`, and `RemoteKernelClient` (HTTP + WS) |
| `packages/durable-reducer-v2` | Reducer 2.0 TypeScript frontend (`defineAgent`, zero replay) |
| `packages/durable-reducer-actor` | Turn Micro-Journal TypeScript frontend (`defineActor`, `async/await` + `ctx.step()`) |
| `examples/vibe-agent` | parity Vibe-style agent implemented on both v2 frontends with E2E + chaos tests |

## Run it

```sh
cargo build --release -p durable-server
./target/release/durable-server --data-dir ./data --port 7233

# Or a cluster on Postgres: run this on 2+ machines, each with its own id.
# Clients and workers take every URL: DURABLE_URL=http://n1:7233,http://n2:7233
./target/release/durable-server --postgres postgres://user:pw@db/durable \
  --node-id n1 --host 0.0.0.0 --port 7233 --advertise http://n1:7233 --lease-ms 5000 \
  --auth-file tokens.txt   # lines "client|worker|admin <token>"; clients send DURABLE_TOKEN

cd packages/durable-reducer && pnpm install && npm run all   # binding + SDK + tests
cd examples/vibebot && pnpm install && pnpm build && pnpm demo
```

## Tests

`./scripts/test-all.sh` runs everything:

- `crates/engine/tests/simulation.rs`: deterministic simulation of clients,
  workers, effect runners, the clock and faults (power loss with torn writes,
  fsync failures, lost requests and replies, duplicate completions, paused
  workers, worker crashes), checked against an oracle. `SIM_SEEDS=3000` for
  more seeds, `SIM_SEED=n` to replay one.
- `crates/engine/tests/wal.rs`: torn tails, corrupt sealed segments,
  fsync failure, checkpoints, fencing across restarts, retried commits, timers.
- the same simulation against a cluster of three nodes on a simulated shared
  database: failovers, node crashes, nodes frozen past their lease, partitions,
  database outages, failed and ambiguous commits, stale leaders.
- `crates/postgres/tests/pg.rs`: the Postgres store against a real Postgres
  (test-all starts one in docker; `DURABLE_PG_URL` to use another).
- `crates/server/tests/failover.rs`: three real server processes on Postgres
  under load: kill -9 of the leader, SIGTERM handovers, a Postgres restart.
- `crates/server/tests/auth.rs`: tokens and roles.
- `crates/server/tests/crash.rs`: a real server process SIGKILLed in a loop
  under load.
- `packages/durable-reducer/test`: type tests (`@ts-expect-error`) and end to
  end tests of the SDK against the embedded server.
- `examples/vibebot`: the demo kills a worker mid LLM call and the server mid
  tool call, then checks the conversation.
- `packages/python/tests`: Python reducers and effects end to end (the same
  scenarios as TypeScript), a `kill -9` of a Python worker process, mypy type
  tests, and a Python client driving the TypeScript worker.

Cargo note: the company crates mirror marks every `pin-project-lite` version as
yanked; `Cargo.toml` patches it from its git tag.
