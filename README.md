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

## Layout

| path | what |
|---|---|
| `crates/engine` | the deterministic core (`decide`, `apply`), the WAL, the disk port (real and simulated) |
| `crates/server` | the HTTP server and the `durable-server` binary |
| `crates/client` | the Rust client (retries, idempotency) |
| `crates/node` | the napi-rs binding: the client, the outcome hash, an embedded dev server |
| `crates/python` + `packages/python` | the PyO3 binding and the Python SDK: entities, worker, client (sync and asyncio), embedded dev server |
| `packages/durable-reducer` | the TypeScript SDK |
| `examples/vibebot` | the bot, a worker process, a demo that kills the worker and the server |

## Run it

```sh
cargo build --release -p durable-server
./target/release/durable-server --data-dir ./data --port 7233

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
