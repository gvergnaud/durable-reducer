# durable-reducer: design

A durable state container. Each **entity** (one bot, one order, one account) is a
reducer:

```
(state, action) -> (state', effects[])
```

The server stores the entities durably and schedules them; **workers** run the
reducer and the effect handlers, like Temporal's server/worker split. Inputs are
**actions** (fire-and-forget, like signals) and **updates** (request/response:
the caller gets the reducer's result once the transition is durable). Outputs are
**effects**: the worker executes them, and their results come back as actions.

What we drop from Temporal: the event history that grows with every step, the
replay of the whole history, continue-as-new, and the 2 MB payload / 50 MB
history limits. The state is the unit of durability, not the history.

## 1. Model

| concept | what it is |
|---|---|
| entity | `(type, id)`. Created implicitly by its first action, with `initial()`. |
| state | a JSON value owned by the entity. Lives in the worker's memory. |
| action | `{ type, payload }`. Appended to the entity's **inbox**. |
| update | an action with an `update_id`; its handler returns a result to the caller. |
| transition | one reducer run over a batch of inbox items, committed atomically. |
| effect | `{ name, input, on_ok?, on_err?, retry, timeout }`, written to the **outbox** by a commit. |
| timer | `{ key, fire_at, action }`: a durable delayed action, fired by the server. |
| send | an action for another entity, delivered atomically with the commit. |
| version | the number of committed transitions of an entity. |

The reducer must be a pure function of `(state, action)`: no clock, no
randomness, no I/O. Time and randomness come in as action payloads (from effects
or timers). This is the same rule as Temporal workflow code, but it only matters
for the short replay window below (section 4).

## 2. Architecture

```
 client ──send/update──▶ ┌──────────────── server ────────────────┐
                         │ HTTP API (axum)                         │
                         │   │                                     │
                         │   ▼                                     │
                         │ Node (imperative shell)                 │
                         │   decide(cmd) ─▶ records ─▶ WAL.append  │
                         │                  (fsync)  ─▶ apply      │
                         │   ▲                                     │
                         │ Engine (functional core, deterministic) │
                         │   entities · inboxes · outbox · timers  │
                         │   updates · journal · leases (volatile) │
                         └─────────────────────────────────────────┘
                              ▲ poll activation / commit      ▲ poll effect / complete
                              │                               │
                         ┌────┴─────────── worker (Node.js) ──┴────┐
                         │ TS SDK: typed reducers + effect handlers │
                         │ state cache (live JS objects)            │
                         │ native binding (napi-rs): transport,     │
                         │   retries, hashing, dev server           │
                         └──────────────────────────────────────────┘
```

Hexagonal: the engine is plain data and pure functions (`decide`, `apply`); the
disk, the clock and the network are ports. The same engine runs in the real
server and in the deterministic simulator.

### Crates and packages

- `crates/engine`: model, records, the engine (core), the WAL and the `Disk` port
  (real files and a simulated disk with faults).
- `crates/server`: the HTTP server and the `durable-server` binary.
- `crates/client`: a Rust HTTP client (used by the binding and the crash tests).
- `crates/node`: the napi-rs binding.
- `crates/python` + `packages/python`: the PyO3 binding and the Python SDK (entities, worker, client).
- `packages/durable-reducer`: the TypeScript SDK on top of the binding.
- `examples/vibebot`: a Vibebot-like bot.

## 3. The protocol

### Inputs

- `send(entity, action, idempotency_key?)`: durable when it returns (after fsync).
  The same key returns the first `seq` and enqueues nothing.
- `update(entity, action, update_id)`: registers the update durably, then waits
  for its result. Same `update_id` again: the same update, never a second one.
  The caller can reconnect after a crash and still get the result.

### Activations (the reducer side)

1. A worker long-polls `poll_activation(worker, types)`.
2. The server picks a ready entity (inbox not empty, no live lease, not blocked),
   grants a **lease** `{token, expires_at}` and returns
   `{entity, token, version, items[], snapshot_required}`.
3. The worker uses its cached state if it holds version `version`. Otherwise it
   **rehydrates**: it fetches `{snapshot, log since snapshot}`, migrates the
   snapshot, replays the log and checks each replayed outcome against the stored
   hash.
4. It runs the reducer over the items, in order, and commits
   `{token, base_version, through_seq, outcome, outcome_hash, state?}`.
5. The server accepts only if `token` is the current lease token and
   `base_version == version`. One WAL record then moves the items out of the
   inbox, bumps the version, appends the log entry, writes the effects, timers,
   sends and update results, and stores the snapshot if one was sent.

A retried commit whose first try already landed (lost response) is recognized
(`last_commit_token == token`, `version == base_version + 1`) and answered OK.

**Fencing tokens.** `token = (server_epoch << 32) | counter`. The epoch is
written to the WAL at every start, so a token is never reissued, even across
crashes. A worker paused past its lease (GC, network partition) comes back with a
stale token and is refused: there is a single writer per entity at any time,
whatever the clocks say.

### Effects (the outbox)

- Effect ids are deterministic: `{entity}/{version}/{index}`. They are the
  idempotency key handed to the handler, so it can dedupe at the provider.
- A worker long-polls `poll_effect`; the server marks the effect in flight with a
  deadline (`timeout_ms`). `heartbeat` extends the deadline.
- `complete(effect, ok|err)`: the first completion wins, later ones are no-ops.
  `ok` appends the `on_ok` action with the output as payload; a final `err`
  appends `on_err` with `{error, attempts}`.
- A retryable error or a missed deadline records an attempt and schedules the
  next one with exponential backoff, up to `max_attempts`.
- In-flight state is volatile: after a crash, every in-flight effect is
  delivered again. Effects are **at least once**; their results are applied
  **exactly once**, because completion is idempotent per effect id.

### Timers and sends

Timers are effects the server runs itself: `fire_at` is stored as an absolute
time; a tick fires due timers by appending their action (one record each).
`cancel_timer(key)` removes one. A new timer with the same key replaces it.
`send(entity, action)` is delivered in the same record as the commit:
exactly once, no outbox round trip.

## 4. Durability of the state: snapshot + short log

Each commit records the batch of items it consumed and a hash of its outcome.
Every `snapshot_every` commits (or when the log passes `snapshot_max_log_bytes`),
the server sets `snapshot_required` and the worker sends its state with the
commit. The log before a snapshot is dropped.

- **Hot path**: the state stays a live JS object in the worker. No serialization
  per step unless a snapshot is due. `snapshot_every = 1` serializes every step
  and never replays.
- **Rehydration** (new worker, crash, eviction): snapshot + at most
  `snapshot_every` replayed transitions. Bounded, unlike Temporal's full replay.
- **Non-determinism** is detected, not silent: every replayed outcome is hashed
  and compared. A mismatch blocks the entity with a journal entry; an operator
  unblocks it after a fix.
- **Deploys**: a worker that shuts down gracefully snapshots the entities it
  holds (`snapshot(entity, version, state)`, accepted when `version` is current),
  so a new code version rarely replays old inputs.
- **Versioning**: snapshots carry a `schema` number; the entity definition has
  `migrations[n]` from schema `n` to `n+1`, applied on rehydration.
- **Size**: no hard limit like Temporal's 2 MB; `max_state_bytes` (default 64 MB)
  only guards the server.

## 5. Storage: own WAL behind a `Disk` port

**Choice.** An append-only write-ahead log with checksummed records, group
fsync, and periodic checkpoints, behind a small `Disk` port with two adapters:
real files, and a simulated disk.

**Why not SQLite or Postgres for the prototype.** They would be correct, but the
point of this prototype is to *prove* durability. Deterministic simulation needs
to control every write and every fsync: drop unsynced bytes, tear the last
record, fail an fsync. Doing that with SQLite means writing a VFS; with Postgres
it is out of reach. The engine is single-writer and already expresses every
change as a record, so a log is the natural shape (FoundationDB and TigerBeetle
made the same call for the same reason). The cost: the server holds every entity
in memory, a checkpoint rewrites everything, and there is a single node. The
production path is a second adapter of the same `Storage` port: SQLite for one
node, Postgres or FoundationDB for HA.

**Format.** Segment files `wal-<n>.log`; each record is
`[len u32][crc32 u32][json bytes]`. A checkpoint is the engine's durable image,
written to `checkpoint.tmp`, fsynced, renamed to `checkpoint.json`, and the
directory is fsynced; then older segments are deleted.

**Recovery.** Load the checkpoint, replay the segments after it. A short or
corrupt record at the tail of the last segment is a torn write: truncate it.
Corruption anywhere else is fatal (we refuse to start rather than lose data).

**fsync.** A reply is sent only after the records it depends on are fsynced
(Durable Objects calls this the *output gate*). On macOS `sync_all` issues
`F_FULLFSYNC`. If an fsync fails the node **crashes** and recovers from disk: it
never retries an fsync, because after a failed fsync the page cache may already
have dropped the dirty pages (PostgreSQL's *fsyncgate*, 2018).

**What is durable and what is not.**

| durable (WAL) | volatile (rebuilt or retried) |
|---|---|
| inboxes, entity versions, snapshots, logs | leases (all void after a restart) |
| outbox, attempts, backoff schedule | which worker runs an effect, its deadline |
| timers, update registrations and results | update waiters (clients long-poll again) |
| journal (bounded), blocked entities, epoch | the ready queue |

## 6. Guarantees

1. An acknowledged `send`/`update` is never lost, even on power loss.
2. Each inbox item is consumed by **exactly one** committed transition.
3. At most one writer per entity commits at a time (fencing).
4. Every effect of a committed transition runs **at least once**; its result
   action is applied **exactly once**.
5. Timers fire exactly once, never before `fire_at`.
6. An update's result is the one computed by the transition that consumed it,
   and is returned to every retry of that update.
7. Rehydrated state equals the state of a worker that never stopped (checked by
   outcome hashes).

Each guarantee is checked by the simulation's invariants (section 7).

## 7. How it is tested

- **Deterministic simulation** (`crates/engine/tests/simulation.rs`): one seeded
  RNG drives clients, workers, effect runners, the clock and the faults, against
  the real engine and WAL on the simulated disk. Faults: crash with loss of
  unsynced bytes and torn writes, fsync failure, lost requests and lost replies,
  duplicate deliveries, workers paused past their lease, effect timeouts and
  errors. After the run it checks guarantees 1 to 7 against an oracle. A failing
  seed replays exactly.
- **kill -9** (`crates/server/tests/crash.rs`): a real server process killed with
  SIGKILL in a loop under load from real HTTP clients and workers.
- **TypeScript end to end**: the SDK against the dev server, worker crash and
  restart, and type tests (`@ts-expect-error`) for the typed API.
- **Vibebot-like example**: a bot whose state is a conversation, with LLM and
  tool effects, approvals as updates and routines as timers.

## 8. Prior art

- **Temporal**: server/worker split, task queues, sticky execution, signals and
  updates. Its durability is the event history plus deterministic replay of all
  of it, hence continue-as-new and the history and payload limits.
- **Restate**: durable handlers and *virtual objects* with keyed state, one
  writer per key, a replicated log. Closest in spirit; its state is a K/V store
  next to a journal of handler steps.
- **Cloudflare Durable Objects**: one single-threaded object per id, in-memory
  state, storage with input and output gates. We take the output gate and the
  in-memory state.
- **Orleans** (virtual actors, explicit `WriteStateAsync`, `JournaledGrain`) and
  **Akka Persistence** (event sourcing + snapshots, recovery = snapshot + events
  since): we take snapshot + bounded log, but log *inputs* to a pure reducer.
- **The Elm architecture / redux-loop**: `(model, msg) -> (model, Cmd msg)`.
- **FoundationDB, TigerBeetle**: deterministic simulation testing.

## 9. Trade-offs and limits

- The reducer is pure, so anything with side effects is an effect plus an action
  back. More ceremony than an `await` in a Temporal workflow; in exchange the
  state is explicit and inspectable, and there is no hidden history.
- Effects are at least once: handlers must be idempotent (they get a stable key).
- Single node, everything in memory, checkpoints are O(total state).
- An entity runs one transition at a time; throughput per entity is bounded by
  the round trip worker ↔ server (batching helps).
- Not done in the prototype: auth, multi-node replication, sharding, a UI.

## 10. Status (prototype)

What runs: the server (binary, or embedded through the binding), the Rust
client, the napi-rs binding, the TypeScript SDK and the Vibebot-like example,
end to end.

What the tests prove (`./scripts/test-all.sh`):

| guarantee | test | result |
|---|---|---|
| 1. acked input never lost | simulation (power loss, torn writes); `wal.rs`; kill -9 | 3000 seeds, 12.5 M steps, 2298 power losses, 0 violations |
| 2. each item consumed once | simulation oracle (no id applied twice, balances add up); kill -9 | 1.08 M commits, 36 764 retried commits answered as duplicates |
| 3. one writer per entity | simulation (45 921 workers paused past their lease, 68 227 stale commits refused); `wal.rs` (token from before a restart) | no two commits for one version |
| 4. effects at least once, results once | simulation (duplicate completions, timeouts, crashes mid-effect); kill -9; e2e retries/give-up | each result applied once; no effect for an uncommitted transition |
| 5. timers once, never early | simulation; `wal.rs` (not before `fire_at`, not again after restart) | ok |
| 6. update results stable | simulation (every observation = the durable result); e2e (same update id twice); demo | ok |
| 7. rehydration = live state | simulation (755 902 rehydrations, 1.2 M replayed transitions, all hashes match, caches equal cold rehydration); e2e (changed reducer gets blocked) | ok |
| fsync failure | simulation (6475 fsync failures, each a crash-only restart); `wal.rs` | nothing acked lost |

Two bugs the simulation found while it was being written: the checkpoint
could not serialize struct-keyed maps (every checkpoint failed and the node
crash-looped), and an oracle assumption (a final effect failure can come from
deliveries that were all lost, which is the documented give-up path).

Worth knowing: a worker heartbeats the effects it runs, so `timeoutMs` acts
as a heartbeat timeout. A long LLM call on a live worker never times out;
on a dead worker it is retried after `timeoutMs`.

## 11. What is left

- **Storage adapters**: SQLite (one node) and Postgres or FoundationDB (HA)
  behind the same port; today everything lives in memory and a checkpoint
  rewrites it all.
- **Group commit**: one fsync per request, under the node lock. Batching
  concurrent requests into one fsync is the obvious throughput win.
- **Read-only queries**: reading the state goes through an update (a
  transition and a version bump). A query routed to the worker that holds the
  state, without a commit, would be cheaper.
- **Worker liveness**: requeue the effects and leases of a worker whose
  session died, instead of waiting for `timeoutMs` and `lease_ttl_ms`.
- **Bounded windows**: idempotency keys (4096 per entity) and update results
  (100 000) are kept in windows; a retry older than the window is not
  recognized.
- Entity deletion and TTLs, metrics, auth, prebuilt binaries for other
  platforms, multi-node replication and sharding.
- **Vibebot**: port a real BotState and measure state size, snapshot cost
  and rehydration time against the Temporal history today.
