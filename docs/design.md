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
                         │ Core (imperative shell)                 │
                         │   decide+apply ─▶ queued records        │
                         │   reply gated at an LSN ◀── flusher ──▶ Store
                         │                     (WAL fsync or PG tx) │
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

- `crates/engine`: model, records, the engine (core), the shell (`Core`,
  `Node`), the `Store` port with the WAL (on a real or simulated `Disk`) and a
  simulated shared database.
- `crates/postgres`: the Postgres `Store` and `Leadership` adapter.
- `crates/server`: the HTTP server (one node, or a cluster node on Postgres),
  auth, and the `durable-server` binary.
- `crates/client`: a Rust HTTP client with failover across a cluster (used by
  the bindings and the crash tests).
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

## 5. Storage: a log of records behind a `Store` port

Every change to the engine is a record (section 2). The `Store` port
(`crates/engine/src/store.rs`) is an ordered log of those records at
consecutive positions (LSNs), plus checkpoints of the engine's image:

| call | contract |
|---|---|
| `recover()` | the last checkpoint and every record after it |
| `append(first, records)` | all or nothing, durable on `Ok`; **`Fenced` if `first` is taken** |
| `read_after(lsn, max)` | records for a follower, or `Reset(image)` if they were folded into a checkpoint |
| `checkpoint(lsn, image)` | store the fold of the records up to `lsn`; drop older records |

Three adapters: the file WAL below (one node; also the embedded dev server),
Postgres (`crates/postgres`, section 5b), and a simulated shared database
(`simstore.rs`) for the cluster simulation.

**Output gate and group commit.** The shell is split in two
(`node.rs`): a `Core` decides *and applies* a command in memory at once,
queues its records, and returns its reply *gated* at an LSN; the reply leaves
only when the store holds that LSN. Reads are gated too, at the last applied
record, because they may show state that is not durable yet. One flusher
thread appends whatever was queued while the previous append ran: one fsync,
or one Postgres transaction, for every request that arrived meanwhile. If an
append fails, the core is down (its memory may be ahead of the store) and is
rebuilt from the store: nothing that a client saw is lost, and nothing it did
not see is assumed.

### The file WAL (one node)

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
HA path is the Postgres adapter of the same `Store` port (section 5b), proved
by a simulated database with the same contract (section 7).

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

## 5b. A cluster on Postgres (HA)

`durable-server --postgres <url> --node-id n1 --advertise http://n1:7233`
on two or more machines. Postgres holds three tables per cluster (prefix
`durable` by default): `log (lsn bigint primary key, record bytea)`,
`checkpoint (lsn, image bytea)`, `leader (node, addr, expires_at)`.
Records are JSON in `bytea`, not `jsonb`, so key order survives.

**One leader, many followers.** Every node keeps the whole engine in memory
and tails the log (`read_after`). The node that holds the lease leads:

1. it takes the lease: an upsert that succeeds only if the lease is free or
   already its own, with `expires_at` on **Postgres's clock**;
2. it reads the log to the end, then appends its `Epoch` record right after
   the last record it applied;
3. it serves once that epoch is durable (every reply is gated behind it).

The others answer `421 not_leader` with the leader's URL; the client (Rust,
and through it the TypeScript and Python SDKs) takes a comma-separated list
of URLs, follows the hint, and moves on after a `503` or a transport error.

**Fencing is the LSN, not the lease.** An append writes at an explicit LSN in
one transaction; the primary key refuses a taken LSN (`unique_violation` →
`Fenced`, nothing written). A leader only appends right after what it
applied, so as soon as a new leader's epoch is in the log, every append of
the old leader fails, whatever the clocks say: a paused or partitioned old
leader can serve stale *reads* until its lease runs out, but it can never
write. Workers' lease tokens carry the epoch, so a token from the old leader
is refused by the new one; a commit whose reply was lost is recognized after
a failover too (`last_commit_token` is in the log).

**Leases are for liveness only.** A leader renews every `lease/5`; it serves
only within 2/3 of the lease from when it asked, and steps down (drops its
core, rebuilds as a follower from Postgres) when the lease is lost or cannot
be renewed in time. A graceful stop (SIGTERM) releases the lease, so a
follower takes over within one step.

**Crash-only, in process.** Any append or checkpoint error other than
`Fenced` is ambiguous (a lost connection during COMMIT may have committed):
the node does not retry, it drops its core and rebuilds from Postgres. Each
request is bound to the *term* (one core between two rebuilds) it ran in; if
the term ends before its reply is durable, the reply becomes a `503` and the
client retries, idempotently, wherever the leader now is.

**Checkpoints.** The leader's flusher writes the image every
`--checkpoint-every` records; a checkpoint drops the records the *previous*
checkpoint covered, so a follower a little behind reads records instead of
reloading the image. A deposed node's late checkpoint never replaces a newer
one.

**Postgres's own durability.** An acknowledged commit is as durable as
Postgres makes it: run it with `synchronous_commit = on` and, for HA of
Postgres itself, a synchronous standby. An asynchronous Postgres failover can
lose acknowledged commits; no protocol on top can get them back.

**Auth.** Bearer tokens with roles, `client` < `worker` < `admin`
(`--auth-file`, or `DURABLE_AUTH_TOKENS`; clients send `DURABLE_TOKEN`).
`client`: send, update, read updates and entities. `worker`: + activations,
commits, snapshots, effects, block. `admin`: + unblock, journal. Health is
open. TLS is terminated in front of the servers (the clients speak https).

## 5c. Settings

Every knob in one place, with its default. Server flags are `durable-server --flag value`; the others are
`Config` fields set by an embedder (tests, the dev server), or the worker host's arguments.

| setting | default | where | what it does |
|---|---|---|---|
| entity lease | 10 s | `--lease-ttl-ms`, `Config::lease_ttl_ms` | a dead owner's entities move to another worker once it expires (about a Temporal workflow task timeout) |
| owner renewal | 3 s (Agents SDK: 1 s) | `Host(renew_wait_ms=)` | each inbox long poll renews the lease; well under the lease |
| activation poll | 2 s (Agents SDK: 0.5 s) | `Host(poll_wait_ms=)` | how long a worker's poll for a new entity waits |
| client retries | 30 s | `retry_for_ms` (client, host) | how long a call keeps retrying while the server is down or moving |
| entities per worker | 1 000 | `Host(max_entities=)` | a worker stops taking entities past it |
| commit group wait | 2 ms | `DURABLE_FLUSH_LINGER_US` (worker) | after a commit lands, the next ones queued meanwhile join one request |
| commit batching across entities | on | `DURABLE_BATCH_COMMITS` (worker) | ready commits of many entities go in one `/v1/commits` |
| Session unload | 60 s idle | Agents SDK `unload_idle_seconds` | an idle Session leaves the worker's memory (Continue-As-New), back from its snapshot on its next input |
| entities on demand (eviction) | off | `Config::evict_idle_ms` (Postgres only) | an idle entity whose row is written leaves the server's memory, loaded back on its next command |
| node leadership lease | 5 s | `--lease-ms` (cluster) | a dead leader's shards move once it expires (~1.6 s to write again after a kill -9) |
| shards | 1 | `--shards`, `--node-index`, `--nodes` | fixed at start: no resharding |
| checkpoint | every 50 000 records or 64 MB | `--checkpoint-every` | the WAL or Postgres log is folded into an image; a start replays from it |
| state limit | 64 MB | `Config::max_state_bytes` | a commit whose state (or patched state) passes it is refused |
| reducer snapshot | every 64 transitions or 1 MB of log | `--snapshot-every`, `Config::snapshot_max_log_bytes` | reducer mode: a worker hands in a snapshot instead of a longer log |
| reducer batch | 64 items | `--max-batch` | reducer mode: inbox items per activation |
| effects per commit | 1 024 | `Config::max_effects_per_commit` | reducer mode |
| idempotency | 24 h | `Config::idempotency_retention_ms` | a send's idempotency key and an Update's result answer retries within it |
| dedup / Update results kept | 100 000 per entity | `Config::dedup_cap`, `Config::update_retention` | memory bounds under the 24 h |
| ended entity retention | 30 d | `Config::ended_retention_ms` | an ended entity's result, events and Update results, then an `Expired` record deletes it |
| durable events kept | 100 000 per entity | `Config::event_retention` | the oldest go first, read or not (readers trim before) |
| ephemeral events kept | 10 000 per entity | `Config::ephemeral_retention` | in memory only, lost on restart by design |
| timers in memory | all | `--timer-window` (Postgres) | keep only the earliest N pending timers in memory, page the rest from the store |
| failed activations before pause | 10, from 1 s doubling to 1 min | `Config::max_activation_failures`, `Config::retry_base_ms` | then an admin resumes or cancels the entity |
| journal | 256 entries per entity | `Config::journal_cap` | debugging history (`journal`) |
| worker registry write | every 60 s | `SEEN_RECORD_EVERY_MS` | a deployment's last poll is recorded at most this often |
| fsync | on | `DURABLE_FSYNC` | off only for benchmarks |
| auth | none | `--auth-file`, `DURABLE_AUTH_TOKENS`; clients `DURABLE_TOKEN` | client, worker and admin roles |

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

All seven hold on one node and on a cluster, across failovers. Each
guarantee is checked by the simulations' invariants (section 7).

## 7. How it is tested

- **Deterministic simulation** (`crates/engine/tests/simulation.rs`): one seeded
  RNG drives clients, workers, effect runners, the clock and the faults, against
  the real engine and storage. After the run it checks guarantees 1 to 7
  against an oracle. A failing seed replays exactly. Two backends, same
  actors and oracle:
  - *one node*, file WAL on the simulated disk: crash with loss of unsynced
    bytes and torn writes, fsync failure;
  - *a cluster* of three nodes on the simulated shared database: node
    crashes, nodes frozen past their lease (with clocks skewed about it),
    partitions between a node and the database, database outages (a Postgres
    failover window), failed and *ambiguous* commits, requests routed to
    followers or to a deposed leader.

  Both: lost requests and replies, replies held for a later group commit,
  duplicate deliveries, workers paused past their lease, effect timeouts and
  errors. Checked against two mutants (no LSN fence; no output gate): both
  fail at seed 0.
- **kill -9** (`crates/server/tests/crash.rs`): a real server process killed with
  SIGKILL in a loop under load from real HTTP clients and workers.
- **Failover** (`crates/server/tests/failover.rs`): three real server processes
  on a real Postgres 16 (docker) under the same load: kill -9 of the leader six
  times, two SIGTERM handovers, a `docker restart` of Postgres; then the same
  exactly-once checks.
- **Postgres store** (`crates/postgres/tests/pg.rs`): key order, the fence,
  takeover, checkpoints and followers, the lease. **Auth** (`auth.rs`).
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
- Every node holds every entity in memory, and a checkpoint writes the
  whole image (O(total state)): the working set must fit in one machine.
- One leader for the whole cluster: write throughput is one node's, and a
  failover costs up to one lease plus the catch-up.
- An entity runs one transition at a time; throughput per entity is bounded by
  the round trip worker ↔ server (batching helps).
- A hosted entity's code is not replayed: what it awaits in memory stays in
  memory. In the Agents SDK, `agents.sleep()` in the agent loop is a server
  timer (the Session leaves memory, its timer brings it back on any worker);
  but a sleep inside a tool, a hook or user code in the sandbox is a plain wait
  in the worker: the Session stays loaded until it ends, and a crash runs that
  step again. Taking it out of memory would need replaying the step; accepted
  for now, as long waits belong in the agent loop.

## 10. Status: production ready, and what that means here

"Production ready" means: a deployment of two or more nodes on Postgres
loses no acknowledged input and applies none twice through any single fault
we know how to inject (process crash, kill -9, a node frozen past its lease,
a partition from the database, a Postgres restart, ambiguous commits, lost
replies), keeps serving after the leader dies, refuses unauthenticated
calls, and batches writes. It does not mean: unbounded scale (section 11),
or a Postgres that is itself highly available (that is Postgres's setup).

What runs: the server (one node on a data dir, or a node of a cluster on
Postgres; or embedded through the bindings), the Rust client with failover,
the napi-rs binding, the TypeScript and Python SDKs and the Vibebot-like
example, end to end.

What the tests prove (`./scripts/test-all.sh`):

| guarantee | test | result |
|---|---|---|
| 1. acked input never lost | simulations; `wal.rs`; `pg.rs`; kill -9; failover | one node: 3000 seeds, 12.5 M steps, 2273 power losses + 4895 fsync crashes; cluster: 3000 seeds, 12.7 M steps, 57 545 failovers, 10 485 node crashes, 2404 database outages; 0 violations |
| 2. each item consumed once | simulation oracles (no id applied twice, balances add up); kill -9; failover | 1.06 M commits, 401 k retried commits answered as duplicates |
| 3. one writer per entity | simulations (62 k workers paused past their lease, 156 k stale commits refused; 10 817 deposed leaders fenced); `pg.rs` (new leader fences the old) | no two commits for one version |
| 4. effects at least once, results once | simulations (duplicate completions, timeouts, crashes and failovers mid-effect); kill -9; failover | each result applied once; no effect for an uncommitted transition |
| 5. timers once, never early | simulations; `wal.rs` | ok |
| 6. update results stable | simulations (every observation = the durable result) | ok |
| 7. rehydration = live state | simulations (1.1 M rehydrations, 1.7 M replayed transitions, all hashes match) | ok |
| output gate / group commit | simulations hold 1.5 M replies for a later group commit; mutants without the gate or the fence fail at seed 0 | ok |

**Numbers** (MacBook, Apple silicon, Postgres 16 in Docker Desktop; acked
sends, one at a time per caller, `examples/bench.rs`):

| setup | 1 caller | 64 callers | 256 callers |
|---|---|---|---|
| before (one fsync per request, under the lock) | 230/s, p50 4.1 ms | 252/s, p50 248 ms | |
| one node, file WAL, group commit | 242/s, p50 4.0 ms | 8 301/s, p50 7.8 ms | |
| 3 nodes on Postgres, group commit | 640/s, p50 1.0 ms | 19 523/s, p50 2.5 ms | 44 041/s, p50 4.7 ms |

On macOS a file fsync is `F_FULLFSYNC` (≈4 ms); Postgres in Docker Desktop
runs in a Linux VM whose fsync is far cheaper and may not reach the drive,
so the Postgres row is an upper bound for the protocol, not a durability
claim about that setup.

Failover (3 nodes, lease 1 s, `failover.rs`): after a kill -9 of the
leader, writes are acknowledged again after ≈1.6 s (p50 and max over 6
kills); a SIGTERM handover takes 85–200 ms; a `docker restart` of Postgres
≈0.9 s. Latency of acknowledged calls during the whole faulty run: p50 1 ms,
p99 27 ms.

Two bugs the simulation found while it was being written: the checkpoint
could not serialize struct-keyed maps (every checkpoint failed and the node
crash-looped), and an oracle assumption (a final effect failure can come from
deliveries that were all lost, which is the documented give-up path).

Worth knowing: a worker heartbeats the effects it runs, so `timeoutMs` acts
as a heartbeat timeout. A long LLM call on a live worker never times out;
on a dead worker it is retried after `timeoutMs`.

Bugs found on the way: long polls woke themselves on every read and spun
(it starved the Python dev server's 2-thread runtime: the SDK tests hung);
the simulation's first cluster runs found nothing, so two mutants were
written to make sure it would.

## 11. What is left

- **Scale past one machine**: every node holds all entities and the
  checkpoint is one image. Next: incremental checkpoints (one row per dirty
  entity), then entities loaded on demand, then shards (a log and a lease
  per hash range of entities; a send across shards becomes an outbox
  between them instead of one record).
- **Postgres HA itself**: tested with a restart of one Postgres, not with a
  real primary → standby failover; the guarantee needs synchronous
  replication. Run it on a managed Postgres with a synchronous standby.
- **Reads from followers**: followers serve nothing; stale-tolerant reads
  (entity views, journal) could go to them.
- **Operations**: metrics (only logs today), TLS in the server (today a
  proxy terminates it), token rotation without a restart, per-type ACLs,
  backups (Postgres's own), entity deletion and TTLs.
- **Read-only queries**: reading the state goes through an update (a
  transition and a version bump). A query routed to the worker that holds the
  state, without a commit, would be cheaper.
- **Worker liveness**: requeue the effects and leases of a worker whose
  session died, instead of waiting for `timeoutMs` and `lease_ttl_ms`.
- **Bounded windows**: idempotency keys (4096 per entity) and update results
  (100 000) are kept in windows; a retry older than the window is not
  recognized.
- Prebuilt binaries for other platforms.
- **Vibebot**: port a real BotState and measure state size, snapshot cost
  and rehydration time against the Temporal history today.
