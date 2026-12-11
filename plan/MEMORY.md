# durable-reducer v2 + Agents SDK on durable: memory

Facts, numbers, decisions, traps and commands. Read it before work and after a compaction. Add facts here, not history (history goes in the task's result line in TASKS.md).

## The goal

Run Agent SDK Sessions on durable-reducer instead of Temporal, with the same behavior and guarantees, and better performance and cost. Gabriel prefers to build and own the framework so he can tune it as far as he wants: Restate is a yardstick, not an option to buy (page `durable-arch-review` v5, his pick, 4 Dec).

The model, in one line: a Session is a hosted entity, owned by one worker under a lease; its code runs live (no replay); after each step it commits state patch + events + Update answers + timers in one durable write, fenced by the lease token. The server keeps the last state and a short log, not a history.

## Places

| what | where | branch |
|---|---|---|
| durable-reducer (work here) | `~/projects/durable-reducer-hosted` | `hosted-entities` (push: `git push origin hosted-entities`) |
| durable-reducer main checkout (plan files) | `~/projects/durable-reducer` | `main` (f00248d, 12 commits behind `hosted-entities`) |
| dashboard PoC (#93480, draft) | `~/.bise/worktrees/dashboard-e95755e1/durable-sdk-poc/dashboard` | `gabriel/durable-reducer-agent-sdk-poc` |
| Restate yardstick (T27-T28) | `~/.bise/worktrees/dashboard-e95755e1/restate-bench` | `restate-backend` (local, from adb8729a5eb7) |
| empty v2 worktrees, all at 5a37c4a, nothing written | `~/projects/durable-reducer-{v2,turns,pinning}`, `~/.bise/worktrees/dashboard-e95755e1/turn-journal/dashboard` | `v2-storage`, `v2-turn-journal`, `v2-build-pinning`, `turn-journal` |
| handoffs of the 4 stopped agents | `plan/handoff/{durable-v2,durable-turns,durable-pinning,restate-bench}.md` | |
| shared dashboard checkout | `~/mistral/dashboard` | OFF LIMITS: no edit, no commit |

Gabriel lets you push both repos freely (m_30277). The empty v2 worktrees can be removed (`git worktree remove`) once their handoffs are folded in: one agent works on one branch per repo.

Key files:
- DR: `crates/engine/src/{model.rs,engine.rs,store.rs,node.rs,simstore.rs}`, `crates/postgres`, `crates/server/src/lib.rs` (`router()`, `role_loop`, `take_over`), `crates/server/tests/{failover,standby,crash,auth}.rs`, `crates/engine/tests/{simulation,hosted,wal}.rs`, `packages/python/python/durable_reducer/{_hosted.py,_patch.py,_client.py}`, `docs/design.md`, `scripts/{test-all.sh,pg-standby.sh}`.
- DASH: `agents/agents_sdk/.../sdk/app/durable/sessions.py` (the runner), `agents/harness/.../runtime/hosts/execution.py` (`session_execution`, Temporal + asyncio), `agents/agents_controller/.../infrastructure/workflows/durable.py` (controller clients), `agents/agents_controller/vibe_agents/{config,assembly}.py` (the switch), harness `runtime/session/{state.py,transaction.py}`, `runtime/runtime.py`, `session_binding.py`; tests `tests/test_real_sdk_session_*.py`, `tests/support/durable_session_backend.py`, `tests/bench_runtime_perf.py`, `tests/test_listen_mailbox_durable.py`.
- The harness core is Rust (`agents/harness/harness/core`, PyO3 `apply`, `checkpoint`, `restore`, JSON strings in and out). It owns the agent state and decisions and is side-effect free; Python runs model calls and tools. Its step protocol (`core/src/core/step_protocol/{action,observation,determinism}.rs`) is what the turn journal (T25) replays.

## Commands

Environment: Python always with `env -u UV_EXTRA_INDEX_URL` (the extra index answers 401). Kill processes by pid only. Long commands in the background with `timeout`.

durable-reducer:
- everything: `scripts/test-all.sh` (starts Postgres 16 in docker `durable-pg` on 55432; `SIM_SEEDS` default 150).
- Rust: `cargo test --workspace --exclude durable-node --exclude durable-python --release` with `DURABLE_PG_URL=postgres://durable:durable@127.0.0.1:55432/durable DURABLE_PG_DOCKER=durable-pg`.
- standby failover: `scripts/pg-standby.sh` (ports 56432 primary / 56433 standby), then `cargo test -p durable-server --release --test standby`.
- server binary: `cargo build --release -p durable-server` → `target/release/durable-server`.
- Python SDK tests: `cd packages/python && VIRTUAL_ENV=$PWD/.venv uv tool run maturin develop --uv -r -q && env -u UV_EXTRA_INDEX_URL uv run --no-sync pytest -q tests/` (38 pass at 0da6db7).
- wheel for the dashboard venvs: `cd packages/python && env -u UV_EXTRA_INDEX_URL uv tool run maturin build --release -i <venv>/bin/python -o $TMPDIR/wheels`, then `VIRTUAL_ENV=<venv> uv pip install --no-deps --reinstall <whl>` into both `agents/agents_controller/.venv` and `agents/agents_sdk/.venv`.

dashboard PoC:
- correctness suites, from `agents/agents_controller`: `DURABLE_SERVER_BIN=$HOME/projects/durable-reducer-hosted/target/release/durable-server VIBE_SESSION_BACKEND=durable .venv/bin/python -m pytest tests/test_real_sdk_session_<suite>.py -q -p no:cacheprovider`. Suites: `durable_faults`, `durable_timers`, `recovery`, `interrupts`, `messaging`, `callbacks`, `results`, `encryption`. Plus `test_listen_mailbox_durable.py` (94 pass) and harness `tests/test_durable_waits.py`.
- Temporal runs of the same suites also need `TEMPORAL_TEST_CLI_PATH=<tmp>/temporal-bin/temporal TEMPORAL_TEST_SERVER_PATH=<tmp>/temporal-bin/temporal-test-server` (binaries in durable-proto's `$TMPDIR/temporal-bin`).
- commit with `SKIP=custom-flake8 git commit`. Never commit the local hacks: `pyproject.toml` / `uv.lock` under `agents/agents_controller`, `agents/vibe_code`, `search/agents/knowledge`, `vibefs/sdk/python/*`.
- bench: `BENCH_SCENARIO=<s> ... pytest tests/bench_runtime_perf.py` once per backend (`VIBE_SESSION_BACKEND=durable|temporal`); durable-proto's wrapper `$TMPDIR/run-scen.sh <scenario> [backends]` → `$TMPDIR/perf/`. Knobs: `BENCH_SCENARIO` (`vibebot_day`, `big_outputs`, `tool_storm`, `many_sessions`, `burst`), `BENCH_MODEL_MS`, `BENCH_TURNS`, `BENCH_TRACE`, `BENCH_COUNT_COMMITS`, `BENCH_PROFILE`, `BENCH_DATA_COPY`, `BENCH_TEMPORAL_ARGS`, `DURABLE_FSYNC=plain`.

Blokhus VM (measurements): `sbx_ca7d942393404d6d92457c531125f42e`, Linux arm64 (Neoverse V2), 8 vCPU, 16 GB, docker. TTL until 2026-12-07 09:46 UTC: extend or recreate before it expires. Drive it with `tools.blokhus_a15b.sandbox_exec` (`wait_seconds` ≤ 60) and `sandbox_write_file` (base64). `/work/rebuild.sh` rebuilds after uploading changed files; `/work/probe.sh <label>` runs s1 / burst500 / burst0 on durable → `/work/results/bytes-<scen>-durable-<label>.json`; baselines `bytes-*-{temporal,durable}.json`. It runs durable-reducer 0da6db7 + the ABC sessions.py as of 4 Dec 16:18.

### Equal work, equal durability

Every comparison with Temporal uses:
- `BENCH_TEMPORAL_ARGS="--sqlite-pragma synchronous=FULL"`: Temporal's dev SQLite defaults to `synchronous=NORMAL` (no wait for the disk).
- on macOS, `DURABLE_FSYNC=plain` for durable, or the comparison is full fsync (`F_FULLFSYNC`, ~4.5 ms) against SQLite's plain one. On Linux both are the same sync.
- `BENCH_MODEL_MS=500`: with the default 0 ms stub, a durable turn ends before the next burst message lands, so nothing steers (an artifact, not a durable bug).
- the same scenario, the same number of turns and messages, checked in the result (e.g. 108/120 messages steered on both).
- one run per scenario is noise under ~10 %: run 3 when a number decides something.

## Numbers (4 Dec)

Prod (Temporal, `prod-swedencentral-1`, namespace `vibe-agents`, 7 days): 6.7 k sessions/day, 55 k turns/day, 2.1 M workflow tasks/day, 2.0 M activities/day, 1.7 k continue-as-new/day. Vibe Code = 64 % of the shared cluster's tasks. Worker 13.1 cores / 197 GB; Temporal server share 8.0 cores / 157 GB; Postgres share 7.3 cores / 99 GB; stored 3.27 TB. Update p50/p95 299 ms / 5 s; workflow task p95 697 ms; histories of 6-24 MB took 8-57 s per task (alert hfgh8). TTFT p50 1.6 s (the model sets latency). Estimated cost $3.5 k/month on Temporal vs $1.4 k on durable (−60 %), 75 % of it from storage and server.

Bench, VM, equal durability:

| scenario | Temporal | durable |
|---|---|---|
| vibebot_day turn p50/p95 | 1 197 / 1 866 ms | 988 / 1 472 ms |
| vibebot_day CPU/turn worker + server | 1 483 + 213 ms | 1 046 + 52 ms |
| big_outputs bytes/turn | 2.07 MB | 2.08 MB (3.57 before splice) |
| tool_storm bytes/turn | 3.3 MB | 0.4 MB |
| S1 (short session) bytes/turn | 32.7 KB | 48.6 KB |
| burst (500 ms model) bytes/turn | 181 KB | 244 KB |
| burst send p50/p95 | 192 / 391 ms | 248 / 316 ms |
| many_sessions throughput (24 sessions, 1 process) | 1.86-1.92 turns/s | 1.55-1.68 turns/s |
| server RSS | 229-272 MB | 55-214 MB |
| longest session (S3, Mac, no offloading) | dies at turn 191 (2 MB payload) | 300/300 |

S1 bytes per turn on durable, what is left: 20 KB model request held in the pending action (T06), 10.5 KB task STARTED/COMPLETED events (T07), 4 KB event outbox, ~4 KB record envelopes, 2.2 KB checkpoint splice. ~7 state commits per turn: the harness's own commits, made durable before it acts (the snapshot loop was not the cause).

Worker CPU (cProfile of the main thread, many_sessions, Mac, plain fsync, before the snapshot loop was removed, controller left out): durable-specific 26 % (`_persist` / `_changed_state` 13.8 s of 62: snapshot copy + `model_dump` + patch diff), asyncio loop 18 %, the agent itself 56 %. Native client calls run outside the GIL and are not in that profile. In the bench, the controller (SQLAlchemy, asyncpg, FastAPI, HMAC) shares the process: ~32 s of 94.

durable-reducer: 44 k acked sends/s on 3 nodes / 256 callers (Postgres in Docker Desktop: an upper bound). Failover: kill -9 of the leader → writes in 1.6 s; SIGTERM 34-391 ms; Postgres restart 0.7 s; standby promoted 676 ms. Simulations: 3 000 seeds per backend, 0 violations; two mutants (no LSN fence, no output gate) fail at seed 0.

## Decisions
- T29 (5 Dec): the Rust worker host (T30-T31) does not pay now: the durable host is ~3.5 % of worker CPU (T09), so ≤ ~35 ms/turn of 965 on vibebot_day (VM). Held unless main/Gabriel says otherwise.

- Build and own (Gabriel, 4 Dec). Restate is benched as a yardstick (T27-T28) only.
- Keep the hosted-entity model; v2 = per-session storage + shards (server, Rust), then a Rust worker host (last, gated by T29).
- Borrowed from Restate (page `durable-arch-review` v5): R1 shards, R2 per-entity state + trimmed log, R3 per-turn journal + suspension, R4 store outputs not inputs, R5 build pinning, R6 pause instead of fail, R7 SQL views + UI/CLI, R8 idempotency by time, R9 durable promises, R10 one Rust core under the SDKs. Not borrowed: Restate's own replicated log + RocksDB (Postgres is enough, ~25 activities/s needed), push to stateless HTTP handlers (long sessions in memory, on-prem behind NAT), a state value rewritten whole per set.
- Durable = every Runtime commit is durable before the Runtime starts the work it decided (the order Temporal's history gives). Done as Temporal does it: Runtime saves are queued in commit order (`sessions._persist` → `commit_nowait`), and `run_activity` waits for them (`execution.durable()`) before an activity starts. Awaiting each save (27 per vibebot_day turn) cost ~200 ms/turn on the VM.
- burst's awaited commits (10.7/turn) are Update answers, not snapshots.
- The bench runs controller, worker and clients in one Python process: it saturates at ~1 000 sleeping sessions on the Mac and ~300 on the VM, on both backends alike. Over that, numbers measure the bench (L03d).
- macOS `kern.ipc.somaxconn` = 128: thousands of concurrent client streams get "All connection attempts failed"; the bench bounds its client calls (`BENCH_CLIENT_CONCURRENCY`, default 64).
- Feedback loop: `cd agents/agents_controller && .venv/bin/python tests/workloads/loop.py quick` (~4.5 min on the Mac, `DURABLE_SERVER_BIN`, `TEMPORAL_TEST_*` set); `--runs 3` before deciding. One quick run vs another of the same code: up to ±35 % on a Mac.
- The VM is noisy on p95 (vibebot_day 1 494–2 834 ms across 3 runs of the same code): never decide on one run.
- Every timed wait > 0 is a server timer (`DURABLE_TIMER_MIN_SECONDS=0`).
- A durable Session's clock is its server's: `session_binding._build_determinism_source` gives the Core `LocalDeterminismSource(time_unix_ms=_workflow_time_unix_ms)` (execution.now() = `ctx.now_ms`). It was the worker's wall clock: deadlines didn't hold across workers, and the dev clock exposed it.
- Mid-turn safe points: every live action is `self.wait` or `self.sleep` (`runtime.py _is_suspendable_wait`). The model's `wait` reruns until an absolute deadline: a rerun wait adopts a kept timer of the same length, else one due within 1 s of its deadline.
- The model's `wait` tool exists only on an agent that hosts subagents (`sdk_session_api(..., subagents=True)` in tests); otherwise `InvalidToolCall: unsupported top-level tool "wait"`.
- Armed timers live in the session state `timers` (key -> [deadline_ms, duration_ms]) until their wait ends (`DurableTimers.arm/disarm/forget`, sessions.py `_committed_state()` = state + last sealed snapshot). A rerun wait takes back the oldest kept timer of the same length (`restored_timers`), so a restore never restarts a sleep. Seal the snapshot before reading `self._state` (a timer armed during the seal would be dropped).
- Lease TTL 10 s, owner renews every 3 s.
- Update results live in each entity (10 000 each), then by time (T14).
- Snapshot of the session = the continue-as-new input; no continue-as-new.
- Split agreed before the method change: the request rebuild (T06) is separate from the turn journal (T25); the journal stores outputs only. A suspend commit sends `pin=true` explicitly (T26), never inferred from an open journal.
- Postgres must run with `synchronous_commit = on` and a synchronous standby; an async failover can lose acked commits whatever the protocol does.

## Traps

- A workload is fair only if both backends do the same work: check `tool_calls` and `burst_steered` match. With an instant stub model a fast backend ends turns before the next message and runs more of them (burst: 240 vs 120 tool calls), which reads as a slowdown.
- Durable Session waits re-check on a timer (`AsyncioSessionExecution`): at 10 ms every live Session cost ~100 wake-ups/s per wait; it backs off to 250 ms now. A wait that needs faster wake-ups needs a `notify_changed`, not a shorter poll.

- Never run `ruff format` with the default config in durable-reducer: its 88-column limit rewrites whole files. Use `--line-length 120`, on your own files only.
- The skip-unchanged-snapshot counter hung one turn (120 s TimeoutError on turn 6) in 2 of 3 VM many_sessions runs, 0 of 3 without it; cause unknown, reverted. T09 must find it first.
- Long polls that wake themselves on every read spin and starve the Python dev server's 2-thread runtime (SDK tests hang).
- `decide_send` / `decide_update` treat an entity missing from memory as new (seq 1). With `evict_idle_ms`, `Core` refuses (`NodeError::NotLoaded`) any command whose records touch an evicted entity and any read of one; callers load first (`Node::ensure`, server `ensure`). A new command or read path on an entity must go through `run` or `read_on`.
- On demand, followers never tail (a row loaded after a checkpoint past their LSN would be newer than the records they replay): they recover with `recover_live` when they take the lead, and recover again if records landed meanwhile.
- Eviction needs the entity's row written: an entity in `dirty` or `unwritten` (image taken, rows not yet written) stays; `wants_checkpoint_to_evict` asks the flusher for a checkpoint so idle sessions do not wait for 50 000 records.
- The server's loader is a sync Postgres client: drop it off the async runtime (`Running::stop` does), or tokio panics "Cannot start a runtime from within a runtime".
- A scan of `ready` that skips pinned keys grows when a pinned build has no worker (T21). Watch the same-build move loop (VIB2-460) in T23.
- Turn journal (R3): does not pay here. State commits are already patches (the client diffs the dumped snapshot: `splice`, `append`, `set` per key), so a mid-turn Core checkpoint costs a splice the size of the new messages, the same bytes a journal entry holds; a journal plus a fold writes the turn twice (tool_storm +5 % bytes). Measured and reverted in T25 (patch in `plan/handoff/t25-turn-journal.patch`). Traps it found: the Core checks input IDs (`stale_input`), so a replay restores with `resume_input_id` = first entry − 1; the runtime changes the restored config at load (bash maximum, model facts, agent types), so a journal must fold under its recorded config right after `journal.load()`; tests that read `core_checkpoint` directly or monkeypatch `transaction.HarnessSession` need the folded checkpoint.
- Harness Core `read_file` test tools must return the whole `ReadFileTextOutput` (path, content, file_size_bytes, returned_bytes, offset, lines_read, was_truncated, total_lines, next_offset), else the call fails on its output schema; `build_test_config` caps a turn at 8 iterations (`settings.turn.max_iterations`).
- Harness Python tests: run with the agents_controller venv (the harness venv has no pytest); 294 `test_release_artifacts` failures there are a missing `python_minifier`, and ~36 others fail on HEAD too (sandbox helper, sign-in): compare against a `git archive HEAD` copy (copy `_native.abi3.so` in, `PYTHONPATH=src:.`) before blaming a change.
- Restate: a long-running exclusive handler that hosts the live actor fails (Restate replays its journal, the actor is not deterministic, and the journal grows like a Temporal history); a waiting exclusive handler blocks every other handler of the key, so no long-poll inside one; its timers use the real clock (the 3-day simulated-clock test does not apply); no non-durable pub/sub for ephemeral deltas.
- The engine prunes ephemeral deltas superseded by the next durable event, by design.
- After a failed fsync the node crashes and recovers; never retry an fsync (fsyncgate).
- Postgres in Docker Desktop has a cheap fsync that may not reach the drive: its throughput is an upper bound, not a durability claim.
- Profiles under cProfile miss Temporal's workflow threads and durable's native threads: compare wall-clock throughput, not profiler totals.
- Per-entity checkpoints: `Core::recover` sets the dirty set to the entities the replayed log touched (rows hold the rest); only an image moved from the old layout (legacy `updates`) writes every entity again
- The checkpoint meta image still holds `effects`, `timers` (the window), `updates` and `done_updates`: they grow with load until T11b.
- The bench stub model's state is per process: anything it counts per turn must also be readable from the request, or a durable Session resumed in another worker process looks broken (R05). Worker RSS per sleeping session measures the peak of concurrent Sessions kept by the allocator, not what a sleeping Session holds (0 after a collection).
- `VIBE_SESSION_BACKEND` accepts only `temporal|durable` until T27 adds `restate`; `_server_process()` in the bench finds the server by process name.

- Expiry rides on the timers: the `__expire` timer key is reserved (a client timer with that key would delete its entity); `Expired` needs `TimerChange::RemoveAll` in every store that pages timers.

- A dropped inbox poll releases ALL hosted leases of that worker name: worker names must be unique per process (two hosts sharing a name would fence each other on one blip).
- The Python client's polls run in executor threads: cancelling the asyncio task does not drop the HTTP request; only `abort_polls` (or process death) does.
- Docker here is OrbStack (context `orbstack`), not Docker Desktop. If the pg tests hang in `PgStore::reset` (connect) and `docker ps` hangs too, the engine is wedged: `orb stop && orb start`, then `docker start durable-pg durable-pg-standby`. Not a code bug.
- `__retry` is a reserved timer key like `__expire`. A paused entity is out of the schedule until `/v1/resume`; commits reset its failure count, so a flaky activation that sometimes commits never pauses.
- A leader must check the lease's `term` on every renewal: a lease that lapsed, went to another node (which wrote) and came back looks renewed, but the core missed those records and serves stale reads and leaves their work undone. `Leader::term` counts changes of hands (sim, Postgres column `term`, server role loop). Found by the 8-shard cluster sim (seed 1479), latent with one shard.
- Shards (T18): `shard_of(key, S)` in `model.rs` is FNV-1a 64 of `type/id` mod S; effect ids are `type/id/version/i`, so their shard is the hash of all but the last two segments. Until T19, sends must stay within one shard (the sim only makes same-shard transfers).
- Sharded server: polls fan out to peer leaders with wait 0 every re-check (100 ms) when nothing is local: chatty with many idle workers until T20 routes clients per shard. A forwarded call carries `x-durable-forwarded` and is never forwarded again.
- Cross-shard sends are exactly once only within the target's idempotency window (`idempotency_retention_ms`, 24 h; `dedup_cap` bounds memory): an outbox send stuck longer than that (its shard down a day) could land twice.
- The courier's calls to a peer use the first worker-or-admin token of the server's auth file (`Auth::internal_token`): every node needs the same tokens.
- The cluster sim's `idle` must check the lease holder: "any node that thinks it leads is quiescent" let a deposed idle leader end the drain while the real leader still had work.
- Build routing: the first poll of an unknown build makes it current (newest wins). A test or a rollout that wants an old build to stay current must call `/v1/builds` after the new build first polls.

- Restate yardstick (T27): `VIBE_SESSION_BACKEND=restate` needs `RESTATE_SERVER_BIN=~/projects/restate-bin/restate-server-aarch64-apple-darwin/restate-server` and `RESTATE_GATEWAY_DIR=~/projects/durable-reducer-hosted/tools/restate-gateway` (its own uv venv, py3.12, restate-sdk 1.5.5). Each test starts a restate-server (4 partitions, ~1-2 s) and the gateway; suites run ~2-3x slower than durable for that.
- restate-gateway: leases, ready set, ephemeral events, builds and worker liveness live in gateway memory (hints); the gateway's caches are fed by the handler itself (same process), and rebuilt at start from the admin SQL `/query` on `state`. That query fails until partitions have leaders: retry it. No effects, no dev clock (the 3-day timer test is skipped on restate), builds not durable.
- Restate K/V has no patch primitive: a state patch is applied in the gateway and the whole `snap` is written again; bytes per turn on Restate will reflect that (T28).
- Use `enable_lazy_state=True` on the Virtual Object: eager state loading ships every key (all `ev/<n>` events) on each invocation.

- VM Restate (T28): binary `/work/t28/rs/restate-server-aarch64-unknown-linux-musl/restate-server` (1.8.1, sha256 checked against the release), gateway venv `/work/durable-reducer/tools/restate-gateway`, the fixture patch applied to `/work/dashboard`; `/work/t28/run.sh` runs 3 rounds × 5 scenarios × {temporal, durable, restate}; `/work/t28/med.py` writes `/work/t28/median.json`. The VM tree is older than #93480's head (sessions.py, durable.py, engine.rs differ): compare backends within one VM run only.

- Kairos (T28a): build with `PROTOC=$TMPDIR/protoc/bin/protoc PROTOC_INCLUDE=$TMPDIR/protoc/include cargo build --release -p kairos-test-server` in `dashboard/kairos` (protoc 29.3 downloaded to durable-proto's $TMPDIR; no protoc on the Mac; rust toolchain 1.98 auto-installs). Runner: `TAG=kairos TEMPORAL_TEST_SERVER_PATH=<kairos-test-server> $TMPDIR/t-suites.sh` (Temporal backend, 7 suites).
- #93480 body: durable-synthesis rewrites it (5 Dec, from 14:50): send them changes by message instead of editing until they hand it back.

- VM T28b: Kairos built at `/work/t28b/kairos/target/release/kairos` (protoc in `/work/t28b/protoc`); `temporalio/auto-setup:1.29.1` pulled; `/work/t28b/run.sh` (all three) and `run-pg.sh` (Postgres rows only). Kairos refuses a superuser DB role: `migrate --grant-to kairos` as superuser, serve as role `kairos`. Uploading a file to `/work/t28*` does not install it: copy it into `/work/dashboard` and check its md5 there, or the run silently uses the old bench (it happened: the first Postgres rows were SQLite runs). On the VM, `pkill -f <script>` also kills the sandbox_exec shell whose command line names it: kill by pid.
- T28 Temporal-SQLite rows ran at `synchronous=NORMAL` (VM run.sh had no BENCH_TEMPORAL_ARGS); equal-durability Temporal rows are T28b's.

- Fact (T20, 6 Dec): 3 nodes x 8 shards on separate VMs carry the projected vibe.work peak (32.7 turns/s, ~9 500 in flight) at 0 failures, commit p99 7.7 ms, ~13 % CPU per node; 1 shard holds it too but with p99 ~1.1-1.3 s on sends and commits. `crates/host/examples/turnload.rs` is the load.
- Trap (T20): a `/v1/commits` batch holds entities of many shards; the server splits it by shard (DR bfc0b19). Without that, batched commits outside shard 0 fail `not_found`.
- Trap (T20): shard placement: each node takes its preferred shards at once only if the nodes start within a lease of each other; Blokhus exec calls run one at a time, so start them back to back without sleeps and check `/v1/health` (leader per shard) before a run. Blokhus T20 VMs had no curl/wget/ps: python3 urllib, /proc.
- Fact (R06, 6 Dec): the bench's controller ran with the tests' DB pool 5 + 5; prod is 20 + 20 (`POSTGRES_POOL_SIZE`, `POSTGRES_POOL_MAX_OVERFLOW`). With 10, triggers 200 durable (Mac) 1.37 turns/s, p50 93 s; with 40, 2.45 turns/s, p50 59 s. The bench now sets 20 + 20 (DASH f8502dc0544a).
- Fact (R06): sniffio was missing from agents_controller: httpcore retried `import sniffio` on every lock, ~20 % of the bench process CPU (92 k failed imports, 57 of 291 s). Installed in the bench venvs (both backends); prod PR #94585 by sniffio-fix.
- Bench (L03d): `BENCH_CLIENT_PROCESSES=N` runs the clients in N processes (`workloads/clients.py`, `client_proc.py`), a TCP coordinator lines them up after the warm-up and for lockstep turns; their CPU is `cpu_ms_per_turn.client_processes`.

- Fact (R06, 6 Dec): with ONE controller process the bench's lockstep triggers pass up to 200 Sessions on both backends (VM, 8 vCPU); at 300+ both time out. At 200: durable 0 failures, p50 −2 %, CPU +22 %, stored −63 % vs Temporal.
- Trap (L03d): an extra Temporal controller numbers relayed worker events from the first it sees: start it before any Session starts, or its event stream waits forever.

## Where things are reported

- #93480 body: the gap table (G1-G9), the guarantees table and the perf/cost tables. Update rows in place; give each number its kind (measured / extrapolated / estimated).
- bise page `agent-sdk-durable` (latest v10, HTML in durable-proto's `$TMPDIR/agent-sdk-durable-v10.html`): results for Gabriel.
- bise page `durable-arch-review` v5: the architecture and the plan this list comes from.
- #93480 body is shared with durable-synthesis: fetch fresh, edit, then diff against a second fresh fetch before `gh pr edit` (only your lines must differ).
- Bench turn ids: `SessionClient.run_turn` events carry the turn as `event.payload.turn.id` (no `turn_id` attribute); model requests carry `request.turn_id`. Awaited commits are timed per `HostedContext.key`, in the bench's process only (not with BENCH_WORKER_PROCESSES).
- DR: never run `cargo fmt` either: the tree is not rustfmt-clean, it rewraps untouched files (engine.rs, model.rs, hosted.rs, timers.rs). Format by hand.
- DR simulation: `SIM_SEEDS=3000 cargo test --release -p durable-engine --test simulation` ≈ 60 s on the Mac (both backends). Mutants go through `SimDbFaults` fields (test-only sim store), not production code.
- DR engine mutants: feature `mutants` (on only through the engine's own dev-dependency), thread-local switches in `engine::mutants` (SKIP_LEASE_TOKEN, SKIP_HOSTED_VERSION); simulation helper `mutant_failures(&[..])` runs 10 seeds per backend and replays the first failure.
- A hosted owner can get `NotFound` on commit after a failover: the deposed leader granted a lease on an entity whose first send never became durable. Treat it as a lost lease.
- Python JSON equality traps: `True == 1`, `1 == 1.0`, also nested (`[True] == [1]`). Compare JSON with types (`_patch._same`) or `json.dumps(sort_keys=True)` in tests.
- DR python tests: `packages/python/.venv/bin/python -m pytest -q -p no:cacheprovider tests/` (40 tests, ~30 s); hypothesis installed there; `PATCH_CASES` sets the patch property's case count.
- The durable session snapshot comes from `session_binding.snapshot_for_continuation()` (Agents SDK), not from `hosted_session.snapshot_continuation()` alone: it takes the runtime sink's latest state. Changes to what a saved state carries must go through `RuntimeSessionState.without_model_input()`, which both use now.
- `BENCH_COUNT_COMMITS=1` + `durable_commits.patch_bytes_per_turn` names the state keys that cost the bytes: the fastest way to find what to cut.
- Upload to the Blokhus VM without the content passing through the model: in run_typescript, `const b64 = await bash('tr -d "\\n" < file.b64')`, then `tools.blokhus_a15b.sandbox_write_file({..., content: b64, encoding: 'base64'})`; check md5 on both sides. The VM has no git remote, no curl.
- Build moves (T23): the server sends `InboxBatch.move_to` whenever the target build differs from the pinned build (else the owner's); the worker only requests a continuation, which the Runtime honors between turns, so a turn never moves mid-way. Loaded sessions stay pinned (start and restore commit `active=True`); only the continue-as-new commit unpins (`pin=False`). Don't stop `_dispatch` for a move (unlike idle unload): a mid-turn timer item must still reach the run.
- `handlers_running` counts Update/Signal handlers only, not a turn driven by the run loop: it is no "turn idle" signal.
- Approvals: a PythonTool asks for approval in `permission_mode="ask"` only with `model_access="direct"`. Callback answers are Updates (`submit_callback_result`, verdict accepted/settled/unknown/rejected); `WorkflowCallbackStore` now rides in `WorkflowContinuationState.callbacks`, so both backends' continue-as-new carry it.
- `test_real_sdk_session_messaging.py::test_messages_to_one_child_keep_order_while_another_child_proceeds` is flaky on durable (1 timeout in a full suite run, 3/3 alone).
- The durable host's carried continuation is a `SessionWorkflowStartInput`; the Runtime state is at `continuation_state["hosted"]["state"]["runtime"]` (plain dict), `turns_to_drive` non-empty = mid-Turn; an encrypted Session has `encrypted_continuation_state` instead (opaque).
- Rust worker host (T30): `DURABLE_RUST_HOST=1` swaps `Host` for `_rhost.RustHost`; `DURABLE_BATCH_COMMITS=0` turns cross-session batching off; `DURABLE_HOST_COUNTERS=<file>` appends `(commits, requests)` at stop. Wheel: `cd packages/python && env -u UV_EXTRA_INDEX_URL uvx maturin build --release --offline -o $TMPDIR/wheels`, then `uv pip install --no-deps --reinstall` into both DASH venvs.
- Trap (T30): a renew loop must never drop a finished entity's inbox poll: the server releases all of a worker's leases on a dropped poll.
- Trap (T30): a Rust flusher that answers fast makes smaller commit groups than the Python one (more requests and bytes); and a state that crosses PyO3 as JSON costs more Python CPU than the Python patch diff it replaces.
- Rust host (T31): `RustHostedContext.commit_nowait(state_json=...)` takes the state as JSON text; DASH `sessions.py` uses it when `ctx.accepts_state_json` and the Session is not encrypted (`_sealed_json`, `_state_change()`). `DURABLE_FLUSH_LINGER_US` (default 2000) sets the flusher's wait after a landing.
- Fact (T30-T31): the Rust host gives no per-turn CPU gain on one session (≤ ±2 %); with 24 sessions in a process it gives −10 % worker CPU, −28 % p50, +20 % throughput. `model_dump_json` of the snapshot is not cheaper than `model_dump` + the Python diff.
- T20 VMs (Blokhus, amd64, 8 vCPU / 16 GiB, qos shared, `network_groups: ["durable-t20"]`): t20-build `sbx_8f39e17b92d941b388c561347be84cac`, t20-pg `sbx_73cd529623ef4173ae194ce83d36cf97`, t20-n0 `sbx_85e947261e6744a2bc19a5dd026a4a4d`, t20-n1 `sbx_8ae5a202e13a4707861b636cace07878`, t20-n2 `sbx_cfb691ce5281433387be19937c292740`. Delete all five when T20 ends. arm64 had no room; `qos_class: dedicated` has no arm64 node. VMs reach each other on the 10.250.x address (second of `hostname -I`); `aliases` resolve only inside their own VM. All five landed on one physical node.
- burst's turn time is only comparable when both backends make the same model calls: check `model_calls` (stub counter, DASH 034508c7aae5) and `burst_steered`; messages sent one after the other span burst × send latency and can spill into a second model call.
- N controllers in the bench each hold up to pool+overflow connections (40 as deployed): the test Postgres needs max_connections above 100 past two of them (`TEST_POSTGRES_MAX_CONNECTIONS`, the bench sets 100 + 60 per controller, DASH 0e636f9b073f); 'too many clients' in a controller log means this, not a backend fault.
- A hosted commit's patch is checked by its size change (`StatePatch::size_change`) against `Engine::state_bytes` (volatile, by snapshot version; a miss serializes once). An op that reaches what an earlier op of the same patch changed returns `None` → checked on a copy. Since R3 the patch is patch.ts's (`durable_patch::diff`) and the size change is `durable_patch::size_change`: a diff's ops are disjoint but for array items added at the end or removed from the end in order, which it accepts; keep it so, or the leader falls back to O(state) again.
- Gabriel (6 Dec): keep every SDK and platform (TypeScript SDK, Node binding, Python classic Worker/Entity, examples/vibebot): multi-platform matters to him. Debt work may remove internal dead code only; list any feature or platform removal to main first. The reducer model lives in `crates/engine/src/engine/reducer.rs` (K2), its SDKs stay.
- DR branch (K6, 6 Dec): `main` holds everything (merged 3e8f03b); `hosted-entities` was fast-forwarded to it and the `~/projects/durable-reducer-hosted` worktree still checks it out: commit DR code on main in ~/projects/durable-reducer, then `git push origin main main:hosted-entities` and `git merge --ff-only origin/hosted-entities` in the hosted worktree; committing on hosted-entities while main has plan commits forks them (it happened once: merged in 175206a).
- A durable Session's run torn down by its host (worker stop, hand-off, lost lease) is evicted, not cancelled: its waits raise `RunEvicted` (BaseException), so product code's `except CancelledError` (stop, close) never runs on a crash. Only a CANCEL inbox item cancels the run (K10).
- Trap (P1, 6 Dec): Blokhus forks of one snapshot may all land on one physical node; 5 bench VMs there made Temporal itself 15-90 % slower than the 5 Dec VM. Compare a re-measure to an old one by the durable/Temporal ratio of each run, never by absolute numbers; a clean before/after runs both builds on the same VM, alternating.
- Trap (P3, 7 Dec): `handlers_running` misses a Turn driven by the run loop, so an idle unload can be asked mid-Turn; the Runtime may then close between two steps (no live work). Such a run must stay active: `sessions._wakes_itself` leaves it inactive only between Turns or when every pending action is a committed wait.

## Patch format (phase R)
- `crates/patch` ports patch.ts with its quirks on purpose: a replace at `"/"` is the root (so the root key `""` cannot be replaced, it replaces the root); a literal root on either side is one root replace even when equal; an object root that becomes an array (or the reverse) gives one `replace ""` per old key, then adds (TS misses the new state there, 19 of 600 random cases); numbers compare as JS numbers.
- Fixtures: `cd tools/patch-fixtures && npm ci && npx esbuild src/gen.ts --bundle --platform=node --format=esm --outfile=/tmp-dir/gen.mjs && node gen.mjs > ../../crates/patch/tests/fixtures/patch-fixtures.json`; `src/patch/*.ts` are copies of the dashboard's `ts/packages/common/src/utils/patch/`.
- Cross checks: `cargo run -p durable-patch --example diff_fixtures -- <fixtures>` then `check.ts` (patch.ts) and `check_python.py sdk|harness` (run from DASH `agents/` with `agents_sdk/.venv/bin/python`; the harness venv lacks pydantic).
- JS object keys: integer-like keys come first in JS; serde_json keeps insertion order. Only matters for byte-exact cross tests, which read the order from the JSON file.
- `test_real_sdk_session_durable_faults.py` (and test_durable_suspend_pinned, test_durable_build_move) hard-code `~/projects/durable-reducer-hosted/target/release/durable-server`, whatever DURABLE_SERVER_BIN says: sync and build the hosted repo before running them.

## Phase R / R6 facts (8 Dec)
- `Entity.log` / `log_bytes` are dead: never pushed or incremented (so `snapshot_required` never fires). The patches live in the WAL Committed records. ca7a01a (EntityView.log_bytes) reverted.
- The file WAL keeps only the latest image (`checkpoint`) plus the segments written since; the image is written every 50 000 records or 64 MiB (node-wide, fixed, no measurement behind it). Disk at one session = WAL until the first image.
- One session's image is mostly durable events: event_retention 100 000 per entity, and nobody calls trim_events. The only reader is the controller (`DurableSessionWorkflowEventsClient`, cursor from the projector).
- Bench: `BENCH_WORKER_PROCESSES=1 BENCH_CLIENT_PROCESSES=1` = −36 % wall time, same bytes. `BENCH_COUNT_COMMITS` only counts in-process commits (with worker processes it reads ~1/turn: wrong); decode the WAL instead (`$TMPDIR/r6/walstat.py`, frames = u32 len + u32 crc + JSON). A wrapper script as DURABLE_SERVER_BIN can add server flags (`--checkpoint-every 500`). `durable-server --help` starts a server (no help flag).
- Long runs are slow because of the agents controller and the bench client (about 460 internal HTTP requests per turn, cost growing with history), not the durable server (~25 ms of commits per turn).
- Killing a bash script's top pid does not stop its `( ... ) &` subshells: one ran the next phase (switched DASH to the before variant). Kill the whole tree.

## S4 storage (8 Dec)
- Temporal tool_storm fails at turn 96 every run (alone too): session runtime_failed / internal_error (workflow returns a failed output; reconciler would say workflow_crashed if the workflow itself FAILED). Not the blob limit: max payloads 1.15 MB continue-as-new, 0.72 MB activity (warn 512 KB, error 2 MB). ROOT CAUSE (8 Dec 22:14): agents_sdk session_binding.py ContinuationTooLargeError: continue-as-new input > CONTINUATION_PAYLOAD_LIMIT_BYTES (2 MiB - 64 KB) -> session failed internal_error. Log: session_continuation_too_large encoded_bytes=2275581. To see worker logs run BENCH_WORKER_PROCESSES=0 with -s --log-cli-level=WARNING.
- Do not claim 'failures come from 6 runs in parallel' without a single-run check.
- s4k scripts: $TMPDIR/s4k/table.py, build_block.py (writes comparison storage_s), t100.py.

## K phase: 3-way re-measure Temporal / Kairos / durable (10-11 Dec)
- Results: bise page durable-3way-metrics; table sent to durable-notion-draft ($TMPDIR/k/kairos-appendix.md, summary.json, cold-each.json). VM sbx_3d4cd91062334c8ab896fb1634423f5d deleted.
- Kairos hangs when the worker runs in its own process (BENCH_WORKER_PROCESSES=1): only StartWorkflowExecution reaches it. Run it in-process (bench honors BENCH_TEMPORAL_MAX_CACHED in-process since DASH d4375805ecc9).
- Kairos needs ?sslmode=disable on a plain Postgres; Temporal auto-setup's frontend must stay on 7233 (history owns 7234).
- Temporal and Kairos stop at turn 870/1000 on long_session (continue-as-new payload > 2 MiB - 64 KB). 76/278 were before the harness fix.
- Storage: compare Kairos with Temporal on Postgres (TOAST compresses): 261 vs 104 vs durable 6.2 KB/turn.
- Cold wake (wake_late_ms_each, DASH 616a5ba3de4f): Temporal/Kairos replay 0.5 s at ~3 MB to 4.3 s at ~35 MB; durable flat 0.06 s.
- Traps: pgrep -f '<pattern>' inside a sandbox_exec matches its own shell command line and kills it; editing a running bash script is unsafe, switch with a separate script.
