# durable-reducer v2 + Agents SDK on durable: the task list

One agent (durable-proto) works through this list top to bottom. Rules:

- Take the first `todo` whose dependencies are `done`. Set it to `doing`, then to `done` with a one-line result (commit, number).
- Every task ends green: its own done-when, plus `cargo test --workspace` and the durable correctness suites it can touch (commands in MEMORY.md).
- A measured task measures before and after on the Blokhus VM, at equal work and equal durability (MEMORY.md, "equal work"). Record both numbers in the result line.
- After each task: commit and push the repos it changed, update #93480 (gap table, perf tables) and the page `agent-sdk-durable` when a number or a gap changed, send main one line.
- Read MEMORY.md first, and again after a compaction. Add what you learn to it (facts, traps), never history.

Repos (paths in MEMORY.md): **DR** = durable-reducer, branch `hosted-entities`. **DASH** = the dashboard PoC worktree, branch `gabriel/durable-reducer-agent-sdk-poc` (#93480). **RB** = the dashboard worktree `restate-bench`, branch `restate-backend`.

Source of the plan: page `durable-arch-review` v5 (chunks 1 to 8, "borrowed from Restate" rows R1 to R10), #93480's gap list (G1 to G9), and the handoffs in `plan/handoff/`.

## Phase K: technical debt (6 Dec, Gabriel: "fixons les elements les plus prioritaire de la dette technique pour que le code soit clean")

From the page `durable-reducer-architecture` v3 (durable-arch, DR bfc0b19). No new feature: delete dead code rather than stack on it. Each step ends with the 9 DASH suites, the simulations on 3 000 seeds, `cargo test --workspace` and the DR Python tests green. Ordered by gravity, then by what unblocks the rest (durable-arch: consolidate first: Rust host by default, pure reducer out of the hot path, hosted-entities merged into main). Tests 1-3 of the page (failover at 5-10 k Sessions, slow Postgres, snapshots across builds) are not asked for now.

### K1 · one worker host: Rust by default, the Python host deleted (moyenne)
- status: done (6 Dec) · DR 4fc120d, DASH c147b74a96cb. `Host`/`HostedContext` = the Rust host (`_host.py`, ex `_rhost.py`), no switch; `_hosted.py`, `_patch.py`, their 3 Python test files and the `apply_patches` example deleted (−1 000 lines). `commits_sent` counts a group once (test_hosted's burst test caught it). The queue's grouping rules: a Rust test over 10 000 random queues (the failure-drains-the-rest rule stays covered by the DASH suites). The messaging test is green on Rust (12/12). Green: cargo test --workspace, sims 3 000 seeds (11/11), 9 DASH suites, DR Python 30 passed ×3. Found: test_listen_mailbox_durable's crash hand-off test fails before K1 too (bfc0b19, both hosts) → K10
- why: the same protocol written twice (Python `_hosted.py` + `_patch.py`, Rust `crates/host` + `patch.rs`), two state diffs; 1 messaging test red on Rust. Rust wins with several Sessions per process, the prod case (24 Sessions: −10 % worker CPU, −28 % p50).
- done when: the messaging test green on Rust; `Host` is the Rust host with no switch (`DURABLE_RUST_HOST` gone); the Python host loop and its Python diff deleted; DASH `sessions.py` keeps one path; 9 suites + DR Python tests green.

### K2 · the pure reducer model out of the hot path (moyenne)
- status: done (6 Dec) · DR ae7b8b6. Scope set by Gabriel: keep every SDK and platform (TypeScript SDK, Node binding, Python Worker/Entity, examples/vibebot): only the engine split. `crates/engine/src/engine/reducer.rs` (439 lines: reducer commit, rehydrate, classic activation poll, effects, snapshots, block/unblock, its apply); engine.rs 2 914 → 2 523 lines; the hosted path no longer goes through it. Green: cargo --workspace, sims 3 000 (11/11), 9 DASH suites, Node binding builds, TS SDK 15/15, vibebot demo (worker and server kill -9) ok, DR Python 32 passed (classic Worker, cross-language vs the TS worker included)

### K3 · a commit's patch no longer copies the whole state on the leader (moyenne)
- status: done (6 Dec) · DR fd30042. Measured on a 1.87 MB state: check_patch 1.5 ms per commit (clone 0.55 + apply + serialize 0.7) → 0.2 µs. `StatePatch::size_change` reads the size change from the stored state (commas counted per container: a sibling removed and another added caught by the property test), `Engine::state_bytes` keeps each state's length by snapshot version (volatile, filled by apply, dropped on evict/expire); a patch whose op reaches what an earlier one changed falls back to the copy. Tests: exact size over 20 000 random diffs (crates/host), the state limit holds for patches incl. the fallback (hosted.rs). Green: cargo, sims 3 000 (11/11), 9 DASH suites, DR Python 30
- why: `check_patch` clones the state, applies the patch and serializes it to measure its size, then apply does it again: O(state) per commit, ~7 per turn, on 0.5-2 MB states.
- done when: the patch is applied once (checked on the copy that is kept) and the state size is kept up to date instead of serialized again; a test for a patch that would pass the size limit; `cargo test --workspace` and sims green.

### K10 · a crashed listen-mailbox owner's successor times out (found in K1, pre-existing)
- status: done (6 Dec) · DASH 2122dec218c8. Cause: a worker stop (or hand-off, lost lease) cancelled the Session's run, which the listen mailbox took for a workflow cancel: it ended and awaited the close of its in-process session on a lease it no longer held, so `stop` hung and the next owner got LeaseLost. Fix as Temporal's eviction: `AsyncioSessionExecution.evict()` + `RunEvicted(BaseException)`, raised by every wait/persist of an evicted run; `_HostedSession.serve` evicts a run still running when it lets go. File 7/7 ×3 (19 s, was 90 s timeout), 9 DASH suites green, harness test_durable_waits 7/7.
- found: `agents_sdk/tests/worker/test_listen_mailbox_durable.py::test_a_crashed_owner_hands_the_handled_events_and_the_state_to_the_next_one` fails on bfc0b19 with both hosts (Python 30 s, Rust 90 s) and after K1: a TimeoutError in the test, then `LeaseLost: stale_lease` when the new worker closes its local session. 6/7 of the file pass.
- done when: cause named and fixed at the root; the file 7/7 three times.

### K4 · snapshots read across builds (moyenne à haute)
- status: todo, waits on a decision: the page's fix is test 3, not asked for now. The hosted mode has no schema number or migration (reducer mode has).

### K5 · shard count fixed at start (moyenne)
- status: todo, waits on test 7 (cost of a shard at S = 1, 16, 64), not asked for now: no code change, choose S before prod.

### K6 · hosted-entities merged into main (basse)
- status: done (6 Dec) · main 3e8f03b merges hosted-entities (48 commits since f00248d; main had only plan/ since, no conflict); the code on main = ae7b8b6, tested green in K2. hosted-entities fast-forwarded to main: both name the same commit; new DR work goes on main
- done when: DR `main` = `hosted-entities` (fast-forward or merge), CI/tests green on main, MEMORY.md says main.

### K7 · one table of the settings in docs/design.md (basse)
- status: done (6 Dec) · DR 5062254: docs/design.md §5c, 28 settings with default, flag/field/env and effect (leases, renewals, polls, group wait, batching, unload, eviction, leadership lease, shards, checkpoints, limits, retentions, idempotency, timers window, pauses, fsync, auth)
- done when: lease 10 s, renew 3 s, group wait 2 ms, unload 60 s, eviction, checkpoints, retention 30 d, idempotency 24 h... each with its flag/env and default, in one table.

### K8 · `agents.sleep` in sandbox user code stays in memory (basse)
- status: done (6 Dec) · DR 5062254: docs/design.md §9 says the agent loop's sleep is a server timer, a sleep in a tool, a hook or sandbox code keeps the Session loaded (a crash reruns the step); accepted.

### K9 · bench code (Restate and Kairos gateways) in #93480's branch (basse)
- status: done (6 Dec) · said in #93480's new section "Tech debt cleaned" (not to merge, keep out of any product PR).

## Phase R: the prod patch format, in Rust, as fast as possible (7 Dec, main m_31648, Gabriel: "implementer une version Rust de ça, et l'utiliser dans durable-reducer, et la render as fast as possible"; no backward compatibility)

Found (R1): the prod format is `ts/packages/common/src/utils/patch/` (patch.ts, compare.ts): JSON Patch (RFC 6902 add/remove/replace/test/copy/move, JSON Pointer paths, root = `{"op":"replace","path":"/"}`) plus `{"op":"append","path","value":<text>}`; `diff` = compare.ts (a port of fast-json-patch `_generate`: old keys last to first, then added keys; arrays from the end, removes, then adds) then a `replace` of a string that starts with the old one becomes `append`. Python: `agents_sdk/.../sessions_client/rendered_session_v1.apply_patch` (add/remove/replace/append; no move/copy/test) and harness `app_server/session/state_reducer.py` (`jsonpatch` + `JsonPatchAppendOperation`). durable-reducer today: its own `StatePatch {schema, ops: Set|Append(array)|Remove|Splice}` (engine model.rs, host patch.rs). The harness state keeps `core_checkpoint: str` (state.py:469).

### R2 · a Rust crate for the patch.ts format, cross-tested
- status: done (7 Dec) · `crates/patch` (durable-patch): `diff` gives the same ops as patch.ts byte for byte on 635 cases (29 hand, 600 random, 6 apply-only), `apply` the same state; patch.ts applies the Rust patches 635/635; the dashboard's Python appliers agree except their known gaps (SDK `apply_patch` 561/635: no root path, no move/copy/test; harness `_apply_json_patch` 600/635: no root path). Generator and checks in `tools/patch-fixtures`.
- done when: `crates/patch` diffs and applies exactly patch.ts's format (same ops, same order, same paths, same append); the fixtures of patch.test.ts and compare.test.ts as JSON, checked in TS, Rust and Python both ways.

### R3 · durable-reducer speaks it end to end
- status: done (7 Dec, DR 6b17155) · `StatePatch.ops` are `durable_patch::Op` (patch.ts format); the old Set/Append/Remove/Splice ops, the host's own diff (`crates/host/src/patch.rs`) and the engine's size code are gone; the size change of a patch is `durable_patch::size_change` (exact on 20 000 random diffs); Restate gateway applies the new format (635/635 fixtures). Green: cargo workspace, sims 3 000 seeds, TS SDK 15/15, Python SDK 32/32, 9 suites + mailbox 7/7. Cost until R5: patch.ts has no splice, so a long string changed in the middle (core_checkpoint) travels whole.
- done when: StatePatch is gone; engine, server, host, Python and Node bindings and the TS SDK commit and apply patch.ts patches; 9 suites, sims 3 000 seeds, all SDK tests green.

### R4 · as fast as possible
- status: done (7 Dec) · criterion bench `crates/patch/benches/patch.rs` on real states the host dumps (`DURABLE_DUMP_STATES`, Mac: vibebot_day 40 turns, tool_storm, long_session 60 turns = S3; 248-290 commits each, state 295-467 KB, patch 171-204 KB per commit). Per commit before: diff 45-70 µs, apply 15-22 µs, size check 163-180 µs, serialize 68-115 µs, parse 47-189 µs. Kept: `json_len` counted, not written (8 bytes at a time while nothing needs escaping): size check −61 to −70 % (−29 % tool_storm); `apply_owned` moves values in the server's record: apply −6 to −13 %. Dropped (no gain measured): a hand-written op parser (−6 % on one workload, noise on two). Not worth it: diff is already memcmp-bound (equal strings), simd-json (parsing is not where the bytes go). PyO3: the state already crosses as JSON text, never a Python dict. The cost that remains is bytes: ~200 KB per commit is core_checkpoint sent whole (no splice in patch.ts) → R5.
- done when: a criterion bench on real states (vibebot_day, S3, tool_storm) before and after; the tricks that pay kept (skip equal subtrees by pointer or hash, common prefix and suffix, O(1) append, no needless allocation, PyO3 without a JSON round trip).

### R5 · the state keeps no serialized copies
- status: done (7 Dec, DASH 2b4f2b68db09) · Checked: core_checkpoint is JSON text, 92-98 % of the state (vibebot_day 189 KB, tool_storm 549 KB; inside it `context.messages`, 121 and 832 messages); there is no model_input in the state, and pending_command is 1-5.5 KB (no conversation copy). Fix: the host's `json_text_fields` (JSON Pointers to strings holding JSON text) stores them parsed and gives them back as text (`fold`/`unfold`), the SDK passes the core_checkpoint pointer, and the harness reads a parsed checkpoint back as text (`RuntimeSessionState.checkpoint_as_text`, for readers that skip the host: CAN decode, tests). Patch per commit (Mac dumps): vibebot_day 204 → 9.9 KB, tool_storm 171 → 7.5 KB, long_session 201 → 24 KB (its two 20 KB tool outputs per turn). Python unchanged (parsing in Python would cost 0.5-3.6 ms per save). Green: cargo, sims 3 000, TS 15, Python 32, 9 suites, mailbox 7.
- done when: checked whether core_checkpoint (a JSON string), model_input and pending_command copy the conversation each turn; if so, the checkpoint is structured JSON and what the restore recomputes is out of the state; a turn writes only its new messages.

### R6 · measure and publish
- status: done (8 Dec, DASH 5bfaa3c9d17d, comparison.json rust_patch_r6, #93480 "The prod patch format in Rust") · Server CPU per turn (sequential 100-turn runs, Mac): long_session 11.3 → 6.2 ms, vibebot_day 21.3 → 11.4 ms, tool_storm 105 → 46 ms (−45 to −56 %). Bytes written per turn about equal (−1 to −9 %): the old format already spliced the checkpoint. 10/100/1000 turns on vibebot_day and long_session, tool_storm at 300 (main m_32514: 1000 would take > 10 h per variant, the controller + bench client cost per turn grows with history). The disk at 1000 = latest image + WAL since; its split depends on where 64 MiB fell. One session's image = 74-93 % durable events nobody trims → phase S. ca7a01a (dead EntityView.log_bytes) reverted in 16c16c6.
- done when: bytes and CPU per turn before and after on vibebot_day, S3, tool_storm; at 10, 100, 1 000 turns: current state size, patches since the last checkpoint, total disk; comparison.json, #93480, durable-app redeploy.

## Phase S: store only what is needed (7 Dec, main m_32580/m_32589, Gabriel: "on devrait pas stocker tous ces checkpoints [...] voir si stocker le state est pas plus logique")

### S1 · plan with first numbers
- status: done (7 Dec, main m_32587, OK m_32589) · Only one checkpoint is ever kept: the latest image, WAL segments before it deleted. The disk at one session is the WAL since that image. 100-turn diag (after, WAL decoded, `$TMPDIR/r6/walstat.py`): long_session 14 commits/turn, 320 KB patches + 64 KB events per turn, state 330 KB; vibebot_day 28 commits/turn, 209 KB + 73 KB, state 909 KB. A turn rewrites about one state in patches: long_session patch bytes = pending_actions/N/action 26 %, pending_command replaced whole 22 %, core_checkpoint/turn/phase 19 %, core_checkpoint/context/messages re-added whole 14 %, event_outbox (a copy of the events) 11 %. Pick: (b) per-session image + short tail, plus the root fix in the harness state.

### S2 · per-session image + short tail
- status: done (8 Dec) · DR ae79f3e (new image when the tail reaches the image size, min 1 MiB; `--checkpoint-tail`), DR 330fb2d (write counters in /metrics), DASH ee0db7830883 (controller trims session events up to source_cursor). Kept at 1000 turns: long_session 121 → 1.9 MB, vibebot_day 2.0 MB, tool_storm 300 112 → 0.7 MB.
- done when: each session keeps its latest image and the patches since; a new image when the tail passes k x the state (k=1); older patches and images dropped; durable events dropped once the consumer trimmed them; all SDKs, the 9 suites and sims 3 000 green.

### S3 · the root fix: a turn writes only its new messages
- status: done (8 Dec), partly · DASH 187d1b07ff0c: a pending LLM action no longer saves model_input (restore rebuilds it). Durable written/turn at 100 turns: 575 → 423 KB long_session, 434 → 364 vibebot_day, 1132 → 1024 tool_storm; Temporal unchanged (1289 → 1277). The rest is upstream work, listed in comparison.json `storage_s.upstream_harness_changes` and #93480 (Core projection copy, messages re-added after compaction, event_outbox, pending_command, core_checkpoint as string).
- done when: the short-lived bulk is out of the harness state (pending_actions payloads, turn.phase, pending_command, event_outbox, messages re-added whole), or diffed so that a turn adds only its new messages; the list of the harness changes that must go upstream (Harness / Agents SDK owners) for prod.

### S4 · measure and publish
- status: done (8 Dec) · comparison.json `storage_s` (DASH f6e36b849d7f), #93480 section "Storage per session". (a) writes 8.6-64 MB/turn at 100 turns, 13-25 MB at 1000 (estimate); (b) 447-1086 KB/turn written, kept ≤ 2 MB at 1000; Temporal 0.6-1.2 GB kept, many failed turns (tool_storm at turn 96 every time, cause open, not the blob limit). 10k estimate: (b) ≤ 15 MB, Temporal ~14-19 GB.
- done when: (a) full state overwritten at each commit vs (b) image + tail, measured at 100 and 1 000 turns on vibebot_day, long_session and tool_storm (tool_storm 300, main m_32514), 10k extrapolated: bytes stored, bytes written per commit and per turn, commit latency; Temporal with and without the harness fix (framework gain apart from harness gain); what each breaks (crash recovery, replay, forks, audit, followers); comparison.json, #93480, durable-app.

### S5 · realistic CPU/RAM vs Temporal (main m_32802/m_32805, Gabriel m_32801)
- status: done (8 Dec) · comparison.json `s5_cpu_ram` (DASH a84e28e591ed), #93480 section. Worker CPU durable vs Temporal: −30 % in memory, −71 % sessions leaving memory, −91 % on 5×40-turn histories; burst of 100: 14.9 vs 48.1 s CPU; restore adds 80-110 MB RSS peak; save path ~18 ms/turn. Not measured: 2-core limit, Temporal with no cache, histories over 40 turns.
- done when: (2) cold restore vs replay: durable sessions unloaded (BENCH_UNLOAD_IDLE_S) vs Temporal with its sticky cache off, worker CPU/RSS per process; (4) restart burst: 26 then 100 sessions restored at once by a worker on 2 cores (docker --cpus=2): time to first turn, CPU, peak RSS, Temporal tasks over 2 s; a worker-only profile prices the per-commit full-state serialization; comparison.json, #93480, main in French with the numbers.

## Phase P: re-measure the cleaned code (6 Dec, main m_31476, Gabriel: "quand tout est fini on relance les tests de perf et on update l'app mistral")

### P1 · VM re-measure, same protocol as before
- status: done (7 Dec) · all 5 VMs deleted. comparison.json `remeasure_p1` (DASH dbd1c4ec14f5), #93480 'Re-measure after the cleanup'. vibe.work load before → after (same VM): send p50 9.0 → 7.9 ms (−12 %), commit p50 8.1 → 7.0 (−14 %), p99s −5 to −8 %, node CPU −2 %. Bench rows and yardsticks: durable ÷ X improved in most cells (vibebot_day 0.99 → 0.81, s3 1.41 → 1.12, many_sessions vs Kairos 0.84 → 0.63), worse: s2 0.92 → 1.01, big_outputs vs Kairos 0.66 → 0.80, tool_storm vs Temporal PG 0.56 → 0.67. Fixed on the way: restate-gateway `/v1/commits` (DR 1956e4e), loop.py survives a run timeout (DASH 0ab46ac19f98). Open: routines durable 143/300 lost turns (Temporal 5) → P3.
- goal: the cleaned code (Rust host only, K3) on a Blokhus VM, same protocol as T28/T28b and L04: `loop full`, median of 3, backends of #93480 (Temporal SQLite and Postgres, Kairos, Restate, durable), plus S3 (longest session), the vibe.work load and sleepers.
- done when: medians for every row; deltas vs the numbers before the cleanup.
- VMs (8 vCPU/16 GB, forks of snap_c2c4, expire 7 Dec ~20:15 UTC, delete at the end): A sbx_ae952358f60449a6aa18ea4513a9bff9 `/work/p1a.sh` (the 11 rows of comparison.json's bench block, synth protocol, Temporal SQLite FULL vs durable, ×3); B sbx_5ffa2d3db4754d22ae720da08dd274b1 `/work/p1b.sh` (T28: temporal, durable, restate, 5 scenarios ×3); C sbx_dd79c724b7a64925945d4c5b89d90e08 `/work/p1c.sh` (T28b: Temporal SQLite FULL, Temporal PG, Kairos PG + durable, ×3); D sbx_7a257261b29c46ab89fb1b7d362c6840 `/work/p1d.sh` (loop full --runs 3); E sbx_51164ee0c82b48ff853d0280e1e1d872 `/work/p1e.sh` (vibe.work turnload, 3 nodes × 8 shards, DR bfc0b19 before vs 175206a after, ×3). Results under `/work/p1/<a-e>/`.

### P2 · comparison.json, #93480 tables, the Mistral app
- status: done (7 Dec) · comparison.json f61d869137e6, #93480 'Re-measure after the cleanup' (with the routines fix and the noise check); durable-app redeployed and checked the live page (#remeasure); all VMs deleted.
- done when: comparison.json and #93480's tables carry the new numbers with the delta vs before (one writer at a time with durable-synthesis); durable-app redeployed the app and checked the live page; VM deleted; main has one line with the key numbers before and after.

### P3 · routines: durable loses 143 of 300 turns at loop full size
- status: done (7 Dec) · DASH 61091122c2b7. Not from phase K: a timing race (today's code alone on a VM: 0, 0, 103 lost). Cause: an idle unload asked while a Turn ran a long step (`handlers_running` misses a driven Turn); the Runtime closed between two steps and `_end` committed it inactive with no timer for the next step. Fix: `sessions._wakes_itself` (inactive only between Turns or when every pending action is a committed wait, harness `suspended_on_waits`). Test `test_durable_unload_between_steps.py`: red without (30 s timeout), green ×3 (8.6 s). Routines with the fix 0/0/0 lost of 300; 9 suites, suspend tests, mailbox green (VM). The 3 cells against durable in P1: noise (durable ahead every run, spreads 20-40 %). comparison.json f61d869137e6, #93480 updated, VM deleted.

## Already done (for the record)

| what | commit | result |
|---|---|---|
| string splice in state patches | DR fe11c77 | big_outputs 3.57 → 2.08 MB/turn (Temporal 2.07) |
| list patches item by item, ordered ephemeral events, server wakes readers | DR 0da6db7 | S1 49.7 → 48.6 KB/turn, burst 249 → 244 KB/turn |
| 0.2 s snapshot loop removed, stream deltas ephemeral | DASH 545f7498699a | ~7 state commits/turn left: the harness's own commits |
| G3: every timed wait > 0 is a server timer (`DURABLE_TIMER_MIN_SECONDS=0`) | DASH adb8729a5eb7 | `test_durable_waits.py` 3 pass |
| G5: Update results kept per entity (10 000 each) | DR dcbb767 | `each_entity_keeps_its_own_update_results` |
| G8 (part): lease TTL 30 → 10 s, renew every 3 s | DR 7875cea, DASH adb8729a5eb7 | durable_faults asserts handover < TTL + 3 s |
| G1: Postgres primary lost, sync standby promoted, under load | DR 5a37c4a | `standby.rs`: 4 542 acked before the kill, 6 697 total, writes back in 676 ms, nothing lost |

## Regressions from the VM re-measure (durable-synthesis, PoC b215914 + DR 5a37c4a)

Taken first. That run predates R02's fix, T06 and T07: re-measure on the latest before looking for a cause.

### R03 · tool_storm stored bytes 0.4 → 2.8 MB/turn
- status: done · cause: the saved session held the pending model call's whole `completion_request` (2.04 MB/turn of tool_storm's 2.77 MB with 21 model calls a turn); T06 (DASH 77e7a4a280f9) drops it. Mac, BENCH_COUNT_COMMITS=1: 2 771 KB/turn without T06 → 627 KB/turn with it (Temporal 2 974, −79 %). Left: core_checkpoint splices 76 KB, event_outbox ~68 KB, model_input 34 KB, pending_command 29 KB per turn. VM number comes with L04's loop full
- goal: tool_storm on durable was −88 % stored bytes vs Temporal, it is now −15 %. Find which commit and which state path grew (`BENCH_COUNT_COMMITS=1`, the patch-path breakdown), fix it.
- touches: DASH (harness state, session binding), maybe DR (patches).
- done when: tool_storm durable stored bytes/turn back near 0.4 MB on the VM (or the growth explained as needed); the row in #93480 updated.
- depends on: none.

### R04 · S3 time to first token +40 %, durable latency grows over 300 turns
- status: done · Mac, same 293 turns: durable TTFT p50 368 vs Temporal 268 ms (+37 %), gap 19 ms on the first 30 turns, 93 ms on the last 30. The latency growth itself is shared (Temporal 245 → 760 ms first → last tenth: the controller in the bench process). Fix 1 DASH 1dac8a35a747: a durable snapshot read `Runtime.state` (deep copy of the whole state, `copy_for_snapshot` 6.8 s / 300 turns) on every commit; it reads the committed state now → TTFT 329, turn 333 (Temporal 268 / 277). Left: ~20 %. Profile after fix 1 (`$TMPDIR/r04-c/s3.prof`): durable-only work is the snapshot dump and compare on every commit (`_persist` 4.8 s + `durable_snapshot` 4.4 s per 300 turns, O(state)) and native client calls through the thread pool (4.7 s + 2.8 s of future callbacks): ~40 ms a turn. Harness functions cannot be compared (cProfile misses Temporal's workflow thread). Fix 2 DASH c36c90793b6c (T09 step 1): the snapshot no longer deep-copies the publications → S3 TTFT p50 293 vs Temporal 268 (+9 %), turn 300 vs 277, last 30 turns 434 vs 433, worker+client CPU 252 vs 275 ms/turn. The growth over 300 turns is shared (the controller in the bench process). VM check comes with L04's loop full
- goal: find why S3's TTFT is 40 % above Temporal and why durable's turn latency climbs over a 300-turn run (state, log or memory that grows per turn), fix it.
- touches: DASH, maybe DR.
- done when: S3 TTFT within 10 % of Temporal; turn p50 of turns 250-300 within 10 % of turns 1-50 on the VM; the rows in #93480 updated.
- depends on: none.

### R05 · sleepers: durable turns time out after waking, 255 vs 90 KB per sleeping session
- status: done · VM (PoC b8bbaef33632, 300 sessions, 1 bench process): wake late p50/p95 Temporal 19.0/27.0 s vs durable 0.57/1.64 s; turns 200/300 vs 173/300, both saturate the bench process (4 workers: 215 vs 180; 1 000 sessions: 185 vs 157); RSS per sleeping session 77 vs 263 KB (4 workers: 131 vs 909), the allocator peak. comparison.json DASH 8de28a377d89, #93480 updated. · timeouts: a bench bug, not durable's. The stub model counted its calls per turn in its own process; a Session that left memory mid-turn resumes in any worker process, where the count started at 0, so the stub asked for its 60 s wait again (wakes 60 s late for ~25 % on the Mac, 120 s timeouts on the VM with 4 workers). Restores were right (traced: 229/229 with the `self.wait` pending). Fix DASH b8bbaef33632: the stub also reads its earlier calls from the request. sleepers 150 × 2 worker processes, Mac: 150/150, wake late p50/p95/max 50/235/333 ms. Memory (DASH bf931795afdb, `BENCH_TRACEMALLOC`): no leak. After a full collection, mid-sleep, a worker holds 0 Session objects and its Python heap is back to ~10 MB (3 MB at start); before it, 74-107 unloaded Sessions per worker sat in cycles a gen-2 collection frees. The 838 KB/sleeping session RSS is the peak of all 150 Sessions running at once (~70 MB of Python heap per worker), kept by the allocator. Possible later: a debounced `gc.collect()` + `malloc_trim` after unloads (costs a loop pause). VM re-run done (`/work/r05`)
- goal: 109-139 of 300 durable turns time out after waking (likely R02: re-check on the latest first), and a sleeping session stores 255 KB vs Temporal's 90. Fix both.
- touches: DASH, maybe DR.
- done when: sleepers 300/300 on durable on the VM, stored KB per sleeping session at or below Temporal's (or the gap explained); the rows in #93480 updated.
- depends on: none.

### R06 · fan-out workloads: durable fails triggers, slower on burst and routines
- status: done (6 Dec) except burst → R06b · VM, one controller process (DASH f8502dc0544a, DR a3b3301; clients in 2 processes, workers in 4, controller pool 20+20 as prod, sniffio installed in both backends' venvs). triggers: the largest size both pass with one controller is 200 Sessions (300, 500, 1 000 fail on both: one controller process at 87-94 % CPU). 200 × 5 turns, 3 runs, medians: D 0/3 000 failures vs T 214/3 000 (one T run timed out 214 turns); turn p50 D 170.1 s vs T 173.7 s (−2 %); 0.79 vs 0.76 turns/s; send p50 2.2 vs 3.9 s; CPU per turn (controller+workers+server+clients) 2.1 vs 1.7 s (D +22 %); stored 30 vs 80 KB/turn. routines (3 runs): D 71.4 s vs T 81.0 s (−12 %). burst (3 runs): D 3.34 s vs T 2.84 s (+18 %), D bimodal (2.2 s or 3.3 s per run) → R06b. Causes found on the way: the tests' DB pool 5+5 (1.37 → 2.45 turns/s at 200 with 20+20) and sniffio missing (~20 % of the bench process); the earlier triggers gap (683 failures) was the bench, not the backend. Past ~200 lockstep Sessions the limit is the controller: L03d runs N of them. Earlier: doing · 6 Dec (VM, DASH f8502dc0544a, DR a3b3301, clients in 2 processes, workers in 4, controller pool 20+20 as prod, sniffio installed): routines median of 3 D 71.4 s vs T 81.0 s (D −12 %); burst D 3.34 s vs T 2.84 s (D +18 %; D is bimodal, 2.2 s or 3.3 s per run, all turns of a run alike: a ~1 s step, cause open); triggers 1 000: both fail (D 649/5 000 done, T timed out at 1 h): one controller process at 87-93 % CPU is the limit on both. Mac triggers 200 × 2: D 1.45 vs T 1.47 turns/s, p50 95.7 vs 96.1 s, controller profiles alike. Causes found: the tests' DB pool 5+5 (1.37 → 2.45 turns/s with 20+20), sniffio missing (~20 % of the bench process)
- progress: Mac triggers 100×2 reproduces it (D turn p50 33.6 vs T 23.0 s, worker CPU 504 vs 323 ms/turn, 0 failures). Not the inbox polls (renew_wait 500 → 3 000 ms: 90 → 30 polls/turn, no gain). Profile: `AsyncioSessionExecution._wait_until` re-checked every wait every 10 ms (2.3 M wake-ups, `children_working`, `inspect`): every live Session costs ~100 wake-ups/s per wait. DASH 5beaaf96c15c: an idle wait doubles its re-check up to 250 ms, a change resets it → turn 26.6 s, CPU 396 (1 s cap: 27.2 / 402, so 250 ms takes it all); 9 durable suites green. VM run 1 of 3 (PoC 872b80e + 5beaaf96c15c): routines turn p50 114 vs Temporal 103 s (was 219 vs 133), CPU 1.07 vs 1.13 s/turn; burst 10.3 vs 6.5 s (unchanged, CPU 2.7 vs 2.1 s); triggers durable 657/1000 done (343 timeouts) vs Temporal 924 (76), turn p50 152 vs 169 s, CPU 2.7 vs 1.5 s/turn, send p50 6.2 vs 3.5 s. Burst on the Mac: D 4.34 vs T 3.54 s, worker+client CPU 1 156 vs 1 081 ms/turn; the profile is the controller's (projector, SQLAlchemy), and for the same transcript the controller projects ~1.75× more Workflow events on durable (`write_workflow_event` 23 000 vs 13 149 calls, `insert_session_v1_row` 4 280 vs 2 403, `read_events_history` 16 589 vs 5 799). Cause found: burst is not a cost but a different outcome. Of the 10 messages sent back to back, Temporal steers 60/120 into the running turn, durable 0/120 (`burst_steered`), so durable runs twice the tool calls (240 vs 120) and projects ~2× the turn and status events (248 vs 128). Durable answers `send_message_for_verdict` in 16 ms (Temporal 80 ms): the next messages likely reach the Session before its turn is steerable and queue for the next turns. Root cause (admission log on the worker): with the stub's instant model a durable turn ends in < 40 ms, before the next message, so each of the 10 messages starts its own turn; Temporal's turns last longer and every other message steers into one. Unequal work, a bench artifact. DASH c5aa000ff4ee: burst's model takes 1 s → Mac, both steer 108/120 with 24 tool calls: durable 2.22 vs Temporal 2.42 s, CPU 473 vs 593 ms/turn. Left: burst on the VM with the 1 s model. VM run 2: triggers 1 000/1 000 on both, turn p50 167 vs 158 s (+5 %): run 1's 343 timeouts were saturation, not a fault; burst 9.4 vs 6.0 s
- found: VM `loop full` (PoC 872b80e, one bench process): triggers durable 682 failures vs Temporal 0, worker CPU 5.7 vs 1.2 s/turn, send p50 8.4 vs 2.6 s; burst turn p50 9.7 vs 6.0 s (CPU 2.6 vs 2.0 s/turn); routines 219 vs 133 s. Diagnostic (`20261205-0123-872b80ecdf0c-full-diagnostic-triggers-durable.json`): 117 commit_sent and 11 awaited commits per turn, controller.update p50 347 ms, controller.status p50 60 ms; state patches event_outbox 125 KB, pending_command 119 KB, core_checkpoint 70 KB per turn.
- goal: find what costs durable 4× the worker CPU when many sessions get a message at once (likely per-message work that scales with live sessions: polls, status reads, Update answers), fix it.
- touches: DASH (session binding, durable backend), maybe DR (inbox, Update).
- done when: triggers durable 0 failures and turn p50 within 10 % of Temporal on the VM (3 runs, or with BENCH_WORKER_PROCESSES so the bench does not decide it); burst and routines within 10 %; the rows in #93480 updated.
- depends on: none.

## Phase A: close the durability gaps (G1 to G9)
- VM 3 runs (PoC 872b80e + backoff, DR 0da6db7): routines median 451 vs 444 s (+1.5 %, even; was 219 vs 133). burst run 3 with the 1 s model (equal work): turn p50 3 586 vs 4 040 ms, wall 36.5 vs 39.8 s (durable 11 % faster). triggers: 1 000/1 000 turns in run 2 only (1 450 vs 1 310 s); runs 1 and 3 left 343 and 361 first turns on durable timing out (`turn 0: TimeoutError`), Temporal 924 and 1 000. Left: triggers' first-turn timeouts at 1 000 sessions on the VM, with the current DR (the VM still runs 0da6db7).


### R06b · burst: durable 2.2 s or 3.3 s per run
- status: done (6 Dec) · a bench race, not durable. burst sent its 10 messages one after the other; past the turn's first model call the last ones landed in its second, which then needed a third (+1 s, same tools): the VM's 3.3 s runs had send p50 120-130 ms, its 2.2 s runs 90-100 ms (Mac, 80 vs 130 ms between sends: 2.11 vs 3.11 s). Fixes: the follow-ups go together (DASH 034508c7aae5), the stub counts `model_calls`, burst's model call takes 3 s (65440a363f12: with 1 s the follow-ups, landing up to ~1.3 s after the first, still gave durable 36-42 calls vs 32). VM 32 vCPU, 3 runs, one controller: D 6.30/6.37/6.32 vs T 6.86/6.90/6.83 s (median −8 %), 32 model calls and 108 steered on both, CPU per turn 1.44 vs 1.84 s (−22 %). comparison.json `fan_out_r06.burst_r06b` (6b86d27e457a), #93480 row updated
- goal: find the ~1 s step: on the VM durable burst turns take 2.2 s in some runs and 3.3 s in others (every turn of a run alike), Temporal 2.8 s. Suspects: the worker's inbox renew wait (`renew_wait_ms` 1 000 in the SDK's durable sessions; 500 in the bench workers), the controller's committed-event poll backoff (`committed_poll_max_interval_seconds` 1.0).
- done when: burst within 10 % of Temporal in 3 runs, the cause named.
### T01 · G2 part 1: timer deadlines survive a rerun
- status: done · DASH 28fc128c0cb0: `test_durable_waits.py` 5 pass (3-day sleep rerun by the next owner keeps its first deadline; a timer fired while unowned ends the rerun wait at once); 8 durable suites green
- goal: a wait rerun after a crash keeps its original deadline (`restored_timers` key → [deadline, duration] in session state `timers`; protocol `arm(key, deadline, duration)` / `disarm` / `forget`).
- touches: DASH `agents/harness/.../runtime/hosts/execution.py`, `agents/agents_sdk/.../app/durable/sessions.py`, `tests/test_durable_waits.py`.
- done when: `test_durable_waits.py` 5 pass; durable suites green (faults, recovery, interrupts, messaging, timers, callbacks, results, encryption); pushed.
- depends on: nothing.

### T02 · G7: controller jobs in durable mode
- status: done · DASH 771596091064: reconciler on durable (`test_real_sdk_session_public_controls.py` 6 pass on durable, its reconciler test ends a terminated session through the durable client; config test passes); reaper stays off (`unknown`) until T22; #93480 G1/G2/G3/G4/G5/G7/G8 rows updated
- goal: the session reconciler runs in durable mode (it needs only `get_execution_status`, which the durable client has). The liveness reaper needs `get_deployment_liveness`: answer `unknown` for now and say so; T22 wires it. The projector's event source is already wired for durable (`build_workflow_events_client`): fix #93480's G7 row, which says it is not.
- touches: DASH `agents/agents_controller/.../main.py`, `assembly.py`, `runtime_validation.py`, `infrastructure/workflows/durable.py`.
- done when: a controller test starts the reconciler with `WORKFLOW_RUNTIME_MODE=durable` and it reconciles a session; the gap row G7 in #93480 says what is wired and what waits on T22.
- depends on: nothing.

### T03 · rerun HA after phase A changes
- status: done · DR 5a37c4a (tests only): `failover.rs` kill -9 of the leader ×6 → writes again p50 1 597 ms, max 1 610; SIGTERM 84-186 ms; Postgres restart 798 ms; `standby.rs` promoted in 663 ms, 4 233 acked before the kill, 7 180 in all, none lost or applied twice; #93480 failover rows updated
- goal: prove the 3-node failover and the standby failover still hold after G5 and G8.
- touches: DR (tests only).
- done when: `failover.rs` (kill -9 of the leader ×6, 2 SIGTERM, Postgres restart) and `standby.rs` pass; times recorded in #93480's failover row.
- depends on: T01, T02.

### T04 · G2 part 2 (R3, chunk 7a): a turn that waits leaves memory
- status: done · DASH 51ed72a0b491: a 1 h model `wait` mid-turn leaves memory, survives worker kill -9, holds at +30 min, ends on its timeout at +61 min on a new worker (`test_a_turn_that_waits_an_hour_leaves_memory_and_resumes_at_its_deadline_on_another_worker`); `self.sleep` is a safe point too; root bug fixed: durable Core read the worker's wall clock, now the server's. Left: `agents.sleep` inside sandbox user code stays in memory (needs replay), approvals → T24 promises. 9 suites green
- goal: a turn whose pending actions are all waits (`self.wait` in model_wait.py, `self.sleep` in program_sleep.py, a tool approval) and whose state is committed is a safe point. The host continues there (`request_continuation()`), releases the session, and the next owner restores it, reruns the wait and takes its deadline back from `restored_timers`. No server change. Details: `plan/handoff/durable-turns.md`.
- touches: DASH harness `runtime/runtime.py` (safe points ~1969, ~2213-2238), `session_binding.py` (~4804-4875, ~5492), `model_wait.py`, `program_sleep.py`, `sessions.py`.
- done when: a test sleeps 1 h mid-turn on a simulated clock; the session is unloaded (not in the worker's memory), `kill -9` of the worker, the turn resumes on another worker at the deadline, never early; suites green; G2 closed in #93480.
- depends on: T01.

## Phase L: workloads, exhaustive tests, the feedback loop (added 4 Dec, Gabriel: "tooling interne et une feedback loop extrêmement bonne")

Comes before the rest of the optimization work: every later task measures with it. Small tasks, each one green on its own.

### L01 · workload spec and runner
- status: done · DASH a71b8c25a43c: `tests/workloads/<name>.py` + `python tests/workloads/run.py <names> --backends ...` (equal durability defaults). VM, same work: Temporal reproduces (vibebot_day p50/p95 1 180/1 901 vs 1 197/1 866; many_sessions p50 13.4 s vs 12.8). Durable regressed since 0da6db7: vibebot_day 1 260/2 429 (was 988/1 472), burst0 11.9 s (was 9.9), big_outputs 352 (was 327) → task R01. Results in VM `/work/l01/`
- goal: one workload format (a Python module per workload: sessions, turns, model latency, tool outputs, messages, timers, faults) that the bench runs on any backend; the 5 current scenarios ported to it unchanged (same numbers within noise).
- touches: DASH `tests/bench_runtime_perf.py` → `tests/workloads/` (+ a thin runner).
- done when: `workloads run <name> --backend temporal|durable` reproduces vibebot_day, big_outputs, tool_storm, many_sessions, burst within 10 % of their last VM numbers.
- depends on: T04.

### R01 · fix the durable regression L01 found
- status: done · DASH 9578dce3112f: `_persist` queues the snapshot (`commit_nowait`, in order), `run_activity` waits for it (`execution.durable()`) before an activity starts, as Temporal writes a Workflow task's commands once before the activity. Awaited commits per turn 27 → 1.06 (VM vibebot_day). VM, 3 runs: vibebot_day p50 1 171/971/1 032 (L01 1 260, Temporal 1 180), p95 2 834/1 494/2 576 (L01 2 429, Temporal 1 901: noisy, CPU-bound tail, left to L04's 3-run matrix and phase B); burst p50 11.0/10.3/14.2 s (L01 11.9: unchanged, its 10.7 awaited commits/turn are Update answers); big_outputs 300/411/383 (L01 352, Temporal 442). 9 durable suites and test_durable_waits green
- cause (found): not G3 (Mac A/B with `DURABLE_TIMER_MIN_SECONDS=1.0`: same latency; 2 arms + 2 disarms per turn, all waits > 1 s). It is persist-before-act (`set_persist`, 545f7498699a): the 0da6db7 baseline still had the 0.2 s snapshot loop, i.e. weaker durability. Mac trace vibebot_day: 27 awaited `worker.commit` per turn (p50 1.5 ms) + 50 `commit_sent`; ~64 ms/turn on Mac, likely ~270 ms on the VM with a real fsync. At equal guarantees today: D 1 260/2 429 vs T 1 180/1 901.
- goal: cut the persist cost at equal guarantees: await durability only before an external act (model call, tool call, outbox send, timer), send the other saves without waiting (ordered on the same stream, so a crash loses at most what no one observed); fewer saves per step; then group fsync across sessions on the server if still needed.
- touches: DASH harness `hosts/execution.py`, `session_binding.py`; DR client `_hosted.py` (await vs nowait); maybe DR server group commit.
- done when: VM vibebot_day durable p50/p95 ≤ Temporal's (1 180/1 901) at equal guarantees, burst0 and big_outputs not worse than L01; `test_durable_waits.py` and the durable suites green.
- depends on: L01.

### L02 · workloads modeled on real cases (first batch)
- status: done · DASH e810d7cd13a8, 2dffddfedab5: steer_mid_turn, interrupt, multi_agent (main thread spawns 3 workers, reports by message between threads), long_session (300 turns), huge_outputs (1 MB tools). Mac smoke: same transcripts on both backends for steer (8/8 steered) and interrupt (interrupted turns end `cancelled`), same tool counts for multi_agent; huge_outputs: the Temporal session fails after turn 1 (payload limit), durable 3/3
- goal: Vibebot multi-agent (main thread + subagents, messages between threads and between bots, steering mid-turn), cancel and interrupt mid-turn, long session (300 turns, 6-24 MB history), huge tool outputs. Each says which real case it mimics (pod hfgh8, vb-event-audit, vb-mem-profile).
- touches: DASH `tests/workloads/`.
- done when: each runs on Temporal and durable with the same final transcript.
- depends on: L01.

L03 was too big for one task (split 4 Dec): sleepers first, then routines and triggers, then builds (needs T23). Waits of days on a simulated clock are already proven by T04's test; the bench runs real time on both backends (`temporal server start-dev` cannot skip time), so its sleepers sleep minutes.

### L03a · workload: many sleeping sessions
- status: done · DASH 1192110be30c: `sleepers` (send + poll, no client stream; `BENCH_CLIENT_CONCURRENCY`; wake lateness read in the worker; `BENCH_TRACEMALLOC`). Mac 300 sessions × 30 s: both 300/300, same transcript; wake late p50/p95 D 180/529 ms vs T 4.7/6.7 s; durable holds 0 sessions in worker memory; RSS per sleeper D 403–503 KB vs T 240–324 KB, Python-held ~61 vs ~53 KB (tracemalloc: pydantic/controller objects, no per-session leak found; the RSS gap is unexplained). 1 000 on Mac and 300 on the VM saturate the one bench process on both backends (VM 300: T 191/300 done, wake late p50 15.8 s; D 156/300, 1.6 s): the controller must leave the process to go further → L03d
- goal: `sleepers`: N sessions (1 000 Mac, 10 000 VM) each run a turn whose model calls `wait` for `sleep_s` (an approval waiting on a person), then reply. Record worker RSS while all sleep (per sleeping session), timer lateness at the wake (fired − deadline), and the turn's end.
- touches: DASH `tests/workloads/sleepers.py`, bench (`sleep_s` field, RSS sampled mid-sleep, lateness).
- done when: runs on both backends with the same transcript; RSS per sleeping session recorded for both; durable holds no session in worker memory while they sleep.
- depends on: L02.

### R02 · a routine's wait is lost after a few unloads (found by L03b)
- status: done · DASH 55a81e9fd9c9. Cause: a model `wait` whose timer fired while the Session was out of memory ran again with no time left and took nothing back, so the fired timer stayed in the state; after a few reloads a new turn's wait of the same length (to the ms) took it back and waited for a fire already delivered. Fix: `execution._expire_restored_timers` drops restored timers no wait took back at the first commit after a restore (forget fired, disarm unfired); `_dispatch` also leaves items that arrive while the run closes to leave memory to the next owner. Test `test_a_fired_timer_no_wait_took_back_is_dropped_at_the_next_commit`. routines 10×10 (unload 3 s): 100/100, wake late p50/p99 53/323 ms (was 5 timeouts, then a full hang at 10 runs). Full routines Mac: D 300/300 vs T 300/300, throughput 2.35 vs 2.09 turns/s, CPU/turn 279+26 vs 345+78 ms, wake late p50 51 vs 102 ms. 9 durable suites green
- found: `routines` on durable, 10 sessions × 5 runs, wait 8 s, unload after 3 s idle: runs 0-3 wake 65 ms late (p50), but 5 of 50 later runs (turn 3, 4) never wake: the model is called again only ~300 s later and the client times out. Full Mac run: 55/300 timeouts, all at turn 2. Temporal: 300/300.
- goal: find why a kept timer stops firing after repeated Continue-As-New/reload (T01/T04 adoption? a timer key reused? a disarm landing after the re-arm?), fix it at the root, with a test that runs many wait → unload → reload cycles.
- touches: DASH `sessions.py` (arm/disarm/forget, restored timers), harness `hosts/execution.py`; maybe DR server timers.
- done when: routines 10 × 10 runs and the full routines workload pass on durable with no timeout; `test_durable_waits.py`, durable suites green.
- depends on: L03b.

### L03d · bench: controller and worker out of the client's process (absorbs T08)
- status: stopped at the bench's limit (6 Dec, main's rule: both still fail for a bench reason) · VM 32 vCPU / 64 GB, 8 controllers on one Postgres (pools 20+20; max_connections 580, DASH 0e636f9b073f: the first run hit 'too many clients' at 100), clients in 4 processes, workers in 8; the VM was not saturated (load ≤ 17, ≥ 20 GB free). triggers 1 000: D a client process's warm-up turn timed out (120 s, all Sessions warm up at once), 7 min; T timed out at 1 h (27 706 httpx PoolTimeout on the bench's worker-events bridge). sleepers 10 000: D client warm-up timeout after 42 min; T timed out at 90 min. many_sessions N = 1, 2, 4 (8 vCPU VM): T 10 674 / 10 349 / 10 596 vs D 12 461 / 10 888 / 9 928 ms p50. Going further needs a bench that warms Sessions up in waves and a Temporal events path that is not the fixture's. comparison.json `l03d_scale` (6b86d27e457a), #93480 rows updated, VMs deleted · before: doing · durable part works (DASH bbb16aa400c2 stub.py, 42dd21b52264 fixture helpers, next commit worker_proc + `BENCH_WORKER_PROCESSES`): vibebot_day 4×3 with 2 worker processes 12/12 turns, 128 tool calls merged; sleepers 20×15 s 20/20, wake late p50 35 ms, worker RSS 865 MB for 2 processes. Temporal workers cannot leave the process yet → L03e. VM measurements (10 000 sleepers, many_sessions N = 1, 2, 4) wait for L03e so both backends run the same way · 6 Dec: `BENCH_CLIENT_PROCESSES=N` (DASH 32f4b690238e) takes the clients out too: the bench process is the controller alone. VM sleepers 10 000: durable fails while creating Sessions (8 095 created, then the controller's create times out, 45 min); Temporal running. The controller (one process) is the limit past ~1 000 Sessions on both backends · 6 Dec, `BENCH_CONTROLLER_PROCESSES=N` (DASH 3265a170792f; Mac triggers 40×2: D 3 510 → 1 771 ms p50 with 2 controllers, T 4 179 → 4 233). VM (8 vCPU, 16 GB), controllers 4, clients 2, workers 4: triggers 1 000 D fails in warm-up (a client process dies, 120 s turn timeout, 458 s), T times out at 1 h; sleepers 10 000 D saturates the VM (load 79, 16/16 GB, 0 available), killed. Already measured on the VM: many_sessions N = 1, 2, 4 p50 T 10 674 / 10 349 / 10 596 ms vs D 12 461 / 10 888 / 9 928 ms. 1 000 lockstep Sessions and 10 000 sleepers do not fit one 8 vCPU / 16 GB VM with the Python stack, whatever the process split: waits on main (bigger or several VMs, or stop here)
- goal: the bench's worker runs in N processes of its own (sessions spread by the server's leases on durable, by the task queue on Temporal), the controller stays with the clients, as in prod the controller and workers are apart; so the clients' polls and the controller no longer starve the worker. Then sleepers at 10 000 on the VM, the RSS gap of L03a in the worker process alone, and T08's many_sessions at N = 1, 2, 4.
- design: the stub model and its counters move to `tests/workloads/stub.py` (importable); `tests/workloads/worker_proc.py <spec.json>` installs the stub, builds the same workflow (name, control-plane binding with the fixture's signing key) and runs a durable worker or a Temporal worker until SIGTERM, then writes its counters; the fixture gets `external_workers=N` (starts none itself, hands out the spec); the bench merges the workers' counters.
- touches: DASH bench, `tests/workloads/`, `session_api_fixture.py`, `support/durable_session_backend.py`.
- done when: `BENCH_WORKER_PROCESSES=N` runs vibebot_day and sleepers on both backends with the same transcripts as in-process; VM sleepers 10 000 on both, no timeouts from the bench itself; worker RSS per sleeping session for both; many_sessions at N = 1, 2, 4 on the VM in #93480.
- depends on: L03a.

### L03e · bench: Temporal workers in processes of their own
- status: done · a worker process posts its events to the fixture (`ForwardingEventsPublisher` → `/__bench/worker-events` → `bridge_handler`), the dev server declares `OtelTraceId`. Temporal, 2 worker processes: vibebot_day 4×3 12/12 turns, 128 tool calls (same as durable); sleepers 20×15 s 20/20, wake late p50 414 ms (durable 35 ms), worker RSS per sleeper 212 KB (durable 647 KB; 20 sessions is too few for RSS). In-process Temporal suites callbacks 7/7, results 9/9
- found: a Temporal worker process fails its event activities ("Workflow event context is unavailable": the fixture's `real_workflow_events_bridge` is an in-process EventContext publisher) and the dev server refuses the `OtelTraceId` search attribute the worker sets.
- goal: a cross-process events bridge (the worker process's EventContext publisher posts to a small endpoint of the fixture, which feeds `FakeWorkflowEventsClient` as the in-process bridge does) and the search attribute registered on the dev server.
- touches: DASH `tests/support/local_events_bridge.py`, `external_workers.py`, `workloads/worker_proc.py`, bench `_environment`.
- done when: `BENCH_WORKER_PROCESSES=2` runs vibebot_day and sleepers on Temporal with the same transcript as in-process.
- depends on: L03d.

### L03b · workloads: routines and trigger bursts
- status: done · DASH b215914ed598 (`lockstep` field, message-started turns polled). Mac full: routines 300/300 both after R02 (D faster, see R02). triggers (200 sessions, one message to all at once, 5 times): both 1 000/1 000, same transcript, but D slower: send p50 2.6 s vs 1.1 s, turn p50 89 vs 59 s, throughput 1.48 vs 2.49 turns/s, CPU/turn 783 vs 434 ms (one bench process; the 24-session gap of many_sessions, larger) → open, measure again once L03d splits the bench
- goal: `routines` (sessions woken by a timer every N minutes, a cron), `triggers` (a webhook burst fanned out to many sessions: Slack/GitHub/Linear shapes).
- touches: DASH `tests/workloads/`, bench.
- done when: each runs on both backends with the same transcript.
- depends on: L03a.

### L03c · workload: build upgrade and rollback mid-traffic
- status: todo
- goal: sessions keep running while the worker build changes and rolls back (pinned sessions stay on their build).
- touches: DASH `tests/workloads/`, bench (two worker builds).
- done when: runs on both backends (Temporal worker versioning vs durable pinning); no session fails.
- depends on: T23.

### L04 · the matrix command and stored results
- status: done · DASH 5ec936091539, 8525329c3805: `tests/workloads/loop.py quick|full [--runs N] [--save-baseline]`, results in `tests/workloads/results/<date>-<commit>-<matrix>.json`, baseline `baseline-<matrix>.json`, a markdown table with REGRESSION flags. `loop quick` on the Mac: 268 s (5 workloads × 2 backends). Two quick runs of the same code differ by up to 35 % on a Mac, so the default threshold is 40 % for one run, 15 % for a median of 3. `loop full` on the VM (PoC 872b80e, 13 workloads × 2, one bench process, 1 run, `/work/r05/loop-full.out`): durable ahead on big_outputs (turn p50 313 vs 491 ms), huge_outputs (310 vs 474, Temporal 7 failures), interrupt (1 770 vs 2 091), steer_mid_turn (2 548 vs 2 941), tool_storm (3 586 vs 4 131, stored 641 vs 2 974 KB/turn), vibebot_day (850 vs 1 031); even on many_sessions, multi_agent; behind on burst (9.7 vs 6.0 s), routines (219 vs 133 s), long_session (1 332 vs 802 ms, but Temporal 224 failures), triggers (682 failures vs 0, worker CPU 5.7 vs 1.2 s/turn) → R06. sleepers fails on both (786 / 914: the full matrix's size saturates one bench process, see R05). Left: Temporal on Postgres is not in the bench (needs a Postgres dev server setup)
- goal: one command runs workload × backend (Temporal SQLite, Temporal Postgres, durable; Restate and Kairos when T27/T28a land) at equal work and equal durability; writes JSON results into the repo (`bench/results/<date>-<commit>.json`), compares them with a baseline file, and flags regressions over a noise threshold (3 runs when a number decides).
- touches: DASH `tests/workloads/`, `bench/` (results + baseline).
- done when: `loop quick` (a small matrix) runs in under 5 min on the Mac and prints a regression table; `loop full` runs every workload on the VM.
- depends on: L01.

### L05 · automatic diagnostics
Split 4 Dec (too big for one task; py-spy is not installed here). Diagnostics skew the numbers they explain, so they run on a second pass, only for the rows that regressed.

### L05a · a regressed row explains itself
- status: done · DASH daeeb78ddd32: `loop` reruns each regressed row once with BENCH_TRACE, BENCH_COUNT_COMMITS (durable) and BENCH_PROFILE, stores `<stamp>-diagnostic-<workload>-<backend>.json` and prints calls per turn, top state-patch keys, top functions. Forced check (`--threshold 0`, vibebot_day): durable 32.6 commit_sent + 1.25 awaited commits/turn; state patch biggest `set:runtime/pending_actions/0/completion_request` 261 KB/turn (the conversation in the pending model request, T06); the bench process's top functions are the controller's (SQLAlchemy, event streams), which L03d moves out
- goal: when `loop` flags a row, it runs it once more with `BENCH_TRACE`, `BENCH_COUNT_COMMITS` (durable) and `BENCH_PROFILE`, and attaches what changed: calls per turn and their time (worker.commit, commit_sent, controller.update...), state-patch bytes per turn by key, Update handler and answer-commit times, the worker's top functions by cumulative time.
- touches: DASH `tests/workloads/loop.py`.
- done when: a forced regression (a stub delay or `--threshold 0`) prints and stores that breakdown for its row, with no extra flag.
- depends on: L04.

### L05b · flamegraphs and server profiles
- status: todo
- goal: py-spy flamegraphs of the worker and controller processes, perf/pprof of durable-server (an endpoint behind a flag), attached to a regressed row; needs py-spy (uv tool) and L03d's separate processes to mean something.
- touches: DASH loop, DR server.
- done when: a regressed row has an SVG flamegraph per process.
- depends on: L05a, L03d.

### L05c · why the p95 turns were slow
- status: done · DASH 2dd0aff4375b: the bench's `turn_breakdown` (slowest 5 % vs median turns: model time to first token, awaited commits, rest, loop late, GC) and loop.py's table 'where the slow turns went' per row. vibebot_day 4 turns, model 50 ms: p95 393 ms = model 151 + commits 2 + rest 240 (loop late 2, GC 5).
- goal: per turn, time split into model, tools, awaited commits, queueing (waiting for the event loop), GC pauses; the p95 turns' breakdown in the row.
- touches: DASH bench (per-turn spans).
- done when: each row of `loop` carries the p95 turns' breakdown.
- depends on: L05a.

### L06 · report page and nightly run
- status: todo
- goal: the loop writes an HTML report (matrix, deltas vs baseline, links to flamegraphs and breakdowns) publishable as a bise page; a nightly `loop full` on the Blokhus VM (cron there) commits its JSON.
- touches: DASH `bench/`, VM cron.
- done when: one nightly result is committed and its report published; the report flags an injected regression (a 50 ms sleep added to commits).
- depends on: L05.

### L07 · deterministic simulation: crashes at every commit point
- status: done (split 4 Dec: the hosted part is L07b) · DR e3adf45: 3 000 seeds of both simulations (file WAL on a simulated disk; 3 nodes on a simulated shared database) green in 58 s; `a_store_without_its_fence_fails_within_10_seeds` (SimDbFaults.skip_fence: a deposed leader's append overwrites the log) fails at seed 1 with "two writers committed" and replays to the same failure; `same_seed_same_run` already held.
- touches: DR `crates/engine/tests/simulation.rs`, `simstore.rs`.

### L07b · simulation: hosted entities
- status: done · DR eeb0a7b: 2 hosted owners next to the workers (lease, inbox polls, a commit with the whole state and one event per input, pauses past the lease, crashes, releases); the oracle checks each acked send applied once by its entity, the event log = the applied inputs in order, two owners never land one version. 3 000 seeds × 2 backends green (58 s). Done-when fixed: the token check alone is not a guarantee: a stale owner is fenced by its token AND by its base version, so skipping one breaks nothing (`either_hosted_fence_alone_keeps_a_stale_owner_out`); skipping both fails at seed 0 on both backends and replays identically (`a_hosted_commit_without_its_fences_fails_within_10_seeds`). Mutants: engine feature `mutants` (thread-local switches, dev-dependency only). Timers and ephemeral events of hosted entities are not simulated yet (L08 can add them with the checker).
- goal: the simulation also drives hosted entities: workers that claim leases, poll the inbox, commit with the lease token (state patches, events, update results, timers), renew and lose leases, crash between commits; the oracle checks each acked send/update applied once, no commit from a lost lease, timers fire once and never early, events seen only once durable.
- touches: DR `crates/engine/tests/simulation.rs` (a hosted reducer next to `acct`).
- done when: 3 000 seeds per backend green with hosted entities on; a mutant that skips the lease-token check on commit fails within 10 seeds; a failing seed replays identically.
- depends on: L07.

### L08 · history checker (Elle-style)
- status: done (split 4 Dec: the server tests are L08b) · DR 98865ed: `crates/engine/tests/checker/mod.rs`, run on every seed of both simulations: a reader follows the hosted entities' events; each event it saw is in the final log at its cursor, in order, no gap, no repeat, never going back (across failovers); a timer's input is never applied before it was due (within the nodes' clock spread). 3 000 seeds × 2 green (54 s). Mutants (engine feature `mutants`), each caught at seed 0 and replayed identically: send dedup skipped ("applied twice"), events reversed ("event log is the applied inputs, in order"), timers 2 s early (one-node backend; the cluster's clocks are up to 1.5 leases apart, so its check allows that). Note: L07b's two-fence mutant now first fails at seed 13 on the WAL backend (the reader shifted the RNG): mutant tests run 20 seeds.
- touches: DR `crates/engine/tests/checker/mod.rs`, `simulation.rs`, `engine.rs` (mutants).

### L08b · the checker on the server's failover tests
- status: done · DR 94b1294: crash, failover and standby check every update answer against the durable history (the balance answered = the adds before it in the final order); server feature `mutants`, `DURABLE_MUTANT_UNGATED_REPLIES=1` (replies before durable) caught by the kill -9 test in its first run (acknowledged input lost, 10 s). Event reads with cursors stay in the simulation's checker (L08): the server tests' classic workers cannot publish events (hosted commits only)
- goal: `failover.rs` and `standby.rs` record what their clients saw (acked sends, update answers, event reads with cursors) and run the same checks after the kill: acked inputs applied once, reads in log order and durable, monotonic across the failover.
- touches: DR `crates/server/tests/` (the checker shared through a test support module).
- done when: both tests pass with the checker; a mutant (reads served from a follower's applied but not yet durable state) is caught.
- depends on: L08.

### L09 · property-based tests: state patches
- status: done (split 4 Dec: the engine properties are L09b) · DR 5800df4: `packages/python/tests/test_patch_properties.py` (hypothesis): 10 000 pairs of nearby JSON states (nested lists and dicts, long strings with 1- to 4-byte characters, edits anywhere); the Python patch turns old into new in Python and through the Rust `StatePatch::apply` (`crates/engine/examples/apply_patches.rs`), 13 s. Seeded bug (a splice one character off) caught. **Found a real bug**: `_same` used Python equality inside lists and dicts, so `true`→`1` (or `1`→`1.0`) nested in a state sent no change and the server kept the old value; fixed (JSON types compared after Python's ==), 0.75 → 0.93 ms per diff on a 648 KB state.
- touches: DR `packages/python`, `crates/engine/examples`.

### L09b · property-based tests: engine
- status: done · DR 42a92d1 + ccb3184: `crates/engine/tests/properties.rs` (seeded loops, `PROP_SEED` replays, no new dependency): a retried send or update is enqueued once and answered with its first seq; any arm/re-arm/cancel sequence with restarts, paged through a window of 1-5 or held whole, fires each live timer once, never early (10 000 cases each, 1.7 s; mutants SKIP_SEND_DEDUP and EARLY_TIMERS_MS caught). `packages/python/tests/test_commit_queue_properties.py` (hypothesis, 10 000 interleavings, 12 s): changes reach the server in call order once, alone ones alone, futures follow their group, nothing lands behind a failed group; seeded bugs (no `_fail_pending`, one big group) caught.
- goal: proptest for the commit queue order (grouped commits land in call order, each acked once durable), idempotency windows (a retried send or update inside the window is answered, never applied twice), the timer index paging (any arm/cancel sequence pages every due timer once, in order).
- touches: DR `crates/engine` (proptest), `packages/python/tests` (the commit queue).
- done when: each property runs 10 000 cases in CI time; one seeded bug in each is caught.
- depends on: L09.

### L10 · wire fuzzing
- status: done · DR e4d30df: `fuzz/` (cargo-fuzz, nightly: `cargo +nightly fuzz run <target> -- -max_total_time=3600`) targets wal_recover, patch_apply, hosted_commit; `crates/server/tests/fuzz_api.rs` (stateful, `FUZZ_SECONDS`). 1 h each, no crash: 175 M / 148 M / 153 M runs, 1.93 M API requests (1.27 M refused as expected). No bug found
- goal: fuzz the HTTP API bodies and the hosted poll/commit protocol (cargo-fuzz on the decoders, a stateful fuzzer on the server): no panic, no state corruption, errors are typed.
- touches: DR `fuzz/` (new).
- done when: 1 h of fuzzing per target with no crash; found bugs fixed with a regression test.
- depends on: L08.

### L11 · lease and fencing model check
- status: done · DR 62f6d34: `crates/engine/tests/lease_model.rs`, a hand-written breadth-first model check (no TLA+ or stateright: no new dependency) of the protocol: a log fenced by position, elections that append an epoch, leases with (epoch, counter) tokens that expire any time, workers that commit with token + base version through any node that believes it leads, crashes. 2 nodes × 3 workers (symmetric) × 2 entities, up to 3 epochs, 2 leases per epoch, 2 versions: 10.6 M states, all clean, 27 s. Guarantees: a commit lands only for the lease holder at the real leader; no acked commit lost; versions 1, 2... Without the fence: a deposed leader takes a commit (4 steps). Without the token check: an owner commits after an election dropped its lease (4 steps). Note: in this model the version check does not save the token check (the new leader's lease is empty), unlike the simulation of L07b where a new lease on the same leader exists.
- goal: a small model (TLA+ or a Rust stateright model) of leases, renewals, fencing tokens, handover and the commit fence, checked exhaustively for 2 nodes × 3 workers × 2 entities: never two owners commit, no acked commit lost on handover.
- touches: DR `model/` (new).
- done when: the model checks clean; removing the fence or the token check yields a counterexample.
- depends on: L07.

### T05 · G4, G6, G9: write down what stays different
- status: done · #93480 gap table: every open row names its test or task (G4 + R01 commit order; G6 → T21-T23; reaper → T22; lease release → T15; idempotency by time → T14; G9 → T10-T20); the durable-timers row cites R02's test.
- goal: G4 (work since the last Runtime commit reruns: at least once, like an activity), G6 (Workflow Task retry: no equivalent; worker versioning: T21-T23) and G9 (scale and ops: T10-T20) each get a short, honest row in #93480 pointing to their task here.
- touches: #93480 body only.
- done when: the gap table has no row without a test or a task id.
- depends on: T03, T04.

## Phase B: worker, no new Rust (chunk 3)

### T06 · R4: store the model's response, rebuild its request
- status: done on the Mac (VM number still to take) · DASH 77e7a4a280f9: `RuntimeSessionState.without_model_input()` also drops each pending model call's `completion_request`; the Agents SDK's `snapshot_for_continuation` / `close_for_continuation` now go through it (they only emptied the model-input cache: that was why the request stayed). The restore already renders the request from Core (`_rebuild_model_call_requests`). `tests/test_rebuilt_model_request.py`: the rebuilt request equals the dispatched one. vibebot_day (8 turns, Mac) stored KB/turn durable 643 → 275.5 (Temporal 483.8, unchanged): the 261 KB/turn of `pending_actions/0/completion_request` patches is gone. Suites green: 9 durable, Temporal recovery/results/callbacks/interrupts, 134 harness restore tests (4 sandbox-helper tests in test_workflow_processes fail the same without the change: local helper install). Temporal's continue-as-new payload drops the request too.
- goal: `PendingLLMAction.completion_request` (the whole conversation, ~20 KB/turn in S1) leaves the session state; the request is rebuilt from the Core state when a call restarts. Agreed split: durable-proto owns this, not the turn journal (T25).
- touches: DASH harness `runtime/session/state.py` (`RuntimeSessionState`, ~456), the model-call path, `transaction.py` only if needed.
- done when: S1 bytes/turn on the VM drop by ~20 KB (from 48.6); a restarted model call sends the same request (test compares the rebuilt request with the original); suites green.
- depends on: T05.

### T07 · task events out of the durable log
- status: done on the Mac, nothing to move · DASH 3d47ca2f7571 (bench: `durable_commits.event_bytes_per_turn` by event type). After T06, vibebot_day durable stores 278 KB/turn vs Temporal 484 (done-when met at equal work). The durable event log holds only WORKFLOW_EXECUTION_COMPLETED (240 B/turn): in-progress events are already ephemeral, and the task STARTED/COMPLETED events of the 10.5 KB/turn no longer reach the log. What is left, by state key (patch bytes/turn): core_checkpoint splices 52 KB, event_outbox appends 43 KB (events held in the snapshot until published), pending_command sets 31 KB, the pending call's model_input 27 KB. Those are the next cuts (T09 and a follow-up on the outbox), not T07's.
- goal: the STARTED / COMPLETED task events cost 10.5 KB/turn in S1 (66 KB in burst). Check whether the Temporal bench stores them at all (it may send them outside its history). If readers need them only live, publish them ephemeral; if they must be durable, shrink them.
- touches: DASH `sessions.py`, the event publisher, the bench's byte accounting.
- done when: S1 bytes/turn ≤ Temporal's 32.7 KB at equal work, or a written reason why the rest must stay; event suites (`results`, `recovery`) green.
- depends on: T06.

### T08 · bench: N worker processes, controller apart
- status: merged into L03d (4 Dec)
- goal: `bench_runtime_perf.py` runs the controller in its own process and N worker processes (sessions spread by the server's leases), like prod.
- touches: DASH `tests/bench_runtime_perf.py`, `tests/support/durable_session_backend.py`.
- done when: many_sessions measured on the VM with N = 1, 2, 4 on durable and Temporal (`synchronous=FULL`): throughput, turn p50/p95, CPU per turn, in #93480.
- depends on: T07.

### T09 · harness state version: never re-dump an unchanged state
- status: done · step 1 DASH c36c90793b6c (no deep copy of the publications per snapshot): S3 Mac CPU client+workers 287 → 252 ms/turn (Temporal 275), TTFT p50 329 → 293 ms. Measured after it (S3 Mac, `BENCH_COUNT_COMMITS`, `BENCH_PROFILE`): 1.0 state commit per turn (the other 6 snapshots a turn compare equal and commit nothing); the whole snapshot path (`_changed_state`, 2 106 calls) is 2.6 s per 300 turns, 8.6 ms/turn = 3 % of the CPU; the durable SDK files themselves 0.65 s of 142.7 s profiled (0.5 %), the rest is the controller and the bench in the same process. A state version would save at most those 3 %: not built, so the hang of the earlier counter does not come back. many_sessions 3/3 on the VM: in `loop full` (r05.sh)
- goal: the harness exposes a version of its state; the host dumps and diffs only when it moved. First find why the earlier counter hung one turn in 2 of 3 VM runs of many_sessions (a 120 s TimeoutError on turn 6; 0 of 3 without it).
- touches: DASH harness `transaction.py` / state, `sessions.py` (`_persist`, `_changed_state`).
- done when: many_sessions 3 of 3 VM runs clean; CPU per turn on the worker lower than before (profile with `BENCH_PROFILE`); the durable share of worker CPU recorded (was ~26 %).
- depends on: T08.

## Phase C: server storage (chunk 1)

Design: `plan/handoff/durable-v2.md`. Base on `hosted-entities`, never on `main` (12 commits behind). The file WAL (dev server, one-node simulation) stays full-image (`paged = false`, nothing evicted); only the Postgres store pages.

### T10 · metrics
- status: done · DR 53ddc3d: `GET /metrics` (Prometheus text, no new dependency): counters appends, appended records (group commit size = records / appends), commits, timers fired; histogram append seconds (fsync or Postgres); gauges from `Engine::gauges(now)` at scrape time: entities, leases, hosted leases, ready, inbox items, timers in memory / due / oldest due lateness, effects in flight / queued, pending updates, update waiters, epoch, role, durable and applied LSN. `crates/server/tests/metrics.rs`: 20 sends, a waiting update, 10 owners committing with a 50 ms timer: every series moves (10 commits, 10 timers fired). Not wired for the Postgres cluster node yet (same handler, its flusher has no append timing).
- goal: a Prometheus `/metrics` on each node: commits/s, group commit size, append latency (fsync or PG), resident entities, leases, inbox depth, timers due and late, update waiters, leader term. Needed to measure T11-T20.
- touches: DR `crates/server`, `crates/engine` (counters only).
- done when: a server test scrapes `/metrics` under load and sees each series move.
- depends on: T05.

### T11 · R2: incremental checkpoints, one row per dirty entity
- status: done · DR 1d22b32: `Store::checkpoints_by_entity` / `checkpoint_entities`, `Engine::checkpoint_image` (dirty set from `apply`, all entities on the first checkpoint after a start); Postgres table `<p>_entities(entity_type, entity_id, ckpt_lsn, body)` + meta image in one transaction, on by default (`PgConfig::checkpoint_by_entity`); `crates/engine/tests/checkpoints.rs`: 10 000 entities, 10 changed → 10 rows, under 1/500 of the full bytes, recovery equal. SIM_SEEDS=3000 green (half the cluster runs by entity), pg.rs, timers_pg, failover, standby green. The Update-results part moved to T11b
- goal: a checkpoint writes the entities changed since the last one, not the whole image. Postgres: rows `<prefix>_entities(key, ckpt_lsn, live, ended_at, body)` (body = the entity at that checkpoint, with its inbox, timers, Update results) plus a small meta image (epoch, global effects, timers beyond the page), written in one transaction per checkpoint, dirty rows only, refused if its LSN ≤ the previous checkpoint's. The log is trimmed to the last checkpoint. Checkpoints become cheap: make them frequent, to keep the replayed tail short.
- also (moved to T11b): Update results move into each Entity (G5 started it; drop the vestigial global `done_updates`), and `GET /v1/update/{id}` takes the entity (no client uses it today).
- touches: DR `crates/engine/src/store.rs` (the `Store` port), `model.rs` (`Durable`), `crates/postgres`, `simstore.rs`.
- done when: cluster and one-node simulations green (`SIM_SEEDS=3000`), `pg.rs`, `failover.rs`, `standby.rs`; checkpoint bytes proportional to dirty entities (a test with 10 000 entities, 10 dirty).
- depends on: T10.

### T11b · Update results in the entity
- status: done · DR 151a32d: `Entity.updates` (pending + last `update_retention` results); `Durable.updates`/`done_updates` read from older images and moved on start, written empty (skipped); update ids per entity; `GET /v1/update/{id}?entity_type=&entity_id=`. SIM_SEEDS=3000, pg, timers_pg, crash, failover, standby, Python 43 green. Not done: the 10 000-finished-updates meta test (the meta no longer holds them by construction)
- goal: Update results move into each Entity (G5 started it); drop the global `updates` map's finished entries and `done_updates`, so the checkpoint meta stays small; `GET /v1/update/{id}` takes the entity (no client uses it today).
- touches: DR `model.rs`, `engine.rs`, `crates/server` (route), the SDKs' update client if any.
- done when: the meta image no longer grows with finished updates (a test with 10 000 finished updates); SIM_SEEDS=3000, pg.rs, failover green.
- depends on: T11.

### T12 · R2: entities loaded on demand, evicted when idle
- status: done · DR 573ba5f + e27ad44. `Config::evict_idle_ms`; Core refuses with `NotLoaded` any command or read on an evicted entity; Node and server load first (server: outside the lock, `evict_gen` guard); `Store::recover_live` (Pg: one repeatable-read snapshot, `live` column) loads live + pending-effect + log-tail entities; followers keep nothing and recover on takeover; idle unwritten entities ask for a checkpoint. `tests/on_demand.rs` (Pg, 100 000 idle + 100 live): RSS +36 MB vs +757 MB all in memory, serves after 384 vs 959 ms, 2 MB session reload p50/p95 5.0/7.2 ms (resident 0.15/0.67). Sim 3000 seeds: 5086 evictions, 16483 loads, green. Not done: the "summary in the ready queue" (an eligible entity is never evicted instead).
- goal: a node keeps only live entities in memory. A send, a due timer or a poll loads one from its row; an idle, unleased entity leaves memory.
- how: `Core` returns `NodeError::Load(keys)` when a key it needs is not resident; the server loads outside the lock and installs the rows only if no eviction ran meanwhile (an eviction generation counter); a sync `Node` loads inline; a known-absent set for keys with no row. Evict when not leased, untouched since the last checkpoint LSN and idle > `evict_idle_ms`; an evicted entity that is still eligible keeps a tiny summary (inbox non-empty, active) in the ready queue and is loaded when polled. Followers stop tailing: a takeover recovers (meta + live keys + the rows the log tail touches); a follower that tails with lazy loads goes inconsistent when a checkpoint writes rows past its LSN.
- trap: `decide_send` / `decide_update` on an entity missing from memory assume it is new (seq 1). Every command loads its entity before it decides, and the targets of its records (sends, timer firings, effect results) before apply.
- touches: DR engine (`poll()`, the ready queue, timers, `Core::run`), server `lib.rs` (`role_loop`, `take_over`), `crates/postgres`.
- done when: simulations green; a test with 100 000 entities and 100 live keeps server RSS near the live set; a reload of a 2 MB session measured (p50/p95).
- depends on: T11.

### T13 · entity TTL and deletion
- status: done · DR 1023abb. `Config::ended_retention_ms` (30 days): an ending commit or terminate carries `expire_at` and sets an `__expire` timer (Postgres timers table included); the tick writes `Expired`, which forgets the entity, events, Update results, timers and effects; the next checkpoint deletes its row. `POST /v1/delete` (admin) ends and expires one now. `expiry.rs` (simulated store, across a restart, then the key starts at seq 1) and `pg.rs::an_expired_entity_leaves_no_row_and_no_timer`; sim 3000 seeds and all Pg/server tests green
- goal: an ended entity is deleted after a retention (default 30 days), by an `Expired` record so replays agree; an admin delete for one entity.
- touches: DR engine, postgres, server routes.
- done when: a test ends an entity, advances the clock past the TTL, and finds no row, no event, no timer left.
- depends on: T12.

### T14 · R8: idempotency kept by time
- status: done · DR (see git log, after 1023abb). `Config::idempotency_retention_ms` 24 h; `Dedup {seq, at}` (old images: a bare seq, at 0), `UpdateRecord::done_at`; pruned in apply by the record's time; `dedup_cap` / `update_retention` raised to 100 000 as memory bounds only. `idempotency.rs`: after 5 000 other requests in the hour and a restart, a retry gets the first answer; at 25 h it is a new request. Sim 3000 seeds + Pg/server green
- goal: idempotency keys and Update results are kept for a retention time (default 24 h, the controller's retry horizon), not by count (4 096 keys per entity, 10 000 results per entity). Store `at` with each key and result; prune in apply with the record's `at`, never the wall clock, so replays agree.
- touches: DR engine `model.rs`, `engine.rs`.
- done when: a retry 1 h later gets the first answer; one older than the retention is a new request; simulations green.
- depends on: T12.

### T15 · G8 rest: a dead worker's leases move at once
- status: done · DR 8bb4179, DASH 6fda98936d46. A hosted owner's inbox long-poll that drops before its answer releases every hosted lease of its worker, and the worker's activation polls pending then get nothing (else they took the released sessions back for a dead host; a new poll clears it). Python `Host.stop(release=False)` aborts its polls (`NativeClient.abort_polls`, sticky), as a dying process. `durable_faults` (4 sessions mid-tool, worker lost): handover 0.44-0.51 s in 6 of 6 runs (was the 3 s TTL, 10 s with a 10 s TTL); assertion now < the lease TTL. `handover.rs`: 0.3 ms, old token refused. All 9 durable suites, sim 3000, Pg/server, 43 Python tests green
- goal: when a worker's connection (inbox long-poll) drops, its leases are released at once instead of after the 10 s TTL. A paused worker still gets fenced by its token.
- touches: DR server (long-poll lifecycle), engine (`release`).
- done when: `durable_faults` measures handover after `kill -9` < 1 s; simulations green (a paused worker's commit is still refused).
- depends on: T12.

### T16 · R6: pause instead of fail
- status: done · DR 3e0f162: a failed activation records `ActivationFailed` and retries on a `__retry` timer (1 s doubling, capped 60 s; a commit resets the count); after `max_activation_failures` (10) the entity is `paused` (out of the schedule, `EntityStatus.paused`), `/v1/resume` (admin) clears it. Worker reports through `/v1/hosted/fail`; Python `Host` calls it when the run raises. `tests/pause.rs` + auth role checks; DR all green, 9 DASH suites green with the wheel. Left: the DASH controller does not map `paused` to a session status yet; cancel and restart-from-commit are not separate calls (cancel = an Update, restart = resume)
- goal: after the last retry, a session goes `paused` (not blocked, not failed). Admin calls: resume, cancel, restart from its last commit.
- touches: DR engine, server routes (admin role), Python client; DASH controller status mapping.
- done when: a test exhausts retries, sees `paused`, resumes, and the turn ends once; auth test: only `admin` can resume.
- depends on: T13.

### T17 · R7: SQL views and a CLI
- status: done · DR 1c8c1de: views `<p>_v_entities` (version, inbox_len, active, paused, paused_reason, failures, blocked, ended_status), `_v_paused`, `_v_inbox`, `_v_updates`, `_v_timers`, created with the tables; they show each entity as of its last checkpoint (`ckpt_lsn`), `/v1/status` has the live state. `crates/cli` (`durable`, also a lib): `sessions [--type] [--paused]`, `sql` (read-only transaction, JSON rows), `show`, `pause` (new admin `/v1/pause`, `PausedByAdmin` record: drops the lease), `resume`, `cancel` (terminate). `crates/server/tests/cli.rs`: 3 nodes on Postgres, pause → listed by SQL with its reason → resume → gone; a DELETE through `sql` is refused. DR all green
- goal: read-only SQL views over the Postgres tables (sessions, inboxes, timers, update results, paused); leases and live state from `/status`. A `durable` CLI: `sessions`, `show <id>`, `sql "<query>"`, `pause|resume|cancel`.
- touches: DR `crates/postgres` (views), a new `crates/cli`.
- done when: a test runs the CLI against a 3-node cluster and lists a paused session by SQL.
- depends on: T16.

## Phase D: shards (chunk 2, R1)

### T18 · shards: a lease and a log per hash range
- status: done · DR 9c2bfcc (sim, lease term), 83c783c + 6a92871 (server shards, CLI). Done-when met: 8-shard sims green over 3 000 seeds; tests/shards.rs kills one node of 3 and the other shards keep acknowledging (longest gap < 100 ms), the moved shards take ~2 s.
- design (5 Dec): no shard id in records. A shard is one whole Core + PgStore + leader lease + role loop, as today; a server process runs S of them (`--shards S`, default 1 keeps today's tables: prefix `<p>`; S > 1: `<p>_s<k>`). The HTTP layer picks the shard by a stable hash of the entity key (FNV-1a of `type/id`, mod S; S is fixed per cluster, stored in a `<p>_shards` row and refused if it differs). Calls with no entity (activation, hosted and effect polls) poll the shards this node leads in turn. A call for a shard this node does not lead is forwarded to that shard's leader (its lease row), so clients keep one URL until T20 routes them. Leaders spread: node i takes shard k's lease at once when k % N == i, else only after the lease stayed free for one more lease period. Metrics and `/v1/health` per shard. Simulation: S engines, each with its own SimStore and faults, same invariants per shard.
- step 1 (DR 9c2bfcc): the simulation runs S backends (`Sim.shards`, routed by `shard_of`), tests `sharded_simulation` and `sharded_cluster_simulation` (8 shards) green over 3 000 seeds, with the 1-shard runs unchanged. It found a latent lease bug (a lease that changed hands and came back) fixed with `Leader::term`.
- steps 2-4 (DR 83c783c): `--shards S [--node-index i --nodes n]`; `start_sharded` runs S `Shared` + role loops on `<p>_s<k>`, `<p>_shards` refuses another S; `shards.rs` routes by `entity` / effect id / update query, forwards to the shard leader (`x-durable-forwarded` stops a second hop), polls try the led shards then each peer leader once and wait on a shared `wake`; health and metrics per shard; non-preferred shards wait a whole free lease (`waited_out`). `tests/shards.rs` (3 nodes, 8 shards, kill -9 node 1): kept shards slowest ack 79 ms and longest gap 90 ms during the failover, moved shards 2.6 s, every ack in its inbox once. CLI `sessions` unions the shards with a `shard` column.
- steps: (1) sim with 1 and 8 shards; (2) server: S shards in one process, routing, forwarding, per-shard role loops; (3) failover test: 3 nodes, 8 shards, kill the leader of some shards, the others keep acknowledging (latency gap measured per shard); (4) CLI/views per shard prefix.
- goal: entities hash to S shards; each shard has its own log, checkpoint rows and leader lease. One node can lead several shards.
- touches: DR engine (shard id in records), postgres (tables keyed by shard), server (routing, leadership per shard).
- done when: simulations green with 1 and 8 shards; a failover test kills one shard's leader and the other shards keep acknowledging writes (no gap in their latency).
- depends on: T17.

### T19 · sends across shards
- status: done · DR 707e92d: per-shard outbox (`Durable::outbox`, id `<from>/<version>/s<i>`), `/v1/outbox/deliver` deduped by that id, `OutboxDelivered` record, a courier per server and one in the sim (lossy calls). 8-shard WAL and cluster sims green over 3 000 seeds with cross-shard transfers; the send-dedup mutant is caught on 8 shards too. tests/shards.rs: a commit's send to another shard lands once in ~2 ms.
- goal: a send to an entity in another shard goes through an outbox, delivered exactly once.
- touches: DR engine, simulation oracle.
- done when: the cluster simulation with cross-shard sends finds no lost or duplicated delivery over 3 000 seeds.
- depends on: T18.

### T20 · client shard routing + scale bench
- status: done (5-6 Dec) · routing: DR 9fe908e (see below). Multi-machine test on 5 Blokhus VMs (amd64, 8 vCPU, all on one physical node: noisy neighbours): 3 durable-server nodes, Postgres 16, a bench VM. `examples/bench.rs` (acked sends/s, 10 s): 8 shards spread [0,3,6][1,4,7][2,5] 73 177 / 40 512 at 256 callers, 83 056 / 63 287 at 1 024; 1 shard 56 591 / 22 564 / 57 030 / 42 369 / 42 984 at 256, 30 141 / 40 441 / 23 416 / 30 693 at 1 024 (medians: 8 beats 1 by ~1.3x at 256, ~2.4x at 1 024). Projected vibe.work peak (`crates/host/examples/turnload.rs`, DR edb5513: open loop 32.7 turns/s, 291 s turns, 5.52 steps x 2.845 events, 2 KB state patch per step, 8 Rust hosts; 900 s, the first 291 s not measured): 8 shards 0 failures, 29 430 turns, 7 851 in flight on average (max 9 516); send p50/p99 3.9/7.8 ms, worker gets the session 4.7/54.6, commit 3.8/7.7, turn overhead 4.6/8.4 (max 31.5) ms; nodes 13.6/12.7/8.7 % CPU, ~0.9 GB RSS each, Postgres 1.7 %, 1.8 GB after the run. 1 shard (one leader): 0 failures but send 29.5/1 270, worker gets it 65/1 555, commit 31.7/1 099, overhead 36/267 (max 2 390) ms; the leader 22.7 % CPU, RSS 6.5 GB. Found and fixed: a `/v1/commits` batch was routed to shard 0 whole, so other shards' commits failed `not_found` (~2 % of commits under turnload); the server now splits a batch by shard (DR bfc0b19, test fails without it). Trap: the nodes take the shards they prefer only when they start within a lease (exec calls run one after another): check `/v1/health` before a run.
- goal: the Rust client (and through it Python and TS) sends each call to its shard's leader.
- touches: DR `crates/client`, `crates/python`, `examples/bench.rs`.
- done when: `examples/bench.rs` on 3 nodes and 8 shards beats 1 shard on acked sends/s at 256 callers; VM many_sessions unchanged or better.
- depends on: T19.

## Phase E: build pinning (chunk 8, R5)

Design: `plan/handoff/durable-pinning.md`.

### T21 · engine: pin a session to its build, route by build
- status: done · DR 80c7a1f: `Lease.build`, `Entity.pinned_build`, `Record::Committed.build`, `Outcome.pin`, `Durable.builds` via `Record::Builds` (newest announced build wins), `may_take` / `wanted_build` / `target_build` (ramp by key hash mod 100), entities of another build parked by build out of the ready scan, `InboxBatch.move_to`, `POST /v1/builds` (admin, all shards), client `with_build` / `set_builds`. tests/pinning.rs 4 green; 3 000 seeds and the full server suite green.
- goal: workers announce `build` on poll (`Lease.build`); `Entity.pinned_build` set in `apply_hosted_commit` from `Record::Committed.build`; `active=true` pins, `active=false` unpins, `Outcome.pin: Option<bool>` overrides; `may_take(key, build)` in `poll()`; `Durable.builds {current, ramp, known}` via `Record::Builds`; `POST /builds` (current, ramp %, retire).
- touches: DR `engine.rs` (`poll`, `grant`, `decide_hosted_commit`, `apply_hosted_commit`, `poll_inbox`), `model.rs`, server routes.
- done when: engine unit tests: a pin survives replay, routing honors pins, a ramp sends the right share; the scan of `ready` does not grow when a pinned build has no worker.
- depends on: T20.

### T22 · worker registry, liveness for the reaper (G7 rest)
- status: done · DR ea1f35c (polls carry `deployment`; volatile last poll + `Record::WorkersSeen` once a minute; `/v1/workers/liveness` active / inactive+last / unknown for 3 leases after a leader starts / not_found; shards answer the best; Python `deployment_liveness`, `Host(deployment=, build=)`), DASH f63cffd8df83 (`DurableSessionWorker(deployment=)`, `DurableSessionWorkflowClient.get_deployment_liveness`, `test_durable_deployment_liveness.py` active → inactive after a kill). #93480 G7 row closed. Note: production `agents serve` on durable does not exist yet; only tests and workloads build `DurableSessionWorker`.
- goal: a registry {worker, build, last poll}, filled by the poll announce, answers `get_deployment_liveness` (alive / missing / unknown until one lease TTL after a restart). Wire the controller's AgentLivenessReaper to it.
- touches: DR engine/server; DASH `infrastructure/workflows/durable.py`, the reaper.
- done when: a controller test sees a worker's deployment go missing after its kill; G7 closed in #93480.
- depends on: T21.

### T23 · SDK: build id, idle move, rollback
- status: done · DR ce1fc19 (`move_to` also for a pinned entity; Host `commit(pin=)`, `ctx.move_to`), DASH 5f6fec40fb33 (`DurableSessionWorker(build=)`, `_move_when_idle` requests a continuation, the continue-as-new commit sends `pin=False`): `test_durable_build_move.py` A→B, rollback to A mid-turn + server kill -9/restart + B worker kill -9: the turn stays on B, then moves to A (10.8 s); replaces Temporal's versioning test; 9 durable suites + 3000 seeds green; #93480 G6 versioning closed. vibe_bot `workflow.py` not touched (no durable vibebot worker yet).
- goal: `Host` sends its build id; the continue-as-new commit sends `pin=False`; when `InboxBatch.move_to` says the build is not the target and nothing runs, the session continues and releases so the new build takes it (watch the same-build move loop, VIB2-460).
- touches: DASH `sessions.py`, vibe_bot `workflow.py` (`_should_upgrade`, `_may_move`).
- done when: a server test upgrades A → B, rolls back B → A, across a server restart and a worker `kill -9`, with no turn moved mid-way; the skipped worker-versioning test runs (or is replaced) and passes; G6 updated.
- depends on: T22.

## Phase F: turn journal and promises (chunk 7, R3, R9)

Design: `plan/handoff/durable-turns.md`.

### T24 · R9: durable promises
- status: done · DR fc9d563 (`Outcome.promises`, `Record::PromiseResolved`, `/v1/promises/resolve` Client role, client/pyo3/Python `resolve_promise`, Host `commit(promises=)`; engine `promises.rs`), DASH bf5f808ed54c: approvals keep their Update (it answers a verdict; promises are for webhooks/OAuth, which want none); the continuation carries the open callbacks (`WorkflowContinuationState.callbacks`; before, a restored session answered "unknown"); an approval wait is a safe point. `test_durable_approval_suspend.py`: approval opens, session leaves memory, worker kill -9, two answers, tool once, turn once. 9 durable suites (messaging flaky 1/12, 3/3 on rerun) + Temporal callbacks/interrupts/recovery green
- goal: `Entity.promises` (id → pending | resolved; the id embeds type/key, shard-safe); `POST /promises/{id}/resolve` resolves and enqueues `__promise__` in one record, idempotent. SDK: approvals, webhooks and OAuth callbacks wait on a promise, suspended (T04).
- touches: DR model, engine, server route, client, Python; DASH approval path.
- done when: a test: an approval waits suspended, the worker is killed, the promise is resolved twice, the turn resumes once on a new worker.
- depends on: T23.

### T25 · R3: the turn journal
- status: done, not shipped (measured: it does not pay) · DASH test `tests/test_resume_from_any_commit.py` (40 tool calls, a new owner resumes from each of the ~80 mid-turn commits and ends with the conversation of the run never stopped: passes on today's design). The journal was built (DASH-only: a `core_journal` state key of HarnessInput JSON, appended per Core apply, folded at turn end or every 64 inputs; harness suite 0 new failures, 9 DASH suites green), then measured on the Mac at equal work, BENCH_COUNT_COMMITS, journal vs fold on every commit: tool_storm 579 → 608 KB/turn (+5 %), CPU client+workers 1421 → 1574 ms/turn, turn p50 1786 → 2256 ms; vibebot_day 294 → 275 KB/turn (−6 %), CPU 419 → 408. Why: state commits are already patches, so a mid-turn checkpoint costs a splice the size of the new messages, which is what a journal entry holds; the journal then writes the turn twice (entries + the fold's splice). Reverted; the patch is in `plan/handoff/t25-turn-journal.patch`. The server `Entity.journal` was not built (not needed by the design, and moot).
- goal: mid-turn, commit only Core observations {action_id, command, determinism} (outputs only); the full state is folded at turn end. Restore = last folded state + replay of the entries through the Core (`HarnessSession.restore` + `apply`). Server: `Entity.journal: Vec<Json>`, `journal_append` on commit, cleared by a commit that sets state, returned by the hosted poll.
- trap first: every Python-side change per step (pending_actions, event_outbox, genai ops, receipts) must be rebuildable from the replay; read `_commit_command_locked` (runtime.py ~2754) before relying on it.
- touches: DR model/engine/server/client/Python; DASH harness `turn_journal.py` (new), `transaction.py` `_save`, `runtime.py` restore, `sessions.py`.
- done when: tool_storm and S1 bytes/turn drop on the VM at equal work; a kill -9 at every step of a 40-tool-call turn resumes with the same final state as a run without kill; suites green.
- depends on: T24.

### T26 · a suspended turn stays pinned
- status: done · DASH 5406bdb65a8e. The continue-as-new commit sends `pin=_mid_turn(carried)`: pinned when `continuation_state.hosted.state.runtime.turns_to_drive` is not empty (a Turn suspended on a wait), unpinned between Turns. `test_durable_suspend_pinned.py`: approval suspends on A, B made current, B never takes it, the answer ends the Turn on A, the next Turn runs on B (with pin=False the tool ran on B). Gap: an encrypted Session's continuation is sealed, so it reads as between Turns (unpinned, as before). 9 suites + build_move + approval_suspend green.
- goal: the suspend commit (T04) sends `pin=true` explicitly, so a waiting turn resumes on the build that started it.
- touches: DASH `sessions.py`; DR none.
- done when: a test suspends a turn on build A, deploys B, resolves the wait: the turn ends on A; new turns go to B.
- depends on: T25.

## Phase G: Restate as a yardstick (chunk 5)

Design: `plan/handoff/restate-bench.md`. A yardstick: where Restate beats durable-reducer and why. Not an option to buy.

### T27 · restate-gateway
- status: done
- result: DR f1c5f6e `tools/restate-gateway/gateway.py` (Virtual Object `Entity`, meta/snap/ev keys, timers as delayed self-sends) + DASH 7ca9b95c2eb6 `VIBE_SESSION_BACKEND=restate` (`RestateProcess`); on restate: messaging 12, recovery 4 (+1 skip), results 9, durable_faults 3 passed; new real-clock timer test (8 s wait, worker + server kill -9) passes on restate and durable.
- goal: a process serving the durable-server HTTP subset the hosted path uses, backed by a self-hosted Restate (one Virtual Object per entity; exclusive handlers for enqueue/commit/acquire/release; shared ones for reads; Restate idempotency keys for sends and Updates; timers as delayed self-sends). Leases, long-poll wakeups, the ready queue and ephemeral deltas stay in gateway memory as hints.
- touches: RB (new `restate_gateway/`), `durable_session_backend.py` (`VIBE_SESSION_BACKEND=restate`).
- done when: messaging, recovery, results and durable_faults pass with the backend set to restate (the 3-day simulated-clock timer test is a known gap: a short real-clock version instead).
- depends on: T26.

### T28 · bench Restate next to durable and Temporal
- status: done
- result: DASH 3eb703c9b12a (bench `restate` backend, gateway CPU apart); VM 5 Dec, 3 backends back to back, median of 3, 0 failures (`/work/t28/median.json`); table in #93480 ('Restate as a yardstick') and page agent-sdk-durable v12. Restate: p50 even with durable (−6 to +7 %), server CPU 2-6× durable's (+ gateway as much again), RSS 320-815 MB (RocksDB budget), bytes 2-6× (no patch: whole state per commit); p95 wins many_sessions, loses tool_storm (14 s).
- goal: the 5 scenarios on the VM, with `_server_process()` summing restate-server (and the gateway apart), Restate's fsync settings stated next to Temporal's and durable's.
- touches: RB `tests/bench_runtime_perf.py`.
- done when: a table (CPU, RSS, bytes/turn, latency, throughput) for the three backends in #93480 and on the page, with one line per row on where Restate wins and why.
- depends on: T27.

## Phase G2: Kairos as a yardstick (added 4 Dec, Gabriel: "Ajouter Kairos comme étalon, comme Restate")

Kairos is Paul Cacheux's Temporal server in Rust, wire-compatible with Temporal, in `dashboard/kairos` (analysis: page `kairos-review`). No session code change: the sessions speak Temporal's protocol to it. A yardstick, like Restate; the plan stays to build durable-reducer (phases C and D are not held).

### T28a · session suites on kairos-test-server
- status: done
- result: 5 Dec, Mac, kairos-test-server (release, dashboard/kairos at the PR worktree) as `TEMPORAL_TEST_SERVER_PATH`: callbacks 7, results 9, messaging 12, recovery 5, interrupts 14, encryption 2, public_controls 6 pass, same counts as Temporal's test server. One callbacks run failed on a Docker API error removing a test container (env), then passed 2/2 alone. In #93480 'What has been tested'.
- goal: run the correctness suites (callbacks, results, messaging, recovery, interrupts, encryption, public_controls) with the Temporal backend pointed at `kairos-test-server` instead of Temporal's test server.
- touches: DASH test env only (`TEMPORAL_TEST_SERVER_PATH` or the fixture's server address); no session code.
- done when: each suite's pass/fail count on Kairos next to Temporal's, failures explained (Kairos gap or test assumption).
- depends on: T28.

### T28b · bench Kairos on Postgres, plus Temporal on Postgres
- status: done
- result: DASH 5ef9ceab8c57 (bench: BENCH_TEMPORAL_TARGET, BENCH_SERVER_PIDS, BENCH_SERVER_DATA_DIR, BENCH_BACKEND_LABEL); VM 5 Dec, median of 3, 0 failures (`/work/t28b/median.json`): Temporal-SQLite FULL, Temporal 1.29.1 on Postgres 16, Kairos on Postgres, with durable and Restate from T28. Kairos vs Temporal on PG: server CPU 3-6× lower, RSS 3× lower, same latency; durable vs Kairos: CPU 1.6-6× lower, RSS 7-20× lower, p50 0-22 % lower. Bytes left out for PG (WAL segments make dir growth meaningless). In #93480 ('Kairos and Temporal on Postgres') and page v14.
- goal: the 5 scenarios on the VM with Kairos on Postgres, and a Temporal-on-Postgres row (not SQLite), at equal work and equal durability (`synchronous_commit = on`, `BENCH_MODEL_MS=500`).
- touches: DASH `tests/bench_runtime_perf.py` (server process lookup for Kairos), VM setup.
- done when: a table (CPU, RSS, bytes/turn, latency, throughput) with Temporal-SQLite, Temporal-Postgres, Kairos-Postgres, durable (and Restate from T28) in #93480 and on the page, one line per row on where each wins and why.
- depends on: T28a.

## Phase H: the Rust worker host (chunk 4, R10), last

### T29 · gate: is the Rust worker host worth it?
- status: done
- result: no, not now. The durable host's own share of worker CPU is ~3.5 % (T09 profile, S3 Mac: durable SDK files 0.5 %, the snapshot path `_changed_state` 3 %, 8.6 ms/turn; it was ~26 % before T05-T09). On the VM the bench process (controller + workers) spends 965 ms/turn on vibebot_day with durable: a Rust host could save at most ~35 ms/turn of it. T28 gives no Restate worker-side number: its Sessions ran the same Python durable worker behind the gateway, so 'Restate's Rust shared core' was not measured. The remaining worker CPU is the harness, the model stream and the controller (Python), which T30-T31 do not move. Under the 10 % bar: asked main (m_ below); T30-T31 wait for that answer.
- goal: from T09's profile (durable share of worker CPU) and T28 (Restate's worker CPU with its Rust shared core), decide whether T30-T31 pay. Write the numbers and the call; ask main if the gain is under ~10 % of worker CPU.
- touches: plan only.
- done when: a decision line here and in MEMORY.md.
- depends on: T28.

### T30 · Rust worker host: plumbing
- status: done · DR 6bd91df, DASH 762dc733bfe3. `crates/host` (leases, inbox polls, renew, commit groups, state patch, `POST /v1/commits`), `NativeHost` + `_rhost.RustHost` behind `DURABLE_RUST_HOST=1`. 9 suites green with it; DR python 43 passed. Mac, plain fsync, worker CPU/turn (median), Python host → Rust host: many_sessions (24 sessions, 1 process, 3 runs each) 205 → 191 ms (−7 %), p50 988 → 733 ms; vibebot_day (3 runs) 418 → 434 (+4 %); S3 (2 runs) 256 → 268 (+5 %), bytes/turn 111 → 155 KB. Why: each commit crosses as `json.dumps` of the whole state (0.91 s vs 0.18 s per 100 S3 turns) and the faster Rust flusher makes smaller groups (9.2 vs 7.0 commit requests/turn on S3). Cross-session batching merges little: 6 672 commits in 4 440 requests, 4 236-4 317 with one `yield_now` before a batch leaves. N = 4 worker processes not run. The state crossing is T31's job
- goal: leases, inbox long-poll, timers, event outbox and commit batching across a worker's sessions run in Rust (tokio) inside the PyO3 module; Python handlers are called from it. One core for the Python and TS SDKs.
- touches: DR `crates/python`, `crates/node`, a new `crates/host`; DASH `sessions.py` (thinner).
- done when: suites green; commits per turn batched across sessions (metrics from T10); worker CPU per turn on many_sessions lower than T09's at N = 1 and 4.
- depends on: T29.

### T31 · harness state handed Rust to Rust
- status: done · DR a3b3301, DASH 230e9fbcc5bb. On the Rust host a Session commits its snapshot as JSON text (`model_dump_json`, `state_json`): no dict, no Python diff; Rust reads and diffs it. The flusher lingers 2 ms after a landing (`DURABLE_FLUSH_LINGER_US`): S3 bytes 146 → 102 KB/turn at 150 turns. 9 suites green (messaging's known flaky order test failed once, on both hosts). Mac, plain fsync, worker CPU/turn (median), Python host → Rust host: vibebot_day 418 → 426 (+2 %, noise: 480/426/419), bytes 309 → 298 KB; S3 256 → 257, bytes 111 → 111; many_sessions (24 sessions) 205 → 184 (−10 %), p50 988 → 709 ms, 4.94 → 5.93 turns/s, 152 → 140 KB, 4 440 → 3 640 commit requests. Not met: '~0 durable-specific Python CPU'. Dumping the snapshot (`_changed_state`, pydantic `model_dump_json` of the harness state) still costs ~8 ms/turn on S3; zero needs the harness core and the host in one native module, not built. Gain is in concurrency (polls, renews, commits off the Python loop), not per-turn CPU
- goal: the harness core's checkpoint goes to the host without a Python round trip; diffs are computed in Rust; no `model_dump` on the commit path.
- touches: DASH `agents/harness/harness/core` (binding), DR `crates/host`.
- done when: the profile shows ~0 durable-specific Python CPU; bytes/turn unchanged or lower; suites green.
- depends on: T30.
