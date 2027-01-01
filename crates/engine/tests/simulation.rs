//! Deterministic simulation of the whole system: the real engine, node and
//! WAL on a simulated disk, driven by one seeded RNG that plays clients,
//! reducer workers, effect runners, the clock and the faults.
//!
//! Faults: power loss (unsynced bytes lost, torn writes), fsync failures,
//! lost requests and lost replies, duplicate effect completions, workers
//! paused past their lease, worker crashes, effect errors and timeouts.
//!
//! After a faulty phase and a calm phase that lets everything drain, the
//! oracle checks the guarantees of docs/design.md section 6.
//!
//! `SIM_SEEDS=2000 cargo test --release --test simulation` runs more seeds;
//! `SIM_SEED=1234` replays one.

mod checker;

use durable_engine::disk::SimDisk;
use durable_engine::simstore::{SimDb, SimDbFaults, SimStore};
use durable_engine::*;
use rand::{Rng, SeedableRng};
use rand_chacha::ChaCha8Rng;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value as Json};
use std::collections::{BTreeMap, BTreeSet};

// ---------------------------------------------------------------------------
// The reducer under test: an account with a balance and traces of everything
// it applied, so the oracle can check exactly-once delivery.
// ---------------------------------------------------------------------------

const TYPE: &str = "acct";
const ENTITIES: usize = 5;

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
struct Acct {
    balance: i64,
    applied: Vec<String>,
    notified: Vec<String>,
    notify_failed: Vec<String>,
    ticks: Vec<String>,
}

fn key(i: usize) -> EntityKey {
    EntityKey::new(TYPE, format!("a{i}"))
}

// ---------------------------------------------------------------------------
// Hosted entities, as the Agents SDK's Sessions use them: an owner takes the
// lease, keeps it across commits by polling the inbox, commits its whole state
// and an event per input with the lease token, and loses the lease when it
// crashes, pauses past it or lets it go.
// ---------------------------------------------------------------------------

const HOSTED: &str = "sess";
const HOSTED_ENTITIES: usize = 3;

fn hosted_key(i: usize) -> EntityKey {
    EntityKey::new(HOSTED, format!("h{i}"))
}

/// A hosted entity's state: every input it applied, in order.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
struct Sess {
    applied: Vec<String>,
}

/// A commit the owner sent and has no answer for yet: retried as is.
struct HostedCommit {
    req: CommitRequest,
    state: Sess,
}

/// What an owner holds while its lease lives (as far as it knows).
struct Owned {
    entity: EntityKey,
    token: u64,
    version: u64,
    /// The last inbox seq `state` applied.
    through_seq: u64,
    state: Sess,
    pending: Option<HostedCommit>,
    /// Frozen (GC, VM) until then: its lease may expire meanwhile.
    paused_until: Millis,
}

struct HostedWorker {
    name: String,
    owned: Option<Owned>,
    down_until: Millis,
}

fn s(v: &Json, field: &str) -> String {
    v[field].as_str().unwrap_or_default().to_string()
}

/// One handler: the new state, or an error (the item is then rejected, or the
/// update answered with an error). Effects, timers and sends go to `out`.
fn handle(state: &Acct, item: &Item, out: &mut Outcome) -> Result<(Acct, Option<Json>), String> {
    let p = &item.action.payload;
    let mut st = state.clone();
    let mut result = None;
    match item.action.ty.as_str() {
        "add" => {
            let id = s(p, "id");
            st.balance += p["n"].as_i64().unwrap();
            st.applied.push(id.clone());
            if p["notify"].as_bool() == Some(true) {
                out.effects.push(EffectSpec {
                    name: "notify".into(),
                    input: json!({ "tag": id }),
                    on_ok: Some("notified".into()),
                    on_err: Some("notify_failed".into()),
                    retry: RetryPolicy {
                        max_attempts: 3,
                        initial_backoff_ms: 50,
                        max_backoff_ms: 400,
                    },
                    timeout_ms: 300,
                                    scope: None,
                    idempotency_key: None,
                });
            }
            if let Some(ms) = p["timer_ms"].as_u64() {
                out.timers.push(TimerSpec {
                    key: id.clone(),
                    after_ms: ms,
                    action: Action {
                        ty: "tick".into(),
                        payload: json!({ "id": id }),
                    },
                });
            }
        }
        "transfer" => {
            let id = s(p, "id");
            let n = p["n"].as_i64().unwrap();
            st.balance -= n;
            st.applied.push(id.clone());
            out.sends.push(SendSpec {
                to: EntityKey::new(TYPE, s(p, "to")),
                action: Action {
                    ty: "add".into(),
                    payload: json!({ "id": format!("{id}>rx"), "n": n }),
                },
            });
        }
        "notified" => st.notified.push(s(p, "tag")),
        "notify_failed" => st.notify_failed.push(s(&p["input"], "tag")),
        "tick" => st.ticks.push(s(p, "id")),
        "boom" => return Err("boom".into()),
        "get" => {
            st.applied.push(s(p, "id"));
            result = Some(json!({ "balance": st.balance }));
        }
        "fail" => return Err("refused".into()),
        other => return Err(format!("unknown action {other}")),
    }
    Ok((st, result))
}

fn reduce_batch(state: &Acct, items: &[Item]) -> (Acct, Outcome) {
    let mut st = state.clone();
    let mut outcome = Outcome::default();
    for item in items {
        let mut out = Outcome::default();
        match handle(&st, item, &mut out) {
            Ok((next, result)) => {
                st = next;
                outcome.effects.extend(out.effects);
                outcome.timers.extend(out.timers);
                outcome.sends.extend(out.sends);
                if let Some(update_id) = &item.update_id {
                    outcome.update_results.push(UpdateResult {
                        update_id: update_id.clone(),
                        outcome: UpdateOutcome::Ok {
                            result: result.unwrap_or(Json::Null),
                        },
                    });
                }
            }
            Err(error) => match &item.update_id {
                Some(update_id) => outcome.update_results.push(UpdateResult {
                    update_id: update_id.clone(),
                    outcome: UpdateOutcome::Err { error },
                }),
                None => outcome.rejected.push(Rejection {
                    seq: item.seq,
                    error,
                }),
            },
        }
    }
    (st, outcome)
}

fn hash(outcome: &Outcome) -> String {
    let bytes = serde_json::to_vec(outcome).unwrap();
    let mut h: u64 = 0xcbf29ce484222325;
    for b in bytes {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x100000001b3);
    }
    format!("{h:016x}")
}

/// Snapshot + replay of the log, checking every outcome hash.
fn rehydrate(r: &Rehydration) -> Acct {
    let (mut st, mut version) = match &r.snapshot {
        Some(snap) => (
            serde_json::from_value(snap.state.clone()).unwrap(),
            snap.version,
        ),
        None => (Acct::default(), 0),
    };
    for entry in &r.log {
        assert_eq!(entry.version, version + 1, "log versions are consecutive");
        let (next, outcome) = reduce_batch(&st, &entry.items);
        assert_eq!(
            hash(&outcome),
            entry.outcome_hash,
            "replay diverged at v{}",
            entry.version
        );
        st = next;
        version = entry.version;
    }
    assert_eq!(
        version, r.version,
        "snapshot + log reach the entity version"
    );
    st
}

// ---------------------------------------------------------------------------
// Actors
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
enum Op {
    Send {
        entity: EntityKey,
        action: Action,
        id: String,
        acked: bool,
    },
    Update {
        entity: EntityKey,
        action: Action,
        id: String,
        registered: bool,
    },
}

struct Client {
    op: Option<Op>,
    next_at: Millis,
}

struct PendingCommit {
    req: CommitRequest,
    state: Acct,
    at: Millis,
    tries: u32,
}

struct Worker {
    name: String,
    cache: BTreeMap<EntityKey, (u64, Acct)>,
    pending: Option<PendingCommit>,
    down_until: Millis,
    /// Effects its own commits claimed (eager), with their result and when it
    /// completes them.
    eager_tasks: Vec<(EffectTask, EffectResult, Millis)>,
    /// A lease an eager completion handed it: it reduces that entity next.
    eager_activation: Option<Activation>,
}

struct Runner {
    name: String,
    task: Option<(EffectTask, EffectResult, Millis)>,
}

#[derive(Clone, Copy)]
struct Faults {
    crash: f64,
    fsync_fail: f64,
    torn: f64,
    lost_request: f64,
    lost_reply: f64,
    pause: f64,
    worker_crash: f64,
    effect_error: f64,
    effect_slow: f64,
    duplicate_completion: f64,
    give_up: f64,
    /// A reply waits for a later group commit instead of flushing now.
    defer_flush: f64,
    // Cluster only.
    /// A request goes to a random node, not the one believed to lead.
    misroute: f64,
    /// The database is unreachable for a while (a Postgres failover).
    db_outage: f64,
    /// One node cannot reach the database for a while.
    partition: f64,
    /// One node freezes (GC, VM), often past its lease, then resumes.
    node_pause: f64,
}

impl Faults {
    fn calm() -> Self {
        Faults {
            defer_flush: 0.0,
            misroute: 0.0,
            db_outage: 0.0,
            partition: 0.0,
            node_pause: 0.0,
            crash: 0.0,
            fsync_fail: 0.0,
            torn: 0.0,
            lost_request: 0.0,
            lost_reply: 0.0,
            pause: 0.0,
            worker_crash: 0.0,
            effect_error: 0.1,
            effect_slow: 0.0,
            duplicate_completion: 0.1,
            give_up: 0.0,
        }
    }
}

#[derive(Default, Debug)]
struct Oracle {
    /// op id -> balance delta of the entity it applies to.
    deltas: BTreeMap<String, (EntityKey, i64)>,
    acked: BTreeMap<String, EntityKey>,
    booms: BTreeSet<String>,
    notify_ids: BTreeSet<String>,
    timer_ids: BTreeSet<String>,
    transfers: BTreeMap<String, EntityKey>,
    /// Update results as observed by clients (every poll), and as committed.
    observed: BTreeMap<String, Vec<UpdateOutcome>>,
    committed_results: BTreeMap<String, UpdateOutcome>,
    /// (entity, version) -> token of the commit that produced it.
    commits: BTreeMap<(EntityKey, u64), u64>,
    executed_tags: BTreeMap<String, u32>,
    /// Hosted entities: acknowledged sends, and every commit an owner saw land
    /// ((entity, version) -> the token it carried).
    hosted_acked: BTreeMap<String, EntityKey>,
    hosted_commits: BTreeMap<(EntityKey, u64), u64>,
}

#[derive(Default, Debug)]
struct Stats {
    steps: u64,
    /// Sharded: outbox sends a courier delivered (retries included).
    outbox_deliveries: u64,
    crashes: u64,
    fsync_crashes: u64,
    commits: u64,
    duplicate_commits: u64,
    stale_commits: u64,
    rehydrations: u64,
    replayed: u64,
    effects_run: u64,
    /// Effects claimed by the worker that committed them.
    eager_claimed: u64,
    /// Eagerly claimed effects their worker never completed (crash).
    eager_lost: u64,
    /// Entities reduced on a lease an eager completion handed over.
    eager_activations: u64,
    worker_crashes: u64,
    /// Hosted entities: leases granted, commits landed, commits refused for a
    /// lost lease, leases let go, owners crashed.
    hosted_grants: u64,
    hosted_commits: u64,
    hosted_stale: u64,
    hosted_releases: u64,
    hosted_crashes: u64,
    pauses: u64,
    lost: u64,
    truncated_bytes: u64,
    /// Replies held for a later group commit.
    deferred: u64,
    // Cluster only.
    failovers: u64,
    deposed: u64,
    outages: u64,
    partitions: u64,
    node_pauses: u64,
    /// Entities on demand: entities a sweep dropped, commands that loaded first.
    evictions: u64,
    entity_loads: u64,
}

impl Stats {
    fn add(&mut self, s: &Stats) {
        self.steps += s.steps;
        self.outbox_deliveries += s.outbox_deliveries;
        self.crashes += s.crashes;
        self.fsync_crashes += s.fsync_crashes;
        self.commits += s.commits;
        self.duplicate_commits += s.duplicate_commits;
        self.stale_commits += s.stale_commits;
        self.rehydrations += s.rehydrations;
        self.replayed += s.replayed;
        self.effects_run += s.effects_run;
        self.eager_claimed += s.eager_claimed;
        self.eager_lost += s.eager_lost;
        self.eager_activations += s.eager_activations;
        self.worker_crashes += s.worker_crashes;
        self.hosted_grants += s.hosted_grants;
        self.hosted_commits += s.hosted_commits;
        self.hosted_stale += s.hosted_stale;
        self.hosted_releases += s.hosted_releases;
        self.evictions += s.evictions;
        self.entity_loads += s.entity_loads;
        self.hosted_crashes += s.hosted_crashes;
        self.pauses += s.pauses;
        self.lost += s.lost;
        self.truncated_bytes += s.truncated_bytes;
        self.deferred += s.deferred;
        self.failovers += s.failovers;
        self.deposed += s.deposed;
        self.outages += s.outages;
        self.partitions += s.partitions;
        self.node_pauses += s.node_pauses;
    }
}

fn debug() -> bool {
    std::env::var("SIM_DEBUG").is_ok()
}

fn chance(rng: &mut ChaCha8Rng, p: f64) -> bool {
    p > 0.0 && rng.gen_bool(p)
}

/// The output gate, as a node runs it. A reply whose LSN is not durable yet
/// either waits for a later group commit (it is never delivered: the caller
/// sees a lost reply and retries, and a crash drops what is pending) or
/// flushes now, with everything else pending.
fn deliver<T, S: Store>(
    core: &mut Core,
    store: &mut S,
    gated: Gated<T>,
    defer: bool,
    stats: &mut Stats,
) -> Option<Result<T, NodeError>> {
    if gated.lsn > core.durable() {
        if defer {
            stats.deferred += 1;
            return None;
        }
        if flush_and_checkpoint(core, store).is_err() || gated.lsn > core.durable() {
            return None;
        }
    }
    Some(gated.result)
}

/// What runs the engine: one node on a simulated disk, or a cluster of nodes
/// on a simulated shared database.
trait Backend {
    /// Run `f` on the node the caller reaches; `None` when the request or
    /// its reply never makes it.
    fn call<T>(
        &mut self,
        rng: &mut ChaCha8Rng,
        now: Millis,
        faults: &Faults,
        stats: &mut Stats,
        f: impl FnOnce(&mut Core, Millis) -> Gated<T>,
    ) -> Option<Result<T, NodeError>>;
    /// Background work and faults: flushes, ticks, crashes, restarts, failovers.
    fn step(&mut self, rng: &mut ChaCha8Rng, now: Millis, faults: &Faults, stats: &mut Stats);
    /// No more faults from now on.
    fn calm(&mut self);
    /// A leader is up, with nothing pending and nothing left to do.
    fn idle(&self) -> bool;
    /// A fresh recovery from what the storage kept, for the oracle.
    fn recover(&mut self) -> Core;
    fn describe(&self) -> String;
    /// How far apart the nodes' clocks are, in ms (0 for one node).
    fn clock_spread(&self) -> Millis {
        0
    }
}

// ---------------------------------------------------------------------------
// One node, file WAL on a simulated disk
// ---------------------------------------------------------------------------

type SimNode = Node<Wal<SimDisk>>;

struct WalBackend {
    disk: SimDisk,
    node: Option<SimNode>,
    restart_at: Millis,
    cfg: Config,
    wal_cfg: WalConfig,
}

impl WalBackend {
    fn new(rng: &mut ChaCha8Rng, cfg: &Config, faults: &Faults) -> Self {
        let disk = SimDisk::new(rng.gen());
        let wal_cfg = WalConfig {
            checkpoint_every_records: rng.gen_range(20..400),
            checkpoint_every_bytes: 1 << 20,
            // Some runs take an image whenever the WAL passes 1 or 2 images.
            checkpoint_tail_factor: rng.gen_range(0..3),
            checkpoint_tail_min_bytes: rng.gen_range(1 << 10..64 << 10),
        };
        let node = Some(
            Node::open(Wal::new(disk.clone(), wal_cfg.clone()), cfg.clone()).expect("first open"),
        );
        disk.set_faults(faults.fsync_fail, faults.torn);
        Self {
            disk,
            node,
            restart_at: 0,
            cfg: cfg.clone(),
            wal_cfg,
        }
    }

    fn crash(&mut self, rng: &mut ChaCha8Rng, now: Millis) {
        self.node = None;
        self.disk.crash();
        self.restart_at = now + rng.gen_range(0..1500);
    }
}

impl Backend for WalBackend {
    fn call<T>(
        &mut self,
        rng: &mut ChaCha8Rng,
        now: Millis,
        faults: &Faults,
        stats: &mut Stats,
        f: impl FnOnce(&mut Core, Millis) -> Gated<T>,
    ) -> Option<Result<T, NodeError>> {
        let defer = chance(rng, faults.defer_flush);
        let node = self.node.as_mut()?;
        let gated = f(&mut node.core, now);
        deliver(&mut node.core, &mut node.store, gated, defer, stats)
    }

    fn step(&mut self, rng: &mut ChaCha8Rng, now: Millis, faults: &Faults, stats: &mut Stats) {
        if let Some(node) = &self.node {
            if node.is_down().is_some() {
                // A failed fsync: crash-only, recover from what the disk kept.
                if debug() {
                    eprintln!("node down at {now}: {:?}", node.is_down());
                }
                stats.fsync_crashes += 1;
                return self.crash(rng, now);
            }
        }
        if self.node.is_some() && chance(rng, faults.crash) {
            stats.crashes += 1;
            return self.crash(rng, now);
        }
        match &mut self.node {
            Some(node) => {
                // The flusher catches up with the replies waiting on it, then
                // timers and effect timeouts are due.
                let _ = node.flush();
                let _ = node.tick(now);
            }
            None if now >= self.restart_at => {
                match Node::open(
                    Wal::new(self.disk.clone(), self.wal_cfg.clone()),
                    self.cfg.clone(),
                ) {
                    Ok(node) => {
                        stats.truncated_bytes += node.truncated_bytes;
                        self.node = Some(node);
                    }
                    Err(NodeError::Down(why)) if why.contains("corrupt") => {
                        panic!("recovery found corruption: {why}")
                    }
                    // An fsync failed during recovery itself: power-cycle again.
                    Err(e) => {
                        if debug() {
                            eprintln!("recovery failed at {now}: {e}");
                        }
                        self.crash(rng, now)
                    }
                }
            }
            None => {}
        }
    }

    fn calm(&mut self) {
        self.disk.set_faults(0.0, 0.0);
    }

    fn idle(&self) -> bool {
        self.node
            .as_ref()
            .is_some_and(|n| n.engine().is_quiescent() && !n.core.has_pending())
    }

    fn recover(&mut self) -> Core {
        self.node = None;
        self.disk.crash();
        let mut wal = Wal::new(self.disk.clone(), self.wal_cfg.clone());
        Core::recover(wal.recover().expect("final recovery"), self.cfg.clone())
    }

    fn describe(&self) -> String {
        format!(
            "{:?}",
            self.node.as_ref().map(|n| (
                n.engine().d.effects.len(),
                n.engine().d.timers.len(),
                n.engine()
                    .d
                    .entities
                    .values()
                    .map(|e| e.inbox.len())
                    .sum::<usize>()
            ))
        )
    }
}

// ---------------------------------------------------------------------------
// A cluster: nodes on a simulated shared database (the Postgres stand-in)
// ---------------------------------------------------------------------------

const NODES: usize = 3;

enum Seat {
    Down {
        restart_at: Millis,
    },
    Follower {
        core: Core,
        store: SimStore,
    },
    Leader {
        core: Core,
        store: SimStore,
        lease_until: Millis,
        renew_at: Millis,
        /// The lease's term when this node took it.
        term: u64,
    },
}

struct ClusterNode {
    name: String,
    role: Seat,
    /// A stop-the-world pause (GC, a frozen VM): the node does nothing and
    /// answers nothing, then resumes as if no time had passed for it.
    paused_until: Millis,
    /// How wrong this node's clock is about its own lease (positive: it
    /// believes it leads after its lease expired). Safety must not care.
    skew: i64,
}

struct ClusterBackend {
    db: SimDb,
    nodes: Vec<ClusterNode>,
    cfg: Config,
    checkpoint_every: u64,
    lease_ms: u64,
    /// Where callers send requests (they follow the leader hint).
    route: usize,
}

impl ClusterBackend {
    fn new(rng: &mut ChaCha8Rng, cfg: &Config) -> Self {
        let db_seed: u64 = rng.gen();
        let db = SimDb::new(db_seed);
        // Half the runs checkpoint one row per entity, as Postgres does.
        db.set_by_entity(db_seed % 2 == 0);
        let mut cfg = cfg.clone();
        if db_seed % 4 == 0 {
            // A quarter of the runs keep idle entities out of memory.
            cfg.evict_idle_ms = Some(rng.gen_range(50..2000));
        }
        let lease_ms = rng.gen_range(300..1200);
        let nodes = (0..NODES)
            .map(|i| ClusterNode {
                name: format!("n{i}"),
                role: Seat::Down { restart_at: 0 },
                paused_until: 0,
                skew: rng.gen_range(-(lease_ms as i64) / 2..=lease_ms as i64),
            })
            .collect();
        Self {
            db,
            nodes,
            cfg,
            checkpoint_every: rng.gen_range(10..300),
            lease_ms,
            route: 0,
        }
    }

    fn down(&mut self, i: usize, rng: &mut ChaCha8Rng, now: Millis) {
        self.nodes[i].role = Seat::Down {
            restart_at: now + rng.gen_range(0..800),
        };
    }

    /// Write the epoch at the end of the log and serve, or go down when
    /// another node wrote first.
    fn lead(&mut self, i: usize, term: u64, rng: &mut ChaCha8Rng, now: Millis, local_now: Millis, stats: &mut Stats) {
        let name = self.nodes[i].name.clone();
        let n = &mut self.nodes[i];
        let Seat::Follower {
                    mut core,
                    mut store,
                } = std::mem::replace(&mut n.role, Seat::Down { restart_at: now })
                else {
                    unreachable!()
                };
                core.lead();
                match flush_and_checkpoint(&mut core, &mut store) {
                    Ok(()) => {
                        stats.failovers += 1;
                        if debug() {
                            eprintln!(
                                "{now}: {name} leads at lsn {} epoch {}",
                                core.durable(),
                                core.engine.d.epoch
                            );
                        }
                        let lease_until = local_now + self.lease_ms * 2 / 3;
                        n.role = Seat::Leader {
                            core,
                            store,
                            lease_until,
                            renew_at: local_now + self.lease_ms / 4,
                            term,
                        };
                    }
                    // Fenced (another node wrote first) or ambiguous: crash-only.
                    Err(_) => {
                        n.role = Seat::Down {
                            restart_at: now + rng.gen_range(0..300),
                        }
                    }
                }
    }

    fn step_node(&mut self, i: usize, rng: &mut ChaCha8Rng, now: Millis, stats: &mut Stats) {
        let n = &mut self.nodes[i];
        let name = n.name.clone();
        let local_now = (now as i64 - n.skew).max(0) as Millis;
        match &mut n.role {
            Seat::Down { restart_at } => {
                if now < *restart_at {
                    return;
                }
                let mut store = self.db.handle(&name, self.checkpoint_every);
                let on_demand = self.cfg.evict_idle_ms.is_some();
                let recovered = if on_demand {
                    store
                        .recover_live()
                        .map(|(rec, evicted)| Core::recover_live(rec, evicted, self.cfg.clone()))
                } else {
                    store.recover().map(|rec| Core::recover(rec, self.cfg.clone()))
                };
                match recovered {
                    Ok(core) => n.role = Seat::Follower { core, store },
                    Err(StoreError::Corrupt(m)) => panic!("{name}: corrupt store: {m}"),
                    Err(_) => {
                        n.role = Seat::Down {
                            restart_at: now + 100,
                        }
                    }
                }
            }
            Seat::Follower { core, store } if self.cfg.evict_idle_ms.is_some() => {
                // On demand, as the server: no tailing; recover at the end of
                // the log when taking the lead.
                if !chance(rng, 0.3) {
                    return;
                }
                let Ok(leader) = store.acquire(&name, &name, self.lease_ms) else {
                    return;
                };
                if leader.node != name {
                    return;
                }
                loop {
                    match store.read_after(core.applied(), 1000) {
                        Ok(Tail::Records(r)) if r.is_empty() => break,
                        Ok(_) => match store.recover_live() {
                            Ok((rec, evicted)) => {
                                *core = Core::recover_live(rec, evicted, self.cfg.clone())
                            }
                            Err(_) => return,
                        },
                        Err(_) => return,
                    }
                }
                self.lead(i, leader.term, rng, now, local_now, stats);
            }
            Seat::Follower { core, store } => {
                // Tail the log.
                match store.read_after(core.applied(), 1 + rng.gen_range(0..40)) {
                    Ok(Tail::Records(r)) => core.follow(&r),
                    Ok(Tail::Reset(rec)) => *core = Core::recover(rec, self.cfg.clone()),
                    Err(StoreError::Corrupt(m)) => panic!("{name}: corrupt store: {m}"),
                    Err(_) => return,
                }
                if !chance(rng, 0.3) {
                    return;
                }
                let Ok(leader) = store.acquire(&name, &name, self.lease_ms) else {
                    return;
                };
                if leader.node != name {
                    return;
                }
                // Catch up to the end of the log, then write the epoch there.
                loop {
                    match store.read_after(core.applied(), 1000) {
                        Ok(Tail::Records(r)) if r.is_empty() => break,
                        Ok(Tail::Records(r)) => core.follow(&r),
                        Ok(Tail::Reset(rec)) => *core = Core::recover(rec, self.cfg.clone()),
                        Err(_) => return,
                    }
                }
                self.lead(i, leader.term, rng, now, local_now, stats);
            }
            Seat::Leader {
                core,
                store,
                lease_until,
                renew_at,
                term,
            } => {
                if core.is_down().is_some() {
                    if core.is_down().is_some_and(|w| w.contains("deposed")) {
                        stats.deposed += 1;
                    }
                    return self.down(i, rng, now);
                }
                if local_now >= *renew_at {
                    match store.acquire(&name, &name, self.lease_ms) {
                        // Held again after it changed hands: another node may
                        // have written meanwhile, and this core missed it.
                        Ok(l) if l.node == name && l.term != *term => return self.down(i, rng, now),
                        Ok(l) if l.node == name => {
                            *lease_until = local_now + self.lease_ms * 2 / 3;
                            *renew_at = local_now + self.lease_ms / 4;
                        }
                        Ok(_) => return self.down(i, rng, now), // someone else leads: step down
                        Err(_) => *renew_at = local_now + 20,
                    }
                }
                if local_now >= *lease_until {
                    // Our lease may be gone: stop serving, rejoin as a follower.
                    return self.down(i, rng, now);
                }
                let _ = flush_and_checkpoint(core, store);
                let due = core.engine.due_evicted(now);
                if !due.is_empty() {
                    match store.load_entities(&due) {
                        Ok(rows) => {
                            core.engine.install(rows);
                        }
                        Err(e) => core.fail(&e),
                    }
                }
                let gated = core.tick(now);
                if gated.lsn > core.durable() {
                    let _ = flush_and_checkpoint(core, store);
                }
                stats.evictions += core.evict(now) as u64;
            }
        }
    }
}

impl Backend for ClusterBackend {
    fn call<T>(
        &mut self,
        rng: &mut ChaCha8Rng,
        now: Millis,
        faults: &Faults,
        stats: &mut Stats,
        f: impl FnOnce(&mut Core, Millis) -> Gated<T>,
    ) -> Option<Result<T, NodeError>> {
        // Callers mostly go where they last found the leader, sometimes to a
        // stale or random node (an old DNS answer, a load balancer).
        let target = if chance(rng, faults.misroute) {
            rng.gen_range(0..NODES)
        } else {
            self.route
        };
        let defer = chance(rng, faults.defer_flush);
        let n = &mut self.nodes[target];
        if now < n.paused_until {
            return None;
        }
        let (core, store) = match &mut n.role {
            Seat::Down { .. } => {
                self.route = rng.gen_range(0..NODES);
                return None;
            }
            Seat::Follower { core, store } | Seat::Leader { core, store, .. } => (core, store),
        };
        let gated = f(core, now);
        let reply = deliver(core, store, gated, defer, stats);
        if let Some(Err(NodeError::NotLoaded(keys))) = &reply {
            // As the server does: load what the command needs; the caller
            // retries (nothing was applied).
            stats.entity_loads += 1;
            match store.load_entities(keys) {
                Ok(rows) => {
                    core.engine.install(rows);
                }
                Err(e) => core.fail(&e),
            }
            return None;
        }
        if let Some(Err(NodeError::NotLeader { .. })) | None = &reply {
            // The leader hint (or a retry elsewhere).
            self.route = match self
                .db
                .leader()
                .and_then(|l| self.nodes.iter().position(|n| n.name == l))
            {
                Some(i) => i,
                None => rng.gen_range(0..NODES),
            };
        }
        if let Some(Err(NodeError::Down(_))) = &reply {
            self.route = rng.gen_range(0..NODES);
        }
        reply
    }

    fn step(&mut self, rng: &mut ChaCha8Rng, now: Millis, faults: &Faults, stats: &mut Stats) {
        self.db.set_now(now);
        if chance(rng, faults.db_outage) {
            stats.outages += 1;
            self.db.outage(now + rng.gen_range(100..1500));
        }
        let i = rng.gen_range(0..NODES);
        if chance(rng, faults.partition) {
            stats.partitions += 1;
            self.db.cut(
                &self.nodes[i].name.clone(),
                now + rng.gen_range(100..2 * self.lease_ms),
            );
        }
        if chance(rng, faults.node_pause) {
            stats.node_pauses += 1;
            // Often past the lease: another node takes over meanwhile.
            self.nodes[i].paused_until = now + rng.gen_range(self.lease_ms / 2..3 * self.lease_ms);
        }
        if chance(rng, faults.crash) && !matches!(self.nodes[i].role, Seat::Down { .. }) {
            stats.crashes += 1;
            return self.down(i, rng, now);
        }
        if now < self.nodes[i].paused_until {
            return;
        }
        self.step_node(i, rng, now, stats);
    }

    fn calm(&mut self) {
        self.db.heal();
        self.db.set_faults(SimDbFaults::default());
        for n in &mut self.nodes {
            n.paused_until = 0;
        }
    }

    /// The node holding the lease leads, with nothing left to do. Not any
    /// node that believes it leads: a deposed one that has not noticed yet
    /// may be idle while the real leader still has work.
    fn idle(&self) -> bool {
        let Some(holder) = self.db.leader() else {
            return false;
        };
        self.nodes.iter().any(|n| match &n.role {
            Seat::Leader { core, .. } if n.name == holder => {
                core.is_down().is_none() && !core.has_pending() && core.engine.is_quiescent()
            }
            _ => false,
        })
    }

    fn recover(&mut self) -> Core {
        self.db.heal();
        let mut store = self.db.handle("oracle", u64::MAX);
        Core::recover(store.recover().expect("final recovery"), self.cfg.clone())
    }

    fn clock_spread(&self) -> Millis {
        let ahead = self.nodes.iter().map(|n| -n.skew);
        (ahead.clone().max().unwrap_or(0) - ahead.min().unwrap_or(0)).max(0) as Millis
    }

    fn describe(&self) -> String {
        let roles: Vec<String> = self
            .nodes
            .iter()
            .map(|n| match &n.role {
                Seat::Down { .. } => format!("{}:down", n.name),
                Seat::Follower { core, .. } => format!("{}:follower@{}", n.name, core.applied()),
                Seat::Leader { core, .. } => format!(
                    "{}:leader@{} quiescent={}",
                    n.name,
                    core.applied(),
                    core.engine.is_quiescent()
                ),
            })
            .collect();
        format!(
            "{roles:?} db leader {:?} last lsn {} stats {:?}",
            self.db.leader(),
            self.db.last_lsn(),
            self.db.stats()
        )
    }
}

struct Sim<B: Backend> {
    rng: ChaCha8Rng,
    now: Millis,
    /// One backend per shard: each its own log, store, leader and faults.
    /// An entity lives in shard `shard_of(key, shards.len())`.
    shards: Vec<B>,
    /// How many reducer and hosted entities the clients address.
    entities: usize,
    hosted_entities: usize,
    cfg: Config,
    faults: Faults,
    clients: Vec<Client>,
    workers: Vec<Worker>,
    hosted: Vec<HostedWorker>,
    /// One reader of the hosted entities' events: its cursor per entity.
    reader: BTreeMap<EntityKey, u64>,
    history: checker::History,
    runners: Vec<Runner>,
    oracle: Oracle,
    stats: Stats,
    op_counter: u64,
    new_ops: bool,
}

enum Net<T> {
    Ok(T),
    Rejected(EngineError),
    /// The request or its reply was lost, or the node is down: unknown outcome.
    Lost,
}

fn faulty() -> Faults {
    Faults {
        crash: 0.002,
        fsync_fail: 0.002,
        torn: 0.5,
        lost_request: 0.04,
        lost_reply: 0.04,
        pause: 0.04,
        worker_crash: 0.003,
        effect_error: 0.2,
        effect_slow: 0.1,
        duplicate_completion: 0.1,
        give_up: 0.05,
        defer_flush: 0.3,
        misroute: 0.0,
        db_outage: 0.0,
        partition: 0.0,
        node_pause: 0.0,
    }
}

fn sim_config(rng: &mut ChaCha8Rng) -> Config {
    Config {
        lease_ttl_ms: 500,
        max_batch: rng.gen_range(1..=8),
        snapshot_every: rng.gen_range(1..=8),
        snapshot_max_log_bytes: 1 << 20,
        journal_cap: 32,
        dedup_cap: 100_000,
        ..Config::default()
    }
}

/// Shard `k`'s engine config: its sends to other shards go to its outbox.
fn shard_config(cfg: &Config, shards: usize, k: usize) -> Config {
    Config {
        shards,
        shard: k,
        ..cfg.clone()
    }
}

impl Sim<WalBackend> {
    fn single(seed: u64) -> Self {
        Self::single_sharded(seed, 1)
    }

    /// `shards` nodes, each on its own simulated disk.
    fn single_sharded(seed: u64, shards: usize) -> Self {
        let mut rng = ChaCha8Rng::seed_from_u64(seed);
        let faults = faulty();
        let cfg = sim_config(&mut rng);
        let backends = (0..shards)
            .map(|k| WalBackend::new(&mut rng, &shard_config(&cfg, shards, k), &faults))
            .collect();
        Sim::with(rng, backends, cfg, faults)
    }
}

impl Sim<ClusterBackend> {
    fn cluster(seed: u64) -> Self {
        Self::cluster_with(seed, env("SIM_MUTANT_SKIP_FENCE").is_some(), 1)
    }

    /// `skip_fence`: the mutant whose database lets a deposed leader append.
    /// `shards`: clusters of three nodes, each on its own simulated database.
    fn cluster_with(seed: u64, skip_fence: bool, shards: usize) -> Self {
        let mut rng = ChaCha8Rng::seed_from_u64(seed);
        let faults = Faults {
            // Node crashes are process crashes; the database keeps what it
            // committed. No disk faults: Postgres owns the disk.
            crash: 0.01,
            fsync_fail: 0.0,
            torn: 0.0,
            misroute: 0.1,
            db_outage: 0.002,
            partition: 0.01,
            node_pause: 0.01,
            ..faulty()
        };
        let cfg = sim_config(&mut rng);
        let backends: Vec<ClusterBackend> = (0..shards)
            .map(|k| ClusterBackend::new(&mut rng, &shard_config(&cfg, shards, k)))
            .collect();
        for backend in &backends {
            backend.db.set_faults(SimDbFaults {
                append_fail: 0.01,
                append_ambiguous: 0.01,
                skip_fence,
            });
        }
        Sim::with(rng, backends, cfg, faults)
    }
}

impl<B: Backend> Sim<B> {
    fn with(rng: ChaCha8Rng, shards: Vec<B>, cfg: Config, faults: Faults) -> Self {
        // More entities when sharded, so most shards hold some of each.
        let (entities, hosted_entities) = if shards.len() > 1 {
            (ENTITIES * 3, HOSTED_ENTITIES * 2)
        } else {
            (ENTITIES, HOSTED_ENTITIES)
        };
        Sim {
            rng,
            now: 1_000,
            shards,
            entities,
            hosted_entities,
            cfg,
            faults,
            clients: (0..4)
                .map(|_| Client {
                    op: None,
                    next_at: 0,
                })
                .collect(),
            workers: (0..3)
                .map(|i| Worker {
                    name: format!("w{i}"),
                    cache: BTreeMap::new(),
                    pending: None,
                    down_until: 0,
                    eager_tasks: Vec::new(),
                    eager_activation: None,
                })
                .collect(),
            hosted: (0..2)
                .map(|i| HostedWorker {
                    name: format!("h{i}"),
                    owned: None,
                    down_until: 0,
                })
                .collect(),
            reader: BTreeMap::new(),
            history: checker::History::default(),
            runners: (0..2)
                .map(|i| Runner {
                    name: format!("r{i}"),
                    task: None,
                })
                .collect(),
            oracle: Oracle::default(),
            stats: Stats::default(),
            op_counter: 0,
            new_ops: true,
        }
    }

    fn chance(&mut self, p: f64) -> bool {
        p > 0.0 && self.rng.gen_bool(p)
    }

    /// A call over the simulated network: the request may be lost before the
    /// node sees it, and the reply may be lost after the node acted on it.
    ///
    /// Group commit: the node decides and applies at once, and its reply is
    /// gated at an LSN. If that LSN is not durable yet, the node either
    /// flushes now (with everything else pending) or keeps the reply waiting
    /// for a later flush; the waiting reply is never delivered (the caller
    /// sees a lost reply and retries), and a crash drops what is pending.
    fn call<T>(&mut self, shard: usize, f: impl FnOnce(&mut Core, Millis) -> Gated<T>) -> Net<T> {
        if self.chance(self.faults.lost_request) {
            self.stats.lost += 1;
            return Net::Lost;
        }
        let Some(result) =
            self.shards[shard].call(&mut self.rng, self.now, &self.faults, &mut self.stats, f)
        else {
            return Net::Lost;
        };
        if self.chance(self.faults.lost_reply) {
            self.stats.lost += 1;
            return Net::Lost;
        }
        match result {
            Ok(v) => Net::Ok(v),
            Err(NodeError::Rejected(e)) => Net::Rejected(e),
            Err(NodeError::Down(_) | NodeError::NotLeader { .. } | NodeError::NotLoaded(_)) => {
                Net::Lost
            }
        }
    }

    /// The shard that owns `key`.
    fn at(&self, key: &EntityKey) -> usize {
        shard_of(key, self.shards.len())
    }

    /// Any shard, for a call with no entity (a poll): a server polls the
    /// shards it leads in turn.
    fn any(&mut self) -> usize {
        match self.shards.len() {
            1 => 0,
            n => self.rng.gen_range(0..n),
        }
    }

    // --- clients ------------------------------------------------------

    fn new_op(&mut self) -> Op {
        self.op_counter += 1;
        let id = format!("op{}", self.op_counter);
        if self.rng.gen_bool(0.3) {
            // A message to a Session: its owner applies it and appends an event.
            let entity = hosted_key(self.rng.gen_range(0..self.hosted_entities));
            return Op::Send {
                entity,
                action: Action {
                    ty: "say".into(),
                    payload: json!({ "id": id }),
                },
                id,
                acked: false,
            };
        }
        let ei = self.rng.gen_range(0..self.entities);
        let entity = key(ei);
        let roll = self.rng.gen_range(0..100);
        let (ty, payload, update) = match roll {
            0..=44 => {
                let n = self.rng.gen_range(1..100);
                let notify = self.rng.gen_bool(0.4);
                let timer = self
                    .rng
                    .gen_bool(0.25)
                    .then(|| self.rng.gen_range(0..800u64));
                self.oracle.deltas.insert(id.clone(), (entity.clone(), n));
                if notify {
                    self.oracle.notify_ids.insert(id.clone());
                }
                if timer.is_some() {
                    self.oracle.timer_ids.insert(id.clone());
                }
                (
                    "add",
                    json!({ "id": id, "n": n, "notify": notify, "timer_ms": timer }),
                    false,
                )
            }
            45..=64 => {
                // Often in another shard: through its outbox and a courier.
                let to = (ei + self.rng.gen_range(1..self.entities)) % self.entities;
                let n = self.rng.gen_range(1..50);
                self.oracle.deltas.insert(id.clone(), (entity.clone(), -n));
                self.oracle.deltas.insert(format!("{id}>rx"), (key(to), n));
                self.oracle.transfers.insert(id.clone(), key(to));
                (
                    "transfer",
                    json!({ "id": id, "to": format!("a{to}"), "n": n }),
                    false,
                )
            }
            65..=71 => {
                self.oracle.booms.insert(id.clone());
                ("boom", json!({ "id": id }), false)
            }
            72..=92 => {
                self.oracle.deltas.insert(id.clone(), (entity.clone(), 0));
                ("get", json!({ "id": id }), true)
            }
            _ => ("fail", json!({ "id": id }), true),
        };
        let action = Action {
            ty: ty.into(),
            payload,
        };
        if update {
            Op::Update {
                entity,
                action,
                id,
                registered: false,
            }
        } else {
            Op::Send {
                entity,
                action,
                id,
                acked: false,
            }
        }
    }

    fn step_client(&mut self, c: usize) {
        if self.now < self.clients[c].next_at {
            return;
        }
        self.clients[c].next_at = self.now + self.rng.gen_range(0..60);
        let op = match self.clients[c].op.take() {
            Some(op) => op,
            None if self.new_ops => self.new_op(),
            None => return,
        };
        let mut done = false;
        let op = match op {
            Op::Send {
                entity,
                action,
                id,
                acked,
            } => {
                let (e, a, k) = (entity.clone(), action.clone(), id.clone());
                match self.call(self.at(&entity), move |n, now| n.send(now, &e, a, Some(k))) {
                    Net::Ok(_) if entity.ty == HOSTED => {
                        self.oracle.hosted_acked.insert(id.clone(), entity.clone());
                        done = true;
                    }
                    Net::Ok(_) => {
                        self.oracle.acked.insert(id.clone(), entity.clone());
                        done = true;
                    }
                    Net::Rejected(e) => panic!("send rejected: {e}"),
                    Net::Lost => {}
                }
                Op::Send {
                    entity,
                    action,
                    id,
                    acked,
                }
            }
            Op::Update {
                entity,
                action,
                id,
                registered,
            } => {
                let (e, a, u) = (entity.clone(), action.clone(), id.clone());
                // Registering again is idempotent: it returns the status.
                match self.call(self.at(&entity), move |n, now| n.update(now, &e, a, u)) {
                    Net::Ok(reply) => {
                        self.oracle.acked.insert(id.clone(), entity.clone());
                        if let UpdateReply::Done { outcome, .. } = reply {
                            self.oracle
                                .observed
                                .entry(id.clone())
                                .or_default()
                                .push(outcome);
                            done = true;
                        }
                    }
                    Net::Rejected(e) => panic!("update rejected: {e}"),
                    Net::Lost => {}
                }
                Op::Update {
                    entity,
                    action,
                    id,
                    registered: registered || done,
                }
            }
        };
        // Giving up leaves an op that may or may not have been applied: it
        // must then be applied at most once.
        if !done && !self.chance(self.faults.give_up) {
            self.clients[c].op = Some(op);
        }
    }

    // --- reducer workers ----------------------------------------------

    fn step_worker(&mut self, w: usize) {
        if self.now < self.workers[w].down_until {
            return;
        }
        if self.chance(self.faults.worker_crash) {
            self.stats.worker_crashes += 1;
            let worker = &mut self.workers[w];
            worker.cache.clear();
            worker.pending = None;
            // Claimed effects die with it (eager); their deadline brings them back.
            self.stats.eager_lost += worker.eager_tasks.len() as u64;
            worker.eager_tasks.clear();
            worker.eager_activation = None;
            worker.down_until = self.now + self.rng.gen_range(0..1000);
            return;
        }
        if let Some(p) = &self.workers[w].pending {
            if self.now >= p.at {
                self.try_commit(w);
            }
            return;
        }
        if self.complete_eager_effect(w) {
            return;
        }
        if self.chance(0.02) {
            self.graceful_snapshot(w);
            return;
        }
        let act = match self.workers[w].eager_activation.take() {
            Some(a) => {
                self.stats.eager_activations += 1;
                a
            }
            None => {
                let name = self.workers[w].name.clone();
                let types = vec![TYPE.to_string()];
                let shard = self.any();
                match self.call(shard, move |n, now| n.poll_activation(now, &name, &types)) {
                    Net::Ok(Some(a)) => a,
                    _ => return,
                }
            }
        };
        let cached = self.workers[w].cache.get(&act.entity).cloned();
        let state = match cached {
            Some((v, st)) if v == act.version => st,
            _ => {
                let e = act.entity.clone();
                let r = match self.call(self.at(&act.entity), move |n, _| n.rehydrate(&e)) {
                    Net::Ok(r) => r,
                    _ => return, // the lease will expire
                };
                if r.version != act.version {
                    return; // cannot happen under a live lease; be safe
                }
                self.stats.rehydrations += 1;
                self.stats.replayed += r.log.len() as u64;
                rehydrate(&r)
            }
        };
        for item in act.items.iter().filter(|i| i.action.ty == "tick") {
            self.history.timer_applied(&s(&item.action.payload, "id"), self.now);
        }
        let (next, outcome) = reduce_batch(&state, &act.items);
        for t in &outcome.timers {
            self.history.timer_armed(&s(&t.action.payload, "id"), self.now + t.after_ms);
        }
        let send_state = act.snapshot_required || self.chance(0.05);
        let req = CommitRequest {
            entity: act.entity.clone(),
            token: act.token,
            base_version: act.version,
            through_seq: act.through_seq,
            outcome_hash: hash(&outcome),
            outcome,
            state: send_state.then(|| StateBlob {
                schema: 1,
                state: serde_json::to_value(&next).unwrap(),
            }),
            state_patch: None,
            hosted: false,
            // Half the commits claim their effects for this worker.
            eager: self.chance(0.5).then(|| EagerClaim {
                worker: self.workers[w].name.clone(),
                types: vec![TYPE.to_string()],
            }),
        };
        let at = if self.chance(self.faults.pause) {
            self.stats.pauses += 1;
            self.now + self.cfg.lease_ttl_ms + self.rng.gen_range(0..1000)
        } else {
            self.now + self.rng.gen_range(0..40)
        };
        self.workers[w].pending = Some(PendingCommit {
            req,
            state: next,
            at,
            tries: 0,
        });
    }

    fn try_commit(&mut self, w: usize) {
        let p = self.workers[w].pending.take().unwrap();
        let req = p.req.clone();
        match self.call(self.at(&p.req.entity), move |n, now| n.commit(now, req)) {
            Net::Ok(reply) => {
                let k = (p.req.entity.clone(), reply.version);
                if let Some(prev) = self.oracle.commits.insert(k.clone(), p.req.token) {
                    assert_eq!(prev, p.req.token, "two writers committed {k:?}");
                }
                if reply.duplicate {
                    self.stats.duplicate_commits += 1;
                } else {
                    self.stats.commits += 1;
                    for r in &p.req.outcome.update_results {
                        let prev = self
                            .oracle
                            .committed_results
                            .insert(r.update_id.clone(), r.outcome.clone());
                        assert!(
                            prev.is_none(),
                            "update {} answered by two transitions",
                            r.update_id
                        );
                    }
                }
                self.workers[w]
                    .cache
                    .insert(p.req.entity.clone(), (reply.version, p.state));
                if !reply.effects.is_empty() {
                    self.stats.eager_claimed += reply.effects.len() as u64;
                    if self.chance(0.1) {
                        // It crashed between the commit and starting them.
                        self.stats.eager_lost += reply.effects.len() as u64;
                    } else {
                        for task in reply.effects {
                            let (result, at) = self.run_effect(&task);
                            self.workers[w].eager_tasks.push((task, result, at));
                        }
                    }
                }
            }
            Net::Rejected(_) => {
                self.stats.stale_commits += 1;
                self.workers[w].cache.remove(&p.req.entity);
            }
            Net::Lost if p.tries < 4 => {
                let at = self.now + self.rng.gen_range(10..300);
                self.workers[w].pending = Some(PendingCommit {
                    at,
                    tries: p.tries + 1,
                    ..p
                });
            }
            Net::Lost => {
                self.workers[w].cache.remove(&p.req.entity);
            }
        }
    }

    fn graceful_snapshot(&mut self, w: usize) {
        let Some((entity, (version, st))) = self.workers[w]
            .cache
            .iter()
            .next()
            .map(|(k, v)| (k.clone(), v.clone()))
        else {
            return;
        };
        let blob = StateBlob {
            schema: 1,
            state: serde_json::to_value(&st).unwrap(),
        };
        let _ = self.call(self.at(&entity), move |n, now| n.snapshot(now, &entity, version, blob));
    }

    // --- the courier of the outboxes (shards) ---------------------------

    /// Take a few sends from one shard's outbox, deliver each to its entity's
    /// shard (its id dedups a retry there), then tell the outbox which landed.
    /// Any of these calls may be lost: a send not acknowledged stays and is
    /// delivered again.
    fn step_courier(&mut self) {
        let from = self.any();
        let limit = self.rng.gen_range(1..5);
        let Net::Ok(sends) = self.call(from, move |n, _| n.poll_outbox(limit)) else {
            return;
        };
        let mut landed = Vec::new();
        for send in sends {
            self.stats.outbox_deliveries += 1;
            let (id, to) = (send.id.clone(), self.at(&send.to));
            match self.call(to, move |n, now| n.deliver(now, send)) {
                Net::Ok(_) => landed.push(id),
                Net::Rejected(e) => panic!("delivery of {id} rejected: {e}"),
                Net::Lost => {}
            }
        }
        if !landed.is_empty() {
            let _ = self.call(from, move |n, _| n.outbox_delivered(landed));
        }
    }

    // --- effect runners -------------------------------------------------

    fn step_runner(&mut self, r: usize) {
        if let Some((task, result, at)) = self.runners[r].task.clone() {
            if self.now < at {
                return;
            }
            self.runners[r].task = None;
            let times = if self.chance(self.faults.duplicate_completion) {
                2
            } else {
                1
            };
            for _ in 0..times {
                let (id, attempt, res) = (task.effect_id.clone(), task.attempt, result.clone());
                let _ = self.call(self.at(&task.entity), move |n, now| n.complete_effect(now, &id, attempt, res));
            }
            return;
        }
        let name = self.runners[r].name.clone();
        let types = vec![TYPE.to_string()];
        let shard = self.any();
        let Net::Ok(Some(task)) = self.call(shard, move |n, now| n.poll_effect(now, &name, &types)) else {
            return;
        };
        let (result, at) = self.run_effect(&task);
        self.runners[r].task = Some((task, result, at));
    }

    /// Run an effect: its result, and when the runner reports it.
    fn run_effect(&mut self, task: &EffectTask) -> (EffectResult, Millis) {
        self.stats.effects_run += 1;
        let tag = s(&task.input, "tag");
        *self.oracle.executed_tags.entry(tag.clone()).or_default() += 1;
        let result = if self.chance(self.faults.effect_error) {
            EffectResult::Err {
                error: "provider said no".into(),
                retryable: self.rng.gen_bool(0.7),
            }
        } else {
            EffectResult::Ok {
                output: json!({ "tag": tag }),
            }
        };
        let delay = if self.chance(self.faults.effect_slow) {
            self.rng.gen_range(300..900) // past the 300 ms timeout
        } else {
            self.rng.gen_range(0..100)
        };
        (result, self.now + delay)
    }

    /// Complete one due effect this worker claimed eagerly, asking for its
    /// entity's lease when the result makes it ready. Whether it did work.
    fn complete_eager_effect(&mut self, w: usize) -> bool {
        let now = self.now;
        let Some(i) = self.workers[w]
            .eager_tasks
            .iter()
            .position(|(_, _, at)| *at <= now)
        else {
            return false;
        };
        let (task, result, _) = self.workers[w].eager_tasks.remove(i);
        let times = if self.chance(self.faults.duplicate_completion) {
            2
        } else {
            1
        };
        // One lease at a time: a worker that holds one handed over already asks for none.
        let wants = self.workers[w].eager_activation.is_none() && self.chance(0.7);
        let activate = wants.then(|| EagerClaim {
            worker: self.workers[w].name.clone(),
            types: vec![TYPE.to_string()],
        });
        for _ in 0..times {
            let (id, attempt, res, activate) = (
                task.effect_id.clone(),
                task.attempt,
                result.clone(),
                activate.clone(),
            );
            if let Net::Ok(reply) = self.call(self.at(&task.entity), move |n, now| {
                n.complete_effect_eager(now, &id, attempt, res, activate.as_ref())
            }) {
                if let Some(activation) = reply.activation {
                    // A second activation cannot come: the first holds the lease.
                    assert!(self.workers[w].eager_activation.is_none());
                    self.workers[w].eager_activation = Some(activation);
                }
            }
        }
        true
    }

    // --- driver -----------------------------------------------------------

    fn step(&mut self) {
        self.stats.steps += 1;
        self.now += self.rng.gen_range(0..25);
        // Sharded: one more actor, the courier of the outboxes.
        let courier = usize::from(self.shards.len() > 1);
        let actors = 2
            + courier
            + self.clients.len()
            + self.workers.len()
            + self.hosted.len()
            + self.runners.len();
        let mut pick = self.rng.gen_range(0..actors);
        if pick == 0 {
            for shard in &mut self.shards {
                shard.step(&mut self.rng, self.now, &self.faults, &mut self.stats);
            }
            return;
        }
        pick -= 1;
        if pick < self.clients.len() {
            return self.step_client(pick);
        }
        pick -= self.clients.len();
        if pick < self.workers.len() {
            return self.step_worker(pick);
        }
        pick -= self.workers.len();
        if pick < self.hosted.len() {
            return self.step_hosted(pick);
        }
        pick -= self.hosted.len();
        if pick < self.runners.len() {
            return self.step_runner(pick);
        }
        pick -= self.runners.len();
        if pick < courier {
            return self.step_courier();
        }
        self.step_reader();
    }

    fn idle(&self) -> bool {
        self.shards.iter().all(|b| b.idle())
            && self.clients.iter().all(|c| c.op.is_none())
            && self.workers.iter().all(|w| w.pending.is_none())
            && self
                .hosted
                .iter()
                .all(|h| h.owned.as_ref().is_none_or(|o| o.pending.is_none()))
            && self.runners.iter().all(|r| r.task.is_none())
    }

    fn run(&mut self, faulty_steps: u64) {
        for _ in 0..faulty_steps {
            self.step();
        }
        // Calm phase: no more faults (except benign effect errors), no new
        // ops; everything in flight must drain.
        self.faults = Faults::calm();
        for shard in &mut self.shards {
            shard.calm();
        }
        self.new_ops = false;
        for _ in 0..200_000 {
            if self.idle() && self.hosted_drained() {
                return;
            }
            self.step();
        }
        panic!(
            "the system did not drain: backend={} now={} clients={} workers={} runners={}",
            self.shards.iter().map(|b| b.describe()).collect::<Vec<_>>().join(" | "),
            self.now,
            self.clients.iter().filter(|c| c.op.is_some()).count(),
            self.workers.iter().filter(|w| w.pending.is_some()).count(),
            self.runners.iter().filter(|r| r.task.is_some()).count()
        );
    }

    // --- the oracle ---------------------------------------------------------

    fn check(&mut self) {
        // Recover once more from storage, so the checks read what it kept.
        if debug() {
            for (i, b) in self.shards.iter().enumerate() {
                eprintln!("shard {i}: {}", b.describe());
            }
        }
        let cores: Vec<Core> = self.shards.iter_mut().map(|b| b.recover()).collect();
        let engines: Vec<&Engine> = cores.iter().map(|c| &c.engine).collect();
        let node_of = |k: &EntityKey| engines[shard_of(k, engines.len())];
        let mut states = BTreeMap::new();
        for i in 0..self.entities {
            let k = key(i);
            let node = node_of(&k);
            let r = node.rehydrate(&k);
            let st = rehydrate(&r);
            // Guarantee 7: a worker that kept its state in memory agrees with
            // a cold rehydration from snapshot + log.
            for w in &self.workers {
                if let Some((v, cached)) = w.cache.get(&k) {
                    if *v == r.version {
                        assert_eq!(
                            cached, &st,
                            "{} cache of {k} differs from rehydration",
                            w.name
                        );
                    }
                }
            }
            if let Some(v) = node.entity_view(&k) {
                assert!(v.inbox.is_empty(), "{k} inbox drained");
            }
            states.insert(k, st);
        }
        self.check_hosted(&engines);
        for node in &engines {
            assert!(node.d.effects.is_empty(), "outbox drained");
            assert!(node.d.timers.is_empty(), "timers drained");
        }

        // Guarantee 2: no item applied twice, ever (acked or not).
        let mut applied: BTreeMap<String, EntityKey> = BTreeMap::new();
        for (k, st) in &states {
            for id in &st.applied {
                assert!(
                    applied.insert(id.clone(), k.clone()).is_none(),
                    "{id} applied twice"
                );
            }
            let mut seen = BTreeSet::new();
            for t in st.notified.iter().chain(&st.notify_failed) {
                assert!(seen.insert(t), "effect result for {t} applied twice in {k}");
            }
            let ticks: BTreeSet<_> = st.ticks.iter().collect();
            assert_eq!(ticks.len(), st.ticks.len(), "a timer fired twice in {k}");
            // No partial transition: the balance is the sum of what was applied.
            let expected: i64 = st.applied.iter().map(|id| self.oracle.deltas[id].1).sum();
            assert_eq!(st.balance, expected, "{k} balance");
        }
        // Guarantee 1: every acknowledged input was applied (exactly once).
        for (id, k) in &self.oracle.acked {
            if self.oracle.booms.contains(id) || id.starts_with("op") && self.is_fail(id) {
                assert!(!applied.contains_key(id), "rejected {id} changed state");
                continue;
            }
            assert_eq!(applied.get(id), Some(k), "acknowledged {id} lost");
        }
        for (id, to) in &self.oracle.transfers {
            if applied.contains_key(id) {
                assert_eq!(
                    applied.get(&format!("{id}>rx")),
                    Some(to),
                    "send of {id} delivered once"
                );
            } else {
                assert!(
                    !applied.contains_key(&format!("{id}>rx")),
                    "phantom send of {id}"
                );
            }
        }
        // Guarantee 4: effects of committed transitions ran at least once and
        // their result was applied once; no effect ran for an uncommitted one.
        for id in self
            .oracle
            .notify_ids
            .iter()
            .filter(|id| applied.contains_key(*id))
        {
            let k = &applied[id];
            let st = &states[k];
            let n = st
                .notified
                .iter()
                .chain(&st.notify_failed)
                .filter(|t| *t == id)
                .count();
            assert_eq!(n, 1, "result of notify({id}) applied once");
            // A success implies it ran. A final failure may come from
            // deliveries that were all lost and timed out: that is the
            // documented give-up path, not a lost effect.
            if st.notified.contains(id) {
                assert!(
                    self.oracle.executed_tags.get(id).copied().unwrap_or(0) >= 1,
                    "notify({id}) ran"
                );
            }
        }
        for tag in self.oracle.executed_tags.keys() {
            assert!(
                applied.contains_key(tag),
                "effect {tag} ran but its transition never committed"
            );
        }
        // Guarantee 5: timers of committed transitions fired exactly once.
        for id in self
            .oracle
            .timer_ids
            .iter()
            .filter(|id| applied.contains_key(*id))
        {
            assert!(states[&applied[id]].ticks.contains(id), "timer {id} fired");
        }
        // Guarantee 6: every observation of an update, across retries and
        // crashes, is the result its transition recorded durably; and when a
        // worker knows it committed that transition, it is the one it computed.
        let entity_of = |id: &str| {
            self.oracle
                .deltas
                .get(id)
                .map(|d| d.0.clone())
                .or_else(|| self.oracle.acked.get(id).cloned())
                .unwrap_or_else(|| panic!("update {id} has a known entity"))
        };
        for (id, seen) in &self.oracle.observed {
            let k = entity_of(id);
            let Some(UpdateReply::Done { outcome: truth, .. }) = node_of(&k).update_status(&k, id) else {
                panic!("update {id} was observed done but is not done after recovery");
            };
            if let Some(computed) = self.oracle.committed_results.get(id) {
                assert_eq!(
                    computed, &truth,
                    "update {id}: recorded result is the computed one"
                );
            }
            for o in seen {
                assert_eq!(o, &truth, "update {id} result");
            }
        }
        for id in self
            .oracle
            .acked
            .keys()
            .filter(|id| self.oracle.deltas.get(*id).is_some_and(|d| d.1 == 0))
        {
            if !id.contains('>') {
                let k = entity_of(id);
                assert!(
                    matches!(node_of(&k).update_status(&k, id), Some(UpdateReply::Done { .. })),
                    "acknowledged update {id} is answered"
                );
            }
        }
    }

    fn is_fail(&self, id: &str) -> bool {
        // "fail" updates are the ones with no delta and not booms.
        !self.oracle.deltas.contains_key(id) && !self.oracle.booms.contains(id)
    }
}

impl<B: Backend> Sim<B> {
    // --- hosted owners ------------------------------------------------------

    fn step_hosted(&mut self, h: usize) {
        if self.now < self.hosted[h].down_until {
            return;
        }
        if self.chance(self.faults.worker_crash * 2.0) {
            // Crashed: what it held in memory is gone; its lease expires.
            self.stats.hosted_crashes += 1;
            self.hosted[h].owned = None;
            self.hosted[h].down_until = self.now + self.rng.gen_range(0..1000);
            return;
        }
        let Some(mut owned) = self.hosted[h].owned.take() else {
            return self.take_hosted_lease(h);
        };
        if self.now < owned.paused_until {
            self.hosted[h].owned = Some(owned);
            return;
        }
        if owned.pending.is_some() {
            if self.commit_hosted(&mut owned) {
                self.hosted[h].owned = Some(owned);
            }
            return;
        }
        if self.chance(self.faults.pause) {
            // Frozen, often past its lease: another owner may take over and
            // this one's next commit must be refused.
            self.stats.pauses += 1;
            let ttl = self.cfg.lease_ttl_ms;
            owned.paused_until = self.now + self.rng.gen_range(ttl / 2..3 * ttl);
            self.hosted[h].owned = Some(owned);
            return;
        }
        if self.chance(0.03) {
            // Idle: it lets the lease go (a Session unloaded from memory).
            let (e, token) = (owned.entity.clone(), owned.token);
            let _ = self.call(self.at(&owned.entity), move |n, _| n.release(&e, token));
            self.stats.hosted_releases += 1;
            return;
        }
        // Renew the lease and take what arrived since the last commit.
        let poll = InboxPoll {
            entity: owned.entity.clone(),
            token: owned.token,
            after_seq: owned.through_seq,
        };
        match self.call(self.at(&owned.entity), move |n, now| n.poll_inbox(now, &poll)) {
            Net::Ok(batch) => {
                self.apply_hosted(&mut owned, &batch.items);
                self.hosted[h].owned = Some(owned);
            }
            Net::Rejected(_) => self.stats.hosted_stale += 1, // the lease is gone
            Net::Lost => self.hosted[h].owned = Some(owned),
        }
    }

    fn take_hosted_lease(&mut self, h: usize) {
        let name = self.hosted[h].name.clone();
        let types = vec![HOSTED.to_string()];
        let shard = self.any();
        let Net::Ok(Some(act)) = self.call(shard, move |n, now| n.poll_hosted_activation(now, &name, &types))
        else {
            return;
        };
        self.stats.hosted_grants += 1;
        // Restore from the stored snapshot: every commit carries the whole state.
        let e = act.entity.clone();
        let Net::Ok(r) = self.call(self.at(&act.entity), move |n, _| n.rehydrate(&e)) else {
            return; // the lease will expire
        };
        if r.version != act.version {
            return;
        }
        let state: Sess = r
            .snapshot
            .map(|s| serde_json::from_value(s.state).expect("a stored Sess"))
            .unwrap_or_default();
        let mut owned = Owned {
            entity: act.entity.clone(),
            token: act.token,
            version: act.version,
            through_seq: act.items.first().map_or(act.through_seq, |i| i.seq - 1),
            state,
            pending: None,
            paused_until: 0,
        };
        self.apply_hosted(&mut owned, &act.items);
        self.hosted[h].owned = Some(owned);
    }

    /// Apply the new items to a copy of the state and commit it, with one
    /// event per item.
    fn apply_hosted(&mut self, owned: &mut Owned, items: &[Item]) {
        let new: Vec<&Item> = items.iter().filter(|i| i.seq > owned.through_seq).collect();
        let Some(last) = new.last() else {
            return;
        };
        let mut next = owned.state.clone();
        let mut events = Vec::new();
        for item in &new {
            let id = s(&item.action.payload, "id");
            next.applied.push(id.clone());
            events.push(json!({ "id": id }));
        }
        let req = CommitRequest {
            entity: owned.entity.clone(),
            token: owned.token,
            base_version: owned.version,
            through_seq: last.seq,
            outcome: Outcome {
                events,
                ..Default::default()
            },
            outcome_hash: String::new(),
            state: Some(StateBlob {
                schema: 1,
                state: serde_json::to_value(&next).unwrap(),
            }),
            state_patch: None,
            hosted: true,
            eager: None,
        };
        owned.pending = Some(HostedCommit { req, state: next });
        self.commit_hosted(owned);
    }

    /// Send (or resend) the pending commit. Whether the owner keeps its lease.
    fn commit_hosted(&mut self, owned: &mut Owned) -> bool {
        let req = owned.pending.as_ref().expect("a pending commit").req.clone();
        let through = req.through_seq;
        match self.call(self.at(&owned.entity), move |n, now| n.commit(now, req)) {
            Net::Ok(reply) => {
                let commit = owned.pending.take().unwrap();
                assert_eq!(reply.version, owned.version + 1, "a hosted commit adds one version");
                let token = self
                    .oracle
                    .hosted_commits
                    .entry((owned.entity.clone(), reply.version))
                    .or_insert(owned.token);
                assert_eq!(
                    *token, owned.token,
                    "two owners committed {} v{}",
                    owned.entity, reply.version
                );
                self.stats.hosted_commits += 1;
                owned.version = reply.version;
                owned.through_seq = through;
                owned.state = commit.state;
                true
            }
            Net::Rejected(EngineError::StaleLease | EngineError::VersionConflict { .. }) => {
                // Another owner took over: this one's work is not durable, and is not its to redo.
                self.stats.hosted_stale += 1;
                false
            }
            Net::Rejected(EngineError::NotFound(_)) => {
                // A deposed leader granted the lease on an entity whose first
                // send never became durable: the new leader has no such entity.
                self.stats.hosted_stale += 1;
                false
            }
            Net::Rejected(e) => panic!("hosted commit rejected: {e}"),
            Net::Lost => true, // unknown: resent as is, and a landed one answers `duplicate`
        }
    }

    /// The reader follows one hosted entity's events from its cursor.
    fn step_reader(&mut self) {
        let k = hosted_key(self.rng.gen_range(0..self.hosted_entities));
        let after = self.reader.get(&k).copied().unwrap_or(0);
        let limit = self.rng.gen_range(1..20);
        let e = k.clone();
        let Net::Ok(page) = self.call(self.at(&k), move |n, _| n.read_events(&e, after, false, limit)) else {
            return;
        };
        let seen = page
            .events
            .iter()
            .map(|ev| (ev.cursor, s(&ev.data, "id")))
            .collect();
        self.history.read("reader", &k, seen);
        self.reader.insert(k, page.next);
    }

    /// No hosted input left to apply (calm phase only).
    fn hosted_drained(&mut self) -> bool {
        (0..self.hosted_entities).all(|i| {
            let k = hosted_key(i);
            match self.call(self.at(&k), move |n, _| n.entity_view(&k)) {
                Net::Ok(view) => view.is_none_or(|v| v.inbox.is_empty()),
                _ => false,
            }
        })
    }

    /// Hosted guarantees, on a fresh recovery: each acknowledged input applied
    /// exactly once, by the entity it was sent to; the event log is exactly
    /// the applied inputs, in order; the stored state is the last commit's.
    fn check_hosted(&self, engines: &[&Engine]) {
        let node_of = |k: &EntityKey| engines[shard_of(k, engines.len())];
        let mut applied: BTreeMap<String, EntityKey> = BTreeMap::new();
        for i in 0..self.hosted_entities {
            let k = hosted_key(i);
            let node = node_of(&k);
            let r = node.rehydrate(&k);
            let state: Sess = match &r.snapshot {
                Some(s) => {
                    assert_eq!(s.version, r.version, "{k}: every hosted commit stores its state");
                    serde_json::from_value(s.state.clone()).unwrap()
                }
                None => Sess::default(),
            };
            for id in &state.applied {
                assert!(applied.insert(id.clone(), k.clone()).is_none(), "{id} applied twice");
            }
            let events: Vec<String> = match node.read_events(&k, 0, false, 1_000_000) {
                Ok(page) => page.events.iter().map(|e| s(&e.data, "id")).collect(),
                Err(_) => Vec::new(),
            };
            assert_eq!(events, state.applied, "{k}: the event log is the applied inputs, in order");
        }
        for (id, k) in &self.oracle.hosted_acked {
            assert_eq!(applied.get(id), Some(k), "acknowledged {id} lost");
        }
        let logs = (0..self.hosted_entities)
            .map(hosted_key)
            .map(|k| {
                let events = node_of(&k)
                    .read_events(&k, 0, false, 1_000_000)
                    .map(|page| {
                        page.events
                            .iter()
                            .map(|ev| (ev.cursor, s(&ev.data, "id")))
                            .collect()
                    })
                    .unwrap_or_default();
                (k, events)
            })
            .collect();
        let spread = self.shards.iter().map(|b| b.clock_spread()).max().unwrap_or(0);
        self.history.check(&logs, spread);
    }
}

fn run_sim<B: Backend>(mut sim: Sim<B>, steps: u64) -> Stats {
    sim.run(steps);
    sim.check();
    sim.stats
}

fn run_seed(seed: u64, steps: u64) -> Stats {
    run_sim(Sim::single(seed), steps)
}

fn run_cluster_seed(seed: u64, steps: u64) -> Stats {
    let sim = Sim::cluster(seed);
    let db = sim.shards[0].db.clone();
    let stats = run_sim(sim, steps);
    if debug() {
        eprintln!("db: {:?}", db.stats());
    }
    stats
}

const SHARDS: usize = 8;

fn run_sharded_seed(seed: u64, steps: u64) -> Stats {
    run_sim(Sim::single_sharded(seed, SHARDS), steps)
}

fn run_sharded_cluster_seed(seed: u64, steps: u64) -> Stats {
    run_sim(Sim::cluster_with(seed, false, SHARDS), steps)
}

fn env(name: &str) -> Option<u64> {
    std::env::var(name).ok().and_then(|v| v.parse().ok())
}

fn run_seeds(run: impl Fn(u64, u64) -> Stats + std::panic::RefUnwindSafe) {
    let steps = env("SIM_STEPS").unwrap_or(4_000);
    let seeds: Vec<u64> = match env("SIM_SEED") {
        Some(seed) => vec![seed],
        None => (0..env("SIM_SEEDS").unwrap_or(150)).collect(),
    };
    let mut total = Stats::default();
    for &seed in &seeds {
        match std::panic::catch_unwind(|| run(seed, steps)) {
            Ok(s) => total.add(&s),
            Err(e) => {
                eprintln!("\nseed {seed} failed; replay with SIM_SEED={seed}");
                std::panic::resume_unwind(e);
            }
        }
    }
    eprintln!("{} seeds: {total:#?}", seeds.len());
}

/// Three nodes on a simulated shared database: failovers, node crashes and
/// pauses past the lease, partitions from the database, database outages,
/// failed and ambiguous commits, requests to stale leaders.
#[test]
fn cluster_simulation() {
    run_seeds(run_cluster_seed);
}

/// One node, file WAL, simulated disk: power loss, torn writes, fsync failures.
#[test]
fn simulation() {
    run_seeds(run_seed);
}

/// Eight shards, each a node on its own simulated disk with its own faults:
/// every guarantee holds per entity, wherever its shard is.
#[test]
fn sharded_simulation() {
    run_seeds(run_sharded_seed);
}

/// Eight shards, each a cluster of three nodes on its own simulated database:
/// failovers in one shard leave the others' guarantees intact.
#[test]
fn sharded_cluster_simulation() {
    run_seeds(run_sharded_cluster_seed);
}

/// The simulation catches a store without its fence: a deposed leader's
/// append overwrites the new leader's records, and some seed of the first 10
/// sees an acknowledged write lost or applied twice.
#[test]
fn a_store_without_its_fence_fails_within_10_seeds() {
    let steps = env("SIM_STEPS").unwrap_or(4_000);
    let hook = std::panic::take_hook();
    std::panic::set_hook(Box::new(|_| {}));
    let failure = |seed: u64| {
        let failure =
            std::panic::catch_unwind(|| run_sim(Sim::cluster_with(seed, true, 1), steps)).err()?;
        failure
            .downcast_ref::<String>()
            .cloned()
            .or_else(|| failure.downcast_ref::<&str>().map(|s| s.to_string()))
    };
    let caught = (0..10).find_map(|seed| Some((seed, failure(seed)?)));
    // A failing seed replays to the same failure.
    let replayed = caught.as_ref().and_then(|(seed, _)| failure(*seed));
    std::panic::set_hook(hook);
    eprintln!("the mutant without a fence fails: {caught:?}");
    let (_, why) = caught.expect("10 seeds missed a store without its fence");
    assert_eq!(
        replayed.as_deref(),
        Some(why.as_str()),
        "the failing seed replays identically"
    );
}

/// Run 20 seeds of each backend with a mutant on (in this thread): the first
/// failing seed of each, and that seed's failure when replayed.
fn mutant_failures(
    mutants: &[&'static std::thread::LocalKey<std::cell::Cell<bool>>],
) -> Vec<(&'static str, Option<(u64, String)>, Option<String>)> {
    let steps = env("SIM_STEPS").unwrap_or(4_000);
    for mutant in mutants {
        mutant.with(|on| on.set(true));
    }
    let hook = std::panic::take_hook();
    std::panic::set_hook(Box::new(|_| {}));
    let failure = |run: fn(u64, u64) -> Stats, seed: u64| {
        let failure = std::panic::catch_unwind(|| run(seed, steps)).err()?;
        failure
            .downcast_ref::<String>()
            .cloned()
            .or_else(|| failure.downcast_ref::<&str>().map(|s| s.to_string()))
    };
    let mut caught = Vec::new();
    for (name, run) in [
        ("file WAL", run_seed as fn(u64, u64) -> Stats),
        ("cluster", run_cluster_seed),
        // Cross-shard sends land through their id's dedup: the send mutant
        // must show there too.
        ("8 shards", run_sharded_cluster_seed),
    ] {
        let seeds = env("SIM_MUTANT_SEEDS").unwrap_or(20);
        let found = (0..seeds).find_map(|seed| Some((seed, failure(run, seed)?)));
        let replayed = found.as_ref().and_then(|(seed, _)| failure(run, *seed));
        caught.push((name, found, replayed));
    }
    std::panic::set_hook(hook);
    for mutant in mutants {
        mutant.with(|on| on.set(false));
    }
    caught
}

/// The simulation catches an engine that fences a stale hosted owner by
/// neither its lease token nor its base version: a paused owner's commit
/// lands over the new owner's.
#[test]
fn a_hosted_commit_without_its_fences_fails_within_20_seeds() {
    use durable_engine::engine::mutants::{SKIP_HOSTED_VERSION, SKIP_LEASE_TOKEN};
    for (name, found, replayed) in mutant_failures(&[&SKIP_LEASE_TOKEN, &SKIP_HOSTED_VERSION]) {
        eprintln!("{name}: the mutant without fences fails: {found:?}");
        let (_, why) = found.unwrap_or_else(|| panic!("{name}: 20 seeds missed it"));
        assert_eq!(
            replayed.as_deref(),
            Some(why.as_str()),
            "{name}: the failing seed replays identically"
        );
    }
}

/// Either fence alone keeps a stale hosted owner out: the token check refuses
/// a commit from a lost lease, and the version check one based on a version
/// someone else has moved past. Each mutant alone breaks nothing.
#[test]
fn either_hosted_fence_alone_keeps_a_stale_owner_out() {
    use durable_engine::engine::mutants::{SKIP_HOSTED_VERSION, SKIP_LEASE_TOKEN};
    for mutant in [&SKIP_LEASE_TOKEN, &SKIP_HOSTED_VERSION] {
        for (name, found, _) in mutant_failures(&[mutant]) {
            assert_eq!(found, None, "{name}: one fence keeps the guarantees");
        }
    }
}

fn assert_caught(what: &str, caught: Vec<(&'static str, Option<(u64, String)>, Option<String>)>) {
    for (name, found, replayed) in caught {
        eprintln!("{name}: {what}: {found:?}");
        let (_, why) = found.unwrap_or_else(|| panic!("{name}: 20 seeds missed {what}"));
        assert_eq!(replayed.as_deref(), Some(why.as_str()), "{name}: the failing seed replays identically");
    }
}

/// The checker catches a send applied twice: a retried send enqueued again.
#[test]
fn the_checker_catches_a_retried_send_applied_twice() {
    use durable_engine::engine::mutants::SKIP_SEND_DEDUP;
    assert_caught("a send applied twice", mutant_failures(&[&SKIP_SEND_DEDUP]));
}

/// The checker catches events served out of order.
#[test]
fn the_checker_catches_events_read_out_of_order() {
    use durable_engine::engine::mutants::REVERSE_EVENTS;
    assert_caught("events out of order", mutant_failures(&[&REVERSE_EVENTS]));
}

/// The checker catches timers that fire before they are due.
#[test]
fn the_checker_catches_a_timer_that_fires_early() {
    use durable_engine::engine::mutants::EARLY_TIMERS_MS;
    EARLY_TIMERS_MS.with(|early| early.set(2_000));
    let caught = std::panic::catch_unwind(|| mutant_failures(&[]));
    EARLY_TIMERS_MS.with(|early| early.set(0));
    let caught = caught.expect("the runs themselves");
    // The cluster's node clocks are up to 1.5 leases apart: the check allows
    // that much, so only the one-node backend must catch it.
    assert_caught("a timer fired early", caught.into_iter().filter(|c| c.0 == "file WAL").collect());
}

#[test]
fn same_seed_same_run() {
    let a = run_seed(7, 1_500);
    let b = run_seed(7, 1_500);
    assert_eq!(
        format!("{a:?}"),
        format!("{b:?}"),
        "the simulation is deterministic"
    );
    let a = run_cluster_seed(7, 1_500);
    let b = run_cluster_seed(7, 1_500);
    assert_eq!(
        format!("{a:?}"),
        format!("{b:?}"),
        "the cluster simulation is deterministic"
    );
}
