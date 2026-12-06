//! The functional core. Two kinds of functions:
//!
//! - `decide_*` validate a command against the current state and return the
//!   records that would carry it out plus the reply, without touching state.
//! - `apply` folds one record into the state. Recovery runs the same `apply`
//!   over the WAL, so the live path and the recovery path cannot diverge.
//!
//! The shell (`Node`) persists the records (fsync) *then* applies them, so the
//! in-memory state is never ahead of the disk. A few things are volatile by
//! design (leases, effects in flight, ready queues): they are rebuilt or
//! simply lost on restart, which is always safe.

use crate::model::*;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value as Json};
use std::collections::{BTreeMap, BTreeSet, VecDeque};

/// Mutation testing only (feature `mutants`): guarantees broken on purpose,
/// per thread, so one simulation run can prove its oracle catches them.
#[cfg(feature = "mutants")]
pub mod mutants {
    use std::cell::Cell;

    thread_local! {
        /// A commit is not checked against the lease's token.
        pub static SKIP_LEASE_TOKEN: Cell<bool> = const { Cell::new(false) };
        /// A hosted commit is not checked against the entity's version.
        pub static SKIP_HOSTED_VERSION: Cell<bool> = const { Cell::new(false) };
        /// A send's dedup key is ignored: a retried send is enqueued again.
        pub static SKIP_SEND_DEDUP: Cell<bool> = const { Cell::new(false) };
        /// A page of events comes back newest first.
        pub static REVERSE_EVENTS: Cell<bool> = const { Cell::new(false) };
        /// Timers fire this many ms before they are due.
        pub static EARLY_TIMERS_MS: Cell<u64> = const { Cell::new(0) };
    }
}

#[cfg(feature = "mutants")]
fn mutant<T: Copy>(key: &'static std::thread::LocalKey<std::cell::Cell<T>>, off: T) -> T {
    let _ = off;
    key.with(|value| value.get())
}

fn skip_lease_token() -> bool {
    #[cfg(feature = "mutants")]
    return mutants::SKIP_LEASE_TOKEN.with(|on| on.get());
    #[cfg(not(feature = "mutants"))]
    false
}

fn skip_hosted_version() -> bool {
    #[cfg(feature = "mutants")]
    return mutants::SKIP_HOSTED_VERSION.with(|on| on.get());
    #[cfg(not(feature = "mutants"))]
    false
}

fn skip_send_dedup() -> bool {
    #[cfg(feature = "mutants")]
    return mutant(&mutants::SKIP_SEND_DEDUP, false);
    #[cfg(not(feature = "mutants"))]
    false
}

fn reverse_events() -> bool {
    #[cfg(feature = "mutants")]
    return mutant(&mutants::REVERSE_EVENTS, false);
    #[cfg(not(feature = "mutants"))]
    false
}

fn early_timers_ms() -> Millis {
    #[cfg(feature = "mutants")]
    return mutant(&mutants::EARLY_TIMERS_MS, 0);
    #[cfg(not(feature = "mutants"))]
    0
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Config {
    pub lease_ttl_ms: Millis,
    pub max_batch: usize,
    /// Ask for a snapshot when the log since the last one reaches this many
    /// transitions. 1 = a snapshot at every commit, never replay.
    pub snapshot_every: u64,
    pub snapshot_max_log_bytes: u64,
    pub max_state_bytes: usize,
    pub max_effects_per_commit: usize,
    pub journal_cap: usize,
    pub dedup_cap: usize,
    /// Finished Update results kept per entity: a retry of an Update among
    /// its entity's last this many gets its result again.
    pub update_retention: usize,
    /// Durable events kept per entity before the oldest are dropped, read or
    /// not (consumers normally trim them first).
    pub event_retention: usize,
    /// Ephemeral events kept in memory per entity.
    pub ephemeral_retention: usize,
    /// Paged timers: keep only the earliest this many pending timers in
    /// memory; the store keeps them all and hands the next ones over once
    /// these are fired. Needs a store that keeps timers (`Store::pages_timers`).
    /// `None`: every pending timer stays in memory.
    #[serde(default)]
    pub timer_window: Option<usize>,
    /// Entities on demand: an entity with nothing to run (no lease, no
    /// inbox, no effect, no pending Update) and untouched for this long is
    /// dropped from memory once its row is in the store, and loaded back
    /// (`Engine::install`) before a command or a timer needs it. Needs a
    /// store that checkpoints by entity and loads rows
    /// (`Store::load_entities`). `None`: every entity stays in memory.
    #[serde(default)]
    pub evict_idle_ms: Option<Millis>,
    /// How long an ended entity is kept (its result, events, Update
    /// results) before an `Expired` record deletes it, as a Temporal
    /// namespace's retention. `None`: kept forever.
    #[serde(default = "default_retention")]
    pub ended_retention_ms: Option<Millis>,
    /// How long a send's idempotency key and a finished Update's result are
    /// kept: a retry within it gets the first answer, a later one is a new
    /// request. 24 h, the controller's retry horizon. `dedup_cap` and
    /// `update_retention` only bound memory.
    #[serde(default = "default_idempotency")]
    pub idempotency_retention_ms: Millis,
    /// Failed activations in a row before an entity is paused (an admin
    /// resumes or cancels it). Between them it waits `retry_base_ms`,
    /// doubling, at most a minute.
    #[serde(default = "default_max_failures")]
    pub max_activation_failures: u32,
    #[serde(default = "default_retry_base")]
    pub retry_base_ms: Millis,
    /// Shards: how many the cluster runs, and which one this engine is. A
    /// send to an entity of another shard goes to the outbox
    /// (`Durable::outbox`) instead of an inbox here.
    #[serde(default = "default_shards")]
    pub shards: usize,
    #[serde(default)]
    pub shard: usize,
}

/// The registry records a deployment's last poll at most this often.
pub const SEEN_RECORD_EVERY_MS: Millis = 60_000;

fn default_shards() -> usize {
    1
}

fn default_max_failures() -> u32 {
    10
}

fn default_retry_base() -> Millis {
    1_000
}

fn default_idempotency() -> Millis {
    24 * 3_600_000
}

fn default_retention() -> Option<Millis> {
    Some(30 * 24 * 3_600_000)
}

impl Default for Config {
    fn default() -> Self {
        Self {
            // A dead owner's entities move once its lease expires: 10 s, about
            // a Temporal workflow task timeout. Owners renew well under it.
            lease_ttl_ms: 10_000,
            max_batch: 64,
            snapshot_every: 64,
            snapshot_max_log_bytes: 1 << 20,
            max_state_bytes: 64 << 20,
            max_effects_per_commit: 1024,
            journal_cap: 256,
            dedup_cap: 100_000,
            update_retention: 100_000,
            event_retention: 100_000,
            ephemeral_retention: 10_000,
            timer_window: None,
            evict_idle_ms: None,
            ended_retention_ms: default_retention(),
            idempotency_retention_ms: default_idempotency(),
            max_activation_failures: default_max_failures(),
            retry_base_ms: default_retry_base(),
            shards: 1,
            shard: 0,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error, Serialize, Deserialize)]
#[serde(tag = "code", content = "message", rename_all = "snake_case")]
pub enum EngineError {
    #[error("not found: {0}")]
    NotFound(String),
    #[error("stale lease: the entity was leased to someone else or the server restarted")]
    StaleLease,
    #[error("version conflict: entity is at {current}, commit was based on {base}")]
    VersionConflict { current: u64, base: u64 },
    #[error("entity blocked: {0}")]
    Blocked(String),
    #[error("invalid request: {0}")]
    Invalid(String),
    #[error("too large: {0}")]
    TooLarge(String),
    #[error("entity ended: {0}")]
    Ended(String),
}

/// What a command will do: the records to persist, and the reply to send once
/// they are durable.
#[derive(Debug)]
pub struct Plan<R> {
    pub records: Vec<Record>,
    pub reply: R,
}

impl<R> Plan<R> {
    fn reply(reply: R) -> Self {
        Self {
            records: Vec::new(),
            reply,
        }
    }
    fn with(records: Vec<Record>, reply: R) -> Self {
        Self { records, reply }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct Lease {
    pub token: u64,
    pub worker: String,
    pub expires_at: Millis,
    /// The last item seq delivered to the lease holder.
    pub through_seq: u64,
    pub hosted: bool,
    /// The holder's build, if it announced one: what a commit pins to.
    pub build: Option<String>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct InFlight {
    pub attempt: u32,
    pub worker: String,
    pub deadline: Millis,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum UpdateReply {
    Pending {
        seq: u64,
    },
    Done {
        outcome: UpdateOutcome,
        version: u64,
    },
}

pub struct Engine {
    pub d: Durable,
    pub cfg: Config,
    // Volatile, rebuilt from `d` on start.
    leases: BTreeMap<EntityKey, Lease>,
    ready: VecDeque<EntityKey>,
    in_ready: BTreeSet<EntityKey>,
    /// Hosted entities only another build may take, by that build: out of
    /// `ready`, so polls of other builds do not scan them again and again.
    parked: BTreeMap<String, BTreeSet<EntityKey>>,
    /// Worker registry: each deployment's last poll here, and since when
    /// this engine has been watching (it knows nothing older than that but
    /// what `Durable::deployments` recorded).
    seen: BTreeMap<String, Millis>,
    seen_since: Option<Millis>,
    in_flight: BTreeMap<String, InFlight>,
    effect_queue: BTreeSet<(Millis, String)>,
    timer_index: BTreeSet<(Millis, EntityKey, String)>,
    token_counter: u32,
    /// Ephemeral events, by entity: lost on restart, by design.
    ephemeral: BTreeMap<EntityKey, VecDeque<EventRead>>,
    /// The entities changed since the last per-entity checkpoint (`None`:
    /// all of them, until the first one after a start).
    dirty: Option<BTreeSet<EntityKey>>,
    /// The entities of the last checkpoint image until its rows are written
    /// (`checkpoint_written`): not evictable before.
    unwritten: BTreeSet<EntityKey>,
    /// Entities whose row is in the store and that memory dropped
    /// (`evict_idle`): a command loads them back (`install`) first.
    evicted: BTreeSet<EntityKey>,
    /// Entities touched since the last eviction sweep.
    recent: BTreeSet<EntityKey>,
    last_sweep: Millis,
    /// Counts evictions, so a load that ran without the lock can tell
    /// whether its rows may be stale.
    evict_gen: u64,
    /// The last sweep found idle entities whose row is not written yet: a
    /// checkpoint lets the next one drop them.
    evict_wants_checkpoint: bool,
    /// Entities expired since the last checkpoint: their rows go.
    deleted: BTreeSet<EntityKey>,
    /// Each hosted entity's state length as compact JSON, as of a snapshot version: a patched commit is
    /// checked against the state limit by its size change, not by serializing the whole state again.
    state_bytes: BTreeMap<EntityKey, (u64, usize)>,
}

/// What a checkpoint writes: the whole image, or (stores that keep one row
/// per entity) the rest of the image and the entities changed since the
/// last checkpoint.
#[derive(Clone, Debug)]
pub enum CheckpointImage {
    Full(Durable),
    ByEntity {
        /// The image without its entities.
        meta: Durable,
        /// Entities expired since the last checkpoint: their rows go.
        deleted: Vec<EntityKey>,
        /// Every entity changed since the last checkpoint (all of them on
        /// the first one after a start).
        changed: Vec<(EntityKey, Entity)>,
    },
}

/// A snapshot of the engine's sizes, for metrics.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Gauges {
    pub entities: usize,
    /// Entities with a row in the store and none in memory.
    pub evicted: usize,
    pub leases: usize,
    pub hosted_leases: usize,
    pub ready: usize,
    pub inbox_items: usize,
    pub timers_in_memory: usize,
    pub timers_due: usize,
    /// How late the oldest due timer not fired yet is.
    pub oldest_due_late_ms: Millis,
    pub effects_in_flight: usize,
    pub effects_queued: usize,
    pub pending_updates: usize,
    pub epoch: u32,
}

/// Low bits of an event cursor: the ephemeral events after a durable one.
pub const EPHEMERAL_BITS: u32 = 20;
const EPHEMERAL_MASK: u64 = (1 << EPHEMERAL_BITS) - 1;

fn type_matches(types: &[String], ty: &str) -> bool {
    types.is_empty() || types.iter().any(|t| t == ty)
}

impl Engine {
    pub fn new(d: Durable, cfg: Config) -> Self {
        let mut engine = Self {
            d,
            cfg,
            leases: BTreeMap::new(),
            ready: VecDeque::new(),
            in_ready: BTreeSet::new(),
            parked: BTreeMap::new(),
            seen: BTreeMap::new(),
            seen_since: None,
            in_flight: BTreeMap::new(),
            effect_queue: BTreeSet::new(),
            timer_index: BTreeSet::new(),
            token_counter: 0,
            ephemeral: BTreeMap::new(),
            dirty: None,
            unwritten: BTreeSet::new(),
            evicted: BTreeSet::new(),
            recent: BTreeSet::new(),
            last_sweep: 0,
            evict_gen: 0,
            evict_wants_checkpoint: false,
            deleted: BTreeSet::new(),
            state_bytes: BTreeMap::new(),
        };
        // An image written before Updates moved into their entity.
        for (id, u) in std::mem::take(&mut engine.d.updates) {
            if let Some(e) = engine.d.entities.get_mut(&u.entity) {
                e.updates.insert(id, u);
            }
        }
        engine.d.done_updates.clear();
        let keys: Vec<EntityKey> = engine.d.entities.keys().cloned().collect();
        for key in keys {
            engine.mark_ready(&key);
        }
        for e in engine.d.effects.values() {
            engine.effect_queue.insert((e.ready_at, e.id.clone()));
        }
        for t in engine.d.timers.values() {
            engine
                .timer_index
                .insert((t.fire_at, t.entity.clone(), t.key.clone()));
        }
        engine
    }

    // ------------------------------------------------------------------
    // Inputs
    // ------------------------------------------------------------------

    pub fn decide_epoch(&self) -> Plan<u32> {
        let epoch = self.d.epoch + 1;
        Plan::with(vec![Record::Epoch { epoch }], epoch)
    }

    fn next_seq(&self, key: &EntityKey) -> u64 {
        self.d.entities.get(key).map_or(1, |e| e.next_seq)
    }

    pub fn decide_send(
        &self,
        now: Millis,
        entity: &EntityKey,
        action: Action,
        dedup_key: Option<String>,
    ) -> Result<Plan<SendReply>, EngineError> {
        validate_key(entity)?;
        validate_action(&action)?;
        self.refuse_ended(entity)?;
        if let (Some(k), Some(e)) = (&dedup_key, self.d.entities.get(entity)) {
            let fresh = |d: &&Dedup| d.at + self.cfg.idempotency_retention_ms > now;
            if let Some(d) = e.dedup.get(k).filter(fresh).filter(|_| !skip_send_dedup()) {
                return Ok(Plan::reply(SendReply {
                    seq: d.seq,
                    duplicate: true,
                }));
            }
        }
        let seq = self.next_seq(entity);
        let item = Item {
            seq,
            action,
            update_id: None,
            source: Source::Client,
        };
        Ok(Plan::with(
            vec![Record::Enqueued {
                entity: entity.clone(),
                at: now,
                item,
                dedup_key,
            }],
            SendReply {
                seq,
                duplicate: false,
            },
        ))
    }

    pub fn decide_update(
        &self,
        now: Millis,
        entity: &EntityKey,
        action: Action,
        update_id: String,
    ) -> Result<Plan<UpdateReply>, EngineError> {
        validate_key(entity)?;
        validate_action(&action)?;
        if update_id.is_empty() {
            return Err(EngineError::Invalid("empty update id".into()));
        }
        // A finished Update older than the retention is a new request.
        let retention = self.cfg.idempotency_retention_ms;
        if let Some(u) = self
            .d
            .entities
            .get(entity)
            .and_then(|e| e.updates.get(&update_id))
            .filter(|u| u.status == UpdateStatus::Pending || u.done_at + retention > now)
        {
            return Ok(Plan::reply(update_reply(u)));
        }
        self.refuse_ended(entity)?;
        let seq = self.next_seq(entity);
        let item = Item {
            seq,
            action,
            update_id: Some(update_id),
            source: Source::Client,
        };
        Ok(Plan::with(
            vec![Record::Enqueued {
                entity: entity.clone(),
                at: now,
                item,
                dedup_key: None,
            }],
            UpdateReply::Pending { seq },
        ))
    }

    /// Resolve an open promise of a hosted entity: its value enters the inbox
    /// as a `__promise__` item, in the same record. Once only: resolving it
    /// again answers the first resolution's seq, `duplicate`, and enqueues
    /// nothing (an approval clicked twice, a webhook delivered twice).
    pub fn decide_resolve_promise(
        &self,
        now: Millis,
        entity: &EntityKey,
        name: &str,
        value: Json,
    ) -> Result<Plan<SendReply>, EngineError> {
        validate_key(entity)?;
        let promise = self
            .d
            .entities
            .get(entity)
            .and_then(|e| e.promises.get(name))
            .ok_or_else(|| EngineError::NotFound(format!("promise {name} of {entity}")))?;
        if let Some(r) = &promise.resolved {
            return Ok(Plan::reply(SendReply { seq: r.seq, duplicate: true }));
        }
        self.refuse_ended(entity)?;
        let action = Action { ty: PROMISE_ACTION.into(), payload: json!({ "promise": name, "value": value }) };
        validate_action(&action)?;
        let seq = self.next_seq(entity);
        let item = Item { seq, action, update_id: None, source: Source::Client };
        Ok(Plan::with(
            vec![Record::PromiseResolved { entity: entity.clone(), at: now, name: name.to_string(), item }],
            SendReply { seq, duplicate: false },
        ))
    }

    fn refuse_ended(&self, entity: &EntityKey) -> Result<(), EngineError> {
        match self.d.entities.get(entity).and_then(|e| e.ended.as_ref()) {
            Some(ended) => Err(EngineError::Ended(
                format!("{entity} is {:?}", ended.status).to_lowercase(),
            )),
            None => Ok(()),
        }
    }

    /// An Update's state, by its entity and id (ids are per entity).
    pub fn update_status(&self, entity: &EntityKey, update_id: &str) -> Option<UpdateReply> {
        self.d
            .entities
            .get(entity)
            .and_then(|e| e.updates.get(update_id))
            .map(update_reply)
    }

    // ------------------------------------------------------------------
    // Activations
    // ------------------------------------------------------------------

    fn eligible(&self, key: &EntityKey) -> bool {
        self.d.entities.get(key).is_some_and(|e| {
            (!e.inbox.is_empty() || e.active)
                && e.blocked.is_none()
                && e.ended.is_none()
                && e.paused.is_none()
                && !e.retry_wait
        }) && !self.leases.contains_key(key)
    }

    fn mark_ready(&mut self, key: &EntityKey) {
        if self.eligible(key) && self.in_ready.insert(key.clone()) {
            self.ready.push_back(key.clone());
        }
    }

    fn expire_leases(&mut self, now: Millis) {
        let expired: Vec<EntityKey> = self
            .leases
            .iter()
            .filter(|(_, l)| l.expires_at <= now)
            .map(|(k, _)| k.clone())
            .collect();
        for key in expired {
            self.leases.remove(&key);
            self.mark_ready(&key);
        }
    }

    /// Lease the next ready entity of one of `types` (all types if empty).
    pub fn poll_activation(
        &mut self,
        now: Millis,
        worker: &str,
        types: &[String],
    ) -> Option<Activation> {
        self.poll(now, worker, types, false, None)
    }

    /// Lease the next ready entity of one of `types` for good: the worker
    /// becomes its owner until it releases it or stops renewing the lease
    /// (`poll_inbox`). The activation may carry no item: the entity was
    /// active when its last owner was lost.
    pub fn poll_hosted_activation(
        &mut self,
        now: Millis,
        worker: &str,
        types: &[String],
    ) -> Option<Activation> {
        self.poll(now, worker, types, true, None)
    }

    /// `poll_hosted_activation` for a worker of `build`: it takes only the
    /// entities routed to that build (`may_take`).
    pub fn poll_hosted_activation_as(
        &mut self,
        now: Millis,
        worker: &str,
        types: &[String],
        build: Option<&str>,
    ) -> Option<Activation> {
        self.poll(now, worker, types, true, build)
    }

    fn poll(
        &mut self,
        now: Millis,
        worker: &str,
        types: &[String],
        hosted: bool,
        build: Option<&str>,
    ) -> Option<Activation> {
        self.expire_leases(now);
        if let Some(key) = hosted.then(|| self.take_parked(types, build)).flatten() {
            return Some(self.grant(now, worker, key, hosted, build));
        }
        let mut i = 0;
        let key = loop {
            let key = self.ready.get(i)?.clone();
            if !self.eligible(&key) {
                self.ready.remove(i);
                self.in_ready.remove(&key);
                continue;
            }
            if hosted {
                if let Some(wanted) = self.wanted_build(&key).filter(|w| Some(w.as_str()) != build) {
                    // Another build's: park it there, out of every scan.
                    self.ready.remove(i);
                    self.in_ready.remove(&key);
                    self.parked.entry(wanted).or_default().insert(key);
                    continue;
                }
            }
            let inbox_empty = self.d.entities[&key].inbox.is_empty();
            if type_matches(types, &key.ty) && (hosted || !inbox_empty) {
                self.ready.remove(i);
                self.in_ready.remove(&key);
                break key;
            }
            i += 1;
        };
        Some(self.grant(now, worker, key, hosted, build))
    }

    /// An entity parked for `build` that this poll may take.
    fn take_parked(&mut self, types: &[String], build: Option<&str>) -> Option<EntityKey> {
        let build = build?;
        let keys: Vec<EntityKey> = self.parked.get(build)?.iter().cloned().collect();
        for key in keys {
            if !self.eligible(&key) || self.wanted_build(&key).as_deref() != Some(build) {
                // Leased, done, or routed elsewhere now: `mark_ready` brings
                // it back when it is ready again.
                self.parked.get_mut(build).map(|p| p.remove(&key));
                continue;
            }
            if type_matches(types, &key.ty) {
                self.parked.get_mut(build).map(|p| p.remove(&key));
                return Some(key);
            }
        }
        None
    }

    /// The build a hosted entity must run on: its pin, else the routing
    /// target. `None`: any worker.
    pub fn wanted_build(&self, key: &EntityKey) -> Option<String> {
        if let Some(b) = self.d.entities.get(key).and_then(|e| e.pinned_build.clone()) {
            return Some(b);
        }
        self.target_build(key)
    }

    /// Where an unpinned hosted entity goes: the ramp build for its share of
    /// keys, else the current build. `None` while no current build is set.
    pub fn target_build(&self, key: &EntityKey) -> Option<String> {
        let b = &self.d.builds;
        let current = b.current.clone()?;
        match &b.ramp {
            Some(r) if (shard_of(key, 100) as u8) < r.percent => Some(r.build.clone()),
            _ => Some(current),
        }
    }

    /// Whether a worker of `build` may take hosted entity `key`.
    pub fn may_take(&self, key: &EntityKey, build: Option<&str>) -> bool {
        self.wanted_build(key).is_none_or(|w| Some(w.as_str()) == build)
    }

    /// A worker of `deployment` polled: remember it, and say whether the
    /// recorded time is old enough to record it again (`decide_seen`).
    pub fn note_seen(&mut self, now: Millis, deployment: &str) -> bool {
        self.seen_since.get_or_insert(now);
        self.seen.insert(deployment.to_string(), now);
        self.d
            .deployments
            .get(deployment)
            .is_none_or(|at| now.saturating_sub(*at) >= SEEN_RECORD_EVERY_MS)
    }

    pub fn decide_seen(&self, now: Millis, deployment: &str) -> Plan<()> {
        Plan::with(vec![Record::WorkersSeen { seen: vec![(deployment.to_string(), now)] }], ())
    }

    /// Whether workers of `deployment` poll: active within three lease
    /// periods, unknown while this engine has watched for less than that,
    /// inactive (with the last time) when it was seen before, else not found.
    pub fn liveness(&mut self, now: Millis, deployment: &str) -> Liveness {
        let window = 3 * self.cfg.lease_ttl_ms;
        let since = *self.seen_since.get_or_insert(now);
        let live = self.seen.get(deployment).copied();
        let last = live.max(self.d.deployments.get(deployment).copied());
        if let Some(t) = live.filter(|t| now.saturating_sub(*t) <= window) {
            return Liveness { state: LivenessState::Active, last_seen_ms: Some(t) };
        }
        if now.saturating_sub(since) < window {
            return Liveness { state: LivenessState::Unknown, last_seen_ms: None };
        }
        match last {
            Some(t) => Liveness { state: LivenessState::Inactive, last_seen_ms: Some(t) },
            None => Liveness { state: LivenessState::NotFound, last_seen_ms: None },
        }
    }

    /// A worker of `build` polls: a build never seen before becomes the
    /// current one (the newest wins), as a record.
    pub fn decide_announce(&self, build: &str) -> Plan<()> {
        if self.d.builds.known.contains(build) {
            return Plan::reply(());
        }
        let mut builds = self.d.builds.clone();
        builds.known.insert(build.to_string());
        builds.current = Some(build.to_string());
        Plan::with(vec![Record::Builds { builds, retire: Vec::new() }], ())
    }

    /// Admin: set the current build, the ramp (or none), and unpin the
    /// entities pinned to `retire`d builds (dead or broken ones).
    pub fn decide_builds(
        &self,
        current: Option<String>,
        ramp: Option<Ramp>,
        retire: Vec<String>,
    ) -> Result<Plan<Builds>, EngineError> {
        if ramp.as_ref().is_some_and(|r| r.percent > 100) {
            return Err(EngineError::Invalid("a ramp takes 0 to 100 percent".into()));
        }
        let mut builds = self.d.builds.clone();
        if let Some(c) = current {
            builds.known.insert(c.clone());
            builds.current = Some(c);
        }
        if let Some(r) = &ramp {
            builds.known.insert(r.build.clone());
        }
        builds.ramp = ramp.filter(|r| r.percent > 0);
        for b in &retire {
            builds.known.remove(b);
        }
        Ok(Plan::with(vec![Record::Builds { builds: builds.clone(), retire }], builds))
    }

    /// Lease `key` to `worker` with its next batch of items.
    fn grant(
        &mut self,
        now: Millis,
        worker: &str,
        key: EntityKey,
        hosted: bool,
        build: Option<&str>,
    ) -> Activation {
        self.token_counter = self
            .token_counter
            .checked_add(1)
            .expect("token space exhausted");
        let token = (u64::from(self.d.epoch) << 32) | u64::from(self.token_counter);
        let e = &self.d.entities[&key];
        let items: Vec<Item> = e.inbox.iter().take(self.cfg.max_batch).cloned().collect();
        let through_seq = match items.last() {
            Some(last) => last.seq,
            // Only a hosted activation has no item: nothing delivered yet.
            None => e.inbox.front().map_or(e.next_seq, |i| i.seq) - 1,
        };
        let snapshot_required = e.log.len() as u64 + 1 >= self.cfg.snapshot_every
            || e.log_bytes >= self.cfg.snapshot_max_log_bytes;
        let expires_at = now + self.cfg.lease_ttl_ms;
        let activation = Activation {
            entity: key.clone(),
            token,
            version: e.version,
            items,
            through_seq,
            snapshot_required,
            lease_expires_at: expires_at,
            hosted,
            now_ms: now,
        };
        self.leases.insert(
            key,
            Lease {
                token,
                worker: worker.to_string(),
                expires_at,
                through_seq,
                hosted,
                build: build.map(str::to_string),
            },
        );
        activation
    }

    pub fn lease(&self, key: &EntityKey) -> Option<&Lease> {
        self.leases.get(key)
    }

    pub fn rehydrate(&self, key: &EntityKey) -> Rehydration {
        match self.d.entities.get(key) {
            Some(e) => Rehydration {
                entity: key.clone(),
                version: e.version,
                snapshot: e.snapshot.clone(),
                log: e.log.clone(),
            },
            None => Rehydration {
                entity: key.clone(),
                version: 0,
                snapshot: None,
                log: vec![],
            },
        }
    }

    pub fn decide_commit(
        &self,
        now: Millis,
        req: CommitRequest,
    ) -> Result<Plan<CommitReply>, EngineError> {
        let e = self
            .d
            .entities
            .get(&req.entity)
            .ok_or_else(|| EngineError::NotFound(req.entity.to_string()))?;
        // A retry of a commit that already landed (its reply was lost).
        if e.last_commit_token == Some(req.token) && e.version == req.base_version + 1 {
            return Ok(Plan::reply(CommitReply {
                version: e.version,
                duplicate: true,
                effects: Vec::new(),
            }));
        }
        if let Some(reason) = &e.blocked {
            return Err(EngineError::Blocked(reason.clone()));
        }
        self.refuse_ended(&req.entity)?;
        let lease = self
            .leases
            .get(&req.entity)
            .ok_or(EngineError::StaleLease)?;
        if lease.token != req.token && !skip_lease_token() {
            return Err(EngineError::StaleLease);
        }
        if req.hosted != lease.hosted {
            return Err(EngineError::Invalid(
                "a hosted lease takes hosted commits only".into(),
            ));
        }
        if req.hosted {
            return self.decide_hosted_commit(now, e, lease, req);
        }
        if req.outcome.active.is_some() || !req.outcome.events.is_empty() {
            return Err(EngineError::Invalid(
                "events and active are for hosted commits".into(),
            ));
        }
        if req.base_version != e.version {
            return Err(EngineError::VersionConflict {
                current: e.version,
                base: req.base_version,
            });
        }
        if req.through_seq != lease.through_seq {
            return Err(EngineError::Invalid(format!(
                "through_seq {} does not match the leased batch ({})",
                req.through_seq, lease.through_seq
            )));
        }
        let batch: Vec<&Item> = e
            .inbox
            .iter()
            .take_while(|i| i.seq <= req.through_seq)
            .collect();
        let expected: BTreeSet<&str> = batch
            .iter()
            .filter_map(|i| i.update_id.as_deref())
            .collect();
        let answered: Vec<&str> = req
            .outcome
            .update_results
            .iter()
            .map(|r| r.update_id.as_str())
            .collect();
        let answered_set: BTreeSet<&str> = answered.iter().copied().collect();
        if answered.len() != answered_set.len() || answered_set != expected {
            return Err(EngineError::Invalid(
                "update results must answer each update of the batch exactly once".into(),
            ));
        }
        let seqs: BTreeSet<u64> = batch.iter().map(|i| i.seq).collect();
        if let Some(r) = req.outcome.rejected.iter().find(|r| !seqs.contains(&r.seq)) {
            return Err(EngineError::Invalid(format!(
                "rejected seq {} is not in the batch",
                r.seq
            )));
        }
        if req.outcome.effects.len() > self.cfg.max_effects_per_commit {
            return Err(EngineError::TooLarge(
                "too many effects in one commit".into(),
            ));
        }
        for fx in &req.outcome.effects {
            if fx.name.is_empty() || fx.retry.max_attempts == 0 {
                return Err(EngineError::Invalid(
                    "effect needs a name and max_attempts >= 1".into(),
                ));
            }
        }
        for s in &req.outcome.sends {
            validate_key(&s.to)?;
            validate_action(&s.action)?;
        }
        for t in &req.outcome.timers {
            validate_action(&t.action)?;
        }
        let version = e.version + 1;
        let snapshot = match req.state {
            Some(blob) => {
                let size = json_len(&blob.state);
                if size > self.cfg.max_state_bytes {
                    return Err(EngineError::TooLarge(format!("state is {size} bytes")));
                }
                Some(Snapshot {
                    version,
                    schema: blob.schema,
                    state: blob.state,
                })
            }
            None => None,
        };
        let expire_at = self.expire_at(now, req.outcome.end.is_some());
        Ok(Plan::with(
            vec![Record::Committed {
                entity: req.entity,
                at: now,
                token: req.token,
                version,
                through_seq: req.through_seq,
                outcome: req.outcome,
                outcome_hash: req.outcome_hash,
                snapshot,
                patch: None,
                hosted: false,
                expire_at,
                build: None,
            }],
            CommitReply {
                version,
                duplicate: false,
                effects: Vec::new(),
            },
        ))
    }

    /// An owner commit: it consumes the delivered items through `through_seq`
    /// (maybe none), answers any delivered update not answered yet, and
    /// replaces the state when it carries one (no log: nothing is replayed).
    fn decide_hosted_commit(
        &self,
        now: Millis,
        e: &Entity,
        lease: &Lease,
        req: CommitRequest,
    ) -> Result<Plan<CommitReply>, EngineError> {
        if req.base_version != e.version && !skip_hosted_version() {
            return Err(EngineError::VersionConflict {
                current: e.version,
                base: req.base_version,
            });
        }
        let consumed = e.inbox.front().map_or(e.next_seq, |i| i.seq) - 1;
        if req.through_seq < consumed || req.through_seq > lease.through_seq {
            return Err(EngineError::Invalid(format!(
                "through_seq {} is outside the delivered items ({consumed}..={})",
                req.through_seq, lease.through_seq
            )));
        }
        let mut answered = BTreeSet::new();
        for r in &req.outcome.update_results {
            let pending = e.updates.get(&r.update_id).is_some_and(|u| {
                u.seq <= lease.through_seq
                    && matches!(u.status, UpdateStatus::Pending)
            });
            if !pending || !answered.insert(r.update_id.as_str()) {
                return Err(EngineError::Invalid(format!(
                    "update {} is not a delivered pending update, or is answered twice",
                    r.update_id
                )));
            }
        }
        let delivered: BTreeSet<u64> = e
            .inbox
            .iter()
            .map(|i| i.seq)
            .filter(|s| *s <= lease.through_seq)
            .collect();
        if let Some(r) = req
            .outcome
            .rejected
            .iter()
            .find(|r| !delivered.contains(&r.seq))
        {
            return Err(EngineError::Invalid(format!(
                "rejected seq {} was not delivered",
                r.seq
            )));
        }
        self.validate_outcome(&req.outcome)?;
        let version = e.version + 1;
        if req.state.is_some() && req.state_patch.is_some() {
            return Err(EngineError::Invalid(
                "a commit carries a state or a state patch, not both".into(),
            ));
        }
        if let Some(patch) = &req.state_patch {
            self.check_patch(&req.entity, e, patch)?;
        }
        let snapshot = self.snapshot_of(version, req.state)?;
        let expire_at = self.expire_at(now, req.outcome.end.is_some());
        Ok(Plan::with(
            vec![Record::Committed {
                entity: req.entity,
                at: now,
                token: req.token,
                version,
                through_seq: req.through_seq,
                outcome: req.outcome,
                outcome_hash: req.outcome_hash,
                snapshot,
                patch: req.state_patch,
                hosted: true,
                expire_at,
                build: lease.build.clone(),
            }],
            CommitReply {
                version,
                duplicate: false,
                effects: Vec::new(),
            },
        ))
    }

    fn validate_outcome(&self, outcome: &Outcome) -> Result<(), EngineError> {
        if outcome.effects.len() > self.cfg.max_effects_per_commit {
            return Err(EngineError::TooLarge(
                "too many effects in one commit".into(),
            ));
        }
        for fx in &outcome.effects {
            if fx.name.is_empty() || fx.retry.max_attempts == 0 {
                return Err(EngineError::Invalid(
                    "effect needs a name and max_attempts >= 1".into(),
                ));
            }
        }
        for s in &outcome.sends {
            validate_key(&s.to)?;
            validate_action(&s.action)?;
        }
        for t in &outcome.timers {
            validate_action(&t.action)?;
        }
        if matches!(
            outcome.end,
            Some(EndSpec {
                status: EndStatus::Terminated,
                ..
            })
        ) {
            return Err(EngineError::Invalid(
                "an entity cannot terminate itself: end it".into(),
            ));
        }
        Ok(())
    }

    /// Refuse a patch that does not apply to the stored state, or whose result
    /// is over the state limit: its record must apply on every replay. Read
    /// from the stored state, with its length kept up to date (`state_bytes`):
    /// a large state is neither copied nor serialized again per commit.
    fn check_patch(&self, key: &EntityKey, e: &Entity, patch: &StatePatch) -> Result<(), EngineError> {
        let base = e.snapshot.as_ref().ok_or_else(|| {
            EngineError::Invalid("a state patch needs a stored state to apply to".into())
        })?;
        let invalid = |why: String| EngineError::Invalid(format!("state patch does not apply: {why}"));
        let base_bytes = match self.state_bytes.get(key) {
            Some((version, bytes)) if *version == base.version => *bytes,
            _ => json_len(&base.state),
        };
        let size = match patch.size_change(&base.state, base_bytes).map_err(invalid)? {
            Some(change) => usize::try_from(base_bytes as i64 + change).unwrap_or(usize::MAX),
            None => {
                // An operation reaches what an earlier one changed: apply them to a copy.
                let mut state = base.state.clone();
                patch.apply(&mut state).map_err(invalid)?;
                json_len(&state)
            }
        };
        if size > self.cfg.max_state_bytes {
            return Err(EngineError::TooLarge(format!("state is {size} bytes")));
        }
        Ok(())
    }

    fn snapshot_of(
        &self,
        version: u64,
        state: Option<StateBlob>,
    ) -> Result<Option<Snapshot>, EngineError> {
        match state {
            Some(blob) => {
                let size = json_len(&blob.state);
                if size > self.cfg.max_state_bytes {
                    return Err(EngineError::TooLarge(format!("state is {size} bytes")));
                }
                Ok(Some(Snapshot {
                    version,
                    schema: blob.schema,
                    state: blob.state,
                }))
            }
            None => Ok(None),
        }
    }

    /// The owner's next items (after `after_seq`), renewing its lease.
    pub fn poll_inbox(&mut self, now: Millis, req: &InboxPoll) -> Result<InboxBatch, EngineError> {
        self.refuse_ended(&req.entity)?;
        let e = self
            .d
            .entities
            .get(&req.entity)
            .ok_or_else(|| EngineError::NotFound(req.entity.to_string()))?;
        let lease = match self.leases.get_mut(&req.entity) {
            Some(l) if l.token == req.token && l.hosted && l.expires_at > now => l,
            _ => return Err(EngineError::StaleLease),
        };
        let items: Vec<Item> = e
            .inbox
            .iter()
            .filter(|i| i.seq > req.after_seq)
            .take(self.cfg.max_batch)
            .cloned()
            .collect();
        if let Some(last) = items.last() {
            lease.through_seq = lease.through_seq.max(last.seq);
        }
        lease.expires_at = now + self.cfg.lease_ttl_ms;
        let (expires, owner_build) = (lease.expires_at, lease.build.clone());
        // Routed to another build than the one it runs on (pinned, else its
        // owner's): the owner moves it at its next safe point, as a Temporal
        // auto-upgrade Workflow moves when its run closes. The pin holds
        // until then, so a crash mid-way brings it back on its own build.
        let here = e.pinned_build.clone().or(owner_build);
        let move_to = self.target_build(&req.entity).filter(|t| Some(t) != here.as_ref());
        Ok(InboxBatch {
            items,
            lease_expires_at: expires,
            move_to,
            now_ms: now,
        })
    }

    /// The owner lets the entity go (it is idle, or the worker stops).
    /// A hosted owner is gone (its inbox poll's connection dropped): release
    /// every hosted lease its worker holds, so they move at once, and the
    /// ones whose poll was between two calls too. Returns how many.
    pub fn release_worker_of(&mut self, entity: &EntityKey, token: u64) -> Option<(String, usize)> {
        let worker = self
            .leases
            .get(entity)
            .filter(|l| l.token == token && l.hosted)
            .map(|l| l.worker.clone())?;
        let keys: Vec<EntityKey> = self
            .leases
            .iter()
            .filter(|(_, l)| l.hosted && l.worker == worker)
            .map(|(k, _)| k.clone())
            .collect();
        for k in &keys {
            self.leases.remove(k);
            self.mark_ready(k);
        }
        Some((worker, keys.len()))
    }

    pub fn release(&mut self, entity: &EntityKey, token: u64) -> bool {
        if self.leases.get(entity).is_some_and(|l| l.token == token) {
            self.leases.remove(entity);
            self.mark_ready(entity);
            return true;
        }
        false
    }

    pub fn decide_terminate(
        &self,
        now: Millis,
        entity: &EntityKey,
        reason: String,
    ) -> Result<Plan<()>, EngineError> {
        if !self.d.entities.contains_key(entity) {
            return Err(EngineError::NotFound(entity.to_string()));
        }
        self.refuse_ended(entity)?;
        Ok(Plan::with(
            vec![Record::Terminated {
                entity: entity.clone(),
                at: now,
                reason,
                expire_at: self.expire_at(now, true),
            }],
            (),
        ))
    }

    /// Forget an entity and everything it kept.
    fn expire(&mut self, entity: &EntityKey) {
        self.d.entities.remove(entity);
        self.leases.remove(entity);
        self.ephemeral.remove(entity);
        self.state_bytes.remove(entity);
        self.evicted.remove(entity);
        self.recent.remove(entity);
        if self.in_ready.remove(entity) {
            self.ready.retain(|k| k != entity);
        }
        let timers: Vec<String> = self
            .d
            .timers
            .range((entity.clone(), String::new())..)
            .take_while(|((k, _), _)| k == entity)
            .map(|((_, key), _)| key.clone())
            .collect();
        for key in timers {
            self.remove_timer(entity, &key);
        }
        let effects: Vec<String> = self
            .d
            .effects
            .values()
            .filter(|fx| &fx.entity == entity)
            .map(|fx| fx.id.clone())
            .collect();
        for id in effects {
            if let Some(fx) = self.d.effects.remove(&id) {
                self.effect_queue.remove(&(fx.ready_at, id.clone()));
            }
            self.in_flight.remove(&id);
        }
        if let Some(dirty) = self.dirty.as_mut() {
            dirty.remove(entity);
        }
        self.deleted.insert(entity.clone());
    }

    /// When an entity that ends at `now` expires.
    fn expire_at(&self, now: Millis, ends: bool) -> Option<Millis> {
        self.cfg.ended_retention_ms.filter(|_| ends).map(|r| now + r)
    }

    /// An admin deletes an entity now, ended or not: it ends (a pending
    /// Update fails) and expires at once.
    pub fn decide_delete(
        &self,
        now: Millis,
        entity: &EntityKey,
        reason: String,
    ) -> Result<Plan<()>, EngineError> {
        let Some(e) = self.d.entities.get(entity) else {
            return Err(EngineError::NotFound(entity.to_string()));
        };
        let mut records = Vec::new();
        if e.ended.is_none() {
            records.push(Record::Terminated {
                entity: entity.clone(),
                at: now,
                reason,
                expire_at: None,
            });
        }
        records.push(Record::Expired {
            entity: entity.clone(),
            at: now,
        });
        Ok(Plan::with(records, ()))
    }

    /// An event that is not stored: a reader tailing the entity sees it, in
    /// order with the durable ones, for as long as this process keeps it.
    pub fn publish_ephemeral(
        &mut self,
        now: Millis,
        entity: &EntityKey,
        token: u64,
        data: Json,
    ) -> Result<u64, EngineError> {
        if !self
            .leases
            .get(entity)
            .is_some_and(|l| l.token == token && l.hosted)
        {
            return Err(EngineError::StaleLease);
        }
        let e = &self.d.entities[entity];
        let base = (e.next_event_seq - 1) << EPHEMERAL_BITS;
        let cap = self.cfg.ephemeral_retention;
        let ring = self.ephemeral.entry(entity.clone()).or_default();
        let cursor = match ring.back() {
            Some(last) if last.cursor > base => last.cursor + 1,
            _ => base + 1,
        };
        if cursor & EPHEMERAL_MASK == 0 {
            return Err(EngineError::TooLarge(
                "too many ephemeral events since the last durable one".into(),
            ));
        }
        ring.push_back(EventRead {
            cursor,
            durable: false,
            at: now,
            data,
        });
        while ring.len() > cap {
            ring.pop_front();
        }
        Ok(cursor)
    }

    /// Events after `after` (a cursor), oldest first.
    pub fn read_events(
        &self,
        entity: &EntityKey,
        after: u64,
        include_ephemeral: bool,
        limit: usize,
    ) -> Result<EventsPage, EngineError> {
        let e = self
            .d
            .entities
            .get(entity)
            .ok_or_else(|| EngineError::NotFound(entity.to_string()))?;
        let first_seq = e.events.front().map_or(e.next_event_seq, |ev| ev.seq);
        let after_seq = after >> EPHEMERAL_BITS;
        let durable = e
            .events
            .iter()
            .skip_while(|ev| ev.seq <= after_seq)
            .map(|ev| EventRead {
                cursor: ev.seq << EPHEMERAL_BITS,
                durable: true,
                at: ev.at,
                data: ev.data.clone(),
            });
        let mut events: Vec<EventRead> = match (include_ephemeral, self.ephemeral.get(entity)) {
            (true, Some(ring)) => {
                let mut all: Vec<EventRead> = durable.collect();
                all.extend(ring.iter().filter(|ev| ev.cursor > after).cloned());
                all.retain(|ev| ev.cursor > after);
                all.sort_by_key(|ev| ev.cursor);
                all
            }
            _ => durable.collect(),
        };
        events.truncate(limit);
        let next = events.last().map_or(after, |ev| ev.cursor);
        if reverse_events() {
            events.reverse();
        }
        Ok(EventsPage {
            events,
            next,
            first_available: first_seq << EPHEMERAL_BITS,
            ended: e.ended.clone(),
        })
    }

    pub fn decide_trim_events(
        &self,
        entity: &EntityKey,
        upto: u64,
    ) -> Result<Plan<()>, EngineError> {
        let e = self
            .d
            .entities
            .get(entity)
            .ok_or_else(|| EngineError::NotFound(entity.to_string()))?;
        let upto_seq = upto >> EPHEMERAL_BITS;
        if e.events.front().is_none_or(|ev| ev.seq > upto_seq) {
            return Ok(Plan::reply(()));
        }
        Ok(Plan::with(
            vec![Record::EventsTrimmed {
                entity: entity.clone(),
                upto: upto_seq,
            }],
            (),
        ))
    }

    pub fn status(&self, entity: &EntityKey) -> Option<EntityStatus> {
        let e = self.d.entities.get(entity)?;
        Some(EntityStatus {
            entity: entity.clone(),
            version: e.version,
            active: e.active,
            leased: self.leases.contains_key(entity),
            inbox_len: e.inbox.len(),
            ended: e.ended.clone(),
            failures: e.failures,
            paused: e.paused.clone(),
        })
    }

    /// A worker hands in the state at the current version (graceful shutdown,
    /// or a deploy) so that the next rehydration replays nothing.
    pub fn decide_snapshot(
        &self,
        now: Millis,
        entity: &EntityKey,
        version: u64,
        blob: StateBlob,
    ) -> Result<Plan<bool>, EngineError> {
        let e = self
            .d
            .entities
            .get(entity)
            .ok_or_else(|| EngineError::NotFound(entity.to_string()))?;
        if version != e.version {
            return Err(EngineError::VersionConflict {
                current: e.version,
                base: version,
            });
        }
        if e.snapshot.as_ref().is_some_and(|s| s.version >= version) || version == 0 {
            return Ok(Plan::reply(false));
        }
        let size = json_len(&blob.state);
        if size > self.cfg.max_state_bytes {
            return Err(EngineError::TooLarge(format!("state is {size} bytes")));
        }
        Ok(Plan::with(
            vec![Record::Snapshotted {
                entity: entity.clone(),
                at: now,
                snapshot: Snapshot {
                    version,
                    schema: blob.schema,
                    state: blob.state,
                },
            }],
            true,
        ))
    }

    pub fn decide_block(
        &self,
        now: Millis,
        entity: &EntityKey,
        reason: String,
    ) -> Result<Plan<()>, EngineError> {
        if !self.d.entities.contains_key(entity) {
            return Err(EngineError::NotFound(entity.to_string()));
        }
        Ok(Plan::with(
            vec![Record::Blocked {
                entity: entity.clone(),
                at: now,
                reason,
            }],
            (),
        ))
    }

    /// The owner of an activation reports it failed. The entity is activated
    /// again after a backoff, or paused once out of retries.
    pub fn decide_fail_activation(
        &self,
        now: Millis,
        entity: &EntityKey,
        token: u64,
        error: String,
    ) -> Result<Plan<()>, EngineError> {
        let e = self
            .d
            .entities
            .get(entity)
            .ok_or_else(|| EngineError::NotFound(entity.to_string()))?;
        if self.leases.get(entity).is_none_or(|l| l.token != token) {
            return Err(EngineError::StaleLease);
        }
        let failures = e.failures + 1;
        let retry_at = (failures < self.cfg.max_activation_failures).then(|| {
            let backoff = self
                .cfg
                .retry_base_ms
                .saturating_mul(1 << (failures - 1).min(16))
                .min(60_000);
            now + backoff
        });
        Ok(Plan::with(
            vec![Record::ActivationFailed {
                entity: entity.clone(),
                at: now,
                error,
                retry_at,
            }],
            (),
        ))
    }

    /// Admin: a paused entity runs again from its last commit.
    pub fn decide_resume(&self, now: Millis, entity: &EntityKey) -> Result<Plan<()>, EngineError> {
        match self.d.entities.get(entity) {
            None => Err(EngineError::NotFound(entity.to_string())),
            Some(e) if e.paused.is_none() => Ok(Plan::reply(())),
            Some(_) => Ok(Plan::with(
                vec![Record::Resumed {
                    entity: entity.clone(),
                    at: now,
                }],
                (),
            )),
        }
    }

    /// Admin: stop activating an entity until it is resumed; its owner loses
    /// the lease (its next commit is refused).
    pub fn decide_pause(
        &self,
        now: Millis,
        entity: &EntityKey,
        reason: String,
    ) -> Result<Plan<()>, EngineError> {
        match self.d.entities.get(entity) {
            None => Err(EngineError::NotFound(entity.to_string())),
            Some(e) if e.paused.is_some() || e.ended.is_some() => Ok(Plan::reply(())),
            Some(_) => Ok(Plan::with(
                vec![Record::PausedByAdmin {
                    entity: entity.clone(),
                    at: now,
                    reason,
                }],
                (),
            )),
        }
    }

    pub fn decide_unblock(&self, now: Millis, entity: &EntityKey) -> Result<Plan<()>, EngineError> {
        match self.d.entities.get(entity) {
            None => Err(EngineError::NotFound(entity.to_string())),
            Some(e) if e.blocked.is_none() => Ok(Plan::reply(())),
            Some(_) => Ok(Plan::with(
                vec![Record::Unblocked {
                    entity: entity.clone(),
                    at: now,
                }],
                (),
            )),
        }
    }

    // ------------------------------------------------------------------
    // Effects
    // ------------------------------------------------------------------

    pub fn poll_effect(
        &mut self,
        now: Millis,
        worker: &str,
        types: &[String],
    ) -> Option<EffectTask> {
        let (ready_at, id) = self
            .effect_queue
            .iter()
            .take_while(|(at, _)| *at <= now)
            .find(|(_, id)| type_matches(types, &self.d.effects[id].entity.ty))
            .cloned()?;
        Some(self.claim_effect(now, worker, ready_at, id))
    }

    /// Claim, for the worker that committed them, the effects a commit just
    /// scheduled (`<entity>/<version>/<i>`), as `poll_effect` would hand them
    /// to it: nothing about them becomes durable, so a worker that never
    /// completes one loses it at its deadline and the effect is retried.
    pub fn claim_committed_effects(
        &mut self,
        now: Millis,
        worker: &str,
        types: &[String],
        entity: &EntityKey,
        version: u64,
        count: usize,
    ) -> Vec<EffectTask> {
        let mut claimed = Vec::new();
        for i in 0..count {
            let id = format!("{entity}/{version}/{i}");
            let Some(fx) = self.d.effects.get(&id) else {
                continue;
            };
            let ready_at = fx.ready_at;
            if ready_at > now
                || !type_matches(types, &entity.ty)
                || !self.effect_queue.contains(&(ready_at, id.clone()))
            {
                continue;
            }
            claimed.push(self.claim_effect(now, worker, ready_at, id));
        }
        claimed
    }

    fn claim_effect(
        &mut self,
        now: Millis,
        worker: &str,
        ready_at: Millis,
        id: String,
    ) -> EffectTask {
        self.effect_queue.remove(&(ready_at, id.clone()));
        let fx = &self.d.effects[&id];
        let attempt = fx.failures + 1;
        let deadline = now + fx.spec.timeout_ms;
        self.in_flight.insert(
            id.clone(),
            InFlight {
                attempt,
                worker: worker.to_string(),
                deadline,
            },
        );
        EffectTask {
            effect_id: id,
            entity: fx.entity.clone(),
            name: fx.spec.name.clone(),
            input: fx.spec.input.clone(),
            attempt,
            deadline,
        }
    }

    /// The entity an outstanding effect belongs to.
    pub fn effect_entity(&self, effect_id: &str) -> Option<EntityKey> {
        self.d.effects.get(effect_id).map(|fx| fx.entity.clone())
    }

    /// Lease `entity` to `worker` if an effect result just made it ready and
    /// nobody holds it: the eager path of `complete_effect`. Otherwise the
    /// item waits for whoever leases the entity, as always.
    pub fn activate_entity(
        &mut self,
        now: Millis,
        worker: &str,
        types: &[String],
        entity: &EntityKey,
    ) -> Option<Activation> {
        self.expire_leases(now);
        if !type_matches(types, &entity.ty)
            || self.leases.contains_key(entity)
            || !self.eligible(entity)
            || self
                .d
                .entities
                .get(entity)
                .is_none_or(|e| e.inbox.is_empty())
        {
            return None;
        }
        if self.in_ready.remove(entity) {
            self.ready.retain(|k| k != entity);
        }
        Some(self.grant(now, worker, entity.clone(), false, None))
    }

    pub fn heartbeat_effect(&mut self, now: Millis, effect_id: &str, attempt: u32) -> bool {
        let Some(fx) = self.d.effects.get(effect_id) else {
            return false;
        };
        let timeout = fx.spec.timeout_ms;
        match self.in_flight.get_mut(effect_id) {
            Some(f) if f.attempt == attempt => {
                f.deadline = now + timeout;
                true
            }
            _ => false,
        }
    }

    fn failure_record(&self, now: Millis, fx: &Effect, error: String, retryable: bool) -> Record {
        let failures = fx.failures + 1;
        let next_ready_at = (retryable && failures < fx.spec.retry.max_attempts)
            .then(|| now + fx.spec.retry.backoff(failures));
        Record::EffectFailed {
            effect_id: fx.id.clone(),
            at: now,
            error,
            next_ready_at,
        }
    }

    /// The first completion wins. A success from any attempt is accepted (the
    /// work is done); a failure only from the attempt in flight, so a late
    /// failure of a timed-out attempt is not counted twice.
    pub fn decide_complete_effect(
        &self,
        now: Millis,
        effect_id: &str,
        attempt: u32,
        result: EffectResult,
    ) -> Plan<bool> {
        let Some(fx) = self.d.effects.get(effect_id) else {
            return Plan::reply(false);
        };
        match result {
            EffectResult::Ok { output } => Plan::with(
                vec![Record::EffectCompleted {
                    effect_id: effect_id.to_string(),
                    at: now,
                    output,
                }],
                true,
            ),
            EffectResult::Err { error, retryable } => {
                if self.in_flight.get(effect_id).map(|f| f.attempt) != Some(attempt) {
                    return Plan::reply(false);
                }
                Plan::with(vec![self.failure_record(now, fx, error, retryable)], true)
            }
        }
    }

    // ------------------------------------------------------------------
    // Time
    // ------------------------------------------------------------------

    /// Fire due timers and time out effects whose deadline passed.
    pub fn decide_tick(&self, now: Millis) -> Plan<()> {
        let mut records = Vec::new();
        for (fire_at, entity, key) in &self.timer_index {
            if *fire_at > now + early_timers_ms() {
                break;
            }
            if key == EXPIRE_TIMER {
                records.push(Record::Expired {
                    entity: entity.clone(),
                    at: now,
                });
                continue;
            }
            records.push(Record::TimerFired {
                entity: entity.clone(),
                key: key.clone(),
                at: now,
            });
        }
        for (id, f) in &self.in_flight {
            if f.deadline <= now {
                let fx = &self.d.effects[id];
                records.push(self.failure_record(
                    now,
                    fx,
                    format!(
                        "timed out after {} ms (attempt {})",
                        fx.spec.timeout_ms, f.attempt
                    ),
                    true,
                ));
            }
        }
        Plan::with(records, ())
    }

    /// What a node's `/metrics` shows of the engine at `now`.
    pub fn gauges(&self, now: Millis) -> Gauges {
        let due: Vec<Millis> = self
            .timer_index
            .iter()
            .take_while(|(at, _, _)| *at <= now)
            .map(|(at, _, _)| *at)
            .collect();
        Gauges {
            entities: self.d.entities.len(),
            evicted: self.evicted.len(),
            leases: self.leases.len(),
            hosted_leases: self.leases.values().filter(|l| l.hosted).count(),
            ready: self.ready.len(),
            inbox_items: self.d.entities.values().map(|e| e.inbox.len()).sum(),
            timers_in_memory: self.timer_index.len(),
            timers_due: due.len(),
            oldest_due_late_ms: due.first().map_or(0, |at| now.saturating_sub(*at)),
            effects_in_flight: self.in_flight.len(),
            effects_queued: self.effect_queue.len(),
            pending_updates: self
                .d
                .entities
                .values()
                .flat_map(|e| e.updates.values())
                .filter(|u| matches!(u.status, UpdateStatus::Pending))
                .count(),
            epoch: self.d.epoch,
        }
    }

    /// The earliest time something becomes due, for the shell's timer.
    pub fn next_due(&self) -> Option<Millis> {
        let timers = self.timer_index.first().map(|(at, _, _)| *at);
        let effects = self.effect_queue.first().map(|(at, _)| *at);
        let deadlines = self.in_flight.values().map(|f| f.deadline).min();
        let leases = self.leases.values().map(|l| l.expires_at).min();
        [timers, effects, deadlines, leases]
            .into_iter()
            .flatten()
            .min()
    }

    // ------------------------------------------------------------------
    // Apply
    // ------------------------------------------------------------------

    fn journal(&mut self, key: &EntityKey, at: Millis, event: &str, detail: Json) {
        let cap = self.cfg.journal_cap;
        let e = self
            .d
            .entities
            .get_mut(key)
            .expect("journal on a known entity");
        e.journal.push_back(JournalEntry {
            at,
            version: e.version,
            event: event.into(),
            detail,
        });
        while e.journal.len() > cap {
            e.journal.pop_front();
        }
    }

    fn push_item(&mut self, key: &EntityKey, action: Action, source: Source) -> u64 {
        let e = self
            .d
            .entities
            .entry(key.clone())
            .or_insert_with(|| Entity::new(key.clone()));
        let seq = e.next_seq;
        e.next_seq += 1;
        e.inbox.push_back(Item {
            seq,
            action,
            update_id: None,
            source,
        });
        self.mark_ready(key);
        seq
    }

    /// Keep the result with its entity: each entity holds its own last
    /// `update_retention`, so another entity's Updates never push it out.
    fn finish_update(
        &mut self,
        entity: &EntityKey,
        update_id: &str,
        outcome: UpdateOutcome,
        version: u64,
        at: Millis,
    ) {
        let Some(e) = self.d.entities.get_mut(entity) else {
            return;
        };
        let Some(u) = e.updates.get_mut(update_id) else {
            return;
        };
        u.status = UpdateStatus::Done { outcome, version };
        u.done_at = at;
        e.done_updates.push_back(update_id.to_string());
        while e.done_updates.len() > self.cfg.update_retention {
            if let Some(old) = e.done_updates.pop_front() {
                e.updates.remove(&old);
            }
        }
    }

    /// Keep a pending timer in memory, unless timers are paged and it sits
    /// past the window (the store keeps it); then cap the window, the latest
    /// ones going back to the store only.
    fn add_timer(&mut self, t: Timer) {
        if self
            .d
            .timers_beyond
            .as_ref()
            .is_some_and(|beyond| t.pos() >= *beyond)
        {
            return;
        }
        self.timer_index
            .insert((t.fire_at, t.entity.clone(), t.key.clone()));
        self.d.timers.insert((t.entity.clone(), t.key.clone()), t);
        let Some(window) = self.cfg.timer_window else {
            return;
        };
        while self.timer_index.len() > window.max(1) {
            let (fire_at, entity, key) = self.timer_index.pop_last().expect("over the window");
            self.d.timers.remove(&(entity.clone(), key.clone()));
            let dropped = TimerPos {
                fire_at,
                entity,
                key,
            };
            if self.d.timers_beyond.as_ref().is_none_or(|b| dropped < *b) {
                self.d.timers_beyond = Some(dropped);
            }
        }
    }

    /// Paged timers: the in-memory ones are all fired and the store holds
    /// more. Read the next page from `beyond` (the store's
    /// `timers_from(beyond, limit)`), then `decide_timer_page`.
    pub fn timer_page_wanted(&self) -> Option<(TimerPos, usize)> {
        let window = self.cfg.timer_window?;
        if !self.timer_index.is_empty() {
            return None;
        }
        let beyond = self.d.timers_beyond.clone()?;
        Some((beyond, window.max(1) + 1))
    }

    /// The record that brings the next page of timers into memory: `rows`
    /// are the store's timers from the wanted position on, in firing order,
    /// one more than the window when the store holds more.
    pub fn decide_timer_page(&self, mut rows: Vec<Timer>) -> Plan<()> {
        let window = self.cfg.timer_window.unwrap_or(usize::MAX).max(1);
        let beyond = if rows.len() > window {
            let next = rows[window].pos();
            rows.truncate(window);
            Some(next)
        } else {
            None
        };
        Plan::with(
            vec![Record::TimersPaged {
                timers: rows,
                beyond,
            }],
            (),
        )
    }

    fn remove_timer(&mut self, entity: &EntityKey, key: &str) -> Option<Timer> {
        let t = self.d.timers.remove(&(entity.clone(), key.to_string()))?;
        self.timer_index
            .remove(&(t.fire_at, t.entity.clone(), t.key.clone()));
        Some(t)
    }

    /// The image a checkpoint at the current position writes. `by_entity`:
    /// the store keeps one row per entity; the changed set starts over.
    pub fn checkpoint_image(&mut self, by_entity: bool) -> CheckpointImage {
        if !by_entity {
            return CheckpointImage::Full(self.d.clone());
        }
        let changed: Vec<(EntityKey, Entity)> = match self.dirty.replace(BTreeSet::new()) {
            None => self.d.entities.iter().map(|(k, e)| (k.clone(), e.clone())).collect(),
            Some(keys) => keys
                .into_iter()
                .filter_map(|k| self.d.entities.get(&k).map(|e| (k, e.clone())))
                .collect(),
        };
        self.unwritten.extend(changed.iter().map(|(k, _)| k.clone()));
        let meta = Durable {
            epoch: self.d.epoch,
            entities: BTreeMap::new(),
            effects: self.d.effects.clone(),
            timers: self.d.timers.clone(),
            timers_beyond: self.d.timers_beyond.clone(),
            updates: self.d.updates.clone(),
            done_updates: self.d.done_updates.clone(),
            outbox: self.d.outbox.clone(),
            builds: self.d.builds.clone(),
            deployments: self.d.deployments.clone(),
        };
        let deleted = std::mem::take(&mut self.deleted).into_iter().collect();
        CheckpointImage::ByEntity {
            meta,
            changed,
            deleted,
        }
    }

    /// The rows of the last checkpoint image are in the store: its entities
    /// may be evicted now.
    pub fn checkpoint_written(&mut self) {
        self.unwritten.clear();
        self.evict_wants_checkpoint = false;
    }

    /// The recovered image matches the store's rows but for the entities the
    /// replayed records changed: the first checkpoint writes only those.
    pub fn assume_written_except(&mut self, changed: BTreeSet<EntityKey>) {
        self.dirty = Some(changed);
    }

    // ------------------------------------------------------------------
    // Entities on demand (`Config::evict_idle_ms`)
    // ------------------------------------------------------------------

    /// The keys among `keys` that memory dropped: load their rows and
    /// `install` them before running a command on them.
    pub fn evicted_among<'a>(&self, keys: impl IntoIterator<Item = &'a EntityKey>) -> Vec<EntityKey> {
        let mut out: Vec<EntityKey> = keys
            .into_iter()
            .filter(|k| self.evicted.contains(*k))
            .cloned()
            .collect();
        out.sort();
        out.dedup();
        out
    }

    /// The evicted entities whose timers are due at `now`: load them before a tick.
    pub fn due_evicted(&self, now: Millis) -> Vec<EntityKey> {
        let due = self
            .timer_index
            .iter()
            .take_while(|(at, _, _)| *at <= now + early_timers_ms())
            .map(|(_, k, _)| k);
        self.evicted_among(due)
    }

    /// The evicted entities a record would change (none, for a record a
    /// command planned after loading what it needs).
    pub fn touches_evicted(&self, record: &Record) -> Vec<EntityKey> {
        if self.evicted.is_empty() {
            return Vec::new();
        }
        self.evicted_among(&self.touched(record))
    }

    /// Recovery on demand: these entities have a row but stay out of memory.
    pub fn set_evicted(&mut self, keys: Vec<EntityKey>) {
        for k in keys {
            debug_assert!(!self.d.entities.contains_key(&k));
            self.evicted.insert(k);
        }
    }

    /// Idle entities wait for their row: checkpoint now rather than when the
    /// log is long enough.
    pub fn wants_checkpoint_to_evict(&self) -> bool {
        self.evict_wants_checkpoint && self.unwritten.is_empty()
    }

    pub fn evict_gen(&self) -> u64 {
        self.evict_gen
    }

    pub fn evicted_count(&self) -> usize {
        self.evicted.len()
    }

    /// Put loaded rows back in memory. Only rows of entities still evicted
    /// go in: a row loaded while an entity was back in memory is stale.
    pub fn install(&mut self, rows: Vec<Entity>) -> usize {
        let mut n = 0;
        for e in rows {
            let key = e.key.clone();
            if !self.evicted.remove(&key) {
                continue;
            }
            self.d.entities.insert(key.clone(), e);
            self.recent.insert(key.clone());
            self.mark_ready(&key);
            n += 1;
        }
        n
    }

    /// Drop from memory the entities that have nothing to run, whose row is
    /// in the store, and that nothing touched since the last sweep. Sweeps
    /// at most every `evict_idle_ms`; returns how many it dropped.
    pub fn evict_idle(&mut self, now: Millis) -> usize {
        let Some(idle) = self.cfg.evict_idle_ms else {
            return 0;
        };
        let Some(dirty) = &self.dirty else {
            return 0; // no checkpoint by entity since the start
        };
        if now < self.last_sweep + idle {
            return 0;
        }
        self.last_sweep = now;
        let busy: BTreeSet<&EntityKey> = self
            .d
            .effects
            .values()
            .map(|fx| &fx.entity)
            .chain(self.leases.keys())
            .chain(self.in_ready.iter())
            .chain(self.recent.iter())
            .collect();
        let idle = |k: &EntityKey, e: &Entity| !busy.contains(k) && !e.live();
        let unwritten = |k: &EntityKey| dirty.contains(k) || self.unwritten.contains(k);
        // Idle but not written yet: wait for a checkpoint.
        let waiting = dirty
            .iter()
            .chain(self.unwritten.iter())
            .any(|k| self.d.entities.get(k).is_some_and(|e| idle(k, e)));
        let idle_keys: Vec<EntityKey> = self
            .d
            .entities
            .iter()
            .filter(|(k, e)| idle(k, e) && !unwritten(k))
            .map(|(k, _)| k.clone())
            .collect();
        self.evict_wants_checkpoint = waiting;
        for k in &idle_keys {
            self.d.entities.remove(k);
            self.ephemeral.remove(k);
            self.state_bytes.remove(k);
            self.evicted.insert(k.clone());
        }
        if !idle_keys.is_empty() {
            self.evict_gen += 1;
        }
        self.recent.clear();
        idle_keys.len()
    }

    /// The entities `record` changes, for per-entity checkpoints. Read before
    /// applying it (an effect's entity is gone after).
    pub fn touched(&self, record: &Record) -> Vec<EntityKey> {
        match record {
            Record::Epoch { .. }
            | Record::TimersPaged { .. }
            | Record::OutboxDelivered { .. }
            | Record::Builds { .. }
            | Record::WorkersSeen { .. } => vec![],
            Record::Enqueued { entity, .. }
            | Record::PromiseResolved { entity, .. }
            | Record::Terminated { entity, .. }
            | Record::Expired { entity, .. }
            | Record::ActivationFailed { entity, .. }
            | Record::Resumed { entity, .. }
            | Record::PausedByAdmin { entity, .. }
            | Record::EventsTrimmed { entity, .. }
            | Record::Snapshotted { entity, .. }
            | Record::TimerFired { entity, .. }
            | Record::Blocked { entity, .. }
            | Record::Unblocked { entity, .. } => vec![entity.clone()],
            Record::Committed {
                entity, outcome, ..
            } => std::iter::once(entity.clone())
                .chain(outcome.sends.iter().map(|s| s.to.clone()).filter(|to| self.is_local(to)))
                .collect(),
            Record::EffectCompleted { effect_id, .. } | Record::EffectFailed { effect_id, .. } => {
                self.d.effects.get(effect_id).map(|fx| fx.entity.clone()).into_iter().collect()
            }
        }
    }

    pub fn apply(&mut self, record: &Record) {
        if self.dirty.is_some() || self.cfg.evict_idle_ms.is_some() {
            let touched = self.touched(record);
            if self.cfg.evict_idle_ms.is_some() {
                self.recent.extend(touched.iter().cloned());
            }
            if let Some(dirty) = self.dirty.as_mut() {
                dirty.extend(touched);
            }
        }
        match record.clone() {
            Record::Epoch { epoch } => {
                assert!(epoch > self.d.epoch, "epochs only grow");
                self.d.epoch = epoch;
                self.token_counter = 0;
                self.leases.clear();
            }
            Record::Enqueued {
                entity,
                at,
                item,
                dedup_key,
            } => {
                let (cap, retention) = (self.cfg.dedup_cap, self.cfg.idempotency_retention_ms);
                let e = self
                    .d
                    .entities
                    .entry(entity.clone())
                    .or_insert_with(|| Entity::new(entity.clone()));
                assert_eq!(item.seq, e.next_seq, "enqueued seq must be the next one");
                e.next_seq += 1;
                // Keys and results past the retention go, by the record's
                // time, so a replay keeps the same ones.
                while let Some(old) = e.dedup_order.front() {
                    let stale = e.dedup.get(old).is_none_or(|d| d.at + retention <= at);
                    if !stale && e.dedup_order.len() < cap {
                        break;
                    }
                    let old = e.dedup_order.pop_front().unwrap();
                    if e.dedup.get(&old).is_none_or(|d| d.at + retention <= at)
                        || e.dedup_order.len() >= cap
                    {
                        e.dedup.remove(&old);
                    }
                }
                prune_updates(e, at, retention);
                if let Some(k) = dedup_key {
                    if e.dedup.insert(k.clone(), Dedup { seq: item.seq, at }).is_some() {
                        e.dedup_order.retain(|o| o != &k);
                    }
                    e.dedup_order.push_back(k);
                }
                if let Some(id) = &item.update_id {
                    if e.updates.remove(id).is_some() {
                        e.done_updates.retain(|d| d != id); // an expired one, asked again
                    }
                    e.updates.insert(
                        id.clone(),
                        UpdateRecord {
                            entity: entity.clone(),
                            seq: item.seq,
                            status: UpdateStatus::Pending,
                            done_at: 0,
                        },
                    );
                }
                let detail = json!({ "seq": item.seq, "action": item.action.ty, "update_id": item.update_id });
                self.d
                    .entities
                    .get_mut(&entity)
                    .unwrap()
                    .inbox
                    .push_back(item);
                self.journal(&entity, at, "enqueued", detail);
                self.mark_ready(&entity);
            }
            Record::PromiseResolved { entity, at, name, item } => {
                let e = self.d.entities.get_mut(&entity).expect("known entity");
                assert_eq!(item.seq, e.next_seq, "enqueued seq must be the next one");
                e.next_seq += 1;
                if let Some(p) = e.promises.get_mut(&name) {
                    p.resolved = Some(PromiseResolution { at, seq: item.seq });
                }
                let detail = json!({ "seq": item.seq, "promise": name });
                e.inbox.push_back(item);
                self.journal(&entity, at, "promise_resolved", detail);
                self.mark_ready(&entity);
            }
            Record::Committed {
                entity,
                at,
                token,
                version,
                through_seq,
                outcome,
                outcome_hash,
                snapshot,
                patch,
                hosted,
                expire_at,
                build,
            } => {
                if let Some(at) = expire_at {
                    self.add_timer(expire_timer(&entity, at));
                }
                if hosted {
                    self.apply_hosted_commit(
                        entity,
                        at,
                        token,
                        version,
                        through_seq,
                        outcome,
                        snapshot,
                        patch,
                        build,
                    )
                } else {
                    self.apply_commit(
                        entity,
                        at,
                        token,
                        version,
                        through_seq,
                        outcome,
                        outcome_hash,
                        snapshot,
                    )
                }
            }
            Record::Expired { entity, .. } => self.expire(&entity),
            Record::ActivationFailed {
                entity,
                at,
                error,
                retry_at,
            } => {
                self.leases.remove(&entity);
                let e = self.d.entities.get_mut(&entity).expect("known entity");
                e.failures += 1;
                let failures = e.failures;
                match retry_at {
                    Some(fire_at) => {
                        e.retry_wait = true;
                        self.add_timer(Timer {
                            entity: entity.clone(),
                            key: RETRY_TIMER.into(),
                            fire_at,
                            action: Action {
                                ty: RETRY_TIMER.into(),
                                payload: Json::Null,
                            },
                        });
                    }
                    None => {
                        e.paused = Some(Paused {
                            at,
                            failures,
                            error: error.clone(),
                        })
                    }
                }
                let detail = json!({ "error": error, "failures": failures, "retry_at": retry_at });
                self.journal(&entity, at, "activation_failed", detail);
            }
            Record::Resumed { entity, at } => {
                let e = self.d.entities.get_mut(&entity).expect("known entity");
                e.paused = None;
                e.failures = 0;
                e.retry_wait = false;
                self.journal(&entity, at, "resumed", Json::Null);
                self.mark_ready(&entity);
            }
            Record::PausedByAdmin { entity, at, reason } => {
                self.leases.remove(&entity);
                let e = self.d.entities.get_mut(&entity).expect("known entity");
                e.paused = Some(Paused {
                    at,
                    failures: e.failures,
                    error: reason.clone(),
                });
                self.journal(&entity, at, "paused", json!({ "reason": reason }));
            }
            Record::Terminated {
                entity,
                at,
                reason,
                expire_at,
            } => {
                if let Some(at) = expire_at {
                    self.add_timer(expire_timer(&entity, at));
                }
                let version = self.d.entities[&entity].version;
                self.end(
                    &entity,
                    Ended {
                        status: EndStatus::Terminated,
                        output: json!({ "reason": reason }),
                        at,
                        version,
                    },
                );
                self.journal(&entity, at, "terminated", json!({ "reason": reason }));
            }
            Record::EventsTrimmed { entity, upto } => {
                let e = self
                    .d
                    .entities
                    .get_mut(&entity)
                    .expect("trim on a known entity");
                while e.events.front().is_some_and(|ev| ev.seq <= upto) {
                    e.events.pop_front();
                }
            }
            Record::Snapshotted {
                entity,
                at,
                snapshot,
            } => {
                let e = self
                    .d
                    .entities
                    .get_mut(&entity)
                    .expect("snapshot of a known entity");
                assert_eq!(snapshot.version, e.version);
                e.log.clear();
                e.log_bytes = 0;
                e.snapshot = Some(snapshot);
                self.journal(&entity, at, "snapshot", Json::Null);
            }
            Record::EffectCompleted {
                effect_id,
                at,
                output,
            } => {
                let fx = self
                    .d
                    .effects
                    .remove(&effect_id)
                    .expect("completed effect exists");
                self.effect_queue.remove(&(fx.ready_at, effect_id.clone()));
                self.in_flight.remove(&effect_id);
                self.journal(
                    &fx.entity,
                    at,
                    "effect_ok",
                    json!({ "effect_id": effect_id }),
                );
                if let Some(ty) = fx.spec.on_ok {
                    self.push_item(
                        &fx.entity,
                        Action {
                            ty,
                            payload: output,
                        },
                        Source::Effect { effect_id },
                    );
                }
            }
            Record::EffectFailed {
                effect_id,
                at,
                error,
                next_ready_at,
            } => {
                let mut fx = self
                    .d
                    .effects
                    .remove(&effect_id)
                    .expect("failed effect exists");
                self.effect_queue.remove(&(fx.ready_at, effect_id.clone()));
                self.in_flight.remove(&effect_id);
                fx.failures += 1;
                fx.last_error = Some(error.clone());
                let entity = fx.entity.clone();
                match next_ready_at {
                    Some(ready_at) => {
                        self.journal(
                            &entity,
                            at,
                            "effect_retry",
                            json!({ "effect_id": effect_id, "error": error, "failures": fx.failures, "ready_at": ready_at }),
                        );
                        fx.ready_at = ready_at;
                        self.effect_queue.insert((ready_at, effect_id.clone()));
                        self.d.effects.insert(effect_id, fx);
                    }
                    None => {
                        self.journal(
                            &entity,
                            at,
                            "effect_failed",
                            json!({ "effect_id": effect_id, "error": error, "failures": fx.failures }),
                        );
                        if let Some(ty) = fx.spec.on_err {
                            let payload = json!({
                                "error": error,
                                "attempts": fx.failures,
                                "input": fx.spec.input,
                            });
                            self.push_item(
                                &entity,
                                Action { ty, payload },
                                Source::Effect { effect_id },
                            );
                        }
                    }
                }
            }
            Record::TimerFired { entity, key, at } => {
                let t = self
                    .remove_timer(&entity, &key)
                    .expect("fired timer exists");
                assert!(at >= t.fire_at, "a timer never fires early");
                self.journal(&entity, at, "timer_fired", json!({ "key": key }));
                if key == RETRY_TIMER {
                    if let Some(e) = self.d.entities.get_mut(&entity) {
                        e.retry_wait = false;
                    }
                    self.mark_ready(&entity);
                } else {
                    self.push_item(&entity, t.action, Source::Timer { key });
                }
            }
            Record::TimersPaged { timers, beyond } => {
                self.d.timers_beyond = None;
                for t in timers {
                    self.timer_index
                        .insert((t.fire_at, t.entity.clone(), t.key.clone()));
                    self.d.timers.insert((t.entity.clone(), t.key.clone()), t);
                }
                self.d.timers_beyond = beyond;
            }
            Record::Blocked { entity, at, reason } => {
                self.leases.remove(&entity);
                self.d.entities.get_mut(&entity).unwrap().blocked = Some(reason.clone());
                self.journal(&entity, at, "blocked", json!({ "reason": reason }));
            }
            Record::Builds { builds, retire } => {
                self.d.builds = builds;
                if !retire.is_empty() {
                    let pinned: Vec<EntityKey> = self
                        .d
                        .entities
                        .values()
                        .filter(|e| e.pinned_build.as_ref().is_some_and(|b| retire.contains(b)))
                        .map(|e| e.key.clone())
                        .collect();
                    for k in pinned {
                        if let Some(e) = self.d.entities.get_mut(&k) {
                            e.pinned_build = None;
                        }
                    }
                }
                // The targets moved: every parked entity is routed again.
                let parked: Vec<EntityKey> =
                    std::mem::take(&mut self.parked).into_values().flatten().collect();
                for k in parked {
                    self.mark_ready(&k);
                }
            }
            Record::WorkersSeen { seen } => {
                for (deployment, at) in seen {
                    let t = self.d.deployments.entry(deployment).or_insert(at);
                    *t = (*t).max(at);
                }
            }
            Record::OutboxDelivered { ids } => {
                for id in ids {
                    self.d.outbox.remove(&id);
                }
            }
            Record::Unblocked { entity, at } => {
                self.d.entities.get_mut(&entity).unwrap().blocked = None;
                self.journal(&entity, at, "unblocked", Json::Null);
                self.mark_ready(&entity);
            }
        }
    }

    /// The entity takes no input any more: its owner loses the lease, and the
    /// updates still pending fail, so that no caller waits forever.
    fn end(&mut self, entity: &EntityKey, ended: Ended) {
        self.leases.remove(entity);
        let e = self
            .d
            .entities
            .get_mut(entity)
            .expect("end of a known entity");
        e.active = false;
        let pending: Vec<String> = e.inbox.iter().filter_map(|i| i.update_id.clone()).collect();
        let error = format!("entity ended: {:?}", ended.status).to_lowercase();
        let (version, at) = (ended.version, ended.at);
        e.ended = Some(ended);
        for id in pending {
            let pending = self.d.entities[entity]
                .updates
                .get(&id)
                .is_some_and(|u| matches!(u.status, UpdateStatus::Pending));
            if pending {
                self.finish_update(
                    entity,
                    &id,
                    UpdateOutcome::Err {
                        error: error.clone(),
                    },
                    version,
                    at,
                );
            }
        }
        self.ephemeral.remove(entity);
    }

    #[allow(clippy::too_many_arguments)]
    fn apply_hosted_commit(
        &mut self,
        entity: EntityKey,
        at: Millis,
        token: u64,
        version: u64,
        through_seq: u64,
        outcome: Outcome,
        snapshot: Option<Snapshot>,
        patch: Option<StatePatch>,
        build: Option<String>,
    ) {
        let retention = self.cfg.event_retention;
        let e = self
            .d
            .entities
            .get_mut(&entity)
            .expect("commit on a known entity");
        assert_eq!(version, e.version + 1, "versions are consecutive");
        let mut consumed = Vec::new();
        while e.inbox.front().is_some_and(|i| i.seq <= through_seq) {
            consumed.push(e.inbox.pop_front().unwrap().action.ty);
        }
        e.version = version;
        e.last_commit_token = Some(token);
        e.failures = 0;
        let full_state = snapshot.is_some();
        if let Some(s) = snapshot {
            e.snapshot = Some(s);
            e.log.clear();
            e.log_bytes = 0;
        }
        let mut bytes = None;
        if let Some(patch) = patch {
            // Checked when decided: a recorded patch always applies.
            let s = e.snapshot.as_mut().expect("a patch applies to a stored state");
            let known = match self.state_bytes.get(&entity) {
                Some((at, len)) if *at == s.version => Some(*len),
                _ => None,
            };
            let change = known.and_then(|len| {
                let change = patch.size_change(&s.state, len).ok().flatten()?;
                usize::try_from(len as i64 + change).ok()
            });
            patch
                .apply(&mut s.state)
                .expect("a recorded state patch applies");
            s.version = version;
            s.schema = patch.schema;
            bytes = Some(change.unwrap_or_else(|| json_len(&s.state)));
        } else if full_state {
            bytes = e.snapshot.as_ref().map(|s| json_len(&s.state));
        }
        if let Some(len) = bytes {
            self.state_bytes.insert(entity.clone(), (version, len));
        }
        for data in outcome.events.iter().cloned() {
            let seq = e.next_event_seq;
            e.next_event_seq += 1;
            e.events.push_back(StoredEvent { seq, at, data });
        }
        while e.events.len() > retention {
            e.events.pop_front();
        }
        if let Some(active) = outcome.active {
            e.active = active;
        }
        // A turn in flight stays on its build; an idle entity follows the
        // routing again. `pin` overrides (a suspended turn, a handover).
        match outcome.pin.or(outcome.active) {
            Some(true) => e.pinned_build = build,
            Some(false) => e.pinned_build = None,
            None => {}
        }
        for name in &outcome.promises {
            e.promises.entry(name.clone()).or_insert(Promise { opened_at: at, resolved: None });
        }
        if !outcome.events.is_empty() {
            // Ephemeral events before the new durable ones are superseded.
            let floor = (e.next_event_seq - 1) << EPHEMERAL_BITS;
            if let Some(ring) = self.ephemeral.get_mut(&entity) {
                ring.retain(|ev| ev.cursor > floor);
            }
        }
        let detail = json!({
            "hosted": true,
            "consumed": consumed,
            "events": outcome.events.len(),
            "effects": outcome.effects.iter().map(|f| &f.name).collect::<Vec<_>>(),
            "timers": outcome.timers.iter().map(|t| &t.key).collect::<Vec<_>>(),
            "sends": outcome.sends.len(),
            "end": outcome.end.as_ref().map(|x| x.status),
        });
        self.journal(&entity, at, "committed", detail);
        let end = outcome.end.clone();
        self.apply_outputs(&entity, at, version, outcome);
        if let Some(spec) = end {
            self.end(
                &entity,
                Ended {
                    status: spec.status,
                    output: spec.output,
                    at,
                    version,
                },
            );
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn apply_commit(
        &mut self,
        entity: EntityKey,
        at: Millis,
        token: u64,
        version: u64,
        through_seq: u64,
        outcome: Outcome,
        outcome_hash: String,
        snapshot: Option<Snapshot>,
    ) {
        self.leases.remove(&entity);
        let e = self
            .d
            .entities
            .get_mut(&entity)
            .expect("commit on a known entity");
        assert_eq!(version, e.version + 1, "versions are consecutive");
        let mut items = Vec::new();
        while e.inbox.front().is_some_and(|i| i.seq <= through_seq) {
            items.push(e.inbox.pop_front().unwrap());
        }
        assert!(!items.is_empty(), "a commit consumes at least one item");
        e.version = version;
        e.last_commit_token = Some(token);
        e.failures = 0;
        match snapshot {
            Some(s) => {
                e.snapshot = Some(s);
                e.log.clear();
                e.log_bytes = 0;
            }
            None => {
                e.log_bytes += serde_json::to_vec(&items).map_or(0, |v| v.len() as u64);
                e.log.push(LogEntry {
                    version,
                    items: items.clone(),
                    outcome_hash,
                });
            }
        }
        let detail = json!({
            "items": items.iter().map(|i| &i.action.ty).collect::<Vec<_>>(),
            "effects": outcome.effects.iter().map(|f| &f.name).collect::<Vec<_>>(),
            "timers": outcome.timers.iter().map(|t| &t.key).collect::<Vec<_>>(),
            "sends": outcome.sends.len(),
            "rejected": outcome.rejected,
        });
        self.journal(&entity, at, "committed", detail);
        self.apply_outputs(&entity, at, version, outcome);
        self.mark_ready(&entity);
    }

    /// Effects, timers, sends and update results of a commit.
    fn apply_outputs(&mut self, entity: &EntityKey, at: Millis, version: u64, outcome: Outcome) {
        let entity = entity.clone();
        for (i, spec) in outcome.effects.into_iter().enumerate() {
            let id = format!("{entity}/{version}/{i}");
            self.effect_queue.insert((at, id.clone()));
            self.d.effects.insert(
                id.clone(),
                Effect {
                    id,
                    entity: entity.clone(),
                    spec,
                    failures: 0,
                    ready_at: at,
                    last_error: None,
                },
            );
        }
        for key in outcome.cancel_timers {
            self.remove_timer(&entity, &key);
        }
        for t in outcome.timers {
            self.remove_timer(&entity, &t.key);
            self.add_timer(Timer {
                entity: entity.clone(),
                key: t.key,
                fire_at: at + t.after_ms,
                action: t.action,
            });
        }
        for (i, s) in outcome.sends.into_iter().enumerate() {
            if !self.is_local(&s.to) {
                let id = format!("{entity}/{version}/s{i}");
                let send = OutboxSend {
                    id: id.clone(),
                    from: entity.clone(),
                    to: s.to,
                    action: s.action,
                };
                self.d.outbox.insert(id, send);
                continue;
            }
            self.push_item(
                &s.to,
                s.action,
                Source::Entity {
                    from: entity.clone(),
                },
            );
        }
        for r in outcome.update_results {
            self.finish_update(&entity, &r.update_id, r.outcome, version, at);
        }
    }

    // ------------------------------------------------------------------
    // Reads
    // ------------------------------------------------------------------

    pub fn entity_view(&self, key: &EntityKey) -> Option<EntityView> {
        let e = self.d.entities.get(key)?;
        Some(EntityView {
            entity: key.clone(),
            version: e.version,
            inbox: e.inbox.iter().cloned().collect(),
            snapshot: e.snapshot.clone(),
            log_len: e.log.len(),
            blocked: e.blocked.clone(),
            leased: self.leases.contains_key(key),
            effects: self
                .d
                .effects
                .values()
                .filter(|f| &f.entity == key)
                .cloned()
                .collect(),
            timers: self
                .d
                .timers
                .values()
                .filter(|t| &t.entity == key)
                .cloned()
                .collect(),
        })
    }

    pub fn journal_of(&self, key: &EntityKey) -> Vec<JournalEntry> {
        self.d
            .entities
            .get(key)
            .map(|e| e.journal.iter().cloned().collect())
            .unwrap_or_default()
    }

    /// Nothing left to do: every inbox empty, no effect, no timer, no send
    /// waiting for another shard.
    pub fn is_quiescent(&self) -> bool {
        self.d
            .entities
            .values()
            .all(|e| e.inbox.is_empty() || e.blocked.is_some())
            && self.d.effects.is_empty()
            && self.d.timers.is_empty()
            && self.d.timers_beyond.is_none()
            && self.d.outbox.is_empty()
    }

    /// Whether `key` lives in this engine's shard.
    pub fn is_local(&self, key: &EntityKey) -> bool {
        shard_of(key, self.cfg.shards) == self.cfg.shard
    }

    /// Up to `limit` sends waiting for another shard, oldest commit first
    /// (ids order by entity, then version).
    pub fn outbox(&self, limit: usize) -> Vec<OutboxSend> {
        self.d.outbox.values().take(limit).cloned().collect()
    }

    /// Their shard acknowledged these sends: drop them from the outbox.
    pub fn decide_outbox_delivered(&self, ids: Vec<String>) -> Plan<usize> {
        let ids: Vec<String> = ids.into_iter().filter(|id| self.d.outbox.contains_key(id)).collect();
        let n = ids.len();
        if ids.is_empty() {
            return Plan::reply(0);
        }
        Plan::with(vec![Record::OutboxDelivered { ids }], n)
    }

    /// A send from another shard's outbox: enqueued once (its id is the
    /// idempotency key), from its entity.
    pub fn decide_deliver(&self, now: Millis, send: OutboxSend) -> Result<Plan<SendReply>, EngineError> {
        if !self.is_local(&send.to) {
            return Err(EngineError::Invalid(format!("{} is not in shard {}", send.to, self.cfg.shard)));
        }
        let mut plan = self.decide_send(now, &send.to, send.action, Some(send.id))?;
        for r in &mut plan.records {
            if let Record::Enqueued { item, .. } = r {
                item.source = Source::Entity { from: send.from.clone() };
            }
        }
        Ok(plan)
    }
}

/// Drop the finished Updates past the retention, oldest first.
fn prune_updates(e: &mut Entity, at: Millis, retention: Millis) {
    while let Some(id) = e.done_updates.front() {
        if e.updates.get(id).is_some_and(|u| u.done_at + retention > at) {
            break;
        }
        let id = e.done_updates.pop_front().unwrap();
        e.updates.remove(&id);
    }
}

fn update_reply(u: &UpdateRecord) -> UpdateReply {
    match &u.status {
        UpdateStatus::Pending => UpdateReply::Pending { seq: u.seq },
        UpdateStatus::Done { outcome, version } => UpdateReply::Done {
            outcome: outcome.clone(),
            version: *version,
        },
    }
}

fn validate_key(key: &EntityKey) -> Result<(), EngineError> {
    let ok = |s: &str| !s.is_empty() && s.len() <= 256 && !s.contains('/');
    if ok(&key.ty) && !key.id.is_empty() && key.id.len() <= 512 {
        Ok(())
    } else {
        Err(EngineError::Invalid(format!("bad entity key {key}")))
    }
}

fn validate_action(action: &Action) -> Result<(), EngineError> {
    if action.ty.is_empty() {
        return Err(EngineError::Invalid("action type is empty".into()));
    }
    Ok(())
}
