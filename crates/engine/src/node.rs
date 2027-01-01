//! The imperative shell around the engine, in two parts:
//!
//! - `Core`: the engine plus the records not yet durable. A command is
//!   decided and applied at once, its records queued, and its reply *gated*:
//!   it carries the LSN that must be durable before anyone may see it (the
//!   output gate). Reads are gated too, at the last applied record, since
//!   they may show state that is not durable yet. Many commands queue
//!   records while one append is in flight: that is group commit.
//! - `Node`: a `Core` with its `Store`, for callers that persist each
//!   command before the next (tests, the simulation, embedded use).
//!
//! Crash-only: once an append or a checkpoint fails, the core is down for
//! good (its memory may be ahead of the store) and must be rebuilt from the
//! store. It never retries an fsync or an ambiguous commit.
//!
//! Roles: a core recovered from a store is a follower; it applies the
//! records it reads from the store and refuses commands. `lead` makes it the
//! writer: it queues an `Epoch` record, and every reply after that waits for
//! the epoch to be durable. If that append is fenced, another node leads.

use crate::engine::V2Activation;
use crate::partitioned::{EntityLogPage, HotView, V2CommitReply, V2CommitRequest};
use crate::engine::{Config, Engine, EngineError, Plan, UpdateReply};
use crate::model::*;
use crate::store::{Lsn, Recovered, Store, StoreError};
use serde_json::Value as Json;

#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum NodeError {
    #[error(transparent)]
    Rejected(#[from] EngineError),
    #[error("node is down: {0}")]
    Down(String),
    /// This node does not lead; `leader` is the address of the one that
    /// does, when known.
    #[error("not the leader{}", .leader.as_ref().map(|l| format!(" (leader: {l})")).unwrap_or_default())]
    NotLeader { leader: Option<String> },
    /// The command needs entities that memory dropped (`Config::evict_idle_ms`):
    /// load them (`Store::load_entities`, `Engine::install`) and run it again.
    /// Nothing was applied.
    #[error("entities not loaded: {0:?}")]
    NotLoaded(Vec<EntityKey>),
}

/// A reply that may be sent only once the store holds every record up to `lsn`.
#[derive(Debug, Clone, PartialEq)]
pub struct Gated<T> {
    pub lsn: Lsn,
    pub result: Result<T, NodeError>,
}

impl<T> Gated<T> {
    fn now(result: Result<T, NodeError>) -> Self {
        Self { lsn: 0, result }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    Follower,
    Leader,
}

/// A batch of records to append at `first`, `first + 1`, ...
#[derive(Debug)]
pub struct Batch {
    pub first: Lsn,
    pub records: Vec<Record>,
}

impl Batch {
    pub fn last(&self) -> Lsn {
        self.first + self.records.len() as Lsn - 1
    }
}

pub struct Core {
    pub engine: Engine,
    role: Role,
    pending: Vec<Record>,
    /// Last record applied in memory (durable or not).
    applied: Lsn,
    /// Last record handed to an append (in flight or done).
    handed: Lsn,
    /// Last record the store holds.
    durable: Lsn,
    down: Option<String>,
}

impl Core {
    /// `recover` from `Store::recover_live`: the image holds the entities
    /// recovery needs, `evicted` the keys of the others (loaded on demand).
    pub fn recover_live(rec: Recovered, evicted: Vec<EntityKey>, cfg: Config) -> Self {
        Self::recover_with(rec, cfg, |engine| engine.set_evicted(evicted))
    }

    /// A follower at the end of what the store holds.
    pub fn recover(rec: Recovered, cfg: Config) -> Self {
        Self::recover_with(rec, cfg, |_| {})
    }

    fn recover_with(rec: Recovered, cfg: Config, before: impl FnOnce(&mut Engine)) -> Self {
        let last = rec.last();
        let legacy = !rec.image.updates.is_empty();
        let mut engine = Engine::new(rec.image, cfg);
        before(&mut engine);
        let mut changed = std::collections::BTreeSet::new();
        for r in &rec.records {
            changed.extend(engine.touched(r));
            engine.apply(r);
        }
        if !legacy {
            // Entity rows hold the image's entities but those the records
            // changed (an image moved from the old layout rewrites them all).
            engine.assume_written_except(changed);
        }
        Self {
            engine,
            role: Role::Follower,
            pending: Vec::new(),
            applied: last,
            handed: last,
            durable: last,
            down: None,
        }
    }

    pub fn role(&self) -> Role {
        self.role
    }
    pub fn applied(&self) -> Lsn {
        self.applied
    }
    pub fn durable(&self) -> Lsn {
        self.durable
    }
    pub fn is_down(&self) -> Option<&str> {
        self.down.as_deref()
    }
    pub fn has_pending(&self) -> bool {
        !self.pending.is_empty()
    }

    /// A follower applies records the leader made durable.
    pub fn follow(&mut self, records: &[Record]) {
        assert_eq!(
            self.role,
            Role::Follower,
            "only a follower applies others' records"
        );
        for r in records {
            self.engine.apply(r);
        }
        self.applied += records.len() as Lsn;
        self.handed = self.applied;
        self.durable = self.applied;
    }

    /// Become the writer: queue a new epoch. Every reply from now on waits
    /// for it, so nothing is served until the takeover is durable.
    pub fn lead(&mut self) -> Lsn {
        assert_eq!(self.role, Role::Follower);
        self.role = Role::Leader;
        let plan = self.engine.decide_epoch();
        self.push(plan.records);
        self.applied
    }

    fn push(&mut self, records: Vec<Record>) {
        for r in records {
            self.engine.apply(&r);
            self.pending.push(r);
            self.applied += 1;
        }
    }

    fn check(&self) -> Result<(), NodeError> {
        if let Some(why) = &self.down {
            return Err(NodeError::Down(why.clone()));
        }
        if self.role != Role::Leader {
            return Err(NodeError::NotLeader { leader: None });
        }
        Ok(())
    }

    fn run<R>(&mut self, decide: impl FnOnce(&Engine) -> Result<Plan<R>, EngineError>) -> Gated<R> {
        if let Err(e) = self.check() {
            return Gated::now(Err(e));
        }
        match decide(&self.engine) {
            Ok(plan) => {
                // A command must load what it touches first: one that did not
                // (a bug) is refused, never applied to an entity seen as new.
                let missing: Vec<EntityKey> = plan
                    .records
                    .iter()
                    .flat_map(|r| self.engine.touches_evicted(r))
                    .collect();
                if !missing.is_empty() {
                    return Gated::now(Err(NodeError::NotLoaded(missing)));
                }
                self.push(plan.records);
                Gated {
                    lsn: self.applied,
                    result: Ok(plan.reply),
                }
            }
            // A refusal may depend on state that is not durable yet.
            Err(e) => Gated {
                lsn: self.applied,
                result: Err(e.into()),
            },
        }
    }

    /// `read`, on an entity that must be in memory (else `NotLoaded`).
    fn read_on<R>(&mut self, entity: &EntityKey, f: impl FnOnce(&mut Engine) -> R) -> Gated<R> {
        let missing = self.engine.evicted_among([entity]);
        if !missing.is_empty() {
            return Gated::now(Err(NodeError::NotLoaded(missing)));
        }
        self.read(f)
    }

    fn read<R>(&mut self, f: impl FnOnce(&mut Engine) -> R) -> Gated<R> {
        if let Err(e) = self.check() {
            return Gated::now(Err(e));
        }
        Gated {
            lsn: self.applied,
            result: Ok(f(&mut self.engine)),
        }
    }

    /// The records to append next, if any.
    pub fn take_batch(&mut self) -> Option<Batch> {
        if self.pending.is_empty() || self.down.is_some() {
            return None;
        }
        let first = self.handed + 1;
        let records = std::mem::take(&mut self.pending);
        self.handed += records.len() as Lsn;
        Some(Batch { first, records })
    }

    /// The store holds every record up to `lsn`.
    pub fn flushed(&mut self, lsn: Lsn) {
        debug_assert!(lsn <= self.handed);
        self.durable = self.durable.max(lsn);
    }

    /// An append or a checkpoint failed: down for good.
    pub fn fail(&mut self, e: &StoreError) {
        if self.down.is_none() {
            self.down = Some(match e {
                StoreError::Fenced(m) => format!("deposed: {m}"),
                other => other.to_string(),
            });
        }
    }

    // ------------------------------------------------------------------
    // Commands
    // ------------------------------------------------------------------

    pub fn send(
        &mut self,
        now: Millis,
        entity: &EntityKey,
        action: Action,
        dedup_key: Option<String>,
    ) -> Gated<SendReply> {
        self.run(|e| e.decide_send(now, entity, action, dedup_key))
    }

    pub fn update(
        &mut self,
        now: Millis,
        entity: &EntityKey,
        action: Action,
        update_id: String,
    ) -> Gated<UpdateReply> {
        self.run(|e| e.decide_update(now, entity, action, update_id))
    }

    pub fn update_status(
        &mut self,
        entity: &EntityKey,
        update_id: &str,
    ) -> Gated<Option<UpdateReply>> {
        self.read_on(entity, |e| e.update_status(entity, update_id))
    }

    pub fn poll_activation(
        &mut self,
        now: Millis,
        worker: &str,
        types: &[String],
    ) -> Gated<Option<Activation>> {
        self.read(|e| e.poll_activation(now, worker, types))
    }

    pub fn rehydrate(&mut self, entity: &EntityKey) -> Gated<Rehydration> {
        self.read_on(entity, |e| e.rehydrate(entity))
    }

    pub fn commit(&mut self, now: Millis, req: CommitRequest) -> Gated<CommitReply> {
        let eager = req.eager.clone();
        let (entity, count) = (req.entity.clone(), req.outcome.effects.len());
        let mut gated = self.run(|e| e.decide_commit(now, req));
        // Claimed in the same call, after the commit applied: the effects are in
        // the durable outbox already; the reply waits for the commit's flush.
        if let (Some(claim), Ok(reply)) = (eager, gated.result.as_mut()) {
            if !reply.duplicate && count > 0 {
                reply.effects = self.engine.claim_committed_effects(
                    now,
                    &claim.worker,
                    &claim.types,
                    &entity,
                    reply.version,
                    count,
                );
            }
        }
        gated
    }

    pub fn snapshot(
        &mut self,
        now: Millis,
        entity: &EntityKey,
        version: u64,
        blob: StateBlob,
    ) -> Gated<bool> {
        self.run(|e| e.decide_snapshot(now, entity, version, blob))
    }

    pub fn block(&mut self, now: Millis, entity: &EntityKey, reason: String) -> Gated<()> {
        self.run(|e| e.decide_block(now, entity, reason))
    }

    pub fn unblock(&mut self, now: Millis, entity: &EntityKey) -> Gated<()> {
        self.run(|e| e.decide_unblock(now, entity))
    }

    pub fn poll_effect(
        &mut self,
        now: Millis,
        worker: &str,
        types: &[String],
    ) -> Gated<Option<EffectTask>> {
        self.read(|e| e.poll_effect(now, worker, types))
    }

    pub fn heartbeat_effect(&mut self, now: Millis, effect_id: &str, attempt: u32) -> Gated<bool> {
        self.read(|e| e.heartbeat_effect(now, effect_id, attempt))
    }

    pub fn complete_effect(
        &mut self,
        now: Millis,
        effect_id: &str,
        attempt: u32,
        result: EffectResult,
    ) -> Gated<bool> {
        self.run(|e| Ok(e.decide_complete_effect(now, effect_id, attempt, result)))
    }

    /// `complete_effect`, then, when the result made its entity ready and
    /// nobody leases it, a lease for `activate`'s worker in the same call.
    pub fn complete_effect_eager(
        &mut self,
        now: Millis,
        effect_id: &str,
        attempt: u32,
        result: EffectResult,
        activate: Option<&EagerClaim>,
    ) -> Gated<CompleteReply> {
        let entity = self.engine.effect_entity(effect_id);
        let gated = self.run(|e| Ok(e.decide_complete_effect(now, effect_id, attempt, result)));
        let accepted = match gated.result {
            Ok(accepted) => accepted,
            Err(error) => {
                return Gated {
                    lsn: gated.lsn,
                    result: Err(error),
                }
            }
        };
        let activation = match (accepted, activate, entity) {
            (true, Some(claim), Some(entity)) => {
                self.engine
                    .activate_entity(now, &claim.worker, &claim.types, &entity)
            }
            _ => None,
        };
        Gated {
            lsn: gated.lsn,
            result: Ok(CompleteReply {
                accepted,
                activation,
            }),
        }
    }

    pub fn tick(&mut self, now: Millis) -> Gated<()> {
        self.run(|e| Ok(e.decide_tick(now)))
    }

    /// Drop idle entities from memory (`Config::evict_idle_ms`): a leader's
    /// sweep, run with its ticks.
    pub fn evict(&mut self, now: Millis) -> usize {
        if self.check().is_err() {
            return 0;
        }
        self.engine.evict_idle(now)
    }

    /// The entities among `keys` to load before a command on them.
    pub fn to_load<'a>(&self, keys: impl IntoIterator<Item = &'a EntityKey>) -> Vec<EntityKey> {
        self.engine.evicted_among(keys)
    }

    pub fn entity_view(&mut self, entity: &EntityKey) -> Gated<Option<EntityView>> {
        self.read_on(entity, |e| e.entity_view(entity))
    }

    pub fn journal(&mut self, entity: &EntityKey) -> Gated<Vec<JournalEntry>> {
        self.read_on(entity, |e| e.journal_of(entity))
    }

    // Hosted entities ----------------------------------------------------

    pub fn poll_hosted_activation(
        &mut self,
        now: Millis,
        worker: &str,
        types: &[String],
    ) -> Gated<Option<Activation>> {
        self.read(|e| e.poll_hosted_activation(now, worker, types))
    }

    /// A worker of `build` polls: a build never seen becomes current first
    /// (a record), then it takes only the entities routed to its build.
    pub fn poll_hosted_activation_as(
        &mut self,
        now: Millis,
        worker: &str,
        types: &[String],
        build: Option<&str>,
    ) -> Gated<Option<Activation>> {
        if let Some(b) = build.filter(|b| !self.engine.d.builds.known.contains(*b)) {
            let announced = self.run(|e| Ok(e.decide_announce(b)));
            if let Err(e) = announced.result {
                return Gated { lsn: announced.lsn, result: Err(e) };
            }
        }
        self.read(|e| e.poll_hosted_activation_as(now, worker, types, build))
    }

    /// Admin: set the current and ramp builds, unpin retired ones.
    pub fn set_builds(&mut self, current: Option<String>, ramp: Option<Ramp>, retire: Vec<String>) -> Gated<Builds> {
        self.run(|e| e.decide_builds(current, ramp, retire))
    }

    /// Worker registry: a worker of `deployment` polled (a record at most
    /// once a minute per deployment).
    pub fn worker_seen(&mut self, now: Millis, deployment: &str) -> Gated<()> {
        if let Err(e) = self.check() {
            return Gated::now(Err(e));
        }
        if self.engine.note_seen(now, deployment) {
            return self.run(|e| Ok(e.decide_seen(now, deployment)));
        }
        Gated { lsn: 0, result: Ok(()) }
    }

    /// Whether workers of `deployment` poll (the reaper's question).
    pub fn liveness(&mut self, now: Millis, deployment: &str) -> Gated<Liveness> {
        self.read(|e| e.liveness(now, deployment))
    }

    pub fn poll_inbox(&mut self, now: Millis, req: &InboxPoll) -> Gated<InboxBatch> {
        flatten(self.read_on(&req.entity, |e| e.poll_inbox(now, req)))
    }

    /// Shards: up to `limit` sends waiting in the outbox for another shard.
    pub fn poll_outbox(&mut self, limit: usize) -> Gated<Vec<OutboxSend>> {
        self.read(|e| e.outbox(limit))
    }

    /// Shards: these outbox sends reached their shard.
    pub fn outbox_delivered(&mut self, ids: Vec<String>) -> Gated<usize> {
        self.run(|e| Ok(e.decide_outbox_delivered(ids)))
    }

    /// Shards: a send from another shard's outbox, enqueued once.
    pub fn deliver(&mut self, now: Millis, send: OutboxSend) -> Gated<SendReply> {
        self.run(|e| e.decide_deliver(now, send))
    }

    pub fn release(&mut self, entity: &EntityKey, token: u64) -> Gated<bool> {
        self.read_on(entity, |e| e.release(entity, token))
    }

    pub fn terminate(&mut self, now: Millis, entity: &EntityKey, reason: String) -> Gated<()> {
        self.run(|e| e.decide_terminate(now, entity, reason))
    }

    /// Admin: delete the entity now, ended or not.
    pub fn delete(&mut self, now: Millis, entity: &EntityKey, reason: String) -> Gated<()> {
        self.run(|e| e.decide_delete(now, entity, reason))
    }

    /// The owner of an activation reports it failed.
    pub fn fail_activation(
        &mut self,
        now: Millis,
        entity: &EntityKey,
        token: u64,
        error: String,
    ) -> Gated<()> {
        self.run(|e| e.decide_fail_activation(now, entity, token, error))
    }

    /// Admin: run a paused entity again from its last commit.
    pub fn resume(&mut self, now: Millis, entity: &EntityKey) -> Gated<()> {
        self.run(|e| e.decide_resume(now, entity))
    }

    /// Resolve an open promise: once; again, the first resolution's seq.
    pub fn resolve_promise(&mut self, now: Millis, entity: &EntityKey, name: &str, value: Json) -> Gated<SendReply> {
        self.run(|e| e.decide_resolve_promise(now, entity, name, value))
    }

    /// Admin: stop activating an entity until it is resumed.
    pub fn pause(&mut self, now: Millis, entity: &EntityKey, reason: String) -> Gated<()> {
        self.run(|e| e.decide_pause(now, entity, reason))
    }

    pub fn publish_ephemeral(
        &mut self,
        now: Millis,
        entity: &EntityKey,
        token: u64,
        data: serde_json::Value,
    ) -> Gated<u64> {
        flatten(self.read_on(entity, |e| e.publish_ephemeral(now, entity, token, data)))
    }

    pub fn read_events(
        &mut self,
        entity: &EntityKey,
        after: u64,
        include_ephemeral: bool,
        limit: usize,
    ) -> Gated<EventsPage> {
        flatten(self.read_on(entity, |e| e.read_events(entity, after, include_ephemeral, limit)))
    }

    pub fn trim_events(&mut self, entity: &EntityKey, upto: u64) -> Gated<()> {
        self.run(|e| e.decide_trim_events(entity, upto))
    }

    pub fn status(&mut self, entity: &EntityKey) -> Gated<Option<EntityStatus>> {
        self.read_on(entity, |e| e.status(entity))
    }
}

/// A read whose own answer may be a refusal.
fn flatten<T>(gated: Gated<Result<T, EngineError>>) -> Gated<T> {
    Gated {
        lsn: gated.lsn,
        result: gated.result.and_then(|r| r.map_err(Into::into)),
    }
}

/// Paged timers: once the in-memory ones are all fired, queue the record
/// that brings the next page in (true when it did; append it next). Call it
/// right after an append, with nothing pending: only then does the store hold
/// every pending timer the window does not.

impl Core {
    pub fn hot_view(&mut self, entity: &EntityKey) -> Gated<Option<HotView>> {
        self.read_on(entity, |e| e.hot_view(entity))
    }

    pub fn promise_entity(&self, promise_id: &str) -> Option<(EntityKey, String)> {
        self.engine.promise_entity(promise_id)
    }

    pub fn resolve_promise_by_id(
        &mut self,
        now: Millis,
        promise_id: &str,
        value: Json,
    ) -> Gated<SendReply> {
        if let Some((entity, _)) = self.engine.promise_entity(promise_id) {
            let missing = self.engine.evicted_among([&entity]);
            if !missing.is_empty() {
                return Gated::now(Err(NodeError::NotLoaded(missing)));
            }
        }
        self.run(|e| e.decide_resolve_promise_by_id(now, promise_id, value))
    }

    pub fn poll_v2_activation(
        &mut self,
        now: Millis,
        worker: &str,
        types: &[String],
        build: Option<&str>,
    ) -> Gated<Option<V2Activation>> {
        self.read(|e| e.poll_v2_activation(now, worker, types, build))
    }

    pub fn drain_worker_inboxes(
        &mut self,
        now: Millis,
        worker: &str,
    ) -> Gated<Vec<(EntityKey, u64, Vec<Item>)>> {
        self.read(|e| e.drain_worker_inboxes(now, worker))
    }

    pub fn release_worker(&mut self, now: Millis, worker: &str) -> Gated<Vec<EntityKey>> {
        self.read(|e| e.release_worker(now, worker))
    }

    pub fn commit_v2(&mut self, now: Millis, req: V2CommitRequest) -> Gated<V2CommitReply> {
        let mut g = self.run(|e| e.decide_commit_v2(now, req));
        if let Ok(ref mut reply) = g.result {
            reply.lsn = g.lsn;
        }
        g
    }
}

pub fn page_timers<S: Store + ?Sized>(core: &mut Core, store: &mut S) -> bool {
    if core.down.is_some() || core.role != Role::Leader || !core.pending.is_empty() {
        return false;
    }
    let Some((from, limit)) = core.engine.timer_page_wanted() else {
        return false;
    };
    match store.timers_from(&from, limit) {
        Ok(rows) => {
            let _ = core.run(|e| Ok(e.decide_timer_page(rows)));
            true
        }
        Err(e) => {
            core.fail(&e);
            false
        }
    }
}

/// Append what the core queued, then checkpoint if the store asks for it.
/// The caller holds both (no command can run in between), so the image is
/// exactly the fold of the records up to the durable LSN.
pub fn flush_and_checkpoint<S: Store + ?Sized>(
    core: &mut Core,
    store: &mut S,
) -> Result<(), NodeError> {
    if core.engine.cfg.timer_window.is_some() && !store.pages_timers() {
        // The engine would drop the timers past its window, and nothing
        // would ever bring them back.
        core.fail(&StoreError::Corrupt(
            "timer_window needs a store that pages timers".into(),
        ));
    }
    loop {
        if let Some(batch) = core.take_batch() {
            match store.append(batch.first, &batch.records) {
                Ok(()) => core.flushed(batch.last()),
                Err(e) => core.fail(&e),
            }
        }
        if !page_timers(core, store) {
            break;
        }
    }
    if core.down.is_none()
        && (store.wants_checkpoint() || core.engine.wants_checkpoint_to_evict())
    {
        let image = core.engine.checkpoint_image(store.checkpoints_by_entity());
        match store.write_checkpoint(core.durable, &image) {
            Ok(()) => core.engine.checkpoint_written(),
            Err(e) => core.fail(&e),
        }
    }
    match &core.down {
        Some(why) => Err(NodeError::Down(why.clone())),
        None => Ok(()),
    }
}

/// A core with its store, persisting every command before it returns.
pub struct Node<S: Store> {
    pub core: Core,
    pub store: S,
    pub recovered_records: usize,
    pub truncated_bytes: u64,
}

impl<S: Store> Node<S> {
    /// Recover from the store and lead: a single node, or tests.
    pub fn open(mut store: S, cfg: Config) -> Result<Self, NodeError> {
        if cfg.evict_idle_ms.is_some() && !store.checkpoints_by_entity() {
            return Err(NodeError::Down(
                "evict_idle_ms needs a store that checkpoints by entity".into(),
            ));
        }
        let rec = store
            .recover()
            .map_err(|e| NodeError::Down(format!("recovery: {e}")))?;
        let (recovered_records, truncated_bytes) = (rec.records.len(), rec.truncated_bytes);
        let mut core = Core::recover(rec, cfg);
        core.lead();
        let mut node = Self {
            core,
            store,
            recovered_records,
            truncated_bytes,
        };
        node.flush()?;
        Ok(node)
    }

    pub fn engine(&self) -> &Engine {
        &self.core.engine
    }

    pub fn is_down(&self) -> Option<&str> {
        self.core.is_down()
    }

    pub fn flush(&mut self) -> Result<(), NodeError> {
        flush_and_checkpoint(&mut self.core, &mut self.store)
    }

    /// Load the evicted entities among `keys` back into memory.
    pub fn ensure<'a>(&mut self, keys: impl IntoIterator<Item = &'a EntityKey>) -> Result<(), NodeError> {
        let missing = self.core.to_load(keys);
        if missing.is_empty() {
            return Ok(());
        }
        let rows = self.store.load_entities(&missing).map_err(|e| {
            self.core.fail(&e);
            NodeError::Down(e.to_string())
        })?;
        self.core.engine.install(rows);
        Ok(())
    }

    /// Run a command on the core, persist, and release its reply.
    pub fn exec<T>(&mut self, f: impl FnOnce(&mut Core) -> Gated<T>) -> Result<T, NodeError> {
        let gated = f(&mut self.core);
        if gated.lsn > self.core.durable {
            self.flush()?;
        }
        gated.result
    }

    pub fn send(
        &mut self,
        now: Millis,
        entity: &EntityKey,
        action: Action,
        dedup_key: Option<String>,
    ) -> Result<SendReply, NodeError> {
        self.ensure([entity])?;
        self.exec(|c| c.send(now, entity, action, dedup_key))
    }
    pub fn update(
        &mut self,
        now: Millis,
        entity: &EntityKey,
        action: Action,
        update_id: String,
    ) -> Result<UpdateReply, NodeError> {
        self.ensure([entity])?;
        self.exec(|c| c.update(now, entity, action, update_id))
    }
    pub fn update_status(
        &mut self,
        entity: &EntityKey,
        update_id: &str,
    ) -> Result<Option<UpdateReply>, NodeError> {
        self.ensure([entity])?;
        self.exec(|c| c.update_status(entity, update_id))
    }
    pub fn poll_activation(
        &mut self,
        now: Millis,
        worker: &str,
        types: &[String],
    ) -> Result<Option<Activation>, NodeError> {
        self.exec(|c| c.poll_activation(now, worker, types))
    }
    pub fn rehydrate(&mut self, entity: &EntityKey) -> Result<Rehydration, NodeError> {
        self.ensure([entity])?;
        self.exec(|c| c.rehydrate(entity))
    }
    pub fn commit(&mut self, now: Millis, req: CommitRequest) -> Result<CommitReply, NodeError> {
        let mut keys = vec![req.entity.clone()];
        keys.extend(req.outcome.sends.iter().map(|s| s.to.clone()));
        self.ensure(&keys)?;
        self.exec(|c| c.commit(now, req))
    }
    pub fn snapshot(
        &mut self,
        now: Millis,
        entity: &EntityKey,
        version: u64,
        blob: StateBlob,
    ) -> Result<bool, NodeError> {
        self.ensure([entity])?;
        self.exec(|c| c.snapshot(now, entity, version, blob))
    }
    pub fn block(
        &mut self,
        now: Millis,
        entity: &EntityKey,
        reason: String,
    ) -> Result<(), NodeError> {
        self.ensure([entity])?;
        self.exec(|c| c.block(now, entity, reason))
    }
    pub fn unblock(&mut self, now: Millis, entity: &EntityKey) -> Result<(), NodeError> {
        self.ensure([entity])?;
        self.exec(|c| c.unblock(now, entity))
    }
    pub fn poll_effect(
        &mut self,
        now: Millis,
        worker: &str,
        types: &[String],
    ) -> Result<Option<EffectTask>, NodeError> {
        self.exec(|c| c.poll_effect(now, worker, types))
    }
    pub fn heartbeat_effect(
        &mut self,
        now: Millis,
        effect_id: &str,
        attempt: u32,
    ) -> Result<bool, NodeError> {
        self.exec(|c| c.heartbeat_effect(now, effect_id, attempt))
    }
    pub fn complete_effect(
        &mut self,
        now: Millis,
        effect_id: &str,
        attempt: u32,
        result: EffectResult,
    ) -> Result<bool, NodeError> {
        self.exec(|c| c.complete_effect(now, effect_id, attempt, result))
    }
    pub fn complete_effect_eager(
        &mut self,
        now: Millis,
        effect_id: &str,
        attempt: u32,
        result: EffectResult,
        activate: Option<&EagerClaim>,
    ) -> Result<CompleteReply, NodeError> {
        self.exec(|c| c.complete_effect_eager(now, effect_id, attempt, result, activate))
    }
    pub fn tick(&mut self, now: Millis) -> Result<(), NodeError> {
        let due = self.core.engine.due_evicted(now);
        self.ensure(&due)?;
        self.exec(|c| c.tick(now))?;
        self.core.evict(now);
        Ok(())
    }
    pub fn entity_view(&mut self, entity: &EntityKey) -> Result<Option<EntityView>, NodeError> {
        self.ensure([entity])?;
        let mut view = self.exec(|c| c.entity_view(entity))?;
        if let Some(view) = view.as_mut().filter(|_| self.store.pages_timers()) {
            // Paged timers: memory holds a window, the store all of them.
            view.timers = self.store.timers_of(entity).map_err(|e| {
                self.core.fail(&e);
                NodeError::Down(e.to_string())
            })?;
        }
        Ok(view)
    }
    pub fn journal(&mut self, entity: &EntityKey) -> Result<Vec<JournalEntry>, NodeError> {
        self.ensure([entity])?;
        self.exec(|c| c.journal(entity))
    }

    // Hosted entities ----------------------------------------------------

    pub fn poll_hosted_activation(
        &mut self,
        now: Millis,
        worker: &str,
        types: &[String],
    ) -> Result<Option<Activation>, NodeError> {
        self.exec(|c| c.poll_hosted_activation(now, worker, types))
    }

    pub fn poll_hosted_activation_as(
        &mut self,
        now: Millis,
        worker: &str,
        types: &[String],
        build: Option<&str>,
    ) -> Result<Option<Activation>, NodeError> {
        self.exec(|c| c.poll_hosted_activation_as(now, worker, types, build))
    }

    pub fn set_builds(
        &mut self,
        current: Option<String>,
        ramp: Option<Ramp>,
        retire: Vec<String>,
    ) -> Result<Builds, NodeError> {
        self.exec(|c| c.set_builds(current, ramp, retire))
    }

    pub fn worker_seen(&mut self, now: Millis, deployment: &str) -> Result<(), NodeError> {
        self.exec(|c| c.worker_seen(now, deployment))
    }

    pub fn liveness(&mut self, now: Millis, deployment: &str) -> Result<Liveness, NodeError> {
        self.exec(|c| c.liveness(now, deployment))
    }

    pub fn poll_inbox(&mut self, now: Millis, req: &InboxPoll) -> Result<InboxBatch, NodeError> {
        self.ensure([&req.entity])?;
        self.exec(|c| c.poll_inbox(now, req))
    }

    pub fn release(&mut self, entity: &EntityKey, token: u64) -> Result<bool, NodeError> {
        self.ensure([entity])?;
        self.exec(|c| c.release(entity, token))
    }

    pub fn terminate(
        &mut self,
        now: Millis,
        entity: &EntityKey,
        reason: String,
    ) -> Result<(), NodeError> {
        self.ensure([entity])?;
        self.exec(|c| c.terminate(now, entity, reason))
    }

    pub fn delete(
        &mut self,
        now: Millis,
        entity: &EntityKey,
        reason: String,
    ) -> Result<(), NodeError> {
        self.ensure([entity])?;
        self.exec(|c| c.delete(now, entity, reason))
    }

    pub fn fail_activation(
        &mut self,
        now: Millis,
        entity: &EntityKey,
        token: u64,
        error: String,
    ) -> Result<(), NodeError> {
        self.ensure([entity])?;
        self.exec(|c| c.fail_activation(now, entity, token, error))
    }

    pub fn resume(&mut self, now: Millis, entity: &EntityKey) -> Result<(), NodeError> {
        self.ensure([entity])?;
        self.exec(|c| c.resume(now, entity))
    }

    pub fn resolve_promise(
        &mut self,
        now: Millis,
        entity: &EntityKey,
        name: &str,
        value: Json,
    ) -> Result<SendReply, NodeError> {
        self.ensure([entity])?;
        self.exec(|c| c.resolve_promise(now, entity, name, value))
    }

    pub fn pause(&mut self, now: Millis, entity: &EntityKey, reason: String) -> Result<(), NodeError> {
        self.ensure([entity])?;
        self.exec(|c| c.pause(now, entity, reason))
    }

    pub fn publish_ephemeral(
        &mut self,
        now: Millis,
        entity: &EntityKey,
        token: u64,
        data: serde_json::Value,
    ) -> Result<u64, NodeError> {
        self.ensure([entity])?;
        self.exec(|c| c.publish_ephemeral(now, entity, token, data))
    }

    pub fn read_events(
        &mut self,
        entity: &EntityKey,
        after: u64,
        include_ephemeral: bool,
        limit: usize,
    ) -> Result<EventsPage, NodeError> {
        self.ensure([entity])?;
        self.exec(|c| c.read_events(entity, after, include_ephemeral, limit))
    }

    pub fn trim_events(&mut self, entity: &EntityKey, upto: u64) -> Result<(), NodeError> {
        self.ensure([entity])?;
        self.exec(|c| c.trim_events(entity, upto))
    }

    pub fn status(&mut self, entity: &EntityKey) -> Result<Option<EntityStatus>, NodeError> {
        self.ensure([entity])?;
        self.exec(|c| c.status(entity))
    }
}

impl<S: Store> Node<S> {
    pub fn hot_view(&mut self, entity: &EntityKey) -> Result<Option<HotView>, NodeError> {
        self.ensure([entity])?;
        self.exec(|c| c.hot_view(entity))
    }

    pub fn resolve_promise_by_id(
        &mut self,
        now: Millis,
        promise_id: &str,
        value: Json,
    ) -> Result<SendReply, NodeError> {
        if let Some((entity, _)) = self.core.promise_entity(promise_id) {
            self.ensure([&entity])?;
        }
        self.exec(|c| c.resolve_promise_by_id(now, promise_id, value))
    }

    pub fn poll_v2_activation(
        &mut self,
        now: Millis,
        worker: &str,
        types: &[String],
        build: Option<&str>,
    ) -> Result<Option<V2Activation>, NodeError> {
        self.exec(|c| c.poll_v2_activation(now, worker, types, build))
    }

    pub fn drain_worker_inboxes(
        &mut self,
        now: Millis,
        worker: &str,
    ) -> Result<Vec<(EntityKey, u64, Vec<Item>)>, NodeError> {
        self.exec(|c| c.drain_worker_inboxes(now, worker))
    }

    pub fn release_worker(&mut self, now: Millis, worker: &str) -> Result<Vec<EntityKey>, NodeError> {
        self.exec(|c| c.release_worker(now, worker))
    }

    pub fn commit_v2(&mut self, now: Millis, req: V2CommitRequest) -> Result<V2CommitReply, NodeError> {
        self.ensure([&req.entity])?;
        self.exec(|c| c.commit_v2(now, req))
    }

    pub fn read_entity_log(
        &mut self,
        entity: &EntityKey,
        log: &str,
        from_seq: u64,
        limit: usize,
    ) -> Result<EntityLogPage, NodeError> {
        self.store
            .read_entity_log(entity, log, from_seq, limit)
            .map_err(|e| NodeError::Down(e.to_string()))
    }

    pub fn put_blob(&mut self, bytes: &[u8]) -> Result<(String, usize), NodeError> {
        self.store.put_blob(bytes).map_err(|e| NodeError::Down(e.to_string()))
    }

    pub fn get_blob(&mut self, sha256: &str) -> Result<Option<Vec<u8>>, NodeError> {
        self.store.get_blob(sha256).map_err(|e| NodeError::Down(e.to_string()))
    }
}
