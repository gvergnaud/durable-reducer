//! Plain data: the durable model of entities, the records of the write-ahead
//! log, and the wire types of the protocol. No behavior lives here.

use serde::{Deserialize, Serialize};
use serde_json::Value as Json;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt;

pub type Millis = u64;

/// An entity is addressed by its type (which selects the reducer and the
/// worker pool) and its id.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct EntityKey {
    #[serde(rename = "type")]
    pub ty: String,
    pub id: String,
}

impl EntityKey {
    pub fn new(ty: impl Into<String>, id: impl Into<String>) -> Self {
        Self {
            ty: ty.into(),
            id: id.into(),
        }
    }
}

impl fmt::Display for EntityKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}", self.ty, self.id)
    }
}

/// The shard that owns an entity, among `shards`: FNV-1a 64 of `type/id`,
/// mod `shards`. Stable across processes and languages, so a server, its
/// peers and a client that routes agree. One shard: always 0.
pub fn shard_of(key: &EntityKey, shards: usize) -> usize {
    if shards <= 1 {
        return 0;
    }
    let mut h: u64 = 0xcbf29ce484222325;
    for b in key.ty.bytes().chain(*b"/").chain(key.id.bytes()) {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x100000001b3);
    }
    (h % shards as u64) as usize
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Action {
    #[serde(rename = "type")]
    pub ty: String,
    #[serde(default)]
    pub payload: Json,
}

/// Where an inbox item came from. Kept for the journal and for debugging.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Source {
    Client,
    Timer { key: String },
    Effect { effect_id: String },
    Entity { from: EntityKey },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Item {
    /// Per-entity, strictly increasing, never reused.
    pub seq: u64,
    pub action: Action,
    /// Set when the item is an update: the transition must return its result.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub update_id: Option<String>,
    pub source: Source,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct RetryPolicy {
    pub max_attempts: u32,
    pub initial_backoff_ms: Millis,
    pub max_backoff_ms: Millis,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            max_attempts: 5,
            initial_backoff_ms: 200,
            max_backoff_ms: 30_000,
        }
    }
}

impl RetryPolicy {
    /// Delay before attempt `failed + 1`, after `failed` failed attempts.
    pub fn backoff(&self, failed: u32) -> Millis {
        let exp = failed.saturating_sub(1).min(32);
        self.initial_backoff_ms
            .saturating_mul(1u64 << exp)
            .min(self.max_backoff_ms)
    }
}

fn default_timeout() -> Millis {
    30_000
}

/// An effect as the reducer emitted it.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct EffectSpec {
    pub name: String,
    #[serde(default)]
    pub input: Json,
    /// Action type appended with the output as payload on success.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub on_ok: Option<String>,
    /// Action type appended with `{ error, attempts }` on final failure.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub on_err: Option<String>,
    #[serde(default)]
    pub retry: RetryPolicy,
    #[serde(default = "default_timeout")]
    pub timeout_ms: Millis,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TimerSpec {
    pub key: String,
    pub after_ms: Millis,
    pub action: Action,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SendSpec {
    pub to: EntityKey,
    pub action: Action,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum UpdateOutcome {
    Ok { result: Json },
    Err { error: String },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct UpdateResult {
    pub update_id: String,
    #[serde(flatten)]
    pub outcome: UpdateOutcome,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Rejection {
    pub seq: u64,
    pub error: String,
}

/// Everything a transition produced besides the new state.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Outcome {
    #[serde(default)]
    pub effects: Vec<EffectSpec>,
    #[serde(default)]
    pub timers: Vec<TimerSpec>,
    #[serde(default)]
    pub cancel_timers: Vec<String>,
    #[serde(default)]
    pub sends: Vec<SendSpec>,
    #[serde(default)]
    pub update_results: Vec<UpdateResult>,
    /// Items whose handler threw: consumed, state unchanged by them.
    #[serde(default)]
    pub rejected: Vec<Rejection>,
    /// Hosted entities: events appended to the entity's event log, in order.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub events: Vec<Json>,
    /// Hosted entities: `true` while the owner has work in flight, so that a
    /// lost owner is replaced even with an empty inbox. `None`: unchanged.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active: Option<bool>,
    /// The entity's last transition: it takes no input after this one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub end: Option<EndSpec>,
    /// Hosted entities: pin to the committing owner's build (`true`) or
    /// unpin (`false`). `None`: follow `active` (active pins, idle unpins).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pin: Option<bool>,
    /// Hosted entities: promises this transition opens, by name. Someone
    /// outside (an approval, a webhook, an OAuth callback) resolves one once
    /// with `POST /v1/promises/resolve`; its value comes back as a
    /// `__promise__` inbox item, even while the entity is out of memory.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub promises: Vec<String>,
}

/// Which worker builds take which hosted entities. `current`: the build new
/// and unpinned entities go to (`None`: any worker, versioned or not);
/// `ramp`: another build that takes a share of them, by key hash.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Builds {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ramp: Option<Ramp>,
    /// Every build a worker announced, or an admin named.
    #[serde(default)]
    pub known: BTreeSet<String>,
}

impl Builds {
    pub fn is_default(&self) -> bool {
        *self == Builds::default()
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Ramp {
    pub build: String,
    /// Percent of the unpinned entities (by key hash) it takes, 0..=100.
    pub percent: u8,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EndStatus {
    Completed,
    Failed,
    /// Ended from outside (`terminate`), not by its own transition.
    Terminated,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct EndSpec {
    pub status: EndStatus,
    #[serde(default)]
    pub output: Json,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Ended {
    pub status: EndStatus,
    #[serde(default)]
    pub output: Json,
    pub at: Millis,
    pub version: u64,
}

/// One event of an entity's durable event log.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct StoredEvent {
    pub seq: u64,
    pub at: Millis,
    pub data: Json,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Snapshot {
    pub version: u64,
    pub schema: u32,
    pub state: Json,
}

/// One committed transition kept since the last snapshot, so that a worker
/// can rebuild the state by replaying it.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct LogEntry {
    pub version: u64,
    pub items: Vec<Item>,
    pub outcome_hash: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct JournalEntry {
    pub at: Millis,
    pub version: u64,
    pub event: String,
    #[serde(default, skip_serializing_if = "Json::is_null")]
    pub detail: Json,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Entity {
    pub key: EntityKey,
    pub version: u64,
    pub next_seq: u64,
    pub inbox: VecDeque<Item>,
    pub snapshot: Option<Snapshot>,
    pub log: Vec<LogEntry>,
    pub log_bytes: u64,
    /// The token of the last commit, to answer a retried commit.
    pub last_commit_token: Option<u64>,
    /// Client idempotency keys -> the seq they got and when, kept for
    /// `Config::idempotency_retention_ms` (oldest first in `dedup_order`).
    pub dedup: BTreeMap<String, Dedup>,
    pub dedup_order: VecDeque<String>,
    pub blocked: Option<String>,
    pub journal: VecDeque<JournalEntry>,
    /// Hosted entities: re-activate it when its lease expires, inbox or not.
    #[serde(default)]
    pub active: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ended: Option<Ended>,
    /// The retained tail of the event log (bounded: consumers trim it, and
    /// `event_retention` caps it).
    #[serde(default)]
    pub events: VecDeque<StoredEvent>,
    /// The seq the next event gets; events before `events[0].seq` are gone.
    #[serde(default = "first_seq")]
    pub next_event_seq: u64,
    /// This entity's finished Updates, oldest first: each entity keeps its
    /// own last `update_retention` results, as a Temporal Workflow keeps its
    /// own, so a busy entity never drops another's.
    #[serde(default)]
    pub done_updates: VecDeque<String>,
    /// This entity's Updates by id: pending, and its last `update_retention`
    /// finished ones with their results. Kept with the entity, so a
    /// checkpoint writes them with it.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub updates: BTreeMap<String, UpdateRecord>,
    /// Activations in a row whose owner reported a failure (reset by a
    /// commit).
    #[serde(default, skip_serializing_if = "is_zero_u32")]
    pub failures: u32,
    /// Waiting for its retry timer after a failure: not activated before.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub retry_wait: bool,
    /// Out of retries: nothing runs it until an admin resumes or cancels it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub paused: Option<Paused>,
    /// Hosted entities: only workers of this build take it (a turn in
    /// flight stays on the build that started it).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pinned_build: Option<String>,
    /// Promises by name: open, or resolved (with the inbox seq that carried
    /// the value, which a second resolve answers again).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub promises: BTreeMap<String, Promise>,
}

/// A promise of a hosted entity (`Outcome::promises`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Promise {
    pub opened_at: Millis,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resolved: Option<PromiseResolution>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct PromiseResolution {
    pub at: Millis,
    pub seq: u64,
}

/// The inbox action type that carries a resolved promise: payload
/// `{"promise": <name>, "value": <value>}`.
pub const PROMISE_ACTION: &str = "__promise__";

fn is_zero_u32(n: &u32) -> bool {
    *n == 0
}

/// Why an entity stopped being activated: its last failures.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Paused {
    pub at: Millis,
    pub failures: u32,
    pub error: String,
}

/// The timer that activates an entity again after a failed activation.
pub const RETRY_TIMER: &str = "__retry";

fn first_seq() -> u64 {
    1
}

impl Entity {
    /// Something may run on it without a new record: its inbox holds items,
    /// it re-activates by itself (hosted), or an Update waits on it.
    /// Recovery keeps live entities in memory; the others load on demand.
    pub fn live(&self) -> bool {
        !self.inbox.is_empty()
            || self.active
            || self.updates.values().any(|u| u.status == UpdateStatus::Pending)
            || self.retry_wait
    }

    pub fn new(key: EntityKey) -> Self {
        Self {
            key,
            version: 0,
            next_seq: 1,
            inbox: VecDeque::new(),
            snapshot: None,
            log: Vec::new(),
            log_bytes: 0,
            last_commit_token: None,
            dedup: BTreeMap::new(),
            dedup_order: VecDeque::new(),
            blocked: None,
            journal: VecDeque::new(),
            active: false,
            ended: None,
            events: VecDeque::new(),
            next_event_seq: 1,
            done_updates: VecDeque::new(),
            updates: BTreeMap::new(),
            failures: 0,
            retry_wait: false,
            paused: None,
            pinned_build: None,
            promises: BTreeMap::new(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Effect {
    pub id: String,
    pub entity: EntityKey,
    pub spec: EffectSpec,
    /// Failed attempts (errors and timeouts) recorded durably.
    pub failures: u32,
    pub ready_at: Millis,
    pub last_error: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Timer {
    pub entity: EntityKey,
    pub key: String,
    pub fire_at: Millis,
    pub action: Action,
}

impl Timer {
    pub fn pos(&self) -> TimerPos {
        TimerPos {
            fire_at: self.fire_at,
            entity: self.entity.clone(),
            key: self.key.clone(),
        }
    }
}

/// Where a timer sits in firing order: by time, then entity, then key.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct TimerPos {
    pub fire_at: Millis,
    pub entity: EntityKey,
    pub key: String,
}

/// How a record changes the set of pending timers, for a store that keeps
/// them itself (paged timers): the engine applies the same changes.
#[derive(Clone, Debug, PartialEq)]
pub enum TimerChange {
    Set(Timer),
    Remove { entity: EntityKey, key: String },
    /// Every timer of the entity (it expired).
    RemoveAll { entity: EntityKey },
}

/// The timer that deletes an ended entity once its retention runs out.
pub const EXPIRE_TIMER: &str = "__expire";

pub fn expire_timer(entity: &EntityKey, fire_at: Millis) -> Timer {
    Timer {
        entity: entity.clone(),
        key: EXPIRE_TIMER.into(),
        fire_at,
        action: Action {
            ty: EXPIRE_TIMER.into(),
            payload: Json::Null,
        },
    }
}

/// The changes `record` makes to the pending timers, in order: a commit
/// cancels, then sets (a set replaces the timer of the same key); a fired
/// timer is removed.
pub fn timer_changes(record: &Record) -> Vec<TimerChange> {
    match record {
        Record::Committed {
            entity,
            at,
            outcome,
            expire_at,
            ..
        } => {
            let cancels = outcome.cancel_timers.iter().map(|key| TimerChange::Remove {
                entity: entity.clone(),
                key: key.clone(),
            });
            let sets = outcome.timers.iter().map(|t| {
                TimerChange::Set(Timer {
                    entity: entity.clone(),
                    key: t.key.clone(),
                    fire_at: at + t.after_ms,
                    action: t.action.clone(),
                })
            });
            let expire = expire_at.map(|at| TimerChange::Set(expire_timer(entity, at)));
            cancels.chain(sets).chain(expire).collect()
        }
        Record::Terminated {
            entity,
            expire_at: Some(at),
            ..
        } => vec![TimerChange::Set(expire_timer(entity, *at))],
        Record::Expired { entity, .. } => vec![TimerChange::RemoveAll {
            entity: entity.clone(),
        }],
        Record::ActivationFailed {
            entity,
            retry_at: Some(at),
            ..
        } => vec![TimerChange::Set(Timer {
            entity: entity.clone(),
            key: RETRY_TIMER.into(),
            fire_at: *at,
            action: Action {
                ty: RETRY_TIMER.into(),
                payload: Json::Null,
            },
        })],
        Record::TimerFired { entity, key, .. } => vec![TimerChange::Remove {
            entity: entity.clone(),
            key: key.clone(),
        }],
        _ => Vec::new(),
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum UpdateStatus {
    Pending,
    Done {
        outcome: UpdateOutcome,
        version: u64,
    },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct UpdateRecord {
    pub entity: EntityKey,
    pub seq: u64,
    pub status: UpdateStatus,
    /// When it finished (the record's time): its result is kept for
    /// `Config::idempotency_retention_ms` after.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub done_at: Millis,
}

fn is_zero(n: &Millis) -> bool {
    *n == 0
}

/// A send's idempotency key: the seq it got, and when (the record's time).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(from = "DedupWire")]
pub struct Dedup {
    pub seq: u64,
    pub at: Millis,
}

/// Images written before keys had a time hold the seq alone.
#[derive(Deserialize)]
#[serde(untagged)]
enum DedupWire {
    Seq(u64),
    Full { seq: u64, at: Millis },
}

impl From<DedupWire> for Dedup {
    fn from(w: DedupWire) -> Self {
        match w {
            DedupWire::Seq(seq) => Dedup { seq, at: 0 },
            DedupWire::Full { seq, at } => Dedup { seq, at },
        }
    }
}

/// A value that carries its own map key, so a map of them can be written as
/// a JSON list (JSON object keys must be strings).
pub trait Keyed {
    type Key: Ord;
    fn key(&self) -> Self::Key;
}

impl Keyed for Entity {
    type Key = EntityKey;
    fn key(&self) -> EntityKey {
        self.key.clone()
    }
}

impl Keyed for Timer {
    type Key = (EntityKey, String);
    fn key(&self) -> (EntityKey, String) {
        (self.entity.clone(), self.key.clone())
    }
}

mod as_values {
    use super::Keyed;
    use serde::{Deserialize, Deserializer, Serialize, Serializer};
    use std::collections::BTreeMap;

    pub fn serialize<S: Serializer, K, V: Serialize>(
        map: &BTreeMap<K, V>,
        s: S,
    ) -> Result<S::Ok, S::Error> {
        s.collect_seq(map.values())
    }

    pub fn deserialize<'de, D, V>(d: D) -> Result<BTreeMap<V::Key, V>, D::Error>
    where
        D: Deserializer<'de>,
        V: Deserialize<'de> + Keyed,
    {
        Ok(Vec::<V>::deserialize(d)?
            .into_iter()
            .map(|v| (v.key(), v))
            .collect())
    }
}

/// The durable image of the engine: what a checkpoint holds and what the WAL
/// records rebuild. Only ordered maps, so that applying records is
/// deterministic and checkpoints are byte-stable.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Durable {
    pub epoch: u32,
    #[serde(with = "as_values")]
    pub entities: BTreeMap<EntityKey, Entity>,
    pub effects: BTreeMap<String, Effect>,
    /// (entity, timer key) -> timer. With paged timers (`Config::timer_window`),
    /// only the earliest ones: the store keeps them all.
    #[serde(with = "as_values")]
    pub timers: BTreeMap<(EntityKey, String), Timer>,
    /// Paged timers: every pending timer not in `timers` sits at or after
    /// this position, in the store only. `None`: `timers` holds them all.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timers_beyond: Option<TimerPos>,
    /// Images written before Updates moved into their entity: read, then
    /// moved there on start. Always empty after.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub updates: BTreeMap<String, UpdateRecord>,
    #[serde(default, skip_serializing_if = "VecDeque::is_empty")]
    pub done_updates: VecDeque<String>,
    /// Shards: sends committed here to entities of other shards, by id, until
    /// their shard acknowledged them (`Record::OutboxDelivered`).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub outbox: BTreeMap<String, OutboxSend>,
    /// Build routing of hosted entities (`Record::Builds`).
    #[serde(default, skip_serializing_if = "Builds::is_default")]
    pub builds: Builds,
    /// Worker registry: when a worker of each deployment last polled, as
    /// recorded (at most once a minute each, `Record::WorkersSeen`).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub deployments: BTreeMap<String, Millis>,
}

/// Whether workers of a deployment poll, as the reaper asks.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Liveness {
    pub state: LivenessState,
    /// When a worker of it last polled (active and inactive only).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_seen_ms: Option<Millis>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LivenessState {
    /// Never seen: no worker of it ever polled this cluster.
    NotFound,
    /// The leader started too recently to tell: a live worker may not have
    /// polled it yet.
    Unknown,
    /// Seen before, not within the last three lease periods.
    Inactive,
    /// A worker of it polled within the last three lease periods.
    Active,
}

/// A send to an entity of another shard, waiting in its sender's outbox.
/// Delivered with its id as the idempotency key: a retry after a lost ack is
/// a duplicate there, so it lands once.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct OutboxSend {
    /// `<from>/<version>/s<i>`: the commit and the send's place in it.
    pub id: String,
    pub from: EntityKey,
    pub to: EntityKey,
    pub action: Action,
}

/// A durable change. The engine's state is a fold of these records over the
/// last checkpoint; every reply is sent only after its records are fsynced.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "r", rename_all = "snake_case")]
pub enum Record {
    /// Written at every start: fencing tokens embed the epoch.
    Epoch {
        epoch: u32,
    },
    /// A client action or update entered an inbox.
    Enqueued {
        entity: EntityKey,
        at: Millis,
        item: Item,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        dedup_key: Option<String>,
    },
    /// A promise of `entity` resolved: its value enters the inbox as a
    /// `__promise__` item, in the same record.
    PromiseResolved {
        entity: EntityKey,
        at: Millis,
        name: String,
        item: Item,
    },
    Committed {
        entity: EntityKey,
        at: Millis,
        token: u64,
        version: u64,
        through_seq: u64,
        outcome: Outcome,
        outcome_hash: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        snapshot: Option<Snapshot>,
        /// A hosted owner's state change, applied to the stored state: the
        /// record holds the change, the checkpoint the whole state.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        patch: Option<StatePatch>,
        /// An owner commit of a hosted entity: the owner keeps its lease, and
        /// the commit may consume no item.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        hosted: bool,
        /// The commit ends the entity: when its row and everything it kept
        /// are deleted (`Config::ended_retention_ms`).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        expire_at: Option<Millis>,
        /// A hosted commit: the build of the owner that made it (what a pin
        /// pins to).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        build: Option<String>,
    },
    /// Ended from outside: pending updates fail, the owner loses its lease.
    Terminated {
        entity: EntityKey,
        at: Millis,
        reason: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        expire_at: Option<Millis>,
    },
    /// The owner of an activation reports it failed (an error it did not
    /// handle): the lease goes; the entity is activated again at `retry_at`,
    /// or, out of retries (`None`), paused.
    ActivationFailed {
        entity: EntityKey,
        at: Millis,
        error: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        retry_at: Option<Millis>,
    },
    /// An admin resumes a paused entity: activated again from its last
    /// commit, its failure count back to 0.
    Resumed {
        entity: EntityKey,
        at: Millis,
    },
    /// An admin pauses an entity: its lease goes and it is not activated
    /// again until resumed. Messages still queue in its inbox.
    PausedByAdmin {
        entity: EntityKey,
        at: Millis,
        reason: String,
    },
    /// An ended entity's retention ran out, or an admin deleted it: the
    /// entity, its events, Update results, timers and effects are gone. A
    /// later message to its key starts a new entity.
    Expired {
        entity: EntityKey,
        at: Millis,
    },
    /// A consumer read the events through `upto`: they may be dropped.
    EventsTrimmed {
        entity: EntityKey,
        upto: u64,
    },
    Snapshotted {
        entity: EntityKey,
        at: Millis,
        snapshot: Snapshot,
    },
    EffectCompleted {
        effect_id: String,
        at: Millis,
        output: Json,
    },
    /// `next_ready_at: None` means the effect gave up.
    EffectFailed {
        effect_id: String,
        at: Millis,
        error: String,
        next_ready_at: Option<Millis>,
    },
    TimerFired {
        entity: EntityKey,
        key: String,
        at: Millis,
    },
    /// Paged timers: the next timers in firing order, read from the store
    /// once the in-memory ones are all fired, and where the store's next
    /// ones start (`None`: these are the last).
    TimersPaged {
        timers: Vec<Timer>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        beyond: Option<TimerPos>,
    },
    Blocked {
        entity: EntityKey,
        at: Millis,
        reason: String,
    },
    Unblocked {
        entity: EntityKey,
        at: Millis,
    },
    /// Shards: these outbox sends reached their shard.
    OutboxDelivered {
        ids: Vec<String>,
    },
    /// Build routing changed: a new build announced itself (it becomes
    /// current), or an admin set the current or ramp build. Entities pinned
    /// to a `retire`d build are unpinned.
    Builds {
        builds: Builds,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        retire: Vec<String>,
    },
    /// Worker registry: workers of these deployments polled at these times.
    WorkersSeen {
        seen: Vec<(String, Millis)>,
    },
}

impl Record {
    /// The entities this record names: its entity and the targets of its
    /// sends. Effect results name none (their entity is the effect's).
    pub fn entity_keys(&self) -> Vec<&EntityKey> {
        match self {
            Record::Epoch { .. }
            | Record::TimersPaged { .. }
            | Record::OutboxDelivered { .. }
            | Record::Builds { .. }
            | Record::WorkersSeen { .. }
            | Record::EffectCompleted { .. }
            | Record::EffectFailed { .. } => vec![],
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
            | Record::Unblocked { entity, .. } => vec![entity],
            Record::Committed {
                entity, outcome, ..
            } => std::iter::once(entity)
                .chain(outcome.sends.iter().map(|s| &s.to))
                .collect(),
        }
    }
}

// ---------------------------------------------------------------------------
// Wire types (requests and replies), shared by the server and the clients.
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Activation {
    pub entity: EntityKey,
    pub token: u64,
    pub version: u64,
    pub items: Vec<Item>,
    pub through_seq: u64,
    pub snapshot_required: bool,
    pub lease_expires_at: Millis,
    /// A hosted lease: the owner keeps it across commits (renewing it with
    /// `poll_inbox`) until it releases it or stops renewing.
    #[serde(default)]
    pub hosted: bool,
    /// The server's clock when it granted the lease.
    #[serde(default)]
    pub now_ms: Millis,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CommitRequest {
    pub entity: EntityKey,
    pub token: u64,
    pub base_version: u64,
    pub through_seq: u64,
    pub outcome: Outcome,
    pub outcome_hash: String,
    /// The state after the transition, sent when a snapshot is due.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<StateBlob>,
    /// A hosted owner's state change as a patch of its last stored state, in
    /// place of `state`: what a commit writes is the change, not the whole
    /// state again. The patch is the commit's record; the full state is
    /// written at the next checkpoint.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state_patch: Option<StatePatch>,
    /// An owner commit of a hosted entity (see `Activation::hosted`).
    #[serde(default)]
    pub hosted: bool,
    /// Eager effects: the committing worker runs the effects this commit
    /// schedules itself, claimed in the same call (see `CommitReply::effects`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub eager: Option<EagerClaim>,
}

/// A change to a JSON state: its operations apply in order.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct StatePatch {
    pub schema: u32,
    pub ops: Vec<PatchOp>,
}

/// One change at `path`: object keys as strings, array positions as numbers.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum PatchOp {
    /// Replace the value at `path`, or add the key to its object. An empty
    /// path replaces the whole state.
    Set { path: Vec<Json>, value: Json },
    /// Push `values` at the end of the array at `path`.
    Append { path: Vec<Json>, values: Vec<Json> },
    /// Remove the key at `path` from its object.
    Remove { path: Vec<Json> },
    /// Replace `delete` characters of the string at `path`, from character
    /// `at`, with the text `insert`: the change to a long string (a
    /// serialized checkpoint, a growing text) without sending all of it.
    /// Characters are Unicode scalar values, as Python counts them. On an
    /// array, replace `delete` items from index `at` with the items `insert`:
    /// an item inserted or removed anywhere in a list without sending the
    /// rest of it.
    Splice {
        path: Vec<Json>,
        at: usize,
        delete: usize,
        insert: Json,
    },
}

impl StatePatch {
    /// Apply the operations to `state` in order. On an error `state` may be
    /// changed in part: apply to a value you can drop.
    pub fn apply(&self, state: &mut Json) -> Result<(), String> {
        for op in &self.ops {
            match op {
                PatchOp::Set { path, value } => match path.split_last() {
                    None => *state = value.clone(),
                    Some((last, parent)) => match (walk(state, parent)?, last) {
                        (Json::Object(map), Json::String(key)) => {
                            map.insert(key.clone(), value.clone());
                        }
                        (Json::Array(items), Json::Number(n)) => {
                            let slot = n
                                .as_u64()
                                .and_then(|i| items.get_mut(i as usize))
                                .ok_or_else(|| format!("no item {n} to set"))?;
                            *slot = value.clone();
                        }
                        _ => return Err(format!("cannot set {last} here")),
                    },
                },
                PatchOp::Append { path, values } => match walk(state, path)? {
                    Json::Array(items) => items.extend(values.iter().cloned()),
                    _ => return Err("append needs an array".into()),
                },
                PatchOp::Remove { path } => match path.split_last() {
                    Some((Json::String(key), parent)) => match walk(state, parent)? {
                        Json::Object(map) => {
                            map.remove(key);
                        }
                        _ => return Err("remove needs an object".into()),
                    },
                    _ => return Err("remove needs an object key".into()),
                },
                PatchOp::Splice {
                    path,
                    at,
                    delete,
                    insert,
                } => match (walk(state, path)?, insert) {
                    (Json::Array(items), Json::Array(values)) => {
                        let end = at
                            .checked_add(*delete)
                            .filter(|end| *end <= items.len())
                            .ok_or("splice deletes past the end")?;
                        items.splice(*at..end, values.iter().cloned());
                    }
                    (Json::String(text), Json::String(insert)) => {
                        let byte = |chars: usize| {
                            text.char_indices()
                                .map(|(i, _)| i)
                                .chain(std::iter::once(text.len()))
                                .nth(chars)
                        };
                        let start = byte(*at).ok_or("splice starts past the end")?;
                        let end = at
                            .checked_add(*delete)
                            .and_then(byte)
                            .ok_or("splice deletes past the end")?;
                        text.replace_range(start..end, insert);
                    }
                    _ => return Err("splice needs a string and text, or an array and items".into()),
                },
            }
        }
        Ok(())
    }
}

impl StatePatch {
    /// How many bytes the operations add to `state`'s compact JSON (negative: remove), read from `state`
    /// without changing it; `state_bytes` is its current length. Fails as `apply` fails. `None` when an
    /// operation reaches what an earlier one changed: only applying them in order tells then.
    pub fn size_change(&self, state: &Json, state_bytes: usize) -> Result<Option<i64>, String> {
        if !self.reads_only_untouched() {
            return Ok(None);
        }
        // Bytes of the members themselves, then the commas between them: the members an object or a list
        // gains or loses, counted per container, so ops on siblings add up (a key removed, another added).
        let mut change: i64 = 0;
        let mut members: BTreeMap<String, (usize, i64)> = BTreeMap::new();
        let mut count = |path: &[Json], now: usize, delta: i64| {
            let key = serde_json::to_string(path).expect("a path serializes");
            members.entry(key).or_insert((now, 0)).1 += delta;
        };
        for op in &self.ops {
            change += match op {
                PatchOp::Set { path, value } => match path.split_last() {
                    None => len(value) - state_bytes as i64,
                    Some((last, parent)) => match (walk_ref(state, parent)?, last) {
                        (Json::Object(map), Json::String(key)) => match map.get(key) {
                            Some(old) => len(value) - len(old),
                            None => {
                                count(parent, map.len(), 1);
                                entry_len(key, value)
                            }
                        },
                        (Json::Array(items), Json::Number(n)) => {
                            let old = n
                                .as_u64()
                                .and_then(|i| items.get(i as usize))
                                .ok_or_else(|| format!("no item {n} to set"))?;
                            len(value) - len(old)
                        }
                        _ => return Err(format!("cannot set {last} here")),
                    },
                },
                PatchOp::Append { path, values } => match walk_ref(state, path)? {
                    Json::Array(items) => {
                        count(path, items.len(), values.len() as i64);
                        values.iter().map(len).sum::<i64>()
                    }
                    _ => return Err("append needs an array".into()),
                },
                PatchOp::Remove { path } => match path.split_last() {
                    Some((Json::String(key), parent)) => match walk_ref(state, parent)? {
                        Json::Object(map) => match map.get(key) {
                            Some(old) => {
                                count(parent, map.len(), -1);
                                -entry_len(key, old)
                            }
                            None => 0,
                        },
                        _ => return Err("remove needs an object".into()),
                    },
                    _ => return Err("remove needs an object key".into()),
                },
                PatchOp::Splice { path, at, delete, insert } => match (walk_ref(state, path)?, insert) {
                    (Json::Array(items), Json::Array(values)) => {
                        let end = at
                            .checked_add(*delete)
                            .filter(|end| *end <= items.len())
                            .ok_or("splice deletes past the end")?;
                        count(path, items.len(), values.len() as i64 - *delete as i64);
                        values.iter().map(len).sum::<i64>() - items[*at..end].iter().map(len).sum::<i64>()
                    }
                    (Json::String(text), Json::String(insert)) => {
                        let byte = |chars: usize| {
                            text.char_indices().map(|(i, _)| i).chain(std::iter::once(text.len())).nth(chars)
                        };
                        let start = byte(*at).ok_or("splice starts past the end")?;
                        let end = at.checked_add(*delete).and_then(byte).ok_or("splice deletes past the end")?;
                        text_len(insert) - text_len(&text[start..end])
                    }
                    _ => return Err("splice needs a string and text, or an array and items".into()),
                },
            };
        }
        for (now, delta) in members.into_values() {
            let after = usize::try_from(now as i64 + delta).map_err(|_| "a container loses more members than it has")?;
            change += commas(after) - commas(now);
        }
        Ok(Some(change))
    }

    /// Whether each operation reads only what the earlier ones left as it was: none of them changed the
    /// operation's place or a place above it, and an operation on a list or an object does not cover what an
    /// earlier one changed inside it, but for items appended, or spliced after the items changed. The state
    /// diff writes its patches so.
    fn reads_only_untouched(&self) -> bool {
        const MAX_OPS: usize = 256;
        if self.ops.len() > MAX_OPS {
            return false;
        }
        self.ops.iter().enumerate().all(|(k, later)| {
            self.ops[..k].iter().all(|earlier| {
                let (before, after) = (earlier.path(), later.path());
                if after.starts_with(before) {
                    return false;
                }
                if !before.starts_with(after) {
                    return true;
                }
                match later {
                    PatchOp::Append { .. } => true,
                    PatchOp::Splice { at, .. } => {
                        before[after.len()].as_u64().is_some_and(|index| (index as usize) < *at)
                    }
                    _ => false,
                }
            })
        })
    }
}

impl PatchOp {
    fn path(&self) -> &[Json] {
        match self {
            PatchOp::Set { path, .. }
            | PatchOp::Append { path, .. }
            | PatchOp::Remove { path }
            | PatchOp::Splice { path, .. } => path,
        }
    }
}

/// The length of `value` as compact JSON, as `serde_json::to_vec` writes it, without the buffer.
pub fn json_len(value: &Json) -> usize {
    struct Count(usize);
    impl std::io::Write for Count {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0 += buf.len();
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut count = Count(0);
    serde_json::to_writer(&mut count, value).expect("a JSON value serializes");
    count.0
}

fn len(value: &Json) -> i64 {
    json_len(value) as i64
}

/// A string's characters as JSON writes them (escaped), without the quotes.
fn text_len(text: &str) -> i64 {
    len(&Json::String(text.to_owned())) - 2
}

/// `"key":value` in an object.
fn entry_len(key: &str, value: &Json) -> i64 {
    text_len(key) + 3 + len(value)
}

fn commas(items: usize) -> i64 {
    items.saturating_sub(1) as i64
}

fn walk_ref<'a>(mut at: &'a Json, path: &[Json]) -> Result<&'a Json, String> {
    for key in path {
        at = match (at, key) {
            (Json::Object(map), Json::String(k)) => map.get(k).ok_or_else(|| format!("no key {k}"))?,
            (Json::Array(items), Json::Number(n)) => n
                .as_u64()
                .and_then(|i| items.get(i as usize))
                .ok_or_else(|| format!("no item {n}"))?,
            (_, k) => return Err(format!("cannot step into {k}")),
        };
    }
    Ok(at)
}

fn walk<'a>(mut at: &'a mut Json, path: &[Json]) -> Result<&'a mut Json, String> {
    for key in path {
        at = match (at, key) {
            (Json::Object(map), Json::String(k)) => {
                map.get_mut(k).ok_or_else(|| format!("no key {k}"))?
            }
            (Json::Array(items), Json::Number(n)) => n
                .as_u64()
                .and_then(|i| items.get_mut(i as usize))
                .ok_or_else(|| format!("no item {n}"))?,
            (_, k) => return Err(format!("cannot step into {k}")),
        };
    }
    Ok(at)
}

/// Who claims work eagerly, and which effect or entity types it serves.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct EagerClaim {
    pub worker: String,
    #[serde(default)]
    pub types: Vec<String>,
}

/// The owner of a hosted entity asks for the items after `after_seq`; the
/// call also renews its lease.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct InboxPoll {
    pub entity: EntityKey,
    pub token: u64,
    pub after_seq: u64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct InboxBatch {
    pub items: Vec<Item>,
    pub lease_expires_at: Millis,
    /// The build this entity should move to: the owner's build is not its
    /// target and nothing pins it there. The owner moves it when idle.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub move_to: Option<String>,
    /// The server's clock when it answered: the owner's clock for the
    /// entity, as a Temporal Workflow's time is the server's.
    #[serde(default)]
    pub now_ms: Millis,
}

/// One event read from an entity's log. `cursor` orders durable and
/// ephemeral events together: a durable event's cursor is `seq << 20`, an
/// ephemeral one sits between the durable event before it and the next.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct EventRead {
    pub cursor: u64,
    pub durable: bool,
    pub at: Millis,
    pub data: Json,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct EventsPage {
    pub events: Vec<EventRead>,
    /// The cursor to read after next time.
    pub next: u64,
    /// Durable events before this cursor were trimmed and cannot be read.
    pub first_available: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ended: Option<Ended>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct EntityStatus {
    pub entity: EntityKey,
    pub version: u64,
    pub active: bool,
    pub leased: bool,
    pub inbox_len: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ended: Option<Ended>,
    /// Failed activations in a row.
    #[serde(default)]
    pub failures: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub paused: Option<Paused>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct StateBlob {
    pub schema: u32,
    pub state: Json,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CommitReply {
    pub version: u64,
    /// True when this was a retry of a commit that had already landed.
    pub duplicate: bool,
    /// With `CommitRequest::eager`: the effects this commit scheduled, claimed
    /// for the committing worker as `poll_effect` claims them. They stay in the
    /// durable outbox: a worker that never completes one loses it at its
    /// deadline, and the effect is retried by any worker.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub effects: Vec<EffectTask>,
}

/// The answer to an effect completion. With `activate`, the completing
/// worker also gets the entity's lease when the result made it ready and
/// nobody holds it: it applies the result itself, with no dispatch hop.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CompleteReply {
    pub accepted: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub activation: Option<Activation>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Rehydration {
    pub entity: EntityKey,
    pub version: u64,
    pub snapshot: Option<Snapshot>,
    pub log: Vec<LogEntry>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct EffectTask {
    pub effect_id: String,
    pub entity: EntityKey,
    pub name: String,
    pub input: Json,
    pub attempt: u32,
    pub deadline: Millis,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum EffectResult {
    Ok { output: Json },
    Err { error: String, retryable: bool },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SendReply {
    pub seq: u64,
    pub duplicate: bool,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct EntityView {
    pub entity: EntityKey,
    pub version: u64,
    pub inbox: Vec<Item>,
    pub snapshot: Option<Snapshot>,
    pub log_len: usize,
    pub blocked: Option<String>,
    pub leased: bool,
    pub effects: Vec<Effect>,
    pub timers: Vec<Timer>,
}
