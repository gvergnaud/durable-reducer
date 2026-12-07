//! A hosted worker's plumbing, in Rust: the poll for new entities, each owned entity's lease renewal
//! (its inbox long-poll), its commit queue (grouped, in call order, one in flight per entity), the state
//! patch, ephemeral events, and commits of many entities sent together in one request.
//!
//! The language binding (Python, Node) runs the entities' code and talks to the host without waiting: it
//! queues commits and publishes with an id, and reads what happened as [`Event`]s, woken by `wake`
//! (Python: a byte on a pipe its event loop watches). No call from the binding blocks on the network.

use durable_client::{Client, ClientError};
use durable_engine::{
    CommitReply, CommitRequest, EndSpec, EndStatus, EntityKey, InboxPoll, Outcome, SendSpec, StateBlob,
    StatePatch, TimerSpec, UpdateResult,
};
use serde::Deserialize;
use serde_json::Value;
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{mpsc, oneshot, watch};

#[derive(Clone, Debug)]
pub struct HostConfig {
    pub url: String,
    pub types: Vec<String>,
    pub name: String,
    pub deployment: Option<String>,
    pub build: Option<String>,
    pub poll_wait_ms: u64,
    pub renew_wait_ms: u64,
    pub retry_for_ms: u64,
    pub max_entities: usize,
    /// Send the commits of many entities that are ready at once in one request (`/v1/commits`).
    pub batch_commits: bool,
    /// JSON Pointers to strings of the entity's state that hold JSON text (a serialized checkpoint):
    /// stored parsed, so a commit's patch carries what changed inside them (new messages), not the
    /// whole text again. The entity's code sends and gets them back as text.
    pub json_text_fields: Vec<String>,
}

/// Parse the strings at `fields` that hold JSON text, in place.
pub fn unfold(state: &mut Value, fields: &[String]) {
    for field in fields {
        if let Some(slot) = state.pointer_mut(field) {
            if let Value::String(text) = slot {
                if let Ok(parsed) = serde_json::from_str::<Value>(text) {
                    *slot = parsed;
                }
            }
        }
    }
}

/// [`unfold`] undone: the values at `fields` back to JSON text, in place.
pub fn fold(state: &mut Value, fields: &[String]) {
    for field in fields {
        if let Some(slot) = state.pointer_mut(field) {
            if !slot.is_string() {
                *slot = Value::String(serde_json::to_string(slot).expect("serializable"));
            }
        }
    }
}

/// What the host tells the binding, in order.
#[derive(Debug)]
pub enum Event {
    /// A new entity is ours: its activation (JSON) and last committed state (JSON), to start its code.
    Owned { key: String, activation: String, state: Option<String>, schema: Option<u32> },
    /// New inbox items (a JSON array of items), the build it should move to, the server's clock.
    Items { key: String, items: String, move_to: Option<String>, now_ms: u64 },
    /// The lease is gone: another owner has the entity, or it ended.
    Lost { key: String },
    /// A queued commit (its version) or ephemeral event (its cursor) landed.
    Landed { id: u64, value: u64 },
    /// A queued commit or publish failed; `lost` when the lease went with it.
    Failed { id: u64, code: String, message: String, lost: bool },
    /// Something the binding may log.
    Log { event: String, detail: String },
}

fn one() -> u32 {
    1
}

/// One `commit` call of the entity's code, as the binding hands it over (JSON).
#[derive(Debug, Deserialize)]
pub struct Change {
    /// Whether `state` carries a new state (a `null` state is a state too).
    #[serde(default)]
    pub has_state: bool,
    #[serde(default)]
    pub state: Value,
    #[serde(default = "one")]
    pub schema: u32,
    #[serde(default)]
    pub consume: Option<u64>,
    #[serde(default)]
    pub events: Vec<Value>,
    #[serde(default)]
    pub update_results: Vec<UpdateResult>,
    #[serde(default)]
    pub active: Option<bool>,
    #[serde(default)]
    pub pin: Option<bool>,
    #[serde(default)]
    pub end: Option<EndStatus>,
    #[serde(default)]
    pub output: Value,
    #[serde(default)]
    pub sends: Vec<SendSpec>,
    #[serde(default)]
    pub timers: Vec<TimerSpec>,
    #[serde(default)]
    pub cancel_timers: Vec<String>,
    #[serde(default)]
    pub promises: Vec<String>,
}

impl Change {
    /// A commit that must leave alone, not grouped with others.
    fn alone(&self) -> bool {
        self.end.is_some()
            || self.active.is_some()
            || self.pin.is_some()
            || !self.timers.is_empty()
            || !self.cancel_timers.is_empty()
    }
}

pub enum Pending {
    Commit(u64, Change),
    Ephemeral(u64, Value),
}

struct EntityState {
    version: u64,
    consumed: u64,
    delivered: u64,
    state: Option<Value>,
    schema: Option<u32>,
    lost: bool,
    ended: bool,
    pending: VecDeque<Pending>,
    flushing: bool,
}

struct Entity {
    key: EntityKey,
    name: String,
    token: u64,
    st: Mutex<EntityState>,
    stop: watch::Sender<bool>,
}

type BatchItem = (CommitRequest, oneshot::Sender<Result<CommitReply, ClientError>>);

pub struct Host {
    cfg: HostConfig,
    client: Client,
    entities: Mutex<HashMap<String, Arc<Entity>>>,
    events: Mutex<Vec<Event>>,
    wake: Box<dyn Fn() + Send + Sync>,
    running: AtomicBool,
    aborts: watch::Sender<u64>,
    batcher: Mutex<Option<mpsc::UnboundedSender<BatchItem>>>,
    rt: tokio::runtime::Handle,
    /// Commits sent, and the requests that carried them (fewer when batched).
    pub commits_sent: AtomicU64,
    pub commit_requests: AtomicU64,
    /// How long an entity's flusher waits after a commit lands before it takes the next group
    /// (`DURABLE_FLUSH_LINGER_US`): the owner's next commits, queued on its loop's next turns, join it. 2 ms
    /// by default: on S3, 0 / 0.5 / 2 / 5 ms gave 146 / 119 / 102 / 102 KB stored per turn and 1366 / 1171 /
    /// 1063 / 1063 commit requests for 150 turns.
    flush_linger: Duration,
}

fn lost_code(code: &str) -> bool {
    matches!(code, "stale_lease" | "ended" | "version_conflict")
}

impl Host {
    pub fn new(cfg: HostConfig, rt: tokio::runtime::Handle, wake: Box<dyn Fn() + Send + Sync>) -> Arc<Self> {
        let client = Client::new(cfg.url.clone())
            .with_retry_for(Duration::from_millis(cfg.retry_for_ms))
            .with_deployment(cfg.deployment.clone())
            .with_build(cfg.build.clone());
        Arc::new(Self {
            cfg,
            client,
            entities: Mutex::new(HashMap::new()),
            events: Mutex::new(Vec::new()),
            wake,
            running: AtomicBool::new(false),
            aborts: watch::Sender::new(0),
            batcher: Mutex::new(None),
            rt,
            commits_sent: AtomicU64::new(0),
            commit_requests: AtomicU64::new(0),
            flush_linger: Duration::from_micros(
                std::env::var("DURABLE_FLUSH_LINGER_US").ok().and_then(|v| v.parse().ok()).unwrap_or(2_000),
            ),
        })
    }

    fn emit(&self, event: Event) {
        let was_empty = {
            let mut q = self.events.lock().unwrap();
            q.push(event);
            q.len() == 1
        };
        // One wake per batch of events: the binding drains them all at once.
        if was_empty {
            (self.wake)();
        }
    }

    fn log(&self, event: &str, detail: String) {
        self.emit(Event::Log { event: event.into(), detail });
    }

    /// Everything that happened since the last call, in order.
    pub fn take_events(&self) -> Vec<Event> {
        std::mem::take(&mut *self.events.lock().unwrap())
    }

    pub fn owned(&self) -> Vec<String> {
        self.entities.lock().unwrap().keys().cloned().collect()
    }

    /// Start taking entities (and the commit batcher).
    pub fn start(self: &Arc<Self>) {
        self.running.store(true, Ordering::SeqCst);
        if self.cfg.batch_commits {
            let (tx, rx) = mpsc::unbounded_channel();
            *self.batcher.lock().unwrap() = Some(tx);
            self.rt.spawn(batch_loop(self.clone(), rx));
        }
        self.rt.spawn(poll_loop(self.clone()));
    }

    /// Stop taking entities. Without `release`, drop every poll in flight as a dying process does: the
    /// server hands this worker's leases over at once.
    pub fn stop(&self, release: bool) {
        self.running.store(false, Ordering::SeqCst);
        if !release {
            self.aborts.send_modify(|n| *n += 1);
        }
    }

    /// Queue a commit of entity `key`; `Landed{id}` or `Failed{id}` follows.
    pub fn commit(self: &Arc<Self>, key: &str, id: u64, change: Change) {
        self.queue(key, Pending::Commit(id, change));
    }

    /// Queue an ephemeral event, in order with the commits.
    pub fn publish(self: &Arc<Self>, key: &str, id: u64, data: Value) {
        self.queue(key, Pending::Ephemeral(id, data));
    }

    fn queue(self: &Arc<Self>, key: &str, item: Pending) {
        self.queue_many(key, vec![item]);
    }

    /// Queue what the entity's code committed and published in one turn of its event loop, in order: they
    /// group as they would have, had the flush waited for that turn to end.
    pub fn queue_many(self: &Arc<Self>, key: &str, items: Vec<Pending>) {
        let ids = |items: &[Pending]| -> Vec<u64> {
            items.iter().map(|p| match p { Pending::Commit(id, _) | Pending::Ephemeral(id, _) => *id }).collect()
        };
        let Some(entity) = self.entities.lock().unwrap().get(key).cloned() else {
            for id in ids(&items) {
                self.emit(Event::Failed { id, code: "stale_lease".into(), message: format!("{key} is not owned"), lost: true });
            }
            return;
        };
        let start = {
            let mut st = entity.st.lock().unwrap();
            if st.lost {
                drop(st);
                for id in ids(&items) {
                    self.emit(Event::Failed { id, code: "stale_lease".into(), message: format!("{key}: lease lost"), lost: true });
                }
                return;
            }
            st.pending.extend(items);
            !std::mem::replace(&mut st.flushing, true)
        };
        if start {
            self.rt.spawn(flush(self.clone(), entity));
        }
    }

    /// The entity's code returned (or was cancelled): report a failure, else release the lease (when
    /// `release`), and stop renewing it.
    pub fn finish(self: &Arc<Self>, key: &str, failure: Option<String>, release: bool) {
        let Some(entity) = self.entities.lock().unwrap().remove(key) else { return };
        let _ = entity.stop.send(true);
        let host = self.clone();
        self.rt.spawn(async move {
            let (lost, ended) = {
                let st = entity.st.lock().unwrap();
                (st.lost, st.ended)
            };
            if lost || ended {
                return;
            }
            let r = match failure {
                Some(error) => host.client.fail_activation(&entity.key, entity.token, &error).await,
                None if release => host.client.release(&entity.key, entity.token).await.map(|_| ()),
                None => Ok(()),
            };
            if let Err(e) = r {
                host.log("finish_error", format!("{}: {e}", entity.name));
            }
        });
    }
}

async fn poll_loop(host: Arc<Host>) {
    let mut aborted = host.aborts.subscribe();
    let mut backoff = Duration::from_millis(50);
    while host.running.load(Ordering::SeqCst) {
        if host.entities.lock().unwrap().len() >= host.cfg.max_entities {
            tokio::time::sleep(Duration::from_millis(50)).await;
            continue;
        }
        let r = tokio::select! {
            r = host.client.poll_hosted_activation(&host.cfg.name, &host.cfg.types, host.cfg.poll_wait_ms) => r,
            _ = aborted.changed() => return,
        };
        match r {
            Ok(Some(act)) if host.running.load(Ordering::SeqCst) => {
                backoff = Duration::from_millis(50);
                host.rt.spawn(own(host.clone(), act));
            }
            Ok(_) => backoff = Duration::from_millis(50),
            Err(e) => {
                host.log("poll_error", e.to_string());
                tokio::time::sleep(backoff).await;
                backoff = (backoff * 2).min(Duration::from_secs(2));
            }
        }
    }
}

async fn own(host: Arc<Host>, act: durable_engine::Activation) {
    let key = act.entity.to_string();
    let r = match host.client.rehydrate(&act.entity).await {
        Ok(r) => r,
        Err(e) => {
            host.log("own_failed", format!("{key}: {e}"));
            return;
        }
    };
    if r.version != act.version {
        host.log("own_failed", format!("{key}: rehydration at v{}, activation at v{}", r.version, act.version));
        return;
    }
    let consumed = if act.items.is_empty() { act.through_seq } else { act.through_seq - act.items.len() as u64 };
    let (state, schema) = match r.snapshot {
        Some(s) => (Some(s.state), Some(s.schema)),
        None => (None, None),
    };
    let entity = Arc::new(Entity {
        key: act.entity.clone(),
        name: key.clone(),
        token: act.token,
        st: Mutex::new(EntityState {
            version: act.version,
            consumed,
            delivered: act.through_seq,
            state: state.clone(),
            schema,
            lost: false,
            ended: false,
            pending: VecDeque::new(),
            flushing: false,
        }),
        stop: watch::Sender::new(false),
    });
    host.entities.lock().unwrap().insert(key.clone(), entity.clone());
    host.emit(Event::Owned {
        key: key.clone(),
        activation: serde_json::to_string(&act).expect("serializable"),
        state: state.map(|mut s| {
            fold(&mut s, &host.cfg.json_text_fields);
            serde_json::to_string(&s).expect("serializable")
        }),
        schema,
    });
    renew(host, entity).await;
}

/// Renew the lease and stream new inbox items, until the lease is lost or the entity is finished.
async fn renew(host: Arc<Host>, entity: Arc<Entity>) {
    let mut aborted = host.aborts.subscribe();
    let stop = entity.stop.subscribe();
    let mut failures = 0;
    let mut move_to: Option<String> = None;
    loop {
        let after_seq = {
            let st = entity.st.lock().unwrap();
            if st.lost {
                return;
            }
            st.delivered
        };
        if *stop.borrow() {
            return;
        }
        let poll = InboxPoll { entity: entity.key.clone(), token: entity.token, after_seq };
        // A finished entity's poll is not dropped, only left to end: the server reads a dropped inbox poll
        // as a dead worker and releases every lease the worker holds. Only a dying host drops them.
        let r = tokio::select! {
            r = host.client.poll_inbox(&poll, host.cfg.renew_wait_ms) => r,
            _ = aborted.changed() => return,
        };
        if *stop.borrow() {
            return;
        }
        match r {
            Ok(batch) => {
                failures = 0;
                let fresh: Vec<_> = {
                    let mut st = entity.st.lock().unwrap();
                    let fresh: Vec<_> = batch.items.into_iter().filter(|i| i.seq > st.delivered).collect();
                    if let Some(last) = fresh.last() {
                        st.delivered = last.seq;
                    }
                    fresh
                };
                if !fresh.is_empty() || batch.move_to != move_to {
                    move_to = batch.move_to.clone();
                    host.emit(Event::Items {
                        key: entity.name.clone(),
                        items: serde_json::to_string(&fresh).expect("serializable"),
                        move_to: batch.move_to,
                        now_ms: batch.now_ms,
                    });
                }
            }
            Err(e) if matches!(e.code(), "stale_lease" | "ended" | "not_found") => {
                lose(&host, &entity);
                return;
            }
            Err(e) => {
                failures += 1;
                if failures > 3 {
                    host.log("renew_failed", format!("{}: {e}", entity.name));
                    lose(&host, &entity);
                    return;
                }
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        }
    }
}

/// The lease is gone: every queued commit fails, and the binding hears it once.
fn lose(host: &Host, entity: &Entity) {
    let pending: Vec<Pending> = {
        let mut st = entity.st.lock().unwrap();
        if st.lost {
            return;
        }
        st.lost = true;
        st.pending.drain(..).collect()
    };
    for p in pending {
        let id = match p {
            Pending::Commit(id, _) | Pending::Ephemeral(id, _) => id,
        };
        host.emit(Event::Failed { id, code: "stale_lease".into(), message: format!("{}: lease lost", entity.name), lost: true });
    }
    host.emit(Event::Lost { key: entity.name.clone() });
}

enum Group {
    Ephemeral(u64, Value),
    Commits(Vec<(u64, Change)>),
}

fn take_group(pending: &mut VecDeque<Pending>) -> Option<Group> {
    match pending.pop_front()? {
        Pending::Ephemeral(id, data) => Some(Group::Ephemeral(id, data)),
        Pending::Commit(id, change) => {
            let alone = change.alone();
            let mut group = vec![(id, change)];
            if !alone {
                while let Some(Pending::Commit(_, next)) = pending.front() {
                    if next.alone() {
                        break;
                    }
                    let Some(Pending::Commit(id, change)) = pending.pop_front() else { unreachable!() };
                    group.push((id, change));
                }
            }
            Some(Group::Commits(group))
        }
    }
}

/// Send the entity's pending commits, grouped, one group at a time, until none is left.
async fn flush(host: Arc<Host>, entity: Arc<Entity>) {
    let mut sent = false;
    loop {
        if sent && !host.flush_linger.is_zero() {
            tokio::time::sleep(host.flush_linger).await;
        }
        sent = true;
        let group = {
            let mut st = entity.st.lock().unwrap();
            match take_group(&mut st.pending) {
                Some(g) if !st.lost => g,
                _ => {
                    st.flushing = false;
                    return;
                }
            }
        };
        match group {
            Group::Ephemeral(id, data) => match host.client.publish_ephemeral(&entity.key, entity.token, &data).await {
                Ok(cursor) => host.emit(Event::Landed { id, value: cursor }),
                Err(e) if e.code() == "stale_lease" => {
                    host.emit(Event::Failed { id, code: e.code().into(), message: e.to_string(), lost: true });
                    lose(&host, &entity);
                }
                // Lost to its readers only: nothing durable depends on it.
                Err(e) => host.emit(Event::Failed { id, code: e.code().into(), message: e.to_string(), lost: false }),
            },
            Group::Commits(changes) => {
                let ids: Vec<u64> = changes.iter().map(|(id, _)| *id).collect();
                match send(&host, &entity, changes).await {
                    Ok(version) => {
                        for id in ids {
                            host.emit(Event::Landed { id, value: version });
                        }
                    }
                    Err(e) => {
                        let lost = lost_code(e.code());
                        for id in ids {
                            host.emit(Event::Failed { id, code: e.code().into(), message: e.to_string(), lost });
                        }
                        // What was queued after it fails with it: no later commit lands over the hole.
                        let rest: Vec<Pending> = entity.st.lock().unwrap().pending.drain(..).collect();
                        for p in rest {
                            let id = match p {
                                Pending::Commit(id, _) | Pending::Ephemeral(id, _) => id,
                            };
                            host.emit(Event::Failed { id, code: e.code().into(), message: e.to_string(), lost });
                        }
                        if lost {
                            lose(&host, &entity);
                        }
                    }
                }
            }
        }
    }
}

async fn send(host: &Arc<Host>, entity: &Entity, changes: Vec<(u64, Change)>) -> Result<u64, ClientError> {
    let (base_version, mut through, old_state, old_schema) = {
        let st = entity.st.lock().unwrap();
        (st.version, st.consumed, st.state.clone(), st.schema)
    };
    let mut outcome = Outcome::default();
    let mut new_state: Option<(Value, u32)> = None;
    let count = changes.len();
    let mut ended = false;
    for (i, (_, change)) in changes.into_iter().enumerate() {
        if let Some(c) = change.consume {
            through = through.max(c);
        }
        outcome.update_results.extend(change.update_results);
        outcome.events.extend(change.events);
        outcome.sends.extend(change.sends);
        outcome.promises.extend(change.promises);
        if change.has_state {
            let mut state = change.state;
            unfold(&mut state, &host.cfg.json_text_fields);
            new_state = Some((state, change.schema));
        }
        // A group of one carries its own flags; a group of many has none (they leave alone).
        if i + 1 == count {
            outcome.timers = change.timers;
            outcome.cancel_timers = change.cancel_timers;
            outcome.active = change.active;
            outcome.pin = change.pin;
            if let Some(status) = change.end {
                outcome.end = Some(EndSpec { status, output: change.output });
                ended = true;
            }
        }
    }
    let mut req = CommitRequest {
        entity: entity.key.clone(),
        token: entity.token,
        base_version,
        through_seq: through,
        outcome,
        outcome_hash: String::new(),
        state: None,
        state_patch: None,
        hosted: true,
        eager: None,
    };
    if let Some((state, schema)) = &new_state {
        match &old_state {
            Some(old @ Value::Object(_)) if state.is_object() => {
                // The change only: what the server stores grows with it, not with the state.
                let ops = durable_patch::diff(old, state);
                if !ops.is_empty() || Some(*schema) != old_schema {
                    req.state_patch = Some(StatePatch { schema: *schema, ops });
                }
            }
            _ => req.state = Some(StateBlob { schema: *schema, state: state.clone() }),
        }
        dump_state(&entity.key, state);
    }
    let reply = commit(host, req).await?;
    host.commits_sent.fetch_add(count as u64, Ordering::Relaxed);
    let mut st = entity.st.lock().unwrap();
    st.version = reply.version;
    st.consumed = through;
    if let Some((state, schema)) = new_state {
        st.state = Some(state);
        st.schema = Some(schema);
    }
    if ended {
        st.ended = true;
    }
    Ok(reply.version)
}

/// Bench only: with `DURABLE_DUMP_STATES=<file>`, each state an entity commits, as a JSON line
/// `{"type","id","state"}`; the patch bench (`crates/patch/benches`) replays them.
fn dump_state(key: &EntityKey, state: &Value) {
    use std::io::Write;
    static FILE: std::sync::OnceLock<Option<Mutex<std::fs::File>>> = std::sync::OnceLock::new();
    let file = FILE.get_or_init(|| {
        let path = std::env::var_os("DURABLE_DUMP_STATES")?;
        std::fs::OpenOptions::new().create(true).append(true).open(path).ok().map(Mutex::new)
    });
    if let Some(file) = file {
        let line = serde_json::json!({"type": key.ty, "id": key.id, "state": state});
        let _ = writeln!(file.lock().unwrap(), "{line}");
    }
}

async fn commit(host: &Arc<Host>, req: CommitRequest) -> Result<CommitReply, ClientError> {
    let batcher = host.batcher.lock().unwrap().clone();
    match batcher {
        Some(tx) => {
            let (reply_tx, reply_rx) = oneshot::channel();
            if tx.send((req, reply_tx)).is_err() {
                return Err(ClientError::Unavailable("the commit batcher stopped".into()));
            }
            reply_rx.await.unwrap_or_else(|_| Err(ClientError::Unavailable("the commit batcher stopped".into())))
        }
        None => {
            host.commit_requests.fetch_add(1, Ordering::Relaxed);
            host.client.commit(&req).await
        }
    }
}

/// Commits of many entities that are ready at once leave in one request; one alone goes as usual.
async fn batch_loop(host: Arc<Host>, mut rx: mpsc::UnboundedReceiver<BatchItem>) {
    const MAX: usize = 64;
    while let Some(first) = rx.recv().await {
        let mut batch = vec![first];
        // One yield: the flushers woken by the same Python tick queue theirs before the batch leaves.
        tokio::task::yield_now().await;
        while batch.len() < MAX {
            match rx.try_recv() {
                Ok(item) => batch.push(item),
                Err(_) => break,
            }
        }
        host.commit_requests.fetch_add(1, Ordering::Relaxed);
        let host = host.clone();
        // In flight concurrently: one slow batch does not hold the next entities' commits.
        tokio::spawn(async move {
            if batch.len() == 1 {
                let (req, reply) = batch.pop().unwrap();
                let _ = reply.send(host.client.commit(&req).await);
                return;
            }
            let (reqs, replies): (Vec<_>, Vec<_>) = batch.into_iter().unzip();
            match host.client.commit_batch(&reqs).await {
                Ok(results) => {
                    for (reply, r) in replies.into_iter().zip(results) {
                        let _ = reply.send(r);
                    }
                }
                Err(e) => {
                    for reply in replies {
                        let _ = reply.send(Err(e.clone()));
                    }
                }
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A checkpoint held as JSON text is stored parsed, so a step that adds a message patches in that message
    /// alone; folded back, the code gets text that parses to the same checkpoint.
    #[test]
    fn a_json_text_field_is_stored_parsed_and_given_back_as_text() {
        let fields = vec!["/run/checkpoint".to_owned(), "/missing".to_owned(), "/run/plain".to_owned()];
        let state = |messages: &[&str]| {
            let checkpoint = serde_json::json!({"context": {"messages": messages}, "turn": 1});
            serde_json::json!({"run": {"checkpoint": checkpoint.to_string(), "plain": "not json {", "n": 1}})
        };
        let (mut old, mut new) = (state(&["a"; 50]), state(&[&["a"; 50][..], &["b"]].concat()));
        unfold(&mut old, &fields);
        unfold(&mut new, &fields);
        assert!(old["run"]["checkpoint"].is_object());
        assert_eq!(old["run"]["plain"], "not json {", "text that is no JSON stays text");
        let ops = durable_patch::diff(&old, &new);
        assert_eq!(serde_json::to_value(&ops).unwrap(), serde_json::json!([{"op": "add", "path": "/run/checkpoint/context/messages/50", "value": "b"}]));
        let mut folded = new.clone();
        fold(&mut folded, &fields);
        let text = folded["run"]["checkpoint"].as_str().unwrap();
        assert_eq!(serde_json::from_str::<Value>(text).unwrap(), new["run"]["checkpoint"]);
    }

    fn change(alone: bool) -> Change {
        let json = if alone { serde_json::json!({ "active": true }) } else { serde_json::json!({ "events": [1] }) };
        serde_json::from_value(json).unwrap()
    }

    /// Over random queues of commits (alone or not) and ephemeral events: the groups come out in queue order,
    /// each item once; an ephemeral event and a commit that must leave alone are groups of their own; the other
    /// commits group with the ones right after them, up to the next one that cannot.
    #[test]
    fn groups_keep_the_queue_order_and_leave_alone_what_must() {
        let mut seed: u64 = 0x9E37_79B9_7F4A_7C15;
        let mut next = move || {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed
        };
        for _ in 0..10_000 {
            let len = (next() % 12) as u64;
            let mut kinds = Vec::new();
            let mut pending = VecDeque::new();
            for id in 0..len {
                let kind = next() % 3;
                kinds.push(kind);
                pending.push_back(match kind {
                    0 => Pending::Ephemeral(id, Value::Null),
                    1 => Pending::Commit(id, change(true)),
                    _ => Pending::Commit(id, change(false)),
                });
            }
            let mut seen = Vec::new();
            while let Some(group) = take_group(&mut pending) {
                match group {
                    Group::Ephemeral(id, _) => seen.push(vec![id]),
                    Group::Commits(changes) => seen.push(changes.iter().map(|(id, _)| *id).collect()),
                }
            }
            let flat: Vec<u64> = seen.iter().flatten().copied().collect();
            assert_eq!(flat, (0..len).collect::<Vec<_>>(), "each item once, in queue order");
            for group in &seen {
                let first = group[0] as usize;
                if kinds[first] != 2 {
                    assert_eq!(group.len(), 1, "an ephemeral event or a commit that must leave alone goes alone");
                    continue;
                }
                assert!(group.iter().all(|id| kinds[*id as usize] == 2), "only groupable commits group");
                let after = *group.last().unwrap() as usize + 1;
                assert!(after == kinds.len() || kinds[after] != 2, "a group takes every groupable commit after it");
            }
        }
    }
}
