//! The HTTP server: a thin adapter from JSON over HTTP to the node's `Core`.
//!
//! A request locks the core, decides and applies its command in memory, and
//! gets a *gated* reply: it is sent only once the store holds every record
//! up to the reply's LSN (the output gate). One flusher thread appends what
//! the core queued, so requests that arrive during an append share the next
//! one (group commit): one fsync, or one Postgres transaction, per batch.
//!
//! Two ways to run:
//!
//! - one node on a data dir (`start`): the file WAL. Crash-only: if an
//!   append fails, the server answers 503 and calls `on_down` (the binary
//!   exits; the next start recovers from the disk).
//! - a cluster on Postgres (`start_cluster`): every node follows the log; the
//!   one that holds the lease leads, writes its epoch at the end of the log
//!   and serves; the others answer 421 with the leader's address. A leader
//!   that loses its lease, or whose append is fenced or fails, drops its
//!   memory and rejoins as a follower (crash-only, in process).
//!
//! A *term* is one core between two such resets. Each request binds to the
//! term it ran in; if the term ends before its reply is durable, the reply
//! is dropped (503) and the client retries elsewhere.
//!
//! Long polls (activations, effects, update results) wait on a `Notify` that
//! fires when records are applied, with a short re-check period so timers
//! and lease expiry are seen too.

use axum::extract::{DefaultBodyLimit, Path, Query, Request, State};
use axum::http::StatusCode;
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use durable_engine::disk::FsDisk;
use durable_engine::*;
use durable_postgres::{PgConfig, PgStore};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{Receiver, RecvTimeoutError, Sender};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::{watch, Notify};

mod shards;
pub mod stream_plane;
pub(crate) mod v2;

pub use durable_postgres;

pub struct ServerConfig {
    pub data_dir: PathBuf,
    pub addr: SocketAddr,
    pub engine: Config,
    pub wal: WalConfig,
    /// Called once when the node goes down. The binary exits; an embedded
    /// dev server keeps answering 503.
    pub on_down: Option<Box<dyn Fn(&str) + Send + Sync>>,
    /// Bearer tokens and their roles; `None` = no auth (local dev).
    pub auth: Option<Auth>,
}

pub struct ClusterConfig {
    pub pg: PgConfig,
    /// Unique per node.
    pub node_id: String,
    /// The URL clients use to reach this node (sent to them as the leader
    /// hint).
    pub advertise: String,
    pub addr: SocketAddr,
    pub engine: Config,
    /// How long a leader's lease lasts; a dead leader is replaced after at
    /// most this long.
    pub lease_ms: u64,
    pub auth: Option<Auth>,
    /// How many shards the cluster runs (fixed per cluster, recorded in
    /// `<p>_shards`). 1: today's tables `<p>_*`; more: `<p>_s<k>_*`, one
    /// lease and log per shard, entities placed by `shard_of`.
    pub shards: usize,
    /// This node's index among the cluster's nodes, and their number: node i
    /// takes shard k's free lease at once when `k % n == i`, the others only
    /// after it stayed free for a whole lease, so the leaders spread.
    /// `None`: every node takes any free lease at once.
    pub place: Option<(usize, usize)>,
}

// ---------------------------------------------------------------------------
// Auth
// ---------------------------------------------------------------------------

/// What a token may do. Each role includes the ones before it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum AuthRole {
    /// send, update, read an update or an entity.
    Client,
    /// + activations, commits, snapshots, effects, block (on nondeterminism).
    Worker,
    /// + unblock, journal.
    Admin,
}

#[derive(Clone, Debug, Default)]
pub struct Auth {
    tokens: Vec<(String, AuthRole)>,
}

impl Auth {
    /// Lines of `<role> <token>` (`client`, `worker` or `admin`); blank lines
    /// and `#` comments are skipped.
    pub fn parse(text: &str) -> Result<Self, String> {
        let mut tokens = Vec::new();
        for (n, line) in text.lines().enumerate() {
            let line = line.trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            let (role, token) = line
                .split_once(char::is_whitespace)
                .ok_or(format!("line {}: <role> <token>", n + 1))?;
            let role = match role {
                "client" => AuthRole::Client,
                "worker" => AuthRole::Worker,
                "admin" => AuthRole::Admin,
                other => return Err(format!("line {}: unknown role {other}", n + 1)),
            };
            let token = token.trim();
            if token.len() < 16 {
                return Err(format!(
                    "line {}: a token needs at least 16 characters",
                    n + 1
                ));
            }
            tokens.push((token.to_string(), role));
        }
        if tokens.is_empty() {
            return Err("no token".into());
        }
        Ok(Self { tokens })
    }

    /// A token for calls one node makes to another (shards: outbox
    /// deliveries): the first with at least the worker role.
    fn internal_token(&self) -> Option<&str> {
        self.tokens.iter().find(|(_, r)| *r >= AuthRole::Worker).map(|(t, _)| t.as_str())
    }

    fn role_of(&self, token: &str) -> Option<AuthRole> {
        // Compare with every token, in constant time per token.
        let mut found = None;
        for (t, role) in &self.tokens {
            if ct_eq(t.as_bytes(), token.as_bytes()) {
                found = Some(*role);
            }
        }
        found
    }
}

fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

fn required_role(path: &str) -> Option<AuthRole> {
    Some(match path {
        "/v1/health" => return None,
        "/v1/send" | "/v1/update" | "/v1/entity" | "/v1/promises/resolve" => AuthRole::Client,
        p if p.starts_with("/v1/update/") => AuthRole::Client,
        "/v1/unblock" | "/v1/journal" | "/v1/delete" | "/v1/resume" | "/v1/pause" | "/v1/builds" => {
            AuthRole::Admin
        }
        "/v2/worker/stream" => AuthRole::Worker,
        p if p.starts_with("/v2/") => AuthRole::Client,
        _ => AuthRole::Worker,
    })
}

async fn authorize(State(s): State<Arc<Shared>>, req: Request, next: Next) -> Response {
    let Some(auth) = &s.auth else {
        return next.run(req).await;
    };
    let Some(needed) = required_role(req.uri().path()) else {
        return next.run(req).await;
    };
    let token = req
        .headers()
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "));
    let (status, code) = match token.map(|t| auth.role_of(t)) {
        None | Some(None) => (StatusCode::UNAUTHORIZED, "unauthorized"),
        Some(Some(role)) if role >= needed => return next.run(req).await,
        Some(Some(_)) => (StatusCode::FORBIDDEN, "forbidden"),
    };
    let message = format!("this call needs a {needed:?} token");
    (
        status,
        Json(json!({ "error": { "code": code, "message": message } })),
    )
        .into_response()
}

// ---------------------------------------------------------------------------
// Terms, the flusher, roles
// ---------------------------------------------------------------------------

/// What the flusher of a term has made durable, or why it stopped.
#[derive(Clone, Debug, Default)]
struct Flushed {
    lsn: Lsn,
    down: Option<String>,
}

struct Term {
    id: u64,
    core: Core,
    flushed: watch::Sender<Flushed>,
    kick: Sender<()>,
    /// Taken by the flusher thread when the term starts writing.
    kicked: Option<Receiver<()>>,
}

impl Term {
    fn new(id: u64, core: Core) -> Self {
        let (kick, kicked) = std::sync::mpsc::channel();
        let flushed = watch::channel(Flushed {
            lsn: core.durable(),
            down: None,
        })
        .0;
        Self {
            id,
            core,
            flushed,
            kick,
            kicked: Some(kicked),
        }
    }
}

struct Shared {
    metrics: Metrics,
    term: Mutex<Term>,
    changed: Notify,
    on_down: Option<Box<dyn Fn(&str) + Send + Sync>>,
    down_reported: Mutex<bool>,
    stopping: AtomicBool,
    leader_hint: Mutex<Option<String>>,
    auth: Option<Auth>,
    /// Entities on demand (`Config::evict_idle_ms`): a store handle that
    /// loads the rows of evicted entities, outside the term's lock.
    loader: Mutex<Option<Box<dyn Store>>>,
    on_demand: bool,
    /// Workers whose inbox poll dropped (they died), and when: their
    /// activation polls pending since then get nothing.
    gone: Mutex<HashMap<String, Instant>>,
    /// Sharded: fires with `changed`, for the polls that wait on every shard.
    wake: Option<Arc<Notify>>,
}

impl Shared {
    /// Records were applied, or a lease let go: wake the long polls.
    fn notify_changed(&self) {
        self.changed.notify_waiters();
        if let Some(w) = &self.wake {
            w.notify_waiters();
        }
    }
}

/// Append latency buckets, in seconds (Prometheus `le`).
const APPEND_BUCKETS: [f64; 10] = [0.0005, 0.001, 0.002, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 1.0];

/// What `/metrics` counts as the node runs; the engine's sizes are read at
/// scrape time.
#[derive(Default)]
struct Metrics {
    appends: AtomicU64,
    appended_records: AtomicU64,
    commits: AtomicU64,
    timers_fired: AtomicU64,
    append_micros: AtomicU64,
    append_buckets: [AtomicU64; APPEND_BUCKETS.len()],
    update_waiters: AtomicU64,
    /// Leases released because their owner's inbox poll dropped.
    dropped_releases: AtomicU64,
    /// Entities on demand: rows loaded back, and the time spent loading.
    entity_loads: AtomicU64,
    load_micros: AtomicU64,
    /// What the store wrote since it opened: records, then images.
    log_bytes_written: AtomicU64,
    image_bytes_written: AtomicU64,
    images_written: AtomicU64,
}

impl Metrics {
    fn written(&self, w: durable_engine::store::BytesWritten) {
        self.log_bytes_written.store(w.log, Ordering::Relaxed);
        self.image_bytes_written.store(w.images, Ordering::Relaxed);
        self.images_written.store(w.image_count, Ordering::Relaxed);
    }

    fn loaded(&self, rows: usize, took: Duration) {
        self.entity_loads.fetch_add(rows as u64, Ordering::Relaxed);
        self.load_micros.fetch_add(took.as_micros() as u64, Ordering::Relaxed);
    }

    fn appended(&self, records: &[Record], took: Duration) {
        self.appends.fetch_add(1, Ordering::Relaxed);
        self.appended_records.fetch_add(records.len() as u64, Ordering::Relaxed);
        for r in records {
            match r {
                Record::Committed { .. } => self.commits.fetch_add(1, Ordering::Relaxed),
                Record::TimerFired { .. } => self.timers_fired.fetch_add(1, Ordering::Relaxed),
                _ => 0,
            };
        }
        self.append_micros.fetch_add(took.as_micros() as u64, Ordering::Relaxed);
        let secs = took.as_secs_f64();
        for (bucket, le) in self.append_buckets.iter().zip(APPEND_BUCKETS) {
            if secs <= le {
                bucket.fetch_add(1, Ordering::Relaxed);
            }
        }
    }
}

/// Prometheus text format: the node's counters, and the engine's sizes now.
async fn metrics(State(s): State<Arc<Shared>>) -> Response {
    use std::fmt::Write;
    let m = &s.metrics;
    let load = |a: &AtomicU64| a.load(Ordering::Relaxed);
    let (g, role, durable, applied) = {
        let t = s.term.lock().unwrap();
        let role = format!("{:?}", t.core.role()).to_lowercase();
        (t.core.engine.gauges(now_ms()), role, t.core.durable(), t.core.applied())
    };
    let mut out = String::new();
    let mut metric = |name: &str, kind: &str, help: &str, value: String| {
        let _ = writeln!(out, "# HELP durable_{name} {help}\n# TYPE durable_{name} {kind}\ndurable_{name} {value}");
    };
    metric("appends_total", "counter", "Store appends (one per group commit).", load(&m.appends).to_string());
    metric("appended_records_total", "counter", "Records appended; over appends_total: the group commit size.", load(&m.appended_records).to_string());
    metric("commits_total", "counter", "Entity commits made durable.", load(&m.commits).to_string());
    metric("log_bytes_written_total", "counter", "Bytes of records the store wrote since it opened.", load(&m.log_bytes_written).to_string());
    metric("image_bytes_written_total", "counter", "Bytes of checkpoint images the store wrote since it opened.", load(&m.image_bytes_written).to_string());
    metric("images_written_total", "counter", "Checkpoint images the store wrote since it opened.", load(&m.images_written).to_string());
    metric("timers_fired_total", "counter", "Timers fired.", load(&m.timers_fired).to_string());
    metric("update_waiters", "gauge", "Update calls waiting for their answer.", load(&m.update_waiters).to_string());
    metric("dropped_releases_total", "counter", "Leases released when their owner's inbox poll dropped.", load(&m.dropped_releases).to_string());
    metric("entity_loads_total", "counter", "Entity rows loaded back into memory.", load(&m.entity_loads).to_string());
    metric("entity_load_seconds_total", "counter", "Time spent loading entity rows.", format!("{}", load(&m.load_micros) as f64 / 1e6));
    metric("entities", "gauge", "Entities held.", g.entities.to_string());
    metric("entities_evicted", "gauge", "Entities with a row in the store and none in memory.", g.evicted.to_string());
    metric("leases", "gauge", "Live leases.", g.leases.to_string());
    metric("hosted_leases", "gauge", "Live hosted leases (owners holding an entity).", g.hosted_leases.to_string());
    metric("ready_entities", "gauge", "Entities waiting for a worker.", g.ready.to_string());
    metric("inbox_items", "gauge", "Items in every inbox.", g.inbox_items.to_string());
    metric("timers_in_memory", "gauge", "Timers in the node's index.", g.timers_in_memory.to_string());
    metric("timers_due", "gauge", "Timers due and not fired yet.", g.timers_due.to_string());
    metric("timers_oldest_due_late_ms", "gauge", "How late the oldest due timer is.", g.oldest_due_late_ms.to_string());
    metric("effects_in_flight", "gauge", "Effects claimed by a runner.", g.effects_in_flight.to_string());
    metric("effects_queued", "gauge", "Effects waiting for a runner.", g.effects_queued.to_string());
    metric("pending_updates", "gauge", "Updates not answered yet.", g.pending_updates.to_string());
    metric("leader_epoch", "gauge", "The epoch this node knows.", g.epoch.to_string());
    metric("durable_lsn", "gauge", "The last log position made durable.", durable.to_string());
    metric("applied_lsn", "gauge", "The last log position applied.", applied.to_string());
    let _ = writeln!(out, "# HELP durable_role The node's role.\n# TYPE durable_role gauge\ndurable_role{{role=\"{role}\"}} 1");
    let _ = writeln!(out, "# HELP durable_append_seconds Store append latency (fsync or Postgres).\n# TYPE durable_append_seconds histogram");
    for (bucket, le) in m.append_buckets.iter().zip(APPEND_BUCKETS) {
        let _ = writeln!(out, "durable_append_seconds_bucket{{le=\"{le}\"}} {}", load(bucket));
    }
    let count = load(&m.appends);
    let _ = writeln!(out, "durable_append_seconds_bucket{{le=\"+Inf\"}} {count}");
    let _ = writeln!(out, "durable_append_seconds_sum {}", load(&m.append_micros) as f64 / 1e6);
    let _ = writeln!(out, "durable_append_seconds_count {count}");
    ([(axum::http::header::CONTENT_TYPE, "text/plain; version=0.0.4")], out).into_response()
}

pub fn now_ms() -> Millis {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as Millis
        + CLOCK_AHEAD_MS.load(Ordering::SeqCst)
}

/// How far a dev clock was moved ahead (`POST /v1/dev/clock`): tests of long
/// timers jump days in seconds. Only ever forward, like a real clock.
static CLOCK_AHEAD_MS: AtomicU64 = AtomicU64::new(0);

/// Whether this process serves `POST /v1/dev/clock` (`DURABLE_DEV_CLOCK=1`).
fn dev_clock() -> bool {
    std::env::var("DURABLE_DEV_CLOCK").as_deref() == Ok("1")
}

#[derive(Deserialize)]
struct ClockBody {
    advance_ms: u64,
}

async fn advance_clock(State(s): State<Arc<Shared>>, Json(b): Json<ClockBody>) -> Response {
    if !dev_clock() {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({ "code": "not_found", "message": "no dev clock: start with DURABLE_DEV_CLOCK=1" })),
        )
            .into_response();
    }
    CLOCK_AHEAD_MS.fetch_add(b.advance_ms, Ordering::SeqCst);
    s.notify_changed();
    Json(json!({ "now_ms": now_ms() })).into_response()
}

const MAX_WAIT_MS: u64 = 30_000;
/// The largest request body: as large as the largest state the engine keeps.
const MAX_BODY_BYTES: usize = 64 << 20;
const RECHECK: Duration = Duration::from_millis(100);

pub struct Running {
    pub addr: SocketAddr,
    pub recovered_records: usize,
    pub truncated_bytes: u64,
    shutdown: Option<tokio::sync::oneshot::Sender<()>>,
    task: tokio::task::JoinHandle<()>,
    /// One per shard (one without shards).
    shards: Vec<Arc<Shared>>,
    threads: Vec<std::thread::JoinHandle<()>>,
}

impl Running {
    pub async fn stop(mut self) {
        if let Some(tx) = self.shutdown.take() {
            let _ = tx.send(());
        }
        let _ = (&mut self.task).await;
        for shared in &self.shards {
            shared.stopping.store(true, Ordering::SeqCst);
            let _ = shared.term.lock().unwrap().kick.send(());
        }
        let threads = std::mem::take(&mut self.threads);
        // The sync Postgres client must not be dropped on the async runtime.
        let loaders: Vec<_> = self.shards.iter().map(|s| s.loader.lock().unwrap().take()).collect();
        let _ = tokio::task::spawn_blocking(move || {
            for t in threads {
                let _ = t.join();
            }
            drop(loaders);
        })
        .await;
    }

    /// This node's role and durable LSN, for tests and health checks (the
    /// first shard's when sharded).
    pub fn role(&self) -> (Role, Lsn) {
        self.shard_roles()[0]
    }

    /// Each shard's role and durable LSN here.
    pub fn shard_roles(&self) -> Vec<(Role, Lsn)> {
        self.shards
            .iter()
            .map(|s| {
                let t = s.term.lock().unwrap();
                (t.core.role(), t.core.durable())
            })
            .collect()
    }
}

fn new_shared(
    core: Core,
    on_down: Option<Box<dyn Fn(&str) + Send + Sync>>,
    auth: Option<Auth>,
    loader: Option<Box<dyn Store>>,
    wake: Option<Arc<Notify>>,
) -> Arc<Shared> {
    Arc::new(Shared {
        metrics: Metrics::default(),
        term: Mutex::new(Term::new(1, core)),
        changed: Notify::new(),
        on_down,
        down_reported: Mutex::new(false),
        stopping: AtomicBool::new(false),
        leader_hint: Mutex::new(None),
        auth,
        on_demand: loader.is_some(),
        loader: Mutex::new(loader),
        gone: Mutex::new(HashMap::new()),
        wake,
    })
}

/// One node: recover from `data_dir`, lead, bind, and serve in the background.
pub async fn start(cfg: ServerConfig) -> Result<Running, String> {
    let mut disk = FsDisk::open(&cfg.data_dir).map_err(|e| format!("data dir: {e}"))?;
    if std::env::var("DURABLE_FSYNC").as_deref() == Ok("plain") {
        // Benchmarks against stores that sync with a plain fsync (see `with_plain_sync`).
        disk = disk.with_plain_sync();
        tracing::warn!("DURABLE_FSYNC=plain: on macOS a power loss can lose the last commits");
    }
    let mut store: Box<dyn Store> = Box::new(Wal::new(disk, cfg.wal));
    if cfg.engine.evict_idle_ms.is_some() {
        return Err("evict_idle_ms needs a store that checkpoints by entity (Postgres)".into());
    }
    let engine = cfg.engine;
    let local_aux = Arc::new(v2::LocalAux::new(cfg.data_dir.clone()));
    let aux_for_rec = local_aux.clone();
    let (core, store, recovered_records, truncated_bytes) =
        tokio::task::spawn_blocking(move || {
            let rec = store.recover().map_err(|e| format!("recovery: {e}"))?;
            for r in &rec.records {
                for change in log_changes(r) {
                    aux_for_rec.apply_log_change(change);
                }
            }
            let (n, torn) = (rec.records.len(), rec.truncated_bytes);
            let mut core = Core::recover(rec, engine);
            core.lead();
            flush_and_checkpoint(&mut core, store.as_mut()).map_err(|e| e.to_string())?;
            Ok::<_, String>((core, store, n, torn))
        })
        .await
        .map_err(|e| e.to_string())??;
    let wake = Arc::new(Notify::new());
    let shared = new_shared(core, cfg.on_down, cfg.auth, None, Some(wake.clone()));
    let flusher = spawn_flusher(&shared, store)?;
    let v2_state = Arc::new(v2::V2State {
        shards: vec![shared.clone()],
        wake,
        stream_plane: Arc::new(stream_plane::StreamPlane::new()),
        workers: Arc::new(v2::WorkerRegistry::new()),
        aux: v2::AuxStore::Local(local_aux),
    });
    let app = router(shared.clone()).merge(v2::router(v2_state));
    let mut running = serve(app, vec![shared], cfg.addr, vec![flusher]).await?;
    running.recovered_records = recovered_records;
    running.truncated_bytes = truncated_bytes;
    Ok(running)
}

/// A node of a cluster on Postgres: recover as a follower, bind, and serve;
/// a background thread follows the log and takes the lead when it can.
pub async fn start_cluster(cfg: ClusterConfig) -> Result<Running, String> {
    if cfg.shards > 1 {
        return start_sharded(cfg).await;
    }
    let addr = cfg.addr;
    let pg_aux = durable_postgres::PgAux::new(cfg.pg.url.clone(), cfg.pg.prefix.clone());
    let wake = Arc::new(Notify::new());
    let (shared, roles, recovered) = start_shard(Arc::new(cfg), 0, true, Some(wake.clone())).await?;
    let v2_state = Arc::new(v2::V2State {
        shards: vec![shared.clone()],
        wake,
        stream_plane: Arc::new(stream_plane::StreamPlane::new()),
        workers: Arc::new(v2::WorkerRegistry::new()),
        aux: v2::AuxStore::Pg(vec![pg_aux]),
    });
    let app = router(shared.clone()).merge(v2::router(v2_state));
    let mut running = serve(app, vec![shared], addr, vec![roles]).await?;
    running.recovered_records = recovered;
    Ok(running)
}

/// S shards in one process: one `Shared` and role loop each, on the tables
/// `<p>_s<k>_*`, behind one router that places each call (see `shards`).
async fn start_sharded(cfg: ClusterConfig) -> Result<Running, String> {
    let (url, prefix, n) = (cfg.pg.url.clone(), cfg.pg.prefix.clone(), cfg.shards);
    tokio::task::spawn_blocking(move || PgStore::ensure_shards(&url, &prefix, n))
        .await
        .map_err(|e| e.to_string())?
        .map_err(|e| e.to_string())?;
    let wake = Arc::new(Notify::new());
    let (addr, advertise) = (cfg.addr, cfg.advertise.clone());
    let cfg = Arc::new(cfg);
    let mut shards = Vec::new();
    let mut threads = Vec::new();
    let mut recovered = 0;
    for k in 0..cfg.shards {
        let prefer = cfg.place.is_none_or(|(i, nodes)| k % nodes.max(1) == i);
        let (shared, roles, n) = start_shard(cfg.clone(), k, prefer, Some(wake.clone())).await?;
        shards.push(shared);
        threads.push(roles);
        recovered += n;
    }
    let pg_auxs: Vec<_> = (0..cfg.shards)
        .map(|k| durable_postgres::PgAux::new(cfg.pg.url.clone(), format!("{}_s{k}", cfg.pg.prefix)))
        .collect();
    let v2_state = Arc::new(v2::V2State {
        shards: shards.clone(),
        wake: wake.clone(),
        stream_plane: Arc::new(stream_plane::StreamPlane::new()),
        workers: Arc::new(v2::WorkerRegistry::new()),
        aux: v2::AuxStore::Pg(pg_auxs),
    });
    let app = shards::router(shards.clone(), advertise, wake).merge(v2::router(v2_state));
    let mut running = serve(app, shards, addr, threads).await?;
    running.recovered_records = recovered;
    Ok(running)
}

/// One shard of a cluster node: its core recovered as a follower, and the
/// thread of its role loop. Shard `k` of several uses the tables `<p>_s<k>_*`.
async fn start_shard(
    cluster: Arc<ClusterConfig>,
    k: usize,
    prefer: bool,
    wake: Option<Arc<Notify>>,
) -> Result<(Arc<Shared>, std::thread::JoinHandle<()>, usize), String> {
    let mut pg = cluster.pg.clone();
    let mut engine = cluster.engine.clone();
    if cluster.shards > 1 {
        pg.prefix = format!("{}_s{k}", pg.prefix);
        engine.shards = cluster.shards;
        engine.shard = k;
    }
    let cfg = ShardConfig {
        pg,
        node_id: cluster.node_id.clone(),
        advertise: cluster.advertise.clone(),
        engine,
        lease_ms: cluster.lease_ms,
        prefer,
        name: if cluster.shards > 1 {
            format!("{}/s{k}", cluster.node_id)
        } else {
            cluster.node_id.clone()
        },
    };
    let mut ctl = PgStore::new(cfg.pg.clone()).map_err(|e| e.to_string())?;
    let engine = cfg.engine.clone();
    let on_demand = engine.evict_idle_ms.is_some();
    if on_demand && !cfg.pg.checkpoint_by_entity {
        return Err("evict_idle_ms needs checkpoint_by_entity".into());
    }
    let (core, ctl) = tokio::task::spawn_blocking(move || {
        if on_demand {
            // A follower keeps nothing: it recovers when it takes the lead.
            return Ok::<_, String>((Core::recover(Recovered::default(), engine), ctl));
        }
        let rec = ctl.recover().map_err(|e| format!("recovery: {e}"))?;
        Ok::<_, String>((Core::recover(rec, engine), ctl))
    })
    .await
    .map_err(|e| e.to_string())??;
    let recovered = core.applied() as usize;
    let loader = if on_demand {
        let store = PgStore::new(cfg.pg.clone()).map_err(|e| e.to_string())?;
        Some(Box::new(store) as Box<dyn Store>)
    } else {
        None
    };
    let shared = new_shared(core, None, cluster.auth.clone(), loader, wake);
    let roles = {
        let shared = shared.clone();
        std::thread::Builder::new()
            .name(format!("durable-roles-{}", cfg.name))
            .spawn(move || role_loop(&shared, ctl, &cfg))
            .map_err(|e| e.to_string())?
    };
    Ok((shared, roles, recovered))
}

/// What a shard's role loop needs: the cluster's settings, its own tables.
struct ShardConfig {
    pg: PgConfig,
    node_id: String,
    advertise: String,
    engine: Config,
    lease_ms: u64,
    /// Take the free lease at once (see `ClusterConfig::place`).
    prefer: bool,
    /// For logs and thread names: the node, and the shard if several.
    name: String,
}

async fn serve(
    app: Router,
    shards: Vec<Arc<Shared>>,
    addr: SocketAddr,
    threads: Vec<std::thread::JoinHandle<()>>,
) -> Result<Running, String> {
    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .map_err(|e| format!("bind: {e}"))?;
    let addr = listener.local_addr().map_err(|e| e.to_string())?;
    let (tx, rx) = tokio::sync::oneshot::channel::<()>();
    let tickers: Vec<_> = shards.iter().map(|s| tokio::spawn(tick_loop(s.clone()))).collect();
    let task = tokio::spawn(async move {
        use axum::serve::ListenerExt;
        let listener = listener.tap_io(|stream| {
            let _ = stream.set_nodelay(true);
        });
        let _ = axum::serve(listener, app)
            .with_graceful_shutdown(async {
                let _ = rx.await;
            })
            .await;
        for t in tickers {
            t.abort();
        }
    });
    Ok(Running {
        addr,
        recovered_records: 0,
        truncated_bytes: 0,
        shutdown: Some(tx),
        task,
        shards,
        threads,
    })
}

/// Start writing the current term: its flusher thread owns `store`.
fn spawn_flusher(
    shared: &Arc<Shared>,
    store: Box<dyn Store>,
) -> Result<std::thread::JoinHandle<()>, String> {
    let (term_id, kicked) = {
        let mut t = shared.term.lock().unwrap();
        (t.id, t.kicked.take().expect("one flusher per term"))
    };
    let shared = shared.clone();
    std::thread::Builder::new()
        .name(format!("durable-flusher-{term_id}"))
        .spawn(move || flush_loop(&shared, term_id, store, &kicked))
        .map_err(|e| e.to_string())
}

/// The only writer of the store for one term. Appends what the core queued,
/// one batch at a time, and publishes the durable LSN. A checkpoint image is
/// cloned under the lock (with nothing pending) and written outside it.
/// Ends with its term.
fn flush_loop(shared: &Shared, term_id: u64, mut store: Box<dyn Store>, kicked: &Receiver<()>) {
    // Lock the term if it is still ours.
    let ours = || {
        let t = shared.term.lock().unwrap();
        (t.id == term_id).then_some(t)
    };
    let publish = |t: &Term| {
        let state = Flushed {
            lsn: t.core.durable(),
            down: t.core.is_down().map(str::to_string),
        };
        let down = state.down.clone();
        t.flushed.send_replace(state);
        down
    };
    loop {
        if shared.stopping.load(Ordering::SeqCst) {
            return;
        }
        match kicked.recv_timeout(Duration::from_millis(200)) {
            Err(RecvTimeoutError::Disconnected) => return, // the term ended
            _ => while kicked.try_recv().is_ok() {},
        }
        loop {
            let Some(batch) = ours().and_then(|mut t| t.core.take_batch()) else {
                // Nothing pending: paged timers may want their next page.
                let Some(mut t) = ours() else { return };
                if page_timers(&mut t.core, store.as_mut()) {
                    continue;
                }
                if let Some(why) = publish(&t) {
                    drop(t);
                    report_down(shared, &why);
                    return;
                }
                break;
            };
            let started = Instant::now();
            let result = store.append(batch.first, &batch.records);
            if result.is_ok() {
                shared.metrics.appended(&batch.records, started.elapsed());
                shared.metrics.written(store.bytes_written());
            }
            let Some(mut t) = ours() else { return };
            match &result {
                Ok(()) => t.core.flushed(batch.last()),
                Err(e) => t.core.fail(e),
            }
            if let Some(why) = publish(&t) {
                drop(t);
                report_down(shared, &why);
                return;
            }
        }
        let for_eviction = ours().is_some_and(|t| t.core.engine.wants_checkpoint_to_evict());
        if store.wants_checkpoint() || for_eviction {
            let image = {
                let Some(mut t) = ours() else { return };
                match flush_now(&mut t.core, store.as_mut()) {
                    Ok(()) => {
                        let by_entity = store.checkpoints_by_entity();
                        Some((t.core.durable(), t.core.engine.checkpoint_image(by_entity)))
                    }
                    Err(_) => None,
                }
            };
            let result = match &image {
                Some((lsn, image)) => store.write_checkpoint(*lsn, image),
                None => Ok(()),
            };
            shared.metrics.written(store.bytes_written());
            let Some(mut t) = ours() else { return };
            match &result {
                Ok(()) if image.is_some() => t.core.engine.checkpoint_written(),
                Ok(()) => {}
                Err(e) => t.core.fail(e),
            }
            if let Some(why) = publish(&t) {
                drop(t);
                report_down(shared, &why);
                return;
            }
        }
    }
}

/// Append everything pending while holding the core: nothing can be queued
/// meanwhile, so the image that follows is exactly the durable state.
fn flush_now(core: &mut Core, store: &mut dyn Store) -> Result<(), NodeError> {
    if let Some(batch) = core.take_batch() {
        match store.append(batch.first, &batch.records) {
            Ok(()) => core.flushed(batch.last()),
            Err(e) => {
                core.fail(&e);
                return Err(NodeError::Down(e.to_string()));
            }
        }
    }
    Ok(())
}

/// Replace the core with a new one (a new term). Requests still waiting on
/// the old term get 503; its flusher stops.
fn install(shared: &Shared, core: Core) {
    let mut t = shared.term.lock().unwrap();
    let id = t.id + 1;
    *t = Term::new(id, core);
    drop(t);
    shared.notify_changed();
}

/// A cluster node's life: follow the log; take the lease when it is free,
/// catch up, write the epoch and lead; renew the lease; step down (and
/// rebuild as a follower) when it is lost or when the core went down.
fn role_loop(shared: &Arc<Shared>, mut ctl: PgStore, cfg: &ShardConfig) {
    let step = Duration::from_millis((cfg.lease_ms / 5).clamp(10, 200));
    // Serve only well inside the lease: it was granted at or after `asked`.
    let margin = |asked: Instant| asked + Duration::from_millis(cfg.lease_ms * 2 / 3);
    let mut lease_until: Option<Instant> = None;
    // The lease's term when this node took it (see `Leader::term`).
    let mut held_term = 0;
    // A shard this node does not prefer: since when its lease looks free.
    let mut free_since: Option<Instant> = None;
    let rebuild = |ctl: &mut PgStore| match recover_core(ctl, cfg) {
        Ok(core) => {
            install(shared, core);
            true
        }
        Err(e) => {
            tracing::warn!("{}: recovery failed: {e}", cfg.node_id);
            false
        }
    };
    let set_hint = |l: &Leader| {
        *shared.leader_hint.lock().unwrap() = Some(l.addr.clone());
    };
    loop {
        if shared.stopping.load(Ordering::SeqCst) {
            if lease_until.is_some() {
                let _ = ctl.release(&cfg.node_id);
            }
            return;
        }
        std::thread::sleep(step);
        let (role, down, applied, term_id) = {
            let t = shared.term.lock().unwrap();
            (
                t.core.role(),
                t.core.is_down().map(str::to_string),
                t.core.applied(),
                t.id,
            )
        };
        if let Some(why) = down {
            // Crash-only: drop this core and rebuild a follower from the store.
            tracing::warn!(
                "{}: core down ({why}), rebuilding as a follower",
                cfg.node_id
            );
            if lease_until.take().is_some() {
                let _ = ctl.release(&cfg.node_id);
            }
            rebuild(&mut ctl);
            continue;
        }
        match role {
            Role::Follower if cfg.engine.evict_idle_ms.is_some() => {
                // Entities on demand: a follower keeps nothing in memory and
                // recovers from the store when it takes the lead.
                if !cfg.prefer && !waited_out(shared, &mut ctl, &mut free_since, cfg) {
                    continue;
                }
                let asked = Instant::now();
                let leader = match ctl.acquire(&cfg.node_id, &cfg.advertise, cfg.lease_ms) {
                    Ok(l) => l,
                    Err(_) => continue,
                };
                set_hint(&leader);
                if leader.node != cfg.node_id {
                    continue;
                }
                if rebuild(&mut ctl) && take_over(shared, &mut ctl, cfg) {
                    lease_until = Some(margin(asked));
                    held_term = leader.term;
                    tracing::info!("{}: leading", cfg.node_id);
                } else {
                    let _ = ctl.release(&cfg.node_id);
                }
            }
            Role::Follower => {
                match ctl.read_after(applied, 10_000) {
                    Ok(Tail::Records(r)) if !r.is_empty() => {
                        let mut t = shared.term.lock().unwrap();
                        if t.id == term_id && t.core.applied() == applied {
                            t.core.follow(&r);
                        }
                    }
                    Ok(Tail::Records(_)) => {}
                    Ok(Tail::Reset(rec)) => install(shared, Core::recover(rec, cfg.engine.clone())),
                    Err(e) => {
                        tracing::debug!("{}: tail failed: {e}", cfg.node_id);
                        continue;
                    }
                }
                if !cfg.prefer && !waited_out(shared, &mut ctl, &mut free_since, cfg) {
                    continue;
                }
                let asked = Instant::now();
                let leader = match ctl.acquire(&cfg.node_id, &cfg.advertise, cfg.lease_ms) {
                    Ok(l) => l,
                    Err(_) => continue,
                };
                set_hint(&leader);
                if leader.node != cfg.node_id {
                    continue;
                }
                if take_over(shared, &mut ctl, cfg) {
                    lease_until = Some(margin(asked));
                    held_term = leader.term;
                    tracing::info!("{}: leading", cfg.node_id);
                } else {
                    let _ = ctl.release(&cfg.node_id);
                }
            }
            Role::Leader => {
                let asked = Instant::now();
                match ctl.acquire(&cfg.node_id, &cfg.advertise, cfg.lease_ms) {
                    Ok(l) if l.node == cfg.node_id && l.term != held_term => {
                        // Held again after it changed hands: another node may
                        // have led and written meanwhile.
                        tracing::warn!("{}: the lease changed hands meanwhile: stepping down", cfg.node_id);
                        lease_until = None;
                        step_down(shared, "the lease changed hands");
                        rebuild(&mut ctl);
                    }
                    Ok(l) if l.node == cfg.node_id => lease_until = Some(margin(asked)),
                    Ok(l) => {
                        set_hint(&l);
                        tracing::warn!("{}: lost the lease to {}", cfg.node_id, l.node);
                        lease_until = None;
                        step_down(shared, "lost the lease");
                        rebuild(&mut ctl);
                    }
                    Err(e) if lease_until.is_none_or(|u| Instant::now() >= u) => {
                        tracing::warn!(
                            "{}: cannot renew the lease ({e}): stepping down",
                            cfg.node_id
                        );
                        lease_until = None;
                        step_down(shared, "cannot renew the lease");
                        rebuild(&mut ctl);
                    }
                    Err(_) => {}
                }
            }
        }
    }
}

/// For a shard this node does not prefer: whether to try for its lease now,
/// once it has stayed free for a whole lease period (its preferred node is
/// down). A live lease held by another node only refreshes the hint.
fn waited_out(shared: &Shared, ctl: &mut PgStore, free_since: &mut Option<Instant>, cfg: &ShardConfig) -> bool {
    match ctl.peek_leader() {
        Ok(Some((l, true))) if l.node == cfg.node_id => true,
        Ok(Some((l, true))) => {
            *shared.leader_hint.lock().unwrap() = Some(l.addr);
            *free_since = None;
            false
        }
        Ok(_) => free_since.get_or_insert_with(Instant::now).elapsed() >= Duration::from_millis(cfg.lease_ms),
        Err(_) => false,
    }
}

/// Stop serving at once: every pending reply of this term gets 503.
fn step_down(shared: &Shared, why: &str) {
    let mut t = shared.term.lock().unwrap();
    t.core.fail(&StoreError::Fenced(why.to_string()));
    let state = Flushed {
        lsn: t.core.durable(),
        down: Some(why.to_string()),
    };
    t.flushed.send_replace(state);
}

/// Recover a core from the store: whole, or (entities on demand) with only
/// the entities recovery needs in memory.
fn recover_core(ctl: &mut PgStore, cfg: &ShardConfig) -> Result<Core, StoreError> {
    if cfg.engine.evict_idle_ms.is_some() {
        let (rec, evicted) = ctl.recover_live()?;
        return Ok(Core::recover_live(rec, evicted, cfg.engine.clone()));
    }
    Ok(Core::recover(ctl.recover()?, cfg.engine.clone()))
}

/// Catch up with the end of the log, write a new epoch there and start the
/// flusher. Requests are served as soon as the epoch is durable; if another
/// node wrote first, the epoch is fenced and the core goes down.
fn take_over(shared: &Arc<Shared>, ctl: &mut PgStore, cfg: &ShardConfig) -> bool {
    loop {
        let (applied, term_id) = {
            let t = shared.term.lock().unwrap();
            (t.core.applied(), t.id)
        };
        match ctl.read_after(applied, 10_000) {
            Ok(Tail::Records(r)) if r.is_empty() => break,
            Ok(Tail::Records(_)) if cfg.engine.evict_idle_ms.is_some() => {
                // On demand, records may touch entities this core does not
                // hold, and a row loaded now may be newer than them: recover
                // again at the new end of the log instead.
                match recover_core(ctl, cfg) {
                    Ok(core) => install(shared, core),
                    Err(_) => return false,
                }
            }
            Ok(Tail::Records(r)) => {
                let mut t = shared.term.lock().unwrap();
                if t.id != term_id {
                    return false;
                }
                t.core.follow(&r);
            }
            Ok(Tail::Reset(_)) if cfg.engine.evict_idle_ms.is_some() => match recover_core(ctl, cfg) {
                Ok(core) => install(shared, core),
                Err(_) => return false,
            },
            Ok(Tail::Reset(rec)) => install(shared, Core::recover(rec, cfg.engine.clone())),
            Err(_) => return false,
        }
    }
    let store = match PgStore::new(cfg.pg.clone()) {
        Ok(s) => Box::new(s) as Box<dyn Store>,
        Err(_) => return false,
    };
    {
        let mut t = shared.term.lock().unwrap();
        t.core.lead();
        let _ = t.kick.send(());
    }
    // The epoch lands with the first flush; until then every reply waits.
    spawn_flusher(shared, store).is_ok()
}

async fn tick_loop(shared: Arc<Shared>) {
    loop {
        tokio::time::sleep(Duration::from_millis(20)).await;
        let due = {
            let t = shared.term.lock().unwrap();
            t.core.is_down().is_none()
                && t.core.role() == Role::Leader
                && t.core.engine.next_due().is_some_and(|at| at <= now_ms())
        };
        if due {
            let keys = {
                let t = shared.term.lock().unwrap();
                t.core.engine.due_evicted(now_ms())
            };
            if ensure(&shared, keys).await.is_err() {
                continue;
            }
            let _ = exec(&shared, |c, now| c.tick(now)).await;
        }
        if shared.on_demand {
            let mut t = shared.term.lock().unwrap();
            t.core.evict(now_ms());
        }
    }
}

// ---------------------------------------------------------------------------
// Errors
// ---------------------------------------------------------------------------

pub struct ApiError(NodeError);

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let (status, body) = match &self.0 {
            NodeError::Down(why) => (
                StatusCode::SERVICE_UNAVAILABLE,
                json!({ "code": "down", "message": why }),
            ),
            NodeError::NotLeader { leader } => (
                StatusCode::MISDIRECTED_REQUEST,
                json!({ "code": "not_leader", "message": self.0.to_string(), "leader": leader }),
            ),
            // The server loads what a command needs first; a retry loads again.
            NodeError::NotLoaded(_) => (
                StatusCode::SERVICE_UNAVAILABLE,
                json!({ "code": "not_loaded", "message": self.0.to_string() }),
            ),
            NodeError::Rejected(e) => {
                let status = match e {
                    EngineError::NotFound(_) => StatusCode::NOT_FOUND,
                    EngineError::StaleLease
                    | EngineError::VersionConflict { .. }
                    | EngineError::Blocked(_)
                    | EngineError::Ended(_) => StatusCode::CONFLICT,
                    EngineError::Invalid(_) => StatusCode::BAD_REQUEST,
                    EngineError::TooLarge(_) => StatusCode::PAYLOAD_TOO_LARGE,
                };
                (
                    status,
                    json!({ "code": error_code(e), "message": e.to_string() }),
                )
            }
        };
        (status, Json(json!({ "error": body }))).into_response()
    }
}

fn error_code(e: &EngineError) -> &'static str {
    match e {
        EngineError::NotFound(_) => "not_found",
        EngineError::StaleLease => "stale_lease",
        EngineError::VersionConflict { .. } => "version_conflict",
        EngineError::Blocked(_) => "blocked",
        EngineError::Invalid(_) => "invalid",
        EngineError::TooLarge(_) => "too_large",
        EngineError::Ended(_) => "ended",
    }
}

type ApiResult<T> = Result<Json<T>, ApiError>;

/// Entities on demand: load the evicted entities among `keys` back into
/// memory. The rows are read without the term's lock; they go in only if no
/// entity left memory meanwhile (a row read before an eviction may be older
/// than the one that eviction followed), else the load runs again.
async fn ensure(shared: &Arc<Shared>, keys: Vec<EntityKey>) -> Result<(), ApiError> {
    if !shared.on_demand {
        return Ok(());
    }
    for _ in 0..16 {
        let (missing, generation, term) = {
            let t = shared.term.lock().unwrap();
            (t.core.to_load(&keys), t.core.engine.evict_gen(), t.id)
        };
        if missing.is_empty() {
            return Ok(());
        }
        let s = shared.clone();
        let started = Instant::now();
        let rows = tokio::task::spawn_blocking(move || {
            match s.loader.lock().unwrap().as_mut() {
                Some(loader) => loader.load_entities(&missing),
                None => Err(StoreError::Io("stopping".into())),
            }
        })
        .await
        .map_err(|e| ApiError(NodeError::Down(e.to_string())))?
        .map_err(|e| ApiError(NodeError::Down(format!("load: {e}"))))?;
        shared.metrics.loaded(rows.len(), started.elapsed());
        let mut t = shared.term.lock().unwrap();
        if t.id == term && t.core.engine.evict_gen() == generation {
            t.core.engine.install(rows);
            return Ok(());
        }
    }
    Err(ApiError(NodeError::Down("entities kept leaving memory while loading".into())))
}

/// Run `f` on the core, then hold its reply until the store has every
/// record the reply may depend on (the output gate), in the same term.
async fn exec<T, F>(shared: &Arc<Shared>, f: F) -> Result<T, ApiError>
where
    F: FnOnce(&mut Core, Millis) -> Gated<T>,
{
    let (gated, changed, mut rx, kick) = {
        let mut t = shared.term.lock().unwrap();
        let before = t.core.applied();
        let gated = f(&mut t.core, now_ms());
        let changed = t.core.applied() > before;
        (gated, changed, t.flushed.subscribe(), t.kick.clone())
    };
    // Wake the long polls only when records were applied: a read waking
    // every poller (itself included) would spin them.
    if changed {
        shared.notify_changed();
    }
    if rx.borrow().lsn < gated.lsn && !mutants::ungated_replies() {
        let _ = kick.send(());
        let state = rx
            .wait_for(|s| s.lsn >= gated.lsn || s.down.is_some())
            .await
            .map(|s| s.clone())
            .unwrap_or_else(|_| Flushed {
                lsn: 0,
                down: Some("leadership changed".into()),
            });
        if state.lsn < gated.lsn {
            return Err(ApiError(NodeError::Down(state.down.unwrap_or_default())));
        }
    }
    match gated.result {
        Err(NodeError::NotLeader { leader: None }) => {
            let leader = shared.leader_hint.lock().unwrap().clone();
            Err(ApiError(NodeError::NotLeader { leader }))
        }
        r => r.map_err(ApiError),
    }
}

/// Mutation testing only (feature `mutants`): guarantees broken on purpose,
/// switched on by environment variables, for the tests to catch.
pub mod mutants {
    /// `DURABLE_MUTANT_UNGATED_REPLIES=1`: replies (acks, update answers,
    /// reads) leave before their records are durable.
    pub fn ungated_replies() -> bool {
        #[cfg(feature = "mutants")]
        {
            static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
            *ON.get_or_init(|| std::env::var("DURABLE_MUTANT_UNGATED_REPLIES").is_ok_and(|v| v == "1"))
        }
        #[cfg(not(feature = "mutants"))]
        false
    }
}

fn report_down(shared: &Shared, why: &str) {
    let mut reported = shared.down_reported.lock().unwrap();
    if !*reported {
        *reported = true;
        tracing::error!("node down: {why}");
        if let Some(cb) = &shared.on_down {
            cb(why);
        }
    }
}

/// Retry `f` until it yields `Some`, a change wakes us, or `wait_ms` passes.
async fn long_poll<T, F>(shared: &Arc<Shared>, wait_ms: u64, f: F) -> Result<Option<T>, ApiError>
where
    F: Fn(&mut Core, Millis) -> Gated<Option<T>>,
{
    let deadline = tokio::time::Instant::now() + Duration::from_millis(wait_ms.min(MAX_WAIT_MS));
    loop {
        let notified = shared.changed.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if let Some(v) = exec(shared, &f).await? {
            return Ok(Some(v));
        }
        let now = tokio::time::Instant::now();
        if now >= deadline {
            return Ok(None);
        }
        let _ = tokio::time::timeout((deadline - now).min(RECHECK), notified).await;
    }
}

// ---------------------------------------------------------------------------
// Routes
// ---------------------------------------------------------------------------

fn router(shared: Arc<Shared>) -> Router {
    routes(shared.clone()).layer(middleware::from_fn_with_state(shared, authorize))
}

/// The API on one core, without auth.
fn routes(shared: Arc<Shared>) -> Router {
    Router::new()
        .route("/v1/health", get(health))
        .route("/metrics", get(metrics))
        .route("/v1/dev/clock", post(advance_clock))
        .route("/v1/send", post(send))
        .route("/v1/update", post(update))
        .route("/v1/update/{id}", get(update_status))
        .route("/v1/activations/poll", post(poll_activation))
        .route("/v1/rehydrate", post(rehydrate))
        .route("/v1/commit", post(commit))
        .route("/v1/commits", post(commit_many))
        .route("/v1/snapshot", post(snapshot))
        .route("/v1/block", post(block))
        .route("/v1/unblock", post(unblock))
        .route("/v1/effects/poll", post(poll_effect))
        .route("/v1/effects/complete", post(complete_effect))
        .route("/v1/effects/heartbeat", post(heartbeat_effect))
        .route("/v1/entity", post(entity))
        .route("/v1/journal", post(journal))
        .route("/v1/hosted/poll", post(poll_hosted_activation))
        .route("/v1/hosted/inbox", post(poll_inbox))
        .route("/v1/hosted/release", post(release))
        .route("/v1/hosted/ephemeral", post(publish_ephemeral))
        .route("/v1/terminate", post(terminate))
        .route("/v1/delete", post(delete))
        .route("/v1/resume", post(resume))
        .route("/v1/promises/resolve", post(resolve_promise))
        .route("/v1/pause", post(pause))
        .route("/v1/hosted/fail", post(fail_activation))
        .route("/v1/status", post(status))
        .route("/v1/events/read", post(read_events))
        .route("/v1/events/trim", post(trim_events))
        .route("/v1/outbox/deliver", post(deliver_outbox))
        .route("/v1/builds", post(set_builds))
        .route("/v1/workers/liveness", post(worker_liveness))
        // The engine bounds what it keeps (state, events); a request may carry
        // up to that much, not axum's 2 MB default.
        .layer(DefaultBodyLimit::max(MAX_BODY_BYTES))
        .with_state(shared)
}

async fn health(State(s): State<Arc<Shared>>) -> Response {
    let leader = s.leader_hint.lock().unwrap().clone();
    let t = s.term.lock().unwrap();
    let core = &t.core;
    let role = format!("{:?}", core.role()).to_lowercase();
    match core.is_down() {
        Some(why) => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "ok": false, "down": why, "role": role })),
        )
            .into_response(),
        None => Json(json!({
            "ok": true,
            "epoch": core.engine.d.epoch,
            "role": role,
            "lsn": core.durable(),
            "applied": core.applied(),
            "leader": leader,
        }))
        .into_response(),
    }
}

#[derive(Deserialize, Serialize)]
pub struct SendBody {
    pub entity: EntityKey,
    pub action: Action,
    #[serde(default)]
    pub idempotency_key: Option<String>,
}

async fn send(State(s): State<Arc<Shared>>, Json(b): Json<SendBody>) -> ApiResult<SendReply> {
    ensure(&s, vec![b.entity.clone()]).await?;
    exec(&s, move |c, now| {
        c.send(now, &b.entity, b.action, b.idempotency_key)
    })
    .await
    .map(Json)
}

#[derive(Deserialize, Serialize)]
pub struct UpdateBody {
    pub entity: EntityKey,
    pub action: Action,
    pub update_id: String,
    #[serde(default)]
    pub wait_ms: u64,
}

async fn update(State(s): State<Arc<Shared>>, Json(b): Json<UpdateBody>) -> ApiResult<UpdateReply> {
    let id = b.update_id.clone();
    let entity = b.entity.clone();
    ensure(&s, vec![b.entity.clone()]).await?;
    let first = exec(&s, move |c, now| {
        c.update(now, &b.entity, b.action, b.update_id)
    })
    .await?;
    if matches!(first, UpdateReply::Done { .. }) || b.wait_ms == 0 {
        return Ok(Json(first));
    }
    wait_update(&s, entity, id, b.wait_ms)
        .await
        .map(|r| Json(r.unwrap_or(first)))
}

async fn wait_update(
    s: &Arc<Shared>,
    entity: EntityKey,
    id: String,
    wait_ms: u64,
) -> Result<Option<UpdateReply>, ApiError> {
    s.metrics.update_waiters.fetch_add(1, Ordering::Relaxed);
    struct Waiting<'a>(&'a AtomicU64);
    impl Drop for Waiting<'_> {
        fn drop(&mut self) {
            self.0.fetch_sub(1, Ordering::Relaxed);
        }
    }
    let _waiting = Waiting(&s.metrics.update_waiters);
    ensure(s, vec![entity.clone()]).await?;
    let last = Arc::new(Mutex::new(None));
    let seen = last.clone();
    let done = long_poll(s, wait_ms, move |c, _| {
        let gated = c.update_status(&entity, &id);
        let result = gated.result.map(|status| {
            let finished = matches!(status, Some(UpdateReply::Done { .. }));
            *seen.lock().unwrap() = status.clone();
            if finished {
                status
            } else {
                None
            }
        });
        Gated {
            lsn: gated.lsn,
            result,
        }
    })
    .await?;
    Ok(done.or_else(|| last.lock().unwrap().clone()))
}

pub(crate) async fn wait_update_pub(
    s: &Arc<Shared>,
    entity: EntityKey,
    id: String,
    wait_ms: u64,
) -> Result<Option<UpdateReply>, ApiError> {
    wait_update(s, entity, id, wait_ms).await
}

#[derive(Deserialize)]
struct UpdateQuery {
    /// The Update's entity: ids are per entity.
    entity_type: String,
    entity_id: String,
    #[serde(default)]
    wait_ms: u64,
}

async fn update_status(
    State(s): State<Arc<Shared>>,
    Path(id): Path<String>,
    Query(q): Query<UpdateQuery>,
) -> Response {
    let entity = EntityKey {
        ty: q.entity_type,
        id: q.entity_id,
    };
    match wait_update(&s, entity, id, q.wait_ms).await {
        Ok(Some(r)) => Json(r).into_response(),
        Ok(None) => (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": { "code": "not_found", "message": "unknown update" } })),
        )
            .into_response(),
        Err(e) => e.into_response(),
    }
}

#[derive(Deserialize, Serialize)]
pub struct PollBody {
    pub worker: String,
    #[serde(default)]
    pub types: Vec<String>,
    #[serde(default)]
    pub wait_ms: u64,
    /// Hosted polls: the worker's build (build pinning). A build never seen
    /// becomes the current one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub build: Option<String>,
    /// The worker's deployment, for the worker registry (`/v1/workers/liveness`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deployment: Option<String>,
}

/// Worker registry: note a poll of `deployment`'s worker before serving it.
async fn seen(s: &Arc<Shared>, deployment: &Option<String>) -> Result<(), ApiError> {
    match deployment {
        Some(d) if !d.is_empty() => exec(s, |c, now| c.worker_seen(now, d)).await,
        _ => Ok(()),
    }
}

#[derive(Deserialize, Serialize)]
pub struct LivenessBody {
    pub deployment: String,
}

async fn worker_liveness(State(s): State<Arc<Shared>>, Json(b): Json<LivenessBody>) -> ApiResult<Liveness> {
    exec(&s, move |c, now| c.liveness(now, &b.deployment)).await.map(Json)
}

async fn poll_activation(
    State(s): State<Arc<Shared>>,
    Json(b): Json<PollBody>,
) -> ApiResult<Option<Activation>> {
    seen(&s, &b.deployment).await?;
    let (worker, types) = (b.worker, b.types);
    long_poll(&s, b.wait_ms, move |c, now| {
        c.poll_activation(now, &worker, &types)
    })
    .await
    .map(Json)
}

#[derive(Deserialize, Serialize)]
pub struct EntityBody {
    pub entity: EntityKey,
}

async fn rehydrate(
    State(s): State<Arc<Shared>>,
    Json(b): Json<EntityBody>,
) -> ApiResult<Rehydration> {
    ensure(&s, vec![b.entity.clone()]).await?;
    exec(&s, move |c, _| c.rehydrate(&b.entity)).await.map(Json)
}

async fn commit(
    State(s): State<Arc<Shared>>,
    Json(b): Json<CommitRequest>,
) -> ApiResult<CommitReply> {
    let mut keys = vec![b.entity.clone()];
    keys.extend(b.outcome.sends.iter().map(|m| m.to.clone()));
    ensure(&s, keys).await?;
    exec(&s, move |c, now| c.commit(now, b)).await.map(Json)
}

#[derive(Deserialize, Serialize)]
pub struct CommitsBody {
    pub commits: Vec<CommitRequest>,
}

/// Commits of many entities in one request (a host's sessions committing at once): each is accepted or
/// refused on its own, in order, in one pass over the engine, and the reply waits for the last one's flush.
/// A node error (not the leader, down) fails the whole request: the client retries it, and the commits
/// that landed answer `duplicate`.
async fn commit_many(State(s): State<Arc<Shared>>, Json(b): Json<CommitsBody>) -> ApiResult<Value> {
    let keys: Vec<EntityKey> = b
        .commits
        .iter()
        .flat_map(|c| std::iter::once(c.entity.clone()).chain(c.outcome.sends.iter().map(|m| m.to.clone())))
        .collect();
    ensure(&s, keys).await?;
    let results = exec(&s, move |c, now| {
        let mut lsn = 0;
        let mut results = Vec::with_capacity(b.commits.len());
        for req in b.commits {
            let gated = c.commit(now, req);
            lsn = lsn.max(gated.lsn);
            match gated.result {
                Ok(reply) => results.push(json!({ "ok": reply })),
                Err(NodeError::Rejected(e)) => {
                    results.push(json!({ "err": { "code": error_code(&e), "message": e.to_string() } }))
                }
                Err(e) => return Gated { lsn, result: Err(e) },
            }
        }
        Gated { lsn, result: Ok(results) }
    })
    .await?;
    Ok(Json(json!({ "results": results })))
}

#[derive(Deserialize, Serialize)]
pub struct SnapshotBody {
    pub entity: EntityKey,
    pub version: u64,
    pub schema: u32,
    pub state: Value,
}

async fn snapshot(State(s): State<Arc<Shared>>, Json(b): Json<SnapshotBody>) -> ApiResult<Value> {
    let blob = StateBlob {
        schema: b.schema,
        state: b.state,
    };
    ensure(&s, vec![b.entity.clone()]).await?;
    let stored = exec(&s, move |c, now| {
        c.snapshot(now, &b.entity, b.version, blob)
    })
    .await?;
    Ok(Json(json!({ "stored": stored })))
}

#[derive(Deserialize, Serialize)]
pub struct BlockBody {
    pub entity: EntityKey,
    pub reason: String,
}

async fn block(State(s): State<Arc<Shared>>, Json(b): Json<BlockBody>) -> ApiResult<Value> {
    ensure(&s, vec![b.entity.clone()]).await?;
    exec(&s, move |c, now| c.block(now, &b.entity, b.reason)).await?;
    Ok(Json(json!({ "ok": true })))
}

async fn unblock(State(s): State<Arc<Shared>>, Json(b): Json<EntityBody>) -> ApiResult<Value> {
    ensure(&s, vec![b.entity.clone()]).await?;
    exec(&s, move |c, now| c.unblock(now, &b.entity)).await?;
    Ok(Json(json!({ "ok": true })))
}

async fn poll_effect(
    State(s): State<Arc<Shared>>,
    Json(b): Json<PollBody>,
) -> ApiResult<Option<EffectTask>> {
    seen(&s, &b.deployment).await?;
    let (worker, types) = (b.worker, b.types);
    long_poll(&s, b.wait_ms, move |c, now| {
        c.poll_effect(now, &worker, &types)
    })
    .await
    .map(Json)
}

#[derive(Deserialize, Serialize)]
pub struct CompleteBody {
    pub effect_id: String,
    pub attempt: u32,
    pub result: EffectResult,
    /// Eager: lease the effect's entity to this worker when the result made it
    /// ready and nobody holds it (`CompleteReply::activation`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub activate: Option<EagerClaim>,
}

async fn complete_effect(
    State(s): State<Arc<Shared>>,
    Json(b): Json<CompleteBody>,
) -> ApiResult<CompleteReply> {
    exec(&s, move |c, now| {
        c.complete_effect_eager(now, &b.effect_id, b.attempt, b.result, b.activate.as_ref())
    })
    .await
    .map(Json)
}

#[derive(Deserialize, Serialize)]
pub struct HeartbeatBody {
    pub effect_id: String,
    pub attempt: u32,
}

async fn heartbeat_effect(
    State(s): State<Arc<Shared>>,
    Json(b): Json<HeartbeatBody>,
) -> ApiResult<Value> {
    let ok = exec(&s, move |c, now| {
        c.heartbeat_effect(now, &b.effect_id, b.attempt)
    })
    .await?;
    Ok(Json(json!({ "ok": ok })))
}

async fn entity(
    State(s): State<Arc<Shared>>,
    Json(b): Json<EntityBody>,
) -> ApiResult<Option<EntityView>> {
    ensure(&s, vec![b.entity.clone()]).await?;
    exec(&s, move |c, _| c.entity_view(&b.entity))
        .await
        .map(Json)
}

async fn journal(
    State(s): State<Arc<Shared>>,
    Json(b): Json<EntityBody>,
) -> ApiResult<Vec<JournalEntry>> {
    ensure(&s, vec![b.entity.clone()]).await?;
    exec(&s, move |c, _| c.journal(&b.entity)).await.map(Json)
}

// ---------------------------------------------------------------------------
// Hosted entities
// ---------------------------------------------------------------------------

async fn poll_hosted_activation(
    State(s): State<Arc<Shared>>,
    Json(b): Json<PollBody>,
) -> ApiResult<Option<Activation>> {
    seen(&s, &b.deployment).await?;
    let (worker, types, build) = (b.worker, b.types, b.build);
    let started = Instant::now();
    // A new poll: the worker is alive (again).
    s.gone.lock().unwrap().remove(&worker);
    let shared = s.clone();
    long_poll(&s, b.wait_ms, move |n, now| {
        // Its inbox poll dropped while this one waited: a dead worker's
        // poll, whose answer nobody would read.
        let dead = shared.gone.lock().unwrap().get(&worker).is_some_and(|at| *at >= started);
        if dead {
            return Gated {
                lsn: 0,
                result: Ok(None),
            };
        }
        n.poll_hosted_activation_as(now, &worker, &types, build.as_deref())
    })
    .await
    .map(Json)
}

#[derive(Deserialize, Serialize)]
pub struct InboxBody {
    #[serde(flatten)]
    pub poll: InboxPoll,
    #[serde(default)]
    pub wait_ms: u64,
}

/// Renews the lease at once, then waits for items after `after_seq`; the
/// last try renews it again.
/// An owner long-polls its inbox for as long as it holds the lease. When
/// the poll's connection drops before an answer (the owner died: `kill -9`,
/// a lost host), every hosted lease of its worker is released at once
/// instead of at their expiry. A live owner cut off by mistake only loses
/// its leases: their tokens fence it.
struct ReleaseIfDropped {
    shared: Arc<Shared>,
    poll: InboxPoll,
    armed: bool,
}

impl Drop for ReleaseIfDropped {
    fn drop(&mut self) {
        if !self.armed || self.shared.stopping.load(Ordering::SeqCst) {
            return;
        }
        let released = {
            let mut t = self.shared.term.lock().unwrap();
            if t.core.role() != Role::Leader || t.core.is_down().is_some() {
                return;
            }
            match t.core.engine.release_worker_of(&self.poll.entity, self.poll.token) {
                Some((worker, n)) => {
                    // Its activation polls still pending would take the
                    // released entities back: they get nothing.
                    self.shared.gone.lock().unwrap().insert(worker, Instant::now());
                    n
                }
                None => 0,
            }
        };
        if released > 0 {
            self.shared.metrics.dropped_releases.fetch_add(released as u64, Ordering::Relaxed);
            self.shared.notify_changed();
        }
    }
}

async fn poll_inbox(
    State(s): State<Arc<Shared>>,
    Json(b): Json<InboxBody>,
) -> ApiResult<InboxBatch> {
    let poll = b.poll;
    let mut guard = ReleaseIfDropped {
        shared: s.clone(),
        poll: poll.clone(),
        armed: b.wait_ms > 0,
    };
    let answer = poll_inbox_until(&s, poll, b.wait_ms).await;
    guard.armed = false;
    answer
}

async fn poll_inbox_until(s: &Arc<Shared>, poll: InboxPoll, wait_ms: u64) -> ApiResult<InboxBatch> {
    let deadline = tokio::time::Instant::now() + Duration::from_millis(wait_ms.min(MAX_WAIT_MS));
    loop {
        let notified = s.changed.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        let p = poll.clone();
        ensure(s, vec![p.entity.clone()]).await?;
        let batch = exec(s, move |n, now| n.poll_inbox(now, &p)).await?;
        let now = tokio::time::Instant::now();
        if !batch.items.is_empty() || now >= deadline {
            return Ok(Json(batch));
        }
        let _ = tokio::time::timeout((deadline - now).min(RECHECK), notified).await;
    }
}

#[derive(Deserialize, Serialize)]
pub struct LeaseBody {
    pub entity: EntityKey,
    pub token: u64,
}

async fn release(State(s): State<Arc<Shared>>, Json(b): Json<LeaseBody>) -> ApiResult<Value> {
    ensure(&s, vec![b.entity.clone()]).await?;
    let released = exec(&s, move |n, _| n.release(&b.entity, b.token)).await?;
    Ok(Json(json!({ "released": released })))
}

#[derive(Deserialize, Serialize)]
pub struct EphemeralBody {
    pub entity: EntityKey,
    pub token: u64,
    pub data: Value,
}

async fn publish_ephemeral(
    State(s): State<Arc<Shared>>,
    Json(b): Json<EphemeralBody>,
) -> ApiResult<Value> {
    ensure(&s, vec![b.entity.clone()]).await?;
    let cursor = exec(&s, move |n, now| {
        n.publish_ephemeral(now, &b.entity, b.token, b.data)
    })
    .await?;
    // It applies no record, so `exec` wakes no one: wake the readers tailing
    // the entity, or they would see it only with its next durable event.
    s.notify_changed();
    Ok(Json(json!({ "cursor": cursor })))
}

#[derive(Deserialize, Serialize)]
pub struct TerminateBody {
    pub entity: EntityKey,
    #[serde(default)]
    pub reason: String,
}

#[derive(Deserialize, Serialize)]
pub struct FailBody {
    pub entity: EntityKey,
    pub token: u64,
    #[serde(default)]
    pub error: String,
}

/// The owner of an activation reports it failed: retried after a backoff,
/// paused once out of retries.
async fn fail_activation(State(s): State<Arc<Shared>>, Json(b): Json<FailBody>) -> ApiResult<Value> {
    ensure(&s, vec![b.entity.clone()]).await?;
    exec(&s, move |n, now| n.fail_activation(now, &b.entity, b.token, b.error)).await?;
    Ok(Json(json!({ "ok": true })))
}

/// Admin: a paused entity runs again from its last commit.
/// Resolve a hosted entity's open promise (an approval answered, a webhook
/// or an OAuth callback arrived): its value enters the inbox once.
#[derive(Deserialize, Serialize)]
pub struct ResolvePromiseBody {
    pub entity: EntityKey,
    pub promise: String,
    #[serde(default)]
    pub value: Value,
}

async fn resolve_promise(State(s): State<Arc<Shared>>, Json(b): Json<ResolvePromiseBody>) -> ApiResult<SendReply> {
    ensure(&s, vec![b.entity.clone()]).await?;
    exec(&s, move |n, now| n.resolve_promise(now, &b.entity, &b.promise, b.value)).await.map(Json)
}

async fn resume(State(s): State<Arc<Shared>>, Json(b): Json<EntityBody>) -> ApiResult<Value> {
    ensure(&s, vec![b.entity.clone()]).await?;
    exec(&s, move |n, now| n.resume(now, &b.entity)).await?;
    Ok(Json(json!({ "ok": true })))
}

/// Admin: stop activating an entity until it is resumed.
async fn pause(State(s): State<Arc<Shared>>, Json(b): Json<TerminateBody>) -> ApiResult<Value> {
    ensure(&s, vec![b.entity.clone()]).await?;
    exec(&s, move |n, now| n.pause(now, &b.entity, b.reason)).await?;
    Ok(Json(json!({ "ok": true })))
}

/// Admin: delete an entity now (ended or not), with its events, Update
/// results, timers and effects.
async fn delete(State(s): State<Arc<Shared>>, Json(b): Json<TerminateBody>) -> ApiResult<Value> {
    ensure(&s, vec![b.entity.clone()]).await?;
    exec(&s, move |n, now| n.delete(now, &b.entity, b.reason)).await?;
    Ok(Json(json!({ "ok": true })))
}

async fn terminate(State(s): State<Arc<Shared>>, Json(b): Json<TerminateBody>) -> ApiResult<Value> {
    ensure(&s, vec![b.entity.clone()]).await?;
    exec(&s, move |n, now| n.terminate(now, &b.entity, b.reason)).await?;
    Ok(Json(json!({ "ok": true })))
}

async fn status(
    State(s): State<Arc<Shared>>,
    Json(b): Json<EntityBody>,
) -> ApiResult<Option<EntityStatus>> {
    ensure(&s, vec![b.entity.clone()]).await?;
    exec(&s, move |n, _| n.status(&b.entity)).await.map(Json)
}

#[derive(Deserialize, Serialize)]
pub struct ReadEventsBody {
    pub entity: EntityKey,
    #[serde(default)]
    pub after: u64,
    #[serde(default)]
    pub include_ephemeral: bool,
    #[serde(default = "default_limit")]
    pub limit: usize,
    #[serde(default)]
    pub wait_ms: u64,
}

fn default_limit() -> usize {
    1000
}

/// Waits until there is an event after `after`, or the entity ended.
async fn read_events(
    State(s): State<Arc<Shared>>,
    Json(b): Json<ReadEventsBody>,
) -> ApiResult<EventsPage> {
    let (entity, after, eph, limit) = (
        b.entity,
        b.after,
        b.include_ephemeral,
        b.limit.clamp(1, 10_000),
    );
    ensure(&s, vec![entity.clone()]).await?;
    let read = {
        let entity = entity.clone();
        move |c: &mut Core, _now: Millis| {
            let gated = c.read_events(&entity, after, eph, limit);
            Gated {
                lsn: gated.lsn,
                result: gated
                    .result
                    .map(|page| (!page.events.is_empty() || page.ended.is_some()).then_some(page)),
            }
        }
    };
    match long_poll(&s, b.wait_ms, read).await? {
        Some(page) => Ok(Json(page)),
        None => exec(&s, move |n, _| n.read_events(&entity, after, eph, limit))
            .await
            .map(Json),
    }
}

/// Admin: build routing. `current` (a build) and `ramp` (another build and
/// its percent; null: none) route the unpinned hosted entities; `retire`
/// unpins the entities pinned to those builds. Returns the routing.
#[derive(Deserialize, Serialize)]
pub struct BuildsBody {
    #[serde(default)]
    pub current: Option<String>,
    #[serde(default)]
    pub ramp: Option<Ramp>,
    #[serde(default)]
    pub retire: Vec<String>,
}

async fn set_builds(State(s): State<Arc<Shared>>, Json(b): Json<BuildsBody>) -> ApiResult<Builds> {
    exec(&s, move |c, _| c.set_builds(b.current, b.ramp, b.retire)).await.map(Json)
}

/// Shards: a send from another shard's outbox. `entity` is the send's `to`,
/// so the call reaches that entity's shard like any other.
#[derive(Deserialize, Serialize)]
pub struct DeliverBody {
    pub entity: EntityKey,
    pub send: OutboxSend,
}

async fn deliver_outbox(State(s): State<Arc<Shared>>, Json(b): Json<DeliverBody>) -> ApiResult<SendReply> {
    ensure(&s, vec![b.entity.clone()]).await?;
    exec(&s, move |c, now| c.deliver(now, b.send)).await.map(Json)
}

#[derive(Deserialize, Serialize)]
pub struct TrimBody {
    pub entity: EntityKey,
    pub upto: u64,
}

async fn trim_events(State(s): State<Arc<Shared>>, Json(b): Json<TrimBody>) -> ApiResult<Value> {
    ensure(&s, vec![b.entity.clone()]).await?;
    exec(&s, move |n, _| n.trim_events(&b.entity, b.upto)).await?;
    Ok(Json(json!({ "ok": true })))
}
