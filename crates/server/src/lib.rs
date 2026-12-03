//! The HTTP server: a thin adapter from JSON over HTTP to the node's `Core`.
//!
//! A request locks the core, decides and applies its command in memory, and
//! gets a *gated* reply: it is sent only once the store holds every record
//! up to the reply's LSN (the output gate). One flusher thread appends what
//! the core queued, so requests that arrive during an append share the next
//! one (group commit): one fsync, or one Postgres transaction, per batch.
//!
//! Long polls (activations, effects, update results) wait on a `Notify` that
//! fires after every command, with a short re-check period so timers and
//! lease expiry are seen too.
//!
//! Crash-only: if an append fails, the core is down; the server answers 503
//! to everything and calls `on_down` (the binary exits).

use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use durable_engine::disk::FsDisk;
use durable_engine::*;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::{watch, Notify};

pub struct ServerConfig {
    pub data_dir: PathBuf,
    pub addr: SocketAddr,
    pub engine: Config,
    pub wal: WalConfig,
    /// Called once when the node goes down. The binary exits; an embedded
    /// dev server keeps answering 503.
    pub on_down: Option<Box<dyn Fn(&str) + Send + Sync>>,
}

/// What the flusher has made durable, or why it stopped.
#[derive(Clone, Debug, Default)]
struct Flushed {
    lsn: Lsn,
    down: Option<String>,
}

struct Shared {
    core: Mutex<Core>,
    /// Wakes the flusher.
    kick: Mutex<std::sync::mpsc::Sender<()>>,
    flushed: watch::Sender<Flushed>,
    changed: Notify,
    on_down: Option<Box<dyn Fn(&str) + Send + Sync>>,
    down_reported: Mutex<bool>,
    stopping: AtomicBool,
}

pub fn now_ms() -> Millis {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as Millis
}

const MAX_WAIT_MS: u64 = 30_000;
const RECHECK: Duration = Duration::from_millis(100);

pub struct Running {
    pub addr: SocketAddr,
    pub recovered_records: usize,
    pub truncated_bytes: u64,
    shutdown: Option<tokio::sync::oneshot::Sender<()>>,
    task: tokio::task::JoinHandle<()>,
    shared: Arc<Shared>,
    flusher: Option<std::thread::JoinHandle<()>>,
}

impl Running {
    pub async fn stop(mut self) {
        if let Some(tx) = self.shutdown.take() {
            let _ = tx.send(());
        }
        let _ = (&mut self.task).await;
        self.shared.stopping.store(true, Ordering::SeqCst);
        let _ = self.shared.kick.lock().unwrap().send(());
        if let Some(f) = self.flusher.take() {
            let _ = tokio::task::spawn_blocking(move || f.join()).await;
        }
    }
}

/// Recover from `data_dir`, bind, and serve in the background.
pub async fn start(cfg: ServerConfig) -> Result<Running, String> {
    let disk = FsDisk::open(&cfg.data_dir).map_err(|e| format!("data dir: {e}"))?;
    let store: Box<dyn Store> = Box::new(Wal::new(disk, cfg.wal));
    serve(store, cfg.engine, cfg.addr, cfg.on_down).await
}

/// Recover from `store`, lead, bind, and serve in the background.
pub async fn serve(
    mut store: Box<dyn Store>,
    engine: Config,
    addr: SocketAddr,
    on_down: Option<Box<dyn Fn(&str) + Send + Sync>>,
) -> Result<Running, String> {
    let (core, store, recovered_records, truncated_bytes) =
        tokio::task::spawn_blocking(move || {
            let rec = store.recover().map_err(|e| format!("recovery: {e}"))?;
            let (n, torn) = (rec.records.len(), rec.truncated_bytes);
            let mut core = Core::recover(rec, engine);
            core.lead();
            flush_and_checkpoint(&mut core, store.as_mut()).map_err(|e| e.to_string())?;
            Ok::<_, String>((core, store, n, torn))
        })
        .await
        .map_err(|e| e.to_string())??;
    let (kick, kicked) = std::sync::mpsc::channel();
    let durable = core.durable();
    let shared = Arc::new(Shared {
        core: Mutex::new(core),
        kick: Mutex::new(kick),
        flushed: watch::channel(Flushed {
            lsn: durable,
            down: None,
        })
        .0,
        changed: Notify::new(),
        on_down,
        down_reported: Mutex::new(false),
        stopping: AtomicBool::new(false),
    });
    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .map_err(|e| format!("bind: {e}"))?;
    let addr = listener.local_addr().map_err(|e| e.to_string())?;
    let flusher = {
        let shared = shared.clone();
        std::thread::Builder::new()
            .name("durable-flusher".into())
            .spawn(move || flush_loop(&shared, store, &kicked))
            .map_err(|e| e.to_string())?
    };
    let app = router(shared.clone());
    let (tx, rx) = tokio::sync::oneshot::channel::<()>();
    let ticker = tokio::spawn(tick_loop(shared.clone()));
    let task = tokio::spawn(async move {
        let _ = axum::serve(listener, app)
            .with_graceful_shutdown(async {
                let _ = rx.await;
            })
            .await;
        ticker.abort();
    });
    Ok(Running {
        addr,
        recovered_records,
        truncated_bytes,
        shutdown: Some(tx),
        task,
        shared,
        flusher: Some(flusher),
    })
}

/// The only writer of the store. Appends what the core queued, one batch
/// at a time, and publishes the durable LSN. A checkpoint image is cloned
/// under the core lock (with nothing pending) and written outside it.
fn flush_loop(shared: &Shared, mut store: Box<dyn Store>, kicked: &std::sync::mpsc::Receiver<()>) {
    loop {
        if shared.stopping.load(Ordering::SeqCst) {
            return;
        }
        let _ = kicked.recv_timeout(Duration::from_millis(200));
        while kicked.try_recv().is_ok() {}
        loop {
            let Some(batch) = shared.core.lock().unwrap().take_batch() else {
                break;
            };
            let result = store.append(batch.first, &batch.records);
            let state = {
                let mut core = shared.core.lock().unwrap();
                match &result {
                    Ok(()) => core.flushed(batch.last()),
                    Err(e) => core.fail(e),
                }
                Flushed {
                    lsn: core.durable(),
                    down: core.is_down().map(str::to_string),
                }
            };
            let down = state.down.clone();
            shared.flushed.send_replace(state);
            if let Some(why) = down {
                report_down(shared, &why);
                return;
            }
        }
        if store.wants_checkpoint() {
            let image = {
                let mut core = shared.core.lock().unwrap();
                match flush_now(&mut core, store.as_mut()) {
                    Ok(()) => Some((core.durable(), core.engine.d.clone())),
                    Err(_) => None,
                }
            };
            let result = match &image {
                Some((lsn, d)) => store.checkpoint(*lsn, d),
                None => Ok(()),
            };
            let state = {
                let mut core = shared.core.lock().unwrap();
                if let Err(e) = &result {
                    core.fail(e);
                }
                Flushed {
                    lsn: core.durable(),
                    down: core.is_down().map(str::to_string),
                }
            };
            let down = state.down.clone();
            shared.flushed.send_replace(state);
            if let Some(why) = down {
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

async fn tick_loop(shared: Arc<Shared>) {
    loop {
        tokio::time::sleep(Duration::from_millis(20)).await;
        let due = {
            let core = shared.core.lock().unwrap();
            core.is_down().is_none()
                && core.role() == Role::Leader
                && core.engine.next_due().is_some_and(|t| t <= now_ms())
        };
        if due {
            let _ = exec(&shared, |c, now| c.tick(now)).await;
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
            NodeError::Rejected(e) => {
                let status = match e {
                    EngineError::NotFound(_) => StatusCode::NOT_FOUND,
                    EngineError::StaleLease
                    | EngineError::VersionConflict { .. }
                    | EngineError::Blocked(_) => StatusCode::CONFLICT,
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
    }
}

type ApiResult<T> = Result<Json<T>, ApiError>;

/// Run `f` on the core, then hold its reply until the store has every
/// record the reply may depend on (the output gate).
async fn exec<T, F>(shared: &Arc<Shared>, f: F) -> Result<T, ApiError>
where
    F: FnOnce(&mut Core, Millis) -> Gated<T>,
{
    let (gated, changed) = {
        let mut core = shared.core.lock().unwrap();
        let before = core.applied();
        let gated = f(&mut core, now_ms());
        (gated, core.applied() > before)
    };
    // Wake the long polls only when records were applied: a read waking
    // every poller (itself included) would spin them.
    if changed {
        shared.changed.notify_waiters();
    }
    let mut rx = shared.flushed.subscribe();
    if rx.borrow().lsn < gated.lsn {
        let _ = shared.kick.lock().unwrap().send(());
        let state = rx
            .wait_for(|s| s.lsn >= gated.lsn || s.down.is_some())
            .await
            .map(|s| s.clone())
            .unwrap_or_else(|_| Flushed {
                lsn: 0,
                down: Some("server stopped".into()),
            });
        if state.lsn < gated.lsn {
            return Err(ApiError(NodeError::Down(state.down.unwrap_or_default())));
        }
    }
    gated.result.map_err(ApiError)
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
    Router::new()
        .route("/v1/health", get(health))
        .route("/v1/send", post(send))
        .route("/v1/update", post(update))
        .route("/v1/update/{id}", get(update_status))
        .route("/v1/activations/poll", post(poll_activation))
        .route("/v1/rehydrate", post(rehydrate))
        .route("/v1/commit", post(commit))
        .route("/v1/snapshot", post(snapshot))
        .route("/v1/block", post(block))
        .route("/v1/unblock", post(unblock))
        .route("/v1/effects/poll", post(poll_effect))
        .route("/v1/effects/complete", post(complete_effect))
        .route("/v1/effects/heartbeat", post(heartbeat_effect))
        .route("/v1/entity", post(entity))
        .route("/v1/journal", post(journal))
        .with_state(shared)
}

async fn health(State(s): State<Arc<Shared>>) -> Response {
    let core = s.core.lock().unwrap();
    match core.is_down() {
        Some(why) => (StatusCode::SERVICE_UNAVAILABLE, Json(json!({ "ok": false, "down": why }))).into_response(),
        None => Json(json!({ "ok": true, "epoch": core.engine.d.epoch, "role": format!("{:?}", core.role()).to_lowercase(), "lsn": core.durable() }))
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
    let first = exec(&s, move |c, now| {
        c.update(now, &b.entity, b.action, b.update_id)
    })
    .await?;
    if matches!(first, UpdateReply::Done { .. }) || b.wait_ms == 0 {
        return Ok(Json(first));
    }
    wait_update(&s, id, b.wait_ms)
        .await
        .map(|r| Json(r.unwrap_or(first)))
}

async fn wait_update(
    s: &Arc<Shared>,
    id: String,
    wait_ms: u64,
) -> Result<Option<UpdateReply>, ApiError> {
    let last = Arc::new(Mutex::new(None));
    let seen = last.clone();
    let done = long_poll(s, wait_ms, move |c, _| {
        let gated = c.update_status(&id);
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

#[derive(Deserialize)]
struct WaitQuery {
    #[serde(default)]
    wait_ms: u64,
}

async fn update_status(
    State(s): State<Arc<Shared>>,
    Path(id): Path<String>,
    Query(q): Query<WaitQuery>,
) -> Response {
    match wait_update(&s, id, q.wait_ms).await {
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
}

async fn poll_activation(
    State(s): State<Arc<Shared>>,
    Json(b): Json<PollBody>,
) -> ApiResult<Option<Activation>> {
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
    exec(&s, move |c, _| c.rehydrate(&b.entity)).await.map(Json)
}

async fn commit(
    State(s): State<Arc<Shared>>,
    Json(b): Json<CommitRequest>,
) -> ApiResult<CommitReply> {
    exec(&s, move |c, now| c.commit(now, b)).await.map(Json)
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
    exec(&s, move |c, now| c.block(now, &b.entity, b.reason)).await?;
    Ok(Json(json!({ "ok": true })))
}

async fn unblock(State(s): State<Arc<Shared>>, Json(b): Json<EntityBody>) -> ApiResult<Value> {
    exec(&s, move |c, now| c.unblock(now, &b.entity)).await?;
    Ok(Json(json!({ "ok": true })))
}

async fn poll_effect(
    State(s): State<Arc<Shared>>,
    Json(b): Json<PollBody>,
) -> ApiResult<Option<EffectTask>> {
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
}

async fn complete_effect(
    State(s): State<Arc<Shared>>,
    Json(b): Json<CompleteBody>,
) -> ApiResult<Value> {
    let accepted = exec(&s, move |c, now| {
        c.complete_effect(now, &b.effect_id, b.attempt, b.result)
    })
    .await?;
    Ok(Json(json!({ "accepted": accepted })))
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
    exec(&s, move |c, _| c.entity_view(&b.entity))
        .await
        .map(Json)
}

async fn journal(
    State(s): State<Arc<Shared>>,
    Json(b): Json<EntityBody>,
) -> ApiResult<Vec<JournalEntry>> {
    exec(&s, move |c, _| c.journal(&b.entity)).await.map(Json)
}
