//! The HTTP server: a thin adapter from JSON over HTTP to the `Node`.
//!
//! Every mutation runs on a blocking thread under one lock: decide, append to
//! the WAL, fsync, apply, reply. Long polls (activations, effects, update
//! results) wait on a `Notify` that fires after every mutation, with a short
//! re-check period so timers and lease expiry are seen too.
//!
//! Crash-only: if the node goes down (a failed write or fsync), the server
//! answers 503 to everything and calls `on_down` (the binary exits).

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
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::Notify;

pub struct ServerConfig {
    pub data_dir: PathBuf,
    pub addr: SocketAddr,
    pub engine: Config,
    pub wal: WalConfig,
    /// Called once when the node goes down. The binary exits; an embedded
    /// dev server keeps answering 503.
    pub on_down: Option<Box<dyn Fn(&str) + Send + Sync>>,
}

struct Shared {
    node: Mutex<Node<FsDisk>>,
    changed: Notify,
    on_down: Option<Box<dyn Fn(&str) + Send + Sync>>,
    down_reported: Mutex<bool>,
}

pub fn now_ms() -> Millis {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as Millis
}

const MAX_WAIT_MS: u64 = 30_000;
const RECHECK: Duration = Duration::from_millis(100);

pub struct Running {
    pub addr: SocketAddr,
    pub recovered_records: usize,
    pub truncated_bytes: u64,
    shutdown: Option<tokio::sync::oneshot::Sender<()>>,
    task: tokio::task::JoinHandle<()>,
}

impl Running {
    pub async fn stop(mut self) {
        if let Some(tx) = self.shutdown.take() {
            let _ = tx.send(());
        }
        let _ = self.task.await;
    }
}

/// Recover from `data_dir`, bind, and serve in the background.
pub async fn start(cfg: ServerConfig) -> Result<Running, String> {
    let disk = FsDisk::open(&cfg.data_dir).map_err(|e| format!("data dir: {e}"))?;
    let node = Node::open(disk, cfg.engine, cfg.wal).map_err(|e| e.to_string())?;
    let recovered_records = node.recovered_records;
    let truncated_bytes = node.truncated_bytes;
    let shared = Arc::new(Shared {
        node: Mutex::new(node),
        changed: Notify::new(),
        on_down: cfg.on_down,
        down_reported: Mutex::new(false),
    });
    let listener = tokio::net::TcpListener::bind(cfg.addr).await.map_err(|e| format!("bind: {e}"))?;
    let addr = listener.local_addr().map_err(|e| e.to_string())?;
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
    Ok(Running { addr, recovered_records, truncated_bytes, shutdown: Some(tx), task })
}

async fn tick_loop(shared: Arc<Shared>) {
    loop {
        tokio::time::sleep(Duration::from_millis(20)).await;
        let due = {
            let node = shared.node.lock().unwrap();
            node.is_down().is_none() && node.engine.next_due().is_some_and(|t| t <= now_ms())
        };
        if due {
            let _ = exec(&shared, |n, now| n.tick(now)).await;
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
            NodeError::Down(why) => {
                (StatusCode::SERVICE_UNAVAILABLE, json!({ "code": "down", "message": why }))
            }
            NodeError::Rejected(e) => {
                let status = match e {
                    EngineError::NotFound(_) => StatusCode::NOT_FOUND,
                    EngineError::StaleLease
                    | EngineError::VersionConflict { .. }
                    | EngineError::Blocked(_) => StatusCode::CONFLICT,
                    EngineError::Invalid(_) => StatusCode::BAD_REQUEST,
                    EngineError::TooLarge(_) => StatusCode::PAYLOAD_TOO_LARGE,
                };
                (status, json!({ "code": error_code(e), "message": e.to_string() }))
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

/// Run `f` on the node, on a blocking thread (it may fsync), then wake the
/// long polls.
async fn exec<T, F>(shared: &Arc<Shared>, f: F) -> Result<T, ApiError>
where
    T: Send + 'static,
    F: FnOnce(&mut Node<FsDisk>, Millis) -> Result<T, NodeError> + Send + 'static,
{
    let s = shared.clone();
    let result = tokio::task::spawn_blocking(move || {
        let mut node = s.node.lock().unwrap();
        let r = f(&mut node, now_ms());
        let down = node.is_down().map(str::to_string);
        (r, down)
    })
    .await
    .expect("node task panicked");
    let (r, down) = result;
    if let Some(why) = down {
        report_down(shared, &why);
    }
    shared.changed.notify_waiters();
    r.map_err(ApiError)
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
    T: Send + 'static,
    F: Fn(&mut Node<FsDisk>, Millis) -> Result<Option<T>, NodeError> + Send + Sync + Clone + 'static,
{
    let deadline = tokio::time::Instant::now() + Duration::from_millis(wait_ms.min(MAX_WAIT_MS));
    loop {
        let notified = shared.changed.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if let Some(v) = exec(shared, f.clone()).await? {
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
    let node = s.node.lock().unwrap();
    match node.is_down() {
        Some(why) => (StatusCode::SERVICE_UNAVAILABLE, Json(json!({ "ok": false, "down": why }))).into_response(),
        None => Json(json!({ "ok": true, "epoch": node.engine.d.epoch })).into_response(),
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
    exec(&s, move |n, now| n.send(now, &b.entity, b.action, b.idempotency_key)).await.map(Json)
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
    let first = exec(&s, move |n, now| n.update(now, &b.entity, b.action, b.update_id)).await?;
    if matches!(first, UpdateReply::Done { .. }) || b.wait_ms == 0 {
        return Ok(Json(first));
    }
    wait_update(&s, id, b.wait_ms).await.map(|r| Json(r.unwrap_or(first)))
}

async fn wait_update(s: &Arc<Shared>, id: String, wait_ms: u64) -> Result<Option<UpdateReply>, ApiError> {
    let last = Arc::new(Mutex::new(None));
    let seen = last.clone();
    let done = long_poll(s, wait_ms, move |n, _| {
        let status = n.update_status(&id)?;
        let finished = matches!(status, Some(UpdateReply::Done { .. }));
        *seen.lock().unwrap() = status.clone();
        Ok(if finished { status } else { None })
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
        Ok(None) => (StatusCode::NOT_FOUND, Json(json!({ "error": { "code": "not_found", "message": "unknown update" } })))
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

async fn poll_activation(State(s): State<Arc<Shared>>, Json(b): Json<PollBody>) -> ApiResult<Option<Activation>> {
    let (worker, types) = (b.worker, b.types);
    long_poll(&s, b.wait_ms, move |n, now| n.poll_activation(now, &worker, &types)).await.map(Json)
}

#[derive(Deserialize, Serialize)]
pub struct EntityBody {
    pub entity: EntityKey,
}

async fn rehydrate(State(s): State<Arc<Shared>>, Json(b): Json<EntityBody>) -> ApiResult<Rehydration> {
    exec(&s, move |n, _| n.rehydrate(&b.entity)).await.map(Json)
}

async fn commit(State(s): State<Arc<Shared>>, Json(b): Json<CommitRequest>) -> ApiResult<CommitReply> {
    exec(&s, move |n, now| n.commit(now, b)).await.map(Json)
}

#[derive(Deserialize, Serialize)]
pub struct SnapshotBody {
    pub entity: EntityKey,
    pub version: u64,
    pub schema: u32,
    pub state: Value,
}

async fn snapshot(State(s): State<Arc<Shared>>, Json(b): Json<SnapshotBody>) -> ApiResult<Value> {
    let blob = StateBlob { schema: b.schema, state: b.state };
    let stored = exec(&s, move |n, now| n.snapshot(now, &b.entity, b.version, blob)).await?;
    Ok(Json(json!({ "stored": stored })))
}

#[derive(Deserialize, Serialize)]
pub struct BlockBody {
    pub entity: EntityKey,
    pub reason: String,
}

async fn block(State(s): State<Arc<Shared>>, Json(b): Json<BlockBody>) -> ApiResult<Value> {
    exec(&s, move |n, now| n.block(now, &b.entity, b.reason)).await?;
    Ok(Json(json!({ "ok": true })))
}

async fn unblock(State(s): State<Arc<Shared>>, Json(b): Json<EntityBody>) -> ApiResult<Value> {
    exec(&s, move |n, now| n.unblock(now, &b.entity)).await?;
    Ok(Json(json!({ "ok": true })))
}

async fn poll_effect(State(s): State<Arc<Shared>>, Json(b): Json<PollBody>) -> ApiResult<Option<EffectTask>> {
    let (worker, types) = (b.worker, b.types);
    long_poll(&s, b.wait_ms, move |n, now| n.poll_effect(now, &worker, &types)).await.map(Json)
}

#[derive(Deserialize, Serialize)]
pub struct CompleteBody {
    pub effect_id: String,
    pub attempt: u32,
    pub result: EffectResult,
}

async fn complete_effect(State(s): State<Arc<Shared>>, Json(b): Json<CompleteBody>) -> ApiResult<Value> {
    let accepted = exec(&s, move |n, now| n.complete_effect(now, &b.effect_id, b.attempt, b.result)).await?;
    Ok(Json(json!({ "accepted": accepted })))
}

#[derive(Deserialize, Serialize)]
pub struct HeartbeatBody {
    pub effect_id: String,
    pub attempt: u32,
}

async fn heartbeat_effect(State(s): State<Arc<Shared>>, Json(b): Json<HeartbeatBody>) -> ApiResult<Value> {
    let ok = exec(&s, move |n, now| n.heartbeat_effect(now, &b.effect_id, b.attempt)).await?;
    Ok(Json(json!({ "ok": ok })))
}

async fn entity(State(s): State<Arc<Shared>>, Json(b): Json<EntityBody>) -> ApiResult<Option<EntityView>> {
    exec(&s, move |n, _| n.entity_view(&b.entity)).await.map(Json)
}

async fn journal(State(s): State<Arc<Shared>>, Json(b): Json<EntityBody>) -> ApiResult<Vec<JournalEntry>> {
    exec(&s, move |n, _| n.journal(&b.entity)).await.map(Json)
}
