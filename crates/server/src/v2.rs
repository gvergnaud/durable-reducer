//! Track 0: Partitioned Kernel v2 HTTP endpoints and Multiplexed Bidirectional
//! Worker WebSocket Stream (`WS /v2/worker/stream`).

use crate::stream_plane::{ws_entity_stream, StreamPlane};
use crate::{ensure, exec, now_ms, ApiError, ApiResult, Shared};
use axum::body::Bytes;
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{DefaultBodyLimit, Path, Query, State};
use axum::http::{header, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use dashmap::DashMap;
use durable_engine::*;
use durable_postgres::PgAux;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, Notify};

const MAX_V2_BODY_BYTES: usize = 64 << 20;

#[derive(Clone)]
pub enum AuxStore {
    Pg(Vec<PgAux>),
    Local(Arc<LocalAux>),
}

pub struct LocalAux {
    data_dir: PathBuf,
    logs: DashMap<(EntityKey, String), BTreeMap<u64, Vec<u8>>>,
}

impl LocalAux {
    pub fn new(data_dir: PathBuf) -> Self {
        Self {
            data_dir,
            logs: DashMap::new(),
        }
    }

    pub fn apply_log_change(&self, change: LogChange) {
        match change {
            LogChange::Append {
                entity,
                log,
                first_seq,
                entries,
            } => {
                let mut map = self.logs.entry((entity, log)).or_default();
                for (i, entry) in entries.iter().enumerate() {
                    if let Ok(bytes) = encode_cbor(entry) {
                        map.insert(first_seq + i as u64, bytes);
                    }
                }
            }
            LogChange::TrimBefore {
                entity,
                log,
                before_seq,
            } => {
                if let Some(mut map) = self.logs.get_mut(&(entity, log)) {
                    *map = map.split_off(&before_seq);
                }
            }
            LogChange::RemoveAll { entity } => {
                self.logs.retain(|(k, _), _| k != &entity);
            }
        }
    }
}

impl AuxStore {
    pub fn record_local_commit(
        &self,
        entity: &EntityKey,
        log_ops: &[LogOp],
        before_cursors: &BTreeMap<String, LogCursor>,
    ) {
        let AuxStore::Local(local) = self else {
            return;
        };
        let mut cursors = before_cursors.clone();
        for op in log_ops {
            match op {
                LogOp::Append { log, entries } if !entries.is_empty() => {
                    let c = cursors.entry(log.clone()).or_default();
                    let first_seq = c.next_seq;
                    c.next_seq += entries.len() as u64;
                    local.apply_log_change(LogChange::Append {
                        entity: entity.clone(),
                        log: log.clone(),
                        first_seq,
                        entries: entries.clone(),
                    });
                }
                LogOp::TrimBefore { log, before_seq } => {
                    let c = cursors.entry(log.clone()).or_default();
                    let clamped = (*before_seq).min(c.next_seq);
                    if clamped > c.first_seq {
                        c.first_seq = clamped;
                    }
                    local.apply_log_change(LogChange::TrimBefore {
                        entity: entity.clone(),
                        log: log.clone(),
                        before_seq: clamped,
                    });
                }
                _ => {}
            }
        }
    }

    pub async fn put_blob(&self, bytes: Bytes) -> Result<(String, usize), String> {
        match self {
            AuxStore::Pg(pgs) => {
                let pg = pgs[0].clone();
                tokio::task::spawn_blocking(move || pg.put_blob(&bytes).map_err(|e| e.to_string()))
                    .await
                    .map_err(|e| e.to_string())?
            }
            AuxStore::Local(local) => {
                let dir = local.data_dir.clone();
                tokio::task::spawn_blocking(move || {
                    let sha = sha256_hex(&bytes);
                    let path = dir.join(format!("blob-{sha}.bin"));
                    if !path.exists() {
                        let tmp = dir.join(format!("blob-{sha}.bin.tmp"));
                        std::fs::write(&tmp, &bytes).map_err(|e| e.to_string())?;
                        std::fs::rename(&tmp, &path).map_err(|e| e.to_string())?;
                    }
                    Ok((sha, bytes.len()))
                })
                .await
                .map_err(|e| e.to_string())?
            }
        }
    }

    pub async fn get_blob(&self, sha256: String) -> Result<Option<Vec<u8>>, String> {
        if sha256.len() != 64 || !sha256.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Ok(None);
        }
        match self {
            AuxStore::Pg(pgs) => {
                let pg = pgs[0].clone();
                tokio::task::spawn_blocking(move || pg.get_blob(&sha256).map_err(|e| e.to_string()))
                    .await
                    .map_err(|e| e.to_string())?
            }
            AuxStore::Local(local) => {
                let dir = local.data_dir.clone();
                tokio::task::spawn_blocking(move || {
                    let path = dir.join(format!("blob-{sha256}.bin"));
                    match std::fs::read(&path) {
                        Ok(b) => Ok(Some(b)),
                        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
                        Err(e) => Err(e.to_string()),
                    }
                })
                .await
                .map_err(|e| e.to_string())?
            }
        }
    }

    pub async fn read_entity_log(
        &self,
        entity: EntityKey,
        log: String,
        from_seq: u64,
        limit: usize,
    ) -> Result<EntityLogPage, String> {
        match self {
            AuxStore::Pg(pgs) => {
                let idx = if pgs.len() == 1 { 0 } else { shard_of(&entity, pgs.len()) };
                let pg = pgs[idx].clone();
                tokio::task::spawn_blocking(move || {
                    pg.read_entity_log(&entity, &log, from_seq, limit)
                        .map_err(|e| e.to_string())
                })
                .await
                .map_err(|e| e.to_string())?
            }
            AuxStore::Local(local) => {
                let Some(map) = local.logs.get(&(entity, log)) else {
                    return Ok(EntityLogPage::default());
                };
                let first_seq = map.keys().next().copied().unwrap_or(0);
                let next_seq = map.keys().next_back().map_or(first_seq, |k| k + 1);
                let limit = limit.clamp(1, 10_000);
                let mut entries = Vec::new();
                for (&seq, bytes) in map.range(from_seq..).take(limit) {
                    let payload = decode_cbor(bytes)?;
                    entries.push(EntityLogEntry { seq, payload });
                }
                Ok(EntityLogPage {
                    first_seq,
                    next_seq,
                    entries,
                })
            }
        }
    }
}

#[derive(Default)]
pub struct WorkerRegistry {
    senders: DashMap<String, mpsc::UnboundedSender<ServerToWorker>>,
    effect_owners: DashMap<String, String>,
}

impl WorkerRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register(&self, worker_id: String, tx: mpsc::UnboundedSender<ServerToWorker>) {
        self.senders.insert(worker_id, tx);
    }

    pub fn unregister(&self, worker_id: &str) {
        self.senders.remove(worker_id);
        self.effect_owners.retain(|_, w| w != worker_id);
    }

    pub fn track_effect(&self, effect_id: String, worker_id: String) {
        self.effect_owners.insert(effect_id, worker_id);
    }

    pub fn untrack_effect(&self, effect_id: &str) {
        self.effect_owners.remove(effect_id);
    }

    pub fn push_cancel(&self, entity: &EntityKey, effect_id: &str, scope: Option<String>) {
        if let Some((_, worker_id)) = self.effect_owners.remove(effect_id) {
            if let Some(tx) = self.senders.get(&worker_id) {
                let _ = tx.send(ServerToWorker::CancelEffect {
                    entity_key: entity.clone(),
                    effect_id: effect_id.to_string(),
                    scope,
                });
            }
        }
    }
}

pub(crate) struct V2State {
    pub shards: Vec<Arc<Shared>>,
    pub wake: Arc<Notify>,
    pub stream_plane: Arc<StreamPlane>,
    pub workers: Arc<WorkerRegistry>,
    pub aux: AuxStore,
}

impl V2State {
    fn shard_for(&self, key: &EntityKey) -> &Arc<Shared> {
        if self.shards.len() == 1 {
            &self.shards[0]
        } else {
            &self.shards[shard_of(key, self.shards.len())]
        }
    }
}

pub(crate) fn router(state: Arc<V2State>) -> Router {
    let stream_routes = Router::new()
        .route(
            "/v2/entities/{entity_type}/{entity_id}/stream",
            get(ws_entity_stream),
        )
        .with_state(state.stream_plane.clone());

    Router::new()
        .route("/v2/blobs", post(put_blob))
        .route("/v2/blobs/{sha256}", get(get_blob))
        .route(
            "/v2/entities/{entity_type}/{entity_id}/logs/{log}",
            get(read_log),
        )
        .route(
            "/v2/entities/{entity_type}/{entity_id}/actions",
            post(post_action),
        )
        .route(
            "/v2/entities/{entity_type}/{entity_id}/updates",
            post(post_update),
        )
        .route("/v2/promises/{promise_id}/resolve", post(resolve_promise_v2))
        .route("/v2/entities/{entity_type}/{entity_id}/hot", get(get_hot))
        .route("/v2/worker/stream", get(ws_worker_stream))
        .layer(DefaultBodyLimit::max(MAX_V2_BODY_BYTES))
        .with_state(state)
        .merge(stream_routes)
}

// ── HTTP Handlers ───────────────────────────────────────────────────────────

#[derive(Serialize)]
struct BlobReply {
    sha256: String,
    size: usize,
}

async fn put_blob(State(s): State<Arc<V2State>>, body: Bytes) -> Response {
    match s.aux.put_blob(body).await {
        Ok((sha256, size)) => (StatusCode::OK, Json(BlobReply { sha256, size })).into_response(),
        Err(msg) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": { "code": "io", "message": msg } })),
        )
            .into_response(),
    }
}

async fn get_blob(State(s): State<Arc<V2State>>, Path(sha256): Path<String>) -> Response {
    match s.aux.get_blob(sha256).await {
        Ok(Some(bytes)) => (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "application/octet-stream")],
            bytes,
        )
            .into_response(),
        Ok(None) => (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": { "code": "not_found", "message": "blob not found" } })),
        )
            .into_response(),
        Err(msg) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": { "code": "io", "message": msg } })),
        )
            .into_response(),
    }
}

#[derive(Deserialize)]
struct LogQuery {
    #[serde(default)]
    from_seq: u64,
    #[serde(default = "default_log_limit")]
    limit: usize,
}

fn default_log_limit() -> usize {
    200
}

async fn read_log(
    State(s): State<Arc<V2State>>,
    Path((entity_type, entity_id, log)): Path<(String, String, String)>,
    Query(q): Query<LogQuery>,
) -> Response {
    let entity = EntityKey::new(entity_type, entity_id);
    match s.aux.read_entity_log(entity, log, q.from_seq, q.limit).await {
        Ok(page) => (StatusCode::OK, Json(page)).into_response(),
        Err(msg) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": { "code": "io", "message": msg } })),
        )
            .into_response(),
    }
}

#[derive(Deserialize)]
struct ActionBody {
    #[serde(alias = "type")]
    kind: String,
    #[serde(default)]
    payload: Value,
    #[serde(default)]
    dedup_key: Option<String>,
}

async fn post_action(
    State(s): State<Arc<V2State>>,
    Path((entity_type, entity_id)): Path<(String, String)>,
    Json(b): Json<ActionBody>,
) -> ApiResult<SendReply> {
    let entity = EntityKey::new(entity_type, entity_id);
    let shard = s.shard_for(&entity);
    ensure(shard, vec![entity.clone()]).await?;
    let action = Action {
        ty: b.kind,
        payload: b.payload,
    };
    let reply = exec(shard, |c, now| c.send(now, &entity, action, b.dedup_key)).await?;
    s.wake.notify_waiters();
    Ok(Json(reply))
}

#[derive(Deserialize)]
struct UpdateV2Body {
    #[serde(alias = "type")]
    kind: String,
    #[serde(default)]
    payload: Value,
    #[serde(default)]
    update_id: Option<String>,
    #[serde(default)]
    timeout_ms: Option<u64>,
}

async fn post_update(
    State(s): State<Arc<V2State>>,
    Path((entity_type, entity_id)): Path<(String, String)>,
    Json(b): Json<UpdateV2Body>,
) -> ApiResult<UpdateReply> {
    let entity = EntityKey::new(entity_type, entity_id);
    let shard = s.shard_for(&entity);
    ensure(shard, vec![entity.clone()]).await?;
    static UPDATE_SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
    let update_id = b.update_id.unwrap_or_else(|| {
        format!(
            "u-{}-{}",
            now_ms(),
            UPDATE_SEQ.fetch_add(1, Ordering::Relaxed)
        )
    });
    let action = Action {
        ty: b.kind,
        payload: b.payload,
    };
    let reply = exec(shard, |c, now| {
        c.update(now, &entity, action, update_id.clone())
    })
    .await?;
    s.wake.notify_waiters();
    if matches!(reply, UpdateReply::Done { .. }) {
        return Ok(Json(reply));
    }
    let timeout = b.timeout_ms.unwrap_or(30_000);
    let done = crate::wait_update_pub(shard, entity, update_id, timeout)
        .await?
        .unwrap_or(reply);
    Ok(Json(done))
}

#[derive(Deserialize)]
struct ResolvePromiseV2Body {
    #[serde(default, alias = "value")]
    payload: Value,
}

async fn resolve_promise_internal(s: &Arc<V2State>, promise_id: &str, payload: Value) -> ApiResult<SendReply> {
    let mut target: Option<(&Arc<Shared>, EntityKey)> = None;
    for shard in &s.shards {
        if let Some((entity, _)) = shard.term.lock().unwrap().core.promise_entity(promise_id) {
            target = Some((shard, entity));
            break;
        }
    }
    let Some((shard, entity)) = target else {
        return Err(ApiError(NodeError::Rejected(EngineError::NotFound(format!("promise {promise_id}")))));
    };
    ensure(shard, vec![entity]).await?;
    let reply = exec(shard, |c, now| c.resolve_promise_by_id(now, promise_id, payload)).await?;
    s.wake.notify_waiters();
    Ok(Json(reply))
}

async fn resolve_promise_v2(
    State(s): State<Arc<V2State>>,
    Path(promise_id): Path<String>,
    Json(b): Json<ResolvePromiseV2Body>,
) -> ApiResult<SendReply> {
    resolve_promise_internal(&s, &promise_id, b.payload).await
}

async fn get_hot(
    State(s): State<Arc<V2State>>,
    Path((entity_type, entity_id)): Path<(String, String)>,
) -> Response {
    let entity = EntityKey::new(entity_type, entity_id);
    let shard = s.shard_for(&entity);
    if let Err(e) = ensure(shard, vec![entity.clone()]).await {
        return e.into_response();
    }
    match exec(shard, |c, _| c.hot_view(&entity)).await {
        Ok(Some(view)) => (StatusCode::OK, Json(view)).into_response(),
        Ok(None) => (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": { "code": "not_found", "message": "entity not found" } })),
        )
            .into_response(),
        Err(e) => e.into_response(),
    }
}

// ── Multiplexed Bidirectional Worker Stream (`WS /v2/worker/stream`) ────────

async fn ws_worker_stream(
    ws: WebSocketUpgrade,
    State(state): State<Arc<V2State>>,
) -> impl IntoResponse {
    ws.on_upgrade(move |socket| handle_worker_ws(socket, state))
}

fn decode_worker_frame(msg: Message) -> Option<(Result<WorkerToServer, String>, bool)> {
    match msg {
        Message::Text(txt) => Some((
            serde_json::from_str::<WorkerToServer>(&txt).map_err(|e| e.to_string()),
            false,
        )),
        Message::Binary(bin) => Some((decode_cbor::<WorkerToServer>(&bin), true)),
        _ => None,
    }
}

fn encode_server_frame(frame: &ServerToWorker, use_cbor: bool) -> Result<Message, String> {
    if use_cbor {
        encode_cbor(frame).map(|b| Message::Binary(b.into()))
    } else {
        serde_json::to_string(frame)
            .map(|t| Message::Text(t.into()))
            .map_err(|e| e.to_string())
    }
}

fn error_code(err: &ApiError) -> (&'static str, String) {
    match &err.0 {
        NodeError::Rejected(EngineError::StaleLease) => ("stale_lease", err.0.to_string()),
        NodeError::Rejected(EngineError::VersionConflict { .. }) => {
            ("version_conflict", err.0.to_string())
        }
        NodeError::Rejected(EngineError::NotFound(_)) => ("not_found", err.0.to_string()),
        NodeError::Rejected(EngineError::Ended(_)) => ("ended", err.0.to_string()),
        NodeError::Rejected(EngineError::Blocked(_)) => ("blocked", err.0.to_string()),
        NodeError::Rejected(EngineError::Invalid(_)) => ("invalid", err.0.to_string()),
        NodeError::Rejected(EngineError::TooLarge(_)) => ("too_large", err.0.to_string()),
        NodeError::NotLeader { .. } => ("not_leader", err.0.to_string()),
        NodeError::NotLoaded(_) => ("not_loaded", err.0.to_string()),
        NodeError::Down(_) => ("down", err.0.to_string()),
    }
}

async fn handle_worker_ws(mut socket: WebSocket, state: Arc<V2State>) {
    let (worker_id, entity_types, build_id, max_transitions, max_effects, use_cbor) = loop {
        match socket.recv().await {
            Some(Ok(Message::Ping(p))) => {
                let _ = socket.send(Message::Pong(p)).await;
            }
            Some(Ok(msg)) => match decode_worker_frame(msg) {
                Some((
                    Ok(WorkerToServer::Register {
                        worker_id,
                        entity_types,
                        build_id,
                        max_in_flight_transitions,
                        max_in_flight_effects,
                    }),
                    use_cbor,
                )) => {
                    break (
                        worker_id,
                        entity_types,
                        build_id,
                        max_in_flight_transitions.max(1),
                        max_in_flight_effects.max(1),
                        use_cbor,
                    );
                }
                Some((Err(e), use_cbor)) => {
                    let err = ServerToWorker::CommitErr {
                        request_id: String::new(),
                        entity_key: EntityKey::new("_", "_"),
                        code: "invalid_register".into(),
                        message: e,
                    };
                    if let Ok(m) = encode_server_frame(&err, use_cbor) {
                        let _ = socket.send(m).await;
                    }
                    return;
                }
                Some((Ok(_), use_cbor)) => {
                    let err = ServerToWorker::CommitErr {
                        request_id: String::new(),
                        entity_key: EntityKey::new("_", "_"),
                        code: "expected_register".into(),
                        message: "first frame must be Register".into(),
                    };
                    if let Ok(m) = encode_server_frame(&err, use_cbor) {
                        let _ = socket.send(m).await;
                    }
                    return;
                }
                None => return,
            },
            _ => return,
        }
    };

    let (out_tx, mut out_rx) = mpsc::unbounded_channel::<ServerToWorker>();
    state.workers.register(worker_id.clone(), out_tx.clone());

    let in_flight_transitions = Arc::new(AtomicUsize::new(0));
    let in_flight_effects = Arc::new(AtomicUsize::new(0));
    let credit_notify = Arc::new(Notify::new());

    let disp_state = state.clone();
    let disp_worker = worker_id.clone();
    let disp_types = entity_types.clone();
    let disp_build = build_id.clone();
    let disp_tx = out_tx.clone();
    let disp_tr = in_flight_transitions.clone();
    let disp_fx = in_flight_effects.clone();
    let disp_credit = credit_notify.clone();

    let dispatcher = tokio::spawn(async move {
        let mut renew_interval = tokio::time::interval(Duration::from_millis(200));
        renew_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            let mut dispatched_any = false;

            for shard in &disp_state.shards {
                if disp_tr.load(Ordering::Relaxed) >= max_transitions {
                    break;
                }
                if let Ok(batches) =
                    exec(shard, |c, now| c.drain_worker_inboxes(now, &disp_worker)).await
                {
                    for (entity_key, fence_token, items) in batches {
                        disp_tr.fetch_add(1, Ordering::Relaxed);
                        dispatched_any = true;
                        if disp_tx
                            .send(ServerToWorker::InboxBatch {
                                entity_key,
                                fence_token,
                                items,
                            })
                            .is_err()
                        {
                            return;
                        }
                    }
                }
            }

            while disp_tr.load(Ordering::Relaxed) < max_transitions {
                let mut got_one = false;
                for shard in &disp_state.shards {
                    if disp_tr.load(Ordering::Relaxed) >= max_transitions {
                        break;
                    }
                    let act = exec(shard, |c, now| {
                        c.poll_v2_activation(now, &disp_worker, &disp_types, disp_build.as_deref())
                    })
                    .await
                    .ok()
                    .flatten();
                    if let Some(act) = act {
                        disp_tr.fetch_add(1, Ordering::Relaxed);
                        got_one = true;
                        dispatched_any = true;
                        if disp_tx
                            .send(ServerToWorker::Activate {
                                entity_key: act.entity_key,
                                fence_token: act.fence_token,
                                version: act.version,
                                schema_version: act.schema_version,
                                hot_state: act.hot_state,
                                log_cursors: act.log_cursors,
                                cancelled_scopes: act.cancelled_scopes,
                                inbox: act.inbox,
                                pinned_build: act.pinned_build,
                            })
                            .is_err()
                        {
                            return;
                        }
                    }
                }
                if !got_one {
                    break;
                }
            }

            while disp_fx.load(Ordering::Relaxed) < max_effects {
                let mut got_one = false;
                for shard in &disp_state.shards {
                    if disp_fx.load(Ordering::Relaxed) >= max_effects {
                        break;
                    }
                    let fx = exec(shard, |c, now| c.poll_effect(now, &disp_worker, &disp_types))
                        .await
                        .ok()
                        .flatten();
                    if let Some(task) = fx {
                        disp_fx.fetch_add(1, Ordering::Relaxed);
                        got_one = true;
                        dispatched_any = true;
                        disp_state
                            .workers
                            .track_effect(task.effect_id.clone(), disp_worker.clone());
                        let idempotency_key = task
                            .idempotency_key
                            .unwrap_or_else(|| format!("{}:{}", task.effect_id, task.attempt));
                        if disp_tx
                            .send(ServerToWorker::DispatchEffect {
                                entity_key: task.entity,
                                effect_id: task.effect_id,
                                scope: task.scope,
                                kind: task.name,
                                payload: task.input,
                                idempotency_key,
                                attempt: task.attempt,
                            })
                            .is_err()
                        {
                            return;
                        }
                    }
                }
                if !got_one {
                    break;
                }
            }

            if dispatched_any {
                continue;
            }

            let wake_fut = disp_state.wake.notified();
            let shard0_fut = disp_state.shards[0].changed.notified();
            let credit_fut = disp_credit.notified();
            tokio::select! {
                _ = wake_fut => {}
                _ = shard0_fut => {}
                _ = credit_fut => {}
                _ = renew_interval.tick() => {}
            }
        }
    });

    loop {
        tokio::select! {
            biased;
            maybe_out = out_rx.recv() => {
                let Some(frame) = maybe_out else { break };
                match encode_server_frame(&frame, use_cbor) {
                    Ok(msg) => {
                        if socket.send(msg).await.is_err() {
                            break;
                        }
                    }
                    Err(_) => continue,
                }
            }
            maybe_in = socket.recv() => {
                let Some(Ok(msg)) = maybe_in else { break };
                match msg {
                    Message::Ping(p) => {
                        if socket.send(Message::Pong(p)).await.is_err() {
                            break;
                        }
                    }
                    Message::Pong(_) => {}
                    Message::Close(_) => break,
                    other => {
                        let Some((parsed, _)) = decode_worker_frame(other) else { continue };
                        let frame = match parsed {
                            Ok(f) => f,
                            Err(e) => {
                                tracing::warn!(worker_id = %worker_id, error = %e, "invalid v2 worker frame");
                                let _ = out_tx.send(ServerToWorker::CommitErr {
                                    request_id: String::new(),
                                    entity_key: EntityKey::new("_", "_"),
                                    code: "invalid_frame".into(),
                                    message: e,
                                });
                                continue;
                            }
                        };
                        match frame {
                            WorkerToServer::StreamChunk {
                                entity_key,
                                durable_seq,
                                sub_seq,
                                payload,
                            } => {
                                state.stream_plane.publish(EphemeralStreamEvent {
                                    entity_key,
                                    durable_seq,
                                    sub_seq,
                                    payload,
                                });
                            }
                            WorkerToServer::Commit {
                                request_id,
                                entity_key,
                                fence_token,
                                expected_version,
                                schema_version,
                                through_seq,
                                hot_ops,
                                log_ops,
                                effects,
                                cancel_scopes,
                                promises,
                                timers,
                                cancel_timers,
                                replies,
                                sends,
                                resolve_promises,
                                pinned_build,
                                active,
                                release,
                            } => {
                                let st = state.clone();
                                let tx = out_tx.clone();
                                let tr = in_flight_transitions.clone();
                                let cn = credit_notify.clone();
                                tokio::spawn(async move {
                                    handle_commit_task(
                                        st, tx, tr, cn, request_id, entity_key, fence_token,
                                        expected_version, schema_version, through_seq, hot_ops,
                                        log_ops, effects, cancel_scopes, promises, timers,
                                        cancel_timers, replies, sends, resolve_promises, pinned_build, active, release,
                                    ).await;
                                });
                            }
                            WorkerToServer::EffectResult {
                                entity_key,
                                effect_id,
                                scope: _,
                                ok,
                                payload,
                            } => {
                                let st = state.clone();
                                let fx = in_flight_effects.clone();
                                let cn = credit_notify.clone();
                                tokio::spawn(async move {
                                    st.workers.untrack_effect(&effect_id);
                                    let _ = fx.try_update(Ordering::Relaxed, Ordering::Relaxed, |v| {
                                        Some(v.saturating_sub(1))
                                    });
                                    cn.notify_one();
                                    let shard = st.shard_for(&entity_key).clone();
                                    let _ = ensure(&shard, vec![entity_key]).await;
                                    let result = if ok {
                                        EffectResult::Ok { output: payload }
                                    } else {
                                        let retryable = payload.get("retryable").and_then(|v| v.as_bool()).unwrap_or(true);
                                        let msg = payload.as_str().map(str::to_string)
                                            .or_else(|| payload.get("error").and_then(|v| v.as_str()).map(str::to_string))
                                            .unwrap_or_else(|| payload.to_string());
                                        EffectResult::Err { error: msg, retryable }
                                    };
                                    let _ = exec(&shard, |c, now| {
                                        let attempt = c.engine.effect_attempt(&effect_id).unwrap_or(1);
                                        c.complete_effect(now, &effect_id, attempt, result)
                                    })
                                    .await;
                                    st.wake.notify_waiters();
                                });
                            }
                            WorkerToServer::Release {
                                entity_key,
                                fence_token,
                            } => {
                                let st = state.clone();
                                let tr = in_flight_transitions.clone();
                                let cn = credit_notify.clone();
                                tokio::spawn(async move {
                                    let shard = st.shard_for(&entity_key).clone();
                                    let _ = exec(&shard, |c, _| c.release(&entity_key, fence_token))
                                        .await;
                                    let _ = tr.try_update(Ordering::Relaxed, Ordering::Relaxed, |v| {
                                        Some(v.saturating_sub(1))
                                    });
                                    cn.notify_one();
                                    st.wake.notify_waiters();
                                });
                            }
                            WorkerToServer::Register { .. } => {}
                        }
                    }
                }
            }
        }
    }

    // Instant lease revocation on WebSocket disconnect!
    dispatcher.abort();
    state.workers.unregister(&worker_id);
    let now = now_ms();
    for shard in &state.shards {
        let released = {
            let mut t = shard.term.lock().unwrap();
            t.core.engine.release_worker(now, &worker_id)
        };
        if !released.is_empty() {
            shard
                .metrics
                .dropped_releases
                .fetch_add(released.len() as u64, Ordering::Relaxed);
            shard.notify_changed();
        }
    }
    state.wake.notify_waiters();
}

#[allow(clippy::too_many_arguments)]
async fn handle_commit_task(
    st: Arc<V2State>,
    tx: mpsc::UnboundedSender<ServerToWorker>,
    tr: Arc<AtomicUsize>,
    cn: Arc<Notify>,
    request_id: String,
    entity_key: EntityKey,
    fence_token: u64,
    expected_version: u64,
    schema_version: u32,
    through_seq: Option<u64>,
    hot_ops: Vec<HotOp>,
    log_ops: Vec<LogOp>,
    effects: Vec<V2EffectSpec>,
    cancel_scopes: Vec<String>,
    promises: Vec<V2PromiseSpec>,
    timers: Vec<V2TimerSpec>,
    cancel_timers: Vec<String>,
    replies: Vec<V2Reply>,
    sends: Vec<SendSpec>,
    resolve_promises: Vec<V2PromiseResolve>,
    pinned_build: Option<Option<String>>,
    active: Option<bool>,
    release: bool,
) {
    let shard = st.shard_for(&entity_key).clone();
    let log_ops_copy = if matches!(st.aux, AuxStore::Local(_)) {
        Some(log_ops.clone())
    } else {
        None
    };
    let before_cursors = if log_ops_copy.is_some() {
        shard
            .term
            .lock()
            .unwrap()
            .core
            .engine
            .hot_view(&entity_key)
            .map(|v| v.log_cursors)
            .unwrap_or_default()
    } else {
        BTreeMap::new()
    };
    let req = V2CommitRequest {
        entity: entity_key.clone(),
        fence_token,
        expected_version,
        through_seq,
        schema_version,
        hot_ops,
        log_ops,
        effects,
        cancel_scopes,
        promises,
        timers,
        cancel_timers,
        replies,
        sends,
        pinned_build,
        active,
        end: None,
    };
    let mut keys_to_load = vec![entity_key.clone()];
    for s in &req.sends {
        if st.shards.len() == 1 || shard_of(&s.to, st.shards.len()) == shard_of(&entity_key, st.shards.len()) {
            keys_to_load.push(s.to.clone());
        }
    }
    let res = match ensure(&shard, keys_to_load).await {
        Ok(()) => exec(&shard, |c, now| c.commit_v2(now, req)).await,
        Err(e) => Err(e),
    };
    let _ = tr.try_update(Ordering::Relaxed, Ordering::Relaxed, |v| {
        Some(v.saturating_sub(1))
    });
    cn.notify_one();
    match res {
        Ok(reply) => {
            if let Some(ops) = log_ops_copy {
                if !reply.duplicate {
                    st.aux
                        .record_local_commit(&entity_key, &ops, &before_cursors);
                }
            }
            for (fx_id, scope) in &reply.cancelled_effects {
                st.workers.push_cancel(&entity_key, fx_id, scope.clone());
            }
            if !reply.duplicate {
                for rp in resolve_promises {
                    let _ = resolve_promise_internal(&st, &rp.promise_id, rp.payload).await;
                }
            }
            if release {
                let _ = exec(&shard, |c, _| c.release(&entity_key, fence_token)).await;
            }
            let _ = tx.send(ServerToWorker::CommitAck {
                request_id,
                entity_key,
                version: reply.version,
                lsn: reply.lsn,
                log_cursors: reply.log_cursors,
            });
            st.wake.notify_waiters();
        }
        Err(e) => {
            let (code, message) = error_code(&e);
            let _ = tx.send(ServerToWorker::CommitErr {
                request_id,
                entity_key,
                code: code.to_string(),
                message,
            });
        }
    }
}
