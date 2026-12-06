//! Shards: one process runs S whole nodes, one per shard, each with its own
//! tables (`<p>_s<k>_*`), lease, log, core and role loop.
//!
//! An entity lives in shard `shard_of(type/id, S)`. A call names its entity
//! (`entity`, or an effect id `type/id/version/i`, or the update query): it
//! goes to that shard's core here when this node leads the shard, else it is
//! forwarded to the shard's leader (its lease's address), so a client keeps
//! one URL. A forwarded call is never forwarded again: a stale hint ends in
//! the usual 421/503 and the client retries.
//!
//! Polls (activations, effects, hosted activations) name no entity: they try
//! the shards this node leads, in turn, then the other shards' leaders once
//! (without waiting there), and wait for a change here or the re-check period.
//!
//! A send to an entity of another shard waits in its sender's outbox; the
//! courier delivers it to its shard (`/v1/outbox/deliver`, deduplicated by the
//! send's id there), then drops it from the outbox.

use super::*;
use axum::body::{Body, Bytes};
use axum::http::request::Parts;
use axum::http::{header, HeaderMap, HeaderValue};
use std::sync::atomic::AtomicUsize;
use tower::ServiceExt;

/// Set on a call one node forwards to another.
const FORWARDED: &str = "x-durable-forwarded";

pub(crate) struct Sharded {
    shards: Vec<Arc<Shared>>,
    /// Each shard's routes, without auth (checked once, in front).
    routers: Vec<Router>,
    /// This node's advertised address: a hint naming it is not a peer.
    me: String,
    http: reqwest::Client,
    /// Where the next poll starts, so no shard starves the others.
    next: AtomicUsize,
    /// Fires when any shard applies records (see `Shared::wake`).
    wake: Arc<Notify>,
}

pub(crate) fn router(shards: Vec<Arc<Shared>>, me: String, wake: Arc<Notify>) -> Router {
    let auth = shards[0].clone();
    let routers = shards.iter().map(|s| routes(s.clone())).collect();
    let sharded = Arc::new(Sharded {
        shards,
        routers,
        me,
        http: reqwest::Client::new(),
        next: AtomicUsize::new(0),
        wake,
    });
    tokio::spawn(courier(sharded.clone()));
    Router::new()
        .route("/v1/health", get(health))
        .route("/metrics", get(metrics))
        .route("/v1/activations/poll", post(poll))
        .route("/v1/effects/poll", post(poll))
        .route("/v1/hosted/poll", post(poll))
        .fallback(dispatch)
        .with_state(sharded)
        .layer(middleware::from_fn_with_state(auth, authorize))
}

fn leads(s: &Shared) -> bool {
    let t = s.term.lock().unwrap();
    t.core.role() == Role::Leader && t.core.is_down().is_none()
}

/// The entity a call names, if any.
fn entity_of(parts: &Parts, body: &[u8]) -> Option<EntityKey> {
    if parts.uri.path().starts_with("/v1/update/") {
        let q: HashMap<String, String> = Query::try_from_uri(&parts.uri).ok()?.0;
        return Some(EntityKey::new(q.get("entity_type")?.clone(), q.get("entity_id")?.clone()));
    }
    let v: Value = serde_json::from_slice(body).ok()?;
    if let Ok(k) = serde_json::from_value::<EntityKey>(v.get("entity")?.clone()) {
        return Some(k);
    }
    None
}

/// An effect id is `type/id/version/i`: its entity is all but the last two parts.
fn effect_entity(body: &[u8]) -> Option<EntityKey> {
    let v: Value = serde_json::from_slice(body).ok()?;
    let id = v.get("effect_id")?.as_str()?;
    let mut tail = id.rsplitn(3, '/');
    let (_, _, key) = (tail.next()?, tail.next()?, tail.next()?);
    let (ty, id) = key.split_once('/')?;
    Some(EntityKey::new(ty, id))
}

fn rebuild(parts: &Parts, body: Bytes) -> Request {
    let mut req = Request::new(Body::from(body));
    *req.method_mut() = parts.method.clone();
    *req.uri_mut() = parts.uri.clone();
    *req.headers_mut() = parts.headers.clone();
    req
}

async fn read_body(body: Body) -> Result<Bytes, Response> {
    axum::body::to_bytes(body, MAX_BODY_BYTES).await.map_err(|e| {
        (
            StatusCode::PAYLOAD_TOO_LARGE,
            Json(json!({ "error": { "code": "bad_request", "message": e.to_string() } })),
        )
            .into_response()
    })
}

impl Sharded {
    /// The address of shard `k`'s leader when it is another node.
    fn peer_leading(&self, k: usize) -> Option<String> {
        let hint = self.shards[k].leader_hint.lock().unwrap().clone();
        hint.filter(|h| *h != self.me)
    }

    async fn local(&self, k: usize, parts: &Parts, body: Bytes) -> Response {
        match self.routers[k].clone().oneshot(rebuild(parts, body)).await {
            Ok(r) => r,
            Err(never) => match never {},
        }
    }

    async fn forward(&self, to: &str, parts: &Parts, body: Bytes) -> Result<Response, reqwest::Error> {
        let path = parts.uri.path_and_query().map_or("/", |p| p.as_str());
        let mut headers = HeaderMap::new();
        for name in [header::AUTHORIZATION, header::CONTENT_TYPE] {
            if let Some(v) = parts.headers.get(&name) {
                headers.insert(name, v.clone());
            }
        }
        headers.insert(FORWARDED, HeaderValue::from_static("1"));
        let r = self
            .http
            .request(parts.method.clone(), format!("{}{path}", to.trim_end_matches('/')))
            .headers(headers)
            .body(body)
            .send()
            .await?;
        let status = r.status();
        let content_type = r.headers().get(header::CONTENT_TYPE).cloned();
        let bytes = r.bytes().await?;
        let mut out = Response::new(Body::from(bytes));
        *out.status_mut() = status;
        if let Some(ct) = content_type {
            out.headers_mut().insert(header::CONTENT_TYPE, ct);
        }
        Ok(out)
    }

    /// Shard `k` answers: here if this node leads it (or the call was
    /// forwarded already), else at its leader, else here (421 with a hint).
    async fn at_shard(&self, k: usize, parts: &Parts, body: Bytes) -> Response {
        if !parts.headers.contains_key(FORWARDED) && !leads(&self.shards[k]) {
            if let Some(peer) = self.peer_leading(k) {
                match self.forward(&peer, parts, body.clone()).await {
                    Ok(r) => return r,
                    Err(e) => tracing::debug!("shard {k}: forward to {peer} failed: {e}"),
                }
            }
        }
        self.local(k, parts, body).await
    }
}

async fn dispatch(State(s): State<Arc<Sharded>>, req: Request) -> Response {
    let (parts, body) = req.into_parts();
    let body = match read_body(body).await {
        Ok(b) => b,
        Err(r) => return r,
    };
    if parts.uri.path() == "/v1/builds" {
        // Every shard routes its own entities: set them all, the same way.
        let mut last = None;
        for k in 0..s.shards.len() {
            let r = s.at_shard(k, &parts, body.clone()).await;
            if r.status() != StatusCode::OK {
                return r;
            }
            last = Some(r);
        }
        return last.expect("at least one shard");
    }
    if parts.uri.path() == "/v1/workers/liveness" {
        return liveness_of_all(&s, &parts, body).await;
    }
    if parts.uri.path() == "/v1/commits" && s.shards.len() > 1 {
        return commits_by_shard(&s, &parts, body).await;
    }
    let key = entity_of(&parts, &body).or_else(|| effect_entity(&body));
    let k = key.map_or(0, |key| shard_of(&key, s.shards.len()));
    s.at_shard(k, &parts, body).await
}

/// A worker polls whichever shards its node serves: the best answer of all
/// shards (active, then the latest inactive, then unknown, then not found).
async fn liveness_of_all(s: &Sharded, parts: &Parts, body: Bytes) -> Response {
    let mut best: Option<Liveness> = None;
    for k in 0..s.shards.len() {
        let r = s.at_shard(k, parts, body.clone()).await;
        if r.status() != StatusCode::OK {
            continue;
        }
        let Ok(bytes) = axum::body::to_bytes(r.into_body(), usize::MAX).await else {
            continue;
        };
        let Ok(l) = serde_json::from_slice::<Liveness>(&bytes) else {
            continue;
        };
        if best.as_ref().is_none_or(|b| (l.state, l.last_seen_ms) > (b.state, b.last_seen_ms)) {
            best = Some(l);
        }
    }
    match best {
        Some(l) => Json(l).into_response(),
        None => Json(Liveness { state: LivenessState::Unknown, last_seen_ms: None }).into_response(),
    }
}

/// A commit batch holds entities of many shards: each shard commits its own, at once, and the results come
/// back in the batch's order. A shard that fails as a whole (no leader, down) fails its commits only, each
/// with that shard's error.
async fn commits_by_shard(s: &Sharded, parts: &Parts, body: Bytes) -> Response {
    let n = s.shards.len();
    let Ok(CommitsBody { commits }) = serde_json::from_slice::<CommitsBody>(&body) else {
        // Let a shard's handler describe the bad body.
        return s.local(0, parts, body).await;
    };
    let total = commits.len();
    let mut groups: Vec<(Vec<usize>, Vec<CommitRequest>)> = (0..n).map(|_| (Vec::new(), Vec::new())).collect();
    for (i, c) in commits.into_iter().enumerate() {
        let k = shard_of(&c.entity, n);
        groups[k].0.push(i);
        groups[k].1.push(c);
    }
    let calls = groups.into_iter().enumerate().filter(|(_, (at, _))| !at.is_empty()).map(|(k, (at, commits))| async move {
        let body = Bytes::from(serde_json::to_vec(&CommitsBody { commits }).expect("json"));
        let r = s.at_shard(k, parts, body).await;
        let status = r.status();
        let bytes = axum::body::to_bytes(r.into_body(), usize::MAX).await.unwrap_or_default();
        let v: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
        let results: Vec<Value> = match v["results"].as_array() {
            Some(rs) if status == StatusCode::OK && rs.len() == at.len() => rs.clone(),
            _ => {
                let err = json!({ "err": {
                    "status": status.as_u16(),
                    "code": v["error"]["code"].as_str().unwrap_or("unavailable"),
                    "message": v["error"]["message"].as_str().map_or_else(|| format!("shard {k}: {status}"), str::to_string),
                }});
                vec![err; at.len()]
            }
        };
        at.into_iter().zip(results).collect::<Vec<_>>()
    });
    let mut out = vec![Value::Null; total];
    for (i, r) in futures_util::future::join_all(calls).await.into_iter().flatten() {
        out[i] = r;
    }
    Json(json!({ "results": out })).into_response()
}

/// A poll's answer: something (or an error) to return, or nothing yet.
async fn found(r: Response) -> Option<Response> {
    if r.status() != StatusCode::OK {
        return None;
    }
    let (parts, body) = r.into_parts();
    let bytes = axum::body::to_bytes(body, usize::MAX).await.ok()?;
    if bytes.as_ref() == b"null" {
        return None;
    }
    Some(Response::from_parts(parts, Body::from(bytes)))
}

async fn poll(State(s): State<Arc<Sharded>>, req: Request) -> Response {
    let (parts, body) = req.into_parts();
    let body = match read_body(body).await {
        Ok(b) => b,
        Err(r) => return r,
    };
    let Ok(mut v) = serde_json::from_slice::<Value>(&body) else {
        // Let a shard's handler describe the bad body.
        return s.local(0, &parts, body).await;
    };
    let wait_ms = v.get("wait_ms").and_then(Value::as_u64).unwrap_or(0).min(MAX_WAIT_MS);
    v["wait_ms"] = json!(0);
    let once = Bytes::from(serde_json::to_vec(&v).expect("json"));
    let forwarded = parts.headers.contains_key(FORWARDED);
    let deadline = tokio::time::Instant::now() + Duration::from_millis(wait_ms);
    let n = s.shards.len();
    loop {
        let notified = s.wake.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        let start = s.next.fetch_add(1, Ordering::Relaxed) % n;
        let mut peers: Vec<String> = Vec::new();
        for k in (0..n).map(|i| (start + i) % n) {
            if leads(&s.shards[k]) {
                if let Some(r) = found(s.local(k, &parts, once.clone()).await).await {
                    return r;
                }
            } else if !forwarded {
                if let Some(peer) = s.peer_leading(k).filter(|p| !peers.contains(p)) {
                    peers.push(peer);
                }
            }
        }
        for peer in &peers {
            if let Ok(r) = s.forward(peer, &parts, once.clone()).await {
                if let Some(r) = found(r).await {
                    return r;
                }
            }
        }
        let now = tokio::time::Instant::now();
        if now >= deadline {
            return Json(Value::Null).into_response();
        }
        let _ = tokio::time::timeout((deadline - now).min(RECHECK), notified).await;
    }
}

/// Delivers the outboxes of the shards this node leads, until it stops.
async fn courier(s: Arc<Sharded>) {
    let n = s.shards.len();
    let token = s.shards[0].auth.as_ref().and_then(|a| a.internal_token()).map(str::to_string);
    let mut req = Request::new(());
    *req.method_mut() = axum::http::Method::POST;
    *req.uri_mut() = "/v1/outbox/deliver".parse().expect("uri");
    req.headers_mut()
        .insert(header::CONTENT_TYPE, HeaderValue::from_static("application/json"));
    if let Some(t) = token.and_then(|t| HeaderValue::from_str(&format!("Bearer {t}")).ok()) {
        req.headers_mut().insert(header::AUTHORIZATION, t);
    }
    let (parts, ()) = req.into_parts();
    loop {
        if s.shards[0].stopping.load(Ordering::SeqCst) {
            return;
        }
        let notified = s.wake.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        let mut moved = 0;
        for (k, shard) in s.shards.iter().enumerate() {
            if !leads(shard) {
                continue;
            }
            let Ok(sends) = exec(shard, |c, _| c.poll_outbox(64)).await else {
                continue;
            };
            let mut landed = Vec::new();
            for send in sends {
                let to = shard_of(&send.to, n);
                let body = serde_json::to_vec(&json!({ "entity": send.to, "send": send })).expect("json");
                let r = s.at_shard(to, &parts, Bytes::from(body)).await;
                if r.status() == StatusCode::OK {
                    landed.push(send.id);
                } else {
                    tracing::debug!("shard {k}: outbox send {} not delivered yet: {}", send.id, r.status());
                }
            }
            moved += landed.len();
            if !landed.is_empty() {
                let _ = exec(shard, move |c, _| c.outbox_delivered(landed)).await;
            }
        }
        if moved == 0 {
            let _ = tokio::time::timeout(RECHECK, notified).await;
        }
    }
}

async fn health(State(s): State<Arc<Sharded>>) -> Response {
    let shards: Vec<Value> = s
        .shards
        .iter()
        .enumerate()
        .map(|(k, sh)| {
            let leader = sh.leader_hint.lock().unwrap().clone();
            let t = sh.term.lock().unwrap();
            json!({
                "shard": k,
                "ok": t.core.is_down().is_none(),
                "down": t.core.is_down(),
                "role": format!("{:?}", t.core.role()).to_lowercase(),
                "epoch": t.core.engine.d.epoch,
                "lsn": t.core.durable(),
                "applied": t.core.applied(),
                "leader": leader,
            })
        })
        .collect();
    let leading = shards.iter().filter(|v| v["role"] == "leader" && v["ok"] == true).count();
    Json(json!({ "ok": true, "shards": shards, "leading": leading })).into_response()
}

/// Each shard's metrics with a `shard` label, grouped by metric family.
async fn metrics(State(s): State<Arc<Sharded>>) -> Response {
    let mut order: Vec<String> = Vec::new();
    let mut families: HashMap<String, (Vec<String>, Vec<String>)> = HashMap::new();
    for (k, sh) in s.shards.iter().enumerate() {
        let r = super::metrics(State(sh.clone())).await;
        let Ok(bytes) = axum::body::to_bytes(r.into_body(), usize::MAX).await else {
            continue;
        };
        let text = String::from_utf8_lossy(&bytes);
        let mut family = String::new();
        for line in text.lines() {
            if let Some(rest) = line.strip_prefix("# ") {
                family = rest.split_whitespace().nth(1).unwrap_or_default().to_string();
                if !families.contains_key(&family) {
                    order.push(family.clone());
                }
                let entry = families.entry(family.clone()).or_default();
                if k == 0 {
                    entry.0.push(line.to_string());
                }
                continue;
            }
            let labelled = match line.find('{') {
                Some(i) => format!("{}{{shard=\"{k}\",{}", &line[..i], &line[i + 1..]),
                None => match line.split_once(' ') {
                    Some((name, value)) => format!("{name}{{shard=\"{k}\"}} {value}"),
                    None => continue,
                },
            };
            families.entry(family.clone()).or_default().1.push(labelled);
        }
    }
    let mut out = String::new();
    for f in &order {
        let (head, samples) = &families[f];
        for line in head.iter().chain(samples) {
            out.push_str(line);
            out.push('\n');
        }
    }
    ([(header::CONTENT_TYPE, "text/plain; version=0.0.4")], out).into_response()
}
