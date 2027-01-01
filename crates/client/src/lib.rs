//! A Rust client for the durable-reducer server: the client side (send,
//! update) and the worker side (activations, commits, effects).
//!
//! Every call is safe to retry, so transport errors and 503s (a server that is
//! restarting) are retried with backoff until `retry_for` passes:
//! sends carry an idempotency key (generated if absent), updates an update id,
//! commits a fencing token, effect completions an effect id.
//!
//! Shards: a cluster that runs several (`/v1/health` lists them) gets each
//! call that names an entity sent to that entity's shard leader directly,
//! from a map read once and refreshed when a leader stops answering. Calls
//! with no entity (polls), and any call while the map is stale, go to the
//! current endpoint, which forwards them.

pub mod v2;
pub use v2::{BlobRef, V2Client, V2WorkerStream};

use durable_engine::*;
use rand::Rng;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

#[derive(Debug, Clone, thiserror::Error)]
pub enum ClientError {
    /// The server refused the request; retrying the same request won't help.
    #[error("{code}: {message}")]
    Rejected {
        status: u16,
        code: String,
        message: String,
    },
    /// The server stayed unreachable or down for the whole retry window.
    #[error("unavailable: {0}")]
    Unavailable(String),
    #[error("protocol: {0}")]
    Protocol(String),
}

impl ClientError {
    pub fn code(&self) -> &str {
        match self {
            ClientError::Rejected { code, .. } => code,
            ClientError::Unavailable(_) => "unavailable",
            ClientError::Protocol(_) => "protocol",
        }
    }
}

#[derive(Clone)]
pub struct Client {
    http: reqwest::Client,
    /// The servers of a cluster (one for a single node).
    endpoints: Arc<Vec<String>>,
    /// The one we talk to now, shared by clones: a failover found by one
    /// call is used by the others.
    current: Arc<AtomicUsize>,
    token: Option<String>,
    pub retry_for: Duration,
    /// Shards: who leads each, shared by clones.
    shards: Arc<Mutex<ShardMap>>,
    /// Build pinning: this worker's build, sent with its hosted polls.
    build: Option<String>,
    /// Worker registry: this worker's deployment, sent with every poll.
    deployment: Option<String>,
}

/// The cluster's shards as last read from `/v1/health`.
#[derive(Default)]
struct ShardMap {
    /// When it was read; `None`: never, or invalidated.
    read_at: Option<Instant>,
    /// Each shard's leader URL (empty: one shard, no routing).
    leaders: Vec<Option<String>>,
}

/// Re-read the map at most this often: a failover takes about a lease.
const SHARD_MAP_TTL: Duration = Duration::from_secs(30);
const SHARD_MAP_RETRY: Duration = Duration::from_millis(250);

/// The entity a call names (`entity`, or an effect id `type/id/version/i`).
fn entity_of(body: &Value) -> Option<EntityKey> {
    if let Some(e) = body.get("entity") {
        return serde_json::from_value(e.clone()).ok();
    }
    let id = body.get("effect_id")?.as_str()?;
    let mut parts = id.rsplitn(3, '/');
    let (_, _, key) = (parts.next()?, parts.next()?, parts.next()?);
    let (ty, id) = key.split_once('/')?;
    Some(EntityKey::new(ty, id))
}

pub fn random_id() -> String {
    let bytes: [u8; 16] = rand::thread_rng().gen();
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

#[derive(Deserialize)]
struct ErrorBody {
    error: ErrorInner,
}

#[derive(Deserialize)]
struct ErrorInner {
    code: String,
    message: String,
    #[serde(default)]
    leader: Option<String>,
}

fn normalize(url: &str) -> String {
    url.trim().trim_end_matches('/').to_string()
}

impl Client {
    /// `base` is one server URL, or the servers of a cluster separated by
    /// commas (`http://a:7233,http://b:7233`): calls go to the leader and
    /// follow it when it changes. The bearer token comes from the
    /// `DURABLE_TOKEN` environment variable, if set (see `with_token`).
    pub fn new(base: impl Into<String>) -> Self {
        let endpoints: Vec<String> = base
            .into()
            .split(',')
            .map(normalize)
            .filter(|s| !s.is_empty())
            .collect();
        assert!(!endpoints.is_empty(), "no server URL");
        Self {
            http: reqwest::Client::builder()
                .pool_idle_timeout(Duration::from_secs(30))
                .build()
                .expect("http client"),
            endpoints: Arc::new(endpoints),
            current: Arc::new(AtomicUsize::new(0)),
            token: std::env::var("DURABLE_TOKEN")
                .ok()
                .filter(|t| !t.is_empty()),
            retry_for: Duration::from_secs(30),
            shards: Arc::default(),
            build: None,
            deployment: None,
        }
    }

    /// Announce `deployment` with every poll, for the worker registry: the
    /// server then answers `deployment_liveness` for it.
    pub fn with_deployment(mut self, deployment: Option<String>) -> Self {
        self.deployment = deployment.filter(|d| !d.is_empty());
        self
    }

    fn poll_body(&self, worker: &str, types: &[String], wait_ms: u64) -> Value {
        let mut body = json!({ "worker": worker, "types": types, "wait_ms": wait_ms });
        if let Some(d) = &self.deployment {
            body["deployment"] = json!(d);
        }
        body
    }

    /// Whether workers of `deployment` poll the cluster (and when they last did).
    pub async fn deployment_liveness(&self, deployment: &str) -> Result<Liveness, ClientError> {
        self.call("/v1/workers/liveness", &json!({ "deployment": deployment }), 0).await
    }

    /// Announce `build` with every hosted poll: this worker then takes only
    /// the hosted entities routed to that build (see `/v1/builds`).
    pub fn with_build(mut self, build: Option<String>) -> Self {
        self.build = build.filter(|b| !b.is_empty());
        self
    }

    pub fn with_retry_for(mut self, d: Duration) -> Self {
        self.retry_for = d;
        self
    }

    /// Send `Authorization: Bearer <token>` (overrides `DURABLE_TOKEN`).
    pub fn with_token(mut self, token: Option<String>) -> Self {
        self.token = token.filter(|t| !t.is_empty());
        self
    }

    fn base(&self) -> (usize, &str) {
        let i = self.current.load(Ordering::Relaxed) % self.endpoints.len();
        (i, &self.endpoints[i])
    }

    /// Move off endpoint `from` (unless another call already did): to the
    /// leader it named, if we know it, else to the next one.
    fn fail_over(&self, from: usize, leader: Option<&str>) {
        let to = leader
            .and_then(|l| self.endpoints.iter().position(|e| *e == normalize(l)))
            .unwrap_or((from + 1) % self.endpoints.len());
        let _ = self
            .current
            .compare_exchange(from, to, Ordering::Relaxed, Ordering::Relaxed);
    }

    /// The leader of `entity`'s shard, when the cluster is sharded and the
    /// map knows it. Reads the map when it is missing or old.
    async fn shard_leader(&self, entity: &EntityKey) -> Option<String> {
        let fresh = |m: &ShardMap, ttl| m.read_at.is_some_and(|t| t.elapsed() < ttl);
        {
            let m = self.shards.lock().unwrap();
            if fresh(&m, SHARD_MAP_TTL) {
                return self.leader_in(&m, entity);
            }
        }
        let leaders = match self.health().await {
            Ok(h) => h["shards"]
                .as_array()
                .map(|shards| {
                    shards
                        .iter()
                        .map(|s| s["leader"].as_str().map(normalize))
                        .collect()
                })
                .unwrap_or_default(),
            Err(_) => Vec::new(),
        };
        let mut m = self.shards.lock().unwrap();
        m.leaders = leaders;
        m.read_at = Some(Instant::now());
        self.leader_in(&m, entity)
    }

    fn leader_in(&self, m: &ShardMap, entity: &EntityKey) -> Option<String> {
        if m.leaders.len() <= 1 {
            return None;
        }
        m.leaders[shard_of(entity, m.leaders.len())].clone()
    }

    /// A shard leader did not answer as one: read the map again soon.
    fn shard_map_stale(&self) {
        let mut m = self.shards.lock().unwrap();
        if m.leaders.len() > 1 {
            m.read_at = Some(Instant::now() - SHARD_MAP_TTL + SHARD_MAP_RETRY);
        }
    }

    async fn call<B: Serialize, R: DeserializeOwned>(
        &self,
        path: &str,
        body: &B,
        wait_ms: u64,
    ) -> Result<R, ClientError> {
        let deadline = tokio::time::Instant::now() + self.retry_for;
        let mut backoff = Duration::from_millis(25);
        let entity = serde_json::to_value(body).ok().as_ref().and_then(entity_of);
        loop {
            // Sharded: straight to the entity's shard leader when known.
            if let Some(leader) = match &entity {
                Some(e) => self.shard_leader(e).await,
                None => None,
            } {
                match self.post::<B, R>(&leader, path, body, wait_ms).await {
                    Ok(Some(r)) => return r,
                    // Not answering as the leader: back to the endpoints.
                    Ok(None) | Err(_) => self.shard_map_stale(),
                }
            }
            let (i, base) = self.base();
            let mut req = self
                .http
                .post(format!("{base}{path}"))
                .timeout(Duration::from_millis(wait_ms + 10_000))
                .json(body);
            if let Some(t) = &self.token {
                req = req.bearer_auth(t);
            }
            let res = req.send().await;
            let last_error = match res {
                Ok(r) if r.status().is_success() => {
                    return r
                        .json::<R>()
                        .await
                        .map_err(|e| ClientError::Protocol(e.to_string()));
                }
                Ok(r) if r.status().as_u16() == 503 => {
                    self.fail_over(i, None);
                    format!("{base}: down (503)")
                }
                Ok(r) if r.status().as_u16() == 421 => {
                    // Not the leader: go where it points.
                    let leader = r
                        .json::<ErrorBody>()
                        .await
                        .ok()
                        .and_then(|b| b.error.leader);
                    self.fail_over(i, leader.as_deref());
                    if leader.is_some() && self.endpoints.len() > 1 {
                        continue;
                    }
                    format!("{base}: not the leader")
                }
                Ok(r) => {
                    let status = r.status().as_u16();
                    let text = r.text().await.unwrap_or_default();
                    return Err(match serde_json::from_str::<ErrorBody>(&text) {
                        Ok(b) => ClientError::Rejected {
                            status,
                            code: b.error.code,
                            message: b.error.message,
                        },
                        Err(_) => ClientError::Rejected {
                            status,
                            code: "http".into(),
                            message: text,
                        },
                    });
                }
                Err(e) => {
                    self.fail_over(i, None);
                    format!("{base}: {e}")
                }
            };
            if tokio::time::Instant::now() + backoff > deadline {
                return Err(ClientError::Unavailable(last_error));
            }
            tokio::time::sleep(backoff).await;
            backoff = (backoff * 2).min(Duration::from_secs(1));
        }
    }

    /// One try at `base`: `Some` when it answered for good (success or a
    /// refusal), `None` when it is not the leader or is down.
    async fn post<B: Serialize, R: DeserializeOwned>(
        &self,
        base: &str,
        path: &str,
        body: &B,
        wait_ms: u64,
    ) -> Result<Option<Result<R, ClientError>>, reqwest::Error> {
        let mut req = self
            .http
            .post(format!("{base}{path}"))
            .timeout(Duration::from_millis(wait_ms + 10_000))
            .json(body);
        if let Some(t) = &self.token {
            req = req.bearer_auth(t);
        }
        let r = req.send().await?;
        let status = r.status().as_u16();
        if r.status().is_success() {
            return Ok(Some(r.json::<R>().await.map_err(|e| ClientError::Protocol(e.to_string()))));
        }
        if status == 503 || status == 421 {
            return Ok(None);
        }
        let text = r.text().await.unwrap_or_default();
        Ok(Some(Err(match serde_json::from_str::<ErrorBody>(&text) {
            Ok(b) => ClientError::Rejected {
                status,
                code: b.error.code,
                message: b.error.message,
            },
            Err(_) => ClientError::Rejected {
                status,
                code: "http".into(),
                message: text,
            },
        })))
    }

    pub async fn health(&self) -> Result<Value, ClientError> {
        let (_, base) = self.base();
        let r = self
            .http
            .get(format!("{base}/v1/health"))
            .timeout(Duration::from_secs(5))
            .send()
            .await
            .map_err(|e| ClientError::Unavailable(e.to_string()))?;
        r.json()
            .await
            .map_err(|e| ClientError::Protocol(e.to_string()))
    }

    // --- client side ------------------------------------------------------

    pub async fn send(
        &self,
        entity: &EntityKey,
        action: Action,
        idempotency_key: Option<String>,
    ) -> Result<SendReply, ClientError> {
        let key = idempotency_key.unwrap_or_else(random_id);
        let body = json!({ "entity": entity, "action": action, "idempotency_key": key });
        self.call("/v1/send", &body, 0).await
    }

    /// Register the update (idempotent by `update_id`) and wait up to
    /// `wait_ms` for its result. `Pending` means it is durable but not done.
    pub async fn update_once(
        &self,
        entity: &EntityKey,
        action: &Action,
        update_id: &str,
        wait_ms: u64,
    ) -> Result<UpdateReply, ClientError> {
        let body = json!({ "entity": entity, "action": action, "update_id": update_id, "wait_ms": wait_ms });
        self.call("/v1/update", &body, wait_ms).await
    }

    /// Register the update and wait for its result, across server restarts,
    /// until `timeout` passes.
    pub async fn update(
        &self,
        entity: &EntityKey,
        action: Action,
        update_id: Option<String>,
        timeout: Duration,
    ) -> Result<UpdateOutcome, ClientError> {
        let id = update_id.unwrap_or_else(random_id);
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let left = deadline.saturating_duration_since(tokio::time::Instant::now());
            let wait = left.as_millis().min(20_000) as u64;
            match self.update_once(entity, &action, &id, wait).await? {
                UpdateReply::Done { outcome, .. } => return Ok(outcome),
                UpdateReply::Pending { .. } if left.is_zero() => {
                    return Err(ClientError::Unavailable(format!(
                        "update {id} still pending after {timeout:?}"
                    )))
                }
                UpdateReply::Pending { .. } => {}
            }
        }
    }

    // --- worker side ------------------------------------------------------

    pub async fn poll_activation(
        &self,
        worker: &str,
        types: &[String],
        wait_ms: u64,
    ) -> Result<Option<Activation>, ClientError> {
        let body = self.poll_body(worker, types, wait_ms);
        self.call("/v1/activations/poll", &body, wait_ms).await
    }

    pub async fn rehydrate(&self, entity: &EntityKey) -> Result<Rehydration, ClientError> {
        self.call("/v1/rehydrate", &json!({ "entity": entity }), 0)
            .await
    }

    pub async fn commit(&self, req: &CommitRequest) -> Result<CommitReply, ClientError> {
        self.call("/v1/commit", req, 0).await
    }

    /// Commits of many entities in one request (`/v1/commits`), each accepted or refused on its own, in
    /// order; a reply as a whole is durable when it returns.
    pub async fn commit_batch(
        &self,
        reqs: &[CommitRequest],
    ) -> Result<Vec<Result<CommitReply, ClientError>>, ClientError> {
        let v: Value = self.call("/v1/commits", &json!({ "commits": reqs }), 0).await?;
        let results = v["results"]
            .as_array()
            .ok_or_else(|| ClientError::Protocol("commits: no results".into()))?;
        Ok(results
            .iter()
            .map(|r| match (r.get("ok"), r.get("err")) {
                (Some(ok), _) => serde_json::from_value(ok.clone()).map_err(|e| ClientError::Protocol(e.to_string())),
                (_, Some(err)) => Err(ClientError::Rejected {
                    status: err["status"].as_u64().unwrap_or(409) as u16,
                    code: err["code"].as_str().unwrap_or("http").to_string(),
                    message: err["message"].as_str().unwrap_or_default().to_string(),
                }),
                _ => Err(ClientError::Protocol("commits: a result with neither ok nor err".into())),
            })
            .collect())
    }

    pub async fn snapshot(
        &self,
        entity: &EntityKey,
        version: u64,
        schema: u32,
        state: Value,
    ) -> Result<bool, ClientError> {
        let body =
            json!({ "entity": entity, "version": version, "schema": schema, "state": state });
        let v: Value = self.call("/v1/snapshot", &body, 0).await?;
        Ok(v["stored"].as_bool().unwrap_or(false))
    }

    pub async fn block(&self, entity: &EntityKey, reason: &str) -> Result<(), ClientError> {
        let _: Value = self
            .call(
                "/v1/block",
                &json!({ "entity": entity, "reason": reason }),
                0,
            )
            .await?;
        Ok(())
    }

    pub async fn unblock(&self, entity: &EntityKey) -> Result<(), ClientError> {
        let _: Value = self
            .call("/v1/unblock", &json!({ "entity": entity }), 0)
            .await?;
        Ok(())
    }

    pub async fn poll_effect(
        &self,
        worker: &str,
        types: &[String],
        wait_ms: u64,
    ) -> Result<Option<EffectTask>, ClientError> {
        let body = self.poll_body(worker, types, wait_ms);
        self.call("/v1/effects/poll", &body, wait_ms).await
    }

    pub async fn complete_effect(
        &self,
        effect_id: &str,
        attempt: u32,
        result: &EffectResult,
    ) -> Result<bool, ClientError> {
        let body = json!({ "effect_id": effect_id, "attempt": attempt, "result": result });
        let v: Value = self.call("/v1/effects/complete", &body, 0).await?;
        Ok(v["accepted"].as_bool().unwrap_or(false))
    }

    /// `complete_effect`, asking for the effect's entity's lease when the
    /// result made it ready and nobody holds it (eager: no dispatch hop).
    pub async fn complete_effect_eager(
        &self,
        effect_id: &str,
        attempt: u32,
        result: &EffectResult,
        activate: &EagerClaim,
    ) -> Result<CompleteReply, ClientError> {
        let body = json!({
            "effect_id": effect_id, "attempt": attempt, "result": result, "activate": activate,
        });
        self.call("/v1/effects/complete", &body, 0).await
    }

    pub async fn heartbeat_effect(
        &self,
        effect_id: &str,
        attempt: u32,
    ) -> Result<bool, ClientError> {
        let body = json!({ "effect_id": effect_id, "attempt": attempt });
        let v: Value = self.call("/v1/effects/heartbeat", &body, 0).await?;
        Ok(v["ok"].as_bool().unwrap_or(false))
    }

    // --- visibility -------------------------------------------------------

    pub async fn entity(&self, entity: &EntityKey) -> Result<Option<EntityView>, ClientError> {
        self.call("/v1/entity", &json!({ "entity": entity }), 0)
            .await
    }

    pub async fn journal(&self, entity: &EntityKey) -> Result<Vec<JournalEntry>, ClientError> {
        self.call("/v1/journal", &json!({ "entity": entity }), 0)
            .await
    }

    // --- hosted entities --------------------------------------------------

    pub async fn poll_hosted_activation(
        &self,
        worker: &str,
        types: &[String],
        wait_ms: u64,
    ) -> Result<Option<Activation>, ClientError> {
        let mut body = self.poll_body(worker, types, wait_ms);
        if let Some(b) = &self.build {
            body["build"] = json!(b);
        }
        self.call("/v1/hosted/poll", &body, wait_ms).await
    }

    /// Admin: route unpinned hosted entities to `current` (and `ramp`'s share
    /// to its build), and unpin the entities pinned to `retire`d builds.
    pub async fn set_builds(
        &self,
        current: Option<&str>,
        ramp: Option<Ramp>,
        retire: &[String],
    ) -> Result<Builds, ClientError> {
        let body = json!({ "current": current, "ramp": ramp, "retire": retire });
        self.call("/v1/builds", &body, 0).await
    }

    pub async fn poll_inbox(
        &self,
        poll: &InboxPoll,
        wait_ms: u64,
    ) -> Result<InboxBatch, ClientError> {
        let body = json!({
            "entity": poll.entity, "token": poll.token, "after_seq": poll.after_seq, "wait_ms": wait_ms,
        });
        self.call("/v1/hosted/inbox", &body, wait_ms).await
    }

    pub async fn release(&self, entity: &EntityKey, token: u64) -> Result<bool, ClientError> {
        let v: Value = self
            .call(
                "/v1/hosted/release",
                &json!({ "entity": entity, "token": token }),
                0,
            )
            .await?;
        Ok(v["released"].as_bool().unwrap_or(false))
    }

    pub async fn publish_ephemeral(
        &self,
        entity: &EntityKey,
        token: u64,
        data: &Value,
    ) -> Result<u64, ClientError> {
        let body = json!({ "entity": entity, "token": token, "data": data });
        let v: Value = self.call("/v1/hosted/ephemeral", &body, 0).await?;
        Ok(v["cursor"].as_u64().unwrap_or(0))
    }

    /// The owner of an activation reports it failed.
    pub async fn fail_activation(
        &self,
        entity: &EntityKey,
        token: u64,
        error: &str,
    ) -> Result<(), ClientError> {
        let _: Value = self
            .call(
                "/v1/hosted/fail",
                &json!({ "entity": entity, "token": token, "error": error }),
                0,
            )
            .await?;
        Ok(())
    }

    /// Resolve a hosted entity's open promise with `value`: it enters the
    /// entity's inbox once (`duplicate` on a second resolve).
    pub async fn resolve_promise(
        &self,
        entity: &EntityKey,
        promise: &str,
        value: &Value,
    ) -> Result<SendReply, ClientError> {
        let body = json!({ "entity": entity, "promise": promise, "value": value });
        self.call("/v1/promises/resolve", &body, 0).await
    }

    /// Admin: run a paused entity again from its last commit.
    pub async fn resume(&self, entity: &EntityKey) -> Result<(), ClientError> {
        let _: Value = self.call("/v1/resume", &json!({ "entity": entity }), 0).await?;
        Ok(())
    }

    /// Admin: stop activating an entity until it is resumed.
    pub async fn pause(&self, entity: &EntityKey, reason: &str) -> Result<(), ClientError> {
        let _: Value = self
            .call("/v1/pause", &json!({ "entity": entity, "reason": reason }), 0)
            .await?;
        Ok(())
    }

    /// Admin: delete an entity now, ended or not.
    pub async fn delete(&self, entity: &EntityKey, reason: &str) -> Result<(), ClientError> {
        let _: Value = self
            .call("/v1/delete", &json!({ "entity": entity, "reason": reason }), 0)
            .await?;
        Ok(())
    }

    pub async fn terminate(&self, entity: &EntityKey, reason: &str) -> Result<(), ClientError> {
        let _: Value = self
            .call(
                "/v1/terminate",
                &json!({ "entity": entity, "reason": reason }),
                0,
            )
            .await?;
        Ok(())
    }

    pub async fn status(&self, entity: &EntityKey) -> Result<Option<EntityStatus>, ClientError> {
        self.call("/v1/status", &json!({ "entity": entity }), 0)
            .await
    }

    pub async fn read_events(
        &self,
        entity: &EntityKey,
        after: u64,
        include_ephemeral: bool,
        limit: usize,
        wait_ms: u64,
    ) -> Result<EventsPage, ClientError> {
        let body = json!({
            "entity": entity, "after": after, "include_ephemeral": include_ephemeral,
            "limit": limit, "wait_ms": wait_ms,
        });
        self.call("/v1/events/read", &body, wait_ms).await
    }

    pub async fn trim_events(&self, entity: &EntityKey, upto: u64) -> Result<(), ClientError> {
        let _: Value = self
            .call(
                "/v1/events/trim",
                &json!({ "entity": entity, "upto": upto }),
                0,
            )
            .await?;
        Ok(())
    }
}
