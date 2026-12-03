//! A Rust client for the durable-reducer server: the client side (send,
//! update) and the worker side (activations, commits, effects).
//!
//! Every call is safe to retry, so transport errors and 503s (a server that is
//! restarting) are retried with backoff until `retry_for` passes:
//! sends carry an idempotency key (generated if absent), updates an update id,
//! commits a fencing token, effect completions an effect id.

use durable_engine::*;
use rand::Rng;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::time::Duration;

#[derive(Debug, Clone, thiserror::Error)]
pub enum ClientError {
    /// The server refused the request; retrying the same request won't help.
    #[error("{code}: {message}")]
    Rejected { status: u16, code: String, message: String },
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
    base: String,
    pub retry_for: Duration,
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
}

impl Client {
    pub fn new(base: impl Into<String>) -> Self {
        Self {
            http: reqwest::Client::builder()
                .pool_idle_timeout(Duration::from_secs(30))
                .build()
                .expect("http client"),
            base: base.into().trim_end_matches('/').to_string(),
            retry_for: Duration::from_secs(30),
        }
    }

    pub fn with_retry_for(mut self, d: Duration) -> Self {
        self.retry_for = d;
        self
    }

    async fn call<B: Serialize, R: DeserializeOwned>(
        &self,
        path: &str,
        body: &B,
        wait_ms: u64,
    ) -> Result<R, ClientError> {
        let url = format!("{}{}", self.base, path);
        let deadline = tokio::time::Instant::now() + self.retry_for;
        let mut backoff = Duration::from_millis(25);
        loop {
            let res = self
                .http
                .post(&url)
                .timeout(Duration::from_millis(wait_ms + 10_000))
                .json(body)
                .send()
                .await;
            let last_error = match res {
                Ok(r) if r.status().is_success() => {
                    return r.json::<R>().await.map_err(|e| ClientError::Protocol(e.to_string()));
                }
                Ok(r) if r.status().as_u16() == 503 => "server down (503)".to_string(),
                Ok(r) => {
                    let status = r.status().as_u16();
                    let text = r.text().await.unwrap_or_default();
                    return Err(match serde_json::from_str::<ErrorBody>(&text) {
                        Ok(b) => ClientError::Rejected { status, code: b.error.code, message: b.error.message },
                        Err(_) => ClientError::Rejected { status, code: "http".into(), message: text },
                    });
                }
                Err(e) => e.to_string(),
            };
            if tokio::time::Instant::now() + backoff > deadline {
                return Err(ClientError::Unavailable(last_error));
            }
            tokio::time::sleep(backoff).await;
            backoff = (backoff * 2).min(Duration::from_secs(1));
        }
    }

    pub async fn health(&self) -> Result<Value, ClientError> {
        let r = self
            .http
            .get(format!("{}/v1/health", self.base))
            .timeout(Duration::from_secs(5))
            .send()
            .await
            .map_err(|e| ClientError::Unavailable(e.to_string()))?;
        r.json().await.map_err(|e| ClientError::Protocol(e.to_string()))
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
        let body = json!({ "worker": worker, "types": types, "wait_ms": wait_ms });
        self.call("/v1/activations/poll", &body, wait_ms).await
    }

    pub async fn rehydrate(&self, entity: &EntityKey) -> Result<Rehydration, ClientError> {
        self.call("/v1/rehydrate", &json!({ "entity": entity }), 0).await
    }

    pub async fn commit(&self, req: &CommitRequest) -> Result<CommitReply, ClientError> {
        self.call("/v1/commit", req, 0).await
    }

    pub async fn snapshot(
        &self,
        entity: &EntityKey,
        version: u64,
        schema: u32,
        state: Value,
    ) -> Result<bool, ClientError> {
        let body = json!({ "entity": entity, "version": version, "schema": schema, "state": state });
        let v: Value = self.call("/v1/snapshot", &body, 0).await?;
        Ok(v["stored"].as_bool().unwrap_or(false))
    }

    pub async fn block(&self, entity: &EntityKey, reason: &str) -> Result<(), ClientError> {
        let _: Value = self.call("/v1/block", &json!({ "entity": entity, "reason": reason }), 0).await?;
        Ok(())
    }

    pub async fn unblock(&self, entity: &EntityKey) -> Result<(), ClientError> {
        let _: Value = self.call("/v1/unblock", &json!({ "entity": entity }), 0).await?;
        Ok(())
    }

    pub async fn poll_effect(
        &self,
        worker: &str,
        types: &[String],
        wait_ms: u64,
    ) -> Result<Option<EffectTask>, ClientError> {
        let body = json!({ "worker": worker, "types": types, "wait_ms": wait_ms });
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

    pub async fn heartbeat_effect(&self, effect_id: &str, attempt: u32) -> Result<bool, ClientError> {
        let body = json!({ "effect_id": effect_id, "attempt": attempt });
        let v: Value = self.call("/v1/effects/heartbeat", &body, 0).await?;
        Ok(v["ok"].as_bool().unwrap_or(false))
    }

    // --- visibility -------------------------------------------------------

    pub async fn entity(&self, entity: &EntityKey) -> Result<Option<EntityView>, ClientError> {
        self.call("/v1/entity", &json!({ "entity": entity }), 0).await
    }

    pub async fn journal(&self, entity: &EntityKey) -> Result<Vec<JournalEntry>, ClientError> {
        self.call("/v1/journal", &json!({ "entity": entity }), 0).await
    }
}
