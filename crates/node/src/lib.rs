//! Node.js binding (napi-rs). It exposes the Rust client (transport, retries
//! with backoff, idempotency keys), the outcome hash, and an embeddable dev
//! server. Payloads cross the boundary as JSON strings: the TypeScript SDK
//! owns the typed API and the reducer loop, and keeps entity states as live JS
//! objects so they are serialized only for snapshots.

use durable_client::{Client, ClientError};
use durable_engine::{
    Action, CommitRequest, Config, EagerClaim, EffectResult, EntityKey, WalConfig,
};
use durable_server::{Running, ServerConfig};
use napi::bindgen_prelude::*;
use napi_derive::napi;
use std::net::SocketAddr;
use std::time::Duration;

fn err(e: ClientError) -> Error {
    // The TS side reads the code between brackets.
    Error::new(Status::GenericFailure, format!("[{}] {e}", e.code()))
}

fn parse<T: serde::de::DeserializeOwned>(what: &str, json: &str) -> Result<T> {
    serde_json::from_str(json)
        .map_err(|e| Error::new(Status::InvalidArg, format!("[invalid] {what}: {e}")))
}

fn to_json<T: serde::Serialize>(v: &T) -> String {
    serde_json::to_string(v).expect("serializable")
}

/// FNV-1a 64 of the UTF-8 bytes, as 16 hex digits. Workers hash the JSON of a
/// transition's outcome at commit and again on replay.
#[napi]
pub fn hash(text: String) -> String {
    let mut h: u64 = 0xcbf29ce484222325;
    for b in text.as_bytes() {
        h ^= u64::from(*b);
        h = h.wrapping_mul(0x100000001b3);
    }
    format!("{h:016x}")
}

#[napi]
pub struct NativeClient {
    inner: Client,
}

#[napi]
impl NativeClient {
    #[napi(constructor)]
    pub fn new(url: String, retry_for_ms: Option<u32>) -> Self {
        let retry = Duration::from_millis(u64::from(retry_for_ms.unwrap_or(30_000)));
        Self {
            inner: Client::new(url).with_retry_for(retry),
        }
    }

    #[napi]
    pub async fn health(&self) -> Result<String> {
        self.inner.health().await.map(|v| to_json(&v)).map_err(err)
    }

    /// Returns `SendReply` JSON.
    #[napi]
    pub async fn send(
        &self,
        ty: String,
        id: String,
        action: String,
        idempotency_key: Option<String>,
    ) -> Result<String> {
        let action: Action = parse("action", &action)?;
        let r = self
            .inner
            .send(&EntityKey::new(ty, id), action, idempotency_key)
            .await
            .map_err(err)?;
        Ok(to_json(&r))
    }

    /// Registers the update and waits up to `wait_ms`. Returns `UpdateReply`
    /// JSON (`pending` or `done`).
    #[napi]
    pub async fn update_once(
        &self,
        ty: String,
        id: String,
        action: String,
        update_id: String,
        wait_ms: u32,
    ) -> Result<String> {
        let action: Action = parse("action", &action)?;
        let r = self
            .inner
            .update_once(
                &EntityKey::new(ty, id),
                &action,
                &update_id,
                u64::from(wait_ms),
            )
            .await
            .map_err(err)?;
        Ok(to_json(&r))
    }

    /// Returns `Activation` JSON, or null when the long poll timed out.
    #[napi]
    pub async fn poll_activation(
        &self,
        worker: String,
        types: Vec<String>,
        wait_ms: u32,
    ) -> Result<Option<String>> {
        let r = self
            .inner
            .poll_activation(&worker, &types, u64::from(wait_ms))
            .await
            .map_err(err)?;
        Ok(r.map(|a| to_json(&a)))
    }

    #[napi]
    pub async fn rehydrate(&self, ty: String, id: String) -> Result<String> {
        let r = self
            .inner
            .rehydrate(&EntityKey::new(ty, id))
            .await
            .map_err(err)?;
        Ok(to_json(&r))
    }

    /// `request` is `CommitRequest` JSON. Returns `CommitReply` JSON.
    #[napi]
    pub async fn commit(&self, request: String) -> Result<String> {
        let req: CommitRequest = parse("commit", &request)?;
        let r = self.inner.commit(&req).await.map_err(err)?;
        Ok(to_json(&r))
    }

    #[napi]
    pub async fn snapshot(
        &self,
        ty: String,
        id: String,
        version: i64,
        schema: u32,
        state: String,
    ) -> Result<bool> {
        let state = parse("state", &state)?;
        self.inner
            .snapshot(&EntityKey::new(ty, id), version as u64, schema, state)
            .await
            .map_err(err)
    }

    #[napi]
    pub async fn block(&self, ty: String, id: String, reason: String) -> Result<()> {
        self.inner
            .block(&EntityKey::new(ty, id), &reason)
            .await
            .map_err(err)
    }

    #[napi]
    pub async fn unblock(&self, ty: String, id: String) -> Result<()> {
        self.inner
            .unblock(&EntityKey::new(ty, id))
            .await
            .map_err(err)
    }

    /// Returns `EffectTask` JSON, or null when the long poll timed out.
    #[napi]
    pub async fn poll_effect(
        &self,
        worker: String,
        types: Vec<String>,
        wait_ms: u32,
    ) -> Result<Option<String>> {
        let r = self
            .inner
            .poll_effect(&worker, &types, u64::from(wait_ms))
            .await
            .map_err(err)?;
        Ok(r.map(|t| to_json(&t)))
    }

    /// `result` is `EffectResult` JSON.
    #[napi]
    pub async fn complete_effect(
        &self,
        effect_id: String,
        attempt: u32,
        result: String,
    ) -> Result<bool> {
        let result: EffectResult = parse("result", &result)?;
        self.inner
            .complete_effect(&effect_id, attempt, &result)
            .await
            .map_err(err)
    }

    /// `complete_effect`, also asking for the effect's entity's lease (eager).
    /// Returns `CompleteReply` JSON: `accepted`, and `activation` when granted.
    #[napi]
    pub async fn complete_effect_eager(
        &self,
        effect_id: String,
        attempt: u32,
        result: String,
        worker: String,
        types: Vec<String>,
    ) -> Result<String> {
        let result: EffectResult = parse("result", &result)?;
        let activate = EagerClaim { worker, types };
        let r = self
            .inner
            .complete_effect_eager(&effect_id, attempt, &result, &activate)
            .await
            .map_err(err)?;
        Ok(to_json(&r))
    }

    #[napi]
    pub async fn heartbeat_effect(&self, effect_id: String, attempt: u32) -> Result<bool> {
        self.inner
            .heartbeat_effect(&effect_id, attempt)
            .await
            .map_err(err)
    }

    /// Returns `EntityView` JSON, or null for an unknown entity.
    #[napi]
    pub async fn entity(&self, ty: String, id: String) -> Result<Option<String>> {
        let r = self
            .inner
            .entity(&EntityKey::new(ty, id))
            .await
            .map_err(err)?;
        Ok(r.map(|v| to_json(&v)))
    }

    #[napi]
    pub async fn journal(&self, ty: String, id: String) -> Result<String> {
        let r = self
            .inner
            .journal(&EntityKey::new(ty, id))
            .await
            .map_err(err)?;
        Ok(to_json(&r))
    }
}

#[napi(object)]
pub struct DevServerOptions {
    pub data_dir: String,
    /// 0 or absent: a free port.
    pub port: Option<u32>,
    pub snapshot_every: Option<u32>,
    pub lease_ttl_ms: Option<u32>,
    pub max_batch: Option<u32>,
    pub checkpoint_every: Option<u32>,
}

/// The server, embedded in the Node process: for development and tests.
/// Production runs the `durable-server` binary.
#[napi]
pub struct DevServer {
    url: String,
    recovered_records: u32,
    running: tokio::sync::Mutex<Option<Running>>,
}

#[napi]
impl DevServer {
    #[napi(factory)]
    pub async fn start(options: DevServerOptions) -> Result<DevServer> {
        let d = Config::default();
        let engine = Config {
            snapshot_every: options.snapshot_every.map_or(d.snapshot_every, u64::from),
            lease_ttl_ms: options.lease_ttl_ms.map_or(d.lease_ttl_ms, u64::from),
            max_batch: options.max_batch.map_or(d.max_batch, |v| v as usize),
            ..d
        };
        let wal = WalConfig {
            checkpoint_every_records: options
                .checkpoint_every
                .map_or(WalConfig::default().checkpoint_every_records, u64::from),
            ..WalConfig::default()
        };
        let cfg = ServerConfig {
            data_dir: options.data_dir.into(),
            addr: SocketAddr::from(([127, 0, 0, 1], options.port.unwrap_or(0) as u16)),
            engine,
            wal,
            on_down: None,
            auth: None,
        };
        let running = durable_server::start(cfg)
            .await
            .map_err(|e| Error::new(Status::GenericFailure, e))?;
        Ok(DevServer {
            url: format!("http://{}", running.addr),
            recovered_records: running.recovered_records as u32,
            running: tokio::sync::Mutex::new(Some(running)),
        })
    }

    #[napi(getter)]
    pub fn url(&self) -> String {
        self.url.clone()
    }

    #[napi(getter)]
    pub fn recovered_records(&self) -> u32 {
        self.recovered_records
    }

    #[napi]
    pub async fn stop(&self) -> Result<()> {
        if let Some(r) = self.running.lock().await.take() {
            r.stop().await;
        }
        Ok(())
    }
}
