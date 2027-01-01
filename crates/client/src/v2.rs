//! Track 0: Partitioned Kernel v2 HTTP + Multiplexed Bidirectional WebSocket client.

use durable_engine::*;
use futures_util::{SinkExt, StreamExt};
use serde::Deserialize;
use serde_json::{json, Value};
use tokio::net::TcpStream;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{connect_async_with_config, MaybeTlsStream, WebSocketStream};

pub type WorkerWsSplit = (
    futures_util::stream::SplitSink<WebSocketStream<MaybeTlsStream<TcpStream>>, Message>,
    futures_util::stream::SplitStream<WebSocketStream<MaybeTlsStream<TcpStream>>>,
    bool,
);

#[derive(Clone)]
pub struct V2Client {
    base: String,
    http: reqwest::Client,
}

#[derive(Clone, Debug, Deserialize)]
pub struct BlobRef {
    pub sha256: String,
    pub size: usize,
}

impl V2Client {
    pub fn new(base: impl Into<String>) -> Self {
        let base = base.into().trim_end_matches('/').to_string();
        let http = reqwest::Client::builder()
            .pool_max_idle_per_host(64)
            .tcp_nodelay(true)
            .build()
            .expect("reqwest client");
        Self { base, http }
    }

    pub fn base_url(&self) -> &str {
        &self.base
    }

    pub fn ws_url(&self, path: &str) -> String {
        let ws_base = if let Some(rest) = self.base.strip_prefix("https://") {
            format!("wss://{rest}")
        } else if let Some(rest) = self.base.strip_prefix("http://") {
            format!("ws://{rest}")
        } else {
            self.base.clone()
        };
        format!("{ws_base}{path}")
    }

    pub async fn put_blob(&self, bytes: Vec<u8>) -> Result<BlobRef, String> {
        let resp = self
            .http
            .post(format!("{}/v2/blobs", self.base))
            .body(bytes)
            .send()
            .await
            .map_err(|e| e.to_string())?;
        if !resp.status().is_success() {
            return Err(format!("put_blob status {}", resp.status()));
        }
        resp.json().await.map_err(|e| e.to_string())
    }

    pub async fn get_blob(&self, sha256: &str) -> Result<Option<Vec<u8>>, String> {
        let resp = self
            .http
            .get(format!("{}/v2/blobs/{sha256}", self.base))
            .send()
            .await
            .map_err(|e| e.to_string())?;
        if resp.status().as_u16() == 404 {
            return Ok(None);
        }
        if !resp.status().is_success() {
            return Err(format!("get_blob status {}", resp.status()));
        }
        resp.bytes()
            .await
            .map(|b| Some(b.to_vec()))
            .map_err(|e| e.to_string())
    }

    pub async fn read_log(
        &self,
        entity: &EntityKey,
        log: &str,
        from_seq: u64,
        limit: usize,
    ) -> Result<EntityLogPage, String> {
        let url = format!(
            "{}/v2/entities/{}/{}/logs/{log}?from_seq={from_seq}&limit={limit}",
            self.base, entity.ty, entity.id
        );
        let resp = self.http.get(url).send().await.map_err(|e| e.to_string())?;
        if !resp.status().is_success() {
            return Err(format!("read_log status {}", resp.status()));
        }
        resp.json().await.map_err(|e| e.to_string())
    }

    pub async fn post_action(
        &self,
        entity: &EntityKey,
        kind: impl Into<String>,
        payload: Value,
    ) -> Result<SendReply, String> {
        let url = format!(
            "{}/v2/entities/{}/{}/actions",
            self.base, entity.ty, entity.id
        );
        let resp = self
            .http
            .post(url)
            .json(&json!({ "kind": kind.into(), "payload": payload }))
            .send()
            .await
            .map_err(|e| e.to_string())?;
        if !resp.status().is_success() {
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            return Err(format!("post_action {status}: {text}"));
        }
        resp.json().await.map_err(|e| e.to_string())
    }

    pub async fn post_update(
        &self,
        entity: &EntityKey,
        kind: impl Into<String>,
        payload: Value,
        timeout_ms: Option<u64>,
    ) -> Result<UpdateReply, String> {
        let url = format!(
            "{}/v2/entities/{}/{}/updates",
            self.base, entity.ty, entity.id
        );
        let mut body = json!({ "kind": kind.into(), "payload": payload });
        if let Some(t) = timeout_ms {
            body["timeout_ms"] = json!(t);
        }
        let resp = self
            .http
            .post(url)
            .json(&body)
            .send()
            .await
            .map_err(|e| e.to_string())?;
        if !resp.status().is_success() {
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            return Err(format!("post_update {status}: {text}"));
        }
        resp.json().await.map_err(|e| e.to_string())
    }

    pub async fn resolve_promise(
        &self,
        promise_id: &str,
        payload: Value,
    ) -> Result<SendReply, String> {
        let url = format!("{}/v2/promises/{promise_id}/resolve", self.base);
        let resp = self
            .http
            .post(url)
            .json(&json!({ "payload": payload }))
            .send()
            .await
            .map_err(|e| e.to_string())?;
        if !resp.status().is_success() {
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            return Err(format!("resolve_promise {status}: {text}"));
        }
        resp.json().await.map_err(|e| e.to_string())
    }

    pub async fn get_hot(&self, entity: &EntityKey) -> Result<Option<HotView>, String> {
        let url = format!("{}/v2/entities/{}/{}/hot", self.base, entity.ty, entity.id);
        let resp = self.http.get(url).send().await.map_err(|e| e.to_string())?;
        if resp.status().as_u16() == 404 {
            return Ok(None);
        }
        if !resp.status().is_success() {
            return Err(format!("get_hot status {}", resp.status()));
        }
        resp.json().await.map(Some).map_err(|e| e.to_string())
    }

    pub async fn subscribe_stream(
        &self,
        entity: &EntityKey,
        use_cbor: bool,
    ) -> Result<WebSocketStream<MaybeTlsStream<TcpStream>>, String> {
        let q = if use_cbor { "?format=cbor" } else { "" };
        let url = self.ws_url(&format!(
            "/v2/entities/{}/{}/stream{q}",
            entity.ty, entity.id
        ));
        let (ws, _) = connect_async_with_config(&url, None, true).await.map_err(|e| e.to_string())?;
        Ok(ws)
    }

    pub async fn connect_worker(
        &self,
        worker_id: impl Into<String>,
        entity_types: Vec<String>,
        build_id: Option<String>,
        max_in_flight_transitions: usize,
        max_in_flight_effects: usize,
        use_cbor: bool,
    ) -> Result<V2WorkerStream, String> {
        let url = self.ws_url("/v2/worker/stream");
        let (ws, _) = connect_async_with_config(&url, None, true).await.map_err(|e| e.to_string())?;
        let mut stream = V2WorkerStream { ws, use_cbor };
        stream
            .send(WorkerToServer::Register {
                worker_id: worker_id.into(),
                entity_types,
                build_id,
                max_in_flight_transitions,
                max_in_flight_effects,
            })
            .await?;
        Ok(stream)
    }
}

pub struct V2WorkerStream {
    pub ws: WebSocketStream<MaybeTlsStream<TcpStream>>,
    pub use_cbor: bool,
}

impl V2WorkerStream {
    pub async fn send(&mut self, frame: WorkerToServer) -> Result<(), String> {
        let msg = if self.use_cbor {
            Message::Binary(encode_cbor(&frame)?.into())
        } else {
            Message::Text(serde_json::to_string(&frame).map_err(|e| e.to_string())?.into())
        };
        self.ws.send(msg).await.map_err(|e| e.to_string())
    }

    pub async fn recv(&mut self) -> Result<Option<ServerToWorker>, String> {
        loop {
            match self.ws.next().await {
                None => return Ok(None),
                Some(Err(e)) => return Err(e.to_string()),
                Some(Ok(Message::Text(t))) => {
                    let f = serde_json::from_str(&t).map_err(|e| e.to_string())?;
                    return Ok(Some(f));
                }
                Some(Ok(Message::Binary(b))) => {
                    let f = decode_cbor(&b)?;
                    return Ok(Some(f));
                }
                Some(Ok(Message::Ping(p))) => {
                    let _ = self.ws.send(Message::Pong(p)).await;
                }
                Some(Ok(Message::Close(_))) => return Ok(None),
                Some(Ok(_)) => continue,
            }
        }
    }

    pub fn split(self) -> WorkerWsSplit {
        let (sink, stream) = self.ws.split();
        (sink, stream, self.use_cbor)
    }
}
