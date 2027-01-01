//! Track 0: Decoupled Ephemeral Stream Plane.
//!
//! Lock-free `DashMap`-backed pub-sub broker sitting completely OUTSIDE every
//! durable shard `Mutex`. 10,000+ ephemeral token deltas/s flow directly from
//! worker `StreamChunk` frames (or HTTP/WS publishers) to client subscribers on
//! `WS /v2/entities/:entity_type/:entity_id/stream` with ZERO contention on
//! durable commits.

use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{Path, Query, State};
use axum::response::IntoResponse;
use dashmap::DashMap;
use durable_engine::{encode_cbor, EntityKey, EphemeralStreamEvent};
use serde::Deserialize;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use tokio::sync::broadcast;

const CHANNEL_CAPACITY: usize = 2048;

pub struct StreamPlane {
    channels: DashMap<EntityKey, broadcast::Sender<Arc<EphemeralStreamEvent>>>,
    published: AtomicU64,
    delivered: AtomicU64,
    dropped: AtomicU64,
}

impl Default for StreamPlane {
    fn default() -> Self {
        Self::new()
    }
}

impl StreamPlane {
    pub fn new() -> Self {
        Self {
            channels: DashMap::new(),
            published: AtomicU64::new(0),
            delivered: AtomicU64::new(0),
            dropped: AtomicU64::new(0),
        }
    }

    /// Publish an ephemeral chunk without acquiring any durable shard lock.
    /// Fast path: lock-free `DashMap::get`; no allocation when there are no
    /// active subscribers.
    pub fn publish(&self, event: EphemeralStreamEvent) -> usize {
        self.published.fetch_add(1, Ordering::Relaxed);
        let Some(tx) = self.channels.get(&event.entity_key) else {
            return 0;
        };
        match tx.send(Arc::new(event)) {
            Ok(n) => {
                self.delivered.fetch_add(n as u64, Ordering::Relaxed);
                n
            }
            Err(_) => 0,
        }
    }

    /// Subscribe to ephemeral chunks for `entity`.
    pub fn subscribe(&self, entity: EntityKey) -> broadcast::Receiver<Arc<EphemeralStreamEvent>> {
        let entry = self
            .channels
            .entry(entity)
            .or_insert_with(|| broadcast::channel(CHANNEL_CAPACITY).0);
        entry.subscribe()
    }

    /// Clean up the channel map entry once the last subscriber disconnects.
    pub fn maybe_cleanup(&self, entity: &EntityKey) {
        self.channels
            .remove_if(entity, |_, tx| tx.receiver_count() == 0);
    }

    pub fn stats(&self) -> (u64, u64, u64, usize) {
        (
            self.published.load(Ordering::Relaxed),
            self.delivered.load(Ordering::Relaxed),
            self.dropped.load(Ordering::Relaxed),
            self.channels.len(),
        )
    }
}

#[derive(Deserialize, Default)]
pub struct StreamQuery {
    #[serde(default)]
    pub format: Option<String>,
}

pub async fn ws_entity_stream(
    ws: WebSocketUpgrade,
    Path((entity_type, entity_id)): Path<(String, String)>,
    Query(q): Query<StreamQuery>,
    State(plane): State<Arc<StreamPlane>>,
) -> impl IntoResponse {
    let entity = EntityKey::new(entity_type, entity_id);
    let use_cbor = q.format.as_deref() == Some("cbor");
    ws.on_upgrade(move |socket| handle_subscriber(socket, entity, plane, use_cbor))
}

async fn handle_subscriber(
    mut socket: WebSocket,
    entity: EntityKey,
    plane: Arc<StreamPlane>,
    use_cbor: bool,
) {
    let mut rx = plane.subscribe(entity.clone());
    loop {
        tokio::select! {
            recv = rx.recv() => {
                match recv {
                    Ok(ev) => {
                        let msg = if use_cbor {
                            match encode_cbor(ev.as_ref()) {
                                Ok(bytes) => Message::Binary(bytes.into()),
                                Err(_) => continue,
                            }
                        } else {
                            match serde_json::to_string(ev.as_ref()) {
                                Ok(text) => Message::Text(text.into()),
                                Err(_) => continue,
                            }
                        };
                        if socket.send(msg).await.is_err() {
                            break;
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(skipped)) => {
                        plane.dropped.fetch_add(skipped, Ordering::Relaxed);
                    }
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }
            inbound = socket.recv() => {
                match inbound {
                    Some(Ok(Message::Ping(p))) => {
                        let _ = socket.send(Message::Pong(p)).await;
                    }
                    Some(Ok(Message::Close(_))) | None => break,
                    Some(Err(_)) => break,
                    _ => {}
                }
            }
        }
    }
    drop(rx);
    plane.maybe_cleanup(&entity);
}
