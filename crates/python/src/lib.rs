//! Python binding (PyO3). Same shape as the Node binding: the Rust client does
//! the transport, the retries with backoff and the idempotency keys; payloads
//! cross as JSON strings; the `durable_reducer` package on top gives the
//! Python API. Every call releases the GIL while it waits on the network.

use durable_client::{Client, ClientError};
use durable_engine::{Action, Config, EntityKey, WalConfig};
use durable_server::{Running, ServerConfig};
use pyo3::create_exception;
use pyo3::exceptions::{PyException, PyValueError};
use pyo3::prelude::*;
use std::net::SocketAddr;
use std::sync::{Mutex, OnceLock};
use std::time::Duration;

create_exception!(_native, DurableError, PyException, "A server or client error: args are (code, message).");

fn runtime() -> &'static tokio::runtime::Runtime {
    static RT: OnceLock<tokio::runtime::Runtime> = OnceLock::new();
    RT.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .thread_name("durable-reducer")
            .enable_all()
            .build()
            .expect("tokio runtime")
    })
}

fn err(e: ClientError) -> PyErr {
    DurableError::new_err((e.code().to_string(), e.to_string()))
}

fn parse<T: serde::de::DeserializeOwned>(what: &str, json: &str) -> PyResult<T> {
    serde_json::from_str(json).map_err(|e| PyValueError::new_err(format!("{what}: {e}")))
}

fn to_json<T: serde::Serialize>(v: &T) -> String {
    serde_json::to_string(v).expect("serializable")
}

#[pyclass(module = "durable_reducer._native")]
struct NativeClient {
    inner: Client,
}

#[pymethods]
impl NativeClient {
    #[new]
    #[pyo3(signature = (url, retry_for_ms = 30_000))]
    fn new(url: String, retry_for_ms: u64) -> Self {
        Self { inner: Client::new(url).with_retry_for(Duration::from_millis(retry_for_ms)) }
    }

    fn health(&self, py: Python<'_>) -> PyResult<String> {
        py.detach(|| runtime().block_on(self.inner.health())).map(|v| to_json(&v)).map_err(err)
    }

    /// Returns `SendReply` JSON.
    #[pyo3(signature = (ty, id, action, idempotency_key = None))]
    fn send(&self, py: Python<'_>, ty: String, id: String, action: &str, idempotency_key: Option<String>) -> PyResult<String> {
        let action: Action = parse("action", action)?;
        let key = EntityKey::new(ty, id);
        let r = py.detach(|| runtime().block_on(self.inner.send(&key, action, idempotency_key))).map_err(err)?;
        Ok(to_json(&r))
    }

    /// Registers the update and waits up to `wait_ms`. Returns `UpdateReply` JSON.
    fn update_once(&self, py: Python<'_>, ty: String, id: String, action: &str, update_id: String, wait_ms: u64) -> PyResult<String> {
        let action: Action = parse("action", action)?;
        let key = EntityKey::new(ty, id);
        let r = py
            .detach(|| runtime().block_on(self.inner.update_once(&key, &action, &update_id, wait_ms)))
            .map_err(err)?;
        Ok(to_json(&r))
    }

    /// Returns `EntityView` JSON, or None for an unknown entity.
    fn entity(&self, py: Python<'_>, ty: String, id: String) -> PyResult<Option<String>> {
        let key = EntityKey::new(ty, id);
        let r = py.detach(|| runtime().block_on(self.inner.entity(&key))).map_err(err)?;
        Ok(r.map(|v| to_json(&v)))
    }

    fn journal(&self, py: Python<'_>, ty: String, id: String) -> PyResult<String> {
        let key = EntityKey::new(ty, id);
        let r = py.detach(|| runtime().block_on(self.inner.journal(&key))).map_err(err)?;
        Ok(to_json(&r))
    }

    fn unblock(&self, py: Python<'_>, ty: String, id: String) -> PyResult<()> {
        let key = EntityKey::new(ty, id);
        py.detach(|| runtime().block_on(self.inner.unblock(&key))).map_err(err)
    }
}

/// The server inside this process, for development and tests. Production runs
/// the `durable-server` binary.
#[pyclass(module = "durable_reducer._native")]
struct NativeDevServer {
    #[pyo3(get)]
    url: String,
    #[pyo3(get)]
    recovered_records: usize,
    running: Mutex<Option<Running>>,
}

#[pymethods]
impl NativeDevServer {
    #[staticmethod]
    #[pyo3(signature = (data_dir, port = 0, snapshot_every = None, lease_ttl_ms = None, max_batch = None, checkpoint_every = None))]
    fn start(
        py: Python<'_>,
        data_dir: String,
        port: u16,
        snapshot_every: Option<u64>,
        lease_ttl_ms: Option<u64>,
        max_batch: Option<usize>,
        checkpoint_every: Option<u64>,
    ) -> PyResult<Self> {
        let d = Config::default();
        let engine = Config {
            snapshot_every: snapshot_every.unwrap_or(d.snapshot_every),
            lease_ttl_ms: lease_ttl_ms.unwrap_or(d.lease_ttl_ms),
            max_batch: max_batch.unwrap_or(d.max_batch),
            ..d
        };
        let wal = WalConfig {
            checkpoint_every_records: checkpoint_every.unwrap_or(WalConfig::default().checkpoint_every_records),
            ..WalConfig::default()
        };
        let cfg = ServerConfig {
            data_dir: data_dir.into(),
            addr: SocketAddr::from(([127, 0, 0, 1], port)),
            engine,
            wal,
            on_down: None,
        };
        let running = py
            .detach(|| runtime().block_on(durable_server::start(cfg)))
            .map_err(|e| DurableError::new_err(("start".to_string(), e)))?;
        Ok(Self {
            url: format!("http://{}", running.addr),
            recovered_records: running.recovered_records,
            running: Mutex::new(Some(running)),
        })
    }

    fn stop(&self, py: Python<'_>) {
        let running = self.running.lock().unwrap().take();
        if let Some(r) = running {
            py.detach(|| runtime().block_on(r.stop()));
        }
    }
}

#[pymodule]
fn _native(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<NativeClient>()?;
    m.add_class::<NativeDevServer>()?;
    m.add("DurableError", m.py().get_type::<DurableError>())?;
    Ok(())
}
