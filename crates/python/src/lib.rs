//! Python binding (PyO3). Same shape as the Node binding: the Rust client does
//! the transport, the retries with backoff and the idempotency keys; payloads
//! cross as JSON strings; the `durable_reducer` package on top gives the
//! Python API. Every call releases the GIL while it waits on the network.

use durable_client::{Client, ClientError};
use durable_engine::{
    Action, CommitRequest, Config, EagerClaim, EffectResult, EntityKey, InboxPoll, WalConfig,
};
use durable_server::{Running, ServerConfig};
use pyo3::create_exception;
use pyo3::exceptions::{PyException, PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use std::net::SocketAddr;
use std::sync::{Mutex, OnceLock};
use std::time::Duration;

create_exception!(
    _native,
    DurableError,
    PyException,
    "A server or client error: args are (code, message)."
);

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
    /// Bumped by `abort_polls`: the inbox polls in flight drop their request.
    aborts: tokio::sync::watch::Sender<u64>,
}

#[pymethods]
impl NativeClient {
    #[new]
    #[pyo3(signature = (url, retry_for_ms = 30_000, deployment = None, build = None))]
    fn new(url: String, retry_for_ms: u64, deployment: Option<String>, build: Option<String>) -> Self {
        Self {
            inner: Client::new(url)
                .with_retry_for(Duration::from_millis(retry_for_ms))
                .with_deployment(deployment)
                .with_build(build),
            aborts: tokio::sync::watch::Sender::new(0),
        }
    }

    /// Drop every inbox and activation poll in flight, and refuse later
    /// ones, as a dying process does: the server sees the connections close,
    /// releases the worker's leases at once, and grants none to this host.
    fn abort_polls(&self) {
        self.aborts.send_modify(|n| *n += 1);
    }

    fn health(&self, py: Python<'_>) -> PyResult<String> {
        py.detach(|| runtime().block_on(self.inner.health()))
            .map(|v| to_json(&v))
            .map_err(err)
    }

    /// Returns `Liveness` JSON: whether workers of `deployment` poll.
    fn deployment_liveness(&self, py: Python<'_>, deployment: String) -> PyResult<String> {
        py.detach(|| runtime().block_on(self.inner.deployment_liveness(&deployment)))
            .map(|v| to_json(&v))
            .map_err(err)
    }

    /// Returns `SendReply` JSON.
    #[pyo3(signature = (ty, id, action, idempotency_key = None))]
    fn send(
        &self,
        py: Python<'_>,
        ty: String,
        id: String,
        action: &str,
        idempotency_key: Option<String>,
    ) -> PyResult<String> {
        let action: Action = parse("action", action)?;
        let key = EntityKey::new(ty, id);
        let r = py
            .detach(|| runtime().block_on(self.inner.send(&key, action, idempotency_key)))
            .map_err(err)?;
        Ok(to_json(&r))
    }

    /// Registers the update and waits up to `wait_ms`. Returns `UpdateReply` JSON.
    fn update_once(
        &self,
        py: Python<'_>,
        ty: String,
        id: String,
        action: &str,
        update_id: String,
        wait_ms: u64,
    ) -> PyResult<String> {
        let action: Action = parse("action", action)?;
        let key = EntityKey::new(ty, id);
        let r = py
            .detach(|| {
                runtime().block_on(self.inner.update_once(&key, &action, &update_id, wait_ms))
            })
            .map_err(err)?;
        Ok(to_json(&r))
    }

    /// Returns `EntityView` JSON, or None for an unknown entity.
    fn entity(&self, py: Python<'_>, ty: String, id: String) -> PyResult<Option<String>> {
        let key = EntityKey::new(ty, id);
        let r = py
            .detach(|| runtime().block_on(self.inner.entity(&key)))
            .map_err(err)?;
        Ok(r.map(|v| to_json(&v)))
    }

    fn journal(&self, py: Python<'_>, ty: String, id: String) -> PyResult<String> {
        let key = EntityKey::new(ty, id);
        let r = py
            .detach(|| runtime().block_on(self.inner.journal(&key)))
            .map_err(err)?;
        Ok(to_json(&r))
    }

    fn unblock(&self, py: Python<'_>, ty: String, id: String) -> PyResult<()> {
        let key = EntityKey::new(ty, id);
        py.detach(|| runtime().block_on(self.inner.unblock(&key)))
            .map_err(err)
    }

    // --- worker side ------------------------------------------------------

    /// Returns `Activation` JSON, or None when the long poll timed out.
    fn poll_activation(
        &self,
        py: Python<'_>,
        worker: String,
        types: Vec<String>,
        wait_ms: u64,
    ) -> PyResult<Option<String>> {
        let r = py
            .detach(|| runtime().block_on(self.inner.poll_activation(&worker, &types, wait_ms)))
            .map_err(err)?;
        Ok(r.map(|a| to_json(&a)))
    }

    fn rehydrate(&self, py: Python<'_>, ty: String, id: String) -> PyResult<String> {
        let key = EntityKey::new(ty, id);
        let r = py
            .detach(|| runtime().block_on(self.inner.rehydrate(&key)))
            .map_err(err)?;
        Ok(to_json(&r))
    }

    /// `request` is `CommitRequest` JSON. Returns `CommitReply` JSON.
    fn commit(&self, py: Python<'_>, request: &str) -> PyResult<String> {
        let req: CommitRequest = parse("commit", request)?;
        let r = py
            .detach(|| runtime().block_on(self.inner.commit(&req)))
            .map_err(err)?;
        Ok(to_json(&r))
    }

    fn snapshot(
        &self,
        py: Python<'_>,
        ty: String,
        id: String,
        version: u64,
        schema: u32,
        state: &str,
    ) -> PyResult<bool> {
        let state = parse("state", state)?;
        let key = EntityKey::new(ty, id);
        py.detach(|| runtime().block_on(self.inner.snapshot(&key, version, schema, state)))
            .map_err(err)
    }

    fn block(&self, py: Python<'_>, ty: String, id: String, reason: String) -> PyResult<()> {
        let key = EntityKey::new(ty, id);
        py.detach(|| runtime().block_on(self.inner.block(&key, &reason)))
            .map_err(err)
    }

    /// Returns `EffectTask` JSON, or None when the long poll timed out.
    fn poll_effect(
        &self,
        py: Python<'_>,
        worker: String,
        types: Vec<String>,
        wait_ms: u64,
    ) -> PyResult<Option<String>> {
        let r = py
            .detach(|| runtime().block_on(self.inner.poll_effect(&worker, &types, wait_ms)))
            .map_err(err)?;
        Ok(r.map(|t| to_json(&t)))
    }

    /// `result` is `EffectResult` JSON.
    fn complete_effect(
        &self,
        py: Python<'_>,
        effect_id: String,
        attempt: u32,
        result: &str,
    ) -> PyResult<bool> {
        let result: EffectResult = parse("result", result)?;
        py.detach(|| runtime().block_on(self.inner.complete_effect(&effect_id, attempt, &result)))
            .map_err(err)
    }

    /// `complete_effect`, also asking for the effect's entity's lease (eager).
    /// Returns `CompleteReply` JSON: `accepted`, and `activation` when granted.
    fn complete_effect_eager(
        &self,
        py: Python<'_>,
        effect_id: String,
        attempt: u32,
        result: &str,
        worker: String,
        types: Vec<String>,
    ) -> PyResult<String> {
        let result: EffectResult = parse("result", result)?;
        let activate = EagerClaim { worker, types };
        let r = py
            .detach(|| {
                runtime().block_on(
                    self.inner
                        .complete_effect_eager(&effect_id, attempt, &result, &activate),
                )
            })
            .map_err(err)?;
        Ok(to_json(&r))
    }

    fn heartbeat_effect(&self, py: Python<'_>, effect_id: String, attempt: u32) -> PyResult<bool> {
        py.detach(|| runtime().block_on(self.inner.heartbeat_effect(&effect_id, attempt)))
            .map_err(err)
    }

    // --- hosted entities --------------------------------------------------

    /// Returns `Activation` JSON (a hosted lease), or None when the long poll timed out.
    fn poll_hosted_activation(
        &self,
        py: Python<'_>,
        worker: String,
        types: Vec<String>,
        wait_ms: u64,
    ) -> PyResult<Option<String>> {
        // Aborted too: a dead host's poll must not take a lease nobody uses.
        let mut aborted = self.aborts.subscribe();
        if *aborted.borrow() > 0 {
            return Err(PyRuntimeError::new_err(("aborted", "aborted: the host stopped")));
        }
        let r = py
            .detach(|| {
                runtime().block_on(async {
                    tokio::select! {
                        r = self.inner.poll_hosted_activation(&worker, &types, wait_ms) => Some(r),
                        _ = aborted.changed() => None,
                    }
                })
            })
            .ok_or_else(|| PyRuntimeError::new_err(("aborted", "aborted: the host stopped")))?
            .map_err(err)?;
        Ok(r.map(|a| to_json(&a)))
    }

    /// Renews the lease and waits up to `wait_ms` for items after `after_seq`.
    /// Returns `InboxBatch` JSON.
    fn poll_inbox(
        &self,
        py: Python<'_>,
        ty: String,
        id: String,
        token: u64,
        after_seq: u64,
        wait_ms: u64,
    ) -> PyResult<String> {
        let poll = InboxPoll {
            entity: EntityKey::new(ty, id),
            token,
            after_seq,
        };
        let mut aborted = self.aborts.subscribe();
        if *aborted.borrow() > 0 {
            return Err(PyRuntimeError::new_err(("aborted", "aborted: the host stopped")));
        }
        let r = py
            .detach(|| {
                runtime().block_on(async {
                    tokio::select! {
                        r = self.inner.poll_inbox(&poll, wait_ms) => Some(r),
                        _ = aborted.changed() => None,
                    }
                })
            })
            .ok_or_else(|| PyRuntimeError::new_err(("aborted", "aborted: the host stopped")))?
            .map_err(err)?;
        Ok(to_json(&r))
    }

    /// The owner reports its activation failed: retried after a backoff,
    /// paused once out of retries.
    fn fail_activation(
        &self,
        py: Python<'_>,
        ty: String,
        id: String,
        token: u64,
        error: String,
    ) -> PyResult<()> {
        let key = EntityKey::new(ty, id);
        py.detach(|| runtime().block_on(self.inner.fail_activation(&key, token, &error)))
            .map_err(err)
    }

    /// Admin: run a paused entity again from its last commit.
    /// `value` is JSON. Returns `SendReply` JSON.
    fn resolve_promise(&self, py: Python<'_>, ty: String, id: String, promise: String, value: &str) -> PyResult<String> {
        let value: serde_json::Value = parse("value", value)?;
        let key = EntityKey::new(ty, id);
        let r = py
            .detach(|| runtime().block_on(self.inner.resolve_promise(&key, &promise, &value)))
            .map_err(err)?;
        Ok(to_json(&r))
    }

    fn resume(&self, py: Python<'_>, ty: String, id: String) -> PyResult<()> {
        let key = EntityKey::new(ty, id);
        py.detach(|| runtime().block_on(self.inner.resume(&key)))
            .map_err(err)
    }

    fn release(&self, py: Python<'_>, ty: String, id: String, token: u64) -> PyResult<bool> {
        let key = EntityKey::new(ty, id);
        py.detach(|| runtime().block_on(self.inner.release(&key, token)))
            .map_err(err)
    }

    /// `data` is JSON. Returns the event's cursor.
    fn publish_ephemeral(
        &self,
        py: Python<'_>,
        ty: String,
        id: String,
        token: u64,
        data: &str,
    ) -> PyResult<u64> {
        let data = parse("data", data)?;
        let key = EntityKey::new(ty, id);
        py.detach(|| runtime().block_on(self.inner.publish_ephemeral(&key, token, &data)))
            .map_err(err)
    }

    fn terminate(&self, py: Python<'_>, ty: String, id: String, reason: String) -> PyResult<()> {
        let key = EntityKey::new(ty, id);
        py.detach(|| runtime().block_on(self.inner.terminate(&key, &reason)))
            .map_err(err)
    }

    /// Returns `EntityStatus` JSON, or None for an unknown entity.
    fn status(&self, py: Python<'_>, ty: String, id: String) -> PyResult<Option<String>> {
        let key = EntityKey::new(ty, id);
        let r = py
            .detach(|| runtime().block_on(self.inner.status(&key)))
            .map_err(err)?;
        Ok(r.map(|v| to_json(&v)))
    }

    /// Returns `EventsPage` JSON.
    #[pyo3(signature = (ty, id, after, include_ephemeral = false, limit = 1000, wait_ms = 0))]
    fn read_events(
        &self,
        py: Python<'_>,
        ty: String,
        id: String,
        after: u64,
        include_ephemeral: bool,
        limit: usize,
        wait_ms: u64,
    ) -> PyResult<String> {
        let key = EntityKey::new(ty, id);
        let r = py
            .detach(|| {
                runtime().block_on(self.inner.read_events(
                    &key,
                    after,
                    include_ephemeral,
                    limit,
                    wait_ms,
                ))
            })
            .map_err(err)?;
        Ok(to_json(&r))
    }

    fn trim_events(&self, py: Python<'_>, ty: String, id: String, upto: u64) -> PyResult<()> {
        let key = EntityKey::new(ty, id);
        py.detach(|| runtime().block_on(self.inner.trim_events(&key, upto)))
            .map_err(err)
    }
}

/// FNV-1a 64 of the UTF-8 bytes, as 16 hex digits (the same as the Node
/// binding's): workers hash a transition's outcome JSON at commit and replay.
#[pyfunction]
fn hash(text: &str) -> String {
    let mut h: u64 = 0xcbf29ce484222325;
    for b in text.as_bytes() {
        h ^= u64::from(*b);
        h = h.wrapping_mul(0x100000001b3);
    }
    format!("{h:016x}")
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
            checkpoint_every_records: checkpoint_every
                .unwrap_or(WalConfig::default().checkpoint_every_records),
            ..WalConfig::default()
        };
        let cfg = ServerConfig {
            data_dir: data_dir.into(),
            addr: SocketAddr::from(([127, 0, 0, 1], port)),
            engine,
            wal,
            on_down: None,
            auth: None,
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

/// One event of a [`NativeHost`], as a tuple: `(kind, key, id_or_now_ms, text_a, text_b, number)`.
type HostEvent = (&'static str, Option<String>, Option<u64>, Option<String>, Option<String>, Option<u64>);

/// A hosted worker's plumbing in Rust (`durable-host`): polls, lease renewals, commit queues, state
/// patches and commit batching run on the Rust runtime; Python only queues commits and reads events. It
/// writes a byte to `wake_fd` when events wait: Python's event loop watches that pipe.
#[pyclass(module = "durable_reducer._native")]
struct NativeHost {
    inner: std::sync::Arc<durable_host::Host>,
}

#[pymethods]
impl NativeHost {
    #[new]
    #[pyo3(signature = (url, types, name, wake_fd, deployment = None, build = None, poll_wait_ms = 2_000, renew_wait_ms = 3_000, retry_for_ms = 30_000, max_entities = 1_000, batch_commits = true, json_text_fields = Vec::new()))]
    #[allow(clippy::too_many_arguments)]
    fn new(
        url: String,
        types: Vec<String>,
        name: String,
        wake_fd: i32,
        deployment: Option<String>,
        build: Option<String>,
        poll_wait_ms: u64,
        renew_wait_ms: u64,
        retry_for_ms: u64,
        max_entities: usize,
        batch_commits: bool,
        json_text_fields: Vec<String>,
    ) -> Self {
        let cfg = durable_host::HostConfig {
            url,
            types,
            name,
            deployment,
            build,
            poll_wait_ms,
            renew_wait_ms,
            retry_for_ms,
            max_entities,
            batch_commits,
            json_text_fields,
        };
        let wake = Box::new(move || {
            use std::io::Write;
            use std::os::unix::io::FromRawFd;
            // Borrowed, never closed here: Python owns the pipe. A full pipe already wakes the loop.
            let mut pipe = std::mem::ManuallyDrop::new(unsafe { std::fs::File::from_raw_fd(wake_fd) });
            let _ = pipe.write(&[1]);
        });
        Self { inner: durable_host::Host::new(cfg, runtime().handle().clone(), wake) }
    }

    fn start(&self) {
        self.inner.start();
    }

    fn stop(&self, release: bool) {
        self.inner.stop(release);
    }

    fn owned(&self) -> Vec<String> {
        self.inner.owned()
    }

    /// Commits sent, and the requests that carried them.
    fn counters(&self) -> (u64, u64) {
        use std::sync::atomic::Ordering;
        (self.inner.commits_sent.load(Ordering::Relaxed), self.inner.commit_requests.load(Ordering::Relaxed))
    }

    /// Queue a commit (a JSON `Change`); a `landed` or `failed` event with `id` follows.
    fn commit(&self, py: Python<'_>, key: &str, id: u64, change: &str) -> PyResult<()> {
        let change: durable_host::Change =
            py.detach(|| serde_json::from_str(change)).map_err(|e| PyValueError::new_err(format!("change: {e}")))?;
        self.inner.commit(key, id, change);
        Ok(())
    }

    fn publish(&self, py: Python<'_>, key: &str, id: u64, data: &str) -> PyResult<()> {
        let data: serde_json::Value =
            py.detach(|| serde_json::from_str(data)).map_err(|e| PyValueError::new_err(format!("data: {e}")))?;
        self.inner.publish(key, id, data);
        Ok(())
    }

    /// Queue, in order, what one entity's code committed (`kind` "c", a JSON `Change`) and published
    /// ("e", JSON data) in one turn of its event loop: they group as one flush. A commit's fourth item, when
    /// set, is its new state as JSON text, read here: the state never becomes a Python dict to dump.
    fn queue_many(&self, py: Python<'_>, key: &str, items: Vec<(String, u64, String, Option<String>)>) -> PyResult<()> {
        let pending = py
            .detach(|| {
                items
                    .into_iter()
                    .map(|(kind, id, json, state)| match kind.as_str() {
                        "c" => {
                            let mut change: durable_host::Change = serde_json::from_str(&json)?;
                            if let Some(state) = state {
                                change.state = serde_json::from_str(&state)?;
                                change.has_state = true;
                            }
                            Ok(durable_host::Pending::Commit(id, change))
                        }
                        _ => serde_json::from_str(&json).map(|d| durable_host::Pending::Ephemeral(id, d)),
                    })
                    .collect::<Result<Vec<_>, serde_json::Error>>()
            })
            .map_err(|e| PyValueError::new_err(format!("queued item: {e}")))?;
        self.inner.queue_many(key, pending);
        Ok(())
    }

    #[pyo3(signature = (key, failure = None, release = true))]
    fn finish(&self, key: &str, failure: Option<String>, release: bool) {
        self.inner.finish(key, failure, release);
    }

    fn take_events(&self) -> Vec<HostEvent> {
        use durable_host::Event;
        self.inner
            .take_events()
            .into_iter()
            .map(|e| match e {
                Event::Owned { key, activation, state, schema } => {
                    ("owned", Some(key), None, Some(activation), state, schema.map(u64::from))
                }
                Event::Items { key, items, move_to, now_ms } => ("items", Some(key), Some(now_ms), Some(items), move_to, None),
                Event::Lost { key } => ("lost", Some(key), None, None, None, None),
                Event::Landed { id, value } => ("landed", None, Some(id), None, None, Some(value)),
                Event::Failed { id, code, message, lost } => ("failed", None, Some(id), Some(code), Some(message), Some(u64::from(lost))),
                Event::Log { event, detail } => ("log", None, None, Some(event), Some(detail), None),
            })
            .collect()
    }
}

#[pymodule]
fn _native(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<NativeClient>()?;
    m.add_class::<NativeDevServer>()?;
    m.add_class::<NativeHost>()?;
    m.add_function(wrap_pyfunction!(hash, m)?)?;
    m.add("DurableError", m.py().get_type::<DurableError>())?;
    Ok(())
}
