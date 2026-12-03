//! kill -9 under load: a real `durable-server` process is SIGKILLed again and
//! again while real HTTP clients send actions and updates and real workers
//! run a reducer and its effects. Then the system drains and we check that no
//! acknowledged input was lost or applied twice, and that every effect result
//! was applied once.
//!
//! SIGKILL keeps the OS page cache, so this proves the server never acks
//! before writing; power loss (unsynced bytes lost) is the simulation's job.

use durable_client::{Client, ClientError};
use durable_engine::*;
use rand::Rng;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value as Json};
use std::collections::{BTreeMap, BTreeSet};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

const TYPE: &str = "acct";
const ENTITIES: usize = 4;

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
struct Acct {
    balance: i64,
    applied: Vec<String>,
    notified: Vec<String>,
}

fn reduce(state: &Acct, items: &[Item]) -> (Acct, Outcome) {
    let mut st = state.clone();
    let mut out = Outcome::default();
    for item in items {
        let p = &item.action.payload;
        let id = p["id"].as_str().unwrap_or_default().to_string();
        match item.action.ty.as_str() {
            "add" => {
                st.balance += p["n"].as_i64().unwrap();
                st.applied.push(id.clone());
                if p["notify"].as_bool() == Some(true) {
                    out.effects.push(EffectSpec {
                        name: "notify".into(),
                        input: json!({ "tag": id }),
                        on_ok: Some("notified".into()),
                        on_err: None,
                        retry: RetryPolicy { max_attempts: 100, initial_backoff_ms: 20, max_backoff_ms: 200 },
                        timeout_ms: 2_000,
                    });
                }
            }
            "notified" => st.notified.push(p["tag"].as_str().unwrap().to_string()),
            "get" => {
                st.applied.push(id);
                out.update_results.push(UpdateResult {
                    update_id: item.update_id.clone().unwrap(),
                    outcome: UpdateOutcome::Ok { result: json!({ "balance": st.balance }) },
                });
            }
            other => panic!("unexpected action {other}"),
        }
    }
    (st, out)
}

fn hash(outcome: &Outcome) -> String {
    let mut h: u64 = 0xcbf29ce484222325;
    for b in serde_json::to_vec(outcome).unwrap() {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x100000001b3);
    }
    format!("{h:016x}")
}

fn rehydrate(r: &Rehydration) -> Acct {
    let mut st: Acct = r.snapshot.as_ref().map_or_else(Acct::default, |s| serde_json::from_value(s.state.clone()).unwrap());
    for e in &r.log {
        let (next, out) = reduce(&st, &e.items);
        assert_eq!(hash(&out), e.outcome_hash, "replay diverged");
        st = next;
    }
    st
}

fn key(i: usize) -> EntityKey {
    EntityKey::new(TYPE, format!("a{i}"))
}

struct Server {
    child: Option<Child>,
    port: u16,
    dir: std::path::PathBuf,
}

impl Server {
    fn start(&mut self) {
        let child = Command::new(env!("CARGO_BIN_EXE_durable-server"))
            .args(["--data-dir", self.dir.to_str().unwrap(), "--port", &self.port.to_string()])
            .args(["--lease-ttl-ms", "1000", "--snapshot-every", "3", "--checkpoint-every", "150"])
            .env("RUST_LOG", "warn")
            .stdout(Stdio::null())
            .spawn()
            .expect("spawn durable-server");
        self.child = Some(child);
    }

    fn kill9(&mut self) {
        if let Some(mut c) = self.child.take() {
            c.kill().unwrap(); // SIGKILL on unix
            c.wait().unwrap();
        }
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.kill9();
    }
}

async fn worker(client: Client, name: String, stop: Arc<AtomicBool>) {
    let types = vec![TYPE.to_string()];
    let mut cache: BTreeMap<EntityKey, (u64, Acct)> = BTreeMap::new();
    while !stop.load(Ordering::Relaxed) {
        let act = match client.poll_activation(&name, &types, 500).await {
            Ok(Some(a)) => a,
            Ok(None) => continue,
            Err(_) => {
                cache.clear();
                continue;
            }
        };
        let state = match cache.get(&act.entity) {
            Some((v, s)) if *v == act.version => s.clone(),
            _ => match client.rehydrate(&act.entity).await {
                Ok(r) if r.version == act.version => rehydrate(&r),
                _ => continue,
            },
        };
        let (next, outcome) = reduce(&state, &act.items);
        let req = CommitRequest {
            entity: act.entity.clone(),
            token: act.token,
            base_version: act.version,
            through_seq: act.through_seq,
            outcome_hash: hash(&outcome),
            outcome,
            state: act.snapshot_required.then(|| StateBlob { schema: 1, state: serde_json::to_value(&next).unwrap() }),
        };
        match client.commit(&req).await {
            Ok(r) => {
                cache.insert(act.entity, (r.version, next));
            }
            Err(_) => {
                cache.remove(&act.entity);
            }
        }
    }
}

async fn effect_runner(client: Client, name: String, stop: Arc<AtomicBool>, ran: Arc<Mutex<BTreeSet<String>>>) {
    let types = vec![TYPE.to_string()];
    while !stop.load(Ordering::Relaxed) {
        let Ok(Some(task)) = client.poll_effect(&name, &types, 500).await else { continue };
        let tag = task.input["tag"].as_str().unwrap().to_string();
        ran.lock().unwrap().insert(tag.clone());
        let result = EffectResult::Ok { output: json!({ "tag": tag }) };
        let _ = client.complete_effect(&task.effect_id, task.attempt, &result).await;
    }
}

#[derive(Default)]
struct Ledger {
    acked: BTreeMap<String, (EntityKey, i64)>,
    notify: BTreeSet<String>,
    update_results: BTreeMap<String, Json>,
}

async fn producer(client: Client, n: usize, ledger: Arc<Mutex<Ledger>>, stop: Arc<AtomicBool>) {
    let mut i = 0;
    while !stop.load(Ordering::Relaxed) {
        i += 1;
        let id = format!("p{n}-{i}");
        let (e, amount, notify, is_get) = {
            let mut rng = rand::thread_rng();
            (rng.gen_range(0..ENTITIES), rng.gen_range(1..100i64), rng.gen_bool(0.3), rng.gen_bool(0.2))
        };
        let entity = key(e);
        if is_get {
            let action = Action { ty: "get".into(), payload: json!({ "id": id }) };
            match client.update(&entity, action, Some(id.clone()), Duration::from_secs(60)).await {
                Ok(UpdateOutcome::Ok { result }) => {
                    let mut l = ledger.lock().unwrap();
                    l.acked.insert(id.clone(), (entity, 0));
                    l.update_results.insert(id, result);
                }
                Ok(other) => panic!("update failed: {other:?}"),
                Err(ClientError::Unavailable(_)) => {}
                Err(e) => panic!("update rejected: {e}"),
            }
        } else {
            let action = Action { ty: "add".into(), payload: json!({ "id": id, "n": amount, "notify": notify }) };
            match client.send(&entity, action, Some(id.clone())).await {
                Ok(_) => {
                    let mut l = ledger.lock().unwrap();
                    l.acked.insert(id.clone(), (entity, amount));
                    if notify {
                        l.notify.insert(id);
                    }
                }
                Err(ClientError::Unavailable(_)) => {}
                Err(e) => panic!("send rejected: {e}"),
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kill_dash_nine_under_load() {
    let rounds: usize = std::env::var("CRASH_ROUNDS").ok().and_then(|v| v.parse().ok()).unwrap_or(12);
    let dir = std::path::PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(format!("crash-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    let mut server = Server { child: None, port, dir: dir.clone() };
    server.start();
    let client = Client::new(format!("http://127.0.0.1:{port}")).with_retry_for(Duration::from_secs(20));

    let stop_producers = Arc::new(AtomicBool::new(false));
    let stop_workers = Arc::new(AtomicBool::new(false));
    let ledger = Arc::new(Mutex::new(Ledger::default()));
    let ran = Arc::new(Mutex::new(BTreeSet::new()));
    let mut tasks = Vec::new();
    for n in 0..6 {
        tasks.push(tokio::spawn(producer(client.clone(), n, ledger.clone(), stop_producers.clone())));
    }
    let mut workers = Vec::new();
    for n in 0..3 {
        workers.push(tokio::spawn(worker(client.clone(), format!("w{n}"), stop_workers.clone())));
        workers.push(tokio::spawn(effect_runner(client.clone(), format!("r{n}"), stop_workers.clone(), ran.clone())));
    }

    for _ in 0..rounds {
        let up = rand::thread_rng().gen_range(200..900);
        tokio::time::sleep(Duration::from_millis(up)).await;
        server.kill9();
        tokio::time::sleep(Duration::from_millis(rand::thread_rng().gen_range(20..300))).await;
        server.start();
    }
    stop_producers.store(true, Ordering::Relaxed);
    for t in tasks {
        t.await.unwrap();
    }

    // Drain: every inbox empty and every effect done.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    loop {
        let mut idle = true;
        for i in 0..ENTITIES {
            if let Some(v) = client.entity(&key(i)).await.unwrap() {
                idle &= v.inbox.is_empty() && v.effects.is_empty();
            }
        }
        if idle {
            break;
        }
        assert!(tokio::time::Instant::now() < deadline, "did not drain");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    stop_workers.store(true, Ordering::Relaxed);
    for w in workers {
        w.await.unwrap();
    }

    // Read the final state through one more kill -9 and recovery.
    server.kill9();
    server.start();
    let ledger = ledger.lock().unwrap();
    let mut applied: BTreeMap<String, EntityKey> = BTreeMap::new();
    let mut total_versions = 0;
    for i in 0..ENTITIES {
        let k = key(i);
        let r = client.rehydrate(&k).await.unwrap();
        total_versions += r.version;
        let st = rehydrate(&r);
        for id in &st.applied {
            assert!(applied.insert(id.clone(), k.clone()).is_none(), "{id} applied twice");
        }
        let unique: BTreeSet<_> = st.notified.iter().collect();
        assert_eq!(unique.len(), st.notified.len(), "an effect result applied twice in {k}");
        for tag in &st.notified {
            assert!(st.applied.contains(tag), "effect result for an unknown transition");
        }
    }
    for (id, (k, _)) in &ledger.acked {
        assert_eq!(applied.get(id), Some(k), "acknowledged {id} lost");
    }
    let ran = ran.lock().unwrap();
    for id in &ledger.notify {
        assert!(ran.contains(id), "effect of {id} never ran");
    }
    for i in 0..ENTITIES {
        let st = rehydrate(&client.rehydrate(&key(i)).await.unwrap());
        for id in ledger.notify.iter().filter(|id| ledger.acked[*id].0 == key(i)) {
            assert!(st.notified.contains(id), "result of notify({id}) applied");
        }
        // No partial transition: the balance is the sum of what was applied.
        let expected: i64 = st.applied.iter().map(|id| ledger.acked.get(id).map_or(0, |a| a.1)).sum();
        let unacked = st.applied.iter().filter(|id| !ledger.acked.contains_key(*id)).count();
        if unacked == 0 {
            assert_eq!(st.balance, expected, "balance of a{i}");
        }
    }
    eprintln!(
        "kill -9 x{rounds}: {} acknowledged inputs, {} transitions, {} effects, {} updates answered, all applied exactly once",
        ledger.acked.len(),
        total_versions,
        ledger.notify.len(),
        ledger.update_results.len()
    );
    drop(server);
    let _ = std::fs::remove_dir_all(&dir);
}
