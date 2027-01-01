//! What the kill -9 tests share: a reducer (an account with traces of what
//! it applied), real HTTP workers, effect runners and producers, a ledger of
//! what was acknowledged, and the final check of the guarantees.

#![allow(dead_code)]

use durable_client::{Client, ClientError};
use durable_engine::*;
use rand::Rng;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value as Json};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

pub const TYPE: &str = "acct";
pub const ENTITIES: usize = 4;

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Acct {
    pub balance: i64,
    pub applied: Vec<String>,
    pub notified: Vec<String>,
}

pub fn reduce(state: &Acct, items: &[Item]) -> (Acct, Outcome) {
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
                        retry: RetryPolicy {
                            max_attempts: 100,
                            initial_backoff_ms: 20,
                            max_backoff_ms: 200,
                        },
                        timeout_ms: 2_000,
                                        scope: None,
                    idempotency_key: None,
                });
                }
            }
            "notified" => st.notified.push(p["tag"].as_str().unwrap().to_string()),
            "get" => {
                st.applied.push(id);
                out.update_results.push(UpdateResult {
                    update_id: item.update_id.clone().unwrap(),
                    outcome: UpdateOutcome::Ok {
                        result: json!({ "balance": st.balance }),
                    },
                });
            }
            other => panic!("unexpected action {other}"),
        }
    }
    (st, out)
}

pub fn hash(outcome: &Outcome) -> String {
    let mut h: u64 = 0xcbf29ce484222325;
    for b in serde_json::to_vec(outcome).unwrap() {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x100000001b3);
    }
    format!("{h:016x}")
}

pub fn rehydrate(r: &Rehydration) -> Acct {
    let mut st: Acct = r.snapshot.as_ref().map_or_else(Acct::default, |s| {
        serde_json::from_value(s.state.clone()).unwrap()
    });
    for e in &r.log {
        let (next, out) = reduce(&st, &e.items);
        assert_eq!(hash(&out), e.outcome_hash, "replay diverged");
        st = next;
    }
    st
}

pub fn key(i: usize) -> EntityKey {
    EntityKey::new(TYPE, format!("a{i}"))
}

pub async fn worker(client: Client, name: String, stop: Arc<AtomicBool>) {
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
            state: act.snapshot_required.then(|| StateBlob {
                schema: 1,
                state: serde_json::to_value(&next).unwrap(),
            }),
            state_patch: None,
            hosted: false,
            eager: None,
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

pub async fn effect_runner(
    client: Client,
    name: String,
    stop: Arc<AtomicBool>,
    ran: Arc<Mutex<BTreeSet<String>>>,
) {
    let types = vec![TYPE.to_string()];
    while !stop.load(Ordering::Relaxed) {
        let Ok(Some(task)) = client.poll_effect(&name, &types, 500).await else {
            continue;
        };
        let tag = task.input["tag"].as_str().unwrap().to_string();
        ran.lock().unwrap().insert(tag.clone());
        let result = EffectResult::Ok {
            output: json!({ "tag": tag }),
        };
        let _ = client
            .complete_effect(&task.effect_id, task.attempt, &result)
            .await;
    }
}

#[derive(Default)]
pub struct Ledger {
    pub acked: BTreeMap<String, (EntityKey, i64)>,
    pub notify: BTreeSet<String>,
    pub update_results: BTreeMap<String, Json>,
    /// Acknowledged calls, with the time each took (ms), for latency numbers.
    pub latencies_ms: Vec<u64>,
}

pub async fn producer(client: Client, n: usize, ledger: Arc<Mutex<Ledger>>, stop: Arc<AtomicBool>) {
    let mut i = 0;
    while !stop.load(Ordering::Relaxed) {
        i += 1;
        let id = format!("p{n}-{i}");
        let (e, amount, notify, is_get) = {
            let mut rng = rand::thread_rng();
            (
                rng.gen_range(0..ENTITIES),
                rng.gen_range(1..100i64),
                rng.gen_bool(0.3),
                rng.gen_bool(0.2),
            )
        };
        let entity = key(e);
        let started = std::time::Instant::now();
        if is_get {
            let action = Action {
                ty: "get".into(),
                payload: json!({ "id": id }),
            };
            match client
                .update(&entity, action, Some(id.clone()), Duration::from_secs(60))
                .await
            {
                Ok(UpdateOutcome::Ok { result }) => {
                    let mut l = ledger.lock().unwrap();
                    l.acked.insert(id.clone(), (entity, 0));
                    l.update_results.insert(id, result);
                    l.latencies_ms.push(started.elapsed().as_millis() as u64);
                }
                Ok(other) => panic!("update failed: {other:?}"),
                Err(ClientError::Unavailable(_)) => {}
                Err(e) => panic!("update rejected: {e}"),
            }
        } else {
            let action = Action {
                ty: "add".into(),
                payload: json!({ "id": id, "n": amount, "notify": notify }),
            };
            match client.send(&entity, action, Some(id.clone())).await {
                Ok(_) => {
                    let mut l = ledger.lock().unwrap();
                    l.acked.insert(id.clone(), (entity, amount));
                    if notify {
                        l.notify.insert(id);
                    }
                    l.latencies_ms.push(started.elapsed().as_millis() as u64);
                }
                Err(ClientError::Unavailable(_)) => {}
                Err(e) => panic!("send rejected: {e}"),
            }
        }
    }
}

/// Producers, workers and effect runners against `client`.
pub struct Load {
    pub ledger: Arc<Mutex<Ledger>>,
    pub ran: Arc<Mutex<BTreeSet<String>>>,
    stop_producers: Arc<AtomicBool>,
    stop_workers: Arc<AtomicBool>,
    producers: Vec<tokio::task::JoinHandle<()>>,
    workers: Vec<tokio::task::JoinHandle<()>>,
    pub client: Client,
}

impl Load {
    pub fn start(client: &Client, producers: usize, workers: usize) -> Self {
        let mut load = Load {
            ledger: Arc::new(Mutex::new(Ledger::default())),
            ran: Arc::new(Mutex::new(BTreeSet::new())),
            stop_producers: Arc::new(AtomicBool::new(false)),
            stop_workers: Arc::new(AtomicBool::new(false)),
            producers: Vec::new(),
            workers: Vec::new(),
            client: client.clone(),
        };
        for n in 0..producers {
            load.producers.push(tokio::spawn(producer(
                client.clone(),
                n,
                load.ledger.clone(),
                load.stop_producers.clone(),
            )));
        }
        for n in 0..workers {
            load.workers.push(tokio::spawn(worker(
                client.clone(),
                format!("w{n}"),
                load.stop_workers.clone(),
            )));
            load.workers.push(tokio::spawn(effect_runner(
                client.clone(),
                format!("r{n}"),
                load.stop_workers.clone(),
                load.ran.clone(),
            )));
        }
        load
    }

    pub fn acked(&self) -> usize {
        self.ledger.lock().unwrap().acked.len()
    }

    /// Stop producing, let everything drain, stop the workers.
    pub async fn drain(&mut self) {
        self.stop_producers.store(true, Ordering::Relaxed);
        for t in self.producers.drain(..) {
            t.await.unwrap();
        }
        let deadline = tokio::time::Instant::now() + Duration::from_secs(90);
        loop {
            let mut idle = true;
            for i in 0..ENTITIES {
                if let Some(v) = self.client.entity(&key(i)).await.unwrap() {
                    idle &= v.inbox.is_empty() && v.effects.is_empty();
                }
            }
            if idle {
                break;
            }
            assert!(tokio::time::Instant::now() < deadline, "did not drain");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        self.stop_workers.store(true, Ordering::Relaxed);
        for w in self.workers.drain(..) {
            w.await.unwrap();
        }
    }

    /// The guarantees, read from the server(s) after recovery: no input
    /// acknowledged and lost, none applied twice, effect results applied
    /// once, no partial transition. Returns the number of transitions.
    pub async fn check(&self) -> u64 {
        let client = &self.client;
        let ledger = self.ledger.lock().unwrap();
        let mut applied: BTreeMap<String, EntityKey> = BTreeMap::new();
        let mut total_versions = 0;
        let mut states = Vec::new();
        for i in 0..ENTITIES {
            let k = key(i);
            let r = client.rehydrate(&k).await.unwrap();
            total_versions += r.version;
            let st = rehydrate(&r);
            for id in &st.applied {
                assert!(
                    applied.insert(id.clone(), k.clone()).is_none(),
                    "{id} applied twice"
                );
            }
            let unique: BTreeSet<_> = st.notified.iter().collect();
            assert_eq!(
                unique.len(),
                st.notified.len(),
                "an effect result applied twice in {k}"
            );
            for tag in &st.notified {
                assert!(
                    st.applied.contains(tag),
                    "effect result for an unknown transition"
                );
            }
            states.push(st);
        }
        for (id, (k, _)) in &ledger.acked {
            assert_eq!(applied.get(id), Some(k), "acknowledged {id} lost");
        }
        let ran = self.ran.lock().unwrap();
        for id in &ledger.notify {
            assert!(ran.contains(id), "effect of {id} never ran");
        }
        for (i, st) in states.iter().enumerate() {
            for id in ledger
                .notify
                .iter()
                .filter(|id| ledger.acked[*id].0 == key(i))
            {
                assert!(st.notified.contains(id), "result of notify({id}) applied");
            }
            // Every update answer read the durable history: the balance it answered is the sum of the adds
            // applied before it, in the order the final state kept them (an answer read from a state that a
            // failover then lost would not match).
            let mut sum = 0;
            for id in &st.applied {
                match ledger.update_results.get(id) {
                    Some(answer) => assert_eq!(
                        answer["balance"].as_i64(),
                        Some(sum),
                        "a{i}: update {id} answered a balance the durable history does not have before it"
                    ),
                    None => sum += ledger.acked.get(id).map_or(0, |a| a.1),
                }
            }
            // No partial transition: the balance is the sum of what was applied.
            let expected: i64 = st
                .applied
                .iter()
                .map(|id| ledger.acked.get(id).map_or(0, |a| a.1))
                .sum();
            let unacked = st
                .applied
                .iter()
                .filter(|id| !ledger.acked.contains_key(*id))
                .count();
            if unacked == 0 {
                assert_eq!(st.balance, expected, "balance of a{i}");
            }
        }
        total_versions
    }
}

pub fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

pub static COUNTER: AtomicU64 = AtomicU64::new(0);

pub fn percentile(xs: &[u64], p: f64) -> u64 {
    if xs.is_empty() {
        return 0;
    }
    let mut v = xs.to_vec();
    v.sort_unstable();
    v[((v.len() - 1) as f64 * p).round() as usize]
}
