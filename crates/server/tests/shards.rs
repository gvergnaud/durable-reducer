//! Shards: three real `durable-server` processes on a real Postgres, eight
//! shards, node i preferring the shards k with k % 3 == i. Clients know one
//! URL (node 0): each call is forwarded to its shard's leader.
//!
//! Then node 1 is killed (-9): its shards fail over after their lease, and
//! the other shards keep acknowledging sends with no gap. At the end every
//! acknowledged send is in its entity's inbox, exactly once.
//!
//! Needs `DURABLE_PG_URL`; skipped without it.

mod common;

use common::free_port;
use durable_client::Client;
use durable_engine::{shard_of, Action, Activation, CommitRequest, EntityKey, Outcome, SendSpec, Source};
use durable_postgres::{PgConfig, PgStore};
use serde_json::json;
use std::collections::BTreeMap;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const SHARDS: usize = 8;
const NODES: usize = 3;
const LEASE_MS: u64 = 1_000;
/// Entities per shard the producers write to.
const PER_SHARD: usize = 3;

struct Nodes {
    url: String,
    prefix: String,
    ports: Vec<u16>,
    children: Vec<Option<Child>>,
}

impl Nodes {
    fn start(&mut self, i: usize) {
        let port = self.ports[i].to_string();
        let child = Command::new(env!("CARGO_BIN_EXE_durable-server"))
            .args(["--postgres", &self.url, "--pg-prefix", &self.prefix])
            .args(["--node-id", &format!("n{i}"), "--port", &port])
            .args(["--advertise", &format!("http://127.0.0.1:{port}")])
            .args(["--lease-ms", &LEASE_MS.to_string()])
            .args(["--shards", &SHARDS.to_string()])
            .args(["--node-index", &i.to_string(), "--nodes", &NODES.to_string()])
            .env("RUST_LOG", "warn")
            .stdout(Stdio::null())
            .spawn()
            .expect("spawn durable-server");
        self.children[i] = Some(child);
    }

    fn kill9(&mut self, i: usize) {
        if let Some(mut c) = self.children[i].take() {
            c.kill().unwrap();
            c.wait().unwrap();
        }
    }

    fn url_of(&self, i: usize) -> String {
        format!("http://127.0.0.1:{}", self.ports[i])
    }

    /// Which node leads each shard, by the nodes' own health.
    async fn leaders(&self) -> Vec<Option<usize>> {
        let mut leaders = vec![None; SHARDS];
        for i in 0..NODES {
            if self.children[i].is_none() {
                continue;
            }
            let Ok(h) = Client::new(self.url_of(i)).health().await else {
                continue;
            };
            for s in h["shards"].as_array().into_iter().flatten() {
                if s["role"] == "leader" && s["ok"] == true {
                    leaders[s["shard"].as_u64().unwrap() as usize] = Some(i);
                }
            }
        }
        leaders
    }

    async fn wait_led(&self, want: impl Fn(usize, usize) -> bool) -> Vec<Option<usize>> {
        let started = Instant::now();
        loop {
            let leaders = self.leaders().await;
            if leaders.iter().enumerate().all(|(k, l)| l.is_some_and(|i| want(k, i))) {
                return leaders;
            }
            assert!(started.elapsed() < Duration::from_secs(30), "shards not led as wanted: {leaders:?}");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
}

impl Drop for Nodes {
    fn drop(&mut self) {
        for i in 0..NODES {
            self.kill9(i);
        }
    }
}

/// One acknowledged send: its shard, when it started, how long it took.
struct Ack {
    shard: usize,
    entity: EntityKey,
    id: String,
    at: Duration,
    took: Duration,
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_other_shards_keep_acknowledging_while_one_node_fails_over() {
    tokio::time::timeout(Duration::from_secs(300), scenario())
        .await
        .expect("the shard test did not finish within 300 s");
}

async fn scenario() {
    let Ok(url) = std::env::var("DURABLE_PG_URL") else {
        eprintln!("DURABLE_PG_URL not set: skipped");
        return;
    };
    let prefix = format!("shards_{}", std::process::id());
    let (u, p) = (url.clone(), prefix.clone());
    std::thread::spawn(move || {
        for pre in std::iter::once(p.clone()).chain((0..SHARDS).map(|k| format!("{p}_s{k}"))) {
            let mut cfg = PgConfig::new(u.clone());
            cfg.prefix = pre;
            PgStore::new(cfg).unwrap().reset().unwrap();
        }
    })
    .join()
    .unwrap();
    let mut nodes = Nodes {
        url,
        prefix,
        ports: (0..NODES).map(|_| free_port()).collect(),
        children: (0..NODES).map(|_| None).collect(),
    };
    for i in 0..NODES {
        nodes.start(i);
    }
    let leaders = nodes.wait_led(|k, i| k % NODES == i).await;
    eprintln!("leaders: {leaders:?}");

    // PER_SHARD entities in each shard.
    let mut entities: Vec<Vec<EntityKey>> = vec![Vec::new(); SHARDS];
    for j in 0.. {
        let key = EntityKey::new("acct", format!("e{j}"));
        let k = shard_of(&key, SHARDS);
        if entities[k].len() < PER_SHARD {
            entities[k].push(key);
        }
        if entities.iter().all(|e| e.len() == PER_SHARD) {
            break;
        }
    }

    // One producer per shard, all through node 0.
    let client = Client::new(nodes.url_of(0)).with_retry_for(Duration::from_secs(30));
    let acks: Arc<Mutex<Vec<Ack>>> = Arc::default();
    let stop = Arc::new(AtomicBool::new(false));
    let t0 = Instant::now();
    let producers: Vec<_> = (0..SHARDS)
        .map(|k| {
            let (client, acks, stop, keys) = (client.clone(), acks.clone(), stop.clone(), entities[k].clone());
            tokio::spawn(async move {
                let mut n = 0;
                while !stop.load(Ordering::SeqCst) {
                    let entity = keys[n % keys.len()].clone();
                    let id = format!("s{k}-{n}");
                    let at = t0.elapsed();
                    let action = Action { ty: "add".into(), payload: json!({ "id": id }) };
                    client.send(&entity, action, Some(id.clone())).await.expect("send acknowledged");
                    acks.lock().unwrap().push(Ack { shard: k, entity, id, at, took: t0.elapsed() - at });
                    n += 1;
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
        })
        .collect();

    tokio::time::sleep(Duration::from_secs(3)).await;
    let killed_at = t0.elapsed();
    nodes.kill9(1);
    // Node 1's shards go to the others once their lease ran out and stayed free.
    let after = nodes.wait_led(|_, i| i != 1).await;
    let failed_over_in = t0.elapsed() - killed_at;
    eprintln!("after the kill: {after:?} in {failed_over_in:?}");
    tokio::time::sleep(Duration::from_secs(2)).await;
    stop.store(true, Ordering::SeqCst);
    for p in producers {
        p.await.unwrap();
    }

    let acks = std::mem::take(&mut *acks.lock().unwrap());
    // Per shard: acks, the slowest ack during the failover window, the longest
    // time between two acks after the kill.
    let window = killed_at..killed_at + failed_over_in + Duration::from_secs(1);
    for k in 0..SHARDS {
        let mine: Vec<&Ack> = acks.iter().filter(|a| a.shard == k).collect();
        let slowest = mine
            .iter()
            .filter(|a| window.contains(&a.at))
            .map(|a| a.took)
            .max()
            .unwrap_or_default();
        let mut done: Vec<Duration> = mine.iter().map(|a| a.at + a.took).filter(|d| *d >= killed_at).collect();
        done.sort();
        let gap = done.windows(2).map(|w| w[1] - w[0]).max().unwrap_or_default();
        let moved = k % NODES == 1;
        eprintln!(
            "shard {k} ({}): {} acks, slowest in the failover {slowest:?}, longest gap after the kill {gap:?}",
            if moved { "failed over" } else { "kept" },
            mine.len()
        );
        assert!(mine.iter().any(|a| a.at > killed_at + failed_over_in), "shard {k} acknowledges after the failover");
        if !moved {
            assert!(
                gap < Duration::from_millis(LEASE_MS / 2),
                "shard {k} kept acknowledging while node 1's shards failed over (gap {gap:?})"
            );
        }
    }

    // The CLI sees every shard: `sessions` lists each entity once, with its
    // shard, as of the checkpoints; `show` reaches any entity through node 0.
    std::env::set_var("DURABLE_PG_PREFIX", &nodes.prefix);
    std::env::set_var("DURABLE_URL", nodes.url_of(0));
    let some = entities[1][0].clone();
    let (listed, shown) = tokio::task::spawn_blocking(move || {
        let s = |args: &[&str]| durable_cli::run(&args.iter().map(|a| a.to_string()).collect::<Vec<_>>());
        (s(&["sessions"]), s(&["show", &some.ty, &some.id]))
    })
    .await
    .unwrap();
    let listed = listed.expect("durable sessions");
    for row in listed.lines() {
        let v: serde_json::Value = serde_json::from_str(row).unwrap();
        let key = EntityKey::new(v["entity_type"].as_str().unwrap(), v["entity_id"].as_str().unwrap());
        assert_eq!(v["shard"].as_u64(), Some(shard_of(&key, SHARDS) as u64), "{key}: listed in its shard");
    }
    assert!(shown.expect("durable show").contains("\"version\""));

    // A send to another shard: a worker's commit sends to an entity of
    // another shard; it lands in that inbox once, from its sender.
    let act = client
        .poll_activation("w-cross", &["acct".to_string()], 5_000)
        .await
        .unwrap()
        .expect("an entity with work");
    let from_shard = shard_of(&act.entity, SHARDS);
    let target = entities[(from_shard + 1) % SHARDS][0].clone();
    let req = CommitRequest {
        entity: act.entity.clone(),
        token: act.token,
        base_version: act.version,
        through_seq: act.through_seq,
        outcome: Outcome {
            sends: vec![SendSpec {
                to: target.clone(),
                action: Action { ty: "add".into(), payload: json!({ "id": "cross" }) },
            }],
            ..Default::default()
        },
        outcome_hash: String::new(),
        state: None,
        state_patch: None,
        hosted: false,
        eager: None,
    };
    client.commit(&req).await.expect("commit");
    // That commit consumed the activation's items: they leave the inbox.
    let mut consumed: Vec<String> =
        act.items.iter().map(|i| i.action.payload["id"].as_str().unwrap().to_string()).collect();
    let started = Instant::now();
    loop {
        let view = client.entity(&target).await.unwrap().expect("target");
        let cross: Vec<_> = view.inbox.iter().filter(|i| i.action.payload["id"] == "cross").collect();
        if let Some(item) = cross.first() {
            assert_eq!(cross.len(), 1, "the cross-shard send landed once");
            assert_eq!(item.source, Source::Entity { from: act.entity.clone() });
            break;
        }
        assert!(started.elapsed() < Duration::from_secs(10), "the cross-shard send never landed");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    eprintln!("cross-shard send landed in {:?}", started.elapsed());

    // One commit batch through node 0 holds entities of two shards: each commits on its own shard.
    let mut acts: Vec<Activation> = Vec::new();
    while acts.len() < 2 {
        let a = client.poll_activation("w-batch", &["acct".to_string()], 5_000).await.unwrap().expect("an entity with work");
        if acts.iter().all(|b| shard_of(&b.entity, SHARDS) != shard_of(&a.entity, SHARDS)) {
            acts.push(a);
        }
    }
    let reqs: Vec<CommitRequest> = acts
        .iter()
        .map(|a| CommitRequest {
            entity: a.entity.clone(),
            token: a.token,
            base_version: a.version,
            through_seq: a.through_seq,
            outcome: Outcome::default(),
            outcome_hash: String::new(),
            state: None,
            state_patch: None,
            hosted: false,
            eager: None,
        })
        .collect();
    for (a, r) in acts.iter().zip(client.commit_batch(&reqs).await.expect("commit batch")) {
        r.unwrap_or_else(|e| panic!("{}: its commit in a batch of two shards: {e}", a.entity));
        consumed.extend(a.items.iter().map(|i| i.action.payload["id"].as_str().unwrap().to_string()));
    }

    // Every acknowledged send is in its entity's inbox, once (nothing ran them).
    let mut want: BTreeMap<EntityKey, Vec<String>> = BTreeMap::new();
    for a in acks.iter().filter(|a| !consumed.contains(&a.id)) {
        want.entry(a.entity.clone()).or_default().push(a.id.clone());
    }
    for (entity, ids) in want {
        let view = client.entity(&entity).await.unwrap().expect("the entity exists");
        let mut have: Vec<String> = view
            .inbox
            .iter()
            .map(|i| i.action.payload["id"].as_str().unwrap().to_string())
            .collect();
        let n = have.len();
        have.sort();
        have.dedup();
        assert_eq!(n, have.len(), "{entity}: a send applied twice");
        for id in ids {
            assert!(have.binary_search(&id).is_ok(), "{entity}: acknowledged {id} lost");
        }
    }
}
