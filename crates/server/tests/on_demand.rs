//! Entities on demand on Postgres (`Config::evict_idle_ms`): a store with
//! 100 000 idle entities and 100 live ones. The leader holds the live set,
//! not the 100 000; the idle ones load back when a command needs them. Also
//! measures how long a 2 MB session takes to load back.
//!
//! Needs `DURABLE_PG_URL`; skipped without it. `ON_DEMAND=0` runs the same
//! scenario with every entity in memory, for comparison (no assertion on
//! memory then).

use durable_client::Client;
use durable_engine::*;
use durable_postgres::{PgConfig, PgStore};
use durable_server::{start_cluster, ClusterConfig};
use serde_json::json;
use std::collections::BTreeMap;
use std::time::{Duration, Instant};

mod common;
use common::{free_port, percentile};

const IDLE: usize = 100_000;
const LIVE: usize = 100;
const IDLE_STATE_BYTES: usize = 2_000;
const BIG_STATE_BYTES: usize = 2 << 20;
const EVICT_MS: u64 = 300;

fn rss_mb() -> f64 {
    let out = std::process::Command::new("ps")
        .args(["-o", "rss=", "-p", &std::process::id().to_string()])
        .output()
        .unwrap();
    String::from_utf8_lossy(&out.stdout).trim().parse::<f64>().unwrap() / 1024.0
}

fn entity(ty: &str, id: String, state_bytes: usize, live: bool) -> Entity {
    let mut e = Entity::new(EntityKey::new(ty, id));
    e.version = 1;
    e.snapshot = Some(Snapshot {
        version: 1,
        schema: 1,
        state: json!({ "pad": "x".repeat(state_bytes) }),
    });
    e.next_seq = 1;
    if live {
        e.inbox.push_back(Item {
            seq: 1,
            action: Action {
                ty: "go".into(),
                payload: json!({}),
            },
            update_id: None,
            source: Source::Client,
        });
        e.next_seq = 2;
    }
    e
}

/// What a store looks like after many sessions came and went: per-entity
/// checkpoint rows, no log.
fn seed(pg: PgConfig) {
    let mut store = PgStore::new(pg).unwrap();
    store.reset().unwrap();
    let meta = Durable::default();
    let mut lsn = 0;
    let idle = (0..IDLE).map(|i| entity("idle", format!("i{i:06}"), IDLE_STATE_BYTES, false));
    let live = (0..LIVE).map(|i| entity("live", format!("l{i:03}"), IDLE_STATE_BYTES, true));
    let big = std::iter::once(entity("big", "b".into(), BIG_STATE_BYTES, false));
    let all: Vec<Entity> = idle.chain(live).chain(big).collect();
    for chunk in all.chunks(10_000) {
        lsn += 1;
        let rows: Vec<(EntityKey, Entity)> =
            chunk.iter().map(|e| (e.key.clone(), e.clone())).collect();
        store.checkpoint_entities(lsn, &meta, &rows, &[]).unwrap();
    }
}

async fn metrics(base: &str) -> BTreeMap<String, f64> {
    let text = reqwest::get(format!("{base}/metrics"))
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    text.lines()
        .filter(|l| !l.starts_with('#') && !l.is_empty())
        .filter_map(|l| {
            let (k, v) = l.rsplit_once(' ')?;
            Some((k.to_string(), v.parse().ok()?))
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leader_holds_the_live_set_and_loads_the_rest() {
    let Ok(url) = std::env::var("DURABLE_PG_URL") else {
        eprintln!("DURABLE_PG_URL not set: skipped");
        return;
    };
    let on_demand = std::env::var("ON_DEMAND").as_deref() != Ok("0");
    let mut pg = PgConfig::new(url);
    pg.prefix = format!("ondemand_{}", std::process::id());
    {
        let pg = pg.clone();
        std::thread::spawn(move || seed(pg)).join().unwrap();
    }
    let rss_before = rss_mb();
    let port = free_port();
    let started = Instant::now();
    let server = start_cluster(ClusterConfig {
        pg: pg.clone(),
        node_id: "n1".into(),
        advertise: format!("http://127.0.0.1:{port}"),
        addr: format!("127.0.0.1:{port}").parse().unwrap(),
        engine: Config {
            evict_idle_ms: on_demand.then_some(EVICT_MS),
            ..Config::default()
        },
        lease_ms: 2_000,
        auth: None,
        shards: 1,
        place: None,
    })
    .await
    .unwrap();
    let base = format!("http://{}", server.addr);
    let client = Client::new(base.clone()).with_retry_for(Duration::from_secs(30));
    client.health().await.unwrap();
    // The leader serves once its epoch is durable.
    let probe = EntityKey::new("live", "l000");
    while client.status(&probe).await.is_err() {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let to_serve = started.elapsed();

    // The live entities run; a few idle ones get a message and run too.
    let types = vec!["live".to_string(), "idle".to_string()];
    for i in (0..IDLE).step_by(IDLE / 20) {
        let e = EntityKey::new("idle", format!("i{i:06}"));
        client
            .send(&e, Action { ty: "go".into(), payload: json!({}) }, None)
            .await
            .unwrap();
    }
    let mut ran = 0;
    while let Some(a) = client.poll_activation("w1", &types, 0).await.unwrap() {
        let req = CommitRequest {
            entity: a.entity.clone(),
            token: a.token,
            base_version: a.version,
            through_seq: a.through_seq,
            outcome: Outcome::default(),
            outcome_hash: "h".into(),
            state: None,
            state_patch: None,
            hosted: false,
            eager: None,
        };
        client.commit(&req).await.unwrap();
        ran += 1;
    }
    assert_eq!(ran, LIVE + 20);
    // Every idle entity keeps its sequence when it comes back.
    let e = EntityKey::new("idle", "i000000");
    let again = client
        .send(&e, Action { ty: "go".into(), payload: json!({}) }, None)
        .await
        .unwrap();
    assert_eq!(again.seq, 2);

    // Wait until the sessions that ran leave memory again.
    let deadline = Instant::now() + Duration::from_secs(20);
    let held = loop {
        let m = metrics(&base).await;
        let held = m["durable_entities"];
        if !on_demand || held <= 10.0 || Instant::now() > deadline {
            break held;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    let rss_after = rss_mb();

    // A 2 MB session loads back: time the first command after it left memory.
    let big = EntityKey::new("big", "b");
    let (mut cold, mut warm) = (Vec::new(), Vec::new());
    if on_demand {
        for _ in 0..30 {
            let loads = metrics(&base).await["durable_entity_loads_total"];
            tokio::time::sleep(Duration::from_millis(3 * EVICT_MS)).await;
            let t = Instant::now();
            client.status(&big).await.unwrap().unwrap();
            cold.push(t.elapsed().as_micros() as u64);
            let t = Instant::now();
            client.status(&big).await.unwrap().unwrap();
            warm.push(t.elapsed().as_micros() as u64);
            let after = metrics(&base).await["durable_entity_loads_total"];
            assert_eq!(after, loads + 1.0, "the first status loaded the session");
        }
    }
    let m = metrics(&base).await;
    eprintln!(
        "on_demand={on_demand} serve after {to_serve:?}; entities held {held} evicted {}; \
         process RSS {rss_before:.0} -> {rss_after:.0} MB (+{:.0}); \
         2 MB reload p50/p95 {:.1}/{:.1} ms, resident {:.2}/{:.2} ms",
        m["durable_entities_evicted"],
        rss_after - rss_before,
        percentile(&cold, 0.5) as f64 / 1000.0,
        percentile(&cold, 0.95) as f64 / 1000.0,
        percentile(&warm, 0.5) as f64 / 1000.0,
        percentile(&warm, 0.95) as f64 / 1000.0,
    );
    server.stop().await;
    if on_demand {
        assert!(held <= 10.0, "idle entities left memory: {held} held");
        assert!(m["durable_entities_evicted"] >= IDLE as f64);
        // 100 000 rows of ~2 KB would take ~300 MB in memory.
        assert!(
            rss_after - rss_before < 80.0,
            "RSS grew {:.0} MB",
            rss_after - rss_before
        );
    }
}
