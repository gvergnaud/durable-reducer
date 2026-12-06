//! A cluster of three real `durable-server` processes on a real Postgres,
//! under load from real HTTP clients and workers that know all three URLs:
//!
//! 1. kill -9 of the leader, again and again (the others take over once its
//!    lease runs out), restarting the killed node a little later;
//! 2. SIGTERM of the leader (it releases its lease: the handover is fast);
//! 3. a restart of Postgres itself (`DURABLE_PG_DOCKER`, the container name),
//!    which drops every connection: every node steps down and rebuilds.
//!
//! Then the system drains and the same checks as the single-node kill test
//! run: nothing acknowledged lost, nothing applied twice, every effect result
//! applied once. Also prints failover times and latencies.
//!
//! Needs `DURABLE_PG_URL`; skipped without it.

mod common;

use common::*;
use durable_client::Client;
use durable_engine::{Action, EntityKey};
use durable_postgres::{PgConfig, PgStore};
use rand::Rng;
use serde_json::json;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

const LEASE_MS: u64 = 1_000;

struct Node {
    id: String,
    port: u16,
    child: Option<Child>,
}

struct Cluster {
    url: String,
    prefix: String,
    nodes: Vec<Node>,
}

impl Cluster {
    fn start_node(&mut self, i: usize) {
        let n = &mut self.nodes[i];
        let child = Command::new(env!("CARGO_BIN_EXE_durable-server"))
            .args([
                "--postgres",
                &self.url,
                "--pg-prefix",
                &self.prefix,
                "--node-id",
                &n.id,
            ])
            .args([
                "--port",
                &n.port.to_string(),
                "--advertise",
                &format!("http://127.0.0.1:{}", n.port),
            ])
            .args([
                "--lease-ms",
                &LEASE_MS.to_string(),
                "--lease-ttl-ms",
                "1000",
                "--snapshot-every",
                "3",
            ])
            .args(["--checkpoint-every", "200"])
            .env("RUST_LOG", "warn")
            .stdout(Stdio::null())
            .spawn()
            .expect("spawn durable-server");
        n.child = Some(child);
    }

    fn kill9(&mut self, i: usize) {
        if let Some(mut c) = self.nodes[i].child.take() {
            c.kill().unwrap();
            c.wait().unwrap();
        }
    }

    fn sigterm(&mut self, i: usize) {
        if let Some(mut c) = self.nodes[i].child.take() {
            let _ = Command::new("kill")
                .args(["-TERM", &c.id().to_string()])
                .status();
            c.wait().unwrap();
        }
    }

    fn endpoints(&self) -> String {
        self.nodes
            .iter()
            .map(|n| format!("http://127.0.0.1:{}", n.port))
            .collect::<Vec<_>>()
            .join(",")
    }

    /// The node that answers as leader, if any.
    async fn leader(&self) -> Option<usize> {
        for (i, n) in self.nodes.iter().enumerate() {
            if n.child.is_none() {
                continue;
            }
            let c = Client::new(format!("http://127.0.0.1:{}", n.port));
            if let Ok(h) = c.health().await {
                if h["role"] == "leader" && h["ok"] == true {
                    return Some(i);
                }
            }
        }
        None
    }
}

impl Drop for Cluster {
    fn drop(&mut self) {
        for i in 0..self.nodes.len() {
            self.kill9(i);
        }
    }
}

/// Time until a write is acknowledged again, through the client's failover.
async fn time_to_write(client: &Client) -> Duration {
    let started = Instant::now();
    let probe = EntityKey::new("probe", "p");
    let id = format!("probe-{}", rand::thread_rng().gen::<u64>());
    client
        .send(
            &probe,
            Action {
                ty: "ping".into(),
                payload: json!({}),
            },
            Some(id),
        )
        .await
        .expect("the cluster came back");
    started.elapsed()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failover_under_load() {
    // A stuck cluster or database fails the test instead of blocking it
    // (the cluster kills its nodes when dropped).
    let deadline = std::env::var("FAILOVER_DEADLINE_S")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(600);
    tokio::time::timeout(Duration::from_secs(deadline), failover_scenario())
        .await
        .unwrap_or_else(|_| panic!("failover test did not finish within {deadline} s"));
}

async fn failover_scenario() {
    let Ok(url) = std::env::var("DURABLE_PG_URL") else {
        eprintln!("DURABLE_PG_URL not set: skipped");
        return;
    };
    let rounds: usize = std::env::var("FAILOVER_ROUNDS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(6);
    let prefix = format!("failover_{}", std::process::id());
    let mut pg = PgConfig::new(url.clone());
    pg.prefix = prefix.clone();
    // The sync Postgres client runs its own runtime: not on this one.
    std::thread::spawn(move || PgStore::new(pg).unwrap().reset().unwrap())
        .join()
        .unwrap();
    let nodes = (0..3)
        .map(|i| Node {
            id: format!("n{i}"),
            port: free_port(),
            child: None,
        })
        .collect();
    let mut cluster = Cluster { url, prefix, nodes };
    for i in 0..3 {
        cluster.start_node(i);
    }
    let client = Client::new(cluster.endpoints()).with_retry_for(Duration::from_secs(30));
    time_to_write(&client).await;
    let mut load = Load::start(&client, 6, 3);

    // 1. kill -9 the leader.
    let mut kill_failovers = Vec::new();
    for _ in 0..rounds {
        tokio::time::sleep(Duration::from_millis(
            rand::thread_rng().gen_range(500..1500),
        ))
        .await;
        let Some(leader) = cluster.leader().await else {
            continue;
        };
        cluster.kill9(leader);
        kill_failovers.push(time_to_write(&client).await);
        cluster.start_node(leader);
    }

    // 2. SIGTERM the leader: it hands the lease over.
    tokio::time::sleep(Duration::from_millis(800)).await;
    let mut handovers = Vec::new();
    for _ in 0..2 {
        if let Some(leader) = cluster.leader().await {
            cluster.sigterm(leader);
            handovers.push(time_to_write(&client).await);
            cluster.start_node(leader);
            tokio::time::sleep(Duration::from_millis(800)).await;
        }
    }

    // 3. Restart Postgres under load.
    let mut pg_restart = None;
    if let Ok(container) = std::env::var("DURABLE_PG_DOCKER") {
        tokio::time::sleep(Duration::from_millis(800)).await;
        let started = Instant::now();
        let ok = Command::new("docker")
            .args(["restart", "-t", "0", &container])
            .stdout(Stdio::null())
            .status()
            .unwrap();
        assert!(ok.success(), "docker restart {container}");
        time_to_write(&client).await;
        pg_restart = Some(started.elapsed());
    }

    tokio::time::sleep(Duration::from_millis(1000)).await;
    load.drain().await;

    // Read the final state after one more kill -9 of the leader.
    if let Some(leader) = cluster.leader().await {
        cluster.kill9(leader);
        time_to_write(&client).await;
    }
    let transitions = load.check().await;
    let l = load.ledger.lock().unwrap();
    let ms = |ds: &[Duration]| ds.iter().map(|d| d.as_millis() as u64).collect::<Vec<_>>();
    let kills = ms(&kill_failovers);
    eprintln!(
        "3 nodes on Postgres, lease {LEASE_MS} ms: {} acknowledged inputs, {transitions} transitions, {} effects, {} updates, all applied exactly once",
        l.acked.len(),
        l.notify.len(),
        l.update_results.len()
    );
    eprintln!(
        "failover after kill -9 of the leader x{}: write again after p50 {} ms, max {} ms; graceful handover: {:?} ms; Postgres restart: {:?} ms",
        kills.len(),
        percentile(&kills, 0.5),
        kills.iter().max().copied().unwrap_or(0),
        ms(&handovers),
        pg_restart.map(|d| d.as_millis())
    );
    eprintln!(
        "latency of acknowledged calls under faults: p50 {} ms, p99 {} ms",
        percentile(&l.latencies_ms, 0.5),
        percentile(&l.latencies_ms, 0.99)
    );
    assert!(kills.len() >= rounds / 2, "the leader was found and killed");
}
