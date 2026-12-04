//! A Postgres primary lost under load, and its synchronous standby promoted:
//! two `durable-server` nodes write to the primary while producers, workers
//! and effect runners run; the primary is killed (`docker kill`), the standby
//! promoted, and the nodes restarted on it. Then the same checks as the other
//! fault tests: nothing acknowledged lost, nothing applied twice, every effect
//! result applied once.
//!
//! A commit is acknowledged only once Postgres committed it, and the primary
//! commits only once its synchronous standby has it (`synchronous_commit =
//! on`, `synchronous_standby_names = '*'`): so the standby holds every
//! acknowledged commit, as Temporal's history is as durable as its database.
//!
//! Needs `scripts/pg-standby.sh up` and its `env`; skipped without them.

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

fn spawn_node(url: &str, prefix: &str, id: &str, port: u16) -> Child {
    Command::new(env!("CARGO_BIN_EXE_durable-server"))
        .args(["--postgres", url, "--pg-prefix", prefix, "--node-id", id])
        .args([
            "--port",
            &port.to_string(),
            "--advertise",
            &format!("http://127.0.0.1:{port}"),
        ])
        .args([
            "--lease-ms",
            &LEASE_MS.to_string(),
            "--lease-ttl-ms",
            "1000",
            "--snapshot-every",
            "3",
            "--checkpoint-every",
            "200",
        ])
        .env("RUST_LOG", "warn")
        .stdout(Stdio::null())
        .spawn()
        .expect("spawn durable-server")
}

fn docker(args: &[&str]) {
    let ok = Command::new("docker")
        .args(args)
        .stdout(Stdio::null())
        .status()
        .unwrap();
    assert!(ok.success(), "docker {args:?}");
}

/// Time until a write is acknowledged again, through the client's failover.
async fn time_to_write(client: &Client) -> Duration {
    let started = Instant::now();
    let id = format!("probe-{}", rand::thread_rng().gen::<u64>());
    client
        .send(
            &EntityKey::new("probe", "p"),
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
async fn a_promoted_synchronous_standby_holds_every_acknowledged_commit() {
    tokio::time::timeout(Duration::from_secs(300), scenario())
        .await
        .expect("standby failover test did not finish within 300 s");
}

async fn scenario() {
    let var = |name: &str| std::env::var(name).ok();
    let (Some(primary), Some(standby), Some(primary_box), Some(standby_box)) = (
        var("DURABLE_PG_PRIMARY_URL"),
        var("DURABLE_PG_STANDBY_URL"),
        var("DURABLE_PG_PRIMARY_DOCKER"),
        var("DURABLE_PG_STANDBY_DOCKER"),
    ) else {
        eprintln!("DURABLE_PG_PRIMARY_URL etc. not set (scripts/pg-standby.sh env): skipped");
        return;
    };
    let prefix = format!("standby_{}", std::process::id());
    let mut pg = PgConfig::new(primary.clone());
    pg.prefix = prefix.clone();
    std::thread::spawn(move || PgStore::new(pg).unwrap().reset().unwrap())
        .join()
        .unwrap();
    let ports = [free_port(), free_port()];
    let mut nodes: Vec<Child> = ports
        .iter()
        .enumerate()
        .map(|(i, port)| spawn_node(&primary, &prefix, &format!("n{i}"), *port))
        .collect();
    let endpoints = ports
        .iter()
        .map(|p| format!("http://127.0.0.1:{p}"))
        .collect::<Vec<_>>()
        .join(",");
    let client = Client::new(endpoints).with_retry_for(Duration::from_secs(60));
    time_to_write(&client).await;
    let mut load = Load::start(&client, 6, 3);
    tokio::time::sleep(Duration::from_secs(4)).await;

    // Lose the primary mid-load, promote the standby, move the nodes to it.
    let acked_before = load.acked();
    let lost_at = Instant::now();
    docker(&["kill", &primary_box]);
    for node in &mut nodes {
        node.kill().unwrap();
        node.wait().unwrap();
    }
    docker(&[
        "exec",
        &standby_box,
        "psql",
        "-U",
        "postgres",
        "-qc",
        "select pg_promote(true, 60)",
    ]);
    nodes = ports
        .iter()
        .enumerate()
        .map(|(i, port)| spawn_node(&standby, &prefix, &format!("n{i}"), *port))
        .collect();
    let back_after = time_to_write(&client).await;
    let downtime = lost_at.elapsed();
    tokio::time::sleep(Duration::from_secs(2)).await;
    load.drain().await;
    let transitions = load.check().await;
    let acked = load.acked();
    for node in &mut nodes {
        let _ = node.kill();
        let _ = node.wait();
    }
    eprintln!(
        "primary lost and standby promoted under load: {acked_before} inputs acknowledged before, {acked} in all, \
         {transitions} transitions, none lost or applied twice; writes again after {} ms ({} ms after the first probe)",
        downtime.as_millis(),
        back_after.as_millis()
    );
    assert!(acked_before > 0, "the load ran before the primary was lost");
}
