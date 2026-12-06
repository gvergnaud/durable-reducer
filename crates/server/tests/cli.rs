//! The `durable` CLI against a cluster of three real `durable-server`
//! processes on a real Postgres: an admin pauses an entity, the SQL views list
//! it as paused, `show` says so, and a resume takes it off the list.
//!
//! Needs `DURABLE_PG_URL`; skipped without it.

mod common;

use common::free_port;
use durable_client::Client;
use durable_engine::{Action, EntityKey};
use durable_postgres::{PgConfig, PgStore};
use serde_json::json;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

struct Nodes(Vec<Child>);

impl Drop for Nodes {
    fn drop(&mut self) {
        for c in &mut self.0 {
            let _ = c.kill();
            let _ = c.wait();
        }
    }
}

fn cli(args: &[&str]) -> Result<String, String> {
    let args: Vec<String> = args.iter().map(|s| s.to_string()).collect();
    durable_cli::run(&args)
}

/// Runs `args` until its output satisfies `ok`, for up to 15 s.
fn until(args: &[&str], ok: impl Fn(&str) -> bool) -> String {
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let out = cli(args).unwrap_or_else(|e| e);
        if ok(&out) || Instant::now() > deadline {
            return out;
        }
        std::thread::sleep(Duration::from_millis(200));
    }
}

#[test]
fn an_admin_pauses_an_entity_and_sql_lists_it() {
    let Ok(url) = std::env::var("DURABLE_PG_URL") else {
        eprintln!("DURABLE_PG_URL not set: skipped");
        return;
    };
    let prefix = format!("cli_{}", std::process::id());
    let mut pg = PgConfig::new(url.clone());
    pg.prefix = prefix.clone();
    PgStore::new(pg).unwrap().reset().unwrap();

    let ports: Vec<u16> = (0..3).map(|_| free_port()).collect();
    let _nodes = Nodes(
        ports
            .iter()
            .enumerate()
            .map(|(i, port)| {
                Command::new(env!("CARGO_BIN_EXE_durable-server"))
                    .args(["--postgres", &url, "--pg-prefix", &prefix])
                    .args(["--node-id", &format!("n{i}"), "--port", &port.to_string()])
                    .args(["--advertise", &format!("http://127.0.0.1:{port}")])
                    .args(["--lease-ms", "1000", "--checkpoint-every", "1"])
                    .env("RUST_LOG", "warn")
                    .stdout(Stdio::null())
                    .spawn()
                    .expect("spawn durable-server")
            })
            .collect(),
    );
    let endpoints = ports
        .iter()
        .map(|p| format!("http://127.0.0.1:{p}"))
        .collect::<Vec<_>>()
        .join(",");
    std::env::set_var("DURABLE_URL", &endpoints);
    std::env::set_var("DURABLE_PG_URL", &url);
    std::env::set_var("DURABLE_PG_PREFIX", &prefix);

    // Two entities get a message (no worker runs them).
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let client = Client::new(endpoints.clone());
        for id in ["stuck", "fine"] {
            let action = Action {
                ty: "add".into(),
                payload: json!(1),
            };
            client
                .send(&EntityKey::new("acct", id), action, None)
                .await
                .unwrap();
        }
    });

    let both = until(&["sessions", "--type", "acct"], |o| o.lines().count() == 2);
    assert_eq!(both.lines().count(), 2, "{both}");
    assert!(!both.contains("\"paused\":true"), "{both}");

    assert_eq!(
        cli(&["pause", "acct", "stuck", "a", "bad", "deploy"]).unwrap(),
        "pause: acct/stuck\n"
    );
    let paused = until(&["sessions", "--paused"], |o| o.contains("stuck"));
    assert_eq!(paused.lines().count(), 1, "{paused}");
    let row: serde_json::Value = serde_json::from_str(paused.trim()).unwrap();
    assert_eq!(row["entity_id"], "stuck");
    assert_eq!(row["paused_reason"], "a bad deploy");
    assert_eq!(row["inbox_len"], 1);
    let by_view = cli(&[
        "sql",
        &format!("SELECT entity_id, paused_reason FROM {prefix}_v_paused"),
    ])
    .unwrap();
    assert_eq!(
        by_view,
        "{\"entity_id\":\"stuck\",\"paused_reason\":\"a bad deploy\"}\n"
    );
    let shown = cli(&["show", "acct", "stuck"]).unwrap();
    assert!(shown.contains("a bad deploy"), "{shown}");

    // A query cannot write.
    let refused = cli(&["sql", &format!("DELETE FROM {prefix}_entities RETURNING 1")]);
    assert!(refused.is_err(), "{refused:?}");

    cli(&["resume", "acct", "stuck"]).unwrap();
    let after = until(&["sessions", "--paused"], |o| o.is_empty());
    assert_eq!(after, "");
}
