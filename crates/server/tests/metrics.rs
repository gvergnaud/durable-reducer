//! `/metrics` under load: each series moves when the node does the work it counts.

use durable_engine::{Config, WalConfig};
use durable_server::{start, ServerConfig};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::time::Duration;

fn parse(text: &str) -> BTreeMap<String, f64> {
    text.lines()
        .filter(|line| !line.starts_with('#') && !line.is_empty())
        .filter_map(|line| {
            let (name, value) = line.rsplit_once(' ')?;
            Some((name.to_string(), value.parse().ok()?))
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn each_series_moves_under_load() {
    let dir = std::env::temp_dir().join(format!("durable-metrics-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let server = start(ServerConfig {
        data_dir: dir.clone(),
        addr: "127.0.0.1:0".parse().unwrap(),
        engine: Config::default(),
        wal: WalConfig::default(),
        on_down: None,
        auth: None,
    })
    .await
    .unwrap();
    let base = format!("http://{}", server.addr);
    let http = reqwest::Client::new();
    let post = |path: &str, body: Value| {
        let request = http.post(format!("{base}{path}")).json(&body);
        async move { request.send().await.unwrap().json::<Value>().await.unwrap() }
    };
    let scrape = || {
        let request = http.get(format!("{base}/metrics"));
        async move { parse(&request.send().await.unwrap().text().await.unwrap()) }
    };
    let before = scrape().await;

    // Messages to 20 sessions; a waiting update; owners that take 10 of them and arm a 50 ms timer.
    for i in 0..20 {
        post("/v1/send", json!({ "entity": { "type": "s", "id": format!("s{i}") }, "action": { "type": "hi" } })).await;
    }
    let waiting = tokio::spawn({
        let request = http
            .post(format!("{base}/v1/update"))
            .json(&json!({ "entity": { "type": "u", "id": "u1" }, "action": { "type": "ask" }, "update_id": "q1", "wait_ms": 3000 }));
        async move { request.send().await.unwrap().json::<Value>().await.unwrap() }
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    let during = scrape().await;
    for _ in 0..10 {
        let act = post("/v1/hosted/poll", json!({ "worker": "w", "types": ["s"], "wait_ms": 0 })).await;
        let reply = post(
            "/v1/commit",
            json!({
                "entity": act["entity"], "token": act["token"], "base_version": act["version"],
                "through_seq": act["through_seq"], "outcome_hash": "", "hosted": true,
                "outcome": { "events": [{ "n": 1 }], "timers": [{ "key": "wake", "after_ms": 50, "action": { "type": "wake" } }] },
            }),
        )
        .await;
        assert!(reply["version"].is_u64(), "{reply}");
    }
    tokio::time::sleep(Duration::from_millis(1500)).await;
    let after = scrape().await;
    waiting.abort();

    let moved = |name: &str| after.get(name).copied().unwrap_or(0.0) - before.get(name).copied().unwrap_or(0.0);
    for counter in [
        "durable_appends_total",
        "durable_appended_records_total",
        "durable_commits_total",
        "durable_timers_fired_total",
        "durable_append_seconds_count",
        "durable_append_seconds_sum",
        "durable_entities",
        "durable_leases",
        "durable_hosted_leases",
        "durable_pending_updates",
        "durable_durable_lsn",
        "durable_applied_lsn",
    ] {
        assert!(moved(counter) > 0.0, "{counter} did not move: {before:?} -> {after:?}");
    }
    assert_eq!(moved("durable_commits_total"), 10.0);
    assert_eq!(moved("durable_timers_fired_total"), 10.0, "each owner's 50 ms timer fired");
    assert!(during["durable_update_waiters"] >= 1.0, "the waiting update is counted");
    assert!(during["durable_inbox_items"] >= 21.0, "20 messages and an update wait in inboxes");
    assert!(after["durable_inbox_items"] >= 1.0, "the timers' wakes and the update wait");
    assert_eq!(after["durable_leader_epoch"], 1.0);
    assert_eq!(after["durable_role{role=\"leader\"}"], 1.0);
    assert!(after["durable_append_seconds_bucket{le=\"+Inf\"}"] >= after["durable_append_seconds_bucket{le=\"0.001\"}"]);
    server.stop().await;
    let _ = std::fs::remove_dir_all(&dir);
}
