//! A dead owner's lease moves at once: when the inbox long-poll of a hosted
//! entity's owner drops (the process died), the server releases the lease
//! instead of waiting for its 10 s expiry. The dead owner's token stays
//! fenced.

use durable_engine::{Config, WalConfig};
use durable_server::{start, ServerConfig};
use serde_json::{json, Value};
use std::time::{Duration, Instant};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dropped_inbox_poll_releases_the_lease_at_once() {
    let dir = std::env::temp_dir().join(format!("durable-handover-{}", std::process::id()));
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
    let entity = json!({ "type": "s", "id": "s1" });
    post("/v1/send", json!({ "entity": entity, "action": { "type": "hi" } })).await;
    let act = post("/v1/hosted/poll", json!({ "worker": "w1", "types": ["s"], "wait_ms": 0 })).await;
    let token = act["token"].as_u64().unwrap();
    let commit = post(
        "/v1/commit",
        json!({
            "entity": entity, "token": token, "base_version": act["version"],
            "through_seq": act["through_seq"], "outcome": { "active": true }, "outcome_hash": "h",
            "hosted": true
        }),
    )
    .await;
    assert!(commit["version"].is_u64(), "{commit}");

    // The owner long-polls its inbox, then dies mid-poll: its own client,
    // so the connection closes with it.
    let dying = reqwest::Client::new();
    let poll = dying
        .post(format!("{base}/v1/hosted/inbox"))
        .json(&json!({ "entity": entity, "token": token, "after_seq": 1, "wait_ms": 20_000 }))
        .send();
    let task = tokio::spawn(poll);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let died = Instant::now();
    task.abort();
    let _keep = &dying;

    let taken = loop {
        let act = post("/v1/hosted/poll", json!({ "worker": "w2", "types": ["s"], "wait_ms": 200 })).await;
        if !act.is_null() {
            break act;
        }
        assert!(died.elapsed() < Duration::from_secs(15), "no handover");
    };
    let handover = died.elapsed();
    eprintln!("handover after the owner died: {handover:?}");
    assert!(handover < Duration::from_secs(1), "{handover:?}");
    assert_ne!(taken["token"].as_u64().unwrap(), token);
    let metrics = http.get(format!("{base}/metrics")).send().await.unwrap().text().await.unwrap();
    assert!(
        metrics.lines().any(|l| l == "durable_dropped_releases_total 1"),
        "released by the dropped poll"
    );

    // The dead owner's token is fenced.
    let late = http
        .post(format!("{base}/v1/commit"))
        .json(&json!({
            "entity": entity, "token": token, "base_version": commit["version"],
            "through_seq": 1, "outcome": {}, "outcome_hash": "h", "hosted": true
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(late.status(), reqwest::StatusCode::CONFLICT);
    server.stop().await;
    let _ = std::fs::remove_dir_all(&dir);
}
