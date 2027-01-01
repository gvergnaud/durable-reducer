use durable_client::v2::V2Client;
use durable_engine::partitioned::{
    EphemeralStreamEvent, HotOp, LogCursor, LogOp, ServerToWorker, V2EffectSpec, V2PromiseSpec,
    V2Reply, WorkerToServer,
};
use durable_engine::{Config, EntityKey, RetryPolicy, UpdateOutcome, UpdateReply};
use durable_server::{ClusterConfig, ServerConfig, start, start_cluster};
use futures_util::StreamExt;
use serde_json::{Value, json};
use std::net::SocketAddr;
use std::time::{Duration, Instant};
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Message;

fn ek(id: &str) -> EntityKey {
    EntityKey::new("session", id)
}

fn tmp_dir(tag: &str) -> std::path::PathBuf {
    let mut p = std::env::temp_dir();
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    p.push(format!("durable-track0-{tag}-{}-{nanos}", std::process::id()));
    std::fs::create_dir_all(&p).unwrap();
    p
}

async fn start_local(engine: Config) -> (durable_server::Running, V2Client, std::path::PathBuf) {
    let dir = tmp_dir("local");
    let cfg = ServerConfig {
        data_dir: dir.clone(),
        addr: SocketAddr::from(([127, 0, 0, 1], 0)),
        engine,
        wal: durable_engine::WalConfig::default(),
        on_down: None,
        auth: None,
    };
    let running = start(cfg).await.expect("start server");
    let client = V2Client::new(format!("http://{}", running.addr));
    (running, client, dir)
}

#[tokio::test]
async fn v2_http_and_bidi_stream_json_and_cbor_roundtrip() {
    for use_cbor in [false, true] {
        let (running, client, dir) = start_local(Config::default()).await;
        let entity = ek(if use_cbor { "cbor-1" } else { "json-1" });

        let payload = b"hello content-addressed blob payload".to_vec();
        let b1 = client.put_blob(payload.clone()).await.unwrap();
        let b2 = client.put_blob(payload.clone()).await.unwrap();
        assert_eq!(b1.sha256, b2.sha256);
        assert_eq!(b1.size, payload.len());
        assert_eq!(client.get_blob(&b1.sha256).await.unwrap(), Some(payload));

        let mut ws = client
            .connect_worker("w1", vec!["session".into()], Some("b1".into()), 8, 8, use_cbor)
            .await
            .unwrap();

        let c2 = client.clone();
        let e2 = entity.clone();
        let update_fut = tokio::spawn(async move {
            c2.post_update(&e2, "turn", json!({"prompt": "hi", "blob": b1.sha256}), Some(5000))
                .await
                .unwrap()
        });

        let frame = timeout(Duration::from_secs(5), ws.recv())
            .await
            .unwrap()
            .unwrap()
            .expect("activate frame");
        let (fence_token, through_seq, req_id) = match frame {
            ServerToWorker::Activate { entity_key, fence_token, version, inbox, .. } => {
                assert_eq!(entity_key, entity);
                assert_eq!(version, 0);
                assert_eq!(inbox.len(), 1);
                (fence_token, inbox[0].seq, inbox[0].update_id.clone().unwrap())
            }
            other => panic!("expected Activate, got {other:?}"),
        };

        ws.send(WorkerToServer::Commit {
            request_id: "commit-1".into(),
            entity_key: entity.clone(),
            fence_token,
            expected_version: 0,
            through_seq: Some(through_seq),
            schema_version: 1,
            hot_ops: vec![
                HotOp::Set { path: vec!["status".into()], value: json!("ready") },
                HotOp::Inc { path: vec!["turns".into()], delta: 1.0 },
            ],
            log_ops: vec![
                LogOp::Append {
                    log: "messages".into(),
                    entries: vec![json!({"role": "user", "text": "hi"}), json!({"role": "assistant", "text": "hello"})],
                },
                LogOp::TrimBefore { log: "messages".into(), before_seq: 1 },
            ],
            effects: vec![],
            cancel_scopes: vec![],
            promises: vec![V2PromiseSpec::Full {
                id: Some(format!("prom-{use_cbor}")),
                name: "approval".into(),
                scope: None,
                on_resolve: None,
                on_timeout: None,
                timeout_ms: None,
            }],
            timers: vec![],
            cancel_timers: vec![],
            sends: vec![],
            resolve_promises: vec![],
            replies: vec![V2Reply { update_id: req_id, ok: true, payload: json!({"reply": "hello"}), error: None }],
            active: Some(true),
            pinned_build: Some(Some("b1".into())),
            release: false,
        })
        .await
        .unwrap();

        match timeout(Duration::from_secs(5), ws.recv()).await.unwrap().unwrap().unwrap() {
            ServerToWorker::CommitAck { request_id, version, log_cursors, .. } => {
                assert_eq!(request_id, "commit-1");
                assert_eq!(version, 1);
                assert_eq!(log_cursors["messages"], LogCursor { first_seq: 1, next_seq: 2 });
            }
            other => panic!("expected CommitAck, got {other:?}"),
        }

        let reply = update_fut.await.unwrap();
        assert_eq!(reply, UpdateReply::Done { outcome: UpdateOutcome::Ok { result: json!({"reply": "hello"}) }, version: 1 });

        let hot = client.get_hot(&entity).await.unwrap().unwrap();
        assert_eq!(hot.version, 1);
        assert_eq!(hot.schema_version, 1);
        assert_eq!(hot.hot_state["status"], json!("ready"));
        assert_eq!(hot.hot_state["turns"], json!(1));
        assert_eq!(hot.pinned_build.as_deref(), Some("b1"));

        let log_page = client.read_log(&entity, "messages", 0, 10).await.unwrap();
        assert_eq!(log_page.first_seq, 1);
        assert_eq!(log_page.next_seq, 2);
        assert_eq!(log_page.entries.len(), 1);
        assert_eq!(log_page.entries[0].seq, 1);

        let p1 = client.resolve_promise(&format!("prom-{use_cbor}"), json!({"ok": true})).await.unwrap();
        let p2 = client.resolve_promise(&format!("prom-{use_cbor}"), json!({"ok": false})).await.unwrap();
        assert!(!p1.duplicate);
        assert!(p2.duplicate);

        match timeout(Duration::from_secs(5), ws.recv()).await.unwrap().unwrap().unwrap() {
            ServerToWorker::InboxBatch { entity_key, items, .. } => {
                assert_eq!(entity_key, entity);
                assert_eq!(items.len(), 1);
                assert_eq!(items[0].action.payload["value"], json!({"ok": true}));
            }
            other => panic!("expected InboxBatch, got {other:?}"),
        }

        drop(ws);
        running.stop().await;
        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[tokio::test]
async fn v2_cancel_scope_pushes_cancel_effect_and_drops_late_result() {
    let (running, client, dir) = start_local(Config::default()).await;
    let entity = ek("cancel-1");

    let mut ws = client
        .connect_worker("w1", vec!["session".into()], None, 4, 8, false)
        .await
        .unwrap();

    client.post_action(&entity, "start", json!({})).await.unwrap();
    let (fence_token, seq1) = match timeout(Duration::from_secs(5), ws.recv()).await.unwrap().unwrap().unwrap() {
        ServerToWorker::Activate { fence_token, inbox, .. } => (fence_token, inbox[0].seq),
        other => panic!("unexpected {other:?}"),
    };

    let mk = |scope: &str, n: i32| V2EffectSpec {
        scope: Some(scope.into()),
        kind: "tool".into(),
        payload: json!({"n": n}),
        idempotency_key: Some(format!("ik-{n}")),
        on_ok: Some("fx_ok".into()),
        on_err: Some("fx_err".into()),
        retry: RetryPolicy::default(),
        timeout_ms: 30_000,
    };

    ws.send(WorkerToServer::Commit {
        request_id: "c1".into(),
        entity_key: entity.clone(),
        fence_token,
        expected_version: 0,
        through_seq: Some(seq1),
        schema_version: 0,
        hot_ops: vec![],
        log_ops: vec![],
        effects: vec![mk("s-cancel", 1), mk("s-keep", 2)],
        cancel_scopes: vec![],
        promises: vec![],
        timers: vec![],
        cancel_timers: vec![],
        sends: vec![],
            resolve_promises: vec![],
        replies: vec![],
        active: Some(true),
        pinned_build: None,
        release: false,
    })
    .await
    .unwrap();

    let mut fx_cancel = None;
    let mut fx_keep = None;
    let mut acked = false;
    while !(acked && fx_cancel.is_some() && fx_keep.is_some()) {
        match timeout(Duration::from_secs(5), ws.recv()).await.unwrap().unwrap().unwrap() {
            ServerToWorker::CommitAck { .. } => acked = true,
            ServerToWorker::DispatchEffect { effect_id, scope, .. } => {
                if scope.as_deref() == Some("s-cancel") { fx_cancel = Some(effect_id); }
                else if scope.as_deref() == Some("s-keep") { fx_keep = Some(effect_id); }
            }
            other => panic!("unexpected {other:?}"),
        }
    }
    let fx_cancel = fx_cancel.unwrap();
    let fx_keep = fx_keep.unwrap();

    ws.send(WorkerToServer::Commit {
        request_id: "c2".into(),
        entity_key: entity.clone(),
        fence_token,
        expected_version: 1,
        through_seq: None,
        schema_version: 0,
        hot_ops: vec![],
        log_ops: vec![],
        effects: vec![],
        cancel_scopes: vec!["s-cancel".into()],
        promises: vec![],
        timers: vec![],
        cancel_timers: vec![],
        sends: vec![],
            resolve_promises: vec![],
        replies: vec![],
        active: Some(true),
        pinned_build: None,
        release: false,
    })
    .await
    .unwrap();

    let mut got_cancel_push = false;
    let mut got_c2_ack = false;
    while !(got_cancel_push && got_c2_ack) {
        match timeout(Duration::from_secs(5), ws.recv()).await.unwrap().unwrap().unwrap() {
            ServerToWorker::CommitAck { request_id, .. } if request_id == "c2" => got_c2_ack = true,
            ServerToWorker::CancelEffect { effect_id, scope, .. } => {
                assert_eq!(effect_id, fx_cancel);
                assert_eq!(scope.as_deref(), Some("s-cancel"));
                got_cancel_push = true;
            }
            other => panic!("unexpected {other:?}"),
        }
    }

    ws.send(WorkerToServer::EffectResult {
        entity_key: entity.clone(),
        effect_id: fx_cancel,
        scope: Some("s-cancel".into()),
        ok: true,
        payload: json!({"late": true}),
    }).await.unwrap();
    ws.send(WorkerToServer::EffectResult {
        entity_key: entity.clone(),
        effect_id: fx_keep,
        scope: Some("s-keep".into()),
        ok: true,
        payload: json!({"kept": true}),
    }).await.unwrap();

    match timeout(Duration::from_secs(5), ws.recv()).await.unwrap().unwrap().unwrap() {
        ServerToWorker::InboxBatch { items, .. } => {
            assert_eq!(items.len(), 1);
            assert_eq!(items[0].action.ty, "fx_ok");
            assert_eq!(items[0].action.payload, json!({"kept": true}));
        }
        other => panic!("expected InboxBatch, got {other:?}"),
    }

    drop(ws);
    running.stop().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn v2_instant_lease_revocation_on_ws_disconnect() {
    let engine = Config { lease_ttl_ms: 30_000, ..Default::default() };
    let (running, client, dir) = start_local(engine).await;
    let entity = ek("failover-1");

    let mut ws1 = client.connect_worker("w1", vec!["session".into()], None, 4, 4, false).await.unwrap();
    let mut ws2 = client.connect_worker("w2", vec!["session".into()], None, 4, 4, false).await.unwrap();

    client.post_action(&entity, "work", json!({"x": 1})).await.unwrap();

    let (first_was_w1, old_fence) = tokio::select! {
        r = ws1.recv() => match r.unwrap().unwrap() {
            ServerToWorker::Activate { fence_token, .. } => (true, fence_token),
            other => panic!("unexpected {other:?}"),
        },
        r = ws2.recv() => match r.unwrap().unwrap() {
            ServerToWorker::Activate { fence_token, .. } => (false, fence_token),
            other => panic!("unexpected {other:?}"),
        },
    };

    let t0 = Instant::now();
    let mut survivor = if first_was_w1 { drop(ws1); ws2 } else { drop(ws2); ws1 };

    match timeout(Duration::from_secs(2), survivor.recv()).await.unwrap().unwrap().unwrap() {
        ServerToWorker::Activate { entity_key, fence_token, inbox, .. } => {
            let elapsed = t0.elapsed();
            assert_eq!(entity_key, entity);
            assert!(fence_token > old_fence);
            assert_eq!(inbox.len(), 1);
            assert!(elapsed < Duration::from_millis(500), "failover took {elapsed:?}");
        }
        other => panic!("expected Activate on survivor, got {other:?}"),
    }

    drop(survivor);
    running.stop().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn v2_ephemeral_stream_plane_delivers_chunks_without_durable_writes() {
    let (running, client, dir) = start_local(Config::default()).await;
    let entity = ek("stream-1");

    let mut sub = client.subscribe_stream(&entity, false).await.unwrap();
    let mut ws = client.connect_worker("w1", vec!["session".into()], None, 4, 4, false).await.unwrap();
    tokio::time::sleep(Duration::from_millis(20)).await;

    for i in 0..5u64 {
        ws.send(WorkerToServer::StreamChunk {
            entity_key: entity.clone(),
            durable_seq: 1,
            sub_seq: i,
            payload: json!({"delta": format!("tok-{i}")}),
        }).await.unwrap();
    }

    for i in 0..5u64 {
        let msg = timeout(Duration::from_secs(3), sub.next()).await.unwrap().unwrap().unwrap();
        let text = match msg { Message::Text(t) => t, other => panic!("unexpected {other:?}") };
        let ev: EphemeralStreamEvent = serde_json::from_str(&text).unwrap();
        assert_eq!(ev.entity_key, entity);
        assert_eq!(ev.sub_seq, i);
        assert_eq!(ev.payload["delta"], json!(format!("tok-{i}")));
    }

    assert!(client.get_hot(&entity).await.unwrap().is_none());
    drop(ws);
    drop(sub);
    running.stop().await;
    let _ = std::fs::remove_dir_all(&dir);
}

async fn wait_leader(running: &durable_server::Running) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        if running.role().0 == durable_engine::Role::Leader {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("server did not become leader in time, role={:?}", running.role());
}

#[tokio::test]
async fn v2_postgres_partitioned_crash_restart_and_tiny_cold_wake() {
    let Ok(pg_url) = std::env::var("DURABLE_PG_URL") else { return; };
    let prefix = format!(
        "t0_pg_{}",
        std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos() % 1_000_000_000
    );
    let make_cfg = || {
        let engine = Config { evict_idle_ms: Some(50), ..Default::default() };
        let mut pg = durable_postgres::PgConfig::new(pg_url.clone());
        pg.prefix = prefix.clone();
        ClusterConfig {
            pg,
            node_id: "n1".into(),
            advertise: "http://127.0.0.1:0".into(),
            addr: SocketAddr::from(([127, 0, 0, 1], 0)),
            engine,
            lease_ms: 5_000,
            auth: None,
            shards: 1,
            place: None,
        }
    };

    let entity = ek("pg-cold-1");
    let big_blob: Vec<u8> = (0..(1024 * 1024)).map(|i| (i % 251) as u8).collect();
    let blob_sha: String;

    {
        let running = start_cluster(make_cfg()).await.expect("start pg cluster 1");
        wait_leader(&running).await;
        let client = V2Client::new(format!("http://{}", running.addr));
        let b = client.put_blob(big_blob.clone()).await.unwrap();
        blob_sha = b.sha256;

        let mut ws = client.connect_worker("w1", vec!["session".into()], None, 4, 4, true).await.unwrap();
        client.post_action(&entity, "seed", json!({})).await.unwrap();
        let (fence_token, seq) = match timeout(Duration::from_secs(5), ws.recv()).await.unwrap().unwrap().unwrap() {
            ServerToWorker::Activate { fence_token, inbox, .. } => (fence_token, inbox[0].seq),
            other => panic!("unexpected {other:?}"),
        };

        let entries: Vec<Value> = (0..200)
            .map(|i| json!({"turn": i, "content": "A".repeat(10_000), "blob": blob_sha}))
            .collect();
        ws.send(WorkerToServer::Commit {
            request_id: "seed-1".into(),
            entity_key: entity.clone(),
            fence_token,
            expected_version: 0,
            through_seq: Some(seq),
            schema_version: 2,
            hot_ops: vec![
                HotOp::Set { path: vec!["turns".into()], value: json!(200) },
                HotOp::Set { path: vec!["last_blob".into()], value: json!(blob_sha) },
            ],
            log_ops: vec![LogOp::Append { log: "messages".into(), entries }],
            effects: vec![],
            cancel_scopes: vec![],
            promises: vec![],
            timers: vec![],
            cancel_timers: vec![],
            sends: vec![],
            resolve_promises: vec![],
            replies: vec![],
            active: Some(false),
            pinned_build: None,
            release: false,
        }).await.unwrap();
        match timeout(Duration::from_secs(10), ws.recv()).await.unwrap().unwrap().unwrap() {
            ServerToWorker::CommitAck { version, .. } => assert_eq!(version, 1),
            other => panic!("expected CommitAck, got {other:?}"),
        }
        drop(ws);
        running.stop().await;
    }

    {
        let running = start_cluster(make_cfg()).await.expect("start pg cluster 2");
        wait_leader(&running).await;
        let client = V2Client::new(format!("http://{}", running.addr));
        let mut ws = client.connect_worker("w2", vec!["session".into()], None, 4, 4, true).await.unwrap();

        let t0 = Instant::now();
        client.post_action(&entity, "wake", json!({"n": 201})).await.unwrap();
        match timeout(Duration::from_secs(5), ws.recv()).await.unwrap().unwrap().unwrap() {
            ServerToWorker::Activate { entity_key, version, schema_version, hot_state, log_cursors, .. } => {
                let elapsed = t0.elapsed();
                assert_eq!(entity_key, entity);
                assert_eq!(version, 1);
                assert_eq!(schema_version, 2);
                assert_eq!(hot_state["turns"], json!(200));
                let wire = serde_json::to_vec(&hot_state).unwrap();
                assert!(wire.len() < 256, "cold wake hot_state must be tiny, got {}B", wire.len());
                assert_eq!(log_cursors["messages"], LogCursor { first_seq: 0, next_seq: 200 });
                assert!(elapsed < Duration::from_millis(250), "cold wake took {elapsed:?}");
            }
            other => panic!("expected Activate, got {other:?}"),
        }

        let page = client.read_log(&entity, "messages", 195, 10).await.unwrap();
        assert_eq!(page.entries.len(), 5);
        assert_eq!(page.entries[4].seq, 199);
        assert_eq!(client.get_blob(&blob_sha).await.unwrap(), Some(big_blob));

        drop(ws);
        running.stop().await;
    }

    let pg_url2 = pg_url.clone();
    let prefix2 = prefix.clone();
    let _ = tokio::task::spawn_blocking(move || {
        let mut pg = postgres::Client::connect(&pg_url2, postgres::NoTls).unwrap();
        for tbl in ["lease", "records", "checkpoint", "entities", "entity_logs", "blobs"] {
            let _ = pg.execute(&format!("DROP TABLE IF EXISTS {prefix2}_{tbl}"), &[]);
        }
    }).await;
}
