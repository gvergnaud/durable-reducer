//! Track 0: Partitioned Durable Kernel unit & deterministic simulation tests.

use durable_engine::disk::SimDisk;
use durable_engine::simstore::SimDb;
use durable_engine::*;
use serde_json::{json, Value as Json};

fn ek(id: &str) -> EntityKey {
    EntityKey::new("session", id)
}

fn empty_commit(entity: EntityKey, token: u64, ver: u64, through_seq: u64) -> V2CommitRequest {
    V2CommitRequest {
        entity,
        fence_token: token,
        expected_version: ver,
        through_seq: Some(through_seq),
        schema_version: 1,
        hot_ops: vec![],
        log_ops: vec![],
        effects: vec![],
        cancel_scopes: vec![],
        promises: vec![],
        timers: vec![],
        cancel_timers: vec![],
        replies: vec![],
        sends: vec![],
        pinned_build: None,
        active: Some(false),
        end: None,
    }
}

#[test]
fn hot_ops_all_variants_and_cbor_roundtrip() {
    let mut state = json!({});
    let ops = vec![
        HotOp::Set { path: vec!["status".into()], value: json!("running") },
        HotOp::Set { path: vec!["meta".into(), "model".into()], value: json!("mistral-large") },
        HotOp::Inc { path: vec!["stats".into(), "turns".into()], delta: 1.0 },
        HotOp::Inc { path: vec!["stats".into(), "turns".into()], delta: 4.0 },
        HotOp::Push { path: vec!["recent_tools".into()], value: json!("bash") },
        HotOp::Push { path: vec!["recent_tools".into()], value: json!("read_file") },
        HotOp::AppendStr { path: vec!["summary".into()], suffix: "hello ".into() },
        HotOp::AppendStr { path: vec!["summary".into()], suffix: "world".into() },
        HotOp::Set { path: vec!["temp".into()], value: json!(123) },
        HotOp::Del { path: vec!["temp".into()] },
    ];
    apply_hot_ops(&mut state, &ops).unwrap();

    assert_eq!(state["status"], json!("running"));
    assert_eq!(state["meta"]["model"], json!("mistral-large"));
    assert_eq!(state["stats"]["turns"], json!(5));
    assert_eq!(state["recent_tools"], json!(["bash", "read_file"]));
    assert_eq!(state["summary"], json!("hello world"));
    assert!(state.get("temp").is_none());

    let cbor = encode_cbor(&state).unwrap();
    let decoded: Json = decode_cbor(&cbor).unwrap();
    assert_eq!(decoded, state);
}

#[test]
fn partitioned_hot_logs_blobs_survive_wal_crash_restart() {
    let disk = SimDisk::new(42);
    let cfg = Config::default();

    let blob_sha = {
        let wal = Wal::new(disk.clone(), WalConfig::default());
        let mut node = Node::open(wal, cfg.clone()).unwrap();
        let (sha, sz) = node.put_blob(b"large-tool-output-payload").unwrap();
        assert_eq!(sz, 25);
        let (sha2, _) = node.put_blob(b"large-tool-output-payload").unwrap();
        assert_eq!(sha, sha2);

        node.send(100, &ek("s1"), Action { ty: "turn".into(), payload: json!({"n": 1}) }, None)
            .unwrap();
        let act = node
            .poll_v2_activation(101, "w1", &["session".into()], None)
            .unwrap()
            .expect("activated");
        assert_eq!(act.version, 0);

        let mut req1 = empty_commit(ek("s1"), act.fence_token, 0, act.through_seq);
        req1.schema_version = 2;
        req1.hot_ops = vec![
            HotOp::Set { path: vec!["phase".into()], value: json!("active") },
            HotOp::Inc { path: vec!["turn".into()], delta: 1.0 },
        ];
        req1.log_ops = vec![LogOp::Append {
            log: "messages".into(),
            entries: vec![
                json!({"role": "user", "text": "m0"}),
                json!({"role": "assistant", "text": "m1"}),
                json!({"role": "tool", "blob": sha}),
            ],
        }];
        let r1 = node.commit_v2(102, req1).unwrap();
        assert_eq!(r1.version, 1);
        assert_eq!(r1.log_cursors["messages"], LogCursor { first_seq: 0, next_seq: 3 });

        let mut req2 = empty_commit(ek("s1"), act.fence_token, 1, act.through_seq);
        req2.schema_version = 2;
        req2.hot_ops = vec![HotOp::Inc { path: vec!["turn".into()], delta: 1.0 }];
        req2.log_ops = vec![LogOp::TrimBefore { log: "messages".into(), before_seq: 1 }];
        let r2 = node.commit_v2(103, req2).unwrap();
        assert_eq!(r2.log_cursors["messages"], LogCursor { first_seq: 1, next_seq: 3 });
        sha
    };

    disk.crash();
    let wal = Wal::new(disk, WalConfig::default());
    let mut node = Node::open(wal, cfg).unwrap();

    let hot = node.hot_view(&ek("s1")).unwrap().expect("entity recovered");
    assert_eq!(hot.version, 2);
    assert_eq!(hot.schema_version, 2);
    assert_eq!(hot.hot_state["phase"], json!("active"));
    assert_eq!(hot.hot_state["turn"], json!(2));
    assert_eq!(hot.log_cursors["messages"], LogCursor { first_seq: 1, next_seq: 3 });

    let page = node.read_entity_log(&ek("s1"), "messages", 0, 100).unwrap();
    assert_eq!(page.first_seq, 1);
    assert_eq!(page.next_seq, 3);
    assert_eq!(page.entries.len(), 2);
    assert_eq!(page.entries[0].seq, 1);
    assert_eq!(page.entries[1].seq, 2);

    let blob = node.get_blob(&blob_sha).unwrap().expect("blob recovered");
    assert_eq!(blob, b"large-tool-output-payload");
}

#[test]
fn simstore_on_demand_eviction_and_failover_loads_only_hot_state() {
    let db = SimDb::new(7); db.set_by_entity(true);
    let cfg = Config { evict_idle_ms: Some(100), ..Default::default() };

    {
        let store = db.handle("n1", 10);
        let mut node = Node::open(store, cfg.clone()).unwrap();
        node.send(10, &ek("big"), Action { ty: "seed".into(), payload: json!({}) }, None)
            .unwrap();
        let act = node
            .poll_v2_activation(11, "w1", &["session".into()], None)
            .unwrap()
            .unwrap();
        let entries: Vec<Json> = (0..500)
            .map(|i| json!({"i": i, "body": "x".repeat(512)}))
            .collect();
        let mut req = empty_commit(ek("big"), act.fence_token, 0, act.through_seq);
        req.hot_ops = vec![HotOp::Set { path: vec!["turns".into()], value: json!(500) }];
        req.log_ops = vec![LogOp::Append { log: "messages".into(), entries }];
        node.commit_v2(12, req).unwrap();
        node.release(&ek("big"), act.fence_token).unwrap();
        node.tick(500).unwrap();
    }

    let store2 = db.handle("n2", 10);
    let mut node2 = Node::open(store2, cfg).unwrap();
    node2
        .send(600, &ek("big"), Action { ty: "ping".into(), payload: json!({}) }, None)
        .unwrap();
    let act2 = node2
        .poll_v2_activation(601, "w2", &["session".into()], None)
        .unwrap()
        .expect("cold wake activation");

    let hot_wire = serde_json::to_vec(&act2.hot_state).unwrap();
    assert!(hot_wire.len() < 128, "hot_state must be tiny, got {}B", hot_wire.len());
    assert_eq!(act2.hot_state["turns"], json!(500));
    assert_eq!(act2.log_cursors["messages"], LogCursor { first_seq: 0, next_seq: 500 });

    let tail = node2.read_entity_log(&ek("big"), "messages", 490, 20).unwrap();
    assert_eq!(tail.entries.len(), 10);
    assert_eq!(tail.entries[0].seq, 490);
    assert_eq!(tail.entries[9].seq, 499);
}

#[test]
fn cancel_scope_drops_late_effect_results_at_kernel() {
    let db = SimDb::new(99);
    let mut node = Node::open(db.handle("n1", 100), Config::default()).unwrap();

    node.send(10, &ek("c1"), Action { ty: "start".into(), payload: json!({}) }, None)
        .unwrap();
    let act = node
        .poll_v2_activation(11, "w1", &["session".into()], None)
        .unwrap()
        .unwrap();

    let mk_fx = |scope: &str, id: i32| V2EffectSpec {
        scope: Some(scope.into()),
        kind: "tool".into(),
        payload: json!({"id": id}),
        idempotency_key: Some(format!("k{id}")),
        on_ok: Some("tool_ok".into()),
        on_err: Some("tool_err".into()),
        retry: RetryPolicy::default(),
        timeout_ms: 30_000,
    };

    let mut req1 = empty_commit(ek("c1"), act.fence_token, 0, act.through_seq);
    req1.active = Some(true);
    req1.effects = vec![mk_fx("turn-1", 1), mk_fx("turn-1", 2), mk_fx("turn-2", 3)];
    assert_eq!(node.commit_v2(12, req1).unwrap().version, 1);

    let fx1 = node.poll_effect(13, "w1", &["session".into()]).unwrap().unwrap();
    let fx2 = node.poll_effect(13, "w1", &["session".into()]).unwrap().unwrap();
    let fx3 = node.poll_effect(13, "w1", &["session".into()]).unwrap().unwrap();
    assert_eq!(fx1.scope.as_deref(), Some("turn-1"));
    assert_eq!(fx2.scope.as_deref(), Some("turn-1"));
    assert_eq!(fx3.scope.as_deref(), Some("turn-2"));

    let mut req2 = empty_commit(ek("c1"), act.fence_token, 1, act.through_seq);
    req2.active = Some(true);
    req2.cancel_scopes = vec!["turn-1".into()];
    let r2 = node.commit_v2(14, req2).unwrap();
    assert_eq!(r2.cancelled_effects.len(), 2);

    // Late results from cancelled scope "turn-1" MUST be dropped!
    let accepted1 = node
        .complete_effect(15, &fx1.effect_id, fx1.attempt, EffectResult::Ok { output: json!({"late": 1}) })
        .unwrap();
    let accepted2 = node
        .complete_effect(15, &fx2.effect_id, fx2.attempt, EffectResult::Err { error: "late err".into(), retryable: false })
        .unwrap();
    assert!(!accepted1, "late ok from cancelled scope must be dropped");
    assert!(!accepted2, "late err from cancelled scope must be dropped");

    // Non-cancelled scope "turn-2" delivers normally!
    let accepted3 = node
        .complete_effect(16, &fx3.effect_id, fx3.attempt, EffectResult::Ok { output: json!({"ok": 3}) })
        .unwrap();
    assert!(accepted3);

    let batches = node.drain_worker_inboxes(17, "w1").unwrap();
    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0].2.len(), 1);
    assert_eq!(batches[0].2[0].action.ty, "tool_ok");
    assert_eq!(batches[0].2[0].action.payload, json!({"ok": 3}));
}

#[test]
fn promise_resolve_by_global_id_and_pinned_build_and_release_worker() {
    let db = SimDb::new(123);
    let mut node = Node::open(db.handle("n1", 100), Config::default()).unwrap();

    node.send(10, &ek("p1"), Action { ty: "go".into(), payload: json!({}) }, None)
        .unwrap();
    let act = node
        .poll_v2_activation(11, "w1", &["session".into()], Some("build-a"))
        .unwrap()
        .unwrap();

    let mut req = empty_commit(ek("p1"), act.fence_token, 0, act.through_seq);
    req.active = Some(true);
    req.pinned_build = Some(Some("build-a".into()));
    req.promises = vec![V2PromiseSpec::Full {
        id: Some("approval-42".into()),
        name: "approval".into(),
        scope: None,
        on_resolve: None,
        on_timeout: None,
        timeout_ms: None,
    }];
    node.commit_v2(12, req).unwrap();

    let view = node.hot_view(&ek("p1")).unwrap().unwrap();
    assert_eq!(view.pinned_build.as_deref(), Some("build-a"));

    let s1 = node
        .resolve_promise_by_id(13, "approval-42", json!({"approved": true}))
        .unwrap();
    let s2 = node
        .resolve_promise_by_id(14, "approval-42", json!({"approved": false}))
        .unwrap();
    assert!(!s1.duplicate);
    assert!(s2.duplicate);
    assert_eq!(s1.seq, s2.seq);

    let released = node.release_worker(15, "w1").unwrap();
    assert_eq!(released, vec![ek("p1")]);

    assert!(node
        .poll_v2_activation(16, "w-other", &["session".into()], Some("build-b"))
        .unwrap()
        .is_none());
    let re_act = node
        .poll_v2_activation(16, "w2", &["session".into()], Some("build-a"))
        .unwrap()
        .expect("build-a immediately picks up released entity");
    assert_eq!(re_act.entity_key, ek("p1"));
    assert_eq!(re_act.inbox.len(), 1);
    assert_eq!(re_act.inbox[0].action.payload["value"], json!({"approved": true}));
}
