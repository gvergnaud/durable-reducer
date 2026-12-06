//! Pause instead of fail: an activation whose owner keeps failing is retried
//! with a backoff, then paused; nothing runs it until an admin resumes it,
//! and the turn then ends once.

use durable_engine::simstore::SimDb;
use durable_engine::*;
use serde_json::json;

const SEC: Millis = 1_000;

fn types() -> Vec<String> {
    vec!["session".to_string()]
}

fn open(db: &SimDb) -> Node<simstore::SimStore> {
    let cfg = Config {
        max_activation_failures: 3,
        retry_base_ms: SEC,
        ..Config::default()
    };
    Node::open(db.handle("n1", 1), cfg).unwrap()
}

#[test]
fn an_entity_out_of_retries_pauses_until_an_admin_resumes_it() {
    let db = SimDb::new(1);
    let mut node = open(&db);
    let e = EntityKey::new("session", "s1");
    node.send(0, &e, Action { ty: "turn".into(), payload: json!({}) }, None)
        .unwrap();

    // Three failed activations: retried after 1 s, then 2 s, then paused.
    let mut now = 0;
    for attempt in 1..=3u32 {
        let a = node
            .poll_hosted_activation(now, "w", &types())
            .unwrap()
            .unwrap_or_else(|| panic!("activation {attempt} at {now}"));
        node.fail_activation(now, &e, a.token, format!("boom {attempt}"))
            .unwrap();
        assert!(
            node.poll_hosted_activation(now, "w", &types()).unwrap().is_none(),
            "not before its backoff"
        );
        now += SEC << (attempt - 1);
        node.tick(now).unwrap();
    }
    let status = node.status(&e).unwrap().unwrap();
    let paused = status.paused.expect("paused after 3 failures");
    assert_eq!((paused.failures, paused.error.as_str()), (3, "boom 3"));
    // Paused across a restart; nothing runs it.
    drop(node);
    let mut node = open(&db);
    now += 3_600 * SEC;
    node.tick(now).unwrap();
    assert!(node.poll_hosted_activation(now, "w", &types()).unwrap().is_none());
    assert!(node.status(&e).unwrap().unwrap().paused.is_some());

    // An admin resumes it: it runs from its last commit and the turn ends once.
    node.resume(now, &e).unwrap();
    let a = node
        .poll_hosted_activation(now, "w", &types())
        .unwrap()
        .expect("activated again");
    assert_eq!(a.items.len(), 1, "the turn's message, once");
    node.commit(
        now,
        CommitRequest {
            entity: e.clone(),
            token: a.token,
            base_version: a.version,
            through_seq: a.through_seq,
            outcome: Outcome::default(),
            outcome_hash: "h".into(),
            state: None,
            state_patch: None,
            hosted: true,
            eager: None,
        },
    )
    .unwrap();
    node.release(&e, a.token).unwrap();
    let status = node.status(&e).unwrap().unwrap();
    assert_eq!((status.failures, status.paused, status.inbox_len), (0, None, 0));
    assert!(node.poll_hosted_activation(now, "w", &types()).unwrap().is_none());
}
