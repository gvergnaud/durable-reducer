//! Idempotency by time (`Config::idempotency_retention_ms`, 24 h): a retried
//! send or Update within the retention gets its first answer, however busy
//! the entity was meanwhile; one older is a new request. Pruning uses the
//! records' time, so a replay keeps the same keys.

use durable_engine::simstore::SimDb;
use durable_engine::*;
use serde_json::json;

const HOUR: Millis = 3_600_000;

fn act(ty: &str) -> Action {
    Action {
        ty: ty.into(),
        payload: json!({}),
    }
}

fn open(db: &SimDb) -> Node<simstore::SimStore> {
    Node::open(db.handle("n1", 50), Config::default()).unwrap()
}

/// Run the entity's inbox: every Update gets `ok` back.
fn drain(node: &mut Node<simstore::SimStore>, now: Millis) {
    while let Some(a) = node.poll_activation(now, "w", &["acct".to_string()]).unwrap() {
        let update_results = a
            .items
            .iter()
            .filter_map(|i| i.update_id.clone())
            .map(|update_id| UpdateResult {
                update_id,
                outcome: UpdateOutcome::Ok {
                    result: json!({ "at": now }),
                },
            })
            .collect();
        let req = CommitRequest {
            entity: a.entity.clone(),
            token: a.token,
            base_version: a.version,
            through_seq: a.through_seq,
            outcome: Outcome {
                update_results,
                ..Outcome::default()
            },
            outcome_hash: "h".into(),
            state: None,
            state_patch: None,
            hosted: false,
            eager: None,
        };
        node.commit(now, req).unwrap();
    }
}

#[test]
fn a_retry_within_the_retention_gets_the_first_answer() {
    let db = SimDb::new(1);
    let mut node = open(&db);
    let e = EntityKey::new("acct", "a");
    let first = node.send(0, &e, act("pay"), Some("k1".into())).unwrap();
    node.update(0, &e, act("ask"), "u1".into()).unwrap();
    drain(&mut node, 0);
    let answer = node.update_status(&e, "u1").unwrap();
    // A busy hour: 5 000 other sends and Updates, then a restart.
    for i in 0..5_000u64 {
        let now = i * HOUR / 5_000;
        node.send(now, &e, act("pay"), Some(format!("other-{i}"))).unwrap();
        if i % 10 == 0 {
            node.update(now, &e, act("ask"), format!("other-u{i}")).unwrap();
        }
        if i % 100 == 0 {
            drain(&mut node, now);
        }
    }
    drain(&mut node, HOUR);
    drop(node);
    let mut node = open(&db);

    let again = node.send(HOUR, &e, act("pay"), Some("k1".into())).unwrap();
    assert!(again.duplicate);
    assert_eq!(again.seq, first.seq);
    let retried = node.update(HOUR, &e, act("ask"), "u1".into()).unwrap();
    assert_eq!(Some(retried), answer);

    // Past the retention: a new request each.
    let late = 25 * HOUR;
    let fresh = node.send(late, &e, act("pay"), Some("k1".into())).unwrap();
    assert!(!fresh.duplicate);
    assert!(fresh.seq > first.seq);
    let asked = node.update(late, &e, act("ask"), "u1".into()).unwrap();
    assert!(matches!(asked, UpdateReply::Pending { .. }), "{asked:?}");
    drain(&mut node, late);
    let done = node.update_status(&e, "u1").unwrap();
    assert_ne!(done, answer, "the new answer, not the old one");
    // The keys of the first hour are gone from memory.
    let kept = node.engine().d.entities[&e].dedup.len();
    assert!(kept <= 2, "{kept} keys kept");
}
