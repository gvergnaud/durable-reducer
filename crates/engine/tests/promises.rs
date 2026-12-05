//! Durable promises: a hosted entity's commit opens a promise by name; whoever
//! answers it (an approval, a webhook, an OAuth callback) resolves it once,
//! and its value enters the inbox as a `__promise__` item, in the same record.

use durable_engine::simstore::SimDb;
use durable_engine::*;
use serde_json::json;

fn types() -> Vec<String> {
    vec!["session".to_string()]
}

fn open(db: &SimDb) -> Node<simstore::SimStore> {
    Node::open(db.handle("n1", 1), Config::default()).unwrap()
}

fn key() -> EntityKey {
    EntityKey::new("session", "s1")
}

/// Take the session, commit its items opening `promises`, let it go idle.
fn open_promises(node: &mut Node<simstore::SimStore>, promises: &[&str]) {
    let a = node.poll_hosted_activation_as(0, "w", &types(), None).unwrap().expect("activation");
    node.commit(
        0,
        CommitRequest {
            entity: a.entity.clone(),
            token: a.token,
            base_version: a.version,
            through_seq: a.through_seq,
            outcome: Outcome {
                active: Some(false),
                promises: promises.iter().map(|p| p.to_string()).collect(),
                ..Default::default()
            },
            outcome_hash: String::new(),
            state: None,
            state_patch: None,
            hosted: true,
            eager: None,
        },
    )
    .unwrap();
    node.release(&a.entity, a.token).unwrap();
}

#[test]
fn a_promise_resolves_once_and_wakes_its_entity_across_a_restart() {
    let db = SimDb::new(1);
    let mut node = open(&db);
    let s = key();
    node.send(0, &s, Action { ty: "start".into(), payload: json!({}) }, None).unwrap();
    open_promises(&mut node, &["approval:a1"]);
    assert!(
        node.poll_hosted_activation_as(0, "w", &types(), None).unwrap().is_none(),
        "idle: nothing to run"
    );
    let unknown = node.resolve_promise(0, &s, "approval:nope", json!(1));
    assert!(matches!(unknown, Err(NodeError::Rejected(EngineError::NotFound(_)))), "{unknown:?}");

    let first = node.resolve_promise(0, &s, "approval:a1", json!({ "decision": "allow_once" })).unwrap();
    assert!(!first.duplicate);
    // A restart replays the record: the promise stays resolved, the item stays enqueued.
    drop(node);
    let mut node = open(&db);
    let again = node.resolve_promise(0, &s, "approval:a1", json!({ "decision": "deny" })).unwrap();
    assert_eq!((again.seq, again.duplicate), (first.seq, true), "resolved once: the first value wins");

    let a = node.poll_hosted_activation_as(0, "w", &types(), None).unwrap().expect("the resolution wakes it");
    let promised: Vec<_> = a.items.iter().filter(|i| i.action.ty == PROMISE_ACTION).collect();
    assert_eq!(promised.len(), 1);
    assert_eq!(
        promised[0].action.payload,
        json!({ "promise": "approval:a1", "value": { "decision": "allow_once" } })
    );
}
