//! Entity TTL and deletion: an ended entity is deleted once its retention
//! runs out (an `Expired` record, so replays agree), and an admin can delete
//! one now. Nothing is left: no row, no event, no timer, no effect.

use durable_engine::simstore::SimDb;
use durable_engine::*;
use serde_json::json;

const SEC: Millis = 1_000;
const RETENTION: Millis = 60 * SEC;

fn act(ty: &str) -> Action {
    Action {
        ty: ty.into(),
        payload: json!({}),
    }
}

fn open(db: &SimDb) -> Node<simstore::SimStore> {
    let cfg = Config {
        ended_retention_ms: Some(RETENTION),
        ..Config::default()
    };
    Node::open(db.handle("n1", 1), cfg).unwrap()
}

/// The entity runs once: it publishes an event and sets a timer an hour out.
fn run_once(node: &mut Node<simstore::SimStore>, e: &EntityKey, now: Millis) {
    node.send(now, e, act("go"), None).unwrap();
    let a = node
        .poll_hosted_activation(now, "w", &[e.ty.clone()])
        .unwrap()
        .expect("activation");
    let outcome = Outcome {
        events: vec![json!({ "said": "hi" })],
        timers: vec![TimerSpec {
            key: "later".into(),
            after_ms: 3_600 * SEC,
            action: act("later"),
        }],
        ..Outcome::default()
    };
    node.commit(
        now,
        CommitRequest {
            entity: e.clone(),
            token: a.token,
            base_version: a.version,
            through_seq: a.through_seq,
            outcome,
            outcome_hash: "h".into(),
            state: None,
            state_patch: None,
            hosted: true,
            eager: None,
        },
    )
    .unwrap();
    node.release(e, a.token).unwrap();
}

#[test]
fn an_ended_entity_is_deleted_after_its_retention() {
    let db = SimDb::new(1);
    db.set_by_entity(true);
    let mut node = open(&db);
    let e = EntityKey::new("job", "j1");
    run_once(&mut node, &e, 0);
    node.terminate(SEC, &e, "done".into()).unwrap();
    node.flush().unwrap();
    assert!(db.has_entity_row(&e));
    assert_eq!(node.read_events(&e, 0, false, 10).unwrap().events.len(), 1);

    // Kept for the retention, across a restart.
    node.tick(SEC + RETENTION - 1).unwrap();
    assert!(node.status(&e).unwrap().is_some());
    drop(node);
    let mut node = open(&db);
    node.tick(SEC + RETENTION).unwrap();
    node.flush().unwrap();

    assert!(node.status(&e).unwrap().is_none());
    assert!(node.entity_view(&e).unwrap().is_none());
    assert!(!db.has_entity_row(&e), "the row is gone");
    assert_eq!(db.pending_timers(), 0, "no timer is left");
    assert!(node.engine().d.timers.is_empty());
    // A replay from the store agrees.
    drop(node);
    let mut node = open(&db);
    assert!(node.status(&e).unwrap().is_none());
    // The key can start over.
    assert_eq!(node.send(2 * RETENTION, &e, act("go"), None).unwrap().seq, 1);
}

#[test]
fn an_admin_deletes_a_running_entity_now() {
    let db = SimDb::new(2);
    db.set_by_entity(true);
    let mut node = open(&db);
    let e = EntityKey::new("job", "j2");
    run_once(&mut node, &e, 0);
    node.flush().unwrap();
    node.send(SEC, &e, act("pending"), None).unwrap();
    node.delete(2 * SEC, &e, "gdpr".into()).unwrap();
    node.flush().unwrap();
    assert!(node.status(&e).unwrap().is_none());
    assert!(!db.has_entity_row(&e));
    assert_eq!(db.pending_timers(), 0);
    assert!(node
        .poll_hosted_activation(3 * SEC, "w", &["job".to_string()])
        .unwrap()
        .is_none());
    let missing = node.delete(3 * SEC, &e, "again".into());
    assert!(matches!(
        missing,
        Err(NodeError::Rejected(EngineError::NotFound(_)))
    ));
}
