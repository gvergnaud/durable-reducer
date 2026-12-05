//! The worker registry: a deployment is active while its workers poll,
//! inactive (with when it was last seen) once they stop, across a restart;
//! unknown while a fresh leader cannot tell yet; not found if never seen.

use durable_engine::simstore::SimDb;
use durable_engine::*;

const TTL: Millis = 1_000;

fn open(db: &SimDb) -> Node<simstore::SimStore> {
    let cfg = Config { lease_ttl_ms: TTL, ..Config::default() };
    Node::open(db.handle("n1", 1), cfg).unwrap()
}

#[test]
fn a_deployment_goes_inactive_when_its_workers_stop_polling() {
    let db = SimDb::new(1);
    let mut node = open(&db);
    let state = |node: &mut Node<simstore::SimStore>, now, d| node.liveness(now, d).unwrap();
    // A fresh leader cannot tell yet.
    assert_eq!(state(&mut node, 0, "agent-a").state, LivenessState::Unknown);
    node.worker_seen(10, "agent-a").unwrap();
    assert_eq!(state(&mut node, 20, "agent-a"), Liveness { state: LivenessState::Active, last_seen_ms: Some(10) });
    // Polls keep it active; it is recorded at most once a minute.
    for t in (100..70_000).step_by(500) {
        node.worker_seen(t, "agent-a").unwrap();
    }
    assert_eq!(state(&mut node, 70_000, "agent-a").state, LivenessState::Active);
    // The worker dies: inactive after three lease periods, with its last poll.
    let dead = state(&mut node, 69_600 + 3 * TTL + 1, "agent-a");
    assert_eq!(dead, Liveness { state: LivenessState::Inactive, last_seen_ms: Some(69_600) });
    assert_eq!(state(&mut node, 69_600 + 3 * TTL + 1, "agent-b").state, LivenessState::NotFound);

    // A restart: unknown for three lease periods, then inactive with the last
    // recorded poll (recorded once a minute: 60 100 here).
    drop(node);
    let mut node = open(&db);
    let t0 = 1_000_000;
    assert_eq!(state(&mut node, t0, "agent-a").state, LivenessState::Unknown);
    let later = state(&mut node, t0 + 3 * TTL, "agent-a");
    assert_eq!(later.state, LivenessState::Inactive);
    assert!(later.last_seen_ms.is_some_and(|t| (60_000..=69_600).contains(&t)), "{later:?}");
    assert_eq!(state(&mut node, t0 + 3 * TTL, "agent-b").state, LivenessState::NotFound);
    // It comes back.
    node.worker_seen(t0 + 4 * TTL, "agent-a").unwrap();
    assert_eq!(state(&mut node, t0 + 4 * TTL, "agent-a").state, LivenessState::Active);
}
