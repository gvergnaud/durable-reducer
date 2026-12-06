//! Build pinning: hosted entities go to the workers of their build. A turn
//! in flight stays on the build that started it (across a restart); an idle
//! entity follows the current build, or the ramp build for its share; a
//! build no worker runs does not make other builds' polls scan its entities.

use durable_engine::simstore::SimDb;
use durable_engine::*;
use serde_json::json;

fn types() -> Vec<String> {
    vec!["session".to_string()]
}

fn open(db: &SimDb) -> Node<simstore::SimStore> {
    Node::open(db.handle("n1", 1), Config::default()).unwrap()
}

fn key(i: usize) -> EntityKey {
    EntityKey::new("session", format!("s{i}"))
}

fn say(node: &mut Node<simstore::SimStore>, e: &EntityKey) {
    let a = Action { ty: "say".into(), payload: json!({}) };
    node.send(0, e, a, None).unwrap();
}

fn poll(node: &mut Node<simstore::SimStore>, build: &str) -> Option<Activation> {
    node.poll_hosted_activation_as(0, &format!("w-{build}"), &types(), Some(build)).unwrap()
}

/// Commit the activation's items with `active`, then let the entity go.
fn commit(node: &mut Node<simstore::SimStore>, a: &Activation, active: bool, pin: Option<bool>) {
    node.commit(
        0,
        CommitRequest {
            entity: a.entity.clone(),
            token: a.token,
            base_version: a.version,
            through_seq: a.through_seq,
            outcome: Outcome { active: Some(active), pin, ..Default::default() },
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
fn a_turn_in_flight_stays_on_its_build_across_a_restart_and_moves_when_idle() {
    let db = SimDb::new(1);
    let mut node = open(&db);
    let s = key(1);
    say(&mut node, &s);
    // Build A announces itself: it becomes current and takes the session.
    let a = poll(&mut node, "A").expect("A takes it");
    commit(&mut node, &a, true, None); // a turn in flight: pinned to A
    // B is newer: current now, but the session stays pinned to A, across a restart.
    assert!(poll(&mut node, "B").is_none(), "B does not take a turn pinned to A");
    drop(node);
    let mut node = open(&db);
    assert_eq!(node.engine().d.builds.current.as_deref(), Some("B"));
    assert!(poll(&mut node, "B").is_none(), "the pin survives a restart");
    let a = poll(&mut node, "A").expect("A resumes its turn");
    // The turn ends (idle): unpinned, it now goes to the current build.
    commit(&mut node, &a, false, None);
    say(&mut node, &s);
    assert!(poll(&mut node, "A").is_none(), "an idle session leaves the old build");
    let b = poll(&mut node, "B").expect("B takes the idle session");
    // `pin` overrides `active`: a handover commit unpins a running session.
    commit(&mut node, &b, true, Some(false));
    say(&mut node, &s);
    node.set_builds(Some("A".into()), None, vec![]).unwrap();
    assert!(poll(&mut node, "A").is_some(), "unpinned by pin=false: it follows a rollback to A");
}

#[test]
fn the_owner_hears_where_an_idle_session_should_move() {
    let db = SimDb::new(2);
    let mut node = open(&db);
    let s = key(1);
    say(&mut node, &s);
    let a = poll(&mut node, "A").unwrap();
    let batch = |node: &mut Node<simstore::SimStore>| {
        node.poll_inbox(0, &InboxPoll { entity: s.clone(), token: a.token, after_seq: a.through_seq })
            .unwrap()
    };
    assert_eq!(batch(&mut node).move_to, None, "on its target build");
    node.set_builds(Some("B".into()), None, vec![]).unwrap();
    assert_eq!(batch(&mut node).move_to.as_deref(), Some("B"), "B is current now");
}

#[test]
fn a_pinned_session_hears_where_to_move_at_its_next_safe_point() {
    let db = SimDb::new(4);
    let mut node = open(&db);
    let s = key(1);
    say(&mut node, &s);
    node.set_builds(Some("A".into()), None, vec![]).unwrap();
    let first = poll(&mut node, "A").unwrap();
    commit(&mut node, &first, true, None); // pinned to A, active: A takes it back at once
    let a = poll(&mut node, "A").expect("A takes its pinned session back");
    let batch = |node: &mut Node<simstore::SimStore>| {
        node.poll_inbox(0, &InboxPoll { entity: s.clone(), token: a.token, after_seq: a.through_seq })
            .unwrap()
    };
    assert_eq!(batch(&mut node).move_to, None, "pinned to its target build");
    node.set_builds(Some("B".into()), None, vec![]).unwrap();
    // Pinned to A, routed to B: the owner closes the run between turns and lets it go unpinned.
    assert_eq!(batch(&mut node).move_to.as_deref(), Some("B"));
    assert!(poll(&mut node, "B").is_none(), "the pin holds until the owner lets it go");
}

#[test]
fn a_ramp_sends_its_share_of_sessions_to_the_new_build() {
    let db = SimDb::new(3);
    let mut node = open(&db);
    let n = 1_000;
    for i in 0..n {
        say(&mut node, &key(i));
    }
    node.set_builds(Some("A".into()), Some(Ramp { build: "B".into(), percent: 20 }), vec![]).unwrap();
    let mut to_b = 0;
    while poll(&mut node, "B").is_some() {
        to_b += 1;
    }
    let mut to_a = 0;
    while poll(&mut node, "A").is_some() {
        to_a += 1;
    }
    assert_eq!(to_a + to_b, n, "every session goes to one build");
    assert!((150..=250).contains(&to_b), "about 20 % to the ramp build: {to_b}");
    // A worker with no build takes nothing once a current build is set.
    say(&mut node, &key(n));
    assert!(node.poll_hosted_activation(0, "w-none", &types()).unwrap().is_none());
}

#[test]
fn sessions_of_a_build_with_no_worker_leave_the_scan() {
    let db = SimDb::new(4);
    let mut node = open(&db);
    // B is known (it announced itself, and became current), then rolled
    // back: A is current again, and B's workers are left with nothing.
    assert!(poll(&mut node, "B").is_none());
    node.set_builds(Some("A".into()), None, vec![]).unwrap();
    for i in 0..500 {
        say(&mut node, &key(i));
    }
    assert_eq!(node.engine().gauges(0).ready, 500);
    // B polls: nothing for it, and A's sessions are parked out of the scan.
    assert!(poll(&mut node, "B").is_none());
    assert_eq!(node.engine().gauges(0).ready, 0, "parked, not scanned again");
    assert!(poll(&mut node, "B").is_none());
    // A's worker still takes them all.
    let mut taken = 0;
    while poll(&mut node, "A").is_some() {
        taken += 1;
    }
    assert_eq!(taken, 500);
    // Retiring a build unpins its sessions; a rollback re-routes the parked.
    say(&mut node, &key(500));
    assert!(poll(&mut node, "B").is_none());
    node.set_builds(Some("B".into()), None, vec!["A".into()]).unwrap();
    assert!(poll(&mut node, "B").is_some(), "routed to B once B is current");
}
