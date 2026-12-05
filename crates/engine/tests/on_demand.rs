//! Entities on demand (`Config::evict_idle_ms`): idle entities leave memory
//! once their row is in the store, and come back before a command or a
//! timer needs them. The same scenario on a node that keeps everything in
//! memory ends in the same state.

use durable_engine::simstore::SimDb;
use durable_engine::*;
use serde_json::json;

const SEC: Millis = 1_000;

fn act(ty: &str) -> Action {
    Action {
        ty: ty.into(),
        payload: json!({}),
    }
}

fn key(i: usize) -> EntityKey {
    EntityKey::new("sleeper", &format!("s{i:03}"))
}

fn commit(a: &Activation, outcome: Outcome) -> CommitRequest {
    CommitRequest {
        entity: a.entity.clone(),
        token: a.token,
        base_version: a.version,
        through_seq: a.through_seq,
        outcome,
        outcome_hash: "h".into(),
        state: None,
        state_patch: None,
        hosted: false,
        eager: None,
    }
}

/// Runs every ready entity: a `sleep` sets a timer `after_ms` later; a
/// `wake` sends a note to the next sleeper and updates the entity's state.
fn run_ready<S: Store>(node: &mut Node<S>, now: Millis, n: usize) -> usize {
    let types = vec!["sleeper".to_string()];
    let mut ran = 0;
    while let Some(a) = node.poll_activation(now, "w1", &types).unwrap() {
        let i: usize = a.entity.id[1..].parse().unwrap();
        let kinds: Vec<String> = a.items.iter().map(|it| it.action.ty.clone()).collect();
        let mut outcome = Outcome::default();
        if kinds.iter().any(|k| k == "sleep") {
            outcome.timers.push(TimerSpec {
                key: format!("wake-{now}"),
                after_ms: 5 * SEC + (i as Millis % 7) * SEC,
                action: act("wake"),
            });
        }
        if kinds.iter().any(|k| k == "wake") {
            outcome.sends.push(SendSpec {
                to: key((i + 1) % n),
                action: act("note"),
            });
        }
        node.commit(now, commit(&a, outcome)).unwrap();
        ran += 1;
    }
    ran
}

struct Run {
    views: Vec<Option<EntityView>>,
    evicted_max: usize,
    loads: u64,
}

fn scenario(evict: bool) -> Run {
    let n = 300;
    let db = SimDb::new(7);
    db.set_by_entity(true);
    let open = || db.handle("n1", 8);
    let cfg = Config {
        evict_idle_ms: evict.then_some(2 * SEC),
        ..Config::default()
    };
    let mut node = Node::open(open(), cfg.clone()).unwrap();
    let mut evicted_max = 0;
    let mut now = 0;
    for i in 0..n {
        node.send(now, &key(i), act("sleep"), Some(format!("first-{i}")))
            .unwrap();
    }
    for step in 0..120 {
        now += SEC / 2;
        if step == 60 {
            // A restart halfway: memory is gone, the store has everything.
            drop(node);
            node = Node::open(open(), cfg.clone()).unwrap();
        }
        if step % 10 == 3 {
            // Clients write to sleepers, evicted or not; a retried send is
            // still a duplicate after its entity left memory.
            for i in (step..n).step_by(37) {
                node.send(now, &key(i), act("sleep"), Some(format!("k{step}-{i}")))
                    .unwrap();
                let again = node
                    .send(now, &key(i), act("sleep"), Some(format!("k{step}-{i}")))
                    .unwrap();
                assert!(again.duplicate);
            }
        }
        node.tick(now).unwrap();
        run_ready(&mut node, now, n);
        node.flush().unwrap();
        evicted_max = evicted_max.max(node.engine().evicted_count());
    }
    let views = (0..n).map(|i| node.entity_view(&key(i)).unwrap()).collect();
    Run {
        views,
        evicted_max,
        loads: db.stats().entity_loads,
    }
}

#[test]
fn evicted_entities_come_back_and_end_in_the_same_state() {
    let kept = scenario(false);
    let on_demand = scenario(true);
    assert_eq!(kept.evicted_max, 0);
    assert!(
        on_demand.evicted_max > 100,
        "most sleepers leave memory: {}",
        on_demand.evicted_max
    );
    assert!(on_demand.loads > 100, "loads: {}", on_demand.loads);
    for (a, b) in kept.views.iter().zip(&on_demand.views) {
        let (a, b) = (a.as_ref().unwrap(), b.as_ref().unwrap());
        assert_eq!(a.version, b.version, "{:?}", a.entity);
        assert_eq!(a.inbox, b.inbox, "{:?}", a.entity);
        assert_eq!(a.timers, b.timers, "{:?}", a.entity);
    }
}

#[test]
fn a_command_that_skips_the_load_is_refused() {
    let db = SimDb::new(3);
    db.set_by_entity(true);
    let cfg = Config {
        evict_idle_ms: Some(SEC),
        ..Config::default()
    };
    let mut node = Node::open(db.handle("n1", 1), cfg).unwrap();
    let e = key(1);
    node.send(0, &e, act("sleep"), None).unwrap();
    run_ready(&mut node, 0, 2);
    node.flush().unwrap();
    for now in [SEC, 3 * SEC, 5 * SEC] {
        node.tick(now).unwrap();
    }
    assert_eq!(node.engine().evicted_count(), 1);
    // The core alone (no load first) must not see the entity as new.
    let refused = node.core.send(6 * SEC, &e, act("sleep"), None).result;
    assert_eq!(refused, Err(NodeError::NotLoaded(vec![e.clone()])));
    // Through the node it is loaded first, and keeps its sequence.
    let reply = node.send(6 * SEC, &e, act("sleep"), None).unwrap();
    assert_eq!(reply.seq, 2);
}
