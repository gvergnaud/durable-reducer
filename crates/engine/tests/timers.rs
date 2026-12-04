//! Long timers, on a simulated clock: timers set for up to three days fire
//! once each, never early, after the node restarts in the middle and on a
//! worker that never saw them set. With paged timers (`timer_window`), the
//! node holds at most the window in memory and the store holds the rest.
//!
//! The same scenario runs on the simulated database here, and on Postgres in
//! `durable-postgres`'s tests.

use durable_engine::simstore::SimDb;
use durable_engine::*;
use serde_json::json;
use std::collections::BTreeMap;

const HOUR: Millis = 3_600_000;
const DAY: Millis = 24 * HOUR;

fn act(ty: &str) -> Action {
    Action {
        ty: ty.into(),
        payload: json!({}),
    }
}

fn sleeper(i: usize) -> EntityKey {
    EntityKey::new("sleeper", &format!("s{i:02}"))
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

fn sleep_for(after_ms: Millis) -> Outcome {
    Outcome {
        timers: vec![TimerSpec {
            key: "wake".into(),
            after_ms,
            action: act("wake"),
        }],
        ..Outcome::default()
    }
}

/// Sets each sleeper's timer: entity `i` asks to wake `after(i)` after `now`.
fn put_to_sleep<S: Store>(
    node: &mut Node<S>,
    now: Millis,
    worker: &str,
    sleepers: impl Iterator<Item = usize>,
    after: impl Fn(usize) -> Millis,
    planned: &mut BTreeMap<EntityKey, Millis>,
) {
    let types = vec!["sleeper".to_string()];
    for i in sleepers {
        let e = sleeper(i);
        node.send(now, &e, act("sleep"), None).unwrap();
        let a = node
            .poll_activation(now, worker, &types)
            .unwrap()
            .expect("the sleeper's activation");
        assert_eq!(a.entity, e);
        node.commit(now, commit(&a, sleep_for(after(i)))).unwrap();
        planned.insert(e, now + after(i));
    }
}

/// Fires what is due at `now` and runs every woken sleeper on `worker`: its
/// wake time is recorded, once.
fn wake_due<S: Store>(
    node: &mut Node<S>,
    now: Millis,
    worker: &str,
    woke: &mut BTreeMap<EntityKey, Vec<(Millis, String)>>,
) {
    let types = vec!["sleeper".to_string()];
    // As the server's tick loop does: tick again while something is due (a
    // page of timers brought in by the last flush may be due already).
    loop {
        let before = node.core.applied();
        node.exec(|c| c.tick(now)).unwrap();
        let due = node.engine().next_due().is_some_and(|at| at <= now);
        if !due || node.core.applied() == before {
            break;
        }
    }
    while let Some(a) = node.poll_activation(now, worker, &types).unwrap() {
        for item in &a.items {
            assert_eq!(item.action.ty, "wake");
            assert_eq!(item.source, Source::Timer { key: "wake".into() });
            woke.entry(a.entity.clone())
                .or_default()
                .push((now, worker.to_string()));
        }
        node.commit(now, commit(&a, Outcome::default())).unwrap();
    }
}

/// 40 sleepers set timers up to three days out; the node restarts after a
/// day and a half, and a new worker takes over. Sleepers set more timers
/// after the restart, earlier and later than the ones in memory.
pub fn three_days_with_a_restart<S: Store>(
    open: impl Fn(&str) -> S,
    window: Option<usize>,
    pending_in_store: impl Fn() -> Option<usize>,
) {
    let cfg = Config {
        timer_window: window,
        ..Config::default()
    };
    let step = HOUR / 4;
    let mut planned = BTreeMap::new();
    let mut woke: BTreeMap<EntityKey, Vec<(Millis, String)>> = BTreeMap::new();
    let in_memory = |node: &Node<S>| node.engine().d.timers.len();

    let mut node = Node::open(open("n1"), cfg.clone()).unwrap();
    // Sleeper 0 sleeps exactly three days; the others spread over them.
    let after = |i: usize| if i == 0 { 3 * DAY } else { (i as Millis * 7919) % (72 * HOUR) + i as Millis * 60_000 };
    put_to_sleep(&mut node, 0, "w1", 0..40, after, &mut planned);
    if let Some(window) = window {
        assert!(in_memory(&node) <= window, "only the window is in memory");
        assert_eq!(pending_in_store(), Some(40), "the store keeps every timer");
    }

    let mut now = 0;
    while now < 36 * HOUR {
        now += step;
        wake_due(&mut node, now, "w1", &mut woke);
        if let Some(window) = window {
            assert!(in_memory(&node) <= window);
        }
    }
    // The server stops (its memory is gone) and a new worker comes up.
    drop(node);
    let mut node = Node::open(open("n1"), cfg.clone()).unwrap();
    // New sleepers, some due before the timers in memory, some after.
    put_to_sleep(&mut node, now, "w2", 40..50, |i| (i as Millis - 39) * 2 * HOUR, &mut planned);
    while now < 3 * DAY + 2 * step {
        now += step;
        wake_due(&mut node, now, "w2", &mut woke);
        if let Some(window) = window {
            assert!(in_memory(&node) <= window);
        }
    }

    assert_eq!(woke.len(), planned.len(), "every sleeper woke");
    for (e, wakes) in &woke {
        assert_eq!(wakes.len(), 1, "{e:?} woke once");
        let (at, _) = wakes[0];
        let due = planned[e];
        assert!(at >= due, "{e:?} woke at {at}, before {due}");
        assert!(at < due + step, "{e:?} woke at {at}, late for {due}");
    }
    let (at, worker) = &woke[&sleeper(0)][0];
    assert!(*at >= 3 * DAY);
    assert_eq!(worker, "w2", "the three-day sleeper wakes on the worker that came up after the restart");
    assert!(node.engine().is_quiescent());
    assert_eq!(in_memory(&node), 0);
    if window.is_some() {
        assert_eq!(pending_in_store(), Some(0));
    }
}

#[test]
fn three_day_timers_survive_a_restart_all_in_memory() {
    let db = SimDb::new(1);
    three_days_with_a_restart(|node| db.handle(node, 1_000), None, || None);
}

#[test]
fn three_day_timers_survive_a_restart_paged_from_the_store() {
    let db = SimDb::new(2);
    three_days_with_a_restart(|node| db.handle(node, 1_000), Some(4), || Some(db.pending_timers()));
}

#[test]
fn paged_timers_survive_a_restart_from_a_checkpoint() {
    // A checkpoint every few records: the restart recovers the window and its
    // boundary from the image, not by replaying every record.
    let db = SimDb::new(3);
    three_days_with_a_restart(|node| db.handle(node, 7), Some(3), || Some(db.pending_timers()));
}

#[test]
fn a_window_needs_a_store_that_pages_timers() {
    let disk = durable_engine::disk::SimDisk::new(1);
    let wal = Wal::new(disk, WalConfig::default());
    let cfg = Config {
        timer_window: Some(4),
        ..Config::default()
    };
    let err = Node::open(wal, cfg).err().expect("refused");
    assert!(err.to_string().contains("pages timers"), "{err}");
}
