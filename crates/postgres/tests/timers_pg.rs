//! Long timers paged from a real Postgres: the scenario of the engine's
//! `tests/timers.rs` (timers up to three days out, the node restarted in the
//! middle, a new worker after it), with the store keeping every timer and the
//! node only a window of them. Then many timers at once: the node holds the
//! window, Postgres the rest, and all fire in order.
//!
//! Needs `DURABLE_PG_URL`; skipped without it.

#[path = "../../engine/tests/timers.rs"]
#[allow(dead_code)]
mod scenario;

use durable_engine::*;
use durable_postgres::{PgConfig, PgStore};
use serde_json::json;

fn config(prefix: &str, checkpoint_every: u64) -> Option<PgConfig> {
    let url = std::env::var("DURABLE_PG_URL").ok()?;
    let mut cfg = PgConfig::new(url);
    cfg.prefix = format!("t_{prefix}");
    cfg.checkpoint_every_records = checkpoint_every;
    PgStore::new(cfg.clone()).unwrap().reset().unwrap();
    Some(cfg)
}

fn pending(cfg: &PgConfig) -> usize {
    let first = TimerPos {
        fire_at: 0,
        entity: EntityKey::new("", ""),
        key: String::new(),
    };
    PgStore::new(cfg.clone())
        .unwrap()
        .timers_from(&first, usize::MAX)
        .unwrap()
        .len()
}

#[test]
fn three_day_timers_paged_from_postgres_survive_a_restart() {
    let Some(cfg) = config("timers_3d", 7) else {
        eprintln!("DURABLE_PG_URL not set: skipped");
        return;
    };
    scenario::three_days_with_a_restart(
        |_| PgStore::new(cfg.clone()).unwrap(),
        Some(4),
        || Some(pending(&cfg)),
    );
}

#[test]
fn many_pending_timers_live_in_postgres_and_fire_in_order() {
    let Some(cfg) = config("timers_many", 1_000) else {
        eprintln!("DURABLE_PG_URL not set: skipped");
        return;
    };
    const TIMERS: usize = 5_000;
    const WINDOW: usize = 50;
    let engine_cfg = Config {
        timer_window: Some(WINDOW),
        ..Config::default()
    };
    let mut node = Node::open(PgStore::new(cfg.clone()).unwrap(), engine_cfg.clone()).unwrap();
    let types = vec!["sleeper".to_string()];
    let wake = Action {
        ty: "wake".into(),
        payload: json!({}),
    };
    // Set in a scrambled order, so the window is pushed back again and again.
    for n in 0..TIMERS {
        let i = (n * 7_919) % TIMERS;
        let e = EntityKey::new("sleeper", &format!("s{i:05}"));
        node.send(0, &e, wake.clone(), None).unwrap();
        let a = node.poll_activation(0, "w1", &types).unwrap().unwrap();
        let outcome = Outcome {
            timers: vec![TimerSpec {
                key: "wake".into(),
                after_ms: 1_000 + i as Millis,
                action: wake.clone(),
            }],
            ..Outcome::default()
        };
        node.commit(0, scenario_commit(&a, outcome)).unwrap();
        assert!(node.engine().d.timers.len() <= WINDOW);
    }
    assert_eq!(pending(&cfg), TIMERS);
    // A restart in the middle of nothing: the window comes back from the checkpoint and the log.
    drop(node);
    let mut node = Node::open(PgStore::new(cfg.clone()).unwrap(), engine_cfg).unwrap();
    let mut fired = Vec::with_capacity(TIMERS);
    let mut now = 1_000;
    while fired.len() < TIMERS && now < 1_000 + TIMERS as Millis + 10 {
        loop {
            let before = node.core.applied();
            node.exec(|c| c.tick(now)).unwrap();
            if node.core.applied() == before {
                break;
            }
        }
        while let Some(a) = node.poll_activation(now, "w2", &types).unwrap() {
            fired.push((now, a.entity.id.clone()));
            node.commit(now, scenario_commit(&a, Outcome::default())).unwrap();
        }
        assert!(node.engine().d.timers.len() <= WINDOW);
        now += 1;
    }
    assert_eq!(fired.len(), TIMERS, "every timer fired");
    for (at, id) in &fired {
        let i: Millis = id[1..].parse().unwrap();
        assert_eq!(*at, 1_000 + i, "{id} fired at its time, not before, not after");
    }
    assert_eq!(pending(&cfg), 0);
}

fn scenario_commit(a: &Activation, outcome: Outcome) -> CommitRequest {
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
