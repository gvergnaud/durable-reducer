//! Properties of the engine, each over 10 000 random cases (`PROP_CASES`),
//! seeded so a failing case replays (`PROP_SEED=<n>` runs that one):
//!
//! - idempotency: a send retried with its dedup key, or an update retried
//!   with its id, is answered with the first one's seq and enqueued once;
//! - timers: any sequence of arms, re-arms and cancels, with the index paged
//!   from the store through a small window or held whole in memory, fires
//!   each live timer once, never early, and none that was cancelled or
//!   replaced.
//!
//! Each property has a test that turns a mutant on (feature `mutants`) and
//! checks the property catches it.

use durable_engine::engine::mutants;
use durable_engine::simstore::SimDb;
use durable_engine::*;
use rand::{Rng, SeedableRng};
use rand_chacha::ChaCha8Rng;
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};

fn env(name: &str) -> Option<u64> {
    std::env::var(name).ok().and_then(|v| v.parse().ok())
}

/// Run `property` on every case seed; panics with the failing seed.
fn cases(property: fn(u64)) {
    let seeds: Vec<u64> = match env("PROP_SEED") {
        Some(seed) => vec![seed],
        None => (0..env("PROP_CASES").unwrap_or(10_000)).collect(),
    };
    for seed in seeds {
        if let Err(e) = std::panic::catch_unwind(|| property(seed)) {
            eprintln!("case {seed} failed; replay with PROP_SEED={seed}");
            std::panic::resume_unwind(e);
        }
    }
}

/// Whether some case of the first `n` fails with the mutant on.
fn caught(property: fn(u64), n: u64, mutant: impl Fn(bool)) -> Option<u64> {
    mutant(true);
    let hook = std::panic::take_hook();
    std::panic::set_hook(Box::new(|_| {}));
    let found = (0..n).find(|&seed| std::panic::catch_unwind(|| property(seed)).is_err());
    std::panic::set_hook(hook);
    mutant(false);
    found
}

fn act(ty: &str, payload: serde_json::Value) -> Action {
    Action {
        ty: ty.into(),
        payload,
    }
}

// --- idempotency ---------------------------------------------------------------

fn run(engine: &mut Engine, plan: Result<engine::Plan<impl Sized>, EngineError>) {
    for record in &plan.expect("a valid request").records {
        engine.apply(record);
    }
}

fn idempotency(seed: u64) {
    let mut rng = ChaCha8Rng::seed_from_u64(seed);
    let mut engine = Engine::new(Durable::default(), Config::default());
    let entities = rng.gen_range(1..=3);
    // dedup key or update id -> (entity, seq of its first answer)
    let mut first: BTreeMap<String, (EntityKey, u64)> = BTreeMap::new();
    for _ in 0..rng.gen_range(1..60) {
        let entity = EntityKey::new("e", format!("{}", rng.gen_range(0..entities)));
        let id = format!("k{}", rng.gen_range(0..12));
        let send = rng.gen_bool(0.7);
        let id = if send { id } else { format!("u{id}") };
        let seen_before = first.contains_key(&id);
        // A retry goes to the same entity as the first try.
        let entity = first.get(&id).map_or(entity, |(e, _)| e.clone());
        let seq = if send {
            let plan = engine.decide_send(0, &entity, act("go", json!({ "id": id })), Some(id.clone()));
            let reply = plan.as_ref().expect("a send").reply.clone();
            run(&mut engine, plan);
            assert_eq!(reply.duplicate, seen_before, "{id}: a retry is answered as a duplicate");
            reply.seq
        } else {
            let plan = engine.decide_update(0, &entity, act("ask", json!({ "id": id })), id.clone());
            let reply = plan.as_ref().expect("an update").reply.clone();
            run(&mut engine, plan);
            match reply {
                UpdateReply::Pending { seq, .. } => seq,
                other => panic!("an update nobody answered is pending: {other:?}"),
            }
        };
        let (_, first_seq) = first.entry(id.clone()).or_insert((entity, seq));
        assert_eq!(seq, *first_seq, "{id}: a retry is answered with the first seq");
    }
    // Each id is enqueued once.
    let mut enqueued: BTreeSet<String> = BTreeSet::new();
    for e in engine.d.entities.values() {
        for item in &e.inbox {
            let id = item.action.payload["id"].as_str().unwrap().to_string();
            assert!(enqueued.insert(id.clone()), "{id} enqueued twice");
        }
    }
    assert_eq!(enqueued.len(), first.len(), "every id enqueued");
}

#[test]
fn a_retried_send_or_update_is_enqueued_once() {
    cases(idempotency);
}

#[test]
fn the_idempotency_property_catches_a_send_that_ignores_its_dedup_key() {
    let found = caught(idempotency, 100, |on| mutants::SKIP_SEND_DEDUP.with(|m| m.set(on)));
    assert!(found.is_some(), "100 cases missed it");
}

// --- timers ----------------------------------------------------------------------

const TYPES: &[&str] = &["t"];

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

/// Fire what is due and let a worker take every ready entity: wakes go to
/// `fired`, and each entity's next arms and cancels (from `plans`) commit.
fn settle(
    node: &mut Node<simstore::SimStore>,
    now: Millis,
    plans: &mut BTreeMap<EntityKey, Vec<(String, Option<Millis>)>>,
    live: &mut BTreeMap<(EntityKey, String), Millis>,
) {
    loop {
        let before = node.core.applied();
        node.exec(|c| c.tick(now)).unwrap();
        let due = node.engine().next_due().is_some_and(|at| at <= now);
        if !due || node.core.applied() == before {
            break;
        }
    }
    let types: Vec<String> = TYPES.iter().map(|t| t.to_string()).collect();
    while let Some(a) = node.poll_activation(now, "w", &types).unwrap() {
        for item in &a.items {
            if let Source::Timer { key } = &item.source {
                let due = live
                    .remove(&(a.entity.clone(), key.clone()))
                    .unwrap_or_else(|| panic!("{} {key}: fired, but not armed (cancelled, replaced or fired)", a.entity));
                assert!(now >= due, "{} {key}: fired at {now}, due at {due}", a.entity);
            }
        }
        let mut outcome = Outcome::default();
        for (key, after) in plans.remove(&a.entity).unwrap_or_default() {
            match after {
                Some(after) => {
                    outcome.timers.retain(|t| t.key != key);
                    outcome.timers.push(TimerSpec {
                        key: key.clone(),
                        after_ms: after,
                        action: act("wake", json!({})),
                    });
                    live.insert((a.entity.clone(), key), now + after);
                }
                None => {
                    outcome.timers.retain(|t| t.key != key);
                    outcome.cancel_timers.push(key.clone());
                    live.remove(&(a.entity.clone(), key));
                }
            }
        }
        node.commit(now, commit(&a, outcome)).unwrap();
    }
}

fn timers(seed: u64) {
    let mut rng = ChaCha8Rng::seed_from_u64(seed);
    let window = if rng.gen_bool(0.5) { Some(rng.gen_range(1..6)) } else { None };
    let cfg = Config {
        timer_window: window,
        ..Config::default()
    };
    let db = SimDb::new(seed);
    let mut node = Node::open(db.handle("n", rng.gen_range(3..50)), cfg.clone()).unwrap();
    let mut live: BTreeMap<(EntityKey, String), Millis> = BTreeMap::new();
    let mut now: Millis = 0;
    for _ in 0..rng.gen_range(1..25) {
        // An entity arms, re-arms or cancels a few of its timers.
        let entity = EntityKey::new("t", format!("{}", rng.gen_range(0..4)));
        let mut plan = Vec::new();
        for _ in 0..rng.gen_range(1..4) {
            let key = format!("k{}", rng.gen_range(0..3));
            plan.push((key, rng.gen_bool(0.75).then(|| rng.gen_range(0..2_000))));
        }
        node.send(now, &entity, act("go", json!({})), None).unwrap();
        let mut plans = BTreeMap::from([(entity, plan)]);
        settle(&mut node, now, &mut plans, &mut live);
        now += rng.gen_range(0..700);
        if rng.gen_bool(0.1) {
            // A restart: memory gone, the store keeps the timers.
            drop(node);
            node = Node::open(db.handle("n", 7), cfg.clone()).unwrap();
        }
        settle(&mut node, now, &mut BTreeMap::new(), &mut live);
    }
    now += 2_000;
    settle(&mut node, now, &mut BTreeMap::new(), &mut live);
    assert!(live.is_empty(), "armed but never fired: {live:?}");
}

#[test]
fn any_arm_and_cancel_sequence_fires_each_live_timer_once_never_early() {
    cases(timers);
}

#[test]
fn the_timer_property_catches_a_timer_that_fires_early() {
    let found = caught(timers, 100, |on| mutants::EARLY_TIMERS_MS.with(|m| m.set(if on { 300 } else { 0 })));
    assert!(found.is_some(), "100 cases missed it");
}
