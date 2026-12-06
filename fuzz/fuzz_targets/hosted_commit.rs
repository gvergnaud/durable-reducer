//! Any commit request body, decoded as the server decodes it, against an
//! entity with a live hosted lease: the engine accepts it or refuses it with a
//! typed error, never panics; an accepted one applies and recovers the same.
#![no_main]

use durable_engine::*;
use libfuzzer_sys::fuzz_target;
use serde_json::json;

fuzz_target!(|data: &[u8]| {
    let Ok(mut req) = serde_json::from_slice::<CommitRequest>(data) else {
        return;
    };
    let mut engine = Engine::new(Durable::default(), Config::default());
    let mut records = Vec::new();
    let key = EntityKey::new("s", "1");
    let action = Action { ty: "go".into(), payload: json!({}) };
    let plan = engine.decide_send(0, &key, action, None).unwrap();
    for r in &plan.records {
        engine.apply(r);
    }
    records.extend(plan.records);
    let act = engine.poll_hosted_activation(0, "w", &["s".into()]).unwrap();
    // Aim most requests at the live lease, so they reach past the first checks.
    if req.token % 4 != 0 {
        req.entity = act.entity.clone();
        req.token = act.token;
    }
    if let Ok(plan) = engine.decide_commit(1, req) {
        for r in &plan.records {
            engine.apply(r);
        }
        records.extend(plan.records);
        let mut again = Engine::new(Durable::default(), Config::default());
        for r in &records {
            again.apply(r);
        }
        assert_eq!(
            serde_json::to_value(&again.d).unwrap(),
            serde_json::to_value(&engine.d).unwrap(),
            "replaying the records recovers the same state"
        );
    }
});
