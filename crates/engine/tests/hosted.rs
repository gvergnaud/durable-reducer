//! Hosted entities, on the functional core alone: an owner keeps its lease,
//! commits by itself (no item consumed), answers updates when it decides,
//! appends to the entity's event log, and ends the entity. Each case is
//! pinned by name; recovery is the same `apply` over the records.

use durable_engine::*;
use serde_json::json;

struct Core {
    engine: Engine,
    records: Vec<Record>,
}

impl Core {
    fn new() -> Self {
        Self {
            engine: Engine::new(Durable::default(), Config::default()),
            records: vec![],
        }
    }

    fn run<R>(&mut self, plan: Result<engine::Plan<R>, EngineError>) -> Result<R, EngineError> {
        let plan = plan?;
        for r in &plan.records {
            self.engine.apply(r);
        }
        self.records.extend(plan.records);
        Ok(plan.reply)
    }

    /// A restart: the durable state is the fold of the records, and the
    /// volatile parts (leases, ephemeral events) are gone.
    fn restart(&self) -> Core {
        let mut engine = Engine::new(Durable::default(), Config::default());
        for r in &self.records {
            engine.apply(r);
        }
        Core {
            engine,
            records: self.records.clone(),
        }
    }
}

fn session() -> EntityKey {
    EntityKey::new("session", "s1")
}

fn act(ty: &str) -> Action {
    Action {
        ty: ty.into(),
        payload: json!({}),
    }
}

fn commit(
    act: &Activation,
    base: u64,
    through: u64,
    outcome: Outcome,
    state: Option<serde_json::Value>,
) -> CommitRequest {
    CommitRequest {
        entity: act.entity.clone(),
        token: act.token,
        base_version: base,
        through_seq: through,
        outcome,
        outcome_hash: String::new(),
        state: state.map(|state| StateBlob { schema: 1, state }),
        state_patch: None,
        hosted: true,
        eager: None,
    }
}

fn patched(act: &Activation, base: u64, ops: serde_json::Value) -> CommitRequest {
    CommitRequest {
        state: None,
        state_patch: Some(StatePatch {
            schema: 1,
            ops: serde_json::from_value(ops).unwrap(),
        }),
        ..commit(act, base, act.through_seq, Outcome::default(), None)
    }
}

#[test]
fn a_splice_changes_part_of_a_long_string_by_characters() {
    let (mut core, a) = start_core();
    let plan = core.engine.decide_commit(
        1,
        commit(
            &a,
            0,
            a.through_seq,
            Outcome::default(),
            Some(json!({"checkpoint": "{\"messages\":[\"héllo\"]}"})),
        ),
    );
    core.run(plan).unwrap();
    // Insert before the closing `]}`, after a two-byte character: counted in characters.
    let plan = core.engine.decide_commit(
        2,
        patched(
            &a,
            1,
            json!([{"op": "splice", "path": ["checkpoint"], "at": 20, "delete": 0, "insert": ",\"wörld\""}]),
        ),
    );
    assert_eq!(core.run(plan).unwrap().version, 2);
    let expected = json!({"checkpoint": "{\"messages\":[\"héllo\",\"wörld\"]}"});
    let stored = |core: &Core| core.engine.entity_view(&session()).unwrap().snapshot.unwrap();
    assert_eq!(stored(&core).state, expected);
    assert_eq!(stored(&core.restart()).state, expected);
    // A splice past the end is refused and records nothing.
    let plan = core.engine.decide_commit(
        3,
        patched(
            &a,
            2,
            json!([{"op": "splice", "path": ["checkpoint"], "at": 40, "delete": 1, "insert": ""}]),
        ),
    );
    assert!(core.run(plan).is_err());
    assert_eq!(stored(&core).state, expected);
}

#[test]
fn a_splice_inserts_and_removes_items_anywhere_in_an_array() {
    let (mut core, a) = start_core();
    let plan = core.engine.decide_commit(
        1,
        commit(&a, 0, a.through_seq, Outcome::default(), Some(json!({"pending": ["a", "b", "c"]}))),
    );
    core.run(plan).unwrap();
    // The first item leaves, one comes in after the second: only those travel.
    let plan = core.engine.decide_commit(
        2,
        patched(
            &a,
            1,
            json!([
                {"op": "splice", "path": ["pending"], "at": 0, "delete": 1, "insert": []},
                {"op": "splice", "path": ["pending"], "at": 1, "delete": 0, "insert": [{"x": 1}]},
            ]),
        ),
    );
    assert_eq!(core.run(plan).unwrap().version, 2);
    let expected = json!({"pending": ["b", {"x": 1}, "c"]});
    let stored = |core: &Core| core.engine.entity_view(&session()).unwrap().snapshot.unwrap();
    assert_eq!(stored(&core).state, expected);
    assert_eq!(stored(&core.restart()).state, expected);
    // Past the end, or items into a string, is refused and records nothing.
    for op in [
        json!({"op": "splice", "path": ["pending"], "at": 2, "delete": 2, "insert": []}),
        json!({"op": "splice", "path": ["pending"], "at": 0, "delete": 0, "insert": "text"}),
    ] {
        let plan = core.engine.decide_commit(3, patched(&a, 2, json!([op])));
        assert!(core.run(plan).is_err());
        assert_eq!(stored(&core).state, expected);
    }
}

#[test]
fn a_state_patch_changes_the_stored_state_and_survives_a_restart() {
    let (mut core, a) = start_core();
    let plan = core.engine.decide_commit(
        1,
        commit(
            &a,
            0,
            a.through_seq,
            Outcome::default(),
            Some(json!({"history": [1], "turn": "a", "gone": true})),
        ),
    );
    core.run(plan).unwrap();
    // Only the change is recorded: two more items, a new value, a removed key.
    let plan = core.engine.decide_commit(
        2,
        patched(
            &a,
            1,
            json!([
                {"op": "append", "path": ["history"], "values": [2, 3]},
                {"op": "set", "path": ["turn"], "value": "b"},
                {"op": "remove", "path": ["gone"]},
            ]),
        ),
    );
    assert_eq!(core.run(plan).unwrap().version, 2);
    let Record::Committed { snapshot, patch, .. } = core.records.last().unwrap() else {
        panic!("a commit record");
    };
    assert!(snapshot.is_none() && patch.is_some(), "the record holds the change");
    let expected = json!({"history": [1, 2, 3], "turn": "b"});
    let stored = |core: &Core| core.engine.entity_view(&session()).unwrap().snapshot.unwrap();
    assert_eq!((stored(&core).version, stored(&core).state), (2, expected.clone()));
    let restarted = core.restart();
    assert_eq!(stored(&restarted).state, expected);
}

#[test]
fn a_state_patch_that_does_not_apply_is_refused_and_records_nothing() {
    let (mut core, a) = start_core();
    let plan = core.engine.decide_commit(
        1,
        patched(&a, 0, json!([{"op": "set", "path": ["n"], "value": 1}])),
    );
    assert!(matches!(core.run(plan), Err(EngineError::Invalid(_))), "no stored state yet");
    let plan = core.engine.decide_commit(
        1,
        commit(&a, 0, a.through_seq, Outcome::default(), Some(json!({"n": 1}))),
    );
    core.run(plan).unwrap();
    let records = core.records.len();
    let plan = core.engine.decide_commit(
        2,
        patched(&a, 1, json!([{"op": "append", "path": ["n"], "values": [2]}])),
    );
    assert!(matches!(core.run(plan), Err(EngineError::Invalid(_))), "n is no array");
    assert_eq!(core.records.len(), records);
    assert_eq!(core.engine.status(&session()).unwrap().version, 1);
}

/// The state limit holds for a patched commit, read from its size change, as for a whole state: after
/// commits that leave the state just under the limit, the one that would pass it is refused and records
/// nothing; a patch whose operations reach what an earlier one changed is checked on a copy.
#[test]
fn a_patch_that_would_pass_the_state_limit_is_refused() {
    let limit = 200;
    let mut core = Core {
        engine: Engine::new(Durable::default(), Config { max_state_bytes: limit, ..Config::default() }),
        records: vec![],
    };
    let plan = core.engine.decide_send(0, &session(), act("start"), Some("start".into()));
    core.run(plan).unwrap();
    let a = core.engine.poll_hosted_activation(0, "w1", &["session".into()]).expect("activation");
    let plan = core.engine.decide_commit(1, commit(&a, 0, a.through_seq, Outcome::default(), Some(json!({"log": []}))));
    core.run(plan).unwrap();
    let stored = |core: &Core| serde_json::to_vec(&core.engine.entity_view(&session()).unwrap().snapshot.unwrap().state).unwrap().len();
    let mut version = 1;
    let item = json!("x".repeat(40));
    while stored(&core) + 43 <= limit {
        let plan = core.engine.decide_commit(version + 1, patched(&a, version, json!([{"op": "append", "path": ["log"], "values": [item]}])));
        version = core.run(plan).unwrap().version;
    }
    let records = core.records.len();
    let plan = core.engine.decide_commit(version + 1, patched(&a, version, json!([{"op": "append", "path": ["log"], "values": [item]}])));
    assert!(matches!(core.run(plan), Err(EngineError::TooLarge(_))), "one more item passes the limit");
    // Set a key, then append to it: the second reaches what the first changed.
    let plan = core.engine.decide_commit(
        version + 1,
        patched(&a, version, json!([{"op": "set", "path": ["log"], "value": []}, {"op": "append", "path": ["log"], "values": ["y".repeat(300)]}])),
    );
    assert!(matches!(core.run(plan), Err(EngineError::TooLarge(_))), "checked on a copy");
    assert_eq!(core.records.len(), records);
    let plan = core.engine.decide_commit(
        version + 1,
        patched(&a, version, json!([{"op": "set", "path": ["log"], "value": []}, {"op": "append", "path": ["log"], "values": [1]}])),
    );
    core.run(plan).unwrap();
    assert_eq!(core.engine.entity_view(&session()).unwrap().snapshot.unwrap().state, json!({"log": [1]}));
}

fn start_core() -> (Core, Activation) {
    let mut core = Core::new();
    let plan = core
        .engine
        .decide_send(0, &session(), act("start"), Some("start".into()));
    core.run(plan).unwrap();
    let a = core
        .engine
        .poll_hosted_activation(0, "w1", &["session".into()])
        .expect("activation");
    (core, a)
}

#[test]
fn owner_commits_without_items_and_keeps_its_lease() {
    let (mut core, a) = start_core();
    assert!(a.hosted);
    assert_eq!(a.items.len(), 1);
    // Consume the start item, then two commits of the owner's own progress.
    let plan = core.engine.decide_commit(
        1,
        commit(
            &a,
            0,
            a.through_seq,
            Outcome {
                active: Some(true),
                ..Default::default()
            },
            Some(json!({"n": 1})),
        ),
    );
    assert_eq!(core.run(plan).unwrap().version, 1);
    for v in 1..3 {
        let plan = core.engine.decide_commit(
            2,
            commit(
                &a,
                v,
                a.through_seq,
                Outcome::default(),
                Some(json!({"n": v + 1})),
            ),
        );
        assert_eq!(core.run(plan).unwrap().version, v + 1);
    }
    assert!(
        core.engine.lease(&session()).is_some(),
        "the owner keeps its lease"
    );
    let status = core.engine.status(&session()).unwrap();
    assert_eq!(
        (status.version, status.inbox_len, status.active),
        (3, 0, true)
    );
}

/// Start `entity`, take its lease, and answer each of `ids` as an Update of it.
fn answer_updates(core: &mut Core, now: &mut u64, entity: &EntityKey, ids: &[&str]) {
    let plan = core.engine.decide_send(*now, entity, act("start"), None);
    core.run(plan).unwrap();
    let a = core
        .engine
        .poll_hosted_activation(*now, "w1", &["session".into()])
        .expect("activation");
    assert_eq!(&a.entity, entity);
    let mut base = a.version;
    let mut after = a.through_seq;
    let plan = core.engine.decide_commit(
        *now,
        commit(&a, base, a.through_seq, Outcome::default(), Some(json!({}))),
    );
    base = core.run(plan).unwrap().version;
    for id in ids {
        *now += 1;
        let plan = core.engine.decide_update(*now, entity, act("ask"), (*id).into());
        core.run(plan).unwrap();
        let batch = core
            .engine
            .poll_inbox(
                *now,
                &InboxPoll {
                    entity: entity.clone(),
                    token: a.token,
                    after_seq: after,
                },
            )
            .unwrap();
        let seq = batch.items[0].seq;
        after = seq;
        let answer = Outcome {
            update_results: vec![UpdateResult {
                update_id: (*id).into(),
                outcome: UpdateOutcome::Ok { result: json!(id) },
            }],
            ..Default::default()
        };
        let plan = core.engine.decide_commit(*now, commit(&a, base, seq, answer, None));
        base = core.run(plan).unwrap().version;
    }
    let plan = core.engine.decide_commit(
        *now,
        CommitRequest {
            outcome: Outcome {
                active: Some(false),
                ..Default::default()
            },
            ..commit(&a, base, after, Outcome::default(), None)
        },
    );
    core.run(plan).unwrap();
    core.engine.release(entity, a.token);
}

#[test]
fn each_entity_keeps_its_own_update_results_whatever_the_others_answer() {
    let mut core = Core {
        engine: Engine::new(
            Durable::default(),
            Config {
                update_retention: 2,
                ..Config::default()
            },
        ),
        records: vec![],
    };
    let (quiet, busy) = (EntityKey::new("session", "quiet"), EntityKey::new("session", "busy"));
    let mut now = 0;
    answer_updates(&mut core, &mut now, &quiet, &["q1"]);
    // Another entity answers many more Updates than the retention.
    answer_updates(&mut core, &mut now, &busy, &["b1", "b2", "b3", "b4", "b5"]);
    let done = |core: &Core, entity: &EntityKey, id: &str| {
        matches!(core.engine.update_status(entity, id), Some(UpdateReply::Done { .. }))
    };
    assert!(done(&core, &quiet, "q1"), "a retry of q1 still gets its result");
    assert!(!done(&core, &busy, "b1") && !done(&core, &busy, "b3"));
    assert!(done(&core, &busy, "b4") && done(&core, &busy, "b5"));
}

#[test]
fn new_items_reach_the_owner_and_updates_are_answered_later() {
    let (mut core, a) = start_core();
    let plan = core.engine.decide_commit(
        1,
        commit(&a, 0, a.through_seq, Outcome::default(), Some(json!({}))),
    );
    core.run(plan).unwrap();
    let plan = core
        .engine
        .decide_update(2, &session(), act("send_message"), "u1".into());
    core.run(plan).unwrap();
    let batch = core
        .engine
        .poll_inbox(
            3,
            &InboxPoll {
                entity: session(),
                token: a.token,
                after_seq: a.through_seq,
            },
        )
        .unwrap();
    assert_eq!(batch.items.len(), 1);
    let seq = batch.items[0].seq;
    // Consumed now, answered in a later commit.
    let plan = core
        .engine
        .decide_commit(4, commit(&a, 1, seq, Outcome::default(), None));
    core.run(plan).unwrap();
    assert!(matches!(
        core.engine.update_status(&session(), "u1"),
        Some(UpdateReply::Pending { .. })
    ));
    let answer = Outcome {
        update_results: vec![UpdateResult {
            update_id: "u1".into(),
            outcome: UpdateOutcome::Ok {
                result: json!("accepted"),
            },
        }],
        ..Default::default()
    };
    let plan = core
        .engine
        .decide_commit(5, commit(&a, 2, seq, answer.clone(), None));
    core.run(plan).unwrap();
    assert!(matches!(
        core.engine.update_status(&session(), "u1"),
        Some(UpdateReply::Done { .. })
    ));
    // An update answered twice is refused.
    let plan = core
        .engine
        .decide_commit(6, commit(&a, 3, seq, answer, None));
    assert!(matches!(core.run(plan), Err(EngineError::Invalid(_))));
}

#[test]
fn an_owner_cannot_consume_or_answer_what_it_was_not_given() {
    let (mut core, a) = start_core();
    let plan = core
        .engine
        .decide_update(1, &session(), act("send_message"), "u1".into());
    core.run(plan).unwrap();
    // Not polled yet: seq 2 was never delivered.
    let plan = core
        .engine
        .decide_commit(2, commit(&a, 0, 2, Outcome::default(), None));
    assert!(matches!(core.run(plan), Err(EngineError::Invalid(_))));
    let answer = Outcome {
        update_results: vec![UpdateResult {
            update_id: "u1".into(),
            outcome: UpdateOutcome::Ok { result: json!(1) },
        }],
        ..Default::default()
    };
    let plan = core
        .engine
        .decide_commit(2, commit(&a, 0, a.through_seq, answer, None));
    assert!(matches!(core.run(plan), Err(EngineError::Invalid(_))));
}

#[test]
fn a_lost_active_owner_is_replaced_even_with_an_empty_inbox() {
    let (mut core, a) = start_core();
    let plan = core.engine.decide_commit(
        1,
        commit(
            &a,
            0,
            a.through_seq,
            Outcome {
                active: Some(true),
                ..Default::default()
            },
            Some(json!({"turn": "running"})),
        ),
    );
    core.run(plan).unwrap();
    // The owner stops renewing: past the lease, another worker gets it.
    let later = 1 + Config::default().lease_ttl_ms + 1;
    let b = core
        .engine
        .poll_hosted_activation(later, "w2", &["session".into()])
        .expect("re-activation");
    assert!(b.items.is_empty());
    assert_ne!(a.token, b.token);
    // The old owner is fenced off.
    let plan = core.engine.decide_commit(
        later,
        commit(&a, 1, a.through_seq, Outcome::default(), None),
    );
    assert!(matches!(core.run(plan), Err(EngineError::StaleLease)));
    // A classic poller never gets an entity with nothing to do.
    let (mut core2, _) = start_core();
    let plan = core2.engine.decide_commit(
        1,
        commit(
            &a,
            0,
            a.through_seq,
            Outcome {
                active: Some(true),
                ..Default::default()
            },
            None,
        ),
    );
    core2.run(plan).unwrap();
    assert!(core2.engine.poll_activation(later, "w3", &[]).is_none());
}

#[test]
fn an_idle_owner_that_releases_is_woken_by_its_inbox_only() {
    let (mut core, a) = start_core();
    let plan = core.engine.decide_commit(
        1,
        commit(
            &a,
            0,
            a.through_seq,
            Outcome {
                active: Some(false),
                ..Default::default()
            },
            Some(json!({})),
        ),
    );
    core.run(plan).unwrap();
    assert!(core.engine.release(&session(), a.token));
    assert!(core.engine.poll_hosted_activation(2, "w2", &[]).is_none());
    let plan = core.engine.decide_send(3, &session(), act("message"), None);
    core.run(plan).unwrap();
    let b = core
        .engine
        .poll_hosted_activation(4, "w2", &[])
        .expect("woken by its inbox");
    assert_eq!(b.items.len(), 1);
}

#[test]
fn events_are_stored_in_order_and_ephemeral_ones_interleave() {
    let (mut core, a) = start_core();
    let out = |evs: Vec<serde_json::Value>| Outcome {
        events: evs,
        ..Default::default()
    };
    let plan = core.engine.decide_commit(
        1,
        commit(
            &a,
            0,
            a.through_seq,
            out(vec![json!("e1"), json!("e2")]),
            Some(json!({})),
        ),
    );
    core.run(plan).unwrap();
    let c1 = core
        .engine
        .publish_ephemeral(2, &session(), a.token, json!("delta1"))
        .unwrap();
    let c2 = core
        .engine
        .publish_ephemeral(2, &session(), a.token, json!("delta2"))
        .unwrap();
    assert!(c1 < c2);
    let all = core.engine.read_events(&session(), 0, true, 100).unwrap();
    let data: Vec<_> = all.events.iter().map(|e| e.data.clone()).collect();
    assert_eq!(
        data,
        vec![json!("e1"), json!("e2"), json!("delta1"), json!("delta2")]
    );
    let stored = core.engine.read_events(&session(), 0, false, 100).unwrap();
    assert_eq!(stored.events.len(), 2);
    // A durable event after the deltas supersedes them.
    let plan = core.engine.decide_commit(
        3,
        commit(&a, 1, a.through_seq, out(vec![json!("e3")]), None),
    );
    core.run(plan).unwrap();
    let tail = core
        .engine
        .read_events(&session(), stored.next, true, 100)
        .unwrap();
    let data: Vec<_> = tail.events.iter().map(|e| e.data.clone()).collect();
    assert_eq!(data, vec![json!("e3")]);
    // After a restart the durable ones are still there, the ephemeral ones not.
    let core = core.restart();
    let all = core.engine.read_events(&session(), 0, true, 100).unwrap();
    let data: Vec<_> = all.events.iter().map(|e| e.data.clone()).collect();
    assert_eq!(data, vec![json!("e1"), json!("e2"), json!("e3")]);
    // Cursors stay valid across the restart: reading after e2 gives e3.
    let after_e2 = all.events[1].cursor;
    let rest = core
        .engine
        .read_events(&session(), after_e2, true, 100)
        .unwrap();
    assert_eq!(rest.events.len(), 1);
}

#[test]
fn trimmed_events_are_gone_and_reported() {
    let (mut core, a) = start_core();
    let out = Outcome {
        events: vec![json!(1), json!(2), json!(3)],
        ..Default::default()
    };
    let plan = core
        .engine
        .decide_commit(1, commit(&a, 0, a.through_seq, out, Some(json!({}))));
    core.run(plan).unwrap();
    let page = core.engine.read_events(&session(), 0, false, 2).unwrap();
    assert_eq!(page.events.len(), 2);
    let plan = core.engine.decide_trim_events(&session(), page.next);
    core.run(plan).unwrap();
    let rest = core.engine.read_events(&session(), 0, false, 100).unwrap();
    assert_eq!(rest.events.len(), 1);
    assert_eq!(rest.first_available, 3 << engine::EPHEMERAL_BITS);
}

#[test]
fn ending_fails_pending_updates_and_refuses_new_inputs() {
    let (mut core, a) = start_core();
    let plan = core
        .engine
        .decide_update(1, &session(), act("never_answered"), "u1".into());
    core.run(plan).unwrap();
    let end = Outcome {
        end: Some(EndSpec {
            status: EndStatus::Completed,
            output: json!({"result": "done"}),
        }),
        ..Default::default()
    };
    let plan = core
        .engine
        .decide_commit(2, commit(&a, 0, a.through_seq, end, Some(json!({}))));
    core.run(plan).unwrap();
    match core.engine.update_status(&session(), "u1") {
        Some(UpdateReply::Done {
            outcome: UpdateOutcome::Err { error },
            ..
        }) => assert!(error.contains("ended")),
        other => panic!("{other:?}"),
    }
    let status = core.engine.status(&session()).unwrap();
    assert_eq!(status.ended.unwrap().status, EndStatus::Completed);
    let plan = core.engine.decide_send(3, &session(), act("message"), None);
    assert!(matches!(core.run(plan), Err(EngineError::Ended(_))));
    let plan = core
        .engine
        .decide_update(3, &session(), act("message"), "u2".into());
    assert!(matches!(core.run(plan), Err(EngineError::Ended(_))));
    assert!(core.engine.poll_hosted_activation(4, "w", &[]).is_none());
}

#[test]
fn terminate_fences_the_owner() {
    let (mut core, a) = start_core();
    let plan = core
        .engine
        .decide_terminate(1, &session(), "operator".into());
    core.run(plan).unwrap();
    let plan = core
        .engine
        .decide_commit(2, commit(&a, 0, a.through_seq, Outcome::default(), None));
    assert!(matches!(core.run(plan), Err(EngineError::Ended(_))));
    assert!(core
        .engine
        .poll_inbox(
            2,
            &InboxPoll {
                entity: session(),
                token: a.token,
                after_seq: 0
            }
        )
        .is_err());
    let restarted = core.restart();
    assert_eq!(
        restarted
            .engine
            .status(&session())
            .unwrap()
            .ended
            .unwrap()
            .status,
        EndStatus::Terminated
    );
}

#[test]
fn a_retried_owner_commit_is_recognized() {
    let (mut core, a) = start_core();
    let req = commit(
        &a,
        0,
        a.through_seq,
        Outcome {
            events: vec![json!("once")],
            ..Default::default()
        },
        Some(json!({})),
    );
    let plan = core.engine.decide_commit(1, req.clone());
    core.run(plan).unwrap();
    let plan = core.engine.decide_commit(1, req);
    assert!(core.run(plan).unwrap().duplicate);
    assert_eq!(
        core.engine
            .read_events(&session(), 0, false, 10)
            .unwrap()
            .events
            .len(),
        1
    );
}
