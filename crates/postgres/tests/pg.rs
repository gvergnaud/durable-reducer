//! The Postgres adapter against a real Postgres: recovery, the LSN fence,
//! checkpoints and followers, the leader lease, and a node on top.
//!
//! Needs `DURABLE_PG_URL` (scripts/test-all.sh starts one in docker); each
//! test uses its own table prefix. Without it the tests are skipped.

use durable_engine::*;
use durable_postgres::{PgConfig, PgStore};
use serde_json::json;

fn store(prefix: &str, checkpoint_every: u64) -> Option<PgStore> {
    let url = std::env::var("DURABLE_PG_URL").ok()?;
    let mut cfg = PgConfig::new(url);
    cfg.prefix = format!("t_{prefix}");
    cfg.checkpoint_every_records = checkpoint_every;
    let mut s = PgStore::new(cfg).unwrap();
    s.reset().unwrap();
    Some(s)
}

fn again(prefix: &str, checkpoint_every: u64) -> PgStore {
    let mut cfg = PgConfig::new(std::env::var("DURABLE_PG_URL").unwrap());
    cfg.prefix = format!("t_{prefix}");
    cfg.checkpoint_every_records = checkpoint_every;
    PgStore::new(cfg).unwrap()
}

fn acct() -> EntityKey {
    EntityKey::new("acct", "a")
}

fn add(n: i64) -> Action {
    Action {
        ty: "add".into(),
        payload: json!({ "n": n, "z": 1, "a": 2 }),
    }
}

fn inbox(node: &mut Node<PgStore>) -> Vec<Item> {
    node.entity_view(&acct())
        .unwrap()
        .map_or(vec![], |v| v.inbox)
}

#[test]
fn records_survive_a_restart_with_key_order() {
    let Some(s) = store("restart", 1_000) else {
        return;
    };
    let mut node = Node::open(s, Config::default()).unwrap();
    for i in 0..20 {
        node.send(1, &acct(), add(i), Some(format!("k{i}")))
            .unwrap();
    }
    drop(node);
    let mut node = Node::open(again("restart", 1_000), Config::default()).unwrap();
    let items = inbox(&mut node);
    assert_eq!(items.len(), 20);
    let keys: Vec<&String> = items[0]
        .action
        .payload
        .as_object()
        .unwrap()
        .keys()
        .collect();
    assert_eq!(
        keys,
        ["n", "z", "a"],
        "JSON key order is kept (bytea, not jsonb)"
    );
    // The idempotency keys came back too.
    assert!(
        node.send(2, &acct(), add(0), Some("k3".into()))
            .unwrap()
            .duplicate
    );
}

#[test]
fn an_append_at_a_taken_lsn_is_fenced_and_writes_nothing() {
    let Some(mut s) = store("fence", 1_000) else {
        return;
    };
    s.recover().unwrap();
    let r = |n| Record::Epoch { epoch: n };
    s.append(1, &[r(1), r(2)]).unwrap();
    let err = s.append(2, &[r(9), r(10)]).unwrap_err();
    assert!(matches!(err, StoreError::Fenced(_)), "{err}");
    let rec = again("fence", 1_000).recover().unwrap();
    assert_eq!(
        rec.records,
        vec![r(1), r(2)],
        "nothing of the fenced batch landed"
    );
    s.append(3, &[r(3)]).unwrap();
}

#[test]
fn a_new_leader_fences_the_old_one() {
    let Some(s) = store("takeover", 1_000) else {
        return;
    };
    let mut old = Node::open(s, Config::default()).unwrap();
    old.send(1, &acct(), add(1), None).unwrap();
    // Another node recovers and leads (its epoch lands after the old one's records).
    let mut new = Node::open(again("takeover", 1_000), Config::default()).unwrap();
    assert_eq!(inbox(&mut new).len(), 1);
    // The old leader's next write is refused, and it is down for good.
    let err = old.send(2, &acct(), add(2), None).unwrap_err();
    assert!(err.to_string().contains("deposed"), "{err}");
    assert!(old.send(3, &acct(), add(3), None).is_err());
    new.send(4, &acct(), add(4), None).unwrap();
    let mut check = Node::open(again("takeover", 1_000), Config::default()).unwrap();
    assert_eq!(
        inbox(&mut check).len(),
        2,
        "the old leader's refused write never landed"
    );
}

#[test]
fn checkpoints_bound_recovery_and_followers_catch_up() {
    let Some(s) = store("checkpoint", 10) else {
        return;
    };
    let mut node = Node::open(s, Config::default()).unwrap();
    let mut follower_store = again("checkpoint", 10);
    let mut follower = Core::recover(follower_store.recover().unwrap(), Config::default());
    for i in 0..35 {
        node.send(1, &acct(), add(i), None).unwrap();
        if i == 12 {
            // A follower a little behind reads the records it misses.
            match follower_store.read_after(follower.applied(), 1000).unwrap() {
                Tail::Records(r) => follower.follow(&r),
                Tail::Reset(_) => panic!("records after one checkpoint are kept"),
            }
        }
    }
    let rec = again("checkpoint", 10).recover().unwrap();
    assert!(
        rec.base > 0 && rec.records.len() <= 11,
        "recovery starts at the checkpoint: {}",
        rec.records.len()
    );
    // A follower far behind (more than one checkpoint) reloads the image.
    let mut resets = 0;
    loop {
        match follower_store.read_after(follower.applied(), 7).unwrap() {
            Tail::Records(r) if r.is_empty() => break,
            Tail::Records(r) => follower.follow(&r),
            Tail::Reset(rec) => {
                resets += 1;
                follower = Core::recover(rec, Config::default());
            }
        }
    }
    assert!(resets <= 1);
    assert_eq!(follower.applied(), node.core.durable());
    assert_eq!(
        follower.engine.d,
        node.engine().d,
        "the follower holds the leader's durable state"
    );
}

#[test]
fn the_lease_goes_to_one_node_until_it_expires_or_is_released() {
    let Some(mut a) = store("lease", 1_000) else {
        return;
    };
    let mut b = again("lease", 1_000);
    assert_eq!(a.acquire("a", "http://a", 300).unwrap().node, "a");
    assert_eq!(
        b.acquire("b", "http://b", 300).unwrap(),
        Leader {
            node: "a".into(),
            addr: "http://a".into(),
            term: 1
        }
    );
    assert_eq!(
        a.acquire("a", "http://a", 300).unwrap().node,
        "a",
        "renewed"
    );
    std::thread::sleep(std::time::Duration::from_millis(350));
    assert_eq!(
        b.acquire("b", "http://b", 300).unwrap().node,
        "b",
        "expired: b takes it"
    );
    b.release("b").unwrap();
    assert_eq!(
        a.acquire("a", "http://a", 300).unwrap().node,
        "a",
        "released: a takes it at once"
    );
}

#[test]
fn an_expired_entity_leaves_no_row_and_no_timer() {
    let Some(s) = store("expiry", 1) else {
        return;
    };
    let cfg = Config {
        ended_retention_ms: Some(1_000),
        ..Config::default()
    };
    let mut node = Node::open(s, cfg.clone()).unwrap();
    let e = acct();
    node.send(1, &e, add(1), None).unwrap();
    let a = node.poll_activation(1, "w", &["acct".to_string()]).unwrap().unwrap();
    let outcome = Outcome {
        timers: vec![TimerSpec {
            key: "later".into(),
            after_ms: 3_600_000,
            action: add(2),
        }],
        ..Outcome::default()
    };
    node.commit(
        1,
        CommitRequest {
            entity: e.clone(),
            token: a.token,
            base_version: a.version,
            through_seq: a.through_seq,
            outcome,
            outcome_hash: "h".into(),
            state: None,
            state_patch: None,
            hosted: false,
            eager: None,
        },
    )
    .unwrap();
    node.terminate(2, &e, "done".into()).unwrap();
    node.flush().unwrap();
    let mut probe = again("expiry", 1);
    assert_eq!(probe.load_entities(&[e.clone()]).unwrap().len(), 1);
    assert_eq!(probe.timers_of(&e).unwrap().len(), 2, "its timer and its expiry");

    node.tick(1_002).unwrap();
    node.flush().unwrap();
    assert!(node.status(&e).unwrap().is_none());
    assert!(probe.load_entities(&[e.clone()]).unwrap().is_empty(), "the row is gone");
    assert!(probe.timers_of(&e).unwrap().is_empty(), "no timer is left");
    drop(node);
    let mut node = Node::open(again("expiry", 1), cfg).unwrap();
    assert!(node.status(&e).unwrap().is_none(), "a replay agrees");
}
