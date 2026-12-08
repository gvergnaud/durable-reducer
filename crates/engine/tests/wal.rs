//! Focused tests of recovery and fencing, on the simulated disk. The
//! simulation covers the same ground at random; these pin each case by name.

use durable_engine::disk::{Disk, SimDisk};
use durable_engine::*;
use serde_json::json;

type SimNode = Node<Wal<SimDisk>>;

fn open(disk: &SimDisk, checkpoint_every: u64) -> SimNode {
    let wal = WalConfig {
        checkpoint_every_records: checkpoint_every,
        checkpoint_every_bytes: 1 << 30,
        checkpoint_tail_factor: 0,
        checkpoint_tail_min_bytes: 0,
    };
    Node::open(Wal::new(disk.clone(), wal), Config::default()).expect("open")
}

fn add(n: i64) -> Action {
    Action {
        ty: "add".into(),
        payload: json!({ "n": n }),
    }
}

fn acct() -> EntityKey {
    EntityKey::new("acct", "a")
}

fn inbox_len(node: &mut SimNode) -> usize {
    node.entity_view(&acct())
        .unwrap()
        .map_or(0, |v| v.inbox.len())
}

fn segments(disk: &SimDisk) -> Vec<String> {
    disk.list()
        .unwrap()
        .into_iter()
        .filter(|n| n.starts_with("wal-"))
        .collect()
}

#[test]
fn acknowledged_writes_survive_power_loss() {
    let disk = SimDisk::new(1);
    let mut node = open(&disk, 1_000);
    for i in 0..10 {
        node.send(1, &acct(), add(i), Some(format!("k{i}")))
            .unwrap();
    }
    disk.crash();
    let mut node = open(&disk, 1_000);
    assert_eq!(inbox_len(&mut node), 10);
}

#[test]
fn a_torn_tail_is_truncated() {
    let disk = SimDisk::new(2);
    let mut node = open(&disk, 1_000);
    for i in 0..3 {
        node.send(1, &acct(), add(i), None).unwrap();
    }
    drop(node);
    // Half a frame at the end of the last segment, as a crash mid-write leaves.
    let last = segments(&disk).pop().unwrap();
    let mut d = disk.clone();
    d.append(&last, &[42, 0, 0, 0, 1, 2, 3]).unwrap();
    d.sync(&last).unwrap();
    let mut node = open(&disk, 1_000);
    assert_eq!(inbox_len(&mut node), 3);
    assert_eq!(node.truncated_bytes, 7);
}

#[test]
fn corruption_in_a_sealed_segment_refuses_to_start() {
    let disk = SimDisk::new(3);
    let mut node = open(&disk, 1_000);
    node.send(1, &acct(), add(1), None).unwrap();
    drop(node);
    let mut node = open(&disk, 1_000); // a new segment: the first is sealed
    node.send(2, &acct(), add(2), None).unwrap();
    drop(node);
    let first = segments(&disk).remove(0);
    let mut bytes = disk.read(&first).unwrap();
    let mid = bytes.len() / 2;
    bytes[mid] ^= 0xff;
    let mut d = disk.clone();
    d.write(&first, &bytes).unwrap();
    d.sync(&first).unwrap();
    d.sync_dir().unwrap();
    let err = Node::open(
        Wal::new(disk.clone(), WalConfig::default()),
        Config::default(),
    )
    .err()
    .expect("must refuse");
    assert!(err.to_string().contains("corrupt"), "{err}");
}

#[test]
fn a_failed_fsync_takes_the_node_down_and_loses_nothing_acknowledged() {
    let disk = SimDisk::new(4);
    let mut node = open(&disk, 1_000);
    node.send(1, &acct(), add(1), Some("a".into())).unwrap();
    disk.set_faults(1.0, 0.0);
    let err = node.send(2, &acct(), add(2), Some("b".into())).unwrap_err();
    assert!(matches!(err, NodeError::Down(_)));
    // Crash-only: no retry of the fsync, every later call fails too.
    assert!(matches!(
        node.send(3, &acct(), add(3), None),
        Err(NodeError::Down(_))
    ));
    disk.set_faults(0.0, 0.0);
    disk.crash();
    let mut node = open(&disk, 1_000);
    let n = inbox_len(&mut node);
    assert!(
        n == 1 || n == 2,
        "the acknowledged send is kept; the failed one may or may not be"
    );
    // The client retries "b" with its key: it lands exactly once.
    node.send(4, &acct(), add(2), Some("b".into())).unwrap();
    assert_eq!(inbox_len(&mut node), 2);
}

#[test]
fn recovery_from_a_checkpoint_plus_segments() {
    let disk = SimDisk::new(5);
    let mut node = open(&disk, 7);
    for i in 0..50 {
        node.send(1, &acct(), add(i), None).unwrap();
    }
    assert!(disk.list().unwrap().contains(&"checkpoint".to_string()));
    assert!(segments(&disk).len() <= 2, "covered segments are deleted");
    disk.crash();
    let mut node = open(&disk, 7);
    assert_eq!(inbox_len(&mut node), 50);
}

#[test]
fn the_wal_after_an_image_stays_under_the_image_times_the_tail_factor() {
    let disk = SimDisk::new(9);
    let wal = WalConfig {
        checkpoint_every_records: u64::MAX,
        checkpoint_every_bytes: u64::MAX,
        checkpoint_tail_factor: 1,
        checkpoint_tail_min_bytes: 2_000,
    };
    let mut node = Node::open(Wal::new(disk.clone(), wal.clone()), Config::default()).unwrap();
    let size = |name: &str| disk.read(name).map_or(0, |b| b.len());
    let mut images = 0;
    let mut last_image = 0;
    for i in 0..400 {
        node.send(1, &acct(), add(i), None).unwrap();
        let image = size("checkpoint");
        if image != last_image {
            images += 1;
            last_image = image;
        }
        let tail: usize = segments(&disk).iter().map(|s| size(s)).sum();
        // One batch may pass the bound before the next image is taken.
        assert!(tail <= image.max(2_000) + 200, "WAL {tail} B after a {image} B image");
    }
    assert!(images >= 3, "the inbox grows, so does each image: {images} images");
    disk.crash();
    let mut node = Node::open(Wal::new(disk.clone(), wal), Config::default()).unwrap();
    assert_eq!(inbox_len(&mut node), 400);
}

fn commit_for(act: &Activation) -> CommitRequest {
    CommitRequest {
        entity: act.entity.clone(),
        token: act.token,
        base_version: act.version,
        through_seq: act.through_seq,
        outcome: Outcome::default(),
        outcome_hash: "h".into(),
        state: None,
        state_patch: None,
        hosted: false,
        eager: None,
    }
}

#[test]
fn a_token_from_before_a_restart_is_refused() {
    let disk = SimDisk::new(6);
    let mut node = open(&disk, 1_000);
    node.send(1, &acct(), add(1), None).unwrap();
    let old = node.poll_activation(2, "w1", &[]).unwrap().unwrap();
    disk.crash();
    let mut node = open(&disk, 1_000);
    let new = node.poll_activation(3, "w2", &[]).unwrap().unwrap();
    assert_ne!(
        old.token, new.token,
        "the epoch makes tokens unique across restarts"
    );
    let err = node.commit(4, commit_for(&old)).unwrap_err();
    assert!(matches!(err, NodeError::Rejected(EngineError::StaleLease)));
    node.commit(5, commit_for(&new)).unwrap();
}

#[test]
fn an_expired_lease_goes_to_the_next_worker_and_fences_the_first() {
    let disk = SimDisk::new(7);
    let mut node = open(&disk, 1_000);
    node.send(1, &acct(), add(1), None).unwrap();
    let paused = node.poll_activation(10, "w1", &[]).unwrap().unwrap();
    assert!(
        node.poll_activation(11, "w2", &[]).unwrap().is_none(),
        "leased"
    );
    let ttl = Config::default().lease_ttl_ms;
    let next = node.poll_activation(10 + ttl, "w2", &[]).unwrap().unwrap();
    node.commit(10 + ttl + 1, commit_for(&next)).unwrap();
    let err = node.commit(10 + ttl + 2, commit_for(&paused)).unwrap_err();
    assert!(matches!(err, NodeError::Rejected(EngineError::StaleLease)));
}

#[test]
fn a_retried_commit_is_answered_not_applied_twice() {
    let disk = SimDisk::new(8);
    let mut node = open(&disk, 1_000);
    node.send(1, &acct(), add(1), None).unwrap();
    let act = node.poll_activation(2, "w1", &[]).unwrap().unwrap();
    let first = node.commit(3, commit_for(&act)).unwrap();
    let again = node.commit(4, commit_for(&act)).unwrap();
    assert!(!first.duplicate && again.duplicate);
    assert_eq!(first.version, again.version);
    assert_eq!(node.rehydrate(&acct()).unwrap().version, 1);
}

#[test]
fn timers_fire_once_and_not_early() {
    let disk = SimDisk::new(9);
    let mut node = open(&disk, 1_000);
    node.send(1, &acct(), add(1), None).unwrap();
    let act = node.poll_activation(2, "w1", &[]).unwrap().unwrap();
    let mut req = commit_for(&act);
    req.outcome.timers.push(TimerSpec {
        key: "t".into(),
        after_ms: 100,
        action: add(5),
    });
    node.commit(10, req).unwrap();
    node.tick(109).unwrap();
    assert_eq!(inbox_len(&mut node), 0, "not before fire_at");
    node.tick(110).unwrap();
    node.tick(500).unwrap();
    assert_eq!(inbox_len(&mut node), 1, "fired once");
    disk.crash();
    let mut node = open(&disk, 1_000);
    node.tick(1_000).unwrap();
    assert_eq!(inbox_len(&mut node), 1, "not again after a restart");
}
