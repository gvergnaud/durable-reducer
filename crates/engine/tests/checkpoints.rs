//! Per-entity checkpoints: a checkpoint writes only the entities changed
//! since the last one, and recovery rebuilds the same image.

use durable_engine::simstore::SimDb;
use durable_engine::{
    Action, CheckpointImage, Config, Engine, EntityKey, Item, Record, Source, Store,
};
use serde_json::json;

fn key(i: usize) -> EntityKey {
    EntityKey {
        ty: "counter".into(),
        id: format!("e{i:05}"),
    }
}

fn enqueue(engine: &Engine, i: usize, at: u64) -> Record {
    let entity = key(i);
    let seq = engine.d.entities.get(&entity).map_or(1, |e| e.next_seq);
    Record::Enqueued {
        entity,
        at,
        item: Item {
            seq,
            action: Action {
                ty: "add".into(),
                payload: json!({ "n": i, "pad": "x".repeat(64) }),
            },
            update_id: None,
            source: Source::Client,
        },
        dedup_key: None,
    }
}

/// Apply `records` to the engine and append them to the store.
fn run(engine: &mut Engine, store: &mut impl Store, lsn: &mut u64, records: Vec<Record>) {
    store.append(*lsn + 1, &records).unwrap();
    for r in &records {
        engine.apply(r);
    }
    *lsn += records.len() as u64;
}

#[test]
fn a_checkpoint_writes_only_the_changed_entities() {
    let db = SimDb::new(1);
    db.set_by_entity(true);
    let mut store = db.handle("n1", u64::MAX);
    let first = store.recover().unwrap();
    let mut engine = Engine::new(first.image, Config::default());
    let mut lsn = 0;

    let all: Vec<Record> = (0..10_000).map(|i| enqueue(&engine, i, 1)).collect();
    run(&mut engine, &mut store, &mut lsn, all);
    // The first checkpoint after a start writes every entity.
    let image = engine.checkpoint_image(store.checkpoints_by_entity());
    let CheckpointImage::ByEntity { changed, .. } = &image else {
        panic!("a by-entity store gets a by-entity image")
    };
    assert_eq!(changed.len(), 10_000);
    store.write_checkpoint(lsn, &image).unwrap();
    let full_bytes = db.entity_bytes_written();

    // Ten entities change: the next checkpoint writes ten rows.
    let some: Vec<Record> = (0..10).map(|i| enqueue(&engine, i * 997, 2)).collect();
    run(&mut engine, &mut store, &mut lsn, some);
    let image = engine.checkpoint_image(true);
    let CheckpointImage::ByEntity { changed, .. } = &image else {
        unreachable!()
    };
    let mut keys: Vec<EntityKey> = changed.iter().map(|(k, _)| k.clone()).collect();
    keys.sort();
    let mut want: Vec<EntityKey> = (0..10).map(|i| key(i * 997)).collect();
    want.sort();
    assert_eq!(keys, want);
    store.write_checkpoint(lsn, &image).unwrap();
    let delta = db.entity_bytes_written() - full_bytes;
    assert!(
        delta * 500 < full_bytes,
        "10 of 10 000 entities: {delta} bytes, the whole set was {full_bytes}"
    );

    // Recovery: the meta image with every row, then the records after it.
    let more: Vec<Record> = (0..3).map(|i| enqueue(&engine, i, 3)).collect();
    run(&mut engine, &mut store, &mut lsn, more);
    let rec = db.handle("n2", u64::MAX).recover().unwrap();
    let mut again = Engine::new(rec.image, Config::default());
    for r in &rec.records {
        again.apply(r);
    }
    assert_eq!(rec.base + rec.records.len() as u64, lsn);
    assert_eq!(again.d, engine.d);
}

#[test]
fn a_whole_image_replaces_the_rows() {
    let db = SimDb::new(2);
    db.set_by_entity(true);
    let mut store = db.handle("n1", u64::MAX);
    let mut engine = Engine::new(store.recover().unwrap().image, Config::default());
    let mut lsn = 0;
    let recs: Vec<Record> = (0..5).map(|i| enqueue(&engine, i, 1)).collect();
    run(&mut engine, &mut store, &mut lsn, recs);
    let image = engine.checkpoint_image(true);
    store.write_checkpoint(lsn, &image).unwrap();
    // A store switched back to whole images: the rows go, the image holds all.
    let recs: Vec<Record> = (0..2).map(|i| enqueue(&engine, i, 2)).collect();
    run(&mut engine, &mut store, &mut lsn, recs);
    store.checkpoint(lsn, &engine.d).unwrap();
    let rec = db.handle("n2", u64::MAX).recover().unwrap();
    assert!(rec.records.is_empty());
    assert_eq!(rec.image, engine.d);
}
