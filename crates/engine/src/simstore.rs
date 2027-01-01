//! A simulated shared database, the stand-in for Postgres in the cluster
//! simulation. It has the same contract as the Postgres adapter (records as
//! JSON at unique LSNs, a checkpoint that drops the records the previous one
//! covered, a lease on the database's clock) and the faults a real one has:
//!
//! - an append that fails and writes nothing;
//! - an *ambiguous* append: it commits, but the node gets an error (a lost
//!   connection during COMMIT);
//! - an outage (a Postgres failover window): every call fails for a while,
//!   and what was committed before stays committed (synchronous replication);
//! - a partition between one node and the database.
//!
//! The simulator owns the clock (`set_now`) and the faults; every node gets
//! its own handle.

use crate::model::{
    log_changes, timer_changes, Durable, Entity, EntityKey, Millis, Record, Timer, TimerChange,
    TimerPos,
};
use crate::partitioned::{decode_cbor, encode_cbor, sha256_hex, EntityLogEntry, EntityLogPage, LogChange};
use crate::store::{Leader, Leadership, Lsn, Recovered, Store, StoreError, Tail};
use rand::{Rng, SeedableRng};
use rand_chacha::ChaCha8Rng;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

#[derive(Clone, Copy, Debug, Default)]
pub struct SimDbFaults {
    pub append_fail: f64,
    pub append_ambiguous: f64,
    /// Mutation testing only: an append at a taken LSN overwrites the log
    /// from there instead of failing `Fenced`, as a store without its fence
    /// would. The simulation must catch it.
    pub skip_fence: bool,
}

#[derive(Clone, Debug, Default)]
pub struct SimDbStats {
    pub appends: u64,
    pub fenced: u64,
    pub failed: u64,
    pub ambiguous: u64,
    pub unreachable: u64,
    pub checkpoints: u64,
    pub resets: u64,
    /// Bytes written by checkpoints: images, and entity rows.
    pub image_bytes: u64,
    pub entity_bytes: u64,
    /// Entity rows read back for entities memory dropped.
    pub entity_loads: u64,
}

struct LeaderRow {
    node: String,
    addr: String,
    expires_at: Millis,
    term: u64,
}

struct Db {
    log: BTreeMap<Lsn, Vec<u8>>,
    /// Every pending timer, kept by each append (the Postgres `<p>_timers`
    /// table): in firing order, and by (entity, key).
    timers: BTreeMap<TimerPos, Timer>,
    timer_at: BTreeMap<(EntityKey, String), TimerPos>,
    checkpoint: Option<(Lsn, Vec<u8>)>,
    /// Per-entity checkpoints: one row per entity (the Postgres
    /// `<p>_entities` table); `checkpoint` then holds the rest.
    by_entity: bool,
    entities: BTreeMap<EntityKey, Vec<u8>>,
    entity_logs: BTreeMap<(EntityKey, String), BTreeMap<u64, Vec<u8>>>,
    blobs: BTreeMap<String, Vec<u8>>,
    leader: Option<LeaderRow>,
    now: Millis,
    down_until: Millis,
    cut_until: BTreeMap<String, Millis>,
    faults: SimDbFaults,
    rng: ChaCha8Rng,
    stats: SimDbStats,
}

/// The database. Cloning shares it.
#[derive(Clone)]
pub struct SimDb {
    db: Arc<Mutex<Db>>,
}

impl SimDb {
    pub fn new(seed: u64) -> Self {
        Self {
            db: Arc::new(Mutex::new(Db {
                log: BTreeMap::new(),
                timers: BTreeMap::new(),
                timer_at: BTreeMap::new(),
                checkpoint: None,
                by_entity: false,
                entities: BTreeMap::new(),
                entity_logs: BTreeMap::new(),
                blobs: BTreeMap::new(),
                leader: None,
                now: 0,
                down_until: 0,
                cut_until: BTreeMap::new(),
                faults: SimDbFaults::default(),
                rng: ChaCha8Rng::seed_from_u64(seed),
                stats: SimDbStats::default(),
            })),
        }
    }

    pub fn handle(&self, node: &str, checkpoint_every_records: u64) -> SimStore {
        SimStore {
            db: self.clone(),
            node: node.to_string(),
            checkpoint_every_records,
            since_checkpoint: 0,
        }
    }

    /// Checkpoint one row per entity, as the Postgres store does.
    pub fn set_by_entity(&self, on: bool) {
        self.db.lock().unwrap().by_entity = on;
    }
    /// Bytes of entity rows written by checkpoints so far.
    pub fn entity_bytes_written(&self) -> u64 {
        self.db.lock().unwrap().stats.entity_bytes
    }
    pub fn set_now(&self, now: Millis) {
        self.db.lock().unwrap().now = now;
    }
    pub fn set_faults(&self, faults: SimDbFaults) {
        self.db.lock().unwrap().faults = faults;
    }
    /// Every call fails until `until` (a failover window).
    pub fn outage(&self, until: Millis) {
        let mut db = self.db.lock().unwrap();
        db.down_until = db.down_until.max(until);
    }
    /// `node` cannot reach the database until `until`.
    pub fn cut(&self, node: &str, until: Millis) {
        self.db
            .lock()
            .unwrap()
            .cut_until
            .insert(node.to_string(), until);
    }
    /// End every outage and partition now.
    pub fn heal(&self) {
        let mut db = self.db.lock().unwrap();
        db.down_until = 0;
        db.cut_until.clear();
    }
    pub fn stats(&self) -> SimDbStats {
        self.db.lock().unwrap().stats.clone()
    }
    /// How many pending timers the database holds (paged timers).
    pub fn pending_timers(&self) -> usize {
        self.db.lock().unwrap().pending_timers()
    }

    /// Whether the store holds a per-entity checkpoint row for `key`.
    pub fn has_entity_row(&self, key: &EntityKey) -> bool {
        self.db.lock().unwrap().entities.contains_key(key)
    }
    /// The node that holds an unexpired lease, if any.
    pub fn leader(&self) -> Option<String> {
        let db = self.db.lock().unwrap();
        db.leader
            .as_ref()
            .filter(|l| l.expires_at > db.now)
            .map(|l| l.node.clone())
    }
    pub fn last_lsn(&self) -> Lsn {
        let db = self.db.lock().unwrap();
        db.log
            .keys()
            .next_back()
            .copied()
            .unwrap_or_else(|| db.checkpoint.as_ref().map_or(0, |c| c.0))
    }
}

/// One node's connection to the database.
pub struct SimStore {
    db: SimDb,
    node: String,
    checkpoint_every_records: u64,
    since_checkpoint: u64,
}

fn corrupt(m: String) -> StoreError {
    StoreError::Corrupt(m)
}

impl Db {
    fn change_log(&mut self, change: LogChange) {
        match change {
            LogChange::Append {
                entity,
                log,
                first_seq,
                entries,
            } => {
                let map = self.entity_logs.entry((entity, log)).or_default();
                for (i, entry) in entries.iter().enumerate() {
                    if let Ok(bytes) = encode_cbor(entry) {
                        map.insert(first_seq + i as u64, bytes);
                    }
                }
            }
            LogChange::TrimBefore {
                entity,
                log,
                before_seq,
            } => {
                if let Some(map) = self.entity_logs.get_mut(&(entity, log)) {
                    *map = map.split_off(&before_seq);
                }
            }
            LogChange::RemoveAll { entity } => {
                self.entity_logs.retain(|(k, _), _| k != &entity);
            }
        }
    }

    fn change_timer(&mut self, change: TimerChange) {
        let (entity, key) = match &change {
            TimerChange::Set(t) => (t.entity.clone(), t.key.clone()),
            TimerChange::Remove { entity, key } => (entity.clone(), key.clone()),
            TimerChange::RemoveAll { entity } => {
                let keys: Vec<(EntityKey, String)> = self
                    .timer_at
                    .range((entity.clone(), String::new())..)
                    .take_while(|((k, _), _)| k == entity)
                    .map(|(k, _)| k.clone())
                    .collect();
                for k in keys {
                    if let Some(pos) = self.timer_at.remove(&k) {
                        self.timers.remove(&pos);
                    }
                }
                return;
            }
        };
        if let Some(pos) = self.timer_at.remove(&(entity.clone(), key.clone())) {
            self.timers.remove(&pos);
        }
        if let TimerChange::Set(t) = change {
            self.timer_at.insert((entity, key), t.pos());
            self.timers.insert(t.pos(), t);
        }
    }

    /// How many pending timers the database holds.
    fn pending_timers(&self) -> usize {
        self.timers.len()
    }

    fn reachable(&mut self, node: &str) -> Result<(), StoreError> {
        let cut = self.cut_until.get(node).is_some_and(|&u| self.now < u);
        if self.now < self.down_until || cut {
            self.stats.unreachable += 1;
            return Err(StoreError::Io(format!("{node}: database unreachable")));
        }
        Ok(())
    }

    fn last(&self) -> Lsn {
        self.log
            .keys()
            .next_back()
            .copied()
            .unwrap_or_else(|| self.checkpoint.as_ref().map_or(0, |c| c.0))
    }

    fn recovered(&self) -> Result<Recovered, StoreError> {
        let (base, mut image): (Lsn, Durable) = match &self.checkpoint {
            Some((lsn, bytes)) => (
                *lsn,
                serde_json::from_slice(bytes).map_err(|e| corrupt(format!("checkpoint: {e}")))?,
            ),
            None => (0, Durable::default()),
        };
        for (key, bytes) in &self.entities {
            let e = serde_json::from_slice(bytes)
                .map_err(|e| corrupt(format!("entity {key:?}: {e}")))?;
            image.entities.insert(key.clone(), e);
        }
        let records = self.records_after(base, usize::MAX)?;
        Ok(Recovered {
            base,
            image,
            records,
            truncated_bytes: 0,
        })
    }

    fn records_after(&self, after: Lsn, max: usize) -> Result<Vec<Record>, StoreError> {
        let mut out = Vec::new();
        for (i, (lsn, bytes)) in self.log.range(after + 1..).take(max).enumerate() {
            if *lsn != after + 1 + i as Lsn {
                return Err(corrupt(format!("gap at {}", after + 1 + i as Lsn)));
            }
            out.push(
                serde_json::from_slice(bytes).map_err(|e| corrupt(format!("record {lsn}: {e}")))?,
            );
        }
        Ok(out)
    }
}

impl Store for SimStore {
    fn recover(&mut self) -> Result<Recovered, StoreError> {
        let mut db = self.db.db.lock().unwrap();
        db.reachable(&self.node)?;
        let rec = db.recovered()?;
        self.since_checkpoint = rec.records.len() as u64;
        Ok(rec)
    }

    fn append(&mut self, first: Lsn, records: &[Record]) -> Result<(), StoreError> {
        let mut db = self.db.db.lock().unwrap();
        db.reachable(&self.node)?;
        db.stats.appends += 1;
        let cp = db.checkpoint.as_ref().map_or(0, |c| c.0);
        if first > cp && db.log.contains_key(&first) && db.faults.skip_fence {
            // The mutant: a stale leader's append replaces the new leader's.
            db.log.split_off(&first);
        }
        if first <= cp || db.log.contains_key(&first) {
            db.stats.fenced += 1;
            return Err(StoreError::Fenced(format!("lsn {first} is taken")));
        }
        assert_eq!(
            first,
            db.last() + 1,
            "{}: an append leaves no gap",
            self.node
        );
        let (fail, ambiguous) = (db.faults.append_fail, db.faults.append_ambiguous);
        if fail > 0.0 && db.rng.gen_bool(fail) {
            db.stats.failed += 1;
            return Err(StoreError::Io("append failed".into()));
        }
        for (i, r) in records.iter().enumerate() {
            let bytes = serde_json::to_vec(r).map_err(|e| StoreError::Io(e.to_string()))?;
            db.log.insert(first + i as Lsn, bytes);
            for change in timer_changes(r) {
                db.change_timer(change);
            }
            for change in log_changes(r) {
                db.change_log(change);
            }
        }
        self.since_checkpoint += records.len() as u64;
        if ambiguous > 0.0 && db.rng.gen_bool(ambiguous) {
            db.stats.ambiguous += 1;
            return Err(StoreError::Io("connection lost during COMMIT".into()));
        }
        Ok(())
    }

    fn pages_timers(&self) -> bool {
        true
    }

    fn timers_from(&mut self, from: &TimerPos, limit: usize) -> Result<Vec<Timer>, StoreError> {
        let mut db = self.db.db.lock().unwrap();
        db.reachable(&self.node)?;
        Ok(db.timers.range(from.clone()..).take(limit).map(|(_, t)| t.clone()).collect())
    }

    fn timers_of(&mut self, entity: &EntityKey) -> Result<Vec<Timer>, StoreError> {
        let mut db = self.db.db.lock().unwrap();
        db.reachable(&self.node)?;
        let mut timers: Vec<Timer> = db.timers.values().filter(|t| &t.entity == entity).cloned().collect();
        timers.sort_by(|a, b| a.key.cmp(&b.key));
        Ok(timers)
    }

    fn read_after(&mut self, after: Lsn, max: usize) -> Result<Tail, StoreError> {
        let mut db = self.db.db.lock().unwrap();
        db.reachable(&self.node)?;
        let first = db.log.keys().next().copied();
        let covered = db.checkpoint.as_ref().is_some_and(|c| c.0 > after);
        if covered && first.is_none_or(|f| f > after + 1) {
            db.stats.resets += 1;
            return Ok(Tail::Reset(db.recovered()?));
        }
        Ok(Tail::Records(db.records_after(after, max)?))
    }

    fn wants_checkpoint(&self) -> bool {
        self.since_checkpoint >= self.checkpoint_every_records
    }

    fn checkpoint(&mut self, lsn: Lsn, image: &Durable) -> Result<(), StoreError> {
        self.write(lsn, image, None)
    }

    fn checkpoints_by_entity(&self) -> bool {
        self.db.db.lock().unwrap().by_entity
    }

    fn checkpoint_entities(
        &mut self,
        lsn: Lsn,
        meta: &Durable,
        changed: &[(EntityKey, Entity)],
        deleted: &[EntityKey],
    ) -> Result<(), StoreError> {
        self.write(lsn, meta, Some((changed, deleted)))
    }

    fn recover_live(&mut self) -> Result<(Recovered, Vec<EntityKey>), StoreError> {
        let mut rec = self.recover()?;
        let needed: std::collections::BTreeSet<EntityKey> = rec
            .records
            .iter()
            .flat_map(|r| r.entity_keys())
            .chain(rec.image.effects.values().map(|fx| &fx.entity))
            .cloned()
            .collect();
        let evicted: Vec<EntityKey> = rec
            .image
            .entities
            .iter()
            .filter(|(k, e)| !e.live() && !needed.contains(*k))
            .map(|(k, _)| k.clone())
            .collect();
        for k in &evicted {
            rec.image.entities.remove(k);
        }
        Ok((rec, evicted))
    }

    fn load_entities(&mut self, keys: &[EntityKey]) -> Result<Vec<Entity>, StoreError> {
        let mut db = self.db.db.lock().unwrap();
        db.reachable(&self.node)?;
        db.stats.entity_loads += keys.len() as u64;
        keys.iter()
            .filter_map(|k| db.entities.get(k).map(|b| (k, b)))
            .map(|(k, b)| {
                serde_json::from_slice(b).map_err(|e| corrupt(format!("entity {k:?}: {e}")))
            })
            .collect()
    }
    fn read_entity_log(
        &mut self,
        entity: &EntityKey,
        log: &str,
        from_seq: u64,
        limit: usize,
    ) -> Result<EntityLogPage, StoreError> {
        let mut db = self.db.db.lock().unwrap();
        db.reachable(&self.node)?;
        let Some(map) = db.entity_logs.get(&(entity.clone(), log.to_string())) else {
            return Ok(EntityLogPage::default());
        };
        let first_seq = map.keys().next().copied().unwrap_or(0);
        let next_seq = map.keys().next_back().map_or(first_seq, |k| k + 1);
        let limit = limit.clamp(1, 10_000);
        let mut entries = Vec::new();
        for (&seq, bytes) in map.range(from_seq..).take(limit) {
            let payload = decode_cbor(bytes).map_err(StoreError::Corrupt)?;
            entries.push(EntityLogEntry { seq, payload });
        }
        Ok(EntityLogPage {
            first_seq,
            next_seq,
            entries,
        })
    }

    fn put_blob(&mut self, bytes: &[u8]) -> Result<(String, usize), StoreError> {
        let mut db = self.db.db.lock().unwrap();
        db.reachable(&self.node)?;
        let sha = sha256_hex(bytes);
        db.blobs.entry(sha.clone()).or_insert_with(|| bytes.to_vec());
        Ok((sha, bytes.len()))
    }

    fn get_blob(&mut self, sha256: &str) -> Result<Option<Vec<u8>>, StoreError> {
        let mut db = self.db.db.lock().unwrap();
        db.reachable(&self.node)?;
        Ok(db.blobs.get(sha256).cloned())
    }

}

impl SimStore {
    /// One checkpoint, all or nothing: the image (or, by entity, the image
    /// without its entities and the changed rows), then the log trimmed.
    fn write(
        &mut self,
        lsn: Lsn,
        image: &Durable,
        changed: Option<(&[(EntityKey, Entity)], &[EntityKey])>,
    ) -> Result<(), StoreError> {
        let io = |e: serde_json::Error| StoreError::Io(e.to_string());
        let (changed, deleted) = match changed {
            Some((c, d)) => (Some(c), d),
            None => (None, &[][..]),
        };
        let bytes = serde_json::to_vec(image).map_err(io)?;
        let rows: Vec<(EntityKey, Vec<u8>)> = changed
            .unwrap_or_default()
            .iter()
            .map(|(k, e)| Ok((k.clone(), serde_json::to_vec(e).map_err(io)?)))
            .collect::<Result<_, StoreError>>()?;
        let mut db = self.db.db.lock().unwrap();
        db.reachable(&self.node)?;
        let prev = db.checkpoint.as_ref().map_or(0, |c| c.0);
        self.since_checkpoint = 0;
        if prev >= lsn {
            return Ok(()); // a deposed node is late: keep the newer one
        }
        assert!(
            db.log.contains_key(&lsn),
            "a checkpoint covers records that are in the log"
        );
        db.stats.image_bytes += bytes.len() as u64;
        db.checkpoint = Some((lsn, bytes));
        if changed.is_none() {
            db.entities.clear();
        }
        for (k, body) in rows {
            db.stats.entity_bytes += body.len() as u64;
            db.entities.insert(k, body);
        }
        for k in deleted {
            db.entities.remove(k);
        }
        db.log = db.log.split_off(&(prev + 1));
        db.stats.checkpoints += 1;
        Ok(())
    }
}

impl Leadership for SimStore {
    fn acquire(&mut self, node: &str, addr: &str, ttl_ms: u64) -> Result<Leader, StoreError> {
        let mut db = self.db.db.lock().unwrap();
        db.reachable(&self.node)?;
        let now = db.now;
        let free = db
            .leader
            .as_ref()
            .is_none_or(|l| l.node == node || l.expires_at <= now);
        if free {
            let term = match &db.leader {
                Some(l) if l.node == node => l.term,
                Some(l) => l.term + 1,
                None => 1,
            };
            db.leader = Some(LeaderRow {
                node: node.into(),
                addr: addr.into(),
                expires_at: now + ttl_ms,
                term,
            });
        }
        let l = db.leader.as_ref().unwrap();
        Ok(Leader {
            node: l.node.clone(),
            addr: l.addr.clone(),
            term: l.term,
        })
    }

    fn release(&mut self, node: &str) -> Result<(), StoreError> {
        let mut db = self.db.db.lock().unwrap();
        db.reachable(&self.node)?;
        let now = db.now;
        if let Some(l) = db.leader.as_mut().filter(|l| l.node == node) {
            l.expires_at = now;
        }
        Ok(())
    }
}
