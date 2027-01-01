//! The storage port: an ordered log of records at consecutive positions
//! (LSNs), plus checkpoints of the engine's durable image that bound
//! recovery. Two adapters live in this crate (the file WAL, `wal.rs`, on a
//! real or simulated disk; and a simulated shared database, `simstore.rs`);
//! the Postgres adapter lives in `durable-postgres`.
//!
//! The position is the fence. Records are appended at an explicit LSN, and
//! an append whose first LSN is already taken fails with `Fenced` and writes
//! nothing. A node only appends right after the last record it applied, so
//! once another node has written past that point (a new leader writes its
//! `Epoch` record there), every append of the old node is refused, whatever
//! the clocks say.

use crate::engine::CheckpointImage;
use crate::model::{Durable, Entity, EntityKey, Record, Timer, TimerPos};
use crate::partitioned::EntityLogPage;

/// Log sequence number: the position of a record. The first record is 1;
/// 0 means "before everything".
pub type Lsn = u64;

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum StoreError {
    /// Someone else wrote at this position: nothing of this append was
    /// written. The node is deposed.
    #[error("fenced: {0}")]
    Fenced(String),
    /// The outcome is unknown (I/O error, failed fsync, lost connection, a
    /// commit whose reply never came): the records may or may not be
    /// durable. The node must stop and recover from the store.
    #[error("io: {0}")]
    Io(String),
    /// The stored data is damaged: refuse to start rather than lose data.
    #[error("corrupt: {0}")]
    Corrupt(String),
}

/// What recovery reads: the image of the last checkpoint, at `base`, and the
/// records after it, at `base + 1`, `base + 2`, ...
#[derive(Debug, Default)]
pub struct Recovered {
    pub base: Lsn,
    pub image: Durable,
    pub records: Vec<Record>,
    /// Bytes of torn tail dropped (file WAL only).
    pub truncated_bytes: u64,
}

impl Recovered {
    /// The position of the last record.
    pub fn last(&self) -> Lsn {
        self.base + self.records.len() as Lsn
    }
}

/// What a follower reads to catch up from `after`.
#[derive(Debug)]
pub enum Tail {
    /// The records at `after + 1`, `after + 2`, ... (possibly none).
    Records(Vec<Record>),
    /// The records after `after` were folded into a checkpoint and dropped:
    /// start over from this image.
    Reset(Recovered),
}

/// The bytes a store wrote since it opened: records appended, images written.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct BytesWritten {
    pub log: u64,
    pub images: u64,
    pub image_count: u64,
}

pub trait Store: Send {
    /// The last checkpoint and every record after it.
    fn recover(&mut self) -> Result<Recovered, StoreError>;

    /// Write `records` at `first`, `first + 1`, ... all or nothing, durably.
    /// `first` must be the position right after the last record: if it is
    /// taken, the append fails with `Fenced`.
    fn append(&mut self, first: Lsn, records: &[Record]) -> Result<(), StoreError>;

    /// The records after `after`, at most `max` of them, for a follower.
    fn read_after(&mut self, after: Lsn, max: usize) -> Result<Tail, StoreError>;

    /// True when enough was appended since the last checkpoint.
    fn wants_checkpoint(&self) -> bool;

    /// What this store wrote since it opened: a measure, not a state.
    fn bytes_written(&self) -> BytesWritten {
        BytesWritten::default()
    }

    /// Store `image`, the fold of every record up to `lsn` (the last one
    /// appended), and drop the records it covers.
    fn checkpoint(&mut self, lsn: Lsn, image: &Durable) -> Result<(), StoreError>;

    /// Whether this store keeps one row per entity, so that a checkpoint
    /// writes only the entities changed since the last one
    /// (`checkpoint_entities`) instead of the whole image.
    fn checkpoints_by_entity(&self) -> bool {
        false
    }

    /// Per-entity checkpoint at `lsn`: `meta` is the image without its
    /// entities, `changed` the entities changed since the last checkpoint,
    /// `deleted` those expired since (their rows go). Recovery reads `meta` with every row.
    fn checkpoint_entities(
        &mut self,
        lsn: Lsn,
        meta: &Durable,
        changed: &[(EntityKey, Entity)],
        deleted: &[EntityKey],
    ) -> Result<(), StoreError> {
        let _ = (lsn, meta, changed, deleted);
        Err(StoreError::Io("this store does not checkpoint by entity".into()))
    }

    /// Per-entity checkpoints: the rows of `keys` as of the last checkpoint,
    /// for entities memory dropped (`Config::evict_idle_ms`). A key with no
    /// row is left out.
    fn load_entities(&mut self, keys: &[EntityKey]) -> Result<Vec<Entity>, StoreError> {
        let _ = keys;
        Err(StoreError::Io("this store does not load entities".into()))
    }

    /// Entities on demand: recovery with only the entities it needs in the
    /// image (live ones, those of pending effects, those the records after
    /// the checkpoint name), and the keys of the others, all read in one
    /// consistent snapshot. Default: everything in the image.
    fn recover_live(&mut self) -> Result<(Recovered, Vec<EntityKey>), StoreError> {
        Ok((self.recover()?, Vec::new()))
    }

    /// Write a checkpoint made by `Engine::checkpoint_image`.
    fn write_checkpoint(&mut self, lsn: Lsn, image: &CheckpointImage) -> Result<(), StoreError> {
        match image {
            CheckpointImage::Full(d) => self.checkpoint(lsn, d),
            CheckpointImage::ByEntity {
                meta,
                changed,
                deleted,
            } => {
                self.checkpoint_entities(lsn, meta, changed, deleted)
            }
        }
    }

    /// Whether this store keeps every pending timer itself (applying each
    /// appended record's `timer_changes` in the same write), so the engine
    /// can keep only a window of them in memory (`Config::timer_window`).
    fn pages_timers(&self) -> bool {
        false
    }

    /// Paged timers: the pending timers at or after `from`, in firing order,
    /// at most `limit`, as of the last append.
    fn timers_from(&mut self, from: &TimerPos, limit: usize) -> Result<Vec<Timer>, StoreError> {
        let _ = (from, limit);
        Err(StoreError::Io("this store does not page timers".into()))
    }

    /// Paged timers: every pending timer of `entity`, as of the last append.
    fn timers_of(&mut self, entity: &EntityKey) -> Result<Vec<Timer>, StoreError> {
        let _ = entity;
        Err(StoreError::Io("this store does not page timers".into()))
    }

    /// Track 0: indexed range read over a named append log for `entity`.
    fn read_entity_log(
        &mut self,
        entity: &EntityKey,
        log: &str,
        from_seq: u64,
        limit: usize,
    ) -> Result<EntityLogPage, StoreError> {
        let _ = (entity, log, from_seq, limit);
        Err(StoreError::Io("this store does not support entity logs".into()))
    }

    /// Track 0: content-addressed blob write (deduplicated by sha256).
    fn put_blob(&mut self, bytes: &[u8]) -> Result<(String, usize), StoreError> {
        let _ = bytes;
        Err(StoreError::Io("this store does not support blobs".into()))
    }

    /// Track 0: content-addressed blob read by sha256.
    fn get_blob(&mut self, sha256: &str) -> Result<Option<Vec<u8>>, StoreError> {
        let _ = sha256;
        Err(StoreError::Io("this store does not support blobs".into()))
    }
}

/// Leader election for nodes that share a store. Only liveness depends on
/// it: safety comes from the LSN fence above. A lease is granted by the
/// store's own clock, so the nodes' clocks never have to agree.
pub trait Leadership: Send {
    /// Take or renew the leadership for `ttl_ms`. Returns the current leader
    /// (`node` itself when it holds the lease) and its advertised address.
    fn acquire(&mut self, node: &str, addr: &str, ttl_ms: u64) -> Result<Leader, StoreError>;
    /// Give the lease up (graceful shutdown) so another node takes over at once.
    fn release(&mut self, node: &str) -> Result<(), StoreError>;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Leader {
    pub node: String,
    pub addr: String,
    /// How many times the lease changed hands. A leader whose renewal comes
    /// back with another term lost the lease meanwhile (another node may have
    /// led and written), even if it holds it again: it must step down and
    /// catch up, or it would serve reads from a stale core.
    pub term: u64,
}
