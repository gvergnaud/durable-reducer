//! The write-ahead log: segment files of checksummed records, plus a
//! checkpoint of the engine's durable image that bounds recovery. The
//! single-node adapter of the `Store` port, on a real or simulated disk.
//!
//! Frame: `[len: u32 LE][crc32(json): u32 LE][json]`.
//!
//! Recovery reads the checkpoint, then the segments after it. A bad frame at
//! the tail of the last segment is a torn write that was never acknowledged:
//! it is truncated. A bad frame anywhere else is corruption: we refuse to start.
//!
//! Positions: the checkpoint stores the LSN it covers; the records after it
//! are at the next LSNs, in segment order.

use crate::disk::Disk;
use crate::model::{log_changes, Durable, EntityKey, Record};
use crate::partitioned::{decode_cbor, encode_cbor, sha256_hex, EntityLogEntry, EntityLogPage, LogChange};
use std::collections::BTreeMap;
use crate::store::{BytesWritten, Lsn, Recovered, Store, StoreError, Tail};
use serde::{Deserialize, Serialize};
use std::io;

const CHECKPOINT: &str = "checkpoint";
const CHECKPOINT_TMP: &str = "checkpoint.tmp";

#[derive(Clone, Debug)]
pub struct WalConfig {
    pub checkpoint_every_records: u64,
    pub checkpoint_every_bytes: u64,
    /// A new image once the WAL since the last one passes this many times
    /// that image's size (and `checkpoint_tail_min_bytes`): the disk then
    /// holds at most about (1 + factor) images. 0: only the two bounds above.
    pub checkpoint_tail_factor: u64,
    pub checkpoint_tail_min_bytes: u64,
}

impl Default for WalConfig {
    fn default() -> Self {
        Self {
            checkpoint_every_records: 50_000,
            checkpoint_every_bytes: 64 << 20,
            checkpoint_tail_factor: 1,
            checkpoint_tail_min_bytes: 1 << 20,
        }
    }
}

#[derive(Serialize, Deserialize)]
struct Checkpoint {
    /// The first segment not covered by this image.
    next_segment: u64,
    /// The position of the last record folded into this image.
    #[serde(default)]
    lsn: Lsn,
    durable: Durable,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    entity_logs: Vec<(EntityKey, String, Vec<(u64, Vec<u8>)>)>,
}

pub struct Wal<D: Disk> {
    disk: D,
    cfg: WalConfig,
    segment: u64,
    segment_created: bool,
    /// The position of the last record written (or recovered).
    last: Lsn,
    recovered: bool,
    bytes_since_checkpoint: u64,
    records_since_checkpoint: u64,
    /// The size of the last image written (or recovered).
    image_bytes: u64,
    written: BytesWritten,
    entity_logs: BTreeMap<(EntityKey, String), BTreeMap<u64, Vec<u8>>>,
}

fn segment_name(n: u64) -> String {
    format!("wal-{n:016}.log")
}

fn segment_index(name: &str) -> Option<u64> {
    name.strip_prefix("wal-")?
        .strip_suffix(".log")?
        .parse()
        .ok()
}

pub fn frame(json: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(json.len() + 8);
    out.extend_from_slice(&(json.len() as u32).to_le_bytes());
    out.extend_from_slice(&crc32fast::hash(json).to_le_bytes());
    out.extend_from_slice(json);
    out
}

/// The valid frames at the start of `buf`, and the length they span.
fn read_frames(buf: &[u8]) -> (Vec<&[u8]>, usize) {
    let mut frames = Vec::new();
    let mut at = 0;
    while buf.len() - at >= 8 {
        let len = u32::from_le_bytes(buf[at..at + 4].try_into().unwrap()) as usize;
        let crc = u32::from_le_bytes(buf[at + 4..at + 8].try_into().unwrap());
        let Some(body) = buf.get(at + 8..at + 8 + len) else {
            break;
        };
        if crc32fast::hash(body) != crc {
            break;
        }
        frames.push(body);
        at += 8 + len;
    }
    (frames, at)
}

fn io(e: io::Error) -> StoreError {
    StoreError::Io(e.to_string())
}

impl<D: Disk> Wal<D> {
    /// A WAL on this disk. Nothing is read until `recover`.
    pub fn new(disk: D, cfg: WalConfig) -> Self {
        Self {
            disk,
            cfg,
            segment: 0,
            segment_created: false,
            last: 0,
            recovered: false,
            bytes_since_checkpoint: 0,
            records_since_checkpoint: 0,
            image_bytes: 0,
            written: BytesWritten::default(),
            entity_logs: BTreeMap::new(),
        }
    }

    fn apply_log_change(&mut self, change: LogChange) {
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

    fn read_all(&mut self) -> Result<Recovered, StoreError> {
        let names = self.disk.list().map_err(io)?;
        if names.iter().any(|n| n == CHECKPOINT_TMP) {
            self.disk.remove(CHECKPOINT_TMP).map_err(io)?;
        }
        let (durable, next_segment, base) = if names.iter().any(|n| n == CHECKPOINT) {
            let buf = self.disk.read(CHECKPOINT).map_err(io)?;
            let (frames, len) = read_frames(&buf);
            if frames.len() != 1 || len != buf.len() {
                return Err(StoreError::Corrupt("checkpoint frame is damaged".into()));
            }
            let cp: Checkpoint = serde_json::from_slice(frames[0])
                .map_err(|e| StoreError::Corrupt(format!("checkpoint: {e}")))?;
            self.image_bytes = buf.len() as u64;
            self.entity_logs.clear();
            for (entity, log, entries) in cp.entity_logs {
                self.entity_logs
                    .insert((entity, log), entries.into_iter().collect());
            }
            (cp.durable, cp.next_segment, cp.lsn)
        } else {
            self.entity_logs.clear();
            (Durable::default(), 0, 0)
        };

        let mut segments: Vec<u64> = names.iter().filter_map(|n| segment_index(n)).collect();
        segments.sort_unstable();
        for &old in segments.iter().filter(|&&s| s < next_segment) {
            self.disk.remove(&segment_name(old)).map_err(io)?;
        }
        segments.retain(|&s| s >= next_segment);

        let mut records = Vec::new();
        let mut truncated_bytes = 0;
        for (i, &seg) in segments.iter().enumerate() {
            let name = segment_name(seg);
            let buf = self.disk.read(&name).map_err(io)?;
            let (frames, valid) = read_frames(&buf);
            let mut parsed = 0;
            for body in &frames {
                match serde_json::from_slice::<Record>(body) {
                    Ok(r) => {
                        records.push(r);
                        parsed += 8 + body.len();
                    }
                    Err(_) => break,
                }
            }
            debug_assert!(parsed <= valid);
            if parsed < buf.len() {
                if i + 1 != segments.len() {
                    return Err(StoreError::Corrupt(format!(
                        "{name}: bad frame at byte {parsed} of {} in a sealed segment",
                        buf.len()
                    )));
                }
                truncated_bytes = (buf.len() - parsed) as u64;
                self.disk.truncate(&name, parsed as u64).map_err(io)?;
                self.disk.sync(&name).map_err(io)?;
            }
        }

        // Always continue in a fresh segment: a recovered one is sealed.
        self.segment = segments.last().map_or(next_segment, |s| s + 1);
        self.segment_created = false;
        self.bytes_since_checkpoint = 0;
        self.records_since_checkpoint = records.len() as u64;
        for r in &records {
            for change in log_changes(r) {
                self.apply_log_change(change);
            }
        }
        let rec = Recovered {
            base,
            image: durable,
            records,
            truncated_bytes,
        };
        self.last = rec.last();
        Ok(rec)
    }
}

impl<D: Disk> Store for Wal<D> {
    fn recover(&mut self) -> Result<Recovered, StoreError> {
        let rec = self.read_all()?;
        self.recovered = true;
        Ok(rec)
    }

    /// Append records and fsync. Returns only when they are durable.
    fn append(&mut self, first: Lsn, records: &[Record]) -> Result<(), StoreError> {
        assert!(self.recovered, "recover before appending");
        if first != self.last + 1 {
            // One process owns a data dir: a gap or an overlap is a bug.
            return Err(StoreError::Fenced(format!(
                "append at {first}, log ends at {}",
                self.last
            )));
        }
        if records.is_empty() {
            return Ok(());
        }
        let mut buf = Vec::new();
        for r in records {
            let json = serde_json::to_vec(r).map_err(|e| StoreError::Io(e.to_string()))?;
            buf.extend_from_slice(&frame(&json));
        }
        let name = segment_name(self.segment);
        self.disk.append(&name, &buf).map_err(io)?;
        self.disk.sync(&name).map_err(io)?;
        if !self.segment_created {
            // The new file's directory entry must be durable too.
            self.disk.sync_dir().map_err(io)?;
            self.segment_created = true;
        }
        for r in records {
            for change in log_changes(r) {
                self.apply_log_change(change);
            }
        }
        self.last += records.len() as Lsn;
        self.written.log += buf.len() as u64;
        self.bytes_since_checkpoint += buf.len() as u64;
        self.records_since_checkpoint += records.len() as u64;
        Ok(())
    }

    /// One process owns a data dir: there are no followers.
    fn read_after(&mut self, _after: Lsn, _max: usize) -> Result<Tail, StoreError> {
        Err(StoreError::Io("a file WAL has no followers".into()))
    }

    fn bytes_written(&self) -> BytesWritten {
        self.written
    }

    fn wants_checkpoint(&self) -> bool {
        let tail_bound = (self.cfg.checkpoint_tail_factor > 0).then(|| {
            (self.cfg.checkpoint_tail_factor.saturating_mul(self.image_bytes))
                .max(self.cfg.checkpoint_tail_min_bytes)
        });
        self.records_since_checkpoint >= self.cfg.checkpoint_every_records
            || self.bytes_since_checkpoint >= self.cfg.checkpoint_every_bytes
            || tail_bound.is_some_and(|bound| self.bytes_since_checkpoint >= bound)
    }

    /// Write the durable image atomically (tmp, fsync, rename, fsync dir),
    /// then drop the segments it covers.
    fn checkpoint(&mut self, lsn: Lsn, durable: &Durable) -> Result<(), StoreError> {
        assert_eq!(lsn, self.last, "a checkpoint covers every record written");
        let next_segment = self.segment + 1;
        let entity_logs = self
            .entity_logs
            .iter()
            .map(|((e, l), m)| {
                (
                    e.clone(),
                    l.clone(),
                    m.iter().map(|(&seq, b)| (seq, b.clone())).collect(),
                )
            })
            .collect();
        let cp = Checkpoint {
            next_segment,
            lsn,
            durable: durable.clone(),
            entity_logs,
        };
        let json = serde_json::to_vec(&cp).map_err(|e| StoreError::Io(e.to_string()))?;
        let image = frame(&json);
        self.disk.write(CHECKPOINT_TMP, &image).map_err(io)?;
        self.disk.sync(CHECKPOINT_TMP).map_err(io)?;
        self.disk.rename(CHECKPOINT_TMP, CHECKPOINT).map_err(io)?;
        self.disk.sync_dir().map_err(io)?;
        for name in self.disk.list().map_err(io)? {
            if segment_index(&name).is_some_and(|s| s < next_segment) {
                self.disk.remove(&name).map_err(io)?;
            }
        }
        self.segment = next_segment;
        self.segment_created = false;
        self.bytes_since_checkpoint = 0;
        self.records_since_checkpoint = 0;
        self.image_bytes = image.len() as u64;
        self.written.images += image.len() as u64;
        self.written.image_count += 1;
        Ok(())
    }

    fn read_entity_log(
        &mut self,
        entity: &EntityKey,
        log: &str,
        from_seq: u64,
        limit: usize,
    ) -> Result<EntityLogPage, StoreError> {
        let Some(map) = self.entity_logs.get(&(entity.clone(), log.to_string())) else {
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
        let sha = sha256_hex(bytes);
        let name = format!("blob-{sha}.bin");
        let existing = self.disk.list().map_err(io)?;
        if !existing.iter().any(|n| n == &name) {
            let tmp = format!("{name}.tmp");
            self.disk.write(&tmp, bytes).map_err(io)?;
            self.disk.sync(&tmp).map_err(io)?;
            self.disk.rename(&tmp, &name).map_err(io)?;
            self.disk.sync_dir().map_err(io)?;
        }
        Ok((sha, bytes.len()))
    }

    fn get_blob(&mut self, sha256: &str) -> Result<Option<Vec<u8>>, StoreError> {
        if !sha256.bytes().all(|b| b.is_ascii_hexdigit()) || sha256.len() != 64 {
            return Ok(None);
        }
        let name = format!("blob-{sha256}.bin");
        match self.disk.read(&name) {
            Ok(bytes) => Ok(Some(bytes)),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(io(e)),
        }
    }
}
