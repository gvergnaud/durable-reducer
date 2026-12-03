//! The write-ahead log: segment files of checksummed records, plus a
//! checkpoint of the engine's durable image that bounds recovery.
//!
//! Frame: `[len: u32 LE][crc32(json): u32 LE][json]`.
//!
//! Recovery reads the checkpoint, then the segments after it. A bad frame at
//! the tail of the last segment is a torn write that was never acknowledged:
//! it is truncated. A bad frame anywhere else is corruption: we refuse to start.

use crate::disk::Disk;
use crate::model::{Durable, Record};
use serde::{Deserialize, Serialize};
use std::io;

const CHECKPOINT: &str = "checkpoint";
const CHECKPOINT_TMP: &str = "checkpoint.tmp";

#[derive(Debug, thiserror::Error)]
pub enum WalError {
    #[error("io: {0}")]
    Io(#[from] io::Error),
    #[error("corrupt log: {0}")]
    Corrupt(String),
}

#[derive(Clone, Debug)]
pub struct WalConfig {
    pub checkpoint_every_records: u64,
    pub checkpoint_every_bytes: u64,
}

impl Default for WalConfig {
    fn default() -> Self {
        Self { checkpoint_every_records: 50_000, checkpoint_every_bytes: 64 << 20 }
    }
}

#[derive(Serialize, Deserialize)]
struct Checkpoint {
    /// The first segment not covered by this image.
    next_segment: u64,
    durable: Durable,
}

pub struct Recovered {
    pub durable: Durable,
    pub records: Vec<Record>,
    /// Bytes of torn tail dropped from the last segment.
    pub truncated_bytes: u64,
}

pub struct Wal<D: Disk> {
    disk: D,
    cfg: WalConfig,
    segment: u64,
    segment_created: bool,
    bytes_since_checkpoint: u64,
    records_since_checkpoint: u64,
}

fn segment_name(n: u64) -> String {
    format!("wal-{n:016}.log")
}

fn segment_index(name: &str) -> Option<u64> {
    name.strip_prefix("wal-")?.strip_suffix(".log")?.parse().ok()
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
        let Some(body) = buf.get(at + 8..at + 8 + len) else { break };
        if crc32fast::hash(body) != crc {
            break;
        }
        frames.push(body);
        at += 8 + len;
    }
    (frames, at)
}

impl<D: Disk> Wal<D> {
    pub fn open(mut disk: D, cfg: WalConfig) -> Result<(Self, Recovered), WalError> {
        let names = disk.list()?;
        if names.iter().any(|n| n == CHECKPOINT_TMP) {
            disk.remove(CHECKPOINT_TMP)?;
        }
        let (durable, next_segment) = if names.iter().any(|n| n == CHECKPOINT) {
            let buf = disk.read(CHECKPOINT)?;
            let (frames, len) = read_frames(&buf);
            if frames.len() != 1 || len != buf.len() {
                return Err(WalError::Corrupt("checkpoint frame is damaged".into()));
            }
            let cp: Checkpoint = serde_json::from_slice(frames[0])
                .map_err(|e| WalError::Corrupt(format!("checkpoint: {e}")))?;
            (cp.durable, cp.next_segment)
        } else {
            (Durable::default(), 0)
        };

        let mut segments: Vec<u64> = names.iter().filter_map(|n| segment_index(n)).collect();
        segments.sort_unstable();
        for &old in segments.iter().filter(|&&s| s < next_segment) {
            disk.remove(&segment_name(old))?;
        }
        segments.retain(|&s| s >= next_segment);

        let mut records = Vec::new();
        let mut truncated_bytes = 0;
        for (i, &seg) in segments.iter().enumerate() {
            let name = segment_name(seg);
            let buf = disk.read(&name)?;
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
                    return Err(WalError::Corrupt(format!(
                        "{name}: bad frame at byte {parsed} of {} in a sealed segment",
                        buf.len()
                    )));
                }
                truncated_bytes = (buf.len() - parsed) as u64;
                disk.truncate(&name, parsed as u64)?;
                disk.sync(&name)?;
            }
        }

        // Always continue in a fresh segment: a recovered one is sealed.
        let segment = segments.last().map_or(next_segment, |s| s + 1);
        let wal = Self {
            disk,
            cfg,
            segment,
            segment_created: false,
            bytes_since_checkpoint: 0,
            records_since_checkpoint: records.len() as u64,
        };
        Ok((wal, Recovered { durable, records, truncated_bytes }))
    }

    /// Append records and fsync. Returns only when they are durable.
    pub fn append(&mut self, records: &[Record]) -> io::Result<()> {
        if records.is_empty() {
            return Ok(());
        }
        let mut buf = Vec::new();
        for r in records {
            let json = serde_json::to_vec(r).map_err(io::Error::other)?;
            buf.extend_from_slice(&frame(&json));
        }
        let name = segment_name(self.segment);
        self.disk.append(&name, &buf)?;
        self.disk.sync(&name)?;
        if !self.segment_created {
            // The new file's directory entry must be durable too.
            self.disk.sync_dir()?;
            self.segment_created = true;
        }
        self.bytes_since_checkpoint += buf.len() as u64;
        self.records_since_checkpoint += records.len() as u64;
        Ok(())
    }

    pub fn needs_checkpoint(&self) -> bool {
        self.records_since_checkpoint >= self.cfg.checkpoint_every_records
            || self.bytes_since_checkpoint >= self.cfg.checkpoint_every_bytes
    }

    /// Write the durable image atomically (tmp, fsync, rename, fsync dir),
    /// then drop the segments it covers.
    pub fn checkpoint(&mut self, durable: &Durable) -> io::Result<()> {
        let next_segment = self.segment + 1;
        let cp = Checkpoint { next_segment, durable: durable.clone() };
        let json = serde_json::to_vec(&cp).map_err(io::Error::other)?;
        self.disk.write(CHECKPOINT_TMP, &frame(&json))?;
        self.disk.sync(CHECKPOINT_TMP)?;
        self.disk.rename(CHECKPOINT_TMP, CHECKPOINT)?;
        self.disk.sync_dir()?;
        for name in self.disk.list()? {
            if segment_index(&name).is_some_and(|s| s < next_segment) {
                self.disk.remove(&name)?;
            }
        }
        self.segment = next_segment;
        self.segment_created = false;
        self.bytes_since_checkpoint = 0;
        self.records_since_checkpoint = 0;
        Ok(())
    }
}
