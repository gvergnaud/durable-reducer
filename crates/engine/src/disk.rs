//! The disk port and its two adapters: real files, and a simulated disk that
//! models what survives a power loss (only synced bytes and synced directory
//! entries), torn writes and fsync failures.

use rand::{Rng, SeedableRng};
use rand_chacha::ChaCha8Rng;
use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

pub trait Disk: Send {
    fn list(&self) -> io::Result<Vec<String>>;
    fn read(&self, name: &str) -> io::Result<Vec<u8>>;
    /// Append to a file, creating it if needed. Not durable until `sync`.
    fn append(&mut self, name: &str, data: &[u8]) -> io::Result<()>;
    /// Make the file's content durable (fsync). An error is fatal: the caller
    /// must crash, never retry (the kernel may have dropped the dirty pages).
    fn sync(&mut self, name: &str) -> io::Result<()>;
    fn truncate(&mut self, name: &str, len: u64) -> io::Result<()>;
    /// Create or replace a file with this content. Not durable until `sync`.
    fn write(&mut self, name: &str, data: &[u8]) -> io::Result<()>;
    fn rename(&mut self, from: &str, to: &str) -> io::Result<()>;
    fn remove(&mut self, name: &str) -> io::Result<()>;
    /// Make creations, renames and removals durable (fsync of the directory).
    fn sync_dir(&mut self) -> io::Result<()>;
}

#[cfg(unix)]
fn plain_fsync(file: &File) -> io::Result<()> {
    use std::os::fd::AsRawFd;
    extern "C" {
        fn fsync(fd: i32) -> i32;
    }
    // SAFETY: the descriptor is open for as long as `file` lives.
    if unsafe { fsync(file.as_raw_fd()) } == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

#[cfg(not(unix))]
fn plain_fsync(file: &File) -> io::Result<()> {
    file.sync_all()
}

// ---------------------------------------------------------------------------
// Real files
// ---------------------------------------------------------------------------

pub struct FsDisk {
    dir: PathBuf,
    open: BTreeMap<String, File>,
    plain_sync: bool,
}

impl FsDisk {
    pub fn open(dir: impl Into<PathBuf>) -> io::Result<Self> {
        let dir = dir.into();
        fs::create_dir_all(&dir)?;
        Ok(Self {
            dir,
            open: BTreeMap::new(),
            plain_sync: false,
        })
    }

    /// Sync with a plain `fsync(2)`, as SQLite and Postgres do by default:
    /// on macOS it reaches the drive but not past its cache, so a power loss
    /// can lose the last commits (a crash of the process or of the OS does
    /// not). Elsewhere it is the same sync. For benchmarks against stores
    /// that sync that way; the default stays the full sync.
    pub fn with_plain_sync(mut self) -> Self {
        self.plain_sync = true;
        self
    }

    fn handle(&mut self, name: &str) -> io::Result<&mut File> {
        if !self.open.contains_key(name) {
            let f = OpenOptions::new()
                .create(true)
                .append(true)
                .open(self.dir.join(name))?;
            self.open.insert(name.to_string(), f);
        }
        Ok(self.open.get_mut(name).unwrap())
    }
}

impl Disk for FsDisk {
    fn list(&self) -> io::Result<Vec<String>> {
        let mut names = Vec::new();
        for entry in fs::read_dir(&self.dir)? {
            let entry = entry?;
            if entry.file_type()?.is_file() {
                names.push(entry.file_name().to_string_lossy().into_owned());
            }
        }
        names.sort();
        Ok(names)
    }

    fn read(&self, name: &str) -> io::Result<Vec<u8>> {
        fs::read(self.dir.join(name))
    }

    fn append(&mut self, name: &str, data: &[u8]) -> io::Result<()> {
        self.handle(name)?.write_all(data)
    }

    fn sync(&mut self, name: &str) -> io::Result<()> {
        // On macOS, std's sync_all issues F_FULLFSYNC, which also flushes the
        // drive's cache; a plain fsync there does not survive a power loss.
        let plain = self.plain_sync;
        let file = self.handle(name)?;
        if plain {
            return plain_fsync(file);
        }
        file.sync_all()
    }

    fn truncate(&mut self, name: &str, len: u64) -> io::Result<()> {
        self.handle(name)?.set_len(len)
    }

    fn write(&mut self, name: &str, data: &[u8]) -> io::Result<()> {
        self.open.remove(name);
        let mut f = File::create(self.dir.join(name))?;
        f.write_all(data)?;
        self.open.insert(name.to_string(), f);
        Ok(())
    }

    fn rename(&mut self, from: &str, to: &str) -> io::Result<()> {
        self.open.remove(from);
        self.open.remove(to);
        fs::rename(self.dir.join(from), self.dir.join(to))
    }

    fn remove(&mut self, name: &str) -> io::Result<()> {
        self.open.remove(name);
        match fs::remove_file(self.dir.join(name)) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
            other => other,
        }
    }

    fn sync_dir(&mut self) -> io::Result<()> {
        File::open(&self.dir)?.sync_all()
    }
}

// ---------------------------------------------------------------------------
// Simulated disk
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, Default)]
struct SimFile {
    /// What reads see now.
    current: Vec<u8>,
    /// What survives a crash.
    durable: Vec<u8>,
}

#[derive(Debug)]
struct SimFs {
    files: Vec<SimFile>,
    /// Directory entries as seen now, and as they survive a crash.
    names: BTreeMap<String, usize>,
    durable_names: BTreeMap<String, usize>,
    rng: ChaCha8Rng,
    fsync_fail_rate: f64,
    torn_write_rate: f64,
    pub fsync_failures: u64,
    pub syncs: u64,
}

/// A disk shared between the node under test and the simulator, which can
/// crash it at any point. Cloning shares the same disk.
#[derive(Clone, Debug)]
pub struct SimDisk {
    fs: Arc<Mutex<SimFs>>,
}

#[derive(Clone, Debug, Default)]
pub struct SimDiskStats {
    pub syncs: u64,
    pub fsync_failures: u64,
}

impl SimDisk {
    pub fn new(seed: u64) -> Self {
        Self {
            fs: Arc::new(Mutex::new(SimFs {
                files: Vec::new(),
                names: BTreeMap::new(),
                durable_names: BTreeMap::new(),
                rng: ChaCha8Rng::seed_from_u64(seed),
                fsync_fail_rate: 0.0,
                torn_write_rate: 0.0,
                fsync_failures: 0,
                syncs: 0,
            })),
        }
    }

    pub fn set_faults(&self, fsync_fail_rate: f64, torn_write_rate: f64) {
        let mut fs = self.fs.lock().unwrap();
        fs.fsync_fail_rate = fsync_fail_rate;
        fs.torn_write_rate = torn_write_rate;
    }

    pub fn stats(&self) -> SimDiskStats {
        let fs = self.fs.lock().unwrap();
        SimDiskStats {
            syncs: fs.syncs,
            fsync_failures: fs.fsync_failures,
        }
    }

    /// Power loss: every unsynced byte may or may not have reached the disk.
    /// A random prefix of each file's unsynced tail survives, and the last
    /// surviving bytes may be garbage (a torn sector).
    pub fn crash(&self) {
        let mut fs = self.fs.lock().unwrap();
        let fs = &mut *fs;
        let durable_names = fs.durable_names.clone();
        for &id in durable_names.values() {
            let file = &mut fs.files[id];
            let mut survived = file.durable.clone();
            if file.current.len() > file.durable.len() && file.current.starts_with(&file.durable) {
                let tail = &file.current[file.durable.len()..];
                let kept = fs.rng.gen_range(0..=tail.len());
                survived.extend_from_slice(&tail[..kept]);
                if kept > 0 && fs.rng.gen_bool(fs.torn_write_rate) {
                    let n = survived.len();
                    let garble = fs.rng.gen_range(1..=kept.min(16));
                    for b in &mut survived[n - garble..] {
                        *b = fs.rng.gen();
                    }
                }
            }
            file.current = survived.clone();
            file.durable = survived;
        }
        fs.names = durable_names;
    }

    fn with<T>(&self, f: impl FnOnce(&mut SimFs) -> T) -> T {
        f(&mut self.fs.lock().unwrap())
    }
}

fn not_found(name: &str) -> io::Error {
    io::Error::new(io::ErrorKind::NotFound, name.to_string())
}

impl SimFs {
    fn id(&self, name: &str) -> io::Result<usize> {
        self.names.get(name).copied().ok_or_else(|| not_found(name))
    }

    fn create(&mut self, name: &str) -> usize {
        self.files.push(SimFile::default());
        let id = self.files.len() - 1;
        self.names.insert(name.to_string(), id);
        id
    }

    fn fail_sync(&mut self) -> bool {
        self.syncs += 1;
        let fail = self.rng.gen_bool(self.fsync_fail_rate);
        if fail {
            self.fsync_failures += 1;
        }
        fail
    }
}

impl Disk for SimDisk {
    fn list(&self) -> io::Result<Vec<String>> {
        Ok(self.with(|fs| fs.names.keys().cloned().collect()))
    }

    fn read(&self, name: &str) -> io::Result<Vec<u8>> {
        self.with(|fs| Ok(fs.files[fs.id(name)?].current.clone()))
    }

    fn append(&mut self, name: &str, data: &[u8]) -> io::Result<()> {
        self.with(|fs| {
            let id = match fs.id(name) {
                Ok(id) => id,
                Err(_) => fs.create(name),
            };
            fs.files[id].current.extend_from_slice(data);
            Ok(())
        })
    }

    fn sync(&mut self, name: &str) -> io::Result<()> {
        self.with(|fs| {
            let id = fs.id(name)?;
            if fs.fail_sync() {
                // fsyncgate: the dirty pages may be dropped; some of the
                // unsynced bytes are lost even without a crash.
                let file = &mut fs.files[id];
                if file.current.len() > file.durable.len() {
                    let keep = file.durable.len()
                        + fs.rng
                            .gen_range(0..=file.current.len() - file.durable.len());
                    fs.files[id].current.truncate(keep);
                }
                return Err(io::Error::other("simulated fsync failure"));
            }
            let file = &mut fs.files[id];
            file.durable = file.current.clone();
            Ok(())
        })
    }

    fn truncate(&mut self, name: &str, len: u64) -> io::Result<()> {
        self.with(|fs| {
            let id = fs.id(name)?;
            fs.files[id].current.truncate(len as usize);
            Ok(())
        })
    }

    fn write(&mut self, name: &str, data: &[u8]) -> io::Result<()> {
        self.with(|fs| {
            let id = fs.create(name);
            fs.files[id].current = data.to_vec();
            Ok(())
        })
    }

    fn rename(&mut self, from: &str, to: &str) -> io::Result<()> {
        self.with(|fs| {
            let id = fs.id(from)?;
            fs.names.remove(from);
            fs.names.insert(to.to_string(), id);
            Ok(())
        })
    }

    fn remove(&mut self, name: &str) -> io::Result<()> {
        self.with(|fs| {
            fs.names.remove(name);
            Ok(())
        })
    }

    fn sync_dir(&mut self) -> io::Result<()> {
        self.with(|fs| {
            if fs.fail_sync() {
                return Err(io::Error::other("simulated directory fsync failure"));
            }
            fs.durable_names = fs.names.clone();
            Ok(())
        })
    }
}
