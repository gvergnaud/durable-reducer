//! Any bytes in a WAL segment or a checkpoint: recovery returns the valid
//! prefix or a typed error (`Corrupt`), never panics.
#![no_main]

use durable_engine::disk::{Disk, SimDisk};
use durable_engine::{Store, Wal, WalConfig};
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let Some((&which, bytes)) = data.split_first() else {
        return;
    };
    let mut disk = SimDisk::new(1);
    let name = match which % 3 {
        0 => "wal-0000000000000000.log",
        1 => "wal-0000000000000001.log",
        _ => "checkpoint",
    };
    disk.append(name, bytes).unwrap();
    disk.sync(name).unwrap();
    let mut wal = Wal::new(disk, WalConfig::default());
    if let Ok(recovered) = wal.recover() {
        // What it recovered folds into an engine without panicking.
        let _ = durable_engine::Core::recover(recovered, durable_engine::Config::default());
    }
});
