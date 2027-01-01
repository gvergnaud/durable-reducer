//! durable-reducer's engine: a durable store and scheduler for entities whose
//! logic is a reducer `(state, action) -> (state, effects)` run by workers.
//!
//! - [`model`]: plain data (entities, records, wire types).
//! - [`engine`]: the deterministic core (`decide_*` and `apply`).
//! - [`store`]: the storage port (a log of records at LSNs, checkpoints,
//!   leader election), with the file WAL ([`wal`] on a [`disk`]) and a
//!   simulated shared database ([`simstore`]) as adapters.
//! - [`node`]: the shell: gated replies, group commit, roles.

pub mod disk;
pub mod engine;
pub mod model;
pub mod node;
pub mod partitioned;
pub mod simstore;
pub mod store;
pub mod wal;

pub use engine::{CheckpointImage, Config, Engine, EngineError, UpdateReply};
pub use model::*;
pub use partitioned::*;
pub use node::{flush_and_checkpoint, page_timers, Batch, Core, Gated, Node, NodeError, Role};
pub use store::{Leader, Leadership, Lsn, Recovered, Store, StoreError, Tail};
pub use wal::{Wal, WalConfig};
