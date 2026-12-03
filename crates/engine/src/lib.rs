//! durable-reducer's engine: a durable store and scheduler for entities whose
//! logic is a reducer `(state, action) -> (state, effects)` run by workers.
//!
//! - [`model`]: plain data (entities, records, wire types).
//! - [`engine`]: the deterministic core (`decide_*` and `apply`).
//! - [`wal`] and [`disk`]: the write-ahead log behind a disk port.
//! - [`node`]: the shell that persists before it replies.

pub mod disk;
pub mod engine;
pub mod model;
pub mod node;
pub mod wal;

pub use engine::{Config, Engine, EngineError, UpdateReply};
pub use model::*;
pub use node::{Node, NodeError};
pub use wal::{Wal, WalConfig};
