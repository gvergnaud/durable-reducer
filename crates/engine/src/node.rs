//! The imperative shell around the engine: decide, persist (fsync), apply,
//! reply. Crash-only: once a write or an fsync fails, the node is down for
//! good and must be reopened from disk. It never retries an fsync.

use crate::disk::Disk;
use crate::engine::{Config, Engine, EngineError, Plan, UpdateReply};
use crate::model::*;
use crate::wal::{Wal, WalConfig, WalError};

#[derive(Debug, thiserror::Error)]
pub enum NodeError {
    #[error(transparent)]
    Rejected(#[from] EngineError),
    #[error("node is down: {0}")]
    Down(String),
}

pub struct Node<D: Disk> {
    pub engine: Engine,
    wal: Wal<D>,
    down: Option<String>,
    pub recovered_records: usize,
    pub truncated_bytes: u64,
}

impl<D: Disk> Node<D> {
    /// Recover from disk and start a new epoch.
    pub fn open(disk: D, cfg: Config, wal_cfg: WalConfig) -> Result<Self, NodeError> {
        let (wal, rec) = Wal::open(disk, wal_cfg).map_err(|e| match e {
            WalError::Io(e) => NodeError::Down(format!("recovery: {e}")),
            WalError::Corrupt(m) => NodeError::Down(format!("recovery: corrupt: {m}")),
        })?;
        let mut engine = Engine::new(rec.durable, cfg);
        for r in &rec.records {
            engine.apply(r);
        }
        let mut node = Self {
            engine,
            wal,
            down: None,
            recovered_records: rec.records.len(),
            truncated_bytes: rec.truncated_bytes,
        };
        let epoch = node.engine.decide_epoch();
        node.run(epoch)?;
        Ok(node)
    }

    pub fn is_down(&self) -> Option<&str> {
        self.down.as_deref()
    }

    fn alive(&self) -> Result<(), NodeError> {
        match &self.down {
            Some(why) => Err(NodeError::Down(why.clone())),
            None => Ok(()),
        }
    }

    fn run<R>(&mut self, plan: Plan<R>) -> Result<R, NodeError> {
        self.alive()?;
        if !plan.records.is_empty() {
            if let Err(e) = self.wal.append(&plan.records) {
                let why = format!("wal append failed: {e}");
                self.down = Some(why.clone());
                return Err(NodeError::Down(why));
            }
            for r in &plan.records {
                self.engine.apply(r);
            }
            if self.wal.needs_checkpoint() {
                // The records are already durable, so the reply stands; but
                // a failed checkpoint still takes the node down.
                if let Err(e) = self.wal.checkpoint(&self.engine.d) {
                    self.down = Some(format!("checkpoint failed: {e}"));
                }
            }
        }
        Ok(plan.reply)
    }

    pub fn send(
        &mut self,
        now: Millis,
        entity: &EntityKey,
        action: Action,
        dedup_key: Option<String>,
    ) -> Result<SendReply, NodeError> {
        self.alive()?;
        let plan = self.engine.decide_send(now, entity, action, dedup_key)?;
        self.run(plan)
    }

    pub fn update(
        &mut self,
        now: Millis,
        entity: &EntityKey,
        action: Action,
        update_id: String,
    ) -> Result<UpdateReply, NodeError> {
        self.alive()?;
        let plan = self.engine.decide_update(now, entity, action, update_id)?;
        self.run(plan)
    }

    pub fn update_status(&self, update_id: &str) -> Result<Option<UpdateReply>, NodeError> {
        self.alive()?;
        Ok(self.engine.update_status(update_id))
    }

    pub fn poll_activation(
        &mut self,
        now: Millis,
        worker: &str,
        types: &[String],
    ) -> Result<Option<Activation>, NodeError> {
        self.alive()?;
        Ok(self.engine.poll_activation(now, worker, types))
    }

    pub fn rehydrate(&self, entity: &EntityKey) -> Result<Rehydration, NodeError> {
        self.alive()?;
        Ok(self.engine.rehydrate(entity))
    }

    pub fn commit(&mut self, now: Millis, req: CommitRequest) -> Result<CommitReply, NodeError> {
        self.alive()?;
        let plan = self.engine.decide_commit(now, req)?;
        self.run(plan)
    }

    pub fn snapshot(
        &mut self,
        now: Millis,
        entity: &EntityKey,
        version: u64,
        blob: StateBlob,
    ) -> Result<bool, NodeError> {
        self.alive()?;
        let plan = self.engine.decide_snapshot(now, entity, version, blob)?;
        self.run(plan)
    }

    pub fn block(&mut self, now: Millis, entity: &EntityKey, reason: String) -> Result<(), NodeError> {
        self.alive()?;
        let plan = self.engine.decide_block(now, entity, reason)?;
        self.run(plan)
    }

    pub fn unblock(&mut self, now: Millis, entity: &EntityKey) -> Result<(), NodeError> {
        self.alive()?;
        let plan = self.engine.decide_unblock(now, entity)?;
        self.run(plan)
    }

    pub fn poll_effect(
        &mut self,
        now: Millis,
        worker: &str,
        types: &[String],
    ) -> Result<Option<EffectTask>, NodeError> {
        self.alive()?;
        Ok(self.engine.poll_effect(now, worker, types))
    }

    pub fn heartbeat_effect(&mut self, now: Millis, effect_id: &str, attempt: u32) -> Result<bool, NodeError> {
        self.alive()?;
        Ok(self.engine.heartbeat_effect(now, effect_id, attempt))
    }

    pub fn complete_effect(
        &mut self,
        now: Millis,
        effect_id: &str,
        attempt: u32,
        result: EffectResult,
    ) -> Result<bool, NodeError> {
        self.alive()?;
        let plan = self.engine.decide_complete_effect(now, effect_id, attempt, result);
        self.run(plan)
    }

    pub fn tick(&mut self, now: Millis) -> Result<(), NodeError> {
        self.alive()?;
        let plan = self.engine.decide_tick(now);
        self.run(plan)
    }

    pub fn entity_view(&self, entity: &EntityKey) -> Result<Option<EntityView>, NodeError> {
        self.alive()?;
        Ok(self.engine.entity_view(entity))
    }

    pub fn journal(&self, entity: &EntityKey) -> Result<Vec<JournalEntry>, NodeError> {
        self.alive()?;
        Ok(self.engine.journal_of(entity))
    }
}
