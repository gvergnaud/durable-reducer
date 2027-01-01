//! The pure reducer model: stateless workers run `(state, action) -> (state', effects[])` on a leased batch,
//! rebuild the state from the snapshot and the log (`rehydrate`), and run the effects the commits ask for. The
//! Agents SDK hosts its Sessions as hosted entities and never comes here; the simulations and the server's
//! failover tests drive this model.

use super::*;

impl Engine {
    /// A reducer commit: the batch's transition, computed by a stateless worker from the snapshot and the log.
    pub(super) fn decide_reducer_commit(
        &self,
        now: Millis,
        e: &Entity,
        lease: &Lease,
        req: CommitRequest,
    ) -> Result<Plan<CommitReply>, EngineError> {
        if req.outcome.active.is_some() || !req.outcome.events.is_empty() {
            return Err(EngineError::Invalid(
                "events and active are for hosted commits".into(),
            ));
        }
        if req.base_version != e.version {
            return Err(EngineError::VersionConflict {
                current: e.version,
                base: req.base_version,
            });
        }
        if req.through_seq != lease.through_seq {
            return Err(EngineError::Invalid(format!(
                "through_seq {} does not match the leased batch ({})",
                req.through_seq, lease.through_seq
            )));
        }
        let batch: Vec<&Item> = e
            .inbox
            .iter()
            .take_while(|i| i.seq <= req.through_seq)
            .collect();
        let expected: BTreeSet<&str> = batch
            .iter()
            .filter_map(|i| i.update_id.as_deref())
            .collect();
        let answered: Vec<&str> = req
            .outcome
            .update_results
            .iter()
            .map(|r| r.update_id.as_str())
            .collect();
        let answered_set: BTreeSet<&str> = answered.iter().copied().collect();
        if answered.len() != answered_set.len() || answered_set != expected {
            return Err(EngineError::Invalid(
                "update results must answer each update of the batch exactly once".into(),
            ));
        }
        let seqs: BTreeSet<u64> = batch.iter().map(|i| i.seq).collect();
        if let Some(r) = req.outcome.rejected.iter().find(|r| !seqs.contains(&r.seq)) {
            return Err(EngineError::Invalid(format!(
                "rejected seq {} is not in the batch",
                r.seq
            )));
        }
        if req.outcome.effects.len() > self.cfg.max_effects_per_commit {
            return Err(EngineError::TooLarge(
                "too many effects in one commit".into(),
            ));
        }
        for fx in &req.outcome.effects {
            if fx.name.is_empty() || fx.retry.max_attempts == 0 {
                return Err(EngineError::Invalid(
                    "effect needs a name and max_attempts >= 1".into(),
                ));
            }
        }
        for s in &req.outcome.sends {
            validate_key(&s.to)?;
            validate_action(&s.action)?;
        }
        for t in &req.outcome.timers {
            validate_action(&t.action)?;
        }
        let version = e.version + 1;
        let snapshot = match req.state {
            Some(blob) => {
                let size = json_len(&blob.state);
                if size > self.cfg.max_state_bytes {
                    return Err(EngineError::TooLarge(format!("state is {size} bytes")));
                }
                Some(Snapshot {
                    version,
                    schema: blob.schema,
                    state: blob.state,
                })
            }
            None => None,
        };
        let expire_at = self.expire_at(now, req.outcome.end.is_some());
        Ok(Plan::with(
            vec![Record::Committed {
                entity: req.entity,
                at: now,
                token: req.token,
                version,
                through_seq: req.through_seq,
                outcome: req.outcome,
                outcome_hash: req.outcome_hash,
                snapshot,
                patch: None,
                hosted: false,
                expire_at,
                build: None,
            }],
            CommitReply {
                version,
                duplicate: false,
                effects: Vec::new(),
            },
        ))
    }

    /// Lease the next ready entity of one of `types` (all types if empty).
    pub fn poll_activation(
        &mut self,
        now: Millis,
        worker: &str,
        types: &[String],
    ) -> Option<Activation> {
        self.poll(now, worker, types, false, None)
    }

    pub fn rehydrate(&self, key: &EntityKey) -> Rehydration {
        match self.d.entities.get(key) {
            Some(e) => Rehydration {
                entity: key.clone(),
                version: e.version,
                snapshot: e.snapshot.clone(),
                log: e.log.clone(),
            },
            None => Rehydration {
                entity: key.clone(),
                version: 0,
                snapshot: None,
                log: vec![],
            },
        }
    }

    /// A worker hands in the state at the current version (graceful shutdown,
    /// or a deploy) so that the next rehydration replays nothing.
    pub fn decide_snapshot(
        &self,
        now: Millis,
        entity: &EntityKey,
        version: u64,
        blob: StateBlob,
    ) -> Result<Plan<bool>, EngineError> {
        let e = self
            .d
            .entities
            .get(entity)
            .ok_or_else(|| EngineError::NotFound(entity.to_string()))?;
        if version != e.version {
            return Err(EngineError::VersionConflict {
                current: e.version,
                base: version,
            });
        }
        if e.snapshot.as_ref().is_some_and(|s| s.version >= version) || version == 0 {
            return Ok(Plan::reply(false));
        }
        let size = json_len(&blob.state);
        if size > self.cfg.max_state_bytes {
            return Err(EngineError::TooLarge(format!("state is {size} bytes")));
        }
        Ok(Plan::with(
            vec![Record::Snapshotted {
                entity: entity.clone(),
                at: now,
                snapshot: Snapshot {
                    version,
                    schema: blob.schema,
                    state: blob.state,
                },
            }],
            true,
        ))
    }

    pub fn decide_block(
        &self,
        now: Millis,
        entity: &EntityKey,
        reason: String,
    ) -> Result<Plan<()>, EngineError> {
        if !self.d.entities.contains_key(entity) {
            return Err(EngineError::NotFound(entity.to_string()));
        }
        Ok(Plan::with(
            vec![Record::Blocked {
                entity: entity.clone(),
                at: now,
                reason,
            }],
            (),
        ))
    }

    pub fn decide_unblock(&self, now: Millis, entity: &EntityKey) -> Result<Plan<()>, EngineError> {
        match self.d.entities.get(entity) {
            None => Err(EngineError::NotFound(entity.to_string())),
            Some(e) if e.blocked.is_none() => Ok(Plan::reply(())),
            Some(_) => Ok(Plan::with(
                vec![Record::Unblocked {
                    entity: entity.clone(),
                    at: now,
                }],
                (),
            )),
        }
    }

    pub fn poll_effect(
        &mut self,
        now: Millis,
        worker: &str,
        types: &[String],
    ) -> Option<EffectTask> {
        let (ready_at, id) = self
            .effect_queue
            .iter()
            .take_while(|(at, _)| *at <= now)
            .find(|(_, id)| type_matches(types, &self.d.effects[id].entity.ty))
            .cloned()?;
        Some(self.claim_effect(now, worker, ready_at, id))
    }

    /// Claim, for the worker that committed them, the effects a commit just
    /// scheduled (`<entity>/<version>/<i>`), as `poll_effect` would hand them
    /// to it: nothing about them becomes durable, so a worker that never
    /// completes one loses it at its deadline and the effect is retried.
    pub fn claim_committed_effects(
        &mut self,
        now: Millis,
        worker: &str,
        types: &[String],
        entity: &EntityKey,
        version: u64,
        count: usize,
    ) -> Vec<EffectTask> {
        let mut claimed = Vec::new();
        for i in 0..count {
            let id = format!("{entity}/{version}/{i}");
            let Some(fx) = self.d.effects.get(&id) else {
                continue;
            };
            let ready_at = fx.ready_at;
            if ready_at > now
                || !type_matches(types, &entity.ty)
                || !self.effect_queue.contains(&(ready_at, id.clone()))
            {
                continue;
            }
            claimed.push(self.claim_effect(now, worker, ready_at, id));
        }
        claimed
    }

    fn claim_effect(
        &mut self,
        now: Millis,
        worker: &str,
        ready_at: Millis,
        id: String,
    ) -> EffectTask {
        self.effect_queue.remove(&(ready_at, id.clone()));
        let fx = &self.d.effects[&id];
        let attempt = fx.failures + 1;
        let deadline = now + fx.spec.timeout_ms;
        self.in_flight.insert(
            id.clone(),
            InFlight {
                attempt,
                worker: worker.to_string(),
                deadline,
            },
        );
        EffectTask {
            effect_id: id,
            entity: fx.entity.clone(),
            name: fx.spec.name.clone(),
            input: fx.spec.input.clone(),
            attempt,
            deadline,
            scope: fx.spec.scope.clone(),
            idempotency_key: fx.spec.idempotency_key.clone(),
        }
    }

    /// The entity an outstanding effect belongs to.
    pub fn effect_entity(&self, effect_id: &str) -> Option<EntityKey> {
        self.d.effects.get(effect_id).map(|fx| fx.entity.clone())
    }

    /// Lease `entity` to `worker` if an effect result just made it ready and
    /// nobody holds it: the eager path of `complete_effect`. Otherwise the
    /// item waits for whoever leases the entity, as always.
    pub fn activate_entity(
        &mut self,
        now: Millis,
        worker: &str,
        types: &[String],
        entity: &EntityKey,
    ) -> Option<Activation> {
        self.expire_leases(now);
        if !type_matches(types, &entity.ty)
            || self.leases.contains_key(entity)
            || !self.eligible(entity)
            || self
                .d
                .entities
                .get(entity)
                .is_none_or(|e| e.inbox.is_empty())
        {
            return None;
        }
        if self.in_ready.remove(entity) {
            self.ready.retain(|k| k != entity);
        }
        Some(self.grant(now, worker, entity.clone(), false, None))
    }

    pub fn heartbeat_effect(&mut self, now: Millis, effect_id: &str, attempt: u32) -> bool {
        let Some(fx) = self.d.effects.get(effect_id) else {
            return false;
        };
        let timeout = fx.spec.timeout_ms;
        match self.in_flight.get_mut(effect_id) {
            Some(f) if f.attempt == attempt => {
                f.deadline = now + timeout;
                true
            }
            _ => false,
        }
    }

    pub(super) fn failure_record(&self, now: Millis, fx: &Effect, error: String, retryable: bool) -> Record {
        let failures = fx.failures + 1;
        let next_ready_at = (retryable && failures < fx.spec.retry.max_attempts)
            .then(|| now + fx.spec.retry.backoff(failures));
        Record::EffectFailed {
            effect_id: fx.id.clone(),
            at: now,
            error,
            next_ready_at,
        }
    }

    /// The first completion wins. A success from any attempt is accepted (the
    /// work is done); a failure only from the attempt in flight, so a late
    /// failure of a timed-out attempt is not counted twice.
    pub fn decide_complete_effect(
        &self,
        now: Millis,
        effect_id: &str,
        attempt: u32,
        result: EffectResult,
    ) -> Plan<bool> {
        let Some(fx) = self.d.effects.get(effect_id) else {
            return Plan::reply(false);
        };
        if let Some(scope) = fx.spec.scope.as_deref() {
            if self
                .d
                .entities
                .get(&fx.entity)
                .is_some_and(|e| e.cancelled_scopes.contains(scope))
            {
                return Plan::reply(false);
            }
        }
        match result {
            EffectResult::Ok { output } => Plan::with(
                vec![Record::EffectCompleted {
                    effect_id: effect_id.to_string(),
                    at: now,
                    output,
                }],
                true,
            ),
            EffectResult::Err { error, retryable } => {
                if self.in_flight.get(effect_id).map(|f| f.attempt) != Some(attempt) {
                    return Plan::reply(false);
                }
                Plan::with(vec![self.failure_record(now, fx, error, retryable)], true)
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn apply_commit(
        &mut self,
        entity: EntityKey,
        at: Millis,
        token: u64,
        version: u64,
        through_seq: u64,
        outcome: Outcome,
        outcome_hash: String,
        snapshot: Option<Snapshot>,
    ) {
        self.leases.remove(&entity);
        let e = self
            .d
            .entities
            .get_mut(&entity)
            .expect("commit on a known entity");
        assert_eq!(version, e.version + 1, "versions are consecutive");
        let mut items = Vec::new();
        while e.inbox.front().is_some_and(|i| i.seq <= through_seq) {
            items.push(e.inbox.pop_front().unwrap());
        }
        assert!(!items.is_empty(), "a commit consumes at least one item");
        e.version = version;
        e.last_commit_token = Some(token);
        e.failures = 0;
        match snapshot {
            Some(s) => {
                e.snapshot = Some(s);
                e.log.clear();
                e.log_bytes = 0;
            }
            None => {
                e.log_bytes += serde_json::to_vec(&items).map_or(0, |v| v.len() as u64);
                e.log.push(LogEntry {
                    version,
                    items: items.clone(),
                    outcome_hash,
                });
            }
        }
        let detail = json!({
            "items": items.iter().map(|i| &i.action.ty).collect::<Vec<_>>(),
            "effects": outcome.effects.iter().map(|f| &f.name).collect::<Vec<_>>(),
            "timers": outcome.timers.iter().map(|t| &t.key).collect::<Vec<_>>(),
            "sends": outcome.sends.len(),
            "rejected": outcome.rejected,
        });
        self.journal(&entity, at, "committed", detail);
        self.apply_outputs(&entity, at, version, outcome);
        self.mark_ready(&entity);
    }
}
