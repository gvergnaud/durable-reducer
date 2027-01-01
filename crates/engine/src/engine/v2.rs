//! Track 0: Partitioned Kernel v2 methods on `Engine`.

use super::*;
use crate::partitioned::*;

/// Payload returned to a v2 worker when an entity is activated on the
/// multiplexed WebSocket stream. Carries ONLY compact `hot_state` + `log_cursors`
/// — never named logs or blobs.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct V2Activation {
    pub entity_key: EntityKey,
    pub fence_token: u64,
    pub version: u64,
    pub schema_version: u32,
    pub hot_state: Json,
    pub log_cursors: BTreeMap<String, LogCursor>,
    pub cancelled_scopes: Vec<String>,
    pub inbox: Vec<Item>,
    pub through_seq: u64,
    pub pinned_build: Option<String>,
}

impl Engine {
    pub fn hot_view(&self, key: &EntityKey) -> Option<HotView> {
        let e = self.d.entities.get(key)?;
        Some(HotView {
            version: e.version,
            schema_version: e.schema_version,
            hot_state: e.hot_state.clone().unwrap_or_else(|| Json::Object(Default::default())),
            log_cursors: e.log_cursors.clone(),
            cancelled_scopes: e.cancelled_scopes.clone(),
            pinned_build: e.pinned_build.clone(),
        })
    }

    pub fn effect_attempt(&self, effect_id: &str) -> Option<u32> {
        self.in_flight.get(effect_id).map(|f| f.attempt)
    }

    pub fn promise_entity(&self, promise_id: &str) -> Option<(EntityKey, String)> {
        self.d.promise_index.get(promise_id).cloned()
    }

    pub fn decide_resolve_promise_by_id(
        &self,
        now: Millis,
        promise_id: &str,
        value: Json,
    ) -> Result<Plan<SendReply>, EngineError> {
        let (entity, name) = self
            .d
            .promise_index
            .get(promise_id)
            .cloned()
            .ok_or_else(|| EngineError::NotFound(format!("promise {promise_id}")))?;
        self.decide_resolve_promise(now, &entity, &name, value)
    }

    pub fn poll_v2_activation(
        &mut self,
        now: Millis,
        worker: &str,
        types: &[String],
        build: Option<&str>,
    ) -> Option<V2Activation> {
        let act = self.poll(now, worker, types, true, build)?;
        let e = &self.d.entities[&act.entity];
        Some(V2Activation {
            entity_key: act.entity,
            fence_token: act.token,
            version: act.version,
            schema_version: e.schema_version,
            hot_state: e.hot_state.clone().unwrap_or_else(|| Json::Object(Default::default())),
            log_cursors: e.log_cursors.clone(),
            cancelled_scopes: e.cancelled_scopes.iter().cloned().collect(),
            inbox: act.items,
            through_seq: act.through_seq,
            pinned_build: e.pinned_build.clone(),
        })
    }

    pub fn drain_worker_inboxes(
        &mut self,
        now: Millis,
        worker: &str,
    ) -> Vec<(EntityKey, u64, Vec<Item>)> {
        let keys: Vec<(EntityKey, u64)> = self
            .leases
            .iter()
            .filter(|(_, l)| l.hosted && l.worker == worker)
            .map(|(k, l)| (k.clone(), l.token))
            .collect();
        let mut out = Vec::new();
        for (key, token) in keys {
            let Some(lease) = self.leases.get_mut(&key) else {
                continue;
            };
            lease.expires_at = now + self.cfg.lease_ttl_ms;
            let Some(e) = self.d.entities.get(&key) else {
                continue;
            };
            if e.ended.is_some() || e.blocked.is_some() {
                continue;
            }
            let items: Vec<Item> = e
                .inbox
                .iter()
                .filter(|i| i.seq > lease.through_seq)
                .take(self.cfg.max_batch)
                .cloned()
                .collect();
            if let Some(last) = items.last() {
                lease.through_seq = last.seq;
                out.push((key, token, items));
            }
        }
        out
    }

    pub fn release_worker(&mut self, now: Millis, worker: &str) -> Vec<EntityKey> {
        let keys: Vec<EntityKey> = self
            .leases
            .iter()
            .filter(|(_, l)| l.worker == worker)
            .map(|(k, _)| k.clone())
            .collect();
        for k in &keys {
            self.leases.remove(k);
            self.mark_ready(k);
        }
        let fx_ids: Vec<String> = self
            .in_flight
            .iter()
            .filter(|(_, f)| f.worker == worker)
            .map(|(id, _)| id.clone())
            .collect();
        for id in fx_ids {
            self.in_flight.remove(&id);
            if let Some(fx) = self.d.effects.get_mut(&id) {
                fx.ready_at = now;
                self.effect_queue.insert((now, id));
            }
        }
        keys
    }
}

impl Engine {
    pub fn decide_commit_v2(
        &self,
        now: Millis,
        req: V2CommitRequest,
    ) -> Result<Plan<V2CommitReply>, EngineError> {
        let e = self
            .d
            .entities
            .get(&req.entity)
            .ok_or_else(|| EngineError::NotFound(req.entity.to_string()))?;
        if e.last_commit_token == Some(req.fence_token) && e.version == req.expected_version + 1 {
            return Ok(Plan::reply(V2CommitReply {
                version: e.version,
                lsn: 0,
                duplicate: true,
                log_cursors: e.log_cursors.clone(),
                dispatched_effects: Vec::new(),
                cancelled_effects: Vec::new(),
            }));
        }
        if let Some(reason) = &e.blocked {
            return Err(EngineError::Blocked(reason.clone()));
        }
        self.refuse_ended(&req.entity)?;
        let lease = self
            .leases
            .get(&req.entity)
            .ok_or(EngineError::StaleLease)?;
        if lease.token != req.fence_token && !skip_lease_token() {
            return Err(EngineError::StaleLease);
        }
        if req.expected_version != e.version && !skip_hosted_version() {
            return Err(EngineError::VersionConflict {
                current: e.version,
                base: req.expected_version,
            });
        }
        let consumed = e.inbox.front().map_or(e.next_seq, |i| i.seq) - 1;
        let through_seq = req.through_seq.unwrap_or(lease.through_seq);
        if through_seq < consumed || through_seq > lease.through_seq {
            return Err(EngineError::Invalid(format!(
                "through_seq {through_seq} is outside delivered items ({consumed}..={})",
                lease.through_seq
            )));
        }
        for op in &req.hot_ops {
            match op {
                HotOp::Del { path } | HotOp::Inc { path, .. } | HotOp::AppendStr { path, .. }
                    if path.is_empty() =>
                {
                    return Err(EngineError::Invalid("hot_op path cannot be empty".into()));
                }
                _ => {}
            }
        }
        let mut answered = BTreeSet::new();
        for r in &req.replies {
            let pending = e.updates.get(&r.update_id).is_some_and(|u| {
                u.seq <= lease.through_seq && matches!(u.status, UpdateStatus::Pending)
            });
            if !pending || !answered.insert(r.update_id.as_str()) {
                return Err(EngineError::Invalid(format!(
                    "update {} is not a delivered pending update, or is answered twice",
                    r.update_id
                )));
            }
        }
        let mut cursors = e.log_cursors.clone();
        let mut log_writes = Vec::with_capacity(req.log_ops.len());
        for op in req.log_ops {
            match op {
                LogOp::Append { log, entries } => {
                    if log.is_empty() {
                        return Err(EngineError::Invalid("log name cannot be empty".into()));
                    }
                    if entries.is_empty() {
                        continue;
                    }
                    let cursor = cursors.entry(log.clone()).or_default();
                    let first_seq = cursor.next_seq;
                    cursor.next_seq += entries.len() as u64;
                    log_writes.push(ResolvedLogOp::Append {
                        log,
                        first_seq,
                        entries,
                    });
                }
                LogOp::TrimBefore { log, before_seq } => {
                    if log.is_empty() {
                        return Err(EngineError::Invalid("log name cannot be empty".into()));
                    }
                    let cursor = cursors.entry(log.clone()).or_default();
                    let clamped = before_seq.min(cursor.next_seq);
                    if clamped > cursor.first_seq {
                        cursor.first_seq = clamped;
                    }
                    log_writes.push(ResolvedLogOp::TrimBefore {
                        log,
                        before_seq: clamped,
                    });
                }
            }
        }
        let version = e.version + 1;
        let effects: Vec<EffectSpec> = req
            .effects
            .into_iter()
            .enumerate()
            .map(|(i, fx)| fx.into_effect_spec(&req.entity, version, i))
            .collect();
        let mut promise_names = Vec::with_capacity(req.promises.len());
        let mut promise_ids = Vec::with_capacity(req.promises.len());
        let mut promise_meta = Vec::new();
        let mut timers: Vec<TimerSpec> = req.timers.into_iter().map(Into::into).collect();
        for p in req.promises {
            let name = p.name();
            let pid = p.promise_id(&req.entity);
            promise_names.push(name.clone());
            promise_ids.push((pid.clone(), name.clone()));
            if let V2PromiseSpec::Full { scope, on_resolve, on_timeout, timeout_ms, .. } = p {
                if let (Some(ms), Some(ref to_ty)) = (timeout_ms, &on_timeout) {
                    timers.push(TimerSpec {
                        key: format!("__pt:{pid}"),
                        after_ms: ms,
                        action: crate::model::Action {
                            ty: to_ty.clone(),
                            payload: json!({ "promise_id": pid, "timed_out": true }),
                        },
                    });
                }
                if on_resolve.is_some() || on_timeout.is_some() || scope.is_some() {
                    promise_meta.push(V2PromiseMeta { promise_id: pid, name, on_resolve, on_timeout, scope });
                }
            }
        }
        let update_results: Vec<UpdateResult> = req.replies.into_iter().map(Into::into).collect();
        let expire_at = req
            .end
            .as_ref()
            .and_then(|_| self.cfg.ended_retention_ms.map(|r| now + r));
        let outcome = Outcome {
            effects,
            timers,
            cancel_timers: req.cancel_timers,
            sends: req.sends,
            update_results,
            promises: promise_names,
            active: req.active,
            end: req.end,
            ..Outcome::default()
        };
        self.validate_outcome(&outcome)?;
        let cancel_set: BTreeSet<&str> = req.cancel_scopes.iter().map(String::as_str).collect();
        let cancelled_effects: Vec<(String, Option<String>)> = if cancel_set.is_empty() {
            Vec::new()
        } else {
            self.d
                .effects
                .values()
                .filter(|fx| {
                    fx.entity == req.entity
                        && fx
                            .spec
                            .scope
                            .as_deref()
                            .is_some_and(|s| cancel_set.contains(s))
                })
                .map(|fx| (fx.id.clone(), fx.spec.scope.clone()))
                .collect()
        };
        let schema_version = if req.schema_version == 0 {
            e.schema_version
        } else {
            req.schema_version
        };
        let rec = Record::CommittedV2 {
            entity: req.entity,
            at: now,
            token: req.fence_token,
            version,
            through_seq,
            schema_version,
            hot_ops: req.hot_ops,
            log_writes,
            cancel_scopes: req.cancel_scopes,
            promise_ids,
            promise_meta,
            outcome,
            pinned_build: req.pinned_build,
            expire_at,
        };
        Ok(Plan::with(
            vec![rec],
            V2CommitReply {
                version,
                lsn: 0,
                duplicate: false,
                log_cursors: cursors,
                dispatched_effects: Vec::new(),
                cancelled_effects,
            },
        ))
    }
}

impl Engine {
    #[allow(clippy::too_many_arguments)]
    pub(super) fn apply_commit_v2(
        &mut self,
        entity: EntityKey,
        at: Millis,
        token: u64,
        version: u64,
        through_seq: u64,
        schema_version: u32,
        hot_ops: Vec<HotOp>,
        log_writes: Vec<ResolvedLogOp>,
        cancel_scopes: Vec<String>,
        promise_ids: Vec<(String, String)>,
        promise_meta: Vec<V2PromiseMeta>,
        outcome: Outcome,
        pinned_build: Option<Option<String>>,
        expire_at: Option<Millis>,
    ) {
        let e = self
            .d
            .entities
            .get_mut(&entity)
            .expect("v2 commit on known entity");
        assert_eq!(version, e.version + 1, "versions are consecutive");
        while e.inbox.front().is_some_and(|i| i.seq <= through_seq) {
            e.inbox.pop_front();
        }
        e.version = version;
        e.last_commit_token = Some(token);
        e.failures = 0;
        e.schema_version = schema_version;
        let hs = e.hot_state.get_or_insert_with(|| Json::Object(Default::default()));
        let _ = apply_hot_ops(hs, &hot_ops);
        for op in &log_writes {
            match op {
                ResolvedLogOp::Append {
                    log,
                    first_seq,
                    entries,
                } => {
                    let c = e.log_cursors.entry(log.clone()).or_default();
                    let next = first_seq + entries.len() as u64;
                    if next > c.next_seq {
                        c.next_seq = next;
                    }
                }
                ResolvedLogOp::TrimBefore { log, before_seq } => {
                    let c = e.log_cursors.entry(log.clone()).or_default();
                    if *before_seq > c.first_seq {
                        c.first_seq = (*before_seq).min(c.next_seq);
                    }
                }
            }
        }
        for scope in &cancel_scopes {
            e.cancelled_scopes.insert(scope.clone());
        }
        if let Some(a) = outcome.active {
            e.active = a;
        }
        if let Some(pb) = pinned_build {
            e.pinned_build = pb;
        }
        for name in &outcome.promises {
            e.promises.entry(name.clone()).or_insert(Promise {
                opened_at: at, resolved: None, promise_id: None, on_resolve: None, on_timeout: None, scope: None,
            });
        }
        for meta in promise_meta {
            if let Some(p) = e.promises.get_mut(&meta.name) {
                p.promise_id = Some(meta.promise_id);
                p.on_resolve = meta.on_resolve;
                p.on_timeout = meta.on_timeout;
                p.scope = meta.scope;
            }
        }
        let cancelled_pt: Vec<String> = if !cancel_scopes.is_empty() {
            let cs: BTreeSet<&str> = cancel_scopes.iter().map(String::as_str).collect();
            e.promises.values()
                .filter(|p| p.scope.as_deref().is_some_and(|s| cs.contains(s)))
                .filter_map(|p| p.promise_id.as_ref().map(|pid| format!("__pt:{pid}")))
                .collect()
        } else { Vec::new() };
        for (pid, name) in promise_ids {
            self.d.promise_index.insert(pid, (entity.clone(), name));
        }
        for tk in cancelled_pt { self.remove_timer(&entity, &tk); }
        if !cancel_scopes.is_empty() {
            let cancel_set: BTreeSet<&str> = cancel_scopes.iter().map(String::as_str).collect();
            let to_remove: Vec<(String, Millis)> = self
                .d
                .effects
                .values()
                .filter(|fx| {
                    fx.entity == entity
                        && fx
                            .spec
                            .scope
                            .as_deref()
                            .is_some_and(|s| cancel_set.contains(s))
                })
                .map(|fx| (fx.id.clone(), fx.ready_at))
                .collect();
            for (id, ready_at) in to_remove {
                self.d.effects.remove(&id);
                self.effect_queue.remove(&(ready_at, id.clone()));
                self.in_flight.remove(&id);
            }
        }
        let end = outcome.end.clone();
        self.apply_outputs(&entity, at, version, outcome);
        if let Some(spec) = end {
            self.end(
                &entity,
                Ended {
                    status: spec.status,
                    output: spec.output,
                    at,
                    version,
                },
            );
            if let Some(fire_at) = expire_at {
                self.add_timer(expire_timer(&entity, fire_at));
            }
        }
    }
}
