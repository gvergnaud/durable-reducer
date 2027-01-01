//! Track 0 Partitioned Durable Kernel types and direct HotOp / LogOp semantics.

use crate::model::{
    EffectSpec, EffectTask, EndSpec, EntityKey, Item, Millis, RetryPolicy, SendSpec, TimerSpec,
    UpdateOutcome, UpdateResult,
};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::{Map, Number, Value as Json};
use std::collections::{BTreeMap, BTreeSet};

/// Direct structural mutation on an entity's Hot State.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum HotOp {
    Set { path: Vec<String>, value: Json },
    Del { path: Vec<String> },
    Inc { path: Vec<String>, delta: f64 },
    Push { path: Vec<String>, value: Json },
    AppendStr { path: Vec<String>, suffix: String },
}

/// Operation on a named append log owned by an entity.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum LogOp {
    Append { log: String, entries: Vec<Json> },
    TrimBefore { log: String, before_seq: u64 },
}

/// A `LogOp` whose sequence numbers were resolved by the leader during `decide_commit_v2`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum ResolvedLogOp {
    Append { log: String, first_seq: u64, entries: Vec<Json> },
    TrimBefore { log: String, before_seq: u64 },
}

/// In-memory tail metadata for one named append log (cold wake loads ONLY this).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogCursor {
    pub first_seq: u64,
    pub next_seq: u64,
}

/// One entry returned by an indexed log range read.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct EntityLogEntry {
    pub seq: u64,
    pub payload: Json,
}

/// Response of `GET /v2/entities/:entity_type/:entity_id/logs/:log`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct EntityLogPage {
    pub first_seq: u64,
    pub next_seq: u64,
    pub entries: Vec<EntityLogEntry>,
}

/// How a WAL record mutates `<p>_entity_logs`, applied atomically in `Store::append`.
#[derive(Clone, Debug, PartialEq)]
pub enum LogChange {
    Append { entity: EntityKey, log: String, first_seq: u64, entries: Vec<Json> },
    TrimBefore { entity: EntityKey, log: String, before_seq: u64 },
    RemoveAll { entity: EntityKey },
}

/// Hot-state projection returned by `GET /v2/entities/:entity_type/:entity_id/hot`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct HotView {
    pub version: u64,
    pub schema_version: u32,
    pub hot_state: Json,
    pub log_cursors: BTreeMap<String, LogCursor>,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub cancelled_scopes: BTreeSet<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pinned_build: Option<String>,
}

/// Apply a batch of direct `HotOp`s to `state` in O(|ops|) without full-tree diffing.
pub fn apply_hot_ops(state: &mut Json, ops: &[HotOp]) -> Result<(), String> {
    if state.is_null() && !ops.is_empty() {
        *state = Json::Object(Map::new());
    }
    for op in ops {
        apply_one_hot_op(state, op)?;
    }
    Ok(())
}

fn ensure_object_at<'a>(root: &'a mut Json, parents: &[String]) -> Result<&'a mut Map<String, Json>, String> {
    let mut cur = root;
    for seg in parents {
        if cur.is_null() {
            *cur = Json::Object(Map::new());
        }
        let obj = cur
            .as_object_mut()
            .ok_or_else(|| format!("hot_op path segment '{seg}' traversed non-object"))?;
        cur = obj.entry(seg.clone()).or_insert_with(|| Json::Object(Map::new()));
    }
    if cur.is_null() {
        *cur = Json::Object(Map::new());
    }
    cur.as_object_mut().ok_or_else(|| "hot_op target parent is not an object".into())
}

fn number_from_f64(v: f64) -> Result<Json, String> {
    if !v.is_finite() {
        return Err("hot_op inc produced non-finite number".into());
    }
    if v.fract() == 0.0 && v >= (i64::MIN as f64) && v <= (i64::MAX as f64) {
        Ok(Json::Number(Number::from(v as i64)))
    } else {
        Number::from_f64(v).map(Json::Number).ok_or_else(|| "hot_op inc invalid float".into())
    }
}

fn apply_one_hot_op(state: &mut Json, op: &HotOp) -> Result<(), String> {
    match op {
        HotOp::Set { path, value } => {
            if path.is_empty() {
                *state = value.clone();
                return Ok(());
            }
            let (last, parents) = path.split_last().unwrap();
            ensure_object_at(state, parents)?.insert(last.clone(), value.clone());
            Ok(())
        }
        HotOp::Del { path } => {
            if path.is_empty() {
                *state = Json::Object(Map::new());
                return Ok(());
            }
            let (last, parents) = path.split_last().unwrap();
            let mut cur = state;
            for seg in parents {
                match cur.as_object_mut().and_then(|m| m.get_mut(seg)) {
                    Some(next) => cur = next,
                    None => return Ok(()),
                }
            }
            if let Some(obj) = cur.as_object_mut() {
                obj.remove(last);
            }
            Ok(())
        }
        HotOp::Inc { path, delta } => {
            if path.is_empty() {
                return Err("hot_op inc requires non-empty path".into());
            }
            let (last, parents) = path.split_last().unwrap();
            let obj = ensure_object_at(state, parents)?;
            let current = match obj.get(last) {
                None | Some(Json::Null) => 0.0,
                Some(Json::Number(n)) => n.as_f64().ok_or_else(|| format!("hot_op inc: non-f64 at '{last}'"))?,
                Some(_) => return Err(format!("hot_op inc: target '{last}' is not a number")),
            };
            obj.insert(last.clone(), number_from_f64(current + *delta)?);
            Ok(())
        }
        HotOp::Push { path, value } => {
            if path.is_empty() {
                if !state.is_array() { *state = Json::Array(Vec::new()); }
                state.as_array_mut().unwrap().push(value.clone());
                return Ok(());
            }
            let (last, parents) = path.split_last().unwrap();
            let obj = ensure_object_at(state, parents)?;
            let slot = obj.entry(last.clone()).or_insert_with(|| Json::Array(Vec::new()));
            let arr = slot.as_array_mut().ok_or_else(|| format!("hot_op push: target '{last}' is not an array"))?;
            arr.push(value.clone());
            Ok(())
        }
        HotOp::AppendStr { path, suffix } => {
            if path.is_empty() {
                return Err("hot_op append_str requires non-empty path".into());
            }
            let (last, parents) = path.split_last().unwrap();
            let obj = ensure_object_at(state, parents)?;
            let slot = obj.entry(last.clone()).or_insert_with(|| Json::String(String::new()));
            let s = slot.as_str().map(|x| x.to_string())
                .ok_or_else(|| format!("hot_op append_str: target '{last}' is not a string"))?;
            let mut grown = String::with_capacity(s.len() + suffix.len());
            grown.push_str(&s);
            grown.push_str(suffix);
            *slot = Json::String(grown);
            Ok(())
        }
    }
}

pub fn encode_cbor<T: Serialize>(value: &T) -> Result<Vec<u8>, String> {
    let mut buf = Vec::new();
    ciborium::into_writer(value, &mut buf).map_err(|e| e.to_string())?;
    Ok(buf)
}

pub fn decode_cbor<T: for<'de> Deserialize<'de>>(bytes: &[u8]) -> Result<T, String> {
    ciborium::from_reader(bytes).map_err(|e| e.to_string())
}

pub fn sha256_hex(bytes: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    let digest = Sha256::digest(bytes);
    let mut out = String::with_capacity(64);
    for b in digest {
        use std::fmt::Write;
        let _ = write!(&mut out, "{b:02x}");
    }
    out
}

/// Flexible serde helper for `entity_key`: serializes as `"type/id"`, deserializes
/// either `"type/id"` or `{ "type": "...", "id": "..." }`.
pub mod wire_entity_key {
    use super::*;

    #[derive(Deserialize)]
    #[serde(untagged)]
    enum KeyInput {
        Str(String),
        Obj {
            #[serde(rename = "type")]
            ty: String,
            id: String,
        },
    }

    pub fn serialize<S: Serializer>(key: &EntityKey, ser: S) -> Result<S::Ok, S::Error> {
        ser.serialize_str(&format!("{}/{}", key.ty, key.id))
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(de: D) -> Result<EntityKey, D::Error> {
        match KeyInput::deserialize(de)? {
            KeyInput::Str(s) => {
                let (ty, id) = s
                    .split_once('/')
                    .ok_or_else(|| serde::de::Error::custom("entity_key must be 'type/id'"))?;
                Ok(EntityKey::new(ty, id))
            }
            KeyInput::Obj { ty, id } => Ok(EntityKey::new(ty, id)),
        }
    }
}

fn default_v2_timeout() -> Millis { 30_000 }
fn default_true() -> bool { true }
fn default_max_transitions() -> usize { 64 }
fn default_max_effects() -> usize { 128 }

fn deserialize_double_option<'de, D>(de: D) -> Result<Option<Option<String>>, D::Error>
where
    D: Deserializer<'de>,
{
    Ok(Some(Option::<String>::deserialize(de)?))
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct V2EffectSpec {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope: Option<String>,
    #[serde(alias = "name")]
    pub kind: String,
    #[serde(default, alias = "input")]
    pub payload: Json,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idempotency_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub on_ok: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub on_err: Option<String>,
    #[serde(default)]
    pub retry: RetryPolicy,
    #[serde(default = "default_v2_timeout")]
    pub timeout_ms: Millis,
}

impl V2EffectSpec {
    pub fn into_effect_spec(self, entity: &EntityKey, version: u64, index: usize) -> EffectSpec {
        let ikey = self
            .idempotency_key
            .unwrap_or_else(|| format!("{}:{}:{}", entity, version, index));
        EffectSpec {
            name: self.kind,
            input: self.payload,
            on_ok: self.on_ok,
            on_err: self.on_err,
            retry: self.retry,
            timeout_ms: self.timeout_ms,
            scope: self.scope,
            idempotency_key: Some(ikey),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct V2PromiseMeta {
    pub promise_id: String,
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub on_resolve: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub on_timeout: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct V2PromiseResolve {
    pub promise_id: String,
    #[serde(default)]
    pub payload: Json,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum V2PromiseSpec {
    Name(String),
    Full {
        #[serde(default, alias = "promise_id", skip_serializing_if = "Option::is_none")]
        id: Option<String>,
        #[serde(default)]
        name: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        scope: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        on_resolve: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        on_timeout: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        timeout_ms: Option<Millis>,
    },
}

impl V2PromiseSpec {
    pub fn name(&self) -> String {
        match self {
            V2PromiseSpec::Name(n) => n.clone(),
            V2PromiseSpec::Full { id, name, .. } => {
                if !name.is_empty() { name.clone() } else { id.clone().unwrap_or_default() }
            }
        }
    }
    pub fn promise_id(&self, entity: &EntityKey) -> String {
        match self {
            V2PromiseSpec::Name(n) => format!("{}:{}", entity, n),
            V2PromiseSpec::Full { id: Some(id), .. } => id.clone(),
            V2PromiseSpec::Full { id: None, name, .. } => format!("{}:{}", entity, name),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct V2TimerSpec {
    pub key: String,
    pub after_ms: Millis,
    #[serde(alias = "type")]
    pub kind: String,
    #[serde(default)]
    pub payload: Json,
}

impl From<V2TimerSpec> for TimerSpec {
    fn from(t: V2TimerSpec) -> Self {
        TimerSpec {
            key: t.key,
            after_ms: t.after_ms,
            action: crate::model::Action { ty: t.kind, payload: t.payload },
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct V2Reply {
    pub update_id: String,
    #[serde(default = "default_true")]
    pub ok: bool,
    #[serde(default)]
    pub payload: Json,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

impl From<V2Reply> for UpdateResult {
    fn from(r: V2Reply) -> Self {
        let outcome = if r.ok {
            UpdateOutcome::Ok { result: r.payload }
        } else {
            UpdateOutcome::Err { error: r.error.unwrap_or_else(|| r.payload.to_string()) }
        };
        UpdateResult { update_id: r.update_id, outcome }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct V2CommitRequest {
    pub entity: EntityKey,
    pub fence_token: u64,
    pub expected_version: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub through_seq: Option<u64>,
    #[serde(default)]
    pub schema_version: u32,
    #[serde(default)]
    pub hot_ops: Vec<HotOp>,
    #[serde(default)]
    pub log_ops: Vec<LogOp>,
    #[serde(default)]
    pub effects: Vec<V2EffectSpec>,
    #[serde(default)]
    pub cancel_scopes: Vec<String>,
    #[serde(default)]
    pub promises: Vec<V2PromiseSpec>,
    #[serde(default)]
    pub timers: Vec<V2TimerSpec>,
    #[serde(default)]
    pub cancel_timers: Vec<String>,
    #[serde(default)]
    pub replies: Vec<V2Reply>,
    #[serde(default)]
    pub sends: Vec<SendSpec>,
    #[serde(default)]
    pub pinned_build: Option<Option<String>>,
    #[serde(default)]
    pub active: Option<bool>,
    #[serde(default)]
    pub end: Option<EndSpec>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct V2CommitReply {
    pub version: u64,
    pub lsn: u64,
    pub duplicate: bool,
    pub log_cursors: BTreeMap<String, LogCursor>,
    #[serde(default)]
    pub dispatched_effects: Vec<EffectTask>,
    #[serde(default)]
    pub cancelled_effects: Vec<(String, Option<String>)>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[allow(clippy::large_enum_variant)]
#[serde(tag = "type")]
pub enum WorkerToServer {
    Register {
        worker_id: String,
        entity_types: Vec<String>,
        #[serde(default)]
        build_id: Option<String>,
        #[serde(default = "default_max_transitions")]
        max_in_flight_transitions: usize,
        #[serde(default = "default_max_effects")]
        max_in_flight_effects: usize,
    },
    Commit {
        request_id: String,
        #[serde(with = "wire_entity_key")]
        entity_key: EntityKey,
        fence_token: u64,
        expected_version: u64,
        #[serde(default)]
        schema_version: u32,
        #[serde(default)]
        through_seq: Option<u64>,
        #[serde(default)]
        hot_ops: Vec<HotOp>,
        #[serde(default)]
        log_ops: Vec<LogOp>,
        #[serde(default)]
        effects: Vec<V2EffectSpec>,
        #[serde(default)]
        cancel_scopes: Vec<String>,
        #[serde(default)]
        promises: Vec<V2PromiseSpec>,
        #[serde(default)]
        timers: Vec<V2TimerSpec>,
        #[serde(default)]
        cancel_timers: Vec<String>,
        #[serde(default)]
        replies: Vec<V2Reply>,
        #[serde(default)]
        sends: Vec<SendSpec>,
        #[serde(default)]
        resolve_promises: Vec<V2PromiseResolve>,
        #[serde(default, deserialize_with = "deserialize_double_option")]
        pinned_build: Option<Option<String>>,
        #[serde(default)]
        active: Option<bool>,
        #[serde(default)]
        release: bool,
    },
    EffectResult {
        #[serde(with = "wire_entity_key")]
        entity_key: EntityKey,
        effect_id: String,
        #[serde(default)]
        scope: Option<String>,
        ok: bool,
        #[serde(default)]
        payload: Json,
    },
    StreamChunk {
        #[serde(with = "wire_entity_key")]
        entity_key: EntityKey,
        durable_seq: u64,
        sub_seq: u64,
        payload: Json,
    },
    Release {
        #[serde(with = "wire_entity_key")]
        entity_key: EntityKey,
        fence_token: u64,
    },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum ServerToWorker {
    Activate {
        #[serde(with = "wire_entity_key")]
        entity_key: EntityKey,
        fence_token: u64,
        version: u64,
        schema_version: u32,
        hot_state: Json,
        log_cursors: BTreeMap<String, LogCursor>,
        cancelled_scopes: Vec<String>,
        inbox: Vec<Item>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pinned_build: Option<String>,
    },
    InboxBatch {
        #[serde(with = "wire_entity_key")]
        entity_key: EntityKey,
        fence_token: u64,
        items: Vec<Item>,
    },
    DispatchEffect {
        #[serde(with = "wire_entity_key")]
        entity_key: EntityKey,
        effect_id: String,
        scope: Option<String>,
        kind: String,
        payload: Json,
        idempotency_key: String,
        attempt: u32,
    },
    CancelEffect {
        #[serde(with = "wire_entity_key")]
        entity_key: EntityKey,
        effect_id: String,
        scope: Option<String>,
    },
    CommitAck {
        request_id: String,
        #[serde(with = "wire_entity_key")]
        entity_key: EntityKey,
        version: u64,
        lsn: u64,
        log_cursors: BTreeMap<String, LogCursor>,
    },
    CommitErr {
        request_id: String,
        #[serde(with = "wire_entity_key")]
        entity_key: EntityKey,
        code: String,
        message: String,
    },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct EphemeralStreamEvent {
    #[serde(with = "wire_entity_key")]
    pub entity_key: EntityKey,
    pub durable_seq: u64,
    pub sub_seq: u64,
    pub payload: Json,
}
