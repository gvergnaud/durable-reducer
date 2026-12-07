//! The patch format of the dashboard's `ts/packages/common/src/utils/patch/patch.ts`:
//! JSON Patch (RFC 6902, JSON Pointer paths) plus `{"op":"append","path","value":<text>}`.
//!
//! [`diff`] makes the same operations as patch.ts's `diff`, in the same order:
//! compare.ts (a port of fast-json-patch 3.1.1 `_generate`), then a `replace` of a string
//! that starts with the old string becomes an `append` of the rest. [`apply`] gives the same
//! state as patch.ts's `apply` (mutative for add/replace/remove, fast-json-patch for
//! test/copy/move, an append to a path that holds no string is skipped).
//!
//! The quirks of patch.ts are kept on purpose, so that a patch made on one side applies the
//! same on the other:
//! - the root is `replace` at `"/"` (also `""`), so a `replace` of the root key `""` (path
//!   `"/"`) replaces the whole state, as in patch.ts;
//! - a root value that is a literal on either side gives one root `replace` (or `append`),
//!   even when the values are equal;
//! - numbers compare as JavaScript numbers (`1 == 1.0`).

use std::borrow::Cow;

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

mod size;
pub use size::{json_len, size_change};

/// One operation. Serialized as patch.ts writes it: `op` first, then `path` and `value`, or
/// `from` and `path`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "lowercase")]
pub enum Op {
    Add { path: String, value: Value },
    Remove { path: String },
    Replace { path: String, value: Value },
    /// Appends `value` to the string at `path`; skipped when `path` holds no string.
    Append { path: String, value: String },
    Test { path: String, value: Value },
    Copy { from: String, path: String },
    Move { from: String, path: String },
}

impl Op {
    pub fn path(&self) -> &str {
        match self {
            Op::Add { path, .. }
            | Op::Remove { path }
            | Op::Replace { path, .. }
            | Op::Append { path, .. }
            | Op::Test { path, .. }
            | Op::Copy { path, .. }
            | Op::Move { path, .. } => path,
        }
    }

    fn name(&self) -> &'static str {
        match self {
            Op::Add { .. } => "add",
            Op::Remove { .. } => "remove",
            Op::Replace { .. } => "replace",
            Op::Append { .. } => "append",
            Op::Test { .. } => "test",
            Op::Copy { .. } => "copy",
            Op::Move { .. } => "move",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("patch op {index} ({op} {path}): {reason}")]
pub struct PatchError {
    pub index: usize,
    pub op: &'static str,
    pub path: String,
    pub reason: Reason,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum Reason {
    #[error("the path does not start with /")]
    BadPath,
    #[error("the path does not resolve")]
    Unresolvable,
    #[error("the from path does not resolve")]
    FromUnresolvable,
    #[error("the test failed")]
    TestFailed,
    #[error("an array index is not a number")]
    BadIndex,
}

// ---------------------------------------------------------------------------------------
// diff

/// The patch from `old` to `new`, as patch.ts's `diff(old, new)`.
pub fn diff(old: &Value, new: &Value) -> Vec<Op> {
    let mut ops = Vec::new();
    diff_into(old, new, &mut ops);
    ops
}

/// [`diff`], pushing onto `ops`.
pub fn diff_into(old: &Value, new: &Value, ops: &mut Vec<Op>) {
    if is_literal(old) || is_literal(new) {
        // patch.ts: a literal on either side is one root replace, made an append when both
        // are strings and the new one starts with the old one.
        ops.push(match (old, new) {
            (Value::String(o), Value::String(n)) if n.starts_with(o.as_str()) => Op::Append {
                path: "/".to_owned(),
                value: n[o.len()..].to_owned(),
            },
            _ => Op::Replace { path: "/".to_owned(), value: new.clone() },
        });
        return;
    }
    let mut path = String::new();
    generate(old, new, &mut path, ops);
}

fn is_literal(value: &Value) -> bool {
    !matches!(value, Value::Object(_) | Value::Array(_))
}

fn comparable(a: &Value, b: &Value) -> bool {
    matches!((a, b), (Value::Object(_), Value::Object(_)) | (Value::Array(_), Value::Array(_)))
}

/// compare.ts `generate`: `old` and `new` are each an object or an array.
fn generate(old: &Value, new: &Value, path: &mut String, ops: &mut Vec<Op>) {
    match (old, new) {
        (Value::Array(o), Value::Array(n)) => generate_array(o, n, path, ops),
        (Value::Object(o), Value::Object(n)) => generate_object(o, n, path, ops),
        _ => generate_mixed(old, new, path, ops),
    }
}

fn generate_object(old: &Map<String, Value>, new: &Map<String, Value>, path: &mut String, ops: &mut Vec<Op>) {
    let mut deleted = false;
    for (key, old_val) in old.iter().rev() {
        let len = path.len();
        push_segment(path, key);
        match new.get(key) {
            Some(new_val) => changed(old_val, new_val, path, ops),
            None => {
                ops.push(Op::Remove { path: path.clone() });
                deleted = true;
            }
        }
        path.truncate(len);
    }
    if !deleted && new.len() == old.len() {
        return;
    }
    for (key, new_val) in new {
        if !old.contains_key(key) {
            let len = path.len();
            push_segment(path, key);
            ops.push(Op::Add { path: path.clone(), value: new_val.clone() });
            path.truncate(len);
        }
    }
}

fn generate_array(old: &[Value], new: &[Value], path: &mut String, ops: &mut Vec<Op>) {
    let mut deleted = false;
    for t in (0..old.len()).rev() {
        let len = path.len();
        push_index(path, t);
        match new.get(t) {
            Some(new_val) => changed(&old[t], new_val, path, ops),
            None => {
                ops.push(Op::Remove { path: path.clone() });
                deleted = true;
            }
        }
        path.truncate(len);
    }
    if !deleted && new.len() == old.len() {
        return;
    }
    for (t, new_val) in new.iter().enumerate().skip(old.len()) {
        let len = path.len();
        push_index(path, t);
        ops.push(Op::Add { path: path.clone(), value: new_val.clone() });
        path.truncate(len);
    }
}

/// The root holds an array on one side and an object on the other: `_generate` walks the
/// old keys (indexes of an array are its keys), replaces the root for each one the new
/// value lacks, then adds the new keys the old value lacks.
fn generate_mixed(old: &Value, new: &Value, path: &mut String, ops: &mut Vec<Op>) {
    let old_keys = keys(old);
    for key in old_keys.iter().rev() {
        let old_val = own(old, key).expect("own key");
        match own(new, key) {
            Some(new_val) => {
                let len = path.len();
                push_segment(path, key);
                changed(old_val, new_val, path, ops);
                path.truncate(len);
            }
            None => ops.push(Op::Replace { path: path.clone(), value: new.clone() }),
        }
    }
    let new_keys = keys(new);
    if new_keys.len() == old_keys.len() {
        return;
    }
    for key in &new_keys {
        if own(old, key).is_none() {
            let len = path.len();
            push_segment(path, key);
            ops.push(Op::Add { path: path.clone(), value: own(new, key).expect("own key").clone() });
            path.truncate(len);
        }
    }
}

fn keys(value: &Value) -> Vec<Cow<'_, str>> {
    match value {
        Value::Array(items) => (0..items.len()).map(|i| Cow::Owned(i.to_string())).collect(),
        Value::Object(map) => map.keys().map(|k| Cow::Borrowed(k.as_str())).collect(),
        _ => Vec::new(),
    }
}

/// JavaScript `Object.hasOwn(value, key) ? value[key] : undefined` for JSON values.
fn own<'a>(value: &'a Value, key: &str) -> Option<&'a Value> {
    match value {
        Value::Object(map) => map.get(key),
        Value::Array(items) => canonical_index(key).and_then(|i| items.get(i)),
        _ => None,
    }
}

/// The values at `path` differ maybe: recurse into two objects or two arrays, else replace
/// what is not equal, as an append when the new string starts with the old one.
#[inline]
fn changed(old_val: &Value, new_val: &Value, path: &mut String, ops: &mut Vec<Op>) {
    if comparable(old_val, new_val) {
        generate(old_val, new_val, path, ops);
        return;
    }
    if literal_eq(old_val, new_val) {
        return;
    }
    ops.push(match (old_val, new_val) {
        // patch.ts reads the old value at the path again; "/" reads the root (an object or
        // an array here), so the root key "" never becomes an append.
        (Value::String(o), Value::String(n)) if path != "/" && n.starts_with(o.as_str()) => {
            Op::Append { path: path.clone(), value: n[o.len()..].to_owned() }
        }
        _ => Op::Replace { path: path.clone(), value: new_val.clone() },
    });
}

/// JavaScript `===` on two values that are not both objects nor both arrays: objects and
/// arrays are never equal to anything else.
fn literal_eq(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Null, Value::Null) => true,
        (Value::Bool(x), Value::Bool(y)) => x == y,
        (Value::Number(x), Value::Number(y)) => number_eq(x, y),
        (Value::String(x), Value::String(y)) => x == y,
        _ => false,
    }
}

fn number_eq(x: &serde_json::Number, y: &serde_json::Number) -> bool {
    if let (Some(a), Some(b)) = (x.as_i64(), y.as_i64()) {
        return a == b;
    }
    if let (Some(a), Some(b)) = (x.as_u64(), y.as_u64()) {
        return a == b;
    }
    x.as_f64() == y.as_f64()
}

/// fast-json-patch `_areEquals`: deep equality, keys in any order, numbers as JavaScript.
pub fn json_eq(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Array(x), Value::Array(y)) => x.len() == y.len() && x.iter().zip(y).all(|(p, q)| json_eq(p, q)),
        (Value::Object(x), Value::Object(y)) => {
            x.len() == y.len() && x.iter().all(|(k, v)| y.get(k).is_some_and(|w| json_eq(v, w)))
        }
        _ => literal_eq(a, b),
    }
}

fn push_segment(path: &mut String, key: &str) {
    path.push('/');
    if !key.contains(['~', '/']) {
        path.push_str(key);
        return;
    }
    for c in key.chars() {
        match c {
            '~' => path.push_str("~0"),
            '/' => path.push_str("~1"),
            _ => path.push(c),
        }
    }
}

fn push_index(path: &mut String, index: usize) {
    use std::fmt::Write;
    path.push('/');
    let _ = write!(path, "{index}");
}

/// An index as JavaScript owns it on an array: "0", or digits without a leading zero.
fn canonical_index(key: &str) -> Option<usize> {
    if key.is_empty() || (key.len() > 1 && key.starts_with('0')) || !key.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    key.parse().ok()
}

// ---------------------------------------------------------------------------------------
// apply

/// Applies `ops` to `state` in place, as patch.ts's `apply`. On an error, the ops before
/// the failed one stay applied; use [`applied`] to keep the state as it was.
pub fn apply(state: &mut Value, ops: &[Op]) -> Result<(), PatchError> {
    for (index, op) in ops.iter().enumerate() {
        apply_op(state, op).map_err(|reason| PatchError {
            index,
            op: op.name(),
            path: op.path().to_owned(),
            reason,
        })?;
    }
    Ok(())
}

/// [`apply`], moving the ops' values into `state` instead of copying them.
pub fn apply_owned(state: &mut Value, ops: Vec<Op>) -> Result<(), PatchError> {
    for (index, op) in ops.into_iter().enumerate() {
        let error = |op: &Op, reason| PatchError { index, op: op.name(), path: op.path().to_owned(), reason };
        let done = match op {
            Op::Replace { path, value } if path.is_empty() || path == "/" => {
                *state = value;
                Ok(())
            }
            Op::Add { path, value } if path.is_empty() => {
                *state = value;
                Ok(())
            }
            Op::Replace { path, value } => set(state, &path, value, false)
                .map_err(|reason| error(&Op::Replace { path, value: Value::Null }, reason)),
            Op::Add { path, value } => {
                set(state, &path, value, true).map_err(|reason| error(&Op::Add { path, value: Value::Null }, reason))
            }
            op => apply_op(state, &op).map_err(|reason| error(&op, reason)),
        };
        done?;
    }
    Ok(())
}

/// patch.ts's `apply` on a copy: the new state, or the error with `state` unchanged.
pub fn applied(state: &Value, ops: &[Op]) -> Result<Value, PatchError> {
    let mut next = state.clone();
    apply(&mut next, ops)?;
    Ok(next)
}

fn apply_op(state: &mut Value, op: &Op) -> Result<(), Reason> {
    match op {
        Op::Append { path, value } => {
            // patch.ts reads the string at the path and skips the op when there is none.
            if let Some(Value::String(text)) = at_path_mut(state, path) {
                text.push_str(value);
            }
            Ok(())
        }
        Op::Replace { path, value } if path.is_empty() || path == "/" => {
            *state = value.clone();
            Ok(())
        }
        Op::Add { path, value } if path.is_empty() => {
            *state = value.clone();
            Ok(())
        }
        Op::Replace { path, value } => set(state, path, value.clone(), false),
        Op::Add { path, value } => set(state, path, value.clone(), true),
        Op::Remove { path } => remove(state, path).map(drop),
        Op::Test { path, value } => {
            let found = pointer(state, path)?.ok_or(Reason::Unresolvable)?;
            if json_eq(found, value) {
                Ok(())
            } else {
                Err(Reason::TestFailed)
            }
        }
        Op::Copy { from, path } => {
            let value = pointer(state, from)?.ok_or(Reason::FromUnresolvable)?.clone();
            add_strict(state, path, value)
        }
        Op::Move { from, path } => {
            if pointer(state, from)?.is_none() {
                return Err(Reason::FromUnresolvable);
            }
            if from.is_empty() {
                return Ok(());
            }
            let value = remove(state, from)?.ok_or(Reason::FromUnresolvable)?;
            add_strict(state, path, value)
        }
    }
}

/// The JSON Pointer tokens of `path`, unescaped (`~1` then `~0`, as patch.ts).
fn tokens(path: &str) -> Result<impl Iterator<Item = Cow<'_, str>>, Reason> {
    let rest = path.strip_prefix('/').ok_or(Reason::BadPath)?;
    Ok(rest.split('/').map(|part| {
        if part.contains('~') {
            Cow::Owned(part.replace("~1", "/").replace("~0", "~"))
        } else {
            Cow::Borrowed(part)
        }
    }))
}

/// patch.ts `getAtPath`: `""` and `"/"` are the root; a step through anything but an own
/// key of an object or an array finds nothing.
fn at_path_mut<'a>(state: &'a mut Value, path: &str) -> Option<&'a mut Value> {
    if path.is_empty() || path == "/" {
        return Some(state);
    }
    let mut current = state;
    for token in tokens(path).ok()? {
        current = match current {
            Value::Object(map) => map.get_mut(token.as_ref())?,
            Value::Array(items) => items.get_mut(canonical_index(&token)?)?,
            _ => return None,
        };
    }
    Some(current)
}

/// fast-json-patch `getValueByPointer`; `""` is the root.
fn pointer<'a>(state: &'a Value, path: &str) -> Result<Option<&'a Value>, Reason> {
    if path.is_empty() {
        return Ok(Some(state));
    }
    let mut current = state;
    for token in tokens(path)? {
        let next = match current {
            Value::Object(map) => map.get(token.as_ref()),
            Value::Array(items) => canonical_index(&token).and_then(|i| items.get(i)),
            _ => None,
        };
        match next {
            Some(value) => current = value,
            None => return Ok(None),
        }
    }
    Ok(Some(current))
}

/// The parent container of `path` and the last token; every step must be an object or an
/// array (mutative dies otherwise).
fn parent_mut<'a, 'p>(state: &'a mut Value, path: &'p str) -> Result<(&'a mut Value, Cow<'p, str>), Reason> {
    let mut tokens = tokens(path)?.peekable();
    let mut current = state;
    loop {
        let token = tokens.next().ok_or(Reason::BadPath)?;
        if tokens.peek().is_none() {
            if !matches!(current, Value::Object(_) | Value::Array(_)) {
                return Err(Reason::Unresolvable);
            }
            return Ok((current, token));
        }
        current = match current {
            Value::Object(map) => map.get_mut(token.as_ref()).ok_or(Reason::Unresolvable)?,
            Value::Array(items) => {
                let index = canonical_index(&token).ok_or(Reason::Unresolvable)?;
                items.get_mut(index).ok_or(Reason::Unresolvable)?
            }
            _ => return Err(Reason::Unresolvable),
        };
    }
}

/// mutative's add and replace: an object key is set (in place when it exists); an array
/// takes `-` as a push, an add inserts (past the end: a push), a replace sets.
fn set(state: &mut Value, path: &str, value: Value, insert: bool) -> Result<(), Reason> {
    let (parent, key) = parent_mut(state, path)?;
    match parent {
        Value::Object(map) => {
            map.insert(key.into_owned(), value);
            Ok(())
        }
        Value::Array(items) => {
            if insert && key == "-" {
                items.push(value);
                return Ok(());
            }
            let index = array_index(&key)?;
            if insert {
                items.insert(index.min(items.len()), value);
            } else if index < items.len() {
                items[index] = value;
            } else if index == items.len() {
                items.push(value);
            } else {
                return Err(Reason::Unresolvable);
            }
            Ok(())
        }
        _ => Err(Reason::Unresolvable),
    }
}

/// fast-json-patch's add (for copy and move): an array index past the end is an error.
fn add_strict(state: &mut Value, path: &str, value: Value) -> Result<(), Reason> {
    if path.is_empty() {
        *state = value;
        return Ok(());
    }
    let (parent, key) = parent_mut(state, path)?;
    if let Value::Array(items) = parent {
        if key != "-" && array_index(&key)? > items.len() {
            return Err(Reason::Unresolvable);
        }
    }
    set(state, path, value, true)
}

/// mutative's remove: an object key is deleted (the others keep their order), an array
/// item spliced out; a missing one is a no-op.
fn remove(state: &mut Value, path: &str) -> Result<Option<Value>, Reason> {
    let (parent, key) = parent_mut(state, path)?;
    match parent {
        Value::Object(map) => Ok(map.shift_remove(key.as_ref())),
        Value::Array(items) => {
            let index = array_index(&key)?;
            Ok((index < items.len()).then(|| items.remove(index)))
        }
        _ => Err(Reason::Unresolvable),
    }
}

fn array_index(key: &str) -> Result<usize, Reason> {
    if key.is_empty() || !key.bytes().all(|b| b.is_ascii_digit()) {
        return Err(Reason::BadIndex);
    }
    key.parse().map_err(|_| Reason::BadIndex)
}
