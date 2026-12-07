//! How many bytes a patch adds to a state's compact JSON, read from the state without applying
//! the patch: a server keeps a large state's length up to date per commit without copying the
//! state or serializing it again.

use std::collections::HashMap;

use serde_json::Value;

use crate::{canonical_index, json_eq, tokens, Op};

/// More ops than this: the pairwise check below costs more than applying to a copy.
const MAX_OPS: usize = 256;

/// The change in bytes of `state`'s compact JSON (`serde_json::to_vec`) that `ops` make;
/// `state_bytes` is its current length. `None` when reading `state` cannot tell: an op reads
/// what an earlier one changed (but for the sibling items a diff adds or removes in order), a
/// copy or a move, or an op that does not apply. Apply to a copy then.
pub fn size_change(state: &Value, state_bytes: usize, ops: &[Op]) -> Option<i64> {
    if ops.len() > MAX_OPS {
        return None;
    }
    let places: Vec<Place> = ops.iter().map(Place::of).collect::<Option<_>>()?;
    for (k, later) in places.iter().enumerate() {
        if places[..k].iter().any(|earlier| !independent(state, earlier, later)) {
            return None;
        }
    }
    let mut change: i64 = 0;
    // The members an object or an array gains or loses, per container, for the commas.
    let mut members: HashMap<&[String], (usize, i64)> = HashMap::new();
    for place in &places {
        let tokens = &place.tokens[..];
        change += match place.op {
            Op::Replace { value, .. } | Op::Add { value, .. } if place.root => len(value) - state_bytes as i64,
            Op::Replace { value, .. } | Op::Add { value, .. } => {
                let (key, parent_path) = tokens.split_last()?;
                match resolve(state, parent_path)? {
                    Value::Object(map) => match map.get(key) {
                        Some(old) => len(value) - len(old),
                        None => {
                            members.entry(parent_path).or_insert((map.len(), 0)).1 += 1;
                            entry_len(key, value)
                        }
                    },
                    Value::Array(items) => {
                        let insert = matches!(place.op, Op::Add { .. });
                        match (insert, key.as_str()) {
                            (true, "-") => grow(&mut members, parent_path, items.len(), value),
                            (true, _) => {
                                crate::array_index(key).ok()?;
                                grow(&mut members, parent_path, items.len(), value)
                            }
                            (false, _) => match canonical_index(key)? {
                                i if i < items.len() => len(value) - len(&items[i]),
                                i if i == items.len() => grow(&mut members, parent_path, items.len(), value),
                                _ => return None,
                            },
                        }
                    }
                    _ => return None,
                }
            }
            Op::Remove { .. } => {
                let (key, parent_path) = tokens.split_last()?;
                match resolve(state, parent_path)? {
                    Value::Object(map) => match map.get(key) {
                        Some(old) => {
                            members.entry(parent_path).or_insert((map.len(), 0)).1 -= 1;
                            -entry_len(key, old)
                        }
                        None => 0,
                    },
                    Value::Array(items) => match crate::array_index(key).ok()? {
                        i if i < items.len() => {
                            members.entry(parent_path).or_insert((items.len(), 0)).1 -= 1;
                            -len(&items[i])
                        }
                        _ => 0,
                    },
                    _ => return None,
                }
            }
            Op::Append { value, .. } => match (place.root, resolve(state, tokens)) {
                (true, _) if state.is_string() => text_len(value),
                (false, Some(Value::String(_))) => text_len(value),
                _ => 0,
            },
            Op::Test { path, value } => {
                let found = if path.is_empty() { Some(state) } else { resolve(state, tokens) };
                if !found.is_some_and(|found| json_eq(found, value)) {
                    return None;
                }
                0
            }
            Op::Copy { .. } | Op::Move { .. } => return None,
        };
    }
    for (now, delta) in members.into_values() {
        let after = usize::try_from(now as i64 + delta).ok()?;
        change += commas(after) - commas(now);
    }
    Some(change)
}

fn grow<'a>(members: &mut HashMap<&'a [String], (usize, i64)>, parent: &'a [String], now: usize, value: &Value) -> i64 {
    members.entry(parent).or_insert((now, 0)).1 += 1;
    len(value)
}

/// An op and the tokens of its path. `root`: it reads or replaces the whole state (patch.ts's
/// `""` and `"/"` for a replace or an append, `""` for an add).
struct Place<'a> {
    op: &'a Op,
    tokens: Vec<String>,
    root: bool,
}

impl<'a> Place<'a> {
    fn of(op: &'a Op) -> Option<Self> {
        let path = op.path();
        let root = match op {
            Op::Replace { .. } | Op::Append { .. } => path.is_empty() || path == "/",
            Op::Add { .. } | Op::Test { .. } => path.is_empty(),
            _ => false,
        };
        let tokens = if root || path.is_empty() {
            Vec::new()
        } else {
            tokens(path).ok()?.map(|t| t.into_owned()).collect()
        };
        Some(Place { op, tokens, root })
    }

    /// An add or a remove on an array item moves the items after it.
    fn shifts(&self) -> bool {
        matches!(self.op, Op::Add { .. } | Op::Remove { .. }) && !self.root
    }
}

/// Whether `later` reads only what `earlier` left as it was.
fn independent(state: &Value, earlier: &Place, later: &Place) -> bool {
    if earlier.root || later.root {
        return false;
    }
    let (e, l) = (&earlier.tokens, &later.tokens);
    if l.starts_with(e) || e.starts_with(l) {
        return false;
    }
    let common = e.iter().zip(l).take_while(|(a, b)| a == b).count();
    // They part at `common`: siblings in an object never move; in an array, an item added
    // or removed before `later`'s item moves it.
    if !(earlier.shifts() && e.len() == common + 1) {
        return true;
    }
    let Some(Value::Array(items)) = resolve(state, &e[..common]) else {
        return true;
    };
    let index = |token: &str| if token == "-" { Some(items.len()) } else { crate::array_index(token).ok() };
    let (Some(at), Some(item)) = (index(&e[common]), index(&l[common])) else {
        return false;
    };
    // An add needs no item to read: a diff adds items one after the other.
    item < at || (matches!(later.op, Op::Add { .. }) && l.len() == common + 1)
}

/// The value at `tokens`, an own key of each object or array on the way.
fn resolve<'a>(state: &'a Value, tokens: &[String]) -> Option<&'a Value> {
    tokens.iter().try_fold(state, |at, token| match at {
        Value::Object(map) => map.get(token),
        Value::Array(items) => items.get(canonical_index(token)?),
        _ => None,
    })
}

/// The length of `value` as compact JSON, as `serde_json::to_vec` writes it, without the buffer.
/// Counted, not written: strings by a table of what serde_json escapes, numbers by their text.
pub fn json_len(value: &Value) -> usize {
    match value {
        Value::Null => 4,
        Value::Bool(true) => 4,
        Value::Bool(false) => 5,
        Value::Number(n) => number_len(n),
        Value::String(s) => escaped_len(s) + 2,
        Value::Array(items) => 2 + items.len().saturating_sub(1) + items.iter().map(json_len).sum::<usize>(),
        Value::Object(map) => {
            2 + map.len().saturating_sub(1) + map.iter().map(|(k, v)| escaped_len(k) + 3 + json_len(v)).sum::<usize>()
        }
    }
}

fn number_len(n: &serde_json::Number) -> usize {
    struct Count(usize);
    impl std::io::Write for Count {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0 += buf.len();
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut count = Count(0);
    serde_json::to_writer(&mut count, n).expect("a number serializes");
    count.0
}

/// The bytes serde_json adds to escape each byte: `"` and `\` take a backslash, the control
/// characters with a short form (`\b \t \n \f \r`) one more byte, the others `\u00XX`.
const EXTRA: [u8; 256] = {
    let mut table = [0u8; 256];
    let mut b = 0;
    while b < 0x20 {
        table[b] = match b {
            0x08 | 0x09 | 0x0a | 0x0c | 0x0d => 1,
            _ => 5,
        };
        b += 1;
    }
    table[b'"' as usize] = 1;
    table[b'\\' as usize] = 1;
    table
};

/// A string's length as JSON writes it, without the quotes. Eight bytes at a time while none
/// needs escaping (no byte below 0x20, no `"`, no `\`), the common case of text.
fn escaped_len(text: &str) -> usize {
    let bytes = text.as_bytes();
    let mut extra = 0;
    let mut chunks = bytes.chunks_exact(8);
    for chunk in &mut chunks {
        let word = u64::from_le_bytes(chunk.try_into().unwrap());
        if !needs_escape(word) {
            continue;
        }
        extra += chunk.iter().map(|&b| EXTRA[b as usize] as usize).sum::<usize>();
    }
    extra += chunks.remainder().iter().map(|&b| EXTRA[b as usize] as usize).sum::<usize>();
    bytes.len() + extra
}

/// Whether a byte of `word` is below 0x20, a `"` or a `\` (the SWAR zero-byte test).
#[inline]
fn needs_escape(word: u64) -> bool {
    const ONES: u64 = 0x0101_0101_0101_0101;
    const HIGH: u64 = 0x8080_8080_8080_8080;
    let has_zero = |w: u64| w.wrapping_sub(ONES) & !w & HIGH;
    let below = word.wrapping_sub(ONES * 0x20) & !word & HIGH;
    below | has_zero(word ^ (ONES * b'"' as u64)) | has_zero(word ^ (ONES * b'\\' as u64)) != 0
}

fn len(value: &Value) -> i64 {
    json_len(value) as i64
}

/// A string's characters as JSON writes them (escaped), without the quotes. JSON escapes each
/// character alone, so an appended text adds its own escaped length.
fn text_len(text: &str) -> i64 {
    escaped_len(text) as i64
}

/// `"key":value` in an object.
fn entry_len(key: &str, value: &Value) -> i64 {
    text_len(key) + 3 + len(value)
}

fn commas(items: usize) -> i64 {
    items.saturating_sub(1) as i64
}
