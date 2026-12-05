//! The change between two JSON states, as the server's `state_patch` operations: the Rust port of the
//! Python package's `_patch.py`, so a host sends a commit's change without a Python round trip.
//!
//! A hosted owner commits after every step of a long-lived entity: sending the change instead of the whole
//! state keeps a commit's bytes and the server's writes proportional to what changed.

use durable_engine::PatchOp;
use serde_json::Value;

/// A string this long that changes sends only its changed part.
pub const SPLICE_MIN_CHARS: usize = 1024;

/// The operations that turn `old` into `new`; empty when they are equal.
pub fn state_patch(old: &Value, new: &Value) -> Vec<PatchOp> {
    let mut ops = Vec::new();
    diff(old, new, &mut Vec::new(), &mut ops);
    ops
}

fn same_kind(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Null, Value::Null)
        | (Value::Bool(_), Value::Bool(_))
        | (Value::String(_), Value::String(_))
        | (Value::Array(_), Value::Array(_))
        | (Value::Object(_), Value::Object(_)) => true,
        // An integer and a float are different JSON values, as Python's `type(a) is type(b)` says.
        (Value::Number(x), Value::Number(y)) => x.is_f64() == y.is_f64(),
        _ => false,
    }
}

fn diff(old: &Value, new: &Value, path: &mut Vec<Value>, ops: &mut Vec<PatchOp>) {
    if !same_kind(old, new) {
        ops.push(PatchOp::Set { path: path.clone(), value: new.clone() });
        return;
    }
    match (old, new) {
        (Value::Object(o), Value::Object(n)) => {
            for key in o.keys().filter(|k| !n.contains_key(*k)) {
                let mut p = path.clone();
                p.push(Value::String(key.clone()));
                ops.push(PatchOp::Remove { path: p });
            }
            for (key, value) in n {
                path.push(Value::String(key.clone()));
                match o.get(key) {
                    None => ops.push(PatchOp::Set { path: path.clone(), value: value.clone() }),
                    Some(before) if before != value => diff(before, value, path, ops),
                    Some(_) => {}
                }
                path.pop();
            }
        }
        (Value::Array(o), Value::Array(n)) => list_change(o, n, path, ops),
        (Value::String(o), Value::String(n)) if n.chars().count() >= SPLICE_MIN_CHARS => {
            if o != n {
                ops.push(string_change(o, n, path));
            }
        }
        _ => {
            if old != new {
                ops.push(PatchOp::Set { path: path.clone(), value: new.clone() });
            }
        }
    }
}

/// Item by item: the items both lists start and end with stay; between them, the items at the same place
/// change in place, then the extra ones are inserted or removed there.
fn list_change(old: &[Value], new: &[Value], path: &mut Vec<Value>, ops: &mut Vec<PatchOp>) {
    let (old_size, new_size) = (old.len(), new.len());
    let limit = old_size.min(new_size);
    let mut prefix = 0;
    while prefix < limit && old[prefix] == new[prefix] {
        prefix += 1;
    }
    let mut suffix = 0;
    while suffix < limit - prefix && old[old_size - 1 - suffix] == new[new_size - 1 - suffix] {
        suffix += 1;
    }
    let old_middle = old_size - prefix - suffix;
    let new_middle = new_size - prefix - suffix;
    let paired = old_middle.min(new_middle);
    for index in prefix..prefix + paired {
        path.push(Value::from(index));
        diff(&old[index], &new[index], path, ops);
        path.pop();
    }
    let at = prefix + paired;
    if new_middle > paired {
        let added: Vec<Value> = new[at..at + new_middle - paired].to_vec();
        if at == old_size {
            ops.push(PatchOp::Append { path: path.clone(), values: added });
        } else {
            ops.push(PatchOp::Splice { path: path.clone(), at, delete: 0, insert: Value::Array(added) });
        }
    } else if old_middle > paired {
        ops.push(PatchOp::Splice {
            path: path.clone(),
            at,
            delete: old_middle - paired,
            insert: Value::Array(Vec::new()),
        });
    }
}

/// A `splice` of the part between the common prefix and suffix (in characters), or a `set` when most of it
/// changed.
fn string_change(old: &str, new: &str, path: &[Value]) -> PatchOp {
    let o: Vec<char> = old.chars().collect();
    let n: Vec<char> = new.chars().collect();
    let limit = o.len().min(n.len());
    let prefix = o.iter().zip(&n).take_while(|(a, b)| a == b).count().min(limit);
    let suffix = o[prefix..]
        .iter()
        .rev()
        .zip(n[prefix..].iter().rev())
        .take_while(|(a, b)| a == b)
        .count()
        .min(limit - prefix);
    let insert: String = n[prefix..n.len() - suffix].iter().collect();
    if (n.len() - suffix - prefix) * 2 > n.len() {
        return PatchOp::Set { path: path.to_vec(), value: Value::String(new.to_string()) };
    }
    PatchOp::Splice {
        path: path.to_vec(),
        at: prefix,
        delete: o.len() - prefix - suffix,
        insert: Value::String(insert),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use durable_engine::StatePatch;
    use serde_json::json;

    fn roundtrip(old: Value, new: Value) -> Vec<PatchOp> {
        let ops = state_patch(&old, &new);
        let mut state = old;
        StatePatch { schema: 1, ops: ops.clone() }.apply(&mut state).expect("applies");
        assert_eq!(state, new);
        ops
    }

    #[test]
    fn a_patch_turns_the_old_state_into_the_new_one() {
        assert!(roundtrip(json!({"a": 1}), json!({"a": 1})).is_empty());
        roundtrip(json!({"a": 1, "b": [1, 2, 3]}), json!({"a": 1.0, "b": [1, 2, 3, 4], "c": true}));
        roundtrip(json!({"h": [1, 2, 3, 4]}), json!({"h": [1, 9, 2, 3, 4]}));
        roundtrip(json!({"h": [1, 2, 3, 4]}), json!({"h": [2, 3, 4]}));
        roundtrip(json!({"h": [{"x": 1}, {"x": 2}]}), json!({"h": [{"x": 1}, {"x": 3, "y": null}]}));
        roundtrip(json!([true]), json!([1]));
        roundtrip(json!({"gone": 1, "kept": 2}), json!({"kept": 2}));
        roundtrip(json!(1), json!("now a string"));
    }

    #[test]
    fn a_long_string_sends_its_changed_part_in_characters() {
        let old = "é".repeat(1500) + "end";
        let new = "é".repeat(1500) + "the new end";
        let ops = roundtrip(json!({"s": old}), json!({"s": new}));
        assert!(matches!(&ops[..], [PatchOp::Splice { at: 1500, .. }]), "{ops:?}");
    }
}
