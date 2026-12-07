//! Over random states and random changes to them: a diff applied gives the new state, and the
//! server reads a diff's size change from the old state alone (no copy, no serialization of the
//! whole state), the exact change of the compact JSON length.

use durable_patch::{applied, diff, size_change};
use serde_json::{json, Value};

struct Rng(u64);

impl Rng {
    fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % n.max(1)
    }
}

fn value(rng: &mut Rng, depth: u32) -> Value {
    match rng.below(if depth > 2 { 4 } else { 6 }) {
        0 => Value::Null,
        1 => json!(rng.below(1000)),
        2 => json!(format!("é\"\n{}", "t".repeat(rng.below(80) as usize))),
        3 => json!(rng.below(2) == 0),
        4 => Value::Array((0..rng.below(5)).map(|_| value(rng, depth + 1)).collect()),
        _ => Value::Object((0..rng.below(5)).map(|i| (format!("k{i}"), value(rng, depth + 1))).collect()),
    }
}

fn mutate(rng: &mut Rng, v: &Value, depth: u32) -> Value {
    match v {
        Value::Object(map) if rng.below(4) != 0 => {
            let mut map = map.clone();
            for key in map.keys().cloned().collect::<Vec<_>>() {
                match rng.below(5) {
                    0 => {
                        map.shift_remove(&key);
                    }
                    1 => {
                        let changed = mutate(rng, &map[&key], depth + 1);
                        map.insert(key, changed);
                    }
                    _ => {}
                }
            }
            if rng.below(3) == 0 {
                map.insert(format!("new{}", rng.below(9)), value(rng, depth + 1));
            }
            Value::Object(map)
        }
        Value::Array(items) if rng.below(4) != 0 => {
            let mut items: Vec<Value> =
                items.iter().map(|i| if rng.below(4) == 0 { mutate(rng, i, depth + 1) } else { i.clone() }).collect();
            match rng.below(4) {
                0 => items.push(value(rng, depth + 1)),
                1 if !items.is_empty() => {
                    let at = rng.below(items.len() as u64) as usize;
                    items.remove(at);
                }
                2 => {
                    let at = rng.below(items.len() as u64 + 1) as usize;
                    items.insert(at, value(rng, depth + 1));
                }
                _ => {}
            }
            Value::Array(items)
        }
        Value::String(text) if rng.below(2) == 0 => {
            // Text that grows (an append) or changes inside (a replace).
            let mut changed = text.clone();
            if rng.below(2) == 0 {
                changed.insert_str(0, "ü\\");
            }
            changed.push_str(&"ü\\\"".repeat(rng.below(4) as usize));
            json!(changed)
        }
        _ => value(rng, depth),
    }
}

#[test]
fn a_diff_applies_and_its_size_change_is_exact() {
    let mut rng = Rng(0x2545_F491_4F6C_DD1D);
    let len = |v: &Value| serde_json::to_vec(v).unwrap().len() as i64;
    let (mut told, mut total) = (0, 0);
    for _ in 0..20_000 {
        let old = value(&mut rng, 0);
        let new = mutate(&mut rng, &old, 0);
        // patch.ts's quirk: an object root that becomes an array (or the reverse) is replaced,
        // then its items added again.
        if old.is_object() && new.is_array() || old.is_array() && new.is_object() {
            continue;
        }
        let ops = diff(&old, &new);
        assert_eq!(applied(&old, &ops).unwrap(), new, "{old} -> {new}: {ops:?}");
        total += 1;
        if let Some(change) = size_change(&old, len(&old) as usize, &ops) {
            told += 1;
            assert_eq!(change, len(&new) - len(&old), "{old} -> {new}: {ops:?}");
        }
    }
    assert!(told * 100 > total * 99, "size told for {told} of {total}");
}

#[test]
fn json_len_counts_what_serde_json_writes() {
    let mut rng = Rng(0x9E37_79B9_7F4A_7C15);
    let all: String = (0u32..0x80).filter_map(char::from_u32).chain("é👋\u{2028}\u{7f}".chars()).collect();
    for text in [all.as_str(), "", "\"\\", "plain text of more than eight bytes"] {
        assert_eq!(durable_patch::json_len(&json!(text)), serde_json::to_vec(&json!(text)).unwrap().len(), "{text:?}");
    }
    for _ in 0..5_000 {
        let v = value(&mut rng, 0);
        let v = json!({"v": v, "f": 1.5e300, "n": -12, "k\"\u{1}": [0.1, true, null]});
        assert_eq!(durable_patch::json_len(&v), serde_json::to_vec(&v).unwrap().len());
    }
}
