//! Prints the patch Rust makes for each diff case of a fixtures file, for the TS and
//! Python checks of `tools/patch-fixtures` to apply:
//! `cargo run -p durable-patch --example diff_fixtures -- <fixtures.json> > rust-patches.json`.

use serde_json::{json, Value};

fn main() {
    let path = std::env::args().nth(1).expect("usage: diff_fixtures <fixtures.json>");
    let fixtures: Value = serde_json::from_str(&std::fs::read_to_string(path).expect("read")).expect("json");
    let cases: Vec<Value> = fixtures["diff"]
        .as_array()
        .expect("diff cases")
        .iter()
        .map(|case| {
            let patch = durable_patch::diff(&case["old"], &case["new"]);
            json!({"name": case["name"], "old": case["old"], "new": case["new"], "patch": patch, "applied": case["applied"]})
        })
        .collect();
    println!("{}", serde_json::to_string(&json!({"diff": cases, "apply": fixtures["apply"]})).expect("serialize"));
}
