//! Apply state patches as the server does, for tests in other languages.
//!
//! Reads one JSON object per line on stdin, `{"state": ..., "ops": [...]}`,
//! and writes one line per input: `{"state": ...}` (the patched state) or
//! `{"error": "..."}`.

use durable_engine::StatePatch;
use serde_json::{json, Value as Json};
use std::io::{BufRead, Write};

fn main() {
    let stdout = std::io::stdout();
    let mut out = std::io::BufWriter::new(stdout.lock());
    for line in std::io::stdin().lock().lines() {
        let line = line.expect("stdin");
        let case: Json = serde_json::from_str(&line).expect("a JSON case per line");
        let mut state = case["state"].clone();
        let answer = match serde_json::from_value(case["ops"].clone()) {
            Ok(ops) => match (StatePatch { schema: 1, ops }).apply(&mut state) {
                Ok(()) => json!({ "state": state }),
                Err(error) => json!({ "error": error }),
            },
            Err(error) => json!({ "error": error.to_string() }),
        };
        writeln!(out, "{answer}").expect("stdout");
    }
}
