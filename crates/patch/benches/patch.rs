//! The patch's cost on real states: what a hosted owner diffs and the server applies per
//! commit. `DURABLE_PATCH_STATES=<dir>` holds `<workload>.jsonl` files dumped by the host
//! (`DURABLE_DUMP_STATES`, one line `{"type","id","state"}` per commit); each pair of an
//! entity's consecutive states is one commit. Without the variable, a synthetic session.
//!
//! `cargo bench -p durable-patch --bench patch`

use std::collections::HashMap;
use std::hint::black_box;

use criterion::{criterion_group, criterion_main, BatchSize, Criterion, Throughput};
use durable_patch::{apply, diff, json_len, size_change};
use serde_json::{json, Value};

/// At most this many commits per workload, spread over the run.
const MAX_PAIRS: usize = 400;

fn workloads() -> Vec<(String, Vec<(Value, Value)>)> {
    let Some(dir) = std::env::var_os("DURABLE_PATCH_STATES") else {
        return vec![("synthetic".into(), synthetic())];
    };
    let mut out = Vec::new();
    let mut paths: Vec<_> = std::fs::read_dir(dir).expect("states dir").flatten().map(|e| e.path()).collect();
    paths.sort();
    for path in paths.into_iter().filter(|p| p.extension().is_some_and(|e| e == "jsonl")) {
        let name = path.file_stem().unwrap().to_string_lossy().into_owned();
        let text = std::fs::read_to_string(&path).expect("read states");
        let mut last: HashMap<(String, String), Value> = HashMap::new();
        let mut pairs = Vec::new();
        for line in text.lines() {
            let mut row: Value = serde_json::from_str(line).expect("a state line");
            let key = (row["type"].as_str().unwrap().to_owned(), row["id"].as_str().unwrap().to_owned());
            let state = row["state"].take();
            if let Some(old) = last.insert(key, state.clone()) {
                pairs.push((old, state));
            }
        }
        let step = pairs.len().div_ceil(MAX_PAIRS).max(1);
        let pairs: Vec<_> = pairs.into_iter().step_by(step).collect();
        out.push((name, pairs));
    }
    out
}

/// A session that grows by a turn of messages and streams text into the last one.
fn synthetic() -> Vec<(Value, Value)> {
    let mut state = json!({"history": [], "status": "idle", "turn": 0});
    let mut pairs = Vec::new();
    for turn in 0..200 {
        let old = state.clone();
        let history = state["history"].as_array_mut().unwrap();
        history.push(json!({"role": "user", "content": format!("question {turn} ").repeat(20)}));
        history.push(json!({"role": "assistant", "content": "x".repeat(2_000), "tool_calls": [{"id": turn, "out": "y".repeat(8_000)}]}));
        state["turn"] = json!(turn);
        state["status"] = json!(if turn % 2 == 0 { "running" } else { "idle" });
        pairs.push((old, state.clone()));
    }
    pairs
}

fn bench(c: &mut Criterion) {
    for (name, pairs) in workloads() {
        let patches: Vec<_> = pairs.iter().map(|(old, new)| diff(old, new)).collect();
        let state_bytes: usize = pairs.iter().map(|(_, new)| json_len(new)).sum();
        let patch_bytes: usize = patches.iter().map(|p| serde_json::to_vec(p).unwrap().len()).sum();
        let ops: usize = patches.iter().map(Vec::len).sum();
        eprintln!(
            "{name}: {} commits, state {} B/commit, patch {} B/commit, {:.1} ops/commit",
            pairs.len(),
            state_bytes / pairs.len().max(1),
            patch_bytes / pairs.len().max(1),
            ops as f64 / pairs.len().max(1) as f64
        );
        let mut group = c.benchmark_group(name);
        group.throughput(Throughput::Elements(pairs.len() as u64));
        group.bench_function("diff", |b| {
            b.iter(|| {
                for (old, new) in &pairs {
                    black_box(diff(old, new));
                }
            })
        });
        group.bench_function("apply", |b| {
            b.iter_batched(
                || pairs.iter().map(|(old, _)| old.clone()).collect::<Vec<_>>(),
                |mut olds| {
                    for (state, patch) in olds.iter_mut().zip(&patches) {
                        apply(state, patch).unwrap();
                    }
                    olds
                },
                BatchSize::LargeInput,
            )
        });
        let lens: Vec<usize> = pairs.iter().map(|(old, _)| json_len(old)).collect();
        group.bench_function("size_change", |b| {
            b.iter(|| {
                for (((old, _), patch), len) in pairs.iter().zip(&patches).zip(&lens) {
                    black_box(size_change(old, *len, patch));
                }
            })
        });
        group.bench_function("serialize", |b| {
            b.iter(|| {
                for patch in &patches {
                    black_box(serde_json::to_vec(patch).unwrap());
                }
            })
        });
        let wire: Vec<Vec<u8>> = patches.iter().map(|p| serde_json::to_vec(p).unwrap()).collect();
        group.bench_function("deserialize", |b| {
            b.iter(|| {
                for bytes in &wire {
                    black_box(serde_json::from_slice::<Vec<durable_patch::Op>>(bytes).unwrap());
                }
            })
        });
        group.finish();
    }
}

criterion_group!(benches, bench);
criterion_main!(benches);
