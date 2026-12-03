//! Throughput of acknowledged sends (durable when acknowledged), against a
//! running server or cluster:
//!
//! `cargo run --release -p durable-server --example bench -- http://127.0.0.1:7233[,http://...] [concurrency] [seconds] [entities]`
//!
//! Each of `concurrency` tasks sends actions to one of `entities` entities
//! with an idempotency key, one at a time, for `seconds`. No worker runs: this
//! measures the write path (decide, append, fsync or Postgres commit, reply).

use durable_client::Client;
use durable_engine::{Action, EntityKey};
use serde_json::json;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

#[tokio::main]
async fn main() {
    let args: Vec<String> = std::env::args().collect();
    let url = args
        .get(1)
        .cloned()
        .unwrap_or_else(|| "http://127.0.0.1:7233".into());
    let concurrency: usize = args.get(2).and_then(|v| v.parse().ok()).unwrap_or(64);
    let seconds: u64 = args.get(3).and_then(|v| v.parse().ok()).unwrap_or(5);
    let entities: usize = args.get(4).and_then(|v| v.parse().ok()).unwrap_or(1000);
    let client = Client::new(url.clone()).with_retry_for(Duration::from_secs(10));
    let stop = Arc::new(AtomicBool::new(false));
    let latencies = Arc::new(Mutex::new(Vec::<u64>::new()));
    let run = format!(
        "{:x}",
        Instant::now().elapsed().as_nanos() ^ std::process::id() as u128
    );
    let started = Instant::now();
    let tasks: Vec<_> = (0..concurrency)
        .map(|t| {
            let (client, stop, latencies, run) =
                (client.clone(), stop.clone(), latencies.clone(), run.clone());
            tokio::spawn(async move {
                let mut mine = Vec::new();
                let mut i = 0u64;
                while !stop.load(Ordering::Relaxed) {
                    i += 1;
                    let e = EntityKey::new(
                        "bench",
                        format!("e{}", (t as u64 * 7919 + i) % entities as u64),
                    );
                    let a = Action {
                        ty: "add".into(),
                        payload: json!({ "n": 1 }),
                    };
                    let t0 = Instant::now();
                    if client
                        .send(&e, a, Some(format!("{run}-{t}-{i}")))
                        .await
                        .is_ok()
                    {
                        mine.push(t0.elapsed().as_micros() as u64);
                    }
                }
                latencies.lock().unwrap().extend(mine);
            })
        })
        .collect();
    tokio::time::sleep(Duration::from_secs(seconds)).await;
    stop.store(true, Ordering::Relaxed);
    for t in tasks {
        let _ = t.await;
    }
    let elapsed = started.elapsed().as_secs_f64();
    let mut l = latencies.lock().unwrap().clone();
    l.sort_unstable();
    let p = |q: f64| {
        if l.is_empty() {
            0.0
        } else {
            l[((l.len() - 1) as f64 * q) as usize] as f64 / 1000.0
        }
    };
    println!(
        "{url} concurrency {concurrency}: {:.0} acked sends/s ({} in {elapsed:.1} s), latency p50 {:.2} ms, p99 {:.2} ms",
        l.len() as f64 / elapsed,
        l.len(),
        p(0.5),
        p(0.99)
    );
}
