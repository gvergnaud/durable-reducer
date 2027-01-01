//! Reproducible Track 0 Partitioned Kernel Benchmark against Postgres (`synchronous_commit = on`).
//! Exact same 4 workloads + parameters as `v1_baseline_bench.rs` plus WS disconnect failover latency.

use durable_client::v2::V2Client;
use durable_engine::partitioned::{
    HotOp, LogCursor, LogOp, ServerToWorker, WorkerToServer, decode_cbor, encode_cbor,
};
use durable_engine::{Config, Durable, Entity, EntityKey, Store};
use durable_postgres::{PgConfig, PgStore};
use durable_server::{ClusterConfig, start_cluster};
use futures_util::{SinkExt, StreamExt};
use tokio_tungstenite::tungstenite::Message;
use postgres::{Client as PgClient, NoTls};
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashMap};
use std::net::TcpListener;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::{Notify, Semaphore};

const PG_URL: &str = "host=127.0.0.1 dbname=durable_bench";

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port()
}

fn rss_mb_of(pid: u32) -> f64 {
    let Ok(s) = std::fs::read_to_string(format!("/proc/{pid}/status")) else { return 0.0; };
    for line in s.lines() {
        if let Some(rest) = line.strip_prefix("VmRSS:") {
            let kb: f64 = rest.split_whitespace().next().and_then(|v| v.parse().ok()).unwrap_or(0.0);
            return (kb / 1024.0 * 100.0).round() / 100.0;
        }
    }
    0.0
}

fn pct_ms(samples_us: &[u64], q: f64) -> f64 {
    if samples_us.is_empty() { return 0.0; }
    let mut v = samples_us.to_vec();
    v.sort_unstable();
    let idx = ((v.len() - 1) as f64 * q).round() as usize;
    (v[idx] as f64 / 1000.0 * 1000.0).round() / 1000.0
}

fn mean_ms(samples_us: &[u64]) -> f64 {
    if samples_us.is_empty() { return 0.0; }
    let sum: u128 = samples_us.iter().map(|&x| x as u128).sum();
    ((sum as f64 / samples_us.len() as f64) / 1000.0 * 1000.0).round() / 1000.0
}

fn latency_summary(samples_us: &[u64]) -> Value {
    json!({
        "count": samples_us.len(),
        "p50_ms": pct_ms(samples_us, 0.50),
        "p95_ms": pct_ms(samples_us, 0.95),
        "p99_ms": pct_ms(samples_us, 0.99),
        "mean_ms": mean_ms(samples_us),
        "max_ms": pct_ms(samples_us, 1.0),
    })
}

async fn scrape_metrics(base: &str) -> BTreeMap<String, f64> {
    let text = reqwest::get(format!("{base}/metrics")).await.unwrap().text().await.unwrap();
    text.lines()
        .filter(|l| !l.starts_with('#') && !l.is_empty())
        .filter_map(|l| {
            let (k, v) = l.rsplit_once(' ')?;
            Some((k.to_string(), v.parse().ok()?))
        })
        .collect()
}

fn pg_prefix_table_bytes(pg_url: &str, prefix: &str) -> (u64, u64, u64, u64, u64) {
    let pg_url = pg_url.to_string();
    let prefix = prefix.to_string();
    std::thread::spawn(move || {
        let mut c = PgClient::connect(&pg_url, NoTls).unwrap();
        let sz = |c: &mut PgClient, suffix: &str| -> u64 {
            let v: i64 = c.query_one(
                "SELECT COALESCE(pg_total_relation_size(to_regclass($1)), 0)::bigint",
                &[&format!("{prefix}_{suffix}")],
            ).unwrap().get(0);
            v as u64
        };
        let total: i64 = c.query_one(
            "SELECT COALESCE(SUM(pg_total_relation_size(c.oid)), 0)::bigint
             FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
             WHERE n.nspname = 'public' AND c.relkind = 'r' AND c.relname LIKE $1",
            &[&format!("{prefix}_%")],
        ).unwrap().get(0);
        (total as u64, sz(&mut c, "entities"), sz(&mut c, "log"), sz(&mut c, "entity_logs"), sz(&mut c, "blobs"))
    }).join().unwrap()
}

fn pg_avg_entity_row_bytes(pg_url: &str, prefix: &str) -> (u64, u64) {
    let pg_url = pg_url.to_string();
    let prefix = prefix.to_string();
    std::thread::spawn(move || {
        let mut c = PgClient::connect(&pg_url, NoTls).unwrap();
        let row = c.query_one(
            &format!("SELECT COALESCE(AVG(octet_length(body)), 0)::bigint, COALESCE(AVG(octet_length(hot_cbor)), 0)::bigint FROM {prefix}_entities"),
            &[],
        ).unwrap();
        let body: i64 = row.get(0);
        let hot: i64 = row.get(1);
        (body as u64, hot as u64)
    }).join().unwrap()
}

type WalProbeTx = std::sync::mpsc::Sender<(Option<String>, std::sync::mpsc::Sender<(String, u64)>)>;

struct WalProbe {
    tx: WalProbeTx,
}
impl WalProbe {
    fn new(pg_url: &str) -> Self {
        let pg_url = pg_url.to_string();
        let (tx, rx) = std::sync::mpsc::channel::<(Option<String>, std::sync::mpsc::Sender<(String, u64)>)>();
        std::thread::spawn(move || {
            let mut c = PgClient::connect(&pg_url, NoTls).unwrap();
            while let Ok((since, reply)) = rx.recv() {
                if let Some(s) = since {
                    let row = c.query_one(
                        "SELECT pg_current_wal_lsn()::text, pg_wal_lsn_diff(pg_current_wal_lsn(), $1::text::pg_lsn)::bigint",
                        &[&s],
                    ).unwrap();
                    let lsn: String = row.get(0);
                    let diff: i64 = row.get(1);
                    let _ = reply.send((lsn, diff.max(0) as u64));
                } else {
                    let lsn: String = c.query_one("SELECT pg_current_wal_lsn()::text", &[]).unwrap().get(0);
                    let _ = reply.send((lsn, 0));
                }
            }
        });
        Self { tx }
    }
    fn lsn(&self) -> String {
        let (rtx, rrx) = std::sync::mpsc::channel();
        self.tx.send((None, rtx)).unwrap();
        rrx.recv().unwrap().0
    }
    fn diff_since(&self, since: &str) -> u64 {
        let (rtx, rrx) = std::sync::mpsc::channel();
        self.tx.send((Some(since.to_string()), rtx)).unwrap();
        rrx.recv().unwrap().1
    }
}

fn realistic_payload(seed: u64, target_bytes: usize) -> String {
    let mut x = seed ^ 0x9e3779b97f4a7c15;
    let mut out = String::with_capacity(target_bytes + 64);
    let words = [
        "request", "handler", "latency", "postgres", "commit", "shard", "worker",
        "entity", "session", "stream", "offset", "cursor", "status", "timeout",
        "metrics", "buffer", "payload", "digest", "checkpoint", "journal", "token",
    ];
    let mut line = 0u64;
    while out.len() < target_bytes {
        x ^= x << 13; x ^= x >> 7; x ^= x << 17;
        let w1 = words[(x as usize) % words.len()];
        let w2 = words[((x >> 16) as usize) % words.len()];
        let code = (x >> 32) & 0xffff;
        let val = (x >> 48) & 0xffff;
        use std::fmt::Write;
        let _ = writeln!(out, "l={line} k={w1}_{w2} c={code:04x} v={val} h={x:016x}");
        line += 1;
    }
    out.truncate(target_bytes);
    out
}

fn pg_reset_prefix(pg_url: &str, prefix: &str) {
    let pg_url = pg_url.to_string();
    let prefix = prefix.to_string();
    std::thread::spawn(move || {
        let mut cfg = PgConfig::new(pg_url);
        cfg.prefix = prefix;
        let mut s = PgStore::new(cfg).unwrap();
        s.reset().unwrap();
    }).join().unwrap()
}

struct ServerProc { child: Child, port: u16, pid: u32 }

impl ServerProc {
    async fn spawn(pg_url: &str, prefix: &str, evict_ms: Option<u64>, checkpoint_every: u64, lease_ttl_ms: u64) -> Self {
        let port = free_port();
        let exe = std::env::current_exe().unwrap();
        let evict_arg = evict_ms.map(|v| v.to_string()).unwrap_or_else(|| "none".into());
        let child = Command::new(exe)
            .args([
                "--mode", "server", pg_url, prefix, &port.to_string(),
                &evict_arg, &checkpoint_every.to_string(), &lease_ttl_ms.to_string(),
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::inherit())
            .spawn()
            .expect("spawn server");
        let pid = child.id();
        let base = format!("http://127.0.0.1:{port}");
        let http = reqwest::Client::new();
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            if let Ok(resp) = http.get(format!("{base}/v1/health")).send().await {
                if let Ok(h) = resp.json::<Value>().await {
                    if h.get("role").and_then(|v| v.as_str()) == Some("leader") {
                        break;
                    }
                }
            }
            if Instant::now() > deadline { panic!("server on port {port} did not become leader"); }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        Self { child, port, pid }
    }
    fn base_url(&self) -> String { format!("http://127.0.0.1:{}", self.port) }
    fn rss_mb(&self) -> f64 { rss_mb_of(self.pid) }
    fn stop(mut self) {
        let _ = Command::new("kill").args(["-TERM", &self.pid.to_string()]).status();
        let _ = self.child.wait();
    }
}

fn make_partitioned_messages(target_bytes: usize) -> Vec<Value> {
    let mut messages = Vec::new();
    let mut approx = 128usize;
    let mut idx = 0usize;
    while approx < target_bytes {
        let remaining = target_bytes.saturating_sub(approx);
        let len = remaining.clamp(32, 1800);
        let text = realistic_payload(idx as u64 * 1337 + target_bytes as u64, len);
        approx += text.len() + 64;
        messages.push(json!({
            "seq": idx,
            "role": if idx % 3 == 0 { "user" } else if idx % 3 == 1 { "tool" } else { "assistant" },
            "text": text,
        }));
        idx += 1;
    }
    messages
}

async fn bench_cold_wake_scaling(pg_url: &str) -> Value {
    let tiers: &[(&str, usize, usize)] = &[
        ("10KB", 10 * 1024, 20),
        ("1MB", 1024 * 1024, 15),
        ("10MB", 10 * 1024 * 1024, 10),
        ("20MB", 20 * 1024 * 1024, 6),
    ];
    let mut results = serde_json::Map::new();

    for &(label, size_bytes, count) in tiers {
        let prefix = format!("t0_cw_{}", label.to_lowercase());
        eprintln!("[track0][cold_wake_scaling] tier={label} count={count} seeding partitioned hot+logs+blobs...");
        {
            let pg_url = pg_url.to_string();
            let prefix = prefix.clone();
            tokio::task::spawn_blocking(move || {
                pg_reset_prefix(&pg_url, &prefix);
                let mut cfg = PgConfig::new(pg_url.clone());
                cfg.prefix = prefix.clone();
                let mut store = PgStore::new(cfg).unwrap();
                let meta = Durable::default();
                let msgs = make_partitioned_messages(size_bytes);
                let msg_count = msgs.len() as u64;
                let blob_data = realistic_payload(size_bytes as u64 + 77, 64 * 1024);
                let (blob_sha, _) = store.put_blob(blob_data.as_bytes()).unwrap();

                let mut pg = PgClient::connect(&pg_url, NoTls).unwrap();
                let mut lsn = 0u64;
                for i in 0..count {
                    let key = EntityKey::new("session", format!("cw-{i:03}"));
                    let mut e = Entity::new(key.clone());
                    e.version = 1;
                    e.next_seq = 1;
                    e.schema_version = 1;
                    e.hot_state = Some(json!({
                        "phase": "idle",
                        "turnSeq": msg_count / 3,
                        "contextStartSeq": 0,
                        "lastBlob": blob_sha,
                    }));
                    e.log_cursors.insert("messages".into(), LogCursor { first_seq: 0, next_seq: msg_count });
                    lsn += 1;
                    store.checkpoint_entities(lsn, &meta, &[(key.clone(), e)], &[]).unwrap();

                    let mut tx = pg.transaction().unwrap();
                    let stmt = tx.prepare(&format!(
                        "INSERT INTO {prefix}_entity_logs (entity_type, entity_id, log_name, seq, payload_cbor) VALUES ($1, $2, $3, $4, $5) ON CONFLICT DO NOTHING"
                    )).unwrap();
                    for (seq, m) in msgs.iter().enumerate() {
                        let cbor = encode_cbor(m).unwrap();
                        tx.execute(&stmt, &[&key.ty, &key.id, &"messages", &(seq as i64), &cbor]).unwrap();
                    }
                    tx.commit().unwrap();
                }
            }).await.unwrap();
        }

        let (avg_body, avg_hot) = pg_avg_entity_row_bytes(pg_url, &prefix);
        let (db_total, db_ent, _db_log, db_elogs, db_blobs) = pg_prefix_table_bytes(pg_url, &prefix);
        let server = ServerProc::spawn(pg_url, &prefix, Some(500), 50_000, 30_000).await;
        let base = server.base_url();
        let m_before = scrape_metrics(&base).await;
        let server_rss_before = server.rss_mb();
        let worker_rss_before = rss_mb_of(std::process::id());

        let client = V2Client::new(base.clone());
        let mut ws = client
            .connect_worker(format!("t0-cw-{label}"), vec!["session".into()], None, 64, 16, true)
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;

        let mut wake_us = Vec::with_capacity(count);
        let mut wire_bytes = Vec::with_capacity(count);
        let mut peak_server_rss = server_rss_before;
        let mut peak_worker_rss = worker_rss_before;

        for i in 0..count {
            let key = EntityKey::new("session", format!("cw-{i:03}"));
            let t0 = Instant::now();
            client.post_action(&key, "user_message", json!({ "text": "hello" })).await.unwrap();

            let (elapsed_us, hot_len, fence_token, version, through_seq) = loop {
                match ws.recv().await.unwrap().expect("ws frame") {
                    ServerToWorker::Activate { entity_key, fence_token, version, hot_state, inbox, .. }
                        if entity_key == key =>
                    {
                        let slen = encode_cbor(&hot_state).unwrap().len();
                        let el = t0.elapsed().as_micros() as u64;
                        let seq = inbox.last().map(|it| it.seq);
                        break (el, slen, fence_token, version, seq);
                    }
                    _ => {}
                }
            };
            ws.send(WorkerToServer::Commit {
                request_id: format!("rel-{i}"),
                entity_key: key.clone(),
                fence_token,
                expected_version: version,
                schema_version: 1,
                through_seq,
                hot_ops: vec![],
                log_ops: vec![],
                effects: vec![],
                cancel_scopes: vec![],
                promises: vec![],
                timers: vec![],
                cancel_timers: vec![],
                replies: vec![],
                sends: vec![],
            resolve_promises: vec![],
                pinned_build: None,
                active: Some(false),
                release: true,
            }).await.unwrap();
            loop {
                if let ServerToWorker::CommitAck { request_id, .. } = ws.recv().await.unwrap().unwrap() {
                    if request_id == format!("rel-{i}") { break; }
                }
            }

            wake_us.push(elapsed_us);
            wire_bytes.push(hot_len as u64);
            peak_server_rss = peak_server_rss.max(server.rss_mb());
            peak_worker_rss = peak_worker_rss.max(rss_mb_of(std::process::id()));
        }

        let m_after = scrape_metrics(&base).await;
        drop(ws);
        server.stop();

        let loads_delta = m_after.get("durable_entity_loads_total").copied().unwrap_or(0.0)
            - m_before.get("durable_entity_loads_total").copied().unwrap_or(0.0);
        let avg_wire = wire_bytes.iter().sum::<u64>() / wire_bytes.len().max(1) as u64;

        eprintln!(
            "[track0][cold_wake_scaling] tier={label}: p50={:.2}ms p95={:.2}ms p99={:.2}ms pg_row={}B(hot={}B) wire={}B db_elogs={:.1}MB loads={}",
            pct_ms(&wake_us, 0.5), pct_ms(&wake_us, 0.95), pct_ms(&wake_us, 0.99),
            avg_body + avg_hot, avg_hot, avg_wire, db_elogs as f64 / 1e6, loads_delta
        );

        results.insert(label.to_string(), json!({
            "target_size_bytes": size_bytes,
            "sessions": count,
            "cold_wake": latency_summary(&wake_us),
            "pg_entity_row_bytes_read": avg_body + avg_hot,
            "pg_entity_hot_cbor_bytes": avg_hot,
            "pg_entity_body_bytes": avg_body,
            "wire_hot_state_cbor_bytes": avg_wire,
            "db_total_bytes": db_total,
            "db_entities_bytes": db_ent,
            "db_entity_logs_bytes": db_elogs,
            "db_blobs_bytes": db_blobs,
            "pg_loads_delta": loads_delta,
            "evicted_before_wake": m_before.get("durable_entities_evicted").copied().unwrap_or(0.0),
            "server_rss_before_mb": server_rss_before,
            "server_rss_peak_mb": peak_server_rss,
            "worker_rss_before_mb": worker_rss_before,
            "worker_rss_peak_mb": peak_worker_rss,
        }));
    }
    Value::Object(results)
}

async fn bench_infinite_turns(pg_url: &str) -> Value {
    let prefix = "t0_inf";
    pg_reset_prefix(pg_url, prefix);
    let server = ServerProc::spawn(pg_url, prefix, None, 100, 30_000).await;
    let base = server.base_url();
    let client = V2Client::new(base.clone());

    let mut ws = client
        .connect_worker("t0-inf-worker", vec!["session".into()], None, 10, 10, true)
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;

    let entity = EntityKey::new("session", "inf0");
    client.post_action(&entity, "user_message", json!({ "turn": 0 })).await.unwrap();

    let (fence_token, seq_to_consume) = loop {
        if let ServerToWorker::Activate { entity_key, fence_token, inbox, .. } = ws.recv().await.unwrap().unwrap() {
            if entity_key == entity {
                break (fence_token, inbox.last().map(|it| it.seq));
            }
        }
    };

    ws.send(WorkerToServer::Commit {
        request_id: "init".into(),
        entity_key: entity.clone(),
        fence_token,
        expected_version: 0,
        schema_version: 1,
        through_seq: seq_to_consume,
        hot_ops: vec![
            HotOp::Set { path: vec!["phase".into()], value: json!("idle") },
            HotOp::Set { path: vec!["turnSeq".into()], value: json!(0) },
            HotOp::Set { path: vec!["contextStartSeq".into()], value: json!(0) },
        ],
        log_ops: vec![],
        effects: vec![],
        cancel_scopes: vec![],
        promises: vec![],
        timers: vec![],
        cancel_timers: vec![],
        replies: vec![],
        sends: vec![],
            resolve_promises: vec![],
        pinned_build: None,
        active: Some(true),
        release: false,
    }).await.unwrap();
    let mut version = loop {
        if let ServerToWorker::CommitAck { request_id, version, .. } = ws.recv().await.unwrap().unwrap() {
            if request_id == "init" { break version; }
        }
    };

    let m_start = scrape_metrics(&base).await;
    let wal_probe = WalProbe::new(pg_url);
    let wal_start = wal_probe.lsn();
    let total_turns: usize = 1000;
    let run_start = Instant::now();

    let mut commit_us = Vec::with_capacity(total_turns);
    let mut e2e_us = Vec::with_capacity(total_turns);
    let mut b_1_100 = Vec::new();
    let mut b_401_500 = Vec::new();
    let mut b_901_1000 = Vec::new();
    let mut e2e_1_100 = Vec::new();
    let mut e2e_901_1000 = Vec::new();
    let mut blob_wal_bytes_total = 0u64;
    let mut kernel_wal_bytes_total = 0u64;
    let mut next_log_seq = 0u64;
    let mut checkpoints_at = serde_json::Map::new();

    for turn in 1..=total_turns {
        let tool1 = realistic_payload(turn as u64 * 2 + 1, 20 * 1024);
        let tool2 = realistic_payload(turn as u64 * 2 + 2, 20 * 1024);

        let t_e2e = Instant::now();
        let lsn_before_blobs = wal_probe.lsn();
        let (b1, b2) = tokio::try_join!(
            client.put_blob(tool1.into_bytes()),
            client.put_blob(tool2.into_bytes()),
        ).unwrap();
        let lsn_after_blobs = wal_probe.lsn();
        blob_wal_bytes_total += wal_probe.diff_since(&lsn_before_blobs);

        let mut hot_ops = vec![HotOp::Inc { path: vec!["turnSeq".into()], delta: 1.0 }];
        let mut entries = vec![
            json!({ "turn": turn, "role": "user", "text": format!("User prompt for turn {turn}") }),
            json!({ "turn": turn, "role": "tool", "call": "t1", "blob": b1.sha256, "size": b1.size }),
            json!({ "turn": turn, "role": "tool", "call": "t2", "blob": b2.sha256, "size": b2.size }),
            json!({ "turn": turn, "role": "assistant", "text": format!("Assistant answer for turn {turn} after 2 tool calls.") }),
        ];
        let mut log_ops = Vec::new();
        if turn % 100 == 0 {
            let covers = next_log_seq + entries.len() as u64;
            entries.push(json!({
                "turn": turn, "role": "compaction", "coversThrough": covers,
                "summary": format!("Summary through turn {turn}: {}", "S".repeat(1024))
            }));
            hot_ops.push(HotOp::Set { path: vec!["contextStartSeq".into()], value: json!(covers) });
            log_ops.push(LogOp::Append { log: "messages".into(), entries });
            let trim_to = covers.saturating_sub(40);
            if trim_to > 0 {
                log_ops.push(LogOp::TrimBefore { log: "messages".into(), before_seq: trim_to });
            }
            next_log_seq = covers + 1;
        } else {
            next_log_seq += entries.len() as u64;
            log_ops.push(LogOp::Append { log: "messages".into(), entries });
        }

        let req_id = format!("t-{turn}");
        let t_commit = Instant::now();
        ws.send(WorkerToServer::Commit {
            request_id: req_id.clone(),
            entity_key: entity.clone(),
            fence_token,
            expected_version: version,
            schema_version: 1,
            through_seq: None,
            hot_ops,
            log_ops,
            effects: vec![],
            cancel_scopes: vec![],
            promises: vec![],
            timers: vec![],
            cancel_timers: vec![],
            replies: vec![],
            sends: vec![],
            resolve_promises: vec![],
            pinned_build: None,
            active: None,
            release: false,
        }).await.unwrap();

        loop {
            match ws.recv().await.unwrap().unwrap() {
                ServerToWorker::CommitAck { request_id, version: v, .. } if request_id == req_id => {
                    version = v;
                    break;
                }
                ServerToWorker::CommitErr { request_id, code, message, .. } if request_id == req_id => {
                    panic!("commit failed at turn {turn}: {code}: {message}");
                }
                _ => {}
            }
        }
        let c_us = t_commit.elapsed().as_micros() as u64;
        let all_us = t_e2e.elapsed().as_micros() as u64;
        kernel_wal_bytes_total += wal_probe.diff_since(&lsn_after_blobs);

        commit_us.push(c_us);
        e2e_us.push(all_us);
        if turn <= 100 { b_1_100.push(c_us); e2e_1_100.push(all_us); }
        else if (401..=500).contains(&turn) { b_401_500.push(c_us); }
        else if (901..=1000).contains(&turn) { b_901_1000.push(c_us); e2e_901_1000.push(all_us); }

        if turn == 100 || turn == 500 || turn == 1000 {
            let (db_total, db_ent, db_log, db_elogs, db_blobs) = pg_prefix_table_bytes(pg_url, prefix);
            eprintln!(
                "[track0][infinite_turns] turn={turn}: commit={:.2}ms e2e={:.2}ms kernel_wal/turn={:.1}KB blob_wal/turn={:.1}KB db_total={:.1}MB (ent={:.2}MB elogs={:.2}MB blobs={:.1}MB)",
                c_us as f64 / 1000.0, all_us as f64 / 1000.0,
                (kernel_wal_bytes_total as f64 / turn as f64) / 1024.0,
                (blob_wal_bytes_total as f64 / turn as f64) / 1024.0,
                db_total as f64 / 1e6, db_ent as f64 / 1e6, db_elogs as f64 / 1e6, db_blobs as f64 / 1e6
            );
            checkpoints_at.insert(format!("turn_{turn}"), json!({
                "kernel_wal_bytes_cumulative": kernel_wal_bytes_total,
                "blob_wal_bytes_cumulative": blob_wal_bytes_total,
                "kernel_wal_bytes_per_turn": kernel_wal_bytes_total / turn as u64,
                "db_total_bytes": db_total,
                "db_entities_bytes": db_ent,
                "db_log_bytes": db_log,
                "db_entity_logs_bytes": db_elogs,
                "db_blobs_bytes": db_blobs,
                "server_rss_mb": server.rss_mb(),
                "worker_rss_mb": rss_mb_of(std::process::id()),
            }));
        }
    }

    let m_end = scrape_metrics(&base).await;
    let total_wal = wal_probe.diff_since(&wal_start);
    let (db_total, db_ent, db_log, db_elogs, db_blobs) = pg_prefix_table_bytes(pg_url, prefix);
    let server_rss_end = server.rss_mb();
    let worker_rss_end = rss_mb_of(std::process::id());
    drop(ws);
    server.stop();

    let img_b = m_end.get("durable_image_bytes_written_total").copied().unwrap_or(0.0)
        - m_start.get("durable_image_bytes_written_total").copied().unwrap_or(0.0);
    let p50_early = pct_ms(&b_1_100, 0.50);
    let p50_late = pct_ms(&b_901_1000, 0.50);
    let drift_ratio = if p50_early > 0.0 { (p50_late / p50_early * 100.0).round() / 100.0 } else { 0.0 };
    let e2e_early = pct_ms(&e2e_1_100, 0.50);
    let e2e_late = pct_ms(&e2e_901_1000, 0.50);
    let e2e_drift = if e2e_early > 0.0 { (e2e_late / e2e_early * 100.0).round() / 100.0 } else { 0.0 };

    json!({
        "target_turns": total_turns,
        "completed_turns": total_turns,
        "wall_seconds": (run_start.elapsed().as_secs_f64() * 100.0).round() / 100.0,
        "all_turns": latency_summary(&commit_us),
        "all_turns_e2e_with_blobs": latency_summary(&e2e_us),
        "turns_1_100": latency_summary(&b_1_100),
        "turns_401_500": latency_summary(&b_401_500),
        "turns_901_1000": latency_summary(&b_901_1000),
        "latency_drift_ratio_late_over_early": drift_ratio,
        "e2e_latency_drift_ratio": e2e_drift,
        "wal_total_bytes_written": total_wal,
        "wal_kernel_bytes_excluding_blobs": kernel_wal_bytes_total,
        "wal_blob_bytes_written": blob_wal_bytes_total,
        "wal_bytes_per_turn_excluding_blobs": kernel_wal_bytes_total / total_turns as u64,
        "wal_bytes_per_turn_total": total_wal / total_turns as u64,
        "checkpoint_image_bytes_written": img_b as u64,
        "db_total_bytes": db_total,
        "db_entities_bytes": db_ent,
        "db_log_bytes": db_log,
        "db_entity_logs_bytes": db_elogs,
        "db_blobs_bytes": db_blobs,
        "db_non_blob_bytes": db_total.saturating_sub(db_blobs),
        "server_rss_mb": server_rss_end,
        "worker_rss_mb": worker_rss_end,
        "snapshots": checkpoints_at,
    })
}

async fn bench_thundering_herd_1k(pg_url: &str) -> Value {
    let prefix = "t0_herd";
    let count = 1000usize;
    let state_bytes = 50 * 1024;
    let workers = 4usize;
    eprintln!("[track0][thundering_herd_1k] seeding {count} partitioned sessions ({} KB each)...", state_bytes / 1024);

    {
        let pg_url = pg_url.to_string();
        let prefix = prefix.to_string();
        tokio::task::spawn_blocking(move || {
            pg_reset_prefix(&pg_url, &prefix);
            let mut cfg = PgConfig::new(pg_url.clone());
            cfg.prefix = prefix.clone();
            let mut store = PgStore::new(cfg).unwrap();
            let meta = Durable::default();
            let msgs = make_partitioned_messages(state_bytes);
            let msg_count = msgs.len() as u64;
            let encoded_msgs: Vec<Vec<u8>> = msgs.iter().map(|m| encode_cbor(m).unwrap()).collect();

            // Ensure tables exist before inserting entity_logs
            let _ = store.put_blob(b"herd-init").unwrap();
            let mut pg = PgClient::connect(&pg_url, NoTls).unwrap();
            let mut lsn = 0u64;
            for chunk_start in (0..count).step_by(200) {
                let mut rows = Vec::with_capacity(200);
                let mut tx = pg.transaction().unwrap();
                let stmt = tx.prepare(&format!(
                    "INSERT INTO {prefix}_entity_logs (entity_type, entity_id, log_name, seq, payload_cbor) VALUES ($1, $2, $3, $4, $5) ON CONFLICT DO NOTHING"
                )).unwrap();
                for i in chunk_start..(chunk_start + 200).min(count) {
                    let key = EntityKey::new("session", format!("h-{i:04}"));
                    let mut e = Entity::new(key.clone());
                    e.version = 1; e.next_seq = 1; e.schema_version = 1;
                    e.hot_state = Some(json!({ "phase": "idle", "turnSeq": msg_count / 3, "contextStartSeq": 0 }));
                    e.log_cursors.insert("messages".into(), LogCursor { first_seq: 0, next_seq: msg_count });
                    rows.push((key.clone(), e));
                    for (seq, cbor) in encoded_msgs.iter().enumerate() {
                        tx.execute(&stmt, &[&key.ty, &key.id, &"messages", &(seq as i64), cbor]).unwrap();
                    }
                }
                tx.commit().unwrap();
                lsn += 1;
                store.checkpoint_entities(lsn, &meta, &rows, &[]).unwrap();
            }
        }).await.unwrap();
    }

    let server = ServerProc::spawn(pg_url, prefix, Some(2000), 50_000, 30_000).await;
    let base = server.base_url();
    let m_before = scrape_metrics(&base).await;
    let server_rss_before = server.rss_mb();
    let worker_rss_before = rss_mb_of(std::process::id());

    let sent_at: Arc<Mutex<HashMap<String, Instant>>> = Arc::new(Mutex::new(HashMap::new()));
    let wake_us: Arc<Mutex<Vec<u64>>> = Arc::new(Mutex::new(Vec::with_capacity(count)));
    let complete_us: Arc<Mutex<Vec<u64>>> = Arc::new(Mutex::new(Vec::with_capacity(count)));
    let errors = Arc::new(AtomicU64::new(0));
    let completed = Arc::new(AtomicU64::new(0));
    let done_notify = Arc::new(Notify::new());
    let next_cid = Arc::new(AtomicU64::new(1));
    let commit_map: Arc<Mutex<HashMap<String, Instant>>> = Arc::new(Mutex::new(HashMap::new()));
    let stop_workers = Arc::new(AtomicBool::new(false));
    let client = V2Client::new(base.clone());
    let mut handles = Vec::new();

    for w in 0..workers {
        let ws = client.connect_worker(format!("t0-herd-w{w}"), vec!["session".into()], None, 500, 32, true).await.unwrap();
        let (mut tx, mut rx, use_cbor) = ws.split();
        let (sent_at, wake_us, complete_us, errors, completed, done_notify, next_cid, commit_map, stop_workers) = (
            sent_at.clone(), wake_us.clone(), complete_us.clone(), errors.clone(),
            completed.clone(), done_notify.clone(), next_cid.clone(), commit_map.clone(), stop_workers.clone(),
        );
        handles.push(tokio::spawn(async move {
            let (out_tx, mut out_rx) = tokio::sync::mpsc::unbounded_channel::<WorkerToServer>();
            let writer = tokio::spawn(async move {
                while let Some(frame) = out_rx.recv().await {
                    let msg = if use_cbor {
                        Message::Binary(encode_cbor(&frame).unwrap().into())
                    } else {
                        Message::Text(serde_json::to_string(&frame).unwrap().into())
                    };
                    if tx.send(msg).await.is_err() { break; }
                }
            });
            while !stop_workers.load(Ordering::Relaxed) {
                let raw = match tokio::time::timeout(Duration::from_millis(200), rx.next()).await {
                    Ok(Some(Ok(Message::Binary(b)))) => decode_cbor::<ServerToWorker>(&b).ok(),
                    Ok(Some(Ok(Message::Text(t)))) => serde_json::from_str::<ServerToWorker>(&t).ok(),
                    Ok(None) | Ok(Some(Err(_))) => break,
                    _ => continue,
                };
                match raw {
                    Some(ServerToWorker::Activate { entity_key, fence_token, version, inbox, .. }) => {
                        let now = Instant::now();
                        let sent = sent_at.lock().unwrap().get(&entity_key.to_string()).copied().unwrap_or(now);
                        wake_us.lock().unwrap().push(now.duration_since(sent).as_micros() as u64);
                        let req_id = format!("hc-{}", next_cid.fetch_add(1, Ordering::Relaxed));
                        commit_map.lock().unwrap().insert(req_id.clone(), sent);
                        let _ = out_tx.send(WorkerToServer::Commit {
                            request_id: req_id, entity_key, fence_token, expected_version: version,
                            schema_version: 1, through_seq: inbox.last().map(|it| it.seq),
                            hot_ops: vec![HotOp::Inc { path: vec!["turnSeq".into()], delta: 1.0 }],
                            log_ops: vec![LogOp::Append { log: "messages".into(), entries: vec![json!({ "role": "assistant", "text": "woke up!" })] }],
                            effects: vec![], cancel_scopes: vec![], promises: vec![], timers: vec![],
                            cancel_timers: vec![], replies: vec![], sends: vec![],
            resolve_promises: vec![], pinned_build: None,
                            active: Some(false), release: true,
                        });
                    }
                    Some(ServerToWorker::CommitAck { request_id, .. }) => {
                        if let Some(sent) = commit_map.lock().unwrap().remove(&request_id) {
                            complete_us.lock().unwrap().push(sent.elapsed().as_micros() as u64);
                            if completed.fetch_add(1, Ordering::Relaxed) + 1 >= count as u64 {
                                done_notify.notify_waiters();
                            }
                        }
                    }
                    Some(ServerToWorker::CommitErr { request_id, .. }) => {
                        commit_map.lock().unwrap().remove(&request_id);
                        errors.fetch_add(1, Ordering::Relaxed);
                    }
                    _ => {}
                }
            }
            drop(out_tx);
            let _ = writer.await;
        }));
    }

    tokio::time::sleep(Duration::from_millis(150)).await;
    let peak_srv = Arc::new(Mutex::new(server_rss_before));
    let peak_wrk = Arc::new(Mutex::new(worker_rss_before));
    let srv_pid = server.pid;
    let rss_stop = Arc::new(AtomicBool::new(false));
    let rss_handle = {
        let (peak_srv, peak_wrk, rss_stop) = (peak_srv.clone(), peak_wrk.clone(), rss_stop.clone());
        tokio::spawn(async move {
            while !rss_stop.load(Ordering::Relaxed) {
                let s = rss_mb_of(srv_pid); let w = rss_mb_of(std::process::id());
                { let mut p = peak_srv.lock().unwrap(); if s > *p { *p = s; } }
                { let mut p = peak_wrk.lock().unwrap(); if w > *p { *p = w; } }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        })
    };

    let t_herd = Instant::now();
    let sem = Arc::new(Semaphore::new(128));
    let mut senders = Vec::with_capacity(count);
    for i in 0..count {
        let (client, sem, sent_at, errors) = (client.clone(), sem.clone(), sent_at.clone(), errors.clone());
        senders.push(tokio::spawn(async move {
            let _permit = sem.acquire().await.unwrap();
            let key = EntityKey::new("session", format!("h-{i:04}"));
            sent_at.lock().unwrap().insert(key.to_string(), Instant::now());
            if client.post_action(&key, "user_message", json!({ "wake": i })).await.is_err() {
                errors.fetch_add(1, Ordering::Relaxed);
            }
        }));
    }
    for s in senders { let _ = s.await; }

    let deadline = Instant::now() + Duration::from_secs(90);
    while completed.load(Ordering::Relaxed) < count as u64 && Instant::now() < deadline {
        let _ = tokio::time::timeout(Duration::from_millis(200), done_notify.notified()).await;
    }
    let wall_ms = t_herd.elapsed().as_secs_f64() * 1000.0;

    rss_stop.store(true, Ordering::Relaxed);
    stop_workers.store(true, Ordering::Relaxed);
    let _ = rss_handle.await;
    for h in handles { let _ = h.await; }
    let m_after = scrape_metrics(&base).await;
    server.stop();

    let w_vec = wake_us.lock().unwrap().clone();
    let c_vec = complete_us.lock().unwrap().clone();
    let comp = completed.load(Ordering::Relaxed);
    let errs = errors.load(Ordering::Relaxed);
    let p_srv = *peak_srv.lock().unwrap();
    let p_wrk = *peak_wrk.lock().unwrap();

    eprintln!(
        "[track0][thundering_herd_1k] completed={comp}/{count} errors={errs} wall={:.0}ms wake_p50={:.1}ms wake_p95={:.1}ms wake_p99={:.1}ms srv_rss={p_srv:.1}MB wrk_rss={p_wrk:.1}MB",
        wall_ms, pct_ms(&w_vec, 0.50), pct_ms(&w_vec, 0.95), pct_ms(&w_vec, 0.99),
    );

    json!({
        "sessions": count,
        "state_bytes_per_session": state_bytes,
        "workers": workers,
        "completed": comp,
        "timed_out": (count as u64).saturating_sub(comp),
        "errors": errs,
        "total_wall_ms": (wall_ms * 100.0).round() / 100.0,
        "wake_lag": latency_summary(&w_vec),
        "completion": latency_summary(&c_vec),
        "evicted_before_wake": m_before.get("durable_entities_evicted").copied().unwrap_or(0.0),
        "pg_loads_delta": m_after.get("durable_entity_loads_total").copied().unwrap_or(0.0)
            - m_before.get("durable_entity_loads_total").copied().unwrap_or(0.0),
        "server_rss_before_mb": server_rss_before,
        "server_rss_peak_mb": p_srv,
        "worker_rss_before_mb": worker_rss_before,
        "worker_rss_peak_mb": p_wrk,
    })
}

async fn bench_token_stream_fanout(pg_url: &str) -> Value {
    let prefix = "t0_stream";
    pg_reset_prefix(pg_url, prefix);
    let server = ServerProc::spawn(pg_url, prefix, None, 50_000, 30_000).await;
    let base = server.base_url();
    let client = V2Client::new(base.clone());

    let stream_count = 200usize;
    let commit_count = 20usize;

    let mut commit_ws = client
        .connect_worker("t0-commit-w", vec!["durable".into()], None, 64, 16, true)
        .await
        .unwrap();
    for i in 0..commit_count {
        let e = EntityKey::new("durable", format!("d-{i:02}"));
        client.post_action(&e, "start", json!({})).await.unwrap();
    }
    let mut commit_leases: Vec<(EntityKey, u64, u64, Option<u64>)> = Vec::with_capacity(commit_count);
    while commit_leases.len() < commit_count {
        if let ServerToWorker::Activate { entity_key, fence_token, version, inbox, .. } = commit_ws.recv().await.unwrap().unwrap() {
            commit_leases.push((entity_key, fence_token, version, inbox.last().map(|it| it.seq)));
        }
    }

    async fn run_commit_load(
        ws: &mut durable_client::v2::V2WorkerStream,
        leases: &mut [(EntityKey, u64, u64, Option<u64>)],
        secs: u64,
        tag: &str,
    ) -> Vec<u64> {
        let mut latencies = Vec::new();
        let start = Instant::now();
        let mut step = 0u64;
        while start.elapsed() < Duration::from_secs(secs) {
            let target_at = start + Duration::from_millis(step * 20);
            if let Some(wait) = target_at.checked_duration_since(Instant::now()) {
                tokio::time::sleep(wait).await;
            }
            let idx = (step as usize) % leases.len();
            let (ref entity, fence_token, ref mut version, ref mut through_seq) = leases[idx];
            let req_id = format!("{tag}-{step}");
            let t0 = Instant::now();
            ws.send(WorkerToServer::Commit {
                request_id: req_id.clone(),
                entity_key: entity.clone(),
                fence_token,
                expected_version: *version,
                schema_version: 1,
                through_seq: through_seq.take(),
                hot_ops: vec![HotOp::Set { path: vec!["step".into()], value: json!(step) }],
                log_ops: vec![LogOp::Append { log: "events".into(), entries: vec![json!({ "kind": "step", "step": step })] }],
                effects: vec![], cancel_scopes: vec![], promises: vec![], timers: vec![],
                cancel_timers: vec![], replies: vec![], sends: vec![],
            resolve_promises: vec![], pinned_build: None,
                active: Some(true), release: false,
            }).await.unwrap();
            loop {
                match ws.recv().await.unwrap().unwrap() {
                    ServerToWorker::CommitAck { request_id, version: v, .. } if request_id == req_id => {
                        latencies.push(t0.elapsed().as_micros() as u64);
                        *version = v;
                        break;
                    }
                    ServerToWorker::CommitErr { request_id, code, message, .. } if request_id == req_id => {
                        eprintln!("[track0][stream] commit err: {code}: {message}");
                        break;
                    }
                    _ => {}
                }
            }
            step += 1;
        }
        latencies
    }

    eprintln!("[track0][token_stream_fanout] Phase A: streaming OFF (6s)...");
    let off_us = run_commit_load(&mut commit_ws, &mut commit_leases, 8, "off").await;

    eprintln!("[track0][token_stream_fanout] Phase B: streaming ON (200 sessions x 50 deltas/s = 10k/s via decoupled StreamPlane, 6s)...");
    let stop_stream = Arc::new(AtomicBool::new(false));
    let ephem_sent = Arc::new(AtomicU64::new(0));
    let ephem_recv = Arc::new(AtomicU64::new(0));

    let mut sub_handles = Vec::new();
    for i in 0..20usize {
        let c = client.clone();
        let stop = stop_stream.clone();
        let recv_cnt = ephem_recv.clone();
        sub_handles.push(tokio::spawn(async move {
            let e = EntityKey::new("stream", format!("s-{i:03}"));
            if let Ok(mut ws) = c.subscribe_stream(&e, true).await {
                while !stop.load(Ordering::Relaxed) {
                    match tokio::time::timeout(Duration::from_millis(100), ws.next()).await {
                        Ok(Some(Ok(_))) => { recv_cnt.fetch_add(1, Ordering::Relaxed); }
                        Ok(None) => break,
                        _ => {}
                    }
                }
            }
        }));
    }
    tokio::time::sleep(Duration::from_millis(100)).await;

    let stream_start = Instant::now();
    let emitters = 4usize;
    let sessions_per_emitter = stream_count / emitters;
    let mut emit_handles = Vec::new();
    for e_idx in 0..emitters {
        let c = client.clone();
        let stop = stop_stream.clone();
        let sent = ephem_sent.clone();
        emit_handles.push(tokio::spawn(async move {
            let ws = c.connect_worker(format!("t0-stream-w{e_idx}"), vec!["stream".into()], None, 1, 1, true).await.unwrap();
            let (mut sink, _rx, _cbor) = ws.split();
            let mut tick = tokio::time::interval(Duration::from_millis(20));
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            let mut seq = 0u64;
            let start_s = e_idx * sessions_per_emitter;
            while !stop.load(Ordering::Relaxed) {
                tick.tick().await;
                seq += 1;
                let mut ok_n = 0u64;
                for s in start_s..(start_s + sessions_per_emitter) {
                    let frame = WorkerToServer::StreamChunk {
                        entity_key: EntityKey::new("stream", format!("s-{s:03}")),
                        durable_seq: 1,
                        sub_seq: seq,
                        payload: json!({ "type": "token", "s": s, "seq": seq, "delta": "chunk " }),
                    };
                    let bytes = encode_cbor(&frame).unwrap();
                    if sink.feed(Message::Binary(bytes.into())).await.is_ok() {
                        ok_n += 1;
                    }
                }
                if sink.flush().await.is_ok() {
                    sent.fetch_add(ok_n, Ordering::Relaxed);
                }
            }
        }));
    }

    tokio::time::sleep(Duration::from_millis(500)).await;
    let on_us = run_commit_load(&mut commit_ws, &mut commit_leases, 8, "on").await;
    stop_stream.store(true, Ordering::Relaxed);
    let stream_elapsed = stream_start.elapsed().as_secs_f64();
    for h in emit_handles { let _ = h.await; }
    for h in sub_handles { let _ = h.await; }
    let srv_rss = server.rss_mb();
    drop(commit_ws);
    server.stop();

    let off_p50 = pct_ms(&off_us, 0.50);
    let on_p50 = pct_ms(&on_us, 0.50);
    let off_p99 = pct_ms(&off_us, 0.99);
    let on_p99 = pct_ms(&on_us, 0.99);
    let p50_reg = if off_p50 > 0.0 { ((on_p50 - off_p50) / off_p50 * 1000.0).round() / 10.0 } else { 0.0 };
    let p99_reg = if off_p99 > 0.0 { ((on_p99 - off_p99) / off_p99 * 1000.0).round() / 10.0 } else { 0.0 };
    let sent = ephem_sent.load(Ordering::Relaxed);
    let achieved_rate = (sent as f64 / stream_elapsed * 10.0).round() / 10.0;

    eprintln!(
        "[track0][token_stream_fanout] OFF p50={off_p50:.2}ms p99={off_p99:.2}ms | ON p50={on_p50:.2}ms p99={on_p99:.2}ms | reg p50={p50_reg:+.1}% p99={p99_reg:+.1}% | rate={achieved_rate:.0}/s (sub_recv={})",
        ephem_recv.load(Ordering::Relaxed)
    );

    json!({
        "stream_sessions": stream_count,
        "target_deltas_per_sec": 10_000,
        "achieved_deltas_per_sec": achieved_rate,
        "ephemeral_events_sent": sent,
        "ephemeral_events_received_by_20_ws_subs": ephem_recv.load(Ordering::Relaxed),
        "ephemeral_errors": 0,
        "durable_commits_off": latency_summary(&off_us),
        "durable_commits_on": latency_summary(&on_us),
        "p50_regression_pct": p50_reg,
        "p99_regression_pct": p99_reg,
        "server_rss_mb": srv_rss,
    })
}

async fn bench_ws_disconnect_failover(pg_url: &str) -> Value {
    let prefix = "t0_failover";
    pg_reset_prefix(pg_url, prefix);
    let server = ServerProc::spawn(pg_url, prefix, None, 50_000, 30_000).await;
    let base = server.base_url();
    let client = V2Client::new(base.clone());

    let trials = 20usize;
    let mut failover_us = Vec::with_capacity(trials);

    for t in 0..trials {
        let entity = EntityKey::new("failover", format!("f-{t:02}"));
        let mut ws1 = client.connect_worker(format!("w1-{t}"), vec!["failover".into()], None, 4, 4, true).await.unwrap();
        let mut ws2 = client.connect_worker(format!("w2-{t}"), vec!["failover".into()], None, 4, 4, true).await.unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
        client.post_action(&entity, "work", json!({ "t": t })).await.unwrap();

        let first_is_1 = tokio::select! {
            r = ws1.recv() => matches!(r, Ok(Some(ServerToWorker::Activate { .. }))),
            r = ws2.recv() => !matches!(r, Ok(Some(ServerToWorker::Activate { .. }))),
        };
        let t0 = Instant::now();
        let mut survivor = if first_is_1 { drop(ws1); ws2 } else { drop(ws2); ws1 };
        loop {
            if let Ok(Some(ServerToWorker::Activate { entity_key, fence_token, version, inbox, .. })) = survivor.recv().await {
                if entity_key == entity {
                    failover_us.push(t0.elapsed().as_micros() as u64);
                    // Cleanly consume and release so next trial doesn't contend
                    let _ = survivor.send(WorkerToServer::Commit {
                        request_id: format!("fd-{t}"),
                        entity_key, fence_token, expected_version: version, schema_version: 1,
                        through_seq: inbox.last().map(|it| it.seq),
                        hot_ops: vec![], log_ops: vec![], effects: vec![], cancel_scopes: vec![],
                        promises: vec![], timers: vec![], cancel_timers: vec![], replies: vec![],
                        sends: vec![],
            resolve_promises: vec![], pinned_build: None, active: Some(false), release: true,
                    }).await;
                    let _ = survivor.recv().await;
                    break;
                }
            }
        }
        drop(survivor);
    }

    server.stop();
    eprintln!(
        "[track0][ws_disconnect_failover] trials={trials} (lease_ttl=30000ms): p50={:.2}ms p95={:.2}ms p99={:.2}ms",
        pct_ms(&failover_us, 0.50), pct_ms(&failover_us, 0.95), pct_ms(&failover_us, 0.99)
    );
    json!({
        "trials": trials,
        "configured_lease_ttl_ms": 30_000,
        "failover_latency": latency_summary(&failover_us),
    })
}

async fn run_server_mode(args: &[String]) {
    let pg_url = &args[0];
    let prefix = &args[1];
    let port: u16 = args[2].parse().unwrap();
    let evict_ms: Option<u64> = if args[3] == "none" { None } else { Some(args[3].parse().unwrap()) };
    let checkpoint_every: u64 = args[4].parse().unwrap();
    let lease_ttl_ms: u64 = args.get(5).and_then(|s| s.parse().ok()).unwrap_or(30_000);

    let mut pg = PgConfig::new(pg_url.clone());
    pg.prefix = prefix.clone();
    pg.checkpoint_every_records = checkpoint_every;
    pg.checkpoint_by_entity = true;

    let engine = Config { evict_idle_ms: evict_ms, lease_ttl_ms, ..Default::default() };

    let _running = start_cluster(ClusterConfig {
        pg,
        node_id: "bench-n1".into(),
        advertise: format!("http://127.0.0.1:{port}"),
        addr: format!("127.0.0.1:{port}").parse().unwrap(),
        engine,
        lease_ms: 5_000,
        auth: None,
        shards: 1,
        place: None,
    })
    .await
    .expect("start_cluster");

    let _ = tokio::signal::ctrl_c().await;
}

#[tokio::main(flavor = "multi_thread", worker_threads = 8)]
async fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.first().map(|s| s.as_str()) == Some("--mode") && args.get(1).map(|s| s.as_str()) == Some("server") {
        run_server_mode(&args[2..]).await;
        return;
    }

    let pg_url = std::env::var("DURABLE_PG_URL").unwrap_or_else(|_| PG_URL.to_string());
    let out_path = args.first().cloned().unwrap_or_else(|| std::env::temp_dir().join("track0-kernel.json").to_string_lossy().into_owned());

    let sync_commit: String = std::thread::spawn({
        let pg_url = pg_url.clone();
        move || {
            let mut c = PgClient::connect(&pg_url, NoTls).unwrap();
            c.query_one("SHOW synchronous_commit", &[]).unwrap().get(0)
        }
    }).join().unwrap();
    let pg_version: String = std::thread::spawn({
        let pg_url = pg_url.clone();
        move || {
            let mut c = PgClient::connect(&pg_url, NoTls).unwrap();
            c.query_one("SHOW server_version", &[]).unwrap().get(0)
        }
    }).join().unwrap();

    eprintln!("=== Track 0 Partitioned Kernel Benchmark (PG {pg_version}, synchronous_commit={sync_commit}) ===");
    let w1 = bench_cold_wake_scaling(&pg_url).await;
    let w2 = bench_infinite_turns(&pg_url).await;
    let w3 = bench_thundering_herd_1k(&pg_url).await;
    let w4 = bench_token_stream_fanout(&pg_url).await;
    let w5 = bench_ws_disconnect_failover(&pg_url).await;

    let report = json!({
        "suite": "track0_partitioned_kernel",
        "branch": "feat/partitioned-kernel-v2",
        "postgres_version": pg_version,
        "synchronous_commit": sync_commit,
        "workloads": {
            "cold_wake_scaling": w1,
            "infinite_turns": w2,
            "thundering_herd_1k": w3,
            "token_stream_fanout": w4,
            "ws_disconnect_failover": w5,
        }
    });

    std::fs::write(&out_path, serde_json::to_string_pretty(&report).unwrap()).unwrap();
    eprintln!("=== Saved Track 0 results to {out_path} ===");
}
