//! The vibe.work load, open loop, against a running server or cluster: turns arrive at `rate` per second,
//! each runs `turn_secs` on a hosted worker, so about `rate × turn_secs` turns are in flight.
//!
//! `cargo run --release -p durable-host --example turnload -- <url[,url...]> [rate] [turn_secs] [seconds] [workers] [warmup]`
//!
//! A turn: the client sends one `user_message` to a `session` entity; a hosted worker (one of `workers`
//! [`Host`]s in this process) owns it and runs `STEPS` steps (5.52 on average) spread over `turn_secs`. Each
//! step commits a state patch (it appends `STEP_BYTES` to the turn's state) and `ACTIONS` events (2.845 on
//! average); the first step consumes the message and marks the session active, the last marks it idle and
//! the worker releases it. Sessions come from a pool of `SESSIONS` keys, round robin, so a session's turns
//! are `SESSIONS / rate` seconds apart and later turns rehydrate it.
//!
//! Printed at the end, as one JSON line, for the turns started after `warmup` seconds: send latency,
//! dispatch (send → the worker owns the session), commit latency (queued → landed), turn overhead (last
//! commit landed − send − `turn_secs`), turns in flight, failures by code.

use durable_client::{random_id, Client};
use durable_engine::{Action, EntityKey};
use durable_host::{Change, Event, Host, HostConfig, Pending};
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::Notify;

fn env<T: std::str::FromStr>(name: &str, default: T) -> T {
    std::env::var(name).ok().and_then(|v| v.parse().ok()).unwrap_or(default)
}

/// A cheap deterministic generator: the load is the same on every run.
struct Rng(u64);
impl Rng {
    fn next(&mut self) -> f64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 11) as f64 / (1u64 << 53) as f64
    }
    /// `mean` rounded up or down at random, so that the average is `mean`.
    fn around(&mut self, mean: f64) -> usize {
        let base = mean.floor();
        base as usize + usize::from(self.next() < mean - base)
    }
}

#[derive(Default)]
struct Stats {
    send_us: Vec<u64>,
    dispatch_us: Vec<u64>,
    commit_us: Vec<u64>,
    overhead_us: Vec<i64>,
    failures: BTreeMap<String, u64>,
    turns_sent: u64,
    turns_done: u64,
    commits: u64,
    lost: u64,
    in_flight: Vec<u64>,
}

struct Shared {
    started: Instant,
    warmup: Duration,
    turn: Duration,
    steps: f64,
    actions: f64,
    step_bytes: usize,
    stats: Mutex<Stats>,
    /// Commit id → (queued at, the session, its turn's send time when it is the turn's last commit).
    commits: Mutex<HashMap<u64, (Instant, String, Option<Instant>)>>,
    next_id: AtomicU64,
    /// The send time of the turn each session runs.
    sent_at: Mutex<HashMap<String, Instant>>,
}

impl Shared {
    fn measured(&self, at: Instant) -> bool {
        at.duration_since(self.started) >= self.warmup
    }
    fn fail(&self, code: &str) {
        *self.stats.lock().unwrap().failures.entry(code.to_string()).or_default() += 1;
    }
}

/// Run one turn of session `key`: its steps, spread over the turn, then release it.
async fn run_turn(shared: Arc<Shared>, host: Arc<Host>, key: String, consume: u64, sent: Instant, seed: u64) {
    let mut rng = Rng(seed | 1);
    let steps = rng.around(shared.steps).max(1);
    let step = shared.turn / steps as u32;
    let payload = "x".repeat(shared.step_bytes);
    let mut done: Vec<Value> = Vec::new();
    for s in 0..steps {
        tokio::time::sleep_until((sent + step * (s as u32 + 1)).into()).await;
        done.push(json!({ "step": s, "out": payload }));
        let last = s + 1 == steps;
        let events = (0..rng.around(shared.actions))
            .map(|a| json!({ "type": "action", "step": s, "n": a }))
            .collect();
        let change = Change {
            has_state: true,
            state: json!({ "turn": { "sent_ms": sent.duration_since(shared.started).as_millis() as u64, "steps": done } }),
            schema: 1,
            consume: (s == 0).then_some(consume),
            events,
            update_results: vec![],
            active: if last { Some(false) } else if s == 0 { Some(true) } else { None },
            pin: None,
            end: None,
            output: Value::Null,
            sends: vec![],
            timers: vec![],
            cancel_timers: vec![],
            promises: vec![],
        };
        let id = shared.next_id.fetch_add(1, Ordering::Relaxed);
        shared.commits.lock().unwrap().insert(id, (Instant::now(), key.clone(), last.then_some(sent)));
        host.queue_many(&key, vec![Pending::Commit(id, change)]);
    }
}

/// One hosted worker: own sessions, run their turns, account for what lands.
async fn worker(shared: Arc<Shared>, host: Arc<Host>, wake: Arc<Notify>, mut seed: u64) {
    loop {
        wake.notified().await;
        for event in host.take_events() {
            match event {
                Event::Owned { key, activation, .. } => {
                    let act: Value = serde_json::from_str(&activation).expect("activation");
                    let items = act["items"].as_array().cloned().unwrap_or_default();
                    let Some(last) = items.last() else {
                        // Re-activated with nothing to do (an active session whose lease expired).
                        shared.fail("owned_without_items");
                        host.finish(&key, None, true);
                        continue;
                    };
                    let consume = last["seq"].as_u64().expect("seq");
                    let sent = shared.sent_at.lock().unwrap().get(&key).copied().unwrap_or_else(Instant::now);
                    let now = Instant::now();
                    if shared.measured(sent) {
                        shared.stats.lock().unwrap().dispatch_us.push(now.duration_since(sent).as_micros() as u64);
                    }
                    seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
                    tokio::spawn(run_turn(shared.clone(), host.clone(), key, consume, sent, seed));
                }
                Event::Items { .. } => shared.fail("items_mid_turn"),
                Event::Lost { .. } => shared.stats.lock().unwrap().lost += 1,
                Event::Landed { id, .. } => {
                    let Some((queued, key, last)) = shared.commits.lock().unwrap().remove(&id) else { continue };
                    let now = Instant::now();
                    let mut st = shared.stats.lock().unwrap();
                    st.commits += 1;
                    if shared.measured(queued) {
                        st.commit_us.push(now.duration_since(queued).as_micros() as u64);
                    }
                    if let Some(sent) = last {
                        st.turns_done += 1;
                        if shared.measured(sent) {
                            let overhead = now.duration_since(sent).as_micros() as i64 - shared.turn.as_micros() as i64;
                            st.overhead_us.push(overhead);
                        }
                        drop(st);
                        host.finish(&key, None, true);
                    }
                }
                Event::Failed { id, code, .. } => {
                    shared.commits.lock().unwrap().remove(&id);
                    shared.fail(&format!("commit_{code}"));
                }
                Event::Log { event, .. } => shared.fail(&format!("log_{event}")),
            }
        }
    }
}

fn pct(v: &mut [u64], q: f64) -> f64 {
    if v.is_empty() {
        return 0.0;
    }
    v.sort_unstable();
    v[((v.len() - 1) as f64 * q) as usize] as f64
}

#[tokio::main]
async fn main() {
    let args: Vec<String> = std::env::args().collect();
    let url = args.get(1).cloned().unwrap_or_else(|| "http://127.0.0.1:7233".into());
    let arg = |i: usize, d: f64| args.get(i).and_then(|v| v.parse().ok()).unwrap_or(d);
    let rate = arg(2, 32.7);
    let turn_secs = arg(3, 291.0);
    let seconds = arg(4, 900.0);
    let workers = arg(5, 8.0) as usize;
    let warmup = arg(6, turn_secs);
    let sessions: u64 = env("SESSIONS", (rate * turn_secs * 2.0).ceil() as u64);
    let run = random_id();
    let shared = Arc::new(Shared {
        started: Instant::now(),
        warmup: Duration::from_secs_f64(warmup),
        turn: Duration::from_secs_f64(turn_secs),
        steps: env("STEPS", 5.52),
        actions: env("ACTIONS", 2.845),
        step_bytes: env("STEP_BYTES", 2048),
        stats: Mutex::default(),
        commits: Mutex::default(),
        next_id: AtomicU64::new(1),
        sent_at: Mutex::default(),
    });
    let mut hosts = Vec::new();
    for w in 0..workers {
        let wake = Arc::new(Notify::new());
        let notify = wake.clone();
        let host = Host::new(
            HostConfig {
                url: url.clone(),
                types: vec!["session".into()],
                name: format!("turnload-{run}-{w}"),
                deployment: None,
                build: None,
                poll_wait_ms: 2_000,
                renew_wait_ms: env("RENEW_WAIT_MS", 3_000),
                retry_for_ms: 30_000,
                max_entities: 1_000_000,
                batch_commits: env("BATCH_COMMITS", 1u8) == 1,
                json_text_fields: Vec::new(),
            },
            tokio::runtime::Handle::current(),
            Box::new(move || notify.notify_one()),
        );
        host.start();
        tokio::spawn(worker(shared.clone(), host.clone(), wake, w as u64 * 7919 + 17));
        hosts.push(host);
    }
    {
        let (shared, hosts) = (shared.clone(), hosts.clone());
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(Duration::from_secs(1));
            loop {
                tick.tick().await;
                let owned: u64 = hosts.iter().map(|h| h.owned().len() as u64).sum();
                let elapsed = shared.started.elapsed();
                let mut st = shared.stats.lock().unwrap();
                if elapsed >= shared.warmup {
                    st.in_flight.push(owned);
                }
                if elapsed.as_secs() % 10 == 0 {
                    eprintln!(
                        "t={:>4}s sent {} done {} owned {} commits {} failures {:?}",
                        elapsed.as_secs(), st.turns_sent, st.turns_done, owned, st.commits, st.failures
                    );
                }
            }
        });
    }
    let client = Client::new(url.clone()).with_retry_for(Duration::from_secs(30));
    let total = (rate * seconds) as u64;
    for i in 0..total {
        let at = shared.started + Duration::from_secs_f64(i as f64 / rate);
        tokio::time::sleep_until(at.into()).await;
        let key = format!("s{}", i % sessions);
        let entity = EntityKey::new("session", format!("{run}-{key}"));
        let name = entity.to_string();
        let (client, shared) = (client.clone(), shared.clone());
        let sent = Instant::now();
        shared.sent_at.lock().unwrap().insert(name, sent);
        shared.stats.lock().unwrap().turns_sent += 1;
        let ikey = format!("{run}-turn-{i}");
        tokio::spawn(async move {
            let action = Action { ty: "user_message".into(), payload: json!({ "turn": i }) };
            match client.send(&entity, action, Some(ikey)).await {
                Ok(_) if shared.measured(sent) => {
                    shared.stats.lock().unwrap().send_us.push(sent.elapsed().as_micros() as u64)
                }
                Ok(_) => {}
                Err(e) => shared.fail(&format!("send_{}", e.code())),
            }
        });
    }
    // Let the last turns finish.
    tokio::time::sleep(shared.turn + Duration::from_secs(15)).await;
    let mut st = shared.stats.lock().unwrap();
    let (commits_sent, requests): (u64, u64) = hosts
        .iter()
        .map(|h| (h.commits_sent.load(Ordering::Relaxed), h.commit_requests.load(Ordering::Relaxed)))
        .fold((0, 0), |a, b| (a.0 + b.0, a.1 + b.1));
    let ms = |v: f64| (v / 1000.0 * 10.0).round() / 10.0;
    let mut overhead: Vec<i64> = st.overhead_us.clone();
    overhead.sort_unstable();
    let oq = |q: f64| if overhead.is_empty() { 0.0 } else { ms(overhead[((overhead.len() - 1) as f64 * q) as usize] as f64) };
    let in_flight: Vec<u64> = st.in_flight.clone();
    let measured_turns = st.overhead_us.len();
    let out = json!({
        "url": url, "rate": rate, "turn_secs": turn_secs, "seconds": seconds, "workers": workers,
        "warmup": warmup, "sessions": sessions, "steps": shared.steps, "actions": shared.actions,
        "step_bytes": shared.step_bytes,
        "turns_sent": st.turns_sent, "turns_done": st.turns_done, "measured_turns": measured_turns,
        "commits": st.commits, "commits_sent": commits_sent, "commit_requests": requests,
        "lost": st.lost, "failures": st.failures,
        "send_ms": { "p50": ms(pct(&mut st.send_us, 0.5)), "p99": ms(pct(&mut st.send_us, 0.99)) },
        "dispatch_ms": { "p50": ms(pct(&mut st.dispatch_us, 0.5)), "p99": ms(pct(&mut st.dispatch_us, 0.99)) },
        "commit_ms": { "p50": ms(pct(&mut st.commit_us, 0.5)), "p99": ms(pct(&mut st.commit_us, 0.99)) },
        "turn_overhead_ms": { "p50": oq(0.5), "p99": oq(0.99), "max": oq(1.0) },
        "in_flight": {
            "avg": if in_flight.is_empty() { 0 } else { in_flight.iter().sum::<u64>() / in_flight.len() as u64 },
            "max": in_flight.iter().max().copied().unwrap_or(0),
        },
    });
    println!("{out}");
    for h in &hosts {
        h.stop(true);
    }
    std::process::exit(0);
}
