//! A stateful fuzzer of the HTTP API: a seeded stream of requests, most of
//! them well formed with values drawn from what the server answered before
//! (entities, tokens, versions, seqs, effect ids), the rest malformed (fields
//! dropped, types swapped, huge or negative numbers, unknown fields, random
//! bytes). Then a restart from the same data dir.
//!
//! - no request makes the server panic or answer 5xx (503 only once down,
//!   which nothing here should cause);
//! - every refusal is typed: a JSON `{"error": {"code", "message"}}`, or
//!   axum's own 4xx for a body that is not the route's JSON;
//! - nothing corrupts the state: after a restart, every entity's view and
//!   events are the ones the server served before it.
//!
//! `FUZZ_SECONDS` (default 10) sets how long it runs; `FUZZ_SEED` its seed.

use durable_server::{start, ServerConfig};
use durable_engine::{Config, WalConfig};
use rand::{Rng, SeedableRng};
use rand_chacha::ChaCha8Rng;
use serde_json::{json, Value};
use std::time::{Duration, Instant};

const ENTITIES: &[(&str, &str)] = &[("acct", "a0"), ("acct", "a1"), ("sess", "h0"), ("sess", "h1"), ("x", "é/ü")];

fn env(name: &str) -> Option<u64> {
    std::env::var(name).ok().and_then(|v| v.parse().ok())
}

/// What the server told us, to build requests that reach deep into it.
#[derive(Default)]
struct Seen {
    tokens: Vec<(Value, u64, u64, u64)>, // (entity, token, version, through_seq)
    effects: Vec<(String, u64)>,
    updates: Vec<String>,
}

fn entity(rng: &mut ChaCha8Rng) -> Value {
    let (ty, id) = ENTITIES[rng.gen_range(0..ENTITIES.len())];
    json!({ "type": ty, "id": id })
}

fn number(rng: &mut ChaCha8Rng) -> Value {
    match rng.gen_range(0..8) {
        0 => json!(u64::MAX),
        1 => json!(-1),
        2 => json!(1.5),
        3 => json!(i64::MIN),
        _ => json!(rng.gen_range(0..20)),
    }
}

fn junk(rng: &mut ChaCha8Rng, depth: u32) -> Value {
    match rng.gen_range(0..8) {
        0 => Value::Null,
        1 => json!(rng.gen_bool(0.5)),
        2 => number(rng),
        3 => json!("é😀\u{0}\"\\".repeat(rng.gen_range(0..4))),
        4 if depth < 6 => Value::Array((0..rng.gen_range(0..4)).map(|_| junk(rng, depth + 1)).collect()),
        5 if depth < 6 => {
            let keys = ["state", "op", "path", "value", "type", "id", "at", "x"];
            Value::Object((0..rng.gen_range(0..4)).map(|_| (keys[rng.gen_range(0..keys.len())].to_string(), junk(rng, depth + 1))).collect())
        }
        _ => json!("x"),
    }
}

/// Break a well formed body: drop a field, swap a value's type, add one.
fn mutate(rng: &mut ChaCha8Rng, body: &mut Value) {
    let Value::Object(map) = body else { return };
    let keys: Vec<String> = map.keys().cloned().collect();
    if keys.is_empty() {
        return;
    }
    let key = keys[rng.gen_range(0..keys.len())].clone();
    match rng.gen_range(0..3) {
        0 => {
            map.remove(&key);
        }
        1 => {
            map.insert(key, junk(rng, 0));
        }
        _ => {
            map.insert("unknown".into(), junk(rng, 0));
        }
    }
}

fn hosted_commit(rng: &mut ChaCha8Rng, seen: &Seen) -> Value {
    let (entity, token, version, through) = seen.tokens[rng.gen_range(0..seen.tokens.len())].clone();
    let patch = rng.gen_bool(0.5);
    json!({
        "entity": entity,
        "token": if rng.gen_bool(0.9) { token } else { rng.gen() },
        "base_version": if rng.gen_bool(0.8) { version } else { rng.gen_range(0..version + 3) },
        "through_seq": if rng.gen_bool(0.8) { through } else { rng.gen_range(0..through + 3) },
        "outcome": {
            "events": (0..rng.gen_range(0..3)).map(|_| junk(rng, 3)).collect::<Vec<_>>(),
            "timers": if rng.gen_bool(0.2) { json!([{ "key": "k", "after_ms": number(rng), "action": { "type": "wake" } }]) } else { json!([]) },
            "sends": if rng.gen_bool(0.2) { json!([{ "to": entity_json(rng), "action": { "type": "hi" } }]) } else { json!([]) },
            "active": if rng.gen_bool(0.3) { json!(rng.gen_bool(0.5)) } else { Value::Null },
        },
        "outcome_hash": "",
        "hosted": rng.gen_bool(0.9),
        "state": if patch { Value::Null } else { json!({ "schema": 1, "state": junk(rng, 2) }) },
        "state_patch": if patch { json!({ "schema": 1, "ops": (0..rng.gen_range(0..3)).map(|_| patch_op(rng)).collect::<Vec<_>>() }) } else { Value::Null },
    })
}

fn entity_json(rng: &mut ChaCha8Rng) -> Value {
    entity(rng)
}

fn patch_op(rng: &mut ChaCha8Rng) -> Value {
    let pointer = |rng: &mut ChaCha8Rng| -> String {
        (0..rng.gen_range(0..3))
            .map(|_| match rng.gen_range(0..4) {
                0 => "/a".to_owned(),
                1 => "/-".to_owned(),
                2 => "/~1x~0".to_owned(),
                _ => format!("/{}", number(rng)),
            })
            .collect()
    };
    let path = pointer(rng);
    match rng.gen_range(0..7) {
        0 => json!({ "op": "add", "path": path, "value": junk(rng, 2) }),
        1 => json!({ "op": "replace", "path": path, "value": junk(rng, 2) }),
        2 => json!({ "op": "append", "path": path, "value": "text" }),
        3 => json!({ "op": "remove", "path": path }),
        4 => json!({ "op": "test", "path": path, "value": junk(rng, 1) }),
        5 => json!({ "op": "copy", "from": pointer(rng), "path": path }),
        _ => json!({ "op": "move", "from": pointer(rng), "path": path }),
    }
}

/// A request: route and body (`None`: random bytes).
fn request(rng: &mut ChaCha8Rng, seen: &Seen) -> (&'static str, Option<Value>) {
    let e = entity(rng);
    let ty = ["add", "say", "x"][rng.gen_range(0..3)];
    let action = json!({ "type": ty, "payload": junk(rng, 2) });
    let (route, body) = match rng.gen_range(0..16) {
        0 | 1 => ("/v1/send", json!({ "entity": e, "action": action, "idempotency_key": format!("k{}", rng.gen_range(0..20)) })),
        2 => ("/v1/update", json!({ "entity": e, "action": action, "update_id": format!("u{}", rng.gen_range(0..20)), "wait_ms": 0 })),
        3 => ("/v1/hosted/poll", json!({ "worker": "w", "types": ["sess", "acct"], "wait_ms": 0 })),
        4 => ("/v1/activations/poll", json!({ "worker": "w", "types": ["acct", "x"], "wait_ms": 0 })),
        5 | 6 if !seen.tokens.is_empty() => ("/v1/commit", hosted_commit(rng, seen)),
        7 if !seen.tokens.is_empty() => {
            let (entity, token, _, through) = seen.tokens[rng.gen_range(0..seen.tokens.len())].clone();
            ("/v1/hosted/inbox", json!({ "entity": entity, "token": token, "after_seq": through, "wait_ms": 0 }))
        }
        8 if !seen.tokens.is_empty() => {
            let (entity, token, _, _) = seen.tokens[rng.gen_range(0..seen.tokens.len())].clone();
            if rng.gen_bool(0.5) {
                ("/v1/hosted/release", json!({ "entity": entity, "token": token }))
            } else {
                ("/v1/hosted/ephemeral", json!({ "entity": entity, "token": token, "data": junk(rng, 2) }))
            }
        }
        9 => ("/v1/effects/poll", json!({ "worker": "r", "types": [], "wait_ms": 0 })),
        10 if !seen.effects.is_empty() => {
            let (id, attempt) = seen.effects[rng.gen_range(0..seen.effects.len())].clone();
            ("/v1/effects/complete", json!({ "effect_id": id, "attempt": attempt, "result": { "ok": junk(rng, 1) } }))
        }
        11 => ("/v1/events/read", json!({ "entity": e, "after": number(rng), "include_ephemeral": rng.gen_bool(0.5), "limit": number(rng) })),
        12 => ("/v1/events/trim", json!({ "entity": e, "upto": number(rng) })),
        13 => (["/v1/entity", "/v1/status", "/v1/rehydrate", "/v1/journal"][rng.gen_range(0..4)], json!({ "entity": e })),
        14 => (["/v1/terminate", "/v1/block", "/v1/unblock"][rng.gen_range(0..3)], json!({ "entity": e, "reason": "fuzz" })),
        _ => ("/v1/snapshot", json!({ "entity": e, "version": number(rng), "schema": 1, "state": junk(rng, 2) })),
    };
    if rng.gen_bool(0.03) {
        return (route, None);
    }
    let mut body = body;
    if rng.gen_bool(0.2) {
        mutate(rng, &mut body);
    }
    (route, Some(body))
}

fn learn(seen: &mut Seen, route: &str, reply: &Value) {
    match route {
        "/v1/hosted/poll" | "/v1/activations/poll" => {
            let act = reply.get("activation").unwrap_or(reply);
            if let (Some(e), Some(t), Some(v), Some(s)) = (act.get("entity"), act["token"].as_u64(), act["version"].as_u64(), act["through_seq"].as_u64()) {
                seen.tokens.push((e.clone(), t, v, s));
            }
        }
        "/v1/commit" => {
            if let Some(v) = reply["version"].as_u64() {
                for t in seen.tokens.iter_mut() {
                    if t.2 + 1 == v {
                        t.2 = v;
                    }
                }
            }
        }
        "/v1/effects/poll" => {
            let task = reply.get("task").unwrap_or(reply);
            if let (Some(id), Some(a)) = (task["effect_id"].as_str(), task["attempt"].as_u64()) {
                seen.effects.push((id.to_string(), a));
            }
        }
        _ => {}
    }
    if let Some(id) = reply["update_id"].as_str() {
        seen.updates.push(id.to_string());
    }
}

/// Every entity's view and durable events, as the server serves them.
async fn snapshot(http: &reqwest::Client, base: &str) -> Vec<(Value, Value)> {
    let mut out = Vec::new();
    for (ty, id) in ENTITIES {
        let e = json!({ "type": ty, "id": id });
        let view: Value = http.post(format!("{base}/v1/entity")).json(&json!({ "entity": e })).send().await.unwrap().json().await.unwrap();
        let events: Value = http
            .post(format!("{base}/v1/events/read"))
            .json(&json!({ "entity": e, "after": 0, "limit": 100000 }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        out.push((view, events));
    }
    out
}

fn config(dir: &std::path::Path) -> ServerConfig {
    ServerConfig {
        data_dir: dir.to_path_buf(),
        addr: "127.0.0.1:0".parse().unwrap(),
        engine: Config::default(),
        wal: WalConfig::default(),
        on_down: None,
        auth: None,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_api_survives_a_stream_of_valid_and_broken_requests() {
    let seed = env("FUZZ_SEED").unwrap_or(1);
    let budget = Duration::from_secs(env("FUZZ_SECONDS").unwrap_or(10));
    let dir = std::env::temp_dir().join(format!("durable-fuzz-{}-{seed}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let server = start(config(&dir)).await.expect("server");
    let base = format!("http://{}", server.addr);
    let http = reqwest::Client::new();
    let mut rng = ChaCha8Rng::seed_from_u64(seed);
    let mut seen = Seen::default();
    let started = Instant::now();
    let (mut requests, mut refused) = (0u64, 0u64);
    while started.elapsed() < budget {
        let (route, body) = request(&mut rng, &seen);
        let call = http.post(format!("{base}{route}")).header("content-type", "application/json");
        let bytes: Vec<u8> = match &body {
            Some(body) => serde_json::to_vec(body).unwrap(),
            None => (0..rng.gen_range(0..64)).map(|_| rng.gen()).collect(),
        };
        let reply = call.body(bytes).send().await.expect("the server answers");
        let status = reply.status();
        let text = reply.text().await.unwrap_or_default();
        requests += 1;
        assert!(status.as_u16() < 500, "{route} {body:?} -> {status}: {text}");
        if status.is_success() {
            if let Ok(value) = serde_json::from_str::<Value>(&text) {
                learn(&mut seen, route, &value);
            }
            continue;
        }
        refused += 1;
        // Typed: our JSON error, or axum's plain-text refusal of a body that is not the route's JSON.
        let typed = serde_json::from_str::<Value>(&text).is_ok_and(|v| v["error"]["code"].is_string() && v["error"]["message"].is_string());
        let axum = matches!(status.as_u16(), 400 | 415 | 422) && !text.is_empty();
        assert!(typed || axum, "{route} {body:?} -> {status}: untyped {text}");
    }
    let before = snapshot(&http, &base).await;
    server.stop().await;
    let server = start(config(&dir)).await.expect("restart");
    let after = snapshot(&http, &format!("http://{}", server.addr)).await;
    assert_eq!(before, after, "a restart serves the same entities and events");
    server.stop().await;
    let _ = std::fs::remove_dir_all(&dir);
    eprintln!("{requests} requests, {refused} refused, {} leases seen, seed {seed}", seen.tokens.len());
}
