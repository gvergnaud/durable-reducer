//! kill -9 under load: a real `durable-server` process is SIGKILLed again and
//! again while real HTTP clients send actions and updates and real workers
//! run a reducer and its effects. Then the system drains and we check that no
//! acknowledged input was lost or applied twice, and that every effect result
//! was applied once.
//!
//! SIGKILL keeps the OS page cache, so this proves the server never acks
//! before writing; power loss (unsynced bytes lost) is the simulation's job.

mod common;

use common::*;
use durable_client::Client;
use rand::Rng;
use std::process::{Child, Command, Stdio};
use std::time::Duration;

struct Server {
    child: Option<Child>,
    port: u16,
    dir: std::path::PathBuf,
}

impl Server {
    fn start(&mut self) {
        let child = Command::new(env!("CARGO_BIN_EXE_durable-server"))
            .args([
                "--data-dir",
                self.dir.to_str().unwrap(),
                "--port",
                &self.port.to_string(),
            ])
            .args([
                "--lease-ttl-ms",
                "1000",
                "--snapshot-every",
                "3",
                "--checkpoint-every",
                "150",
            ])
            .env("RUST_LOG", "warn")
            .stdout(Stdio::null())
            .spawn()
            .expect("spawn durable-server");
        self.child = Some(child);
    }

    fn kill9(&mut self) {
        if let Some(mut c) = self.child.take() {
            c.kill().unwrap(); // SIGKILL on unix
            c.wait().unwrap();
        }
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.kill9();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kill_dash_nine_under_load() {
    let rounds: usize = std::env::var("CRASH_ROUNDS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(12);
    let dir = std::path::PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("crash-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let port = free_port();
    let mut server = Server {
        child: None,
        port,
        dir: dir.clone(),
    };
    server.start();
    let client =
        Client::new(format!("http://127.0.0.1:{port}")).with_retry_for(Duration::from_secs(20));
    let mut load = Load::start(&client, 6, 3);

    for _ in 0..rounds {
        let up = rand::thread_rng().gen_range(200..900);
        tokio::time::sleep(Duration::from_millis(up)).await;
        server.kill9();
        tokio::time::sleep(Duration::from_millis(rand::thread_rng().gen_range(20..300))).await;
        server.start();
    }
    load.drain().await;

    // Read the final state through one more kill -9 and recovery.
    server.kill9();
    server.start();
    let transitions = load.check().await;
    let l = load.ledger.lock().unwrap();
    eprintln!(
        "kill -9 x{rounds}: {} acknowledged inputs, {transitions} transitions, {} effects, {} updates answered, all applied exactly once",
        l.acked.len(),
        l.notify.len(),
        l.update_results.len()
    );
    drop(l);
    drop(server);
    let _ = std::fs::remove_dir_all(&dir);
}
