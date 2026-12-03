//! `durable-server --data-dir ./data --port 7233 [--snapshot-every 64]
//!   [--lease-ttl-ms 30000] [--max-batch 64] [--checkpoint-every 50000]`

use durable_engine::{Config, WalConfig};
use durable_server::{start, ServerConfig};
use std::net::SocketAddr;

fn arg(args: &[String], name: &str) -> Option<String> {
    args.iter().position(|a| a == name).and_then(|i| args.get(i + 1).cloned())
}

fn num<T: std::str::FromStr>(args: &[String], name: &str, default: T) -> T {
    arg(args, name).map_or(default, |v| v.parse().unwrap_or_else(|_| panic!("{name}: not a number: {v}")))
}

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();
    let args: Vec<String> = std::env::args().collect();
    let defaults = Config::default();
    let engine = Config {
        lease_ttl_ms: num(&args, "--lease-ttl-ms", defaults.lease_ttl_ms),
        max_batch: num(&args, "--max-batch", defaults.max_batch),
        snapshot_every: num(&args, "--snapshot-every", defaults.snapshot_every),
        ..defaults
    };
    let wal = WalConfig {
        checkpoint_every_records: num(
            &args,
            "--checkpoint-every",
            WalConfig::default().checkpoint_every_records,
        ),
        ..WalConfig::default()
    };
    let port: u16 = num(&args, "--port", 7233);
    let cfg = ServerConfig {
        data_dir: arg(&args, "--data-dir").unwrap_or_else(|| "./data".into()).into(),
        addr: SocketAddr::from(([127, 0, 0, 1], port)),
        engine,
        wal,
        // Crash-only: a failed write or fsync ends the process; the next
        // start recovers from what the disk actually kept.
        on_down: Some(Box::new(|why| {
            eprintln!("durable-server: node down ({why}), exiting");
            std::process::exit(70);
        })),
    };
    let running = match start(cfg).await {
        Ok(r) => r,
        Err(e) => {
            eprintln!("durable-server: cannot start: {e}");
            std::process::exit(1);
        }
    };
    tracing::info!(
        addr = %running.addr,
        recovered_records = running.recovered_records,
        truncated_bytes = running.truncated_bytes,
        "durable-server listening"
    );
    println!("listening on http://{}", running.addr);
    tokio::signal::ctrl_c().await.ok();
    running.stop().await;
}
