//! One node on a data dir:
//!
//! `durable-server --data-dir ./data --port 7233 [--snapshot-every 64]
//!   [--lease-ttl-ms 10000] [--max-batch 64] [--checkpoint-every 50000]
//!   [--checkpoint-tail 1]`
//!
//! A node of a cluster on Postgres (run two or more, each with its own id):
//!
//! `durable-server --postgres postgres://user:pw@host/db --node-id n1
//!   --advertise http://10.0.0.1:7233 --host 0.0.0.0 --port 7233
//!   [--pg-prefix durable] [--lease-ms 5000]
//!   [--shards 8 [--node-index 0 --nodes 3]]`
//!
//! `--shards S` runs S shards (fixed per cluster); with `--node-index i
//! --nodes n`, node i takes the free leases of the shards k with k % n == i
//! at once and the others only after they stayed free for a whole lease.
//!
//! Auth (either mode): `--auth-file tokens.txt`, lines of `<role> <token>`
//! with role `client`, `worker` or `admin`; or the same lines, separated by
//! `;`, in `DURABLE_AUTH_TOKENS`. Without either, every call is allowed.

use durable_engine::{Config, WalConfig};
use durable_server::durable_postgres::PgConfig;
use durable_server::{start, start_cluster, Auth, ClusterConfig, ServerConfig};
use std::net::{IpAddr, SocketAddr};

fn arg(args: &[String], name: &str) -> Option<String> {
    args.iter()
        .position(|a| a == name)
        .and_then(|i| args.get(i + 1).cloned())
}

fn num<T: std::str::FromStr>(args: &[String], name: &str, default: T) -> T {
    arg(args, name).map_or(default, |v| {
        v.parse()
            .unwrap_or_else(|_| panic!("{name}: not a number: {v}"))
    })
}

fn fail(msg: impl std::fmt::Display) -> ! {
    eprintln!("durable-server: {msg}");
    std::process::exit(1);
}

fn auth(args: &[String]) -> Option<Auth> {
    let text = match (
        arg(args, "--auth-file"),
        std::env::var("DURABLE_AUTH_TOKENS"),
    ) {
        (Some(path), _) => {
            std::fs::read_to_string(&path).unwrap_or_else(|e| fail(format!("{path}: {e}")))
        }
        (None, Ok(v)) if !v.is_empty() => v.replace(';', "\n"),
        _ => return None,
    };
    Some(Auth::parse(&text).unwrap_or_else(|e| fail(format!("auth: {e}"))))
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
        // Paged timers (Postgres only): keep this many pending timers in memory.
        timer_window: arg(&args, "--timer-window").map(|_| num(&args, "--timer-window", 0)),
        evict_idle_ms: arg(&args, "--evict-idle-ms").map(|_| num(&args, "--evict-idle-ms", 0)),
        ..defaults
    };
    let checkpoint_every = num(
        &args,
        "--checkpoint-every",
        WalConfig::default().checkpoint_every_records,
    );
    let port: u16 = num(&args, "--port", 7233);
    let host: IpAddr = arg(&args, "--host").map_or([127, 0, 0, 1].into(), |h| {
        h.parse().unwrap_or_else(|_| fail("--host"))
    });
    let addr = SocketAddr::new(host, port);
    let auth = auth(&args);

    let running = if let Some(url) = arg(&args, "--postgres") {
        let node_id = arg(&args, "--node-id")
            .unwrap_or_else(|| fail("--node-id is required with --postgres"));
        let mut pg = PgConfig::new(url);
        pg.prefix = arg(&args, "--pg-prefix").unwrap_or_else(|| "durable".into());
        pg.checkpoint_every_records = checkpoint_every;
        let cfg = ClusterConfig {
            pg,
            advertise: arg(&args, "--advertise").unwrap_or_else(|| format!("http://{addr}")),
            node_id,
            addr,
            engine,
            lease_ms: num(&args, "--lease-ms", 5_000),
            auth,
            shards: num(&args, "--shards", 1),
            place: arg(&args, "--node-index").map(|_| {
                (num(&args, "--node-index", 0), num(&args, "--nodes", 1))
            }),
        };
        start_cluster(cfg).await
    } else {
        let cfg = ServerConfig {
            data_dir: arg(&args, "--data-dir")
                .unwrap_or_else(|| "./data".into())
                .into(),
            addr,
            engine,
            wal: WalConfig {
                checkpoint_every_records: checkpoint_every,
                // A new image once the WAL passes this many images (0: off).
                checkpoint_tail_factor: num(
                    &args,
                    "--checkpoint-tail",
                    WalConfig::default().checkpoint_tail_factor,
                ),
                ..WalConfig::default()
            },
            // Crash-only: a failed write or fsync ends the process; the next
            // start recovers from what the disk actually kept.
            on_down: Some(Box::new(|why| {
                eprintln!("durable-server: node down ({why}), exiting");
                std::process::exit(70);
            })),
            auth,
        };
        start(cfg).await
    };
    let running = running.unwrap_or_else(|e| fail(format!("cannot start: {e}")));
    tracing::info!(
        addr = %running.addr,
        recovered_records = running.recovered_records,
        truncated_bytes = running.truncated_bytes,
        "durable-server listening"
    );
    println!("listening on http://{}", running.addr);
    let mut term =
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).expect("SIGTERM");
    tokio::select! {
        _ = tokio::signal::ctrl_c() => {}
        _ = term.recv() => {}
    }
    // A graceful stop releases the lease, so another node leads at once.
    running.stop().await;
}
