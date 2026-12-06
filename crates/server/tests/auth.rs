//! Bearer tokens with roles: no token or a wrong one is 401, a token without
//! the role is 403, health stays open.

use durable_client::{Client, ClientError};
use durable_engine::*;
use durable_server::{start, Auth, ServerConfig};
use serde_json::json;
use std::time::Duration;

const CLIENT: &str = "client-token-0123456789";
const WORKER: &str = "worker-token-0123456789";
const ADMIN: &str = "admin-token-01234567890";

fn status(r: Result<impl std::fmt::Debug, ClientError>) -> u16 {
    match r {
        Ok(_) => 200,
        Err(ClientError::Rejected { status, .. }) => status,
        Err(e) => panic!("{e}"),
    }
}

#[tokio::test]
async fn tokens_and_roles() {
    let dir = std::path::PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("auth-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let auth = Auth::parse(&format!(
        "# roles\nclient {CLIENT}\nworker {WORKER}\nadmin {ADMIN}\n"
    ))
    .unwrap();
    let running = start(ServerConfig {
        data_dir: dir.clone(),
        addr: "127.0.0.1:0".parse().unwrap(),
        engine: Config::default(),
        wal: WalConfig::default(),
        on_down: None,
        auth: Some(auth),
    })
    .await
    .unwrap();
    let url = format!("http://{}", running.addr);
    let as_ = |t: Option<&str>| {
        Client::new(url.clone())
            .with_token(t.map(String::from))
            .with_retry_for(Duration::from_millis(200))
    };
    let e = EntityKey::new("acct", "a");
    let add = || Action {
        ty: "add".into(),
        payload: json!({ "n": 1 }),
    };

    assert!(
        as_(None).health().await.unwrap()["ok"] == true,
        "health is open"
    );
    assert_eq!(status(as_(None).send(&e, add(), None).await), 401);
    assert_eq!(
        status(
            as_(Some("not-a-token-at-all-xx"))
                .send(&e, add(), None)
                .await
        ),
        401
    );
    assert_eq!(status(as_(Some(CLIENT)).send(&e, add(), None).await), 200);
    assert_eq!(
        status(as_(Some(CLIENT)).poll_activation("w", &[], 0).await),
        403,
        "a client cannot run reducers"
    );
    assert_eq!(
        status(as_(Some(WORKER)).poll_activation("w", &[], 0).await),
        200
    );
    assert_eq!(
        status(as_(Some(WORKER)).send(&e, add(), None).await),
        200,
        "a worker can send"
    );
    assert_eq!(
        status(as_(Some(WORKER)).unblock(&e).await),
        403,
        "unblocking is for admins"
    );
    assert_eq!(status(as_(Some(ADMIN)).unblock(&e).await), 200);
    assert_eq!(
        status(as_(Some(WORKER)).resume(&e).await),
        403,
        "resuming a paused entity is for admins"
    );
    assert_eq!(status(as_(Some(ADMIN)).resume(&e).await), 200);
    assert_eq!(
        status(as_(Some(WORKER)).pause(&e, "x").await),
        403,
        "pausing is for admins"
    );
    assert_eq!(status(as_(Some(ADMIN)).pause(&e, "x").await), 200);
    assert_eq!(status(as_(Some(WORKER)).delete(&e, "x").await), 403);
    assert_eq!(status(as_(Some(ADMIN)).journal(&e).await), 200);
    assert!(
        Auth::parse("client short").is_err(),
        "short tokens are refused"
    );
    running.stop().await;
    let _ = std::fs::remove_dir_all(&dir);
}
