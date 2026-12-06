//! `durable`: look at and steer a durable-reducer cluster.
//!
//! ```text
//! durable sessions [--type <t>] [--paused]   entities as of their last checkpoint (SQL)
//! durable sql "<query>"                      a read-only query, one JSON object per row
//! durable show <type> <id>                   live status, from the leader
//! durable pause <type> <id> [reason]         admin: stop activating it
//! durable resume <type> <id>                 admin: run it again from its last commit
//! durable cancel <type> <id> [reason]        end it (terminate)
//! ```
//!
//! SQL commands read `DURABLE_PG_URL` and `DURABLE_PG_PREFIX` (default `durable`),
//! through the `<prefix>_v_*` views; the others call the servers in `DURABLE_URL`
//! (comma-separated) with `DURABLE_TOKEN`. A sharded cluster keeps one set of
//! views per shard (`<prefix>_s<k>_v_*`): `sessions` reads them all, with a
//! `shard` column; `show`, `pause`, `resume` and `cancel` reach the entity's
//! shard through any server, which forwards them to that shard's leader.

use durable_client::Client;
use durable_engine::model::EntityKey;
use postgres::{Client as Pg, NoTls};

const USAGE: &str = "usage: durable sessions [--type <t>] [--paused] | sql \"<query>\" | show <type> <id> | pause <type> <id> [reason] | resume <type> <id> | cancel <type> <id> [reason]";

/// Runs one command and returns what it prints. Blocking: call it outside an
/// async runtime.
pub fn run(args: &[String]) -> Result<String, String> {
    let (cmd, rest) = args.split_first().ok_or(USAGE)?;
    match cmd.as_str() {
        "sql" => {
            let [query] = rest else { return Err(USAGE.into()) };
            sql(query)
        }
        "sessions" => {
            let shards = shard_count()?;
            sql(&sessions_query(rest, shards)?)
        }
        "show" | "pause" | "resume" | "cancel" => {
            let [ty, id, more @ ..] = rest else { return Err(USAGE.into()) };
            let entity = EntityKey::new(ty.clone(), id.clone());
            let reason = more.join(" ");
            admin(cmd, &entity, &reason)
        }
        _ => Err(USAGE.into()),
    }
}

/// How many shards the cluster runs (its `<prefix>_shards` row; 1 without).
fn shard_count() -> Result<usize, String> {
    let prefix = prefix()?;
    let mut pg = connect()?;
    let table = format!("{prefix}_shards");
    let exists: bool = pg
        .query_one("SELECT to_regclass($1) IS NOT NULL", &[&table])
        .map_err(|e| e.to_string())?
        .get(0);
    if !exists {
        return Ok(1);
    }
    let n: i32 = pg
        .query_one(&format!("SELECT shards FROM {table} WHERE id = 1"), &[])
        .map_err(|e| e.to_string())?
        .get(0);
    Ok(n.max(1) as usize)
}

fn connect() -> Result<Pg, String> {
    let url = std::env::var("DURABLE_PG_URL").map_err(|_| "DURABLE_PG_URL is not set".to_string())?;
    Pg::connect(&url, NoTls).map_err(|e| e.to_string())
}

fn sessions_query(flags: &[String], shards: usize) -> Result<String, String> {
    let prefix = prefix()?;
    let mut filters = vec![];
    let mut it = flags.iter();
    while let Some(flag) = it.next() {
        match flag.as_str() {
            "--paused" => filters.push("paused".to_string()),
            "--type" => {
                let ty = it.next().ok_or(USAGE)?;
                filters.push(format!("entity_type = {}", literal(ty)));
            }
            _ => return Err(USAGE.into()),
        }
    }
    let filter = if filters.is_empty() {
        String::new()
    } else {
        format!(" WHERE {}", filters.join(" AND "))
    };
    let columns = "entity_type, entity_id, version, inbox_len, active, paused, paused_reason, failures, ended_status";
    if shards <= 1 {
        return Ok(format!(
            "SELECT {columns} FROM {prefix}_v_entities{filter} ORDER BY entity_type, entity_id"
        ));
    }
    let each: Vec<String> = (0..shards)
        .map(|k| format!("SELECT {k} AS shard, {columns} FROM {prefix}_s{k}_v_entities{filter}"))
        .collect();
    Ok(format!("{} ORDER BY entity_type, entity_id", each.join(" UNION ALL ")))
}

/// A read-only transaction: a query cannot change the store.
fn sql(query: &str) -> Result<String, String> {
    let mut pg = connect()?;
    let mut tx = pg
        .build_transaction()
        .read_only(true)
        .start()
        .map_err(|e| e.to_string())?;
    let wrapped = format!("SELECT row_to_json(q)::text FROM ({query}) q");
    let rows = tx.query(wrapped.as_str(), &[]).map_err(|e| e.to_string())?;
    let mut out = String::new();
    for row in rows {
        out.push_str(&row.get::<_, String>(0));
        out.push('\n');
    }
    Ok(out)
}

fn admin(cmd: &str, entity: &EntityKey, reason: &str) -> Result<String, String> {
    let url = std::env::var("DURABLE_URL").map_err(|_| "DURABLE_URL is not set".to_string())?;
    let client = Client::new(url);
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| e.to_string())?;
    rt.block_on(async {
        let r = match cmd {
            "show" => {
                let status = client.status(entity).await.map_err(|e| e.to_string())?;
                let status = status.ok_or_else(|| format!("{entity}: not found"))?;
                return serde_json::to_string_pretty(&status)
                    .map(|s| s + "\n")
                    .map_err(|e| e.to_string());
            }
            "pause" => client.pause(entity, reason).await,
            "resume" => client.resume(entity).await,
            _ => client.terminate(entity, reason).await,
        };
        r.map(|()| format!("{cmd}: {entity}\n")).map_err(|e| e.to_string())
    })
}

fn prefix() -> Result<String, String> {
    let p = std::env::var("DURABLE_PG_PREFIX").unwrap_or_else(|_| "durable".into());
    if p.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
        Ok(p)
    } else {
        Err(format!("bad DURABLE_PG_PREFIX {p:?}"))
    }
}

fn literal(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}
