//! The Postgres adapter of the `Store` and `Leadership` ports.
//!
//! Three tables, named after a prefix so several clusters (or tests) share a
//! database:
//!
//! - `<p>_log (lsn bigint primary key, record bytea)`: the records. The
//!   primary key is the fence: an append whose first LSN is taken fails with
//!   a unique violation and writes nothing (one transaction per batch).
//! - `<p>_checkpoint (id = 1, lsn, image bytea)`: the engine's durable image
//!   at `lsn`. Writing one drops the records the *previous* checkpoint
//!   covered, so a follower a little behind can still read the records it
//!   misses instead of reloading the whole image.
//! - `<p>_leader (id = 1, node, addr, expires_at, term)`: the leader lease
//!   (`term` counts its changes of hands), granted
//!   by the database's clock (`now()`), never by the nodes' clocks.
//!
//! Records and images are stored as JSON bytes (`bytea`, not `jsonb`): the
//! state's key order must survive, see the TypeScript and Python SDKs.
//!
//! Durability is Postgres's: a commit is acknowledged once Postgres says so.
//! Run it with `synchronous_commit = on`, and for HA with a synchronous
//! standby (`synchronous_standby_names`): an asynchronous failover can lose
//! acknowledged commits, and no protocol on top can get them back.
//!
//! Any error other than the unique violation is ambiguous (a lost
//! connection during COMMIT may or may not have committed): the node stops
//! and recovers from the database.

use durable_engine::{
    timer_changes, Durable, Entity, EntityKey, Leader, Leadership, Lsn, Record, Recovered, Store,
    StoreError, Tail, Timer, TimerChange, TimerPos,
};
use std::collections::BTreeMap;
use postgres::error::SqlState;
use postgres::{Client, IsolationLevel, NoTls};

#[derive(Clone, Debug)]
pub struct PgConfig {
    /// A libpq connection string, `host=... user=... password=... dbname=...`
    /// or `postgres://user:password@host:port/db`.
    pub url: String,
    /// Table name prefix, `[a-z_][a-z0-9_]*`.
    pub prefix: String,
    pub checkpoint_every_records: u64,
    pub checkpoint_every_bytes: u64,
    /// Checkpoint one row per entity (`<p>_entities`), writing only the
    /// entities changed since the last checkpoint.
    pub checkpoint_by_entity: bool,
}

impl PgConfig {
    pub fn new(url: impl Into<String>) -> Self {
        Self {
            url: url.into(),
            prefix: "durable".into(),
            checkpoint_every_records: 50_000,
            checkpoint_every_bytes: 64 << 20,
            checkpoint_by_entity: true,
        }
    }
}

pub struct PgStore {
    cfg: PgConfig,
    client: Option<Client>,
    records_since_checkpoint: u64,
    bytes_since_checkpoint: u64,
    checkpoint_bytes: u64,
    t_log: String,
    t_checkpoint: String,
    t_leader: String,
    t_timers: String,
    t_entities: String,
}

fn io(e: impl std::fmt::Display) -> StoreError {
    StoreError::Io(e.to_string())
}

fn corrupt(e: impl std::fmt::Display) -> StoreError {
    StoreError::Corrupt(e.to_string())
}

fn valid_prefix(p: &str) -> bool {
    let mut chars = p.chars();
    chars
        .next()
        .is_some_and(|c| c.is_ascii_lowercase() || c == '_')
        && chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
        && p.len() <= 40
}

impl PgStore {
    /// Connects lazily: nothing happens until the first call.
    pub fn new(cfg: PgConfig) -> Result<Self, StoreError> {
        if !valid_prefix(&cfg.prefix) {
            return Err(StoreError::Io(format!("bad table prefix {:?}", cfg.prefix)));
        }
        let p = cfg.prefix.clone();
        Ok(Self {
            cfg,
            client: None,
            records_since_checkpoint: 0,
            bytes_since_checkpoint: 0,
            checkpoint_bytes: 0,
            t_log: format!("{p}_log"),
            t_checkpoint: format!("{p}_checkpoint"),
            t_leader: format!("{p}_leader"),
            t_timers: format!("{p}_timers"),
            t_entities: format!("{p}_entities"),
        })
    }

    /// The connection, opened (and the tables created) if needed. A broken
    /// connection is dropped by `run`, so the next call opens a new one.
    fn client(&mut self) -> Result<&mut Client, StoreError> {
        if self.client.as_ref().is_some_and(|c| c.is_closed()) {
            self.client = None;
        }
        if self.client.is_none() {
            let mut c = Client::connect(&self.cfg.url, NoTls).map_err(io)?;
            let lock_key = i64::from(crc(self.cfg.prefix.as_bytes()));
            let ddl = format!(
                "SELECT pg_advisory_xact_lock({lock_key});
                 CREATE TABLE IF NOT EXISTS {log} (lsn BIGINT PRIMARY KEY, record BYTEA NOT NULL);
                 CREATE TABLE IF NOT EXISTS {cp} (
                     id INT PRIMARY KEY CHECK (id = 1),
                     lsn BIGINT NOT NULL,
                     prev_lsn BIGINT NOT NULL,
                     image BYTEA NOT NULL);
                 CREATE TABLE IF NOT EXISTS {leader} (
                     id INT PRIMARY KEY CHECK (id = 1),
                     node TEXT NOT NULL,
                     addr TEXT NOT NULL,
                     expires_at TIMESTAMPTZ NOT NULL);
                 ALTER TABLE {leader} ADD COLUMN IF NOT EXISTS term BIGINT NOT NULL DEFAULT 1;
                 CREATE TABLE IF NOT EXISTS {timers} (
                     entity_type TEXT COLLATE \"C\" NOT NULL,
                     entity_id TEXT COLLATE \"C\" NOT NULL,
                     key TEXT COLLATE \"C\" NOT NULL,
                     fire_at BIGINT NOT NULL,
                     timer BYTEA NOT NULL,
                     PRIMARY KEY (entity_type, entity_id, key));
                 CREATE INDEX IF NOT EXISTS {timers}_order
                     ON {timers} (fire_at, entity_type, entity_id, key);
                 CREATE TABLE IF NOT EXISTS {entities} (
                     entity_type TEXT COLLATE \"C\" NOT NULL,
                     entity_id TEXT COLLATE \"C\" NOT NULL,
                     ckpt_lsn BIGINT NOT NULL,
                     body BYTEA NOT NULL,
                     PRIMARY KEY (entity_type, entity_id));
                 ALTER TABLE {entities} ADD COLUMN IF NOT EXISTS live BOOLEAN NOT NULL DEFAULT TRUE;
                 {views}",
                views = views(&self.cfg.prefix, &self.t_entities, &self.t_timers),
                log = self.t_log,
                cp = self.t_checkpoint,
                leader = self.t_leader,
                timers = self.t_timers,
                entities = self.t_entities,
            );
            let mut tx = c.transaction().map_err(io)?;
            tx.batch_execute(&ddl).map_err(io)?;
            tx.commit().map_err(io)?;
            self.client = Some(c);
        }
        Ok(self.client.as_mut().unwrap())
    }

    fn run<T>(
        &mut self,
        f: impl FnOnce(&mut Self) -> Result<T, StoreError>,
    ) -> Result<T, StoreError> {
        let r = f(self);
        if matches!(r, Err(StoreError::Io(_))) {
            // Do not reuse a connection after an error: its state is unknown.
            self.client = None;
        }
        r
    }

    /// Checkpoint and records after `after` (or after the checkpoint), in one
    /// consistent snapshot.
    fn read(
        &mut self,
        after: Option<Lsn>,
        max: usize,
    ) -> Result<(Option<Checkpoint>, Vec<(Lsn, Vec<u8>)>), StoreError> {
        let (t_log, t_cp) = (self.t_log.clone(), self.t_checkpoint.clone());
        let t_entities = self.t_entities.clone();
        let c = self.client()?;
        let mut tx = c
            .build_transaction()
            .isolation_level(IsolationLevel::RepeatableRead)
            .read_only(true)
            .start()
            .map_err(io)?;
        let cp = tx
            .query_opt(&format!("SELECT lsn, image FROM {t_cp} WHERE id = 1"), &[])
            .map_err(io)?
            .map(|row| (row.get::<_, i64>(0) as Lsn, row.get::<_, Vec<u8>>(1)));
        let cp_lsn = cp.as_ref().map_or(0, |c| c.0);
        let wants_image = after.is_none_or(|a| a < cp_lsn);
        let entities = if cp.is_some() && wants_image {
            tx.query(
                &format!("SELECT body FROM {t_entities} ORDER BY entity_type, entity_id"),
                &[],
            )
            .map_err(io)?
            .into_iter()
            .map(|r| r.get::<_, Vec<u8>>(0))
            .collect()
        } else {
            Vec::new()
        };
        let from = after.unwrap_or(cp_lsn);
        let limit = i64::try_from(max).unwrap_or(i64::MAX);
        let rows = tx
            .query(
                &format!("SELECT lsn, record FROM {t_log} WHERE lsn > $1 ORDER BY lsn LIMIT $2"),
                &[&(from as i64), &limit],
            )
            .map_err(io)?;
        tx.commit().map_err(io)?;
        let records = rows
            .into_iter()
            .map(|r| (r.get::<_, i64>(0) as Lsn, r.get::<_, Vec<u8>>(1)))
            .collect();
        // The image is only needed when recovering from it.
        let cp = cp.filter(|_| wants_image).map(|(lsn, image)| Checkpoint {
            lsn,
            image,
            entities,
        });
        Ok((cp, records))
    }

    /// `recover_live` in one repeatable-read transaction: the checkpoint,
    /// the live rows, the log after it, the rows of the entities the log and
    /// the pending effects name, and the keys of every other row.
    fn read_live(&mut self) -> Result<(Recovered, Vec<EntityKey>), StoreError> {
        let (t_log, t_cp) = (self.t_log.clone(), self.t_checkpoint.clone());
        let t_entities = self.t_entities.clone();
        let c = self.client()?;
        let mut tx = c
            .build_transaction()
            .isolation_level(IsolationLevel::RepeatableRead)
            .read_only(true)
            .start()
            .map_err(io)?;
        let cp = tx
            .query_opt(&format!("SELECT lsn, image FROM {t_cp} WHERE id = 1"), &[])
            .map_err(io)?
            .map(|row| (row.get::<_, i64>(0) as Lsn, row.get::<_, Vec<u8>>(1)));
        let base = cp.as_ref().map_or(0, |c| c.0);
        let mut image = match &cp {
            Some((lsn, bytes)) => serde_json::from_slice::<Durable>(bytes)
                .map_err(|e| corrupt(format!("checkpoint {lsn}: {e}")))?,
            None => Durable::default(),
        };
        let entity = |body: Vec<u8>| -> Result<Entity, StoreError> {
            serde_json::from_slice(&body).map_err(|e| corrupt(format!("entity row: {e}")))
        };
        if cp.is_some() {
            for r in tx
                .query(&format!("SELECT body FROM {t_entities} WHERE live"), &[])
                .map_err(io)?
            {
                let e = entity(r.get(0))?;
                image.entities.insert(e.key.clone(), e);
            }
        }
        let rows = tx
            .query(
                &format!("SELECT lsn, record FROM {t_log} WHERE lsn > $1 ORDER BY lsn"),
                &[&(base as i64)],
            )
            .map_err(io)?
            .into_iter()
            .map(|r| (r.get::<_, i64>(0) as Lsn, r.get::<_, Vec<u8>>(1)))
            .collect();
        let records = parse(base + 1, rows)?;
        let mut needed: std::collections::BTreeSet<EntityKey> = records
            .iter()
            .flat_map(|r| r.entity_keys())
            .chain(image.effects.values().map(|fx| &fx.entity))
            .filter(|k| !image.entities.contains_key(*k))
            .cloned()
            .collect();
        let mut evicted = Vec::new();
        if cp.is_some() {
            let (types, ids): (Vec<&str>, Vec<&str>) =
                needed.iter().map(|k| (k.ty.as_str(), k.id.as_str())).unzip();
            for r in tx
                .query(
                    &format!(
                        "SELECT e.body FROM {t_entities} e
                         JOIN UNNEST($1::text[], $2::text[]) AS k(ty, id)
                           ON e.entity_type = k.ty AND e.entity_id = k.id"
                    ),
                    &[&types, &ids],
                )
                .map_err(io)?
            {
                let e = entity(r.get(0))?;
                image.entities.insert(e.key.clone(), e);
            }
            needed.clear();
            for r in tx
                .query(
                    &format!("SELECT entity_type, entity_id FROM {t_entities} WHERE NOT live"),
                    &[],
                )
                .map_err(io)?
            {
                let key = EntityKey {
                    ty: r.get(0),
                    id: r.get(1),
                };
                if !image.entities.contains_key(&key) {
                    evicted.push(key);
                }
            }
        }
        tx.commit().map_err(io)?;
        let rec = Recovered {
            base,
            image,
            records,
            truncated_bytes: 0,
        };
        Ok((rec, evicted))
    }

    /// The lease as it stands, without taking it: its holder and whether it
    /// is still live by the database's clock. `None`: never taken.
    pub fn peek_leader(&mut self) -> Result<Option<(Leader, bool)>, StoreError> {
        self.run(|s| {
            let t = s.t_leader.clone();
            let c = s.client()?;
            let row = c
                .query_opt(
                    &format!("SELECT node, addr, term, expires_at > clock_timestamp() FROM {t} WHERE id = 1"),
                    &[],
                )
                .map_err(io)?;
            Ok(row.map(|r| {
                let leader = Leader {
                    node: r.get(0),
                    addr: r.get(1),
                    term: r.get::<_, i64>(2) as u64,
                };
                (leader, r.get(3))
            }))
        })
    }

    /// Record that the cluster under `prefix` runs `shards` shards, or check
    /// that it already does: the shard of an entity is its hash mod this
    /// number, so a node started with another one would misplace entities.
    pub fn ensure_shards(url: &str, prefix: &str, shards: usize) -> Result<(), StoreError> {
        if !valid_prefix(prefix) {
            return Err(StoreError::Io(format!("bad table prefix {prefix:?}")));
        }
        let mut c = Client::connect(url, NoTls).map_err(io)?;
        let t = format!("{prefix}_shards");
        // Nodes start together: concurrent CREATE TABLE IF NOT EXISTS can
        // fail, so they take turns, as for the tables of a prefix.
        let lock_key = i64::from(crc(prefix.as_bytes()));
        let mut tx = c.transaction().map_err(io)?;
        tx.batch_execute(&format!(
            "SELECT pg_advisory_xact_lock({lock_key});
             CREATE TABLE IF NOT EXISTS {t} (id INT PRIMARY KEY CHECK (id = 1), shards INT NOT NULL)"
        ))
        .map_err(io)?;
        tx.execute(
            &format!("INSERT INTO {t} (id, shards) VALUES (1, $1) ON CONFLICT (id) DO NOTHING"),
            &[&(shards as i32)],
        )
        .map_err(io)?;
        let have: i32 = tx
            .query_one(&format!("SELECT shards FROM {t} WHERE id = 1"), &[])
            .map_err(io)?
            .get(0);
        tx.commit().map_err(io)?;
        if have as usize != shards {
            return Err(StoreError::Corrupt(format!(
                "the cluster {prefix} runs {have} shards, not {shards}"
            )));
        }
        Ok(())
    }

    /// Wipe this prefix's tables (tests).
    pub fn reset(&mut self) -> Result<(), StoreError> {
        let sql = format!(
            // CASCADE: the read-only views (`<p>_v_*`) depend on the tables.
            "DROP TABLE IF EXISTS {} CASCADE; DROP TABLE IF EXISTS {} CASCADE; DROP TABLE IF EXISTS {} CASCADE; DROP TABLE IF EXISTS {} CASCADE; DROP TABLE IF EXISTS {} CASCADE;",
            self.t_log, self.t_checkpoint, self.t_leader, self.t_timers, self.t_entities
        ) + &format!(" DROP TABLE IF EXISTS {}_shards;", self.cfg.prefix);
        self.client = None;
        let mut c = Client::connect(&self.cfg.url, NoTls).map_err(io)?;
        c.batch_execute(&sql).map_err(io)
    }
}

/// Read-only views over the tables, for operators (`durable sql`). Entity rows
/// are written at each checkpoint, so the views show every entity as of its
/// last checkpoint (`ckpt_lsn`): `/v1/status` has the live state and leases.
fn views(prefix: &str, entities: &str, timers: &str) -> String {
    format!(
        "CREATE OR REPLACE VIEW {prefix}_v_entities AS
             SELECT entity_type, entity_id, live, ckpt_lsn,
                    (b->>'version')::BIGINT AS version,
                    jsonb_array_length(COALESCE(b->'inbox', '[]'::jsonb)) AS inbox_len,
                    COALESCE((b->>'active')::BOOLEAN, FALSE) AS active,
                    b ? 'paused' AS paused,
                    b->'paused'->>'error' AS paused_reason,
                    to_timestamp((b->'paused'->>'at')::BIGINT / 1000.0) AS paused_at,
                    COALESCE((b->>'failures')::INT, 0) AS failures,
                    b->>'blocked' AS blocked,
                    b->'ended'->>'status' AS ended_status,
                    to_timestamp((b->'ended'->>'at')::BIGINT / 1000.0) AS ended_at
             FROM (SELECT entity_type, entity_id, live, ckpt_lsn,
                          convert_from(body, 'UTF8')::jsonb AS b
                   FROM {entities}) e;
         CREATE OR REPLACE VIEW {prefix}_v_paused AS
             SELECT entity_type, entity_id, paused_at, paused_reason, failures, inbox_len
             FROM {prefix}_v_entities WHERE paused;
         CREATE OR REPLACE VIEW {prefix}_v_inbox AS
             SELECT entity_type, entity_id, (i->>'seq')::BIGINT AS seq,
                    i->'action'->>'type' AS action_type, i->>'update_id' AS update_id,
                    i->'action'->'payload' AS payload
             FROM {entities}, jsonb_array_elements(convert_from(body, 'UTF8')::jsonb->'inbox') i;
         CREATE OR REPLACE VIEW {prefix}_v_updates AS
             SELECT entity_type, entity_id, u.key AS update_id, (u.value->>'seq')::BIGINT AS seq,
                    u.value->'status' AS status,
                    to_timestamp(NULLIF((u.value->>'done_at')::BIGINT, 0) / 1000.0) AS done_at
             FROM {entities}, jsonb_each(COALESCE(convert_from(body, 'UTF8')::jsonb->'updates', '{{}}'::jsonb)) u;
         CREATE OR REPLACE VIEW {prefix}_v_timers AS
             SELECT entity_type, entity_id, key, to_timestamp(fire_at / 1000.0) AS fire_at
             FROM {timers};"
    )
}

fn crc(bytes: &[u8]) -> i32 {
    // FNV-1a folded to 32 bits: a stable advisory lock key per prefix.
    let mut h: u32 = 0x811c9dc5;
    for b in bytes {
        h ^= u32::from(*b);
        h = h.wrapping_mul(0x01000193);
    }
    h as i32
}

/// Parse records that must sit at `first`, `first + 1`, ... with no gap.
fn parse(first: Lsn, rows: Vec<(Lsn, Vec<u8>)>) -> Result<Vec<Record>, StoreError> {
    let mut out = Vec::with_capacity(rows.len());
    for (i, (lsn, bytes)) in rows.into_iter().enumerate() {
        let expected = first + i as Lsn;
        if lsn != expected {
            return Err(corrupt(format!(
                "log has a gap: expected lsn {expected}, found {lsn}"
            )));
        }
        out.push(
            serde_json::from_slice(&bytes).map_err(|e| corrupt(format!("record {lsn}: {e}")))?,
        );
    }
    Ok(out)
}

/// A checkpoint as read: the image and, for per-entity checkpoints, every
/// entity row (an image written whole holds its entities itself).
struct Checkpoint {
    lsn: Lsn,
    image: Vec<u8>,
    entities: Vec<Vec<u8>>,
}

fn image(cp: &Checkpoint) -> Result<Durable, StoreError> {
    let lsn = cp.lsn;
    let mut d: Durable = serde_json::from_slice(&cp.image)
        .map_err(|e| corrupt(format!("checkpoint {lsn}: {e}")))?;
    for body in &cp.entities {
        let e: Entity =
            serde_json::from_slice(body).map_err(|e| corrupt(format!("entity row: {e}")))?;
        d.entities.insert(e.key.clone(), e);
    }
    Ok(d)
}

impl Store for PgStore {
    fn recover(&mut self) -> Result<Recovered, StoreError> {
        self.run(|s| {
            let (cp, rows) = s.read(None, usize::MAX)?;
            let (base, durable) = match cp {
                Some(cp) => (cp.lsn, image(&cp)?),
                None => (0, Durable::default()),
            };
            let records = parse(base + 1, rows)?;
            s.records_since_checkpoint = records.len() as u64;
            s.bytes_since_checkpoint = 0;
            Ok(Recovered {
                base,
                image: durable,
                records,
                truncated_bytes: 0,
            })
        })
    }

    fn append(&mut self, first: Lsn, records: &[Record]) -> Result<(), StoreError> {
        if records.is_empty() {
            return Ok(());
        }
        let mut lsns = Vec::with_capacity(records.len());
        let mut bodies = Vec::with_capacity(records.len());
        let mut bytes = 0;
        for (i, r) in records.iter().enumerate() {
            let body = serde_json::to_vec(r).map_err(io)?;
            bytes += body.len() as u64;
            lsns.push((first + i as Lsn) as i64);
            bodies.push(body);
        }
        // The pending timers these records leave, by (entity, key): the last
        // change wins (a cancel then a set, a set then its firing).
        let mut timers: BTreeMap<(EntityKey, String), Option<Timer>> = BTreeMap::new();
        // Entities whose every timer goes (expired), before the changes after.
        let mut cleared: Vec<EntityKey> = Vec::new();
        for r in records {
            for change in timer_changes(r) {
                match change {
                    TimerChange::Set(t) => {
                        timers.insert((t.entity.clone(), t.key.clone()), Some(t));
                    }
                    TimerChange::Remove { entity, key } => {
                        timers.insert((entity, key), None);
                    }
                    TimerChange::RemoveAll { entity } => {
                        timers.retain(|(e, _), _| e != &entity);
                        cleared.push(entity);
                    }
                }
            }
        }
        self.run(|s| {
            let (t_log, t_timers) = (s.t_log.clone(), s.t_timers.clone());
            let c = s.client()?;
            // One transaction: the timers table moves with the log.
            let mut tx = c.transaction().map_err(io)?;
            let sql = format!(
                "INSERT INTO {t_log} (lsn, record) SELECT * FROM UNNEST($1::int8[], $2::bytea[])"
            );
            match tx.execute(&sql, &[&lsns, &bodies]) {
                Ok(_) => {}
                Err(e) if e.code() == Some(&SqlState::UNIQUE_VIOLATION) => {
                    return Err(StoreError::Fenced(format!(
                        "lsn {first} is taken: another node leads"
                    )));
                }
                Err(e) => return Err(io(e)),
            }
            if !cleared.is_empty() {
                let types: Vec<&str> = cleared.iter().map(|k| k.ty.as_str()).collect();
                let ids: Vec<&str> = cleared.iter().map(|k| k.id.as_str()).collect();
                tx.execute(
                    &format!(
                        "DELETE FROM {t_timers} t USING UNNEST($1::text[], $2::text[]) AS d(ty, id)
                         WHERE t.entity_type = d.ty AND t.entity_id = d.id"
                    ),
                    &[&types, &ids],
                )
                .map_err(io)?;
            }
            if !timers.is_empty() {
                let (mut types, mut ids, mut keys) = (Vec::new(), Vec::new(), Vec::new());
                let (mut s_types, mut s_ids, mut s_keys, mut s_at, mut s_body) =
                    (Vec::new(), Vec::new(), Vec::new(), Vec::new(), Vec::new());
                for ((entity, key), timer) in &timers {
                    types.push(entity.ty.as_str());
                    ids.push(entity.id.as_str());
                    keys.push(key.as_str());
                    if let Some(t) = timer {
                        s_types.push(entity.ty.as_str());
                        s_ids.push(entity.id.as_str());
                        s_keys.push(key.as_str());
                        s_at.push(t.fire_at as i64);
                        s_body.push(serde_json::to_vec(t).map_err(io)?);
                    }
                }
                tx.execute(
                    &format!(
                        "DELETE FROM {t_timers} t USING UNNEST($1::text[], $2::text[], $3::text[]) AS d(ty, id, k)
                         WHERE t.entity_type = d.ty AND t.entity_id = d.id AND t.key = d.k"
                    ),
                    &[&types, &ids, &keys],
                )
                .map_err(io)?;
                if !s_types.is_empty() {
                    tx.execute(
                        &format!(
                            "INSERT INTO {t_timers} (entity_type, entity_id, key, fire_at, timer)
                             SELECT * FROM UNNEST($1::text[], $2::text[], $3::text[], $4::int8[], $5::bytea[])"
                        ),
                        &[&s_types, &s_ids, &s_keys, &s_at, &s_body],
                    )
                    .map_err(io)?;
                }
            }
            tx.commit().map_err(io)?;
            s.records_since_checkpoint += records.len() as u64;
            s.bytes_since_checkpoint += bytes;
            Ok(())
        })
    }

    fn pages_timers(&self) -> bool {
        true
    }

    fn timers_from(&mut self, from: &TimerPos, limit: usize) -> Result<Vec<Timer>, StoreError> {
        let limit = i64::try_from(limit).unwrap_or(i64::MAX);
        self.run(|s| {
            let t_timers = s.t_timers.clone();
            let rows = s
                .client()?
                .query(
                    &format!(
                        "SELECT timer FROM {t_timers}
                         WHERE (fire_at, entity_type, entity_id, key) >= ($1, $2, $3, $4)
                         ORDER BY fire_at, entity_type, entity_id, key LIMIT $5"
                    ),
                    &[
                        &(from.fire_at as i64),
                        &from.entity.ty,
                        &from.entity.id,
                        &from.key,
                        &limit,
                    ],
                )
                .map_err(io)?;
            rows.iter()
                .map(|r| serde_json::from_slice(&r.get::<_, Vec<u8>>(0)).map_err(corrupt))
                .collect()
        })
    }

    fn timers_of(&mut self, entity: &EntityKey) -> Result<Vec<Timer>, StoreError> {
        self.run(|s| {
            let t_timers = s.t_timers.clone();
            let rows = s
                .client()?
                .query(
                    &format!(
                        "SELECT timer FROM {t_timers} WHERE entity_type = $1 AND entity_id = $2 ORDER BY key"
                    ),
                    &[&entity.ty, &entity.id],
                )
                .map_err(io)?;
            rows.iter()
                .map(|r| serde_json::from_slice(&r.get::<_, Vec<u8>>(0)).map_err(corrupt))
                .collect()
        })
    }

    fn read_after(&mut self, after: Lsn, max: usize) -> Result<Tail, StoreError> {
        self.run(|s| {
            let (cp, rows) = s.read(Some(after), max)?;
            if rows.first().is_some_and(|(lsn, _)| *lsn == after + 1)
                || (rows.is_empty() && cp.is_none())
            {
                return Ok(Tail::Records(parse(after + 1, rows)?));
            }
            // What follows `after` was folded into a checkpoint and dropped.
            match cp {
                Some(_) => {
                    let rec = s.recover()?;
                    Ok(Tail::Reset(rec))
                }
                None => Err(corrupt(format!("log has a gap after lsn {after}"))),
            }
        })
    }

    fn wants_checkpoint(&self) -> bool {
        self.records_since_checkpoint >= self.cfg.checkpoint_every_records
            || self.bytes_since_checkpoint >= self.cfg.checkpoint_every_bytes
    }

    fn checkpoint(&mut self, lsn: Lsn, durable: &Durable) -> Result<(), StoreError> {
        self.write_checkpoint_rows(lsn, durable, None)
    }

    fn checkpoints_by_entity(&self) -> bool {
        self.cfg.checkpoint_by_entity
    }

    fn checkpoint_entities(
        &mut self,
        lsn: Lsn,
        meta: &Durable,
        changed: &[(EntityKey, Entity)],
        deleted: &[EntityKey],
    ) -> Result<(), StoreError> {
        self.write_checkpoint_rows(lsn, meta, Some((changed, deleted)))
    }

    fn recover_live(&mut self) -> Result<(Recovered, Vec<EntityKey>), StoreError> {
        self.run(|s| {
            let (rec, evicted) = s.read_live()?;
            s.records_since_checkpoint = rec.records.len() as u64;
            s.bytes_since_checkpoint = 0;
            Ok((rec, evicted))
        })
    }

    fn load_entities(&mut self, keys: &[EntityKey]) -> Result<Vec<Entity>, StoreError> {
        let types: Vec<&str> = keys.iter().map(|k| k.ty.as_str()).collect();
        let ids: Vec<&str> = keys.iter().map(|k| k.id.as_str()).collect();
        self.run(|s| {
            let t_entities = s.t_entities.clone();
            let rows = s
                .client()?
                .query(
                    &format!(
                        "SELECT e.body FROM {t_entities} e
                         JOIN UNNEST($1::text[], $2::text[]) AS k(ty, id)
                           ON e.entity_type = k.ty AND e.entity_id = k.id"
                    ),
                    &[&types, &ids],
                )
                .map_err(io)?;
            rows.iter()
                .map(|r| {
                    serde_json::from_slice(&r.get::<_, Vec<u8>>(0))
                        .map_err(|e| corrupt(format!("entity row: {e}")))
                })
                .collect()
        })
    }
}

impl PgStore {
    /// One checkpoint in one transaction: the image (by entity: the image
    /// without its entities, and the changed entity rows), then the records
    /// the previous checkpoint covered dropped. A whole image drops the rows.
    fn write_checkpoint_rows(
        &mut self,
        lsn: Lsn,
        durable: &Durable,
        changed: Option<(&[(EntityKey, Entity)], &[EntityKey])>,
    ) -> Result<(), StoreError> {
        let (changed, deleted) = match changed {
            Some((c, d)) => (Some(c), d),
            None => (None, &[][..]),
        };
        let d_types: Vec<&str> = deleted.iter().map(|k| k.ty.as_str()).collect();
        let d_ids: Vec<&str> = deleted.iter().map(|k| k.id.as_str()).collect();
        let body = serde_json::to_vec(durable).map_err(io)?;
        let (mut types, mut ids, mut bodies, mut live) =
            (Vec::new(), Vec::new(), Vec::new(), Vec::new());
        for (k, e) in changed.unwrap_or_default() {
            types.push(k.ty.clone());
            ids.push(k.id.clone());
            bodies.push(serde_json::to_vec(e).map_err(io)?);
            live.push(e.live());
        }
        self.run(|s| {
            let (t_log, t_cp) = (s.t_log.clone(), s.t_checkpoint.clone());
            let t_entities = s.t_entities.clone();
            let c = s.client()?;
            let mut tx = c.transaction().map_err(io)?;
            let prev: i64 = tx
                .query_opt(
                    &format!("SELECT lsn FROM {t_cp} WHERE id = 1 FOR UPDATE"),
                    &[],
                )
                .map_err(io)?
                .map_or(0, |r| r.get(0));
            if prev >= lsn as i64 {
                // A newer checkpoint exists (a deposed node is late): keep it.
                tx.rollback().map_err(io)?;
                return Ok(());
            }
            tx.execute(
                &format!(
                    "INSERT INTO {t_cp} (id, lsn, prev_lsn, image) VALUES (1, $1, $2, $3)
                     ON CONFLICT (id) DO UPDATE SET lsn = $1, prev_lsn = $2, image = $3"
                ),
                &[&(lsn as i64), &prev, &body],
            )
            .map_err(io)?;
            if changed.is_none() {
                tx.execute(&format!("DELETE FROM {t_entities}"), &[]).map_err(io)?;
            }
            if !types.is_empty() {
                tx.execute(
                    &format!(
                        "INSERT INTO {t_entities} (entity_type, entity_id, ckpt_lsn, body, live)
                         SELECT d.ty, d.id, $4, d.body, d.live
                         FROM UNNEST($1::text[], $2::text[], $3::bytea[], $5::bool[])
                           AS d(ty, id, body, live)
                         ON CONFLICT (entity_type, entity_id)
                         DO UPDATE SET ckpt_lsn = EXCLUDED.ckpt_lsn, body = EXCLUDED.body,
                                       live = EXCLUDED.live"
                    ),
                    &[&types, &ids, &bodies, &(lsn as i64), &live],
                )
                .map_err(io)?;
            }
            if !d_types.is_empty() {
                tx.execute(
                    &format!(
                        "DELETE FROM {t_entities} e USING UNNEST($1::text[], $2::text[]) AS d(ty, id)
                         WHERE e.entity_type = d.ty AND e.entity_id = d.id"
                    ),
                    &[&d_types, &d_ids],
                )
                .map_err(io)?;
            }
            tx.execute(&format!("DELETE FROM {t_log} WHERE lsn <= $1"), &[&prev])
                .map_err(io)?;
            tx.commit().map_err(io)?;
            s.records_since_checkpoint = 0;
            s.bytes_since_checkpoint = 0;
            s.checkpoint_bytes += (body.len() + bodies.iter().map(Vec::len).sum::<usize>()) as u64;
            Ok(())
        })
    }

    /// Bytes written by checkpoints through this handle (images and rows).
    pub fn checkpoint_bytes(&self) -> u64 {
        self.checkpoint_bytes
    }
}

impl Leadership for PgStore {
    fn acquire(&mut self, node: &str, addr: &str, ttl_ms: u64) -> Result<Leader, StoreError> {
        let ttl = ttl_ms as f64;
        self.run(|s| {
            let t = s.t_leader.clone();
            let c = s.client()?;
            let sql = format!(
                "INSERT INTO {t} (id, node, addr, expires_at)
                 VALUES (1, $1, $2, clock_timestamp() + $3 * interval '1 millisecond')
                 ON CONFLICT (id) DO UPDATE
                   SET node = EXCLUDED.node, addr = EXCLUDED.addr, expires_at = EXCLUDED.expires_at,
                       term = CASE WHEN {t}.node = EXCLUDED.node THEN {t}.term ELSE {t}.term + 1 END
                   WHERE {t}.node = EXCLUDED.node OR {t}.expires_at < clock_timestamp()"
            );
            c.execute(&sql, &[&node, &addr, &ttl]).map_err(io)?;
            let row = c
                .query_one(&format!("SELECT node, addr, term FROM {t} WHERE id = 1"), &[])
                .map_err(io)?;
            Ok(Leader {
                node: row.get(0),
                addr: row.get(1),
                term: row.get::<_, i64>(2) as u64,
            })
        })
    }

    fn release(&mut self, node: &str) -> Result<(), StoreError> {
        self.run(|s| {
            let t = s.t_leader.clone();
            let c = s.client()?;
            c.execute(
                &format!("UPDATE {t} SET expires_at = clock_timestamp() - interval '1 second' WHERE node = $1"),
                &[&node],
            )
            .map_err(io)?;
            Ok(())
        })
    }
}
