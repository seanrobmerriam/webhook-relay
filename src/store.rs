//! SQLite storage. One connection behind a mutex serialises writes; every
//! call runs on the blocking thread pool so the async runtime never waits on
//! disk.

use std::path::Path;
use std::sync::{Arc, Mutex};

use rusqlite::{Connection, OptionalExtension, Row, params};

use crate::ids::new_id;
use crate::signing::generate_secret;

const SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS endpoints (
    id          TEXT PRIMARY KEY,
    url         TEXT NOT NULL,
    description TEXT,
    event_types TEXT,            -- JSON array, NULL means every type
    secret      TEXT NOT NULL,
    created_at  INTEGER NOT NULL,
    deleted_at  INTEGER
);

CREATE TABLE IF NOT EXISTS events (
    id         TEXT PRIMARY KEY,
    type       TEXT NOT NULL,
    data       TEXT NOT NULL,     -- JSON object
    created_at INTEGER NOT NULL,
    idempotency_key TEXT UNIQUE,
    request_hash    TEXT          -- SHA-256 of type and data, to spot key reuse
);

CREATE TABLE IF NOT EXISTS deliveries (
    id               TEXT PRIMARY KEY,
    event_id         TEXT NOT NULL REFERENCES events(id),
    endpoint_id      TEXT NOT NULL REFERENCES endpoints(id),
    status           TEXT NOT NULL CHECK (status IN ('pending', 'in_flight', 'succeeded', 'failed')),
    attempt_count    INTEGER NOT NULL DEFAULT 0,
    cycle_start      INTEGER NOT NULL DEFAULT 0, -- attempt_count when the current retry cycle began
    next_attempt_at  INTEGER,
    locked_until     INTEGER,
    last_status_code INTEGER,
    last_error       TEXT,
    created_at       INTEGER NOT NULL,
    updated_at       INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS deliveries_due ON deliveries (status, next_attempt_at);
CREATE INDEX IF NOT EXISTS deliveries_endpoint ON deliveries (endpoint_id, status);

CREATE TABLE IF NOT EXISTS attempts (
    delivery_id   TEXT NOT NULL REFERENCES deliveries(id),
    number        INTEGER NOT NULL,
    started_at    INTEGER NOT NULL,
    duration_ms   INTEGER NOT NULL,
    status_code   INTEGER,
    error         TEXT,
    response_body TEXT,
    PRIMARY KEY (delivery_id, number)
);
"#;

#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error(transparent)]
    Sqlite(#[from] rusqlite::Error),
    #[error("stored JSON is corrupt: {0}")]
    Json(#[from] serde_json::Error),
    #[error("storage task failed: {0}")]
    Join(#[from] tokio::task::JoinError),
}

pub type Result<T> = std::result::Result<T, StoreError>;

#[derive(Debug, Clone)]
pub struct Endpoint {
    pub id: String,
    pub url: String,
    pub description: Option<String>,
    pub event_types: Option<Vec<String>>,
    pub secret: String,
    pub created_at: i64,
}

impl Endpoint {
    fn subscribes_to(&self, event_type: &str) -> bool {
        self.event_types
            .as_ref()
            .is_none_or(|types| types.iter().any(|t| t == event_type))
    }
}

#[derive(Debug, Clone)]
pub struct NewEndpoint {
    pub url: String,
    pub description: Option<String>,
    pub event_types: Option<Vec<String>>,
}

#[derive(Debug, Clone)]
pub struct Event {
    pub id: String,
    pub event_type: String,
    pub data: serde_json::Value,
    pub created_at: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeliveryStatus {
    Pending,
    InFlight,
    Succeeded,
    Failed,
}

impl DeliveryStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::InFlight => "in_flight",
            Self::Succeeded => "succeeded",
            Self::Failed => "failed",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "pending" => Some(Self::Pending),
            "in_flight" => Some(Self::InFlight),
            "succeeded" => Some(Self::Succeeded),
            "failed" => Some(Self::Failed),
            _ => None,
        }
    }
}

#[derive(Debug, Clone)]
pub struct Delivery {
    pub id: String,
    pub event_id: String,
    pub endpoint_id: String,
    pub status: DeliveryStatus,
    pub attempt_count: i64,
    pub next_attempt_at: Option<i64>,
    pub last_status_code: Option<u16>,
    pub last_error: Option<String>,
    pub created_at: i64,
    pub updated_at: i64,
}

#[derive(Debug, Clone)]
pub struct Attempt {
    pub number: i64,
    pub started_at: i64,
    pub duration_ms: i64,
    pub status_code: Option<u16>,
    pub error: Option<String>,
    pub response_body: Option<String>,
}

#[derive(Debug, Clone, Default)]
pub struct DeliveryFilter {
    pub status: Option<DeliveryStatus>,
    pub endpoint_id: Option<String>,
    pub event_id: Option<String>,
    pub limit: i64,
}

/// Everything the worker needs to make one attempt.
#[derive(Debug, Clone)]
pub struct Job {
    pub delivery_id: String,
    /// Attempt number over the delivery's whole life.
    pub attempt_number: i64,
    /// Attempt number within the current retry cycle; a replay starts a new cycle.
    pub cycle_attempt: i64,
    pub url: String,
    pub secret: String,
    pub event: Event,
}

/// The result of [`Store::create_event`].
#[derive(Debug, Clone)]
pub enum CreatedEvent {
    Created(Event, Vec<Delivery>),
    /// The idempotency key was used before with the same body.
    Existing(Event, Vec<Delivery>),
    /// The idempotency key was used before with a different body.
    KeyConflict,
}

/// The result of [`Store::replay_delivery`].
#[derive(Debug, Clone)]
pub enum Replay {
    Replayed(Delivery),
    NotFound,
    NotFailed(DeliveryStatus),
    EndpointDeleted,
}

/// What to do with a delivery after an attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Next {
    Succeeded,
    RetryAt(i64),
    Failed,
}

#[derive(Clone)]
pub struct Store {
    conn: Arc<Mutex<Connection>>,
}

impl Store {
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let conn = Connection::open(path)?;
        conn.pragma_update(None, "journal_mode", "WAL")?;
        Self::init(conn)
    }

    pub fn in_memory() -> Result<Self> {
        Self::init(Connection::open_in_memory()?)
    }

    fn init(conn: Connection) -> Result<Self> {
        conn.pragma_update(None, "foreign_keys", "ON")?;
        conn.pragma_update(None, "busy_timeout", 5000)?;
        conn.execute_batch(SCHEMA)?;
        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
        })
    }

    /// Runs `f` with the connection on the blocking pool.
    async fn call<T, F>(&self, f: F) -> Result<T>
    where
        T: Send + 'static,
        F: FnOnce(&mut Connection) -> Result<T> + Send + 'static,
    {
        let conn = Arc::clone(&self.conn);
        tokio::task::spawn_blocking(move || {
            let mut guard = conn.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            f(&mut guard)
        })
        .await?
    }

    pub async fn create_endpoint(&self, new: NewEndpoint, now: i64) -> Result<Endpoint> {
        self.call(move |conn| {
            let endpoint = Endpoint {
                id: new_id("ep"),
                url: new.url,
                description: new.description,
                event_types: new.event_types,
                secret: generate_secret(),
                created_at: now,
            };
            let types = endpoint
                .event_types
                .as_ref()
                .map(serde_json::to_string)
                .transpose()?;
            conn.execute(
                "INSERT INTO endpoints (id, url, description, event_types, secret, created_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                params![
                    endpoint.id,
                    endpoint.url,
                    endpoint.description,
                    types,
                    endpoint.secret,
                    endpoint.created_at
                ],
            )?;
            Ok(endpoint)
        })
        .await
    }

    pub async fn list_endpoints(&self) -> Result<Vec<Endpoint>> {
        self.call(|conn| {
            let mut stmt = conn.prepare(
                "SELECT id, url, description, event_types, secret, created_at
                 FROM endpoints WHERE deleted_at IS NULL
                 ORDER BY created_at DESC, rowid DESC",
            )?;
            let rows = stmt.query_map([], endpoint_row)?;
            rows.map(|r| r?.into_endpoint()).collect()
        })
        .await
    }

    pub async fn get_endpoint(&self, id: String) -> Result<Option<Endpoint>> {
        self.call(move |conn| {
            conn.query_row(
                "SELECT id, url, description, event_types, secret, created_at
                 FROM endpoints WHERE id = ?1 AND deleted_at IS NULL",
                [id],
                endpoint_row,
            )
            .optional()?
            .map(RawEndpoint::into_endpoint)
            .transpose()
        })
        .await
    }

    /// Soft-deletes an endpoint and fails its pending deliveries. Returns
    /// false if there was no such endpoint.
    pub async fn delete_endpoint(&self, id: String, now: i64) -> Result<bool> {
        self.call(move |conn| {
            let tx = conn.transaction()?;
            let changed = tx.execute(
                "UPDATE endpoints SET deleted_at = ?2 WHERE id = ?1 AND deleted_at IS NULL",
                params![id, now],
            )?;
            if changed == 0 {
                return Ok(false);
            }
            tx.execute(
                "UPDATE deliveries
                 SET status = 'failed', last_error = 'endpoint deleted',
                     next_attempt_at = NULL, updated_at = ?2
                 WHERE endpoint_id = ?1 AND status = 'pending'",
                params![id, now],
            )?;
            tx.commit()?;
            Ok(true)
        })
        .await
    }

    /// Stores an event and creates one pending delivery for every live
    /// endpoint subscribed to its type, all in one transaction.
    ///
    /// With an idempotency key, a second call with the same key and the same
    /// body returns the first event instead of creating another; the same key
    /// with a different body is a conflict.
    pub async fn create_event(
        &self,
        event_type: String,
        data: serde_json::Value,
        idempotency_key: Option<String>,
        now: i64,
    ) -> Result<CreatedEvent> {
        self.call(move |conn| {
            let tx = conn.transaction()?;
            let request_hash = idempotency_key
                .as_ref()
                .map(|_| request_hash(&event_type, &data))
                .transpose()?;
            if let Some(key) = &idempotency_key {
                let existing: Option<(String, Option<String>)> = tx
                    .query_row(
                        "SELECT id, request_hash FROM events WHERE idempotency_key = ?1",
                        [key],
                        |row| Ok((row.get(0)?, row.get(1)?)),
                    )
                    .optional()?;
                if let Some((id, hash)) = existing {
                    if hash != request_hash {
                        return Ok(CreatedEvent::KeyConflict);
                    }
                    let (event, deliveries) =
                        load_event(&tx, &id)?.expect("event exists for its idempotency key");
                    return Ok(CreatedEvent::Existing(event, deliveries));
                }
            }
            let event = Event {
                id: new_id("evt"),
                event_type,
                data,
                created_at: now,
            };
            tx.execute(
                "INSERT INTO events (id, type, data, created_at, idempotency_key, request_hash)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                params![
                    event.id,
                    event.event_type,
                    serde_json::to_string(&event.data)?,
                    event.created_at,
                    idempotency_key,
                    request_hash
                ],
            )?;

            let endpoints = {
                let mut stmt = tx.prepare(
                    "SELECT id, url, description, event_types, secret, created_at
                     FROM endpoints WHERE deleted_at IS NULL ORDER BY created_at, rowid",
                )?;
                let rows = stmt.query_map([], endpoint_row)?;
                rows.map(|r| r?.into_endpoint())
                    .collect::<Result<Vec<_>>>()?
            };

            let mut deliveries = Vec::new();
            for endpoint in endpoints
                .iter()
                .filter(|e| e.subscribes_to(&event.event_type))
            {
                let delivery = Delivery {
                    id: new_id("dlv"),
                    event_id: event.id.clone(),
                    endpoint_id: endpoint.id.clone(),
                    status: DeliveryStatus::Pending,
                    attempt_count: 0,
                    next_attempt_at: Some(now),
                    last_status_code: None,
                    last_error: None,
                    created_at: now,
                    updated_at: now,
                };
                tx.execute(
                    "INSERT INTO deliveries
                        (id, event_id, endpoint_id, status, next_attempt_at, created_at, updated_at)
                     VALUES (?1, ?2, ?3, 'pending', ?4, ?4, ?4)",
                    params![delivery.id, delivery.event_id, delivery.endpoint_id, now],
                )?;
                deliveries.push(delivery);
            }
            tx.commit()?;
            Ok(CreatedEvent::Created(event, deliveries))
        })
        .await
    }

    pub async fn get_event(&self, id: String) -> Result<Option<(Event, Vec<Delivery>)>> {
        self.call(move |conn| load_event(conn, &id)).await
    }

    pub async fn list_deliveries(&self, filter: DeliveryFilter) -> Result<Vec<Delivery>> {
        self.call(move |conn| {
            let mut stmt = conn.prepare(&format!(
                "SELECT {DELIVERY_COLUMNS} FROM deliveries
                 WHERE (?1 IS NULL OR status = ?1)
                   AND (?2 IS NULL OR endpoint_id = ?2)
                   AND (?3 IS NULL OR event_id = ?3)
                 ORDER BY created_at DESC, rowid DESC
                 LIMIT ?4"
            ))?;
            let rows = stmt.query_map(
                params![
                    filter.status.map(DeliveryStatus::as_str),
                    filter.endpoint_id,
                    filter.event_id,
                    filter.limit
                ],
                delivery_row,
            )?;
            Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
        })
        .await
    }

    pub async fn get_delivery(&self, id: String) -> Result<Option<(Delivery, Vec<Attempt>)>> {
        self.call(move |conn| {
            let Some(delivery) = conn
                .query_row(
                    &format!("SELECT {DELIVERY_COLUMNS} FROM deliveries WHERE id = ?1"),
                    [&id],
                    delivery_row,
                )
                .optional()?
            else {
                return Ok(None);
            };
            let mut stmt = conn.prepare(
                "SELECT number, started_at, duration_ms, status_code, error, response_body
                 FROM attempts WHERE delivery_id = ?1 ORDER BY number",
            )?;
            let attempts = stmt
                .query_map([&id], |row| {
                    Ok(Attempt {
                        number: row.get(0)?,
                        started_at: row.get(1)?,
                        duration_ms: row.get(2)?,
                        status_code: row.get(3)?,
                        error: row.get(4)?,
                        response_body: row.get(5)?,
                    })
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(Some((delivery, attempts)))
        })
        .await
    }

    /// Sends a failed delivery again, starting a fresh retry cycle.
    pub async fn replay_delivery(&self, id: String, now: i64) -> Result<Replay> {
        self.call(move |conn| {
            let tx = conn.transaction()?;
            let found: Option<(String, bool)> = tx
                .query_row(
                    "SELECT d.status, p.deleted_at IS NOT NULL FROM deliveries d
                     JOIN endpoints p ON p.id = d.endpoint_id WHERE d.id = ?1",
                    [&id],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .optional()?;
            let result = match found {
                None => Replay::NotFound,
                Some((_, true)) => Replay::EndpointDeleted,
                Some((status, false)) if status != "failed" => Replay::NotFailed(
                    DeliveryStatus::parse(&status).unwrap_or(DeliveryStatus::Pending),
                ),
                Some(_) => {
                    tx.execute(
                        "UPDATE deliveries
                         SET status = 'pending', next_attempt_at = ?2, cycle_start = attempt_count,
                             updated_at = ?2
                         WHERE id = ?1",
                        params![id, now],
                    )?;
                    let delivery = tx.query_row(
                        &format!("SELECT {DELIVERY_COLUMNS} FROM deliveries WHERE id = ?1"),
                        [&id],
                        delivery_row,
                    )?;
                    Replay::Replayed(delivery)
                }
            };
            tx.commit()?;
            Ok(result)
        })
        .await
    }

    /// Replays every failed delivery for an endpoint, optionally only those
    /// created at or after `since`. Returns `None` if the endpoint does not
    /// exist or was deleted.
    pub async fn replay_endpoint(
        &self,
        endpoint_id: String,
        since: Option<i64>,
        now: i64,
    ) -> Result<Option<usize>> {
        self.call(move |conn| {
            let tx = conn.transaction()?;
            let live: bool = tx
                .query_row(
                    "SELECT 1 FROM endpoints WHERE id = ?1 AND deleted_at IS NULL",
                    [&endpoint_id],
                    |_| Ok(true),
                )
                .optional()?
                .unwrap_or(false);
            if !live {
                return Ok(None);
            }
            let replayed = tx.execute(
                "UPDATE deliveries
                 SET status = 'pending', next_attempt_at = ?3, cycle_start = attempt_count,
                     updated_at = ?3
                 WHERE endpoint_id = ?1 AND status = 'failed' AND created_at >= ?2",
                params![endpoint_id, since.unwrap_or(i64::MIN), now],
            )?;
            tx.commit()?;
            Ok(Some(replayed))
        })
        .await
    }

    /// Claims up to `limit` deliveries that are due: pending ones whose next
    /// attempt time has come, and in-flight ones whose lease ran out because a
    /// worker died mid-attempt. Claimed deliveries move to `in_flight` with a
    /// lease of `lease_ms`.
    pub async fn claim_due(&self, now: i64, lease_ms: i64, limit: i64) -> Result<Vec<Job>> {
        self.call(move |conn| {
            let tx = conn.transaction()?;
            let jobs = {
                let mut stmt = tx.prepare(
                    "SELECT d.id, d.attempt_count, d.cycle_start, p.url, p.secret,
                            e.id, e.type, e.data, e.created_at
                     FROM deliveries d
                     JOIN endpoints p ON p.id = d.endpoint_id
                     JOIN events e ON e.id = d.event_id
                     WHERE p.deleted_at IS NULL
                       AND ((d.status = 'pending' AND d.next_attempt_at <= ?1)
                         OR (d.status = 'in_flight' AND d.locked_until <= ?1))
                     ORDER BY d.next_attempt_at, d.rowid
                     LIMIT ?2",
                )?;
                let rows = stmt.query_map(params![now, limit], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        (row.get::<_, i64>(1)?, row.get::<_, i64>(2)?),
                        row.get::<_, String>(3)?,
                        row.get::<_, String>(4)?,
                        RawEvent {
                            id: row.get(5)?,
                            event_type: row.get(6)?,
                            data: row.get(7)?,
                            created_at: row.get(8)?,
                        },
                    ))
                })?;
                let mut jobs = Vec::new();
                for row in rows {
                    let (delivery_id, (attempt_count, cycle_start), url, secret, event) = row?;
                    jobs.push(Job {
                        delivery_id,
                        attempt_number: attempt_count + 1,
                        cycle_attempt: attempt_count + 1 - cycle_start,
                        url,
                        secret,
                        event: event.into_event()?,
                    });
                }
                jobs
            };
            for job in &jobs {
                tx.execute(
                    "UPDATE deliveries SET status = 'in_flight', locked_until = ?2, updated_at = ?3
                     WHERE id = ?1",
                    params![job.delivery_id, now + lease_ms, now],
                )?;
            }
            tx.commit()?;
            Ok(jobs)
        })
        .await
    }

    /// Records the result of one attempt and moves the delivery on.
    pub async fn record_attempt(
        &self,
        delivery_id: String,
        attempt: Attempt,
        next: Next,
        now: i64,
    ) -> Result<()> {
        self.call(move |conn| {
            let tx = conn.transaction()?;
            tx.execute(
                "INSERT OR REPLACE INTO attempts
                    (delivery_id, number, started_at, duration_ms, status_code, error, response_body)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                params![
                    delivery_id,
                    attempt.number,
                    attempt.started_at,
                    attempt.duration_ms,
                    attempt.status_code,
                    attempt.error,
                    attempt.response_body
                ],
            )?;
            // An endpoint deleted while this attempt was in flight gets no
            // more retries.
            let endpoint_deleted: bool = tx.query_row(
                "SELECT p.deleted_at IS NOT NULL FROM deliveries d
                 JOIN endpoints p ON p.id = d.endpoint_id WHERE d.id = ?1",
                [&delivery_id],
                |row| row.get(0),
            )?;
            let mut error = attempt.error.clone();
            let (status, next_attempt_at) = match next {
                Next::Succeeded => ("succeeded", None),
                Next::RetryAt(_) if endpoint_deleted => {
                    error = Some("endpoint deleted".into());
                    ("failed", None)
                }
                Next::RetryAt(at) => ("pending", Some(at)),
                Next::Failed => ("failed", None),
            };
            tx.execute(
                "UPDATE deliveries
                 SET status = ?2, next_attempt_at = ?3, locked_until = NULL,
                     attempt_count = ?4, last_status_code = ?5, last_error = ?6, updated_at = ?7
                 WHERE id = ?1 AND status = 'in_flight'",
                params![
                    delivery_id,
                    status,
                    next_attempt_at,
                    attempt.number,
                    attempt.status_code,
                    error,
                    now
                ],
            )?;
            tx.commit()?;
            Ok(())
        })
        .await
    }
}

const DELIVERY_COLUMNS: &str = "id, event_id, endpoint_id, status, attempt_count, next_attempt_at, \
     last_status_code, last_error, created_at, updated_at";

fn delivery_row(row: &Row<'_>) -> rusqlite::Result<Delivery> {
    let status: String = row.get(3)?;
    Ok(Delivery {
        id: row.get(0)?,
        event_id: row.get(1)?,
        endpoint_id: row.get(2)?,
        status: DeliveryStatus::parse(&status).ok_or_else(|| {
            rusqlite::Error::FromSqlConversionFailure(
                3,
                rusqlite::types::Type::Text,
                format!("unknown delivery status {status}").into(),
            )
        })?,
        attempt_count: row.get(4)?,
        next_attempt_at: row.get(5)?,
        last_status_code: row.get(6)?,
        last_error: row.get(7)?,
        created_at: row.get(8)?,
        updated_at: row.get(9)?,
    })
}

struct RawEndpoint {
    id: String,
    url: String,
    description: Option<String>,
    event_types: Option<String>,
    secret: String,
    created_at: i64,
}

impl RawEndpoint {
    fn into_endpoint(self) -> Result<Endpoint> {
        Ok(Endpoint {
            id: self.id,
            url: self.url,
            description: self.description,
            event_types: self
                .event_types
                .map(|s| serde_json::from_str(&s))
                .transpose()?,
            secret: self.secret,
            created_at: self.created_at,
        })
    }
}

fn endpoint_row(row: &Row<'_>) -> rusqlite::Result<RawEndpoint> {
    Ok(RawEndpoint {
        id: row.get(0)?,
        url: row.get(1)?,
        description: row.get(2)?,
        event_types: row.get(3)?,
        secret: row.get(4)?,
        created_at: row.get(5)?,
    })
}

struct RawEvent {
    id: String,
    event_type: String,
    data: String,
    created_at: i64,
}

impl RawEvent {
    fn into_event(self) -> Result<Event> {
        Ok(Event {
            id: self.id,
            event_type: self.event_type,
            data: serde_json::from_str(&self.data)?,
            created_at: self.created_at,
        })
    }
}

fn event_row(row: &Row<'_>) -> rusqlite::Result<RawEvent> {
    Ok(RawEvent {
        id: row.get(0)?,
        event_type: row.get(1)?,
        data: row.get(2)?,
        created_at: row.get(3)?,
    })
}

fn load_event(conn: &Connection, id: &str) -> Result<Option<(Event, Vec<Delivery>)>> {
    let Some(event) = conn
        .query_row(
            "SELECT id, type, data, created_at FROM events WHERE id = ?1",
            [id],
            event_row,
        )
        .optional()?
    else {
        return Ok(None);
    };
    let event = event.into_event()?;
    let mut stmt = conn.prepare(&format!(
        "SELECT {DELIVERY_COLUMNS} FROM deliveries WHERE event_id = ?1 ORDER BY created_at, rowid"
    ))?;
    let deliveries = stmt
        .query_map([id], delivery_row)?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(Some((event, deliveries)))
}

/// Hex SHA-256 of the request's type and data. serde_json keeps object keys
/// sorted, so the same JSON always hashes the same way.
fn request_hash(event_type: &str, data: &serde_json::Value) -> Result<String> {
    use sha2::{Digest, Sha256};
    let canonical = serde_json::to_vec(&serde_json::json!({ "type": event_type, "data": data }))?;
    let digest = Sha256::digest(&canonical);
    Ok(digest.iter().map(|b| format!("{b:02x}")).collect())
}
