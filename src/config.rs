//! Settings read from the environment, with the defaults from docs/API.md.

use std::time::Duration;

use crate::retry::RetryPolicy;

#[derive(Debug, Clone)]
pub struct Config {
    pub bind_addr: String,
    pub database_path: String,
    pub worker: WorkerConfig,
}

#[derive(Debug, Clone)]
pub struct WorkerConfig {
    /// Most deliveries claimed and sent at once.
    pub batch_size: i64,
    /// How long one HTTP attempt may take.
    pub request_timeout: Duration,
    /// How often the worker looks for due deliveries when it is idle.
    pub poll_interval: Duration,
    pub retry: RetryPolicy,
}

impl WorkerConfig {
    /// A claimed delivery is reclaimable after this long. It covers the
    /// request timeout with room to spare, so a live attempt is never
    /// reclaimed while it is still running.
    pub fn lease_ms(&self) -> i64 {
        i64::try_from(self.request_timeout.as_millis() * 2 + 5_000).unwrap_or(i64::MAX)
    }
}

impl Default for WorkerConfig {
    fn default() -> Self {
        Self {
            batch_size: 16,
            request_timeout: Duration::from_millis(10_000),
            poll_interval: Duration::from_millis(500),
            retry: RetryPolicy::default(),
        }
    }
}

impl Config {
    pub fn from_env() -> Result<Self, String> {
        let defaults = WorkerConfig::default();
        Ok(Self {
            bind_addr: var("BIND_ADDR").unwrap_or_else(|| "0.0.0.0:8080".into()),
            database_path: var("DATABASE_PATH").unwrap_or_else(|| "webhook-relay.db".into()),
            worker: WorkerConfig {
                batch_size: num("RELAY_BATCH_SIZE", defaults.batch_size)?,
                request_timeout: millis("RELAY_REQUEST_TIMEOUT_MS", defaults.request_timeout)?,
                poll_interval: millis("RELAY_POLL_INTERVAL_MS", defaults.poll_interval)?,
                retry: RetryPolicy {
                    max_attempts: num("RELAY_MAX_ATTEMPTS", defaults.retry.max_attempts)?,
                    base_delay_ms: num("RELAY_BASE_DELAY_MS", defaults.retry.base_delay_ms)?,
                    max_delay_ms: num("RELAY_MAX_DELAY_MS", defaults.retry.max_delay_ms)?,
                },
            },
        })
    }
}

fn var(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|v| !v.is_empty())
}

fn num(name: &str, default: i64) -> Result<i64, String> {
    match var(name) {
        None => Ok(default),
        Some(v) => match v.parse::<i64>() {
            Ok(n) if n > 0 => Ok(n),
            _ => Err(format!("{name} must be a positive integer, got {v:?}")),
        },
    }
}

fn millis(name: &str, default: Duration) -> Result<Duration, String> {
    let default_ms = i64::try_from(default.as_millis()).unwrap_or(i64::MAX);
    num(name, default_ms).map(|ms| Duration::from_millis(ms.unsigned_abs()))
}
