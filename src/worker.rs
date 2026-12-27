//! The delivery worker: claims due deliveries, sends signed requests and
//! records what happened.

use std::sync::Arc;
use std::time::{Duration, Instant};

use reqwest::header::{CONTENT_TYPE, HeaderMap, HeaderValue, USER_AGENT};
use serde_json::json;
use tokio::sync::Notify;
use tokio::task::JoinSet;

use crate::clock::Clock;
use crate::config::WorkerConfig;
use crate::signing;
use crate::store::{Attempt, Job, Next, Store, StoreError};
use crate::timefmt::to_rfc3339;

/// How much of a receiver's response body is kept for debugging.
pub const MAX_RESPONSE_BODY_BYTES: usize = 1024;

/// What one HTTP attempt produced.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Outcome {
    /// The receiver answered with this status.
    Response { status: u16, body: String },
    /// No response: timeout, refused connection, DNS failure and so on.
    Error(String),
}

#[derive(Clone)]
pub struct Worker {
    store: Store,
    clock: Arc<dyn Clock>,
    client: reqwest::Client,
    config: WorkerConfig,
}

impl Worker {
    pub fn new(
        store: Store,
        clock: Arc<dyn Clock>,
        client: reqwest::Client,
        config: WorkerConfig,
    ) -> Self {
        Self {
            store,
            clock,
            client,
            config,
        }
    }

    /// The HTTP client used in production: honours the request timeout and
    /// never follows redirects, since a signed request should go only where
    /// the endpoint says.
    pub fn default_client(config: &WorkerConfig) -> reqwest::Result<reqwest::Client> {
        reqwest::Client::builder()
            .timeout(config.request_timeout)
            .redirect(reqwest::redirect::Policy::none())
            .build()
    }

    /// Claims one batch of due deliveries, sends them concurrently and
    /// records the results. Returns how many deliveries were attempted.
    pub async fn run_once(&self) -> Result<usize, StoreError> {
        let now = self.clock.now_ms();
        let jobs = self
            .store
            .claim_due(now, self.config.lease_ms(), self.config.batch_size)
            .await?;
        let count = jobs.len();

        let mut set = JoinSet::new();
        for job in jobs {
            let worker = self.clone();
            set.spawn(async move { worker.attempt(job).await });
        }
        while let Some(result) = set.join_next().await {
            match result {
                Ok(Ok(())) => {}
                Ok(Err(err)) => return Err(err),
                Err(join_err) => tracing::error!(error = %join_err, "delivery task panicked"),
            }
        }
        Ok(count)
    }

    /// Runs forever: works through due deliveries, then sleeps until the
    /// poll interval passes or new deliveries arrive.
    pub async fn run(self, wake: Arc<Notify>) {
        loop {
            match self.run_once().await {
                Ok(n) if n as i64 >= self.config.batch_size => continue,
                Ok(_) => {}
                Err(err) => tracing::error!(error = %err, "worker pass failed"),
            }
            tokio::select! {
                () = tokio::time::sleep(self.config.poll_interval) => {}
                () = wake.notified() => {}
            }
        }
    }

    async fn attempt(&self, job: Job) -> Result<(), StoreError> {
        let started_at = self.clock.now_ms();
        let clock_start = Instant::now();
        let outcome = self.send(&job, started_at).await;
        let duration_ms = i64::try_from(clock_start.elapsed().as_millis()).unwrap_or(i64::MAX);

        let next = decide(&outcome);
        let attempt = match outcome {
            Outcome::Response { status, body } => Attempt {
                number: job.attempt_number,
                started_at,
                duration_ms,
                status_code: Some(status),
                error: (!(200..300).contains(&status)).then(|| format!("HTTP {status}")),
                response_body: Some(body),
            },
            Outcome::Error(error) => Attempt {
                number: job.attempt_number,
                started_at,
                duration_ms,
                status_code: None,
                error: Some(error),
                response_body: None,
            },
        };
        tracing::info!(
            delivery = %job.delivery_id,
            attempt = job.attempt_number,
            status = ?attempt.status_code,
            error = ?attempt.error,
            next = ?next,
            "delivery attempt finished"
        );
        self.store
            .record_attempt(job.delivery_id, attempt, next, self.clock.now_ms())
            .await
    }

    async fn send(&self, job: &Job, now_ms: i64) -> Outcome {
        let body = envelope(job);
        let timestamp = now_ms.div_euclid(1000);
        let signature = match signing::sign(&job.secret, &job.event.id, timestamp, &body) {
            Ok(sig) => sig,
            Err(err) => return Outcome::Error(format!("signing failed: {err}")),
        };

        let mut headers = HeaderMap::new();
        headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
        headers.insert(
            USER_AGENT,
            HeaderValue::from_static(concat!("webhook-relay/", env!("CARGO_PKG_VERSION"))),
        );
        for (name, value) in [
            ("webhook-id", job.event.id.clone()),
            ("webhook-timestamp", timestamp.to_string()),
            ("webhook-signature", signature),
        ] {
            match HeaderValue::from_str(&value) {
                Ok(v) => {
                    headers.insert(name, v);
                }
                Err(_) => return Outcome::Error(format!("invalid {name} header")),
            }
        }

        let request = self.client.post(&job.url).headers(headers).body(body);
        match request.send().await {
            Ok(mut resp) => {
                let status = resp.status().as_u16();
                let body = read_prefix(&mut resp, self.config.request_timeout).await;
                Outcome::Response { status, body }
            }
            Err(err) => Outcome::Error(describe(&err)),
        }
    }
}

/// Decides what happens to a delivery after an attempt.
pub fn decide(outcome: &Outcome) -> Next {
    match outcome {
        Outcome::Response { status, .. } if (200..300).contains(status) => Next::Succeeded,
        _ => Next::Failed,
    }
}

/// The JSON body sent to receivers.
fn envelope(job: &Job) -> Vec<u8> {
    let body = json!({
        "id": job.event.id,
        "type": job.event.event_type,
        "timestamp": to_rfc3339(job.event.created_at),
        "data": job.event.data,
    });
    serde_json::to_vec(&body).expect("JSON values always serialise")
}

/// Reads at most [`MAX_RESPONSE_BODY_BYTES`] of the response, so a huge or
/// endless body cannot tie up the worker.
async fn read_prefix(resp: &mut reqwest::Response, timeout: Duration) -> String {
    let mut buf = Vec::new();
    let read = async {
        while buf.len() < MAX_RESPONSE_BODY_BYTES {
            match resp.chunk().await {
                Ok(Some(chunk)) => buf.extend_from_slice(&chunk),
                _ => break,
            }
        }
    };
    let _ = tokio::time::timeout(timeout, read).await;
    buf.truncate(MAX_RESPONSE_BODY_BYTES);
    String::from_utf8_lossy(&buf).into_owned()
}

fn describe(err: &reqwest::Error) -> String {
    if err.is_timeout() {
        "timed out".into()
    } else if err.is_connect() {
        "connection failed".into()
    } else if err.is_redirect() {
        "redirect not followed".into()
    } else {
        "request failed".into()
    }
}
