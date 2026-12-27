//! A webhook receiver for demos. It verifies Standard Webhooks signatures and
//! can be told to fail, so you can watch the relay retry and replay.
//!
//! Hooks are served at `/hooks/{name}`. Configure one with
//! `PUT /config/{name}` and a body like
//! `{"secret": "whsec_...", "mode": "flaky"}`:
//!
//! - `ok`: answer 200
//! - `flaky`: answer 503 to the first two requests for each `webhook-id`
//! - `down`: answer 500 to everything
//!
//! `GET /received` lists what arrived and whether each signature checked out.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use axum::body::Bytes;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::routing::{get, post, put};
use axum::{Json, Router};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use webhook_relay::signing;

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
enum Mode {
    #[default]
    Ok,
    Flaky,
    Down,
}

#[derive(Clone, Debug, Deserialize)]
struct HookConfig {
    secret: Option<String>,
    #[serde(default)]
    mode: Mode,
}

#[derive(Clone, Debug, Serialize)]
struct Seen {
    hook: String,
    webhook_id: Option<String>,
    event_type: Option<String>,
    verified: bool,
    answered: u16,
}

#[derive(Default)]
struct Receiver {
    hooks: Mutex<HashMap<String, HookConfig>>,
    tries: Mutex<HashMap<(String, String), u32>>,
    seen: Mutex<Vec<Seen>>,
}

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let addr = std::env::var("DEMO_RECEIVER_ADDR").unwrap_or_else(|_| "0.0.0.0:9090".into());
    let state = Arc::new(Receiver::default());
    let app = Router::new()
        .route(
            "/healthz",
            get(|| async { Json(json!({ "status": "ok" })) }),
        )
        .route("/config/{name}", put(configure))
        .route("/hooks/{name}", post(hook))
        .route("/received", get(received))
        .with_state(state);
    let listener = tokio::net::TcpListener::bind(&addr).await?;
    println!("demo-receiver listening on {addr}");
    axum::serve(listener, app).await
}

async fn configure(
    State(state): State<Arc<Receiver>>,
    Path(name): Path<String>,
    Json(config): Json<HookConfig>,
) -> StatusCode {
    state.hooks.lock().unwrap().insert(name, config);
    StatusCode::NO_CONTENT
}

async fn received(State(state): State<Arc<Receiver>>) -> Json<Value> {
    Json(json!({ "data": *state.seen.lock().unwrap() }))
}

async fn hook(
    State(state): State<Arc<Receiver>>,
    Path(name): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> (StatusCode, HeaderMap, &'static str) {
    let config = state.hooks.lock().unwrap().get(&name).cloned();
    let header = |h: &str| {
        headers
            .get(h)
            .and_then(|v| v.to_str().ok())
            .map(str::to_string)
    };
    let webhook_id = header("webhook-id");

    let verified = match (
        &config,
        &webhook_id,
        header("webhook-timestamp"),
        header("webhook-signature"),
    ) {
        (
            Some(HookConfig {
                secret: Some(secret),
                ..
            }),
            Some(id),
            Some(ts),
            Some(sig),
        ) => {
            let now = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_secs();
            ts.parse::<i64>().is_ok_and(|ts| {
                signing::verify(
                    secret,
                    id,
                    ts,
                    &body,
                    &sig,
                    i64::try_from(now).unwrap_or(i64::MAX),
                    signing::DEFAULT_TOLERANCE_SECS,
                )
                .is_ok()
            })
        }
        _ => false,
    };

    let mode = config.map(|c| c.mode).unwrap_or_default();
    let try_number = {
        let mut tries = state.tries.lock().unwrap();
        let n = tries
            .entry((name.clone(), webhook_id.clone().unwrap_or_default()))
            .or_insert(0);
        *n += 1;
        *n
    };
    let mut out = HeaderMap::new();
    let (status, text) = if !verified {
        (StatusCode::UNAUTHORIZED, "bad signature")
    } else {
        match mode {
            Mode::Ok => (StatusCode::OK, "thanks"),
            Mode::Flaky if try_number <= 2 => {
                out.insert("retry-after", "1".parse().unwrap());
                (StatusCode::SERVICE_UNAVAILABLE, "warming up, try again")
            }
            Mode::Flaky => (StatusCode::OK, "thanks, finally"),
            Mode::Down => (StatusCode::INTERNAL_SERVER_ERROR, "down for maintenance"),
        }
    };

    let event_type = serde_json::from_slice::<Value>(&body)
        .ok()
        .and_then(|v| v["type"].as_str().map(str::to_string));
    println!(
        "{name}: {} {} -> {} (signature {})",
        webhook_id.as_deref().unwrap_or("-"),
        event_type.as_deref().unwrap_or("-"),
        status.as_u16(),
        if verified { "ok" } else { "BAD" }
    );
    state.seen.lock().unwrap().push(Seen {
        hook: name,
        webhook_id,
        event_type,
        verified,
        answered: status.as_u16(),
    });
    (status, out, text)
}
