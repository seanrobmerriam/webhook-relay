//! Webhook relay: takes in events, signs them and delivers them to
//! subscriber endpoints with retries and replay. See `docs/API.md`.

use axum::{Json, Router, routing::get};
use serde_json::{Value, json};

/// Builds the HTTP router.
pub fn app() -> Router {
    Router::new().route("/healthz", get(healthz))
}

async fn healthz() -> Json<Value> {
    Json(json!({ "status": "ok" }))
}
