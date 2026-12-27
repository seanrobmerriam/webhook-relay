mod common;

use axum::http::StatusCode;
use common::Relay;

#[tokio::test]
async fn healthz_reports_ok() {
    let relay = Relay::new();
    let (status, json) = relay.get("/healthz").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(json, serde_json::json!({ "status": "ok" }));
}
