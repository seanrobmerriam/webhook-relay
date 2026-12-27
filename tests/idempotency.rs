mod common;

use axum::http::StatusCode;
use common::{Receiver, Relay};
use serde_json::json;

#[tokio::test]
async fn repeating_a_key_with_the_same_body_returns_the_original_event() {
    let relay = Relay::new();
    let receiver = Receiver::start().await;
    relay.endpoint(&receiver.url, None).await;
    let body = json!({ "type": "invoice.paid", "data": { "invoice_id": "inv_1", "amount": 10 } });
    let key = [("idempotency-key", "order-42")];

    let (status, headers, first) = relay
        .request_with_headers("POST", "/v1/events", Some(body.clone()), &key)
        .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    assert!(headers.get("idempotent-replayed").is_none());

    // Same JSON with keys in another order still counts as the same body.
    let reordered =
        json!({ "data": { "amount": 10, "invoice_id": "inv_1" }, "type": "invoice.paid" });
    let (status, headers, second) = relay
        .request_with_headers("POST", "/v1/events", Some(reordered), &key)
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(headers["idempotent-replayed"], "true");
    assert_eq!(second["id"], first["id"]);
    assert_eq!(second["deliveries"], first["deliveries"]);

    assert_eq!(relay.run_worker().await, 1, "only one delivery was created");
    assert_eq!(receiver.received().len(), 1);
}

#[tokio::test]
async fn repeating_a_key_with_a_different_body_is_a_conflict() {
    let relay = Relay::new();
    let key = [("idempotency-key", "order-42")];
    relay
        .request_with_headers(
            "POST",
            "/v1/events",
            Some(json!({ "type": "invoice.paid", "data": { "amount": 10 } })),
            &key,
        )
        .await;

    let (status, _, json) = relay
        .request_with_headers(
            "POST",
            "/v1/events",
            Some(json!({ "type": "invoice.paid", "data": { "amount": 11 } })),
            &key,
        )
        .await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(
        json["detail"],
        "Idempotency-Key was already used with a different request body"
    );
}

#[tokio::test]
async fn different_keys_create_different_events() {
    let relay = Relay::new();
    let body = json!({ "type": "invoice.paid", "data": {} });
    let (_, _, a) = relay
        .request_with_headers(
            "POST",
            "/v1/events",
            Some(body.clone()),
            &[("idempotency-key", "a")],
        )
        .await;
    let (_, _, b) = relay
        .request_with_headers(
            "POST",
            "/v1/events",
            Some(body.clone()),
            &[("idempotency-key", "b")],
        )
        .await;
    let (_, none) = relay.post("/v1/events", body).await;
    assert_ne!(a["id"], b["id"]);
    assert_ne!(a["id"], none["id"]);
}

#[tokio::test]
async fn overlong_keys_are_rejected() {
    let relay = Relay::new();
    let long = "k".repeat(256);
    let (status, _, _) = relay
        .request_with_headers(
            "POST",
            "/v1/events",
            Some(json!({ "type": "a", "data": {} })),
            &[("idempotency-key", long.as_str())],
        )
        .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
}
