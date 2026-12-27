mod common;

use axum::http::StatusCode;
use common::{Receiver, Relay, Reply, START_MS, dead_url};
use serde_json::json;
use webhook_relay::signing;

fn delivery_id(event: &serde_json::Value) -> String {
    event["deliveries"][0]["id"].as_str().unwrap().to_string()
}

#[tokio::test]
async fn deliveries_are_signed_with_standard_webhooks_headers() {
    let relay = Relay::new();
    let receiver = Receiver::start().await;
    let (_, secret) = relay.endpoint(&receiver.url, None).await;
    let event = relay
        .event(
            "invoice.paid",
            json!({ "invoice_id": "inv_123", "amount": 4200 }),
        )
        .await;

    assert_eq!(relay.run_worker().await, 1);

    let received = receiver.received();
    assert_eq!(received.len(), 1);
    let req = &received[0];
    assert_eq!(req.header("content-type"), "application/json");
    assert_eq!(req.header("webhook-id"), event["id"].as_str().unwrap());
    let timestamp: i64 = req.header("webhook-timestamp").parse().unwrap();
    assert_eq!(timestamp, START_MS / 1000);
    assert_eq!(
        signing::verify(
            &secret,
            req.header("webhook-id"),
            timestamp,
            &req.body,
            req.header("webhook-signature"),
            timestamp,
            signing::DEFAULT_TOLERANCE_SECS,
        ),
        Ok(())
    );
    assert_eq!(
        req.json(),
        json!({
            "id": event["id"],
            "type": "invoice.paid",
            "timestamp": "2026-12-27T00:00:00.000Z",
            "data": { "invoice_id": "inv_123", "amount": 4200 }
        })
    );
}

#[tokio::test]
async fn a_2xx_response_marks_the_delivery_succeeded() {
    let relay = Relay::new();
    let receiver = Receiver::start().await;
    receiver.reply_with([Reply::status(204)]);
    relay.endpoint(&receiver.url, None).await;
    let event = relay.event("user.created", json!({ "user": 1 })).await;

    relay.clock.advance(250);
    relay.run_worker().await;

    let delivery = relay.delivery(&delivery_id(&event)).await;
    assert_eq!(delivery["status"], "succeeded");
    assert_eq!(delivery["attempt_count"], 1);
    assert_eq!(delivery["last_status_code"], 204);
    assert_eq!(delivery["last_error"], json!(null));
    assert_eq!(delivery["next_attempt_at"], json!(null));
    let attempts = delivery["attempts"].as_array().unwrap();
    assert_eq!(attempts.len(), 1);
    assert_eq!(attempts[0]["number"], 1);
    assert_eq!(attempts[0]["started_at"], "2026-12-27T00:00:00.250Z");
    assert_eq!(attempts[0]["status_code"], 204);
    assert_eq!(attempts[0]["error"], json!(null));

    assert_eq!(relay.run_worker().await, 0, "nothing left to send");
    assert_eq!(receiver.received().len(), 1);
}

#[tokio::test]
async fn the_same_webhook_id_goes_to_every_endpoint() {
    let relay = Relay::new();
    let a = Receiver::start().await;
    let b = Receiver::start().await;
    relay.endpoint(&a.url, None).await;
    relay.endpoint(&b.url, None).await;
    let event = relay.event("user.created", json!({})).await;

    assert_eq!(relay.run_worker().await, 2);
    let id = event["id"].as_str().unwrap();
    assert_eq!(a.received()[0].header("webhook-id"), id);
    assert_eq!(b.received()[0].header("webhook-id"), id);
}

#[tokio::test]
async fn an_error_response_is_recorded_with_a_truncated_body() {
    let relay = Relay::new();
    let receiver = Receiver::start().await;
    receiver.reply_with([Reply::status(410).body("x".repeat(5000))]);
    relay.endpoint(&receiver.url, None).await;
    let event = relay.event("user.created", json!({})).await;

    relay.run_worker().await;

    let delivery = relay.delivery(&delivery_id(&event)).await;
    assert_eq!(delivery["status"], "failed");
    assert_eq!(delivery["last_status_code"], 410);
    assert_eq!(delivery["last_error"], "HTTP 410");
    let attempt = &delivery["attempts"][0];
    assert_eq!(attempt["status_code"], 410);
    assert_eq!(attempt["response_body"].as_str().unwrap().len(), 1024);
}

#[tokio::test]
async fn redirects_are_not_followed() {
    let relay = Relay::new();
    let receiver = Receiver::start().await;
    receiver.reply_with([Reply::status(302).header("location", "http://169.254.169.254/")]);
    relay.endpoint(&receiver.url, None).await;
    let event = relay.event("user.created", json!({})).await;

    relay.run_worker().await;

    let delivery = relay.delivery(&delivery_id(&event)).await;
    assert_eq!(delivery["last_status_code"], 302);
    assert_eq!(delivery["last_error"], "HTTP 302");
    assert_eq!(receiver.received().len(), 1);
}

#[tokio::test]
async fn a_connection_error_is_recorded_without_a_status() {
    let relay = Relay::new();
    relay.endpoint(&dead_url().await, None).await;
    let event = relay.event("user.created", json!({})).await;

    relay.run_worker().await;

    let delivery = relay.delivery(&delivery_id(&event)).await;
    assert_eq!(delivery["last_status_code"], json!(null));
    assert_eq!(delivery["last_error"], "connection failed");
    assert_eq!(delivery["attempts"][0]["status_code"], json!(null));
    assert_eq!(delivery["attempts"][0]["response_body"], json!(null));
}

#[tokio::test]
async fn a_delivery_abandoned_mid_attempt_is_picked_up_after_its_lease() {
    let relay = Relay::new();
    let receiver = Receiver::start().await;
    relay.endpoint(&receiver.url, None).await;
    let event = relay.event("user.created", json!({})).await;

    // A worker claims the delivery and then dies without recording anything.
    let lease = webhook_relay::config::WorkerConfig::default().lease_ms();
    let claimed = relay
        .state
        .store
        .claim_due(relay.now_ms(), lease, 10)
        .await
        .unwrap();
    assert_eq!(claimed.len(), 1);
    assert_eq!(
        relay.delivery(&delivery_id(&event)).await["status"],
        "in_flight"
    );

    assert_eq!(relay.run_worker().await, 0, "still leased");
    relay.clock.advance(lease);
    assert_eq!(relay.run_worker().await, 1, "lease expired");

    assert_eq!(receiver.received().len(), 1);
    assert_eq!(
        relay.delivery(&delivery_id(&event)).await["status"],
        "succeeded"
    );
}

#[tokio::test]
async fn deleting_an_endpoint_fails_its_pending_deliveries() {
    let relay = Relay::new();
    let receiver = Receiver::start().await;
    let (endpoint, _) = relay.endpoint(&receiver.url, None).await;
    let event = relay.event("user.created", json!({})).await;

    relay
        .request("DELETE", &format!("/v1/endpoints/{endpoint}"), None)
        .await;
    assert_eq!(relay.run_worker().await, 0);

    let delivery = relay.delivery(&delivery_id(&event)).await;
    assert_eq!(delivery["status"], "failed");
    assert_eq!(delivery["last_error"], "endpoint deleted");
    assert!(receiver.received().is_empty());
}

#[tokio::test]
async fn deliveries_can_be_listed_and_filtered() {
    let relay = Relay::new();
    let ok = Receiver::start().await;
    let bad = Receiver::start().await;
    bad.reply_with([Reply::status(410)]);
    let (ok_id, _) = relay.endpoint(&ok.url, None).await;
    let (bad_id, _) = relay.endpoint(&bad.url, None).await;
    let first = relay.event("user.created", json!({ "n": 1 })).await;
    relay.run_worker().await;
    relay.clock.advance(1000);
    let second = relay.event("user.created", json!({ "n": 2 })).await;

    let (status, all) = relay.get("/v1/deliveries").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(all["data"].as_array().unwrap().len(), 4);
    assert_eq!(all["data"][0]["event_id"], second["id"], "newest first");

    let (_, failed) = relay.get("/v1/deliveries?status=failed").await;
    let failed = failed["data"].as_array().unwrap();
    assert_eq!(failed.len(), 1);
    assert_eq!(failed[0]["endpoint_id"], json!(bad_id));
    assert_eq!(failed[0]["event_id"], first["id"]);

    let (_, pending_ok) = relay
        .get(&format!(
            "/v1/deliveries?status=pending&endpoint_id={ok_id}"
        ))
        .await;
    assert_eq!(pending_ok["data"].as_array().unwrap().len(), 1);

    let (_, by_event) = relay
        .get(&format!(
            "/v1/deliveries?event_id={}",
            first["id"].as_str().unwrap()
        ))
        .await;
    assert_eq!(by_event["data"].as_array().unwrap().len(), 2);

    let (_, limited) = relay.get("/v1/deliveries?limit=1").await;
    assert_eq!(limited["data"].as_array().unwrap().len(), 1);
}

#[tokio::test]
async fn bad_delivery_queries_are_rejected() {
    let relay = Relay::new();
    for (query, expected) in [
        ("status=lost", StatusCode::UNPROCESSABLE_ENTITY),
        ("limit=0", StatusCode::UNPROCESSABLE_ENTITY),
        ("limit=101", StatusCode::UNPROCESSABLE_ENTITY),
        ("limit=lots", StatusCode::BAD_REQUEST),
    ] {
        let (status, _) = relay.get(&format!("/v1/deliveries?{query}")).await;
        assert_eq!(status, expected, "{query}");
    }
    let (status, _) = relay.get("/v1/deliveries/dlv_missing").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}
