mod common;

use axum::http::StatusCode;
use common::{Receiver, Relay, Reply, START_MS};
use serde_json::{Value, json};
use webhook_relay::config::WorkerConfig;
use webhook_relay::retry::RetryPolicy;
use webhook_relay::timefmt::to_rfc3339;

fn relay() -> Relay {
    Relay::with_config(WorkerConfig {
        retry: RetryPolicy {
            max_attempts: 2,
            base_delay_ms: 1_000,
            max_delay_ms: 60_000,
        },
        ..WorkerConfig::default()
    })
}

fn delivery_id(event: &Value) -> String {
    event["deliveries"][0]["id"].as_str().unwrap().to_string()
}

/// Runs the worker until the delivery stops retrying.
async fn exhaust(relay: &Relay) {
    for _ in 0..2 {
        relay.run_worker().await;
        relay.clock.advance(60_000);
    }
}

#[tokio::test]
async fn a_failed_delivery_can_be_replayed_with_a_fresh_retry_cycle() {
    let relay = relay();
    let receiver = Receiver::start().await;
    receiver.reply_with([Reply::status(500), Reply::status(500), Reply::status(500)]);
    relay.endpoint(&receiver.url, None).await;
    let event = relay.event("user.created", json!({})).await;
    let id = delivery_id(&event);
    exhaust(&relay).await;
    assert_eq!(relay.delivery(&id).await["status"], "failed");

    let (status, replayed) = relay
        .post(&format!("/v1/deliveries/{id}/replay"), json!({}))
        .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    assert_eq!(replayed["status"], "pending");
    assert_eq!(replayed["attempt_count"], 2);
    assert_eq!(replayed["next_attempt_at"], to_rfc3339(relay.now_ms()));

    // Attempt 3 fails, but it is only the first attempt of the new cycle, so
    // the delivery is retried rather than failed.
    relay.run_worker().await;
    let d = relay.delivery(&id).await;
    assert_eq!(d["status"], "pending");
    assert_eq!(d["attempt_count"], 3);

    relay.clock.advance(1_000);
    relay.run_worker().await;
    let d = relay.delivery(&id).await;
    assert_eq!(d["status"], "succeeded");
    assert_eq!(d["attempt_count"], 4);
    let numbers: Vec<_> = d["attempts"]
        .as_array()
        .unwrap()
        .iter()
        .map(|a| a["number"].clone())
        .collect();
    assert_eq!(numbers, vec![json!(1), json!(2), json!(3), json!(4)]);

    let ids: Vec<_> = receiver
        .received()
        .iter()
        .map(|r| r.header("webhook-id").to_string())
        .collect();
    assert!(
        ids.iter().all(|i| i == event["id"].as_str().unwrap()),
        "replays keep the webhook-id"
    );
}

#[tokio::test]
async fn only_failed_deliveries_can_be_replayed() {
    let relay = relay();
    let receiver = Receiver::start().await;
    relay.endpoint(&receiver.url, None).await;
    let event = relay.event("user.created", json!({})).await;
    let id = delivery_id(&event);

    let (status, json) = relay
        .post(&format!("/v1/deliveries/{id}/replay"), json!({}))
        .await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(
        json["detail"],
        "only failed deliveries can be replayed; this one is pending"
    );

    relay.run_worker().await;
    let (status, json) = relay
        .post(&format!("/v1/deliveries/{id}/replay"), json!({}))
        .await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(
        json["detail"],
        "only failed deliveries can be replayed; this one is succeeded"
    );

    let (status, _) = relay
        .post("/v1/deliveries/dlv_missing/replay", json!({}))
        .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn deliveries_to_deleted_endpoints_cannot_be_replayed() {
    let relay = relay();
    let receiver = Receiver::start().await;
    let (endpoint, _) = relay.endpoint(&receiver.url, None).await;
    let event = relay.event("user.created", json!({})).await;
    relay
        .request("DELETE", &format!("/v1/endpoints/{endpoint}"), None)
        .await;

    let (status, json) = relay
        .post(
            &format!("/v1/deliveries/{}/replay", delivery_id(&event)),
            json!({}),
        )
        .await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(json["detail"], "this delivery's endpoint has been deleted");
}

#[tokio::test]
async fn an_endpoint_replay_resends_its_failed_deliveries() {
    let relay = relay();
    let down = Receiver::start().await;
    down.reply_with((0..4).map(|_| Reply::status(503)));
    let up = Receiver::start().await;
    let (down_id, _) = relay.endpoint(&down.url, None).await;
    relay.endpoint(&up.url, None).await;

    relay.event("user.created", json!({ "n": 1 })).await;
    relay.clock.advance(10_000);
    relay.event("user.created", json!({ "n": 2 })).await;
    exhaust(&relay).await;

    let (_, failed) = relay
        .get(&format!(
            "/v1/deliveries?status=failed&endpoint_id={down_id}"
        ))
        .await;
    assert_eq!(failed["data"].as_array().unwrap().len(), 2);

    // Requests without a body, and with an empty one, are both fine.
    let (status, json) = relay
        .request("POST", &format!("/v1/endpoints/{down_id}/replay"), None)
        .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    assert_eq!(json, json!({ "replayed": 2 }));

    assert_eq!(relay.run_worker().await, 2);
    let (_, succeeded) = relay
        .get(&format!(
            "/v1/deliveries?status=succeeded&endpoint_id={down_id}"
        ))
        .await;
    assert_eq!(succeeded["data"].as_array().unwrap().len(), 2);
    assert_eq!(
        up.received().len(),
        2,
        "the healthy endpoint got nothing extra"
    );
}

#[tokio::test]
async fn an_endpoint_replay_can_be_limited_to_recent_deliveries() {
    let relay = relay();
    let receiver = Receiver::start().await;
    receiver.reply_with((0..4).map(|_| Reply::status(500)));
    let (endpoint, _) = relay.endpoint(&receiver.url, None).await;
    relay.event("user.created", json!({ "n": 1 })).await;
    relay.clock.advance(10_000);
    let recent = relay.event("user.created", json!({ "n": 2 })).await;
    exhaust(&relay).await;

    let (status, json) = relay
        .post(
            &format!("/v1/endpoints/{endpoint}/replay"),
            json!({ "since": to_rfc3339(START_MS + 10_000) }),
        )
        .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    assert_eq!(json, json!({ "replayed": 1 }));
    assert_eq!(
        relay.delivery(&delivery_id(&recent)).await["status"],
        "pending"
    );
}

#[tokio::test]
async fn bad_endpoint_replays_are_rejected() {
    let relay = relay();
    let (endpoint, _) = relay.endpoint("https://example.com/hook", None).await;

    let (status, _) = relay
        .post(
            &format!("/v1/endpoints/{endpoint}/replay"),
            json!({ "since": "last week" }),
        )
        .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);

    let (status, _) = relay
        .post("/v1/endpoints/ep_missing/replay", json!({}))
        .await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    relay
        .request("DELETE", &format!("/v1/endpoints/{endpoint}"), None)
        .await;
    let (status, _) = relay
        .post(&format!("/v1/endpoints/{endpoint}/replay"), json!({}))
        .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}
