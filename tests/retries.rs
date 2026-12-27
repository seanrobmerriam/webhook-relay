mod common;

use common::{Receiver, Relay, Reply, START_MS, dead_url};
use serde_json::{Value, json};
use webhook_relay::config::WorkerConfig;
use webhook_relay::retry::RetryPolicy;
use webhook_relay::store::Next;
use webhook_relay::timefmt::to_rfc3339;

fn relay(max_attempts: i64) -> Relay {
    Relay::with_config(WorkerConfig {
        retry: RetryPolicy {
            max_attempts,
            base_delay_ms: 1_000,
            max_delay_ms: 60_000,
        },
        ..WorkerConfig::default()
    })
}

fn delivery_id(event: &Value) -> String {
    event["deliveries"][0]["id"].as_str().unwrap().to_string()
}

#[tokio::test]
async fn failed_attempts_are_retried_with_exponential_backoff() {
    let relay = relay(5);
    let receiver = Receiver::start().await;
    receiver.reply_with([Reply::status(500), Reply::status(502)]);
    relay.endpoint(&receiver.url, None).await;
    let event = relay.event("user.created", json!({})).await;
    let id = delivery_id(&event);

    relay.run_worker().await;
    let d = relay.delivery(&id).await;
    assert_eq!(d["status"], "pending");
    assert_eq!(d["attempt_count"], 1);
    assert_eq!(d["last_error"], "HTTP 500");
    assert_eq!(d["next_attempt_at"], to_rfc3339(START_MS + 1_000));

    relay.clock.advance(999);
    assert_eq!(relay.run_worker().await, 0, "not due yet");

    relay.clock.advance(1);
    assert_eq!(relay.run_worker().await, 1);
    let d = relay.delivery(&id).await;
    assert_eq!(d["status"], "pending");
    assert_eq!(d["last_status_code"], 502);
    assert_eq!(d["next_attempt_at"], to_rfc3339(START_MS + 1_000 + 2_000));

    relay.clock.advance(2_000);
    assert_eq!(relay.run_worker().await, 1);
    let d = relay.delivery(&id).await;
    assert_eq!(d["status"], "succeeded");
    assert_eq!(d["attempt_count"], 3);
    assert_eq!(d["last_error"], json!(null));
    let codes: Vec<_> = d["attempts"]
        .as_array()
        .unwrap()
        .iter()
        .map(|a| a["status_code"].clone())
        .collect();
    assert_eq!(codes, vec![json!(500), json!(502), json!(200)]);
    assert_eq!(receiver.received().len(), 3);

    // Every retry carries the same webhook-id and a fresh timestamp and signature.
    let received = receiver.received();
    assert!(
        received
            .iter()
            .all(|r| r.header("webhook-id") == event["id"].as_str().unwrap())
    );
    assert_ne!(
        received[0].header("webhook-timestamp"),
        received[2].header("webhook-timestamp")
    );
}

#[tokio::test]
async fn a_delivery_fails_once_its_attempts_are_used_up() {
    let relay = relay(3);
    relay.endpoint(&dead_url().await, None).await;
    let event = relay.event("user.created", json!({})).await;
    let id = delivery_id(&event);

    for _ in 0..3 {
        relay.clock.advance(60_000);
        assert_eq!(relay.run_worker().await, 1);
    }
    let d = relay.delivery(&id).await;
    assert_eq!(d["status"], "failed");
    assert_eq!(d["attempt_count"], 3);
    assert_eq!(d["next_attempt_at"], json!(null));
    assert_eq!(d["last_error"], "connection failed");

    relay.clock.advance(3_600_000);
    assert_eq!(
        relay.run_worker().await,
        0,
        "failed deliveries are not retried"
    );
}

#[tokio::test]
async fn gone_stops_retries_at_once() {
    let relay = relay(5);
    let receiver = Receiver::start().await;
    receiver.reply_with([Reply::status(410)]);
    relay.endpoint(&receiver.url, None).await;
    let event = relay.event("user.created", json!({})).await;

    relay.run_worker().await;
    let d = relay.delivery(&delivery_id(&event)).await;
    assert_eq!(d["status"], "failed");
    assert_eq!(d["attempt_count"], 1);
}

#[tokio::test]
async fn retry_after_sets_the_next_attempt_time() {
    let relay = relay(5);
    let receiver = Receiver::start().await;
    receiver.reply_with([Reply::status(429).header("retry-after", "30")]);
    relay.endpoint(&receiver.url, None).await;
    let event = relay.event("user.created", json!({})).await;

    relay.run_worker().await;
    let d = relay.delivery(&delivery_id(&event)).await;
    assert_eq!(d["status"], "pending");
    assert_eq!(d["next_attempt_at"], to_rfc3339(START_MS + 30_000));
}

#[tokio::test]
async fn a_delivery_waiting_to_retry_fails_when_its_endpoint_is_deleted() {
    let relay = relay(5);
    let receiver = Receiver::start().await;
    receiver.reply_with([Reply::status(500)]);
    let (endpoint, _) = relay.endpoint(&receiver.url, None).await;
    let event = relay.event("user.created", json!({})).await;
    relay.run_worker().await;

    relay
        .request("DELETE", &format!("/v1/endpoints/{endpoint}"), None)
        .await;
    relay.clock.advance(60_000);
    assert_eq!(relay.run_worker().await, 0);

    let d = relay.delivery(&delivery_id(&event)).await;
    assert_eq!(d["status"], "failed");
    assert_eq!(d["last_error"], "endpoint deleted");
}

#[tokio::test]
async fn an_endpoint_deleted_mid_attempt_gets_no_retry() {
    let relay = relay(5);
    let receiver = Receiver::start().await;
    let (endpoint, _) = relay.endpoint(&receiver.url, None).await;
    let event = relay.event("user.created", json!({})).await;
    let store = &relay.state.store;

    let jobs = store.claim_due(relay.now_ms(), 30_000, 10).await.unwrap();
    relay
        .request("DELETE", &format!("/v1/endpoints/{endpoint}"), None)
        .await;
    let attempt = webhook_relay::store::Attempt {
        number: jobs[0].attempt_number,
        started_at: relay.now_ms(),
        duration_ms: 12,
        status_code: Some(500),
        error: Some("HTTP 500".into()),
        response_body: Some(String::new()),
    };
    store
        .record_attempt(
            jobs[0].delivery_id.clone(),
            attempt,
            Next::RetryAt(relay.now_ms() + 1_000),
            relay.now_ms(),
        )
        .await
        .unwrap();

    let d = relay.delivery(&delivery_id(&event)).await;
    assert_eq!(d["status"], "failed");
    assert_eq!(d["last_error"], "endpoint deleted");
    assert_eq!(
        d["attempts"][0]["error"], "HTTP 500",
        "the attempt itself is kept as it was"
    );
}
