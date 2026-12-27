mod common;

use axum::http::StatusCode;
use common::Relay;
use serde_json::json;

#[tokio::test]
async fn an_event_fans_out_to_every_subscribed_endpoint() {
    let relay = Relay::new();
    let (all, _) = relay.endpoint("https://all.example.com/hook", None).await;
    let (billing, _) = relay
        .endpoint("https://billing.example.com/hook", Some(&["invoice.paid"]))
        .await;
    let (_shipping, _) = relay
        .endpoint(
            "https://shipping.example.com/hook",
            Some(&["order.shipped"]),
        )
        .await;

    let event = relay
        .event(
            "invoice.paid",
            json!({ "invoice_id": "inv_123", "amount": 4200 }),
        )
        .await;

    assert!(event["id"].as_str().unwrap().starts_with("evt_"));
    assert_eq!(event["type"], "invoice.paid");
    assert_eq!(
        event["data"],
        json!({ "invoice_id": "inv_123", "amount": 4200 })
    );
    assert_eq!(event["created_at"], "2026-12-27T00:00:00.000Z");
    let targets: Vec<_> = event["deliveries"]
        .as_array()
        .unwrap()
        .iter()
        .map(|d| {
            assert!(d["id"].as_str().unwrap().starts_with("dlv_"));
            assert_eq!(d["status"], "pending");
            d["endpoint_id"].as_str().unwrap().to_string()
        })
        .collect();
    assert_eq!(targets, vec![all, billing]);
}

#[tokio::test]
async fn an_event_with_no_subscribers_is_still_stored() {
    let relay = Relay::new();
    let event = relay.event("user.created", json!({})).await;
    assert_eq!(event["deliveries"], json!([]));

    let (status, fetched) = relay
        .get(&format!("/v1/events/{}", event["id"].as_str().unwrap()))
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(fetched, event);
}

#[tokio::test]
async fn deleted_endpoints_get_no_new_deliveries() {
    let relay = Relay::new();
    let (id, _) = relay.endpoint("https://a.example.com/hook", None).await;
    relay
        .request("DELETE", &format!("/v1/endpoints/{id}"), None)
        .await;

    let event = relay.event("user.created", json!({ "user": 1 })).await;
    assert_eq!(event["deliveries"], json!([]));
}

#[tokio::test]
async fn invalid_events_are_rejected() {
    let relay = Relay::new();
    let cases = [
        (
            json!({ "type": "", "data": {} }),
            StatusCode::UNPROCESSABLE_ENTITY,
        ),
        (
            json!({ "type": "a/b", "data": {} }),
            StatusCode::UNPROCESSABLE_ENTITY,
        ),
        (
            json!({ "type": "x".repeat(101), "data": {} }),
            StatusCode::UNPROCESSABLE_ENTITY,
        ),
        (
            json!({ "type": "ok", "data": [1, 2] }),
            StatusCode::UNPROCESSABLE_ENTITY,
        ),
        (
            json!({ "type": "ok", "data": "text" }),
            StatusCode::UNPROCESSABLE_ENTITY,
        ),
        (json!({ "type": "ok" }), StatusCode::BAD_REQUEST),
        (json!({ "data": {} }), StatusCode::BAD_REQUEST),
    ];
    for (body, expected) in cases {
        let (status, json) = relay.post("/v1/events", body.clone()).await;
        assert_eq!(status, expected, "{body} -> {json}");
    }
}

#[tokio::test]
async fn unknown_events_are_404() {
    let relay = Relay::new();
    let (status, json) = relay.get("/v1/events/evt_missing").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(json["detail"], "event evt_missing does not exist");
}
