mod common;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use common::Relay;
use serde_json::json;

#[tokio::test]
async fn creating_an_endpoint_returns_it_with_a_secret() {
    let relay = Relay::new();
    let (status, json) = relay
        .post(
            "/v1/endpoints",
            json!({
                "url": "https://example.com/webhooks",
                "description": "Billing service",
                "event_types": ["invoice.paid", "invoice.voided"]
            }),
        )
        .await;

    assert_eq!(status, StatusCode::CREATED);
    assert!(json["id"].as_str().unwrap().starts_with("ep_"));
    assert_eq!(json["url"], "https://example.com/webhooks");
    assert_eq!(json["description"], "Billing service");
    assert_eq!(
        json["event_types"],
        json!(["invoice.paid", "invoice.voided"])
    );
    assert!(json["secret"].as_str().unwrap().starts_with("whsec_"));
    assert_eq!(json["created_at"], "2026-12-27T00:00:00.000Z");
}

#[tokio::test]
async fn omitting_event_types_subscribes_to_everything() {
    let relay = Relay::new();
    let (status, json) = relay
        .post(
            "/v1/endpoints",
            json!({ "url": "http://localhost:9000/hook" }),
        )
        .await;
    assert_eq!(status, StatusCode::CREATED);
    assert_eq!(json["event_types"], json!(null));
    assert_eq!(json["description"], json!(null));
}

#[tokio::test]
async fn invalid_endpoints_are_rejected_with_problem_details() {
    let relay = Relay::new();
    let cases = [
        (json!({ "url": "not a url" }), "url must be an absolute URL"),
        (
            json!({ "url": "ftp://example.com/x" }),
            "url must use http or https",
        ),
        (
            json!({ "url": "https://example.com", "event_types": [] }),
            "event_types must not be empty; omit it to receive every event",
        ),
        (
            json!({ "url": "https://example.com", "event_types": ["has space"] }),
            "each event type must be 1 to 100 characters of letters, digits, '.', '_' or '-'",
        ),
        (
            json!({ "url": "https://example.com", "description": "x".repeat(501) }),
            "description must be at most 500 characters",
        ),
    ];
    for (body, detail) in cases {
        let (status, headers, json) = relay
            .request_with_headers("POST", "/v1/endpoints", Some(body.clone()), &[])
            .await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
        assert_eq!(headers["content-type"], "application/problem+json");
        assert_eq!(json["status"], 422);
        assert_eq!(
            json["type"],
            "https://webhook-relay.dev/problems/validation"
        );
        assert_eq!(json["detail"], detail, "{body}");
    }
}

#[tokio::test]
async fn malformed_json_is_a_400() {
    let relay = Relay::new();
    for body in [
        "{",
        r#"{"url": 5}"#,
        r#"{"url": "https://e.com", "colour": "red"}"#,
    ] {
        let req = Request::post("/v1/endpoints")
            .header("content-type", "application/json")
            .body(Body::from(body))
            .unwrap();
        let (status, _, json) = relay.raw(req).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
        assert_eq!(
            json["type"],
            "https://webhook-relay.dev/problems/bad-request"
        );
    }
}

#[tokio::test]
async fn listing_and_fetching_never_show_the_secret() {
    let relay = Relay::new();
    let (first, _) = relay.endpoint("https://a.example.com/hook", None).await;
    relay.clock.advance(1000);
    let (second, _) = relay.endpoint("https://b.example.com/hook", None).await;

    let (status, json) = relay.get("/v1/endpoints").await;
    assert_eq!(status, StatusCode::OK);
    let ids: Vec<_> = json["data"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| e["id"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(ids, vec![second.clone(), first.clone()], "newest first");
    assert!(
        json["data"]
            .as_array()
            .unwrap()
            .iter()
            .all(|e| e.get("secret").is_none())
    );

    let (status, json) = relay.get(&format!("/v1/endpoints/{first}")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(json["url"], "https://a.example.com/hook");
    assert!(json.get("secret").is_none());
}

#[tokio::test]
async fn unknown_endpoints_are_404() {
    let relay = Relay::new();
    let (status, json) = relay.get("/v1/endpoints/ep_nope").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(json["detail"], "endpoint ep_nope does not exist");
    let (status, _) = relay.request("DELETE", "/v1/endpoints/ep_nope", None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn deleted_endpoints_disappear() {
    let relay = Relay::new();
    let (id, _) = relay.endpoint("https://a.example.com/hook", None).await;

    let (status, json) = relay
        .request("DELETE", &format!("/v1/endpoints/{id}"), None)
        .await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    assert_eq!(json, serde_json::Value::Null);

    let (status, _) = relay.get(&format!("/v1/endpoints/{id}")).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (_, json) = relay.get("/v1/endpoints").await;
    assert_eq!(json["data"], json!([]));
    let (status, _) = relay
        .request("DELETE", &format!("/v1/endpoints/{id}"), None)
        .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}
