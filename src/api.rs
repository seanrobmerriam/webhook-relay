//! HTTP handlers for docs/API.md.

use std::sync::Arc;

use axum::body::Bytes;
use axum::extract::{Path, Query, State, rejection::QueryRejection};
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use tokio::sync::Notify;

use crate::clock::Clock;
use crate::error::ApiError;
use crate::store::{
    Attempt, CreatedEvent, Delivery, DeliveryFilter, DeliveryStatus, Endpoint, Event, NewEndpoint,
    Replay, Store,
};
use crate::timefmt::{parse_rfc3339, to_rfc3339};

const MAX_DESCRIPTION_CHARS: usize = 500;
const MAX_EVENT_TYPE_CHARS: usize = 100;
const MAX_IDEMPOTENCY_KEY_CHARS: usize = 255;

#[derive(Clone)]
pub struct AppState {
    pub store: Store,
    pub clock: Arc<dyn Clock>,
    /// Wakes the worker when new deliveries are created.
    pub wake: Arc<Notify>,
}

pub fn router(state: AppState) -> Router {
    Router::new()
        .route("/healthz", get(healthz))
        .route("/v1/endpoints", get(list_endpoints).post(create_endpoint))
        .route(
            "/v1/endpoints/{id}",
            get(get_endpoint).delete(delete_endpoint),
        )
        .route(
            "/v1/endpoints/{id}/replay",
            axum::routing::post(replay_endpoint),
        )
        .route("/v1/events", axum::routing::post(create_event))
        .route("/v1/events/{id}", get(get_event))
        .route("/v1/deliveries", get(list_deliveries))
        .route("/v1/deliveries/{id}", get(get_delivery))
        .route(
            "/v1/deliveries/{id}/replay",
            axum::routing::post(replay_delivery),
        )
        .with_state(state)
}

type ApiResult<T> = Result<T, ApiError>;

async fn healthz() -> Json<Value> {
    Json(json!({ "status": "ok" }))
}

/// Parses a JSON body ourselves so malformed input gets a problem document
/// rather than axum's plain-text rejection.
fn parse_body<T: DeserializeOwned>(body: &Bytes) -> ApiResult<T> {
    serde_json::from_slice(body)
        .map_err(|e| ApiError::bad_request(format!("invalid JSON body: {e}")))
}

// ---------- endpoints ----------

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateEndpoint {
    url: String,
    #[serde(default)]
    description: Option<String>,
    #[serde(default)]
    event_types: Option<Vec<String>>,
}

fn validate_url(raw: &str) -> ApiResult<()> {
    let url = reqwest::Url::parse(raw)
        .map_err(|_| ApiError::validation("url must be an absolute URL"))?;
    if !matches!(url.scheme(), "http" | "https") {
        return Err(ApiError::validation("url must use http or https"));
    }
    if url.host_str().is_none_or(str::is_empty) {
        return Err(ApiError::validation("url must have a host"));
    }
    Ok(())
}

fn validate_event_type(field: &str, t: &str) -> ApiResult<()> {
    let ok = !t.is_empty()
        && t.chars().count() <= MAX_EVENT_TYPE_CHARS
        && t.chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'));
    if ok {
        Ok(())
    } else {
        Err(ApiError::validation(format!(
            "{field} must be 1 to {MAX_EVENT_TYPE_CHARS} characters of letters, digits, '.', '_' or '-'"
        )))
    }
}

async fn create_endpoint(State(state): State<AppState>, body: Bytes) -> ApiResult<Response> {
    let req: CreateEndpoint = parse_body(&body)?;
    validate_url(&req.url)?;
    if req
        .description
        .as_ref()
        .is_some_and(|d| d.chars().count() > MAX_DESCRIPTION_CHARS)
    {
        return Err(ApiError::validation(format!(
            "description must be at most {MAX_DESCRIPTION_CHARS} characters"
        )));
    }
    if let Some(types) = &req.event_types {
        if types.is_empty() {
            return Err(ApiError::validation(
                "event_types must not be empty; omit it to receive every event",
            ));
        }
        for t in types {
            validate_event_type("each event type", t)?;
        }
    }

    let endpoint = state
        .store
        .create_endpoint(
            NewEndpoint {
                url: req.url,
                description: req.description,
                event_types: req.event_types,
            },
            state.clock.now_ms(),
        )
        .await?;
    let mut body = endpoint_json(&endpoint);
    body["secret"] = json!(endpoint.secret);
    Ok((StatusCode::CREATED, Json(body)).into_response())
}

async fn list_endpoints(State(state): State<AppState>) -> ApiResult<Json<Value>> {
    let endpoints = state.store.list_endpoints().await?;
    Ok(Json(
        json!({ "data": endpoints.iter().map(endpoint_json).collect::<Vec<_>>() }),
    ))
}

async fn get_endpoint(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> ApiResult<Json<Value>> {
    let endpoint = state
        .store
        .get_endpoint(id.clone())
        .await?
        .ok_or_else(|| ApiError::not_found("endpoint", &id))?;
    Ok(Json(endpoint_json(&endpoint)))
}

async fn delete_endpoint(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> ApiResult<StatusCode> {
    if state
        .store
        .delete_endpoint(id.clone(), state.clock.now_ms())
        .await?
    {
        Ok(StatusCode::NO_CONTENT)
    } else {
        Err(ApiError::not_found("endpoint", &id))
    }
}

fn endpoint_json(e: &Endpoint) -> Value {
    json!({
        "id": e.id,
        "url": e.url,
        "description": e.description,
        "event_types": e.event_types,
        "created_at": to_rfc3339(e.created_at),
    })
}

// ---------- events ----------

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateEvent {
    #[serde(rename = "type")]
    event_type: String,
    data: Value,
}

fn idempotency_key(headers: &HeaderMap) -> ApiResult<Option<String>> {
    let Some(value) = headers.get("idempotency-key") else {
        return Ok(None);
    };
    let key = value
        .to_str()
        .ok()
        .filter(|k| (1..=MAX_IDEMPOTENCY_KEY_CHARS).contains(&k.len()))
        .ok_or_else(|| {
            ApiError::validation(format!(
                "Idempotency-Key must be 1 to {MAX_IDEMPOTENCY_KEY_CHARS} visible ASCII characters"
            ))
        })?;
    Ok(Some(key.to_string()))
}

async fn create_event(
    State(state): State<AppState>,
    headers: HeaderMap,
    body: Bytes,
) -> ApiResult<Response> {
    let key = idempotency_key(&headers)?;
    let req: CreateEvent = parse_body(&body)?;
    validate_event_type("type", &req.event_type)?;
    if !req.data.is_object() {
        return Err(ApiError::validation("data must be a JSON object"));
    }

    match state
        .store
        .create_event(req.event_type, req.data, key, state.clock.now_ms())
        .await?
    {
        CreatedEvent::Created(event, deliveries) => {
            if !deliveries.is_empty() {
                state.wake.notify_one();
            }
            Ok((StatusCode::ACCEPTED, Json(event_json(&event, &deliveries))).into_response())
        }
        CreatedEvent::Existing(event, deliveries) => {
            let mut res = (StatusCode::OK, Json(event_json(&event, &deliveries))).into_response();
            res.headers_mut()
                .insert("idempotent-replayed", HeaderValue::from_static("true"));
            Ok(res)
        }
        CreatedEvent::KeyConflict => Err(ApiError::conflict(
            "Idempotency-Key was already used with a different request body",
        )),
    }
}

async fn get_event(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> ApiResult<Json<Value>> {
    let (event, deliveries) = state
        .store
        .get_event(id.clone())
        .await?
        .ok_or_else(|| ApiError::not_found("event", &id))?;
    Ok(Json(event_json(&event, &deliveries)))
}

fn event_json(e: &Event, deliveries: &[Delivery]) -> Value {
    json!({
        "id": e.id,
        "type": e.event_type,
        "data": e.data,
        "created_at": to_rfc3339(e.created_at),
        "deliveries": deliveries.iter().map(|d| json!({
            "id": d.id,
            "endpoint_id": d.endpoint_id,
            "status": d.status.as_str(),
        })).collect::<Vec<_>>(),
    })
}

// ---------- deliveries ----------

#[derive(Deserialize)]
struct ListDeliveries {
    status: Option<String>,
    endpoint_id: Option<String>,
    event_id: Option<String>,
    limit: Option<i64>,
}

async fn list_deliveries(
    State(state): State<AppState>,
    query: Result<Query<ListDeliveries>, QueryRejection>,
) -> ApiResult<Json<Value>> {
    let Query(q) = query.map_err(|e| ApiError::bad_request(e.body_text()))?;
    let status = q
        .status
        .as_deref()
        .map(|s| {
            DeliveryStatus::parse(s).ok_or_else(|| {
                ApiError::validation("status must be one of pending, in_flight, succeeded, failed")
            })
        })
        .transpose()?;
    let limit = q.limit.unwrap_or(50);
    if !(1..=100).contains(&limit) {
        return Err(ApiError::validation("limit must be between 1 and 100"));
    }
    let deliveries = state
        .store
        .list_deliveries(DeliveryFilter {
            status,
            endpoint_id: q.endpoint_id,
            event_id: q.event_id,
            limit,
        })
        .await?;
    Ok(Json(
        json!({ "data": deliveries.iter().map(delivery_json).collect::<Vec<_>>() }),
    ))
}

async fn get_delivery(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> ApiResult<Json<Value>> {
    let (delivery, attempts) = state
        .store
        .get_delivery(id.clone())
        .await?
        .ok_or_else(|| ApiError::not_found("delivery", &id))?;
    let mut body = delivery_json(&delivery);
    body["attempts"] = attempts.iter().map(attempt_json).collect();
    Ok(Json(body))
}

pub(crate) fn delivery_json(d: &Delivery) -> Value {
    json!({
        "id": d.id,
        "event_id": d.event_id,
        "endpoint_id": d.endpoint_id,
        "status": d.status.as_str(),
        "attempt_count": d.attempt_count,
        "next_attempt_at": d.next_attempt_at.map(to_rfc3339),
        "last_status_code": d.last_status_code,
        "last_error": d.last_error,
        "created_at": to_rfc3339(d.created_at),
        "updated_at": to_rfc3339(d.updated_at),
    })
}

fn attempt_json(a: &Attempt) -> Value {
    json!({
        "number": a.number,
        "started_at": to_rfc3339(a.started_at),
        "duration_ms": a.duration_ms,
        "status_code": a.status_code,
        "error": a.error,
        "response_body": a.response_body,
    })
}

async fn replay_delivery(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> ApiResult<Response> {
    match state
        .store
        .replay_delivery(id.clone(), state.clock.now_ms())
        .await?
    {
        Replay::Replayed(delivery) => {
            state.wake.notify_one();
            Ok((StatusCode::ACCEPTED, Json(delivery_json(&delivery))).into_response())
        }
        Replay::NotFound => Err(ApiError::not_found("delivery", &id)),
        Replay::NotFailed(status) => Err(ApiError::conflict(format!(
            "only failed deliveries can be replayed; this one is {}",
            status.as_str()
        ))),
        Replay::EndpointDeleted => Err(ApiError::conflict(
            "this delivery's endpoint has been deleted",
        )),
    }
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct ReplayEndpoint {
    #[serde(default)]
    since: Option<String>,
}

async fn replay_endpoint(
    State(state): State<AppState>,
    Path(id): Path<String>,
    body: Bytes,
) -> ApiResult<Response> {
    // The body is optional.
    let req: ReplayEndpoint = if body.iter().all(u8::is_ascii_whitespace) {
        ReplayEndpoint::default()
    } else {
        parse_body(&body)?
    };
    let since = req
        .since
        .as_deref()
        .map(|s| {
            parse_rfc3339(s)
                .ok_or_else(|| ApiError::validation("since must be an RFC 3339 timestamp"))
        })
        .transpose()?;
    let replayed = state
        .store
        .replay_endpoint(id.clone(), since, state.clock.now_ms())
        .await?
        .ok_or_else(|| ApiError::not_found("endpoint", &id))?;
    if replayed > 0 {
        state.wake.notify_one();
    }
    Ok((StatusCode::ACCEPTED, Json(json!({ "replayed": replayed }))).into_response())
}
