//! Shared test harness: the relay wired to an in-memory store and a manual
//! clock, plus a real HTTP receiver on a random local port.

#![allow(dead_code)]

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use axum::body::{Body, Bytes};
use axum::extract::State;
use axum::http::{HeaderMap, Request, StatusCode};
use axum::response::{IntoResponse, Response};
use http_body_util::BodyExt;
use serde_json::Value;
use tower::ServiceExt;
use webhook_relay::clock::{Clock, ManualClock};
use webhook_relay::config::WorkerConfig;
use webhook_relay::store::Store;
use webhook_relay::worker::Worker;
use webhook_relay::{AppState, app};

/// 2026-12-27T00:00:00Z
pub const START_MS: i64 = 1_798_329_600_000;

pub struct Relay {
    pub state: AppState,
    pub clock: Arc<ManualClock>,
    pub worker: Worker,
}

impl Relay {
    pub fn new() -> Self {
        Self::with_config(WorkerConfig::default())
    }

    pub fn with_config(config: WorkerConfig) -> Self {
        let clock = Arc::new(ManualClock::new(START_MS));
        let store = Store::in_memory().unwrap();
        let state = AppState::new(store.clone(), clock.clone());
        let client = reqwest::Client::builder()
            .no_proxy()
            .timeout(config.request_timeout)
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap();
        // Full delay every time, so retry times are predictable.
        let worker = Worker::new(store, clock.clone(), client, config).with_jitter(|| 1.0);
        Self {
            state,
            clock,
            worker,
        }
    }

    pub async fn request(
        &self,
        method: &str,
        path: &str,
        body: Option<Value>,
    ) -> (StatusCode, Value) {
        let (status, _, json) = self.request_with_headers(method, path, body, &[]).await;
        (status, json)
    }

    pub async fn request_with_headers(
        &self,
        method: &str,
        path: &str,
        body: Option<Value>,
        headers: &[(&str, &str)],
    ) -> (StatusCode, HeaderMap, Value) {
        let mut req = Request::builder().method(method).uri(path);
        for (k, v) in headers {
            req = req.header(*k, *v);
        }
        let req = match body {
            Some(b) => req
                .header("content-type", "application/json")
                .body(Body::from(b.to_string())),
            None => req.body(Body::empty()),
        }
        .unwrap();
        self.raw(req).await
    }

    pub async fn raw(&self, req: Request<Body>) -> (StatusCode, HeaderMap, Value) {
        let res = app(self.state.clone()).oneshot(req).await.unwrap();
        let status = res.status();
        let headers = res.headers().clone();
        let bytes = res.into_body().collect().await.unwrap().to_bytes();
        let json = if bytes.is_empty() {
            Value::Null
        } else {
            serde_json::from_slice(&bytes).unwrap()
        };
        (status, headers, json)
    }

    pub async fn get(&self, path: &str) -> (StatusCode, Value) {
        self.request("GET", path, None).await
    }

    pub async fn post(&self, path: &str, body: Value) -> (StatusCode, Value) {
        self.request("POST", path, Some(body)).await
    }

    /// Registers an endpoint and returns (id, secret).
    pub async fn endpoint(&self, url: &str, event_types: Option<&[&str]>) -> (String, String) {
        let mut body = serde_json::json!({ "url": url });
        if let Some(types) = event_types {
            body["event_types"] = serde_json::json!(types);
        }
        let (status, json) = self.post("/v1/endpoints", body).await;
        assert_eq!(status, StatusCode::CREATED, "{json}");
        (
            json["id"].as_str().unwrap().to_string(),
            json["secret"].as_str().unwrap().to_string(),
        )
    }

    /// Posts an event and returns its JSON.
    pub async fn event(&self, event_type: &str, data: Value) -> Value {
        let (status, json) = self
            .post(
                "/v1/events",
                serde_json::json!({ "type": event_type, "data": data }),
            )
            .await;
        assert_eq!(status, StatusCode::ACCEPTED, "{json}");
        json
    }

    pub async fn delivery(&self, id: &str) -> Value {
        let (status, json) = self.get(&format!("/v1/deliveries/{id}")).await;
        assert_eq!(status, StatusCode::OK, "{json}");
        json
    }

    pub async fn run_worker(&self) -> usize {
        self.worker.run_once().await.unwrap()
    }

    pub fn now_ms(&self) -> i64 {
        self.clock.now_ms()
    }
}

/// One request the receiver saw.
#[derive(Debug, Clone)]
pub struct Received {
    pub headers: HeaderMap,
    pub body: Bytes,
}

impl Received {
    pub fn header(&self, name: &str) -> &str {
        self.headers.get(name).unwrap().to_str().unwrap()
    }

    pub fn json(&self) -> Value {
        serde_json::from_slice(&self.body).unwrap()
    }
}

/// A scripted reply: status code and extra headers.
#[derive(Debug, Clone)]
pub struct Reply {
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub body: String,
}

impl Reply {
    pub fn status(status: u16) -> Self {
        Self {
            status,
            headers: Vec::new(),
            body: String::new(),
        }
    }

    pub fn body(mut self, body: impl Into<String>) -> Self {
        self.body = body.into();
        self
    }

    pub fn header(mut self, name: &str, value: &str) -> Self {
        self.headers.push((name.into(), value.into()));
        self
    }
}

#[derive(Default)]
struct ReceiverState {
    received: Mutex<Vec<Received>>,
    script: Mutex<VecDeque<Reply>>,
}

/// An HTTP server that records every request and answers from a script,
/// then with 200 once the script runs out.
pub struct Receiver {
    pub url: String,
    state: Arc<ReceiverState>,
}

impl Receiver {
    pub async fn start() -> Self {
        let state = Arc::new(ReceiverState::default());
        let app = axum::Router::new()
            .fallback(receive)
            .with_state(state.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        Self {
            url: format!("http://{addr}/hook"),
            state,
        }
    }

    pub fn reply_with(&self, replies: impl IntoIterator<Item = Reply>) {
        self.state.script.lock().unwrap().extend(replies);
    }

    pub fn received(&self) -> Vec<Received> {
        self.state.received.lock().unwrap().clone()
    }
}

async fn receive(
    State(state): State<Arc<ReceiverState>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    state
        .received
        .lock()
        .unwrap()
        .push(Received { headers, body });
    let reply = state
        .script
        .lock()
        .unwrap()
        .pop_front()
        .unwrap_or_else(|| Reply::status(200));
    let mut res = (StatusCode::from_u16(reply.status).unwrap(), reply.body).into_response();
    for (k, v) in reply.headers {
        res.headers_mut().insert(
            axum::http::HeaderName::from_bytes(k.as_bytes()).unwrap(),
            v.parse().unwrap(),
        );
    }
    res
}

/// A URL nothing is listening on.
pub async fn dead_url() -> String {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    drop(listener);
    format!("http://{addr}/hook")
}
