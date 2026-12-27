//! Webhook relay: takes in events, signs them and delivers them to
//! subscriber endpoints with retries and replay. See `docs/API.md`.

pub mod api;
pub mod clock;
pub mod config;
pub mod error;
mod ids;
pub mod retry;
pub mod signing;
pub mod store;
pub mod timefmt;
pub mod worker;

use std::sync::Arc;

use axum::Router;
use tokio::sync::Notify;

pub use api::AppState;

impl AppState {
    pub fn new(store: store::Store, clock: Arc<dyn clock::Clock>) -> Self {
        Self {
            store,
            clock,
            wake: Arc::new(Notify::new()),
        }
    }
}

/// Builds the HTTP router.
pub fn app(state: AppState) -> Router {
    api::router(state)
}
