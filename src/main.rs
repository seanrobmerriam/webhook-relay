use std::sync::Arc;

use tracing_subscriber::EnvFilter;
use webhook_relay::clock::SystemClock;
use webhook_relay::config::Config;
use webhook_relay::store::Store;
use webhook_relay::worker::Worker;
use webhook_relay::{AppState, app};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()))
        .init();

    let config = Config::from_env()?;
    let store = Store::open(&config.database_path)?;
    let state = AppState::new(store.clone(), Arc::new(SystemClock));

    let client = Worker::default_client(&config.worker)?;
    let worker = Worker::new(store, state.clock.clone(), client, config.worker.clone());
    tokio::spawn(worker.run(state.wake.clone()));

    let listener = tokio::net::TcpListener::bind(&config.bind_addr).await?;
    tracing::info!(addr = %config.bind_addr, db = %config.database_path, "webhook-relay listening");
    axum::serve(listener, app(state))
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await?;
    Ok(())
}
