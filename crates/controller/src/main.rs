mod api;
mod config;
mod detect;
mod etcd;
mod leader;
mod plan;
mod reconciler;
mod store;
mod stuck;

use api::AppState;
use config::Config;
use tracing::{error, info};

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let cfg = match Config::from_env() {
        Ok(c) => c,
        Err(e) => {
            error!("invalid configuration: {e}");
            std::process::exit(2);
        }
    };
    info!(
        endpoints = ?cfg.etcd_endpoints,
        listen = %cfg.listen_addr,
        ports = ?cfg.port_range,
        id = %cfg.controller_id,
        "starting controller"
    );

    let client = match etcd::connect(&cfg.etcd_endpoints).await {
        Ok(c) => c,
        Err(e) => {
            error!("could not connect to etcd: {e}");
            std::process::exit(1);
        }
    };
    info!("connected to etcd");

    // The API runs on every controller. Only the leader reconciles.
    let leadership = leader::spawn(client.clone(), cfg.controller_id.clone());
    tokio::spawn(reconciler::run(
        client.clone(),
        cfg.port_range.clone(),
        leadership,
        cfg.failover_warn_after,
    ));

    let listener = match tokio::net::TcpListener::bind(cfg.listen_addr).await {
        Ok(l) => l,
        Err(e) => {
            error!("could not bind {}: {e}", cfg.listen_addr);
            std::process::exit(1);
        }
    };
    info!("HTTP API listening on {}", cfg.listen_addr);
    let app = api::router(AppState { etcd: client });
    if let Err(e) = axum::serve(listener, app).await {
        error!("server error: {e}");
        std::process::exit(1);
    }
}
