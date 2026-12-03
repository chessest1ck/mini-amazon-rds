mod config;
mod etcd;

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
    info!(endpoints = ?cfg.etcd_endpoints, listen = %cfg.listen_addr, "starting controller");

    let _client = match etcd::connect(&cfg.etcd_endpoints).await {
        Ok(c) => c,
        Err(e) => {
            error!("could not connect to etcd: {e}");
            std::process::exit(1);
        }
    };
    info!("connected to etcd");
    // HTTP API and reconciler are added in the next steps.
}
