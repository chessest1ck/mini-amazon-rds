use anyhow::Result;
use common::instance_addr;
use common::store::Store;
use minirds_proxy::server::{ProxyConfig, run};
use std::sync::Arc;
use std::time::Duration;

#[tokio::main]
async fn main() -> Result<()> {
    let eps: Vec<String> = std::env::var("MINIRDS_ETCD")
        .unwrap_or_else(|_| "http://127.0.0.1:2379".into())
        .split(',')
        .map(|s| s.trim().to_string())
        .collect();
    let store = Store::connect(&eps).await?;
    run(
        store,
        ProxyConfig {
            listen_host: "0.0.0.0".into(),
            addr_of: Arc::new(instance_addr),
            stale_after: Duration::from_secs(5),
        },
    )
    .await
}
