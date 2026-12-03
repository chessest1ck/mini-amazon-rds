use anyhow::Result;
use common::instance_addr;
use common::store::{Store, endpoints_from_env};
use minirds_proxy::server::{ProxyConfig, run};
use std::sync::Arc;
use std::time::Duration;

#[tokio::main]
async fn main() -> Result<()> {
    let store = Store::connect(&endpoints_from_env()).await?;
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
