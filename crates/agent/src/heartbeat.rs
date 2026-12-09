//! The agent's "I'm alive" signal.
//!
//! The agent puts `/minirds/hosts/{host}` in etcd attached to a 5-second lease
//! and renews the lease every 1.5 s. If the agent or its machine dies, nobody
//! renews it, and etcd deletes the key by itself 5 s later. That is how the
//! controller notices a dead host.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Result, bail};
use common::{HostInfo, keys};
use etcd_client::{Client, PutOptions};
use tokio::sync::watch;
use tracing::{info, warn};

/// How long the key lives without a renewal. Shared with the controller.
pub const LEASE_TTL_SECS: i64 = common::timing::HOST_LEASE_TTL_SECS;
/// How often we renew. Well under the TTL, so one slow renewal doesn't lose the key.
pub const KEEPALIVE_EVERY: Duration = Duration::from_millis(1500);
/// Give up on one renewal attempt after this long (etcd unreachable).
const KEEPALIVE_TIMEOUT: Duration = Duration::from_secs(2);

/// When etcd last confirmed our lease (a grant or a renewal). Self-fencing
/// reads it: if it gets too old, this host is probably cut off from etcd.
pub type LastRenewed = Arc<Mutex<Instant>>;

/// A fresh LastRenewed that counts from now, so a just-started agent gets the
/// full grace period before it could look "cut off".
pub fn last_renewed_now() -> LastRenewed {
    Arc::new(Mutex::new(Instant::now()))
}

/// Keep the host key alive forever. Publishes the current lease id on `lease_tx`
/// (None while we don't hold one) so the status loop can use the same lease.
pub async fn run_lease_loop(
    mut client: Client,
    host: HostInfo,
    lease_tx: watch::Sender<Option<i64>>,
    last_renewed: LastRenewed,
) {
    loop {
        if let Err(e) = hold_lease(&mut client, &host, &lease_tx, &last_renewed).await {
            warn!(host = %host.host, error = %e, "lost the host lease, getting a new one");
        }
        lease_tx.send_replace(None);
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

/// Get a lease, put the host key with it, then renew it until something fails.
async fn hold_lease(
    client: &mut Client,
    host: &HostInfo,
    lease_tx: &watch::Sender<Option<i64>>,
    last_renewed: &LastRenewed,
) -> Result<()> {
    // 1. Feed the parking meter: a lease that lives 5 s unless renewed.
    let lease = client.lease_grant(LEASE_TTL_SECS, None).await?.id();

    // 2. Put "I'm alive" with that lease. The key dies with the lease.
    let value = serde_json::to_vec(host)?;
    client
        .put(
            keys::host(&host.host),
            value,
            Some(PutOptions::new().with_lease(lease)),
        )
        .await?;
    lease_tx.send_replace(Some(lease));
    *last_renewed.lock().unwrap() = Instant::now();
    info!(host = %host.host, lease, "registered host");

    // 3. Renew every 1.5 s. etcd answers with the time left; 0 means it already expired.
    let (mut keeper, mut answers) = client.lease_keep_alive(lease).await?;
    loop {
        tokio::time::sleep(KEEPALIVE_EVERY).await;
        let renewed = tokio::time::timeout(KEEPALIVE_TIMEOUT, async {
            keeper.keep_alive().await?;
            anyhow::Ok(answers.message().await?)
        })
        .await;
        match renewed {
            Ok(Ok(Some(answer))) if answer.ttl() > 0 => {
                *last_renewed.lock().unwrap() = Instant::now();
            }
            Ok(Ok(_)) => bail!("lease {lease} expired"),
            Ok(Err(e)) => return Err(e),
            Err(_) => bail!("renewing lease {lease} timed out"),
        }
    }
}
