//! Integration test for the host lease. Needs etcd from compose:
//!
//!   docker compose -f deploy/docker-compose.yml up -d etcd1 etcd2 etcd3
//!   cargo test -p minirds-agent --test heartbeat_it -- --ignored
//!
//! Reads MINIRDS_ETCD (default http://127.0.0.1:2379).

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use common::{HostInfo, keys};
use etcd_client::Client;
use minirds_agent::heartbeat::{last_renewed_now, run_lease_loop};
use tokio::sync::watch;

fn endpoints() -> Vec<String> {
    let url = std::env::var("MINIRDS_ETCD").unwrap_or_else(|_| "http://127.0.0.1:2379".into());
    url.split(',').map(|s| s.trim().to_string()).collect()
}

async fn etcd() -> Client {
    Client::connect(endpoints(), None).await.unwrap()
}

async fn key_exists(c: &mut Client, key: &str) -> bool {
    c.get(key, None).await.unwrap().count() > 0
}

#[tokio::test]
#[ignore]
async fn host_key_disappears_after_agent_stops() {
    // A unique host name, so reruns don't see an old key.
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let host = HostInfo {
        host: format!("it-host-{nanos}"),
        agent_url: "http://it:7000".into(),
    };
    let key = keys::host(&host.host);
    let mut c = etcd().await;

    // Start the lease loop, like the agent does.
    let (tx, mut rx) = watch::channel(None);
    let task = tokio::spawn(run_lease_loop(endpoints(), host.clone(), tx, last_renewed_now()));

    // Within 2 s we hold a lease and the key is there.
    tokio::time::timeout(Duration::from_secs(2), rx.wait_for(|l| l.is_some()))
        .await
        .expect("no lease within 2 s")
        .unwrap();
    assert!(
        key_exists(&mut c, &key).await,
        "host key should exist while the agent runs"
    );

    // Still there after 7 s: the renewals keep it alive past the 5 s TTL.
    tokio::time::sleep(Duration::from_secs(7)).await;
    assert!(
        key_exists(&mut c, &key).await,
        "renewals should keep the key alive"
    );

    // "Kill" the agent. Nobody renews, so etcd deletes the key within ~5 s.
    task.abort();
    for _ in 0..14 {
        tokio::time::sleep(Duration::from_millis(500)).await;
        if !key_exists(&mut c, &key).await {
            return; // gone, as expected
        }
    }
    panic!("host key still exists 7 s after the agent stopped");
}
