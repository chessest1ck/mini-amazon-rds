//! minirds-agent: runs on every host, next to its Postgres containers.
//!
//! Settings come from environment variables (set in deploy/docker-compose.yml):
//! - MINIRDS_HOST       this host's name, e.g. host1 (required)
//! - MINIRDS_AGENT_URL  where the controller can reach this agent (default http://{host}:7000)
//! - MINIRDS_ETCD       comma-separated etcd endpoints (default http://127.0.0.1:2379)
//! - AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY, AWS_ENDPOINT  passed to every Postgres container for WAL-G
//! - MINIRDS_BACKUP_INTERVAL_SECS  time between scheduled backups (default 3600)

use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Context, Result};
use common::HostInfo;
use etcd_client::Client;
use minirds_agent::cleanup::run_cleanup_loop;
use minirds_agent::backups::run_backup_loop;
use minirds_agent::commands::{S3Env, run_command_loop};
use minirds_agent::fence::run_fence_loop;
use minirds_agent::heartbeat::{last_renewed_now, run_lease_loop};
use minirds_agent::runtime::Runtime;
use minirds_agent::selffence::{find_locked_primaries, run_self_fence_loop};
use minirds_agent::status::{run_status_loop, seed_epoch_seen};
use minirds_agent::sync::run_sync_loop;
use tokio::sync::watch;
use tracing::{error, info, warn};
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> Result<()> {
    // Log messages to the terminal. RUST_LOG=debug shows more.
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    // 1. Read settings.
    let host = std::env::var("MINIRDS_HOST").context("MINIRDS_HOST must be set, e.g. host1")?;
    let agent_url =
        std::env::var("MINIRDS_AGENT_URL").unwrap_or_else(|_| format!("http://{host}:7000"));
    let endpoints: Vec<String> = std::env::var("MINIRDS_ETCD")
        .unwrap_or_else(|_| "http://127.0.0.1:2379".into())
        .split(',')
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect();

    // 2. Connect to etcd (retry: etcd may still be starting) and to Docker.
    let mut client = connect_etcd(&endpoints).await;
    let rt = Runtime::connect_local()?;
    info!(%host, ?endpoints, "agent starting");

    // 3. Remember which local primaries are legitimate (see seed_epoch_seen).
    let seen = match seed_epoch_seen(&mut client, &rt, &host).await {
        Ok(seen) => seen,
        Err(e) => {
            warn!(error = %e, "could not read topologies at startup, starting with no epochs");
            Default::default()
        }
    };
    let epoch_seen = Arc::new(Mutex::new(seen));
    // Primaries that are still read-only from before this agent restarted.
    // They start out as "locked by me", so the self-fence loop unlocks the ones
    // that are still the rightful primary, and the rest stay locked.
    let locked = match find_locked_primaries(&rt, &host).await {
        Ok(locked) => locked,
        Err(e) => {
            warn!(error = %e, "could not check for read-only primaries at startup");
            Default::default()
        }
    };
    let fenced = Arc::new(Mutex::new(locked.clone()));

    // 4. Start the eight loops: "I'm alive", "here's what I see",
    //    "do what the controller says", "lock stale primaries",
    //    "clear away leftovers from deleted clusters",
    //    "keep each primary's sync setting right",
    //    "lock my own primaries if I lose etcd",
    //    "back up my primaries".
    let s3 = S3Env::from_env();
    let (lease_tx, _lease_rx) = watch::channel(None);
    let last_renewed = last_renewed_now();
    let info = HostInfo {
        host: host.clone(),
        agent_url,
    };
    let lease = tokio::spawn(run_lease_loop(client.clone(), info, lease_tx, last_renewed.clone()));
    let status = tokio::spawn(run_status_loop(
        client.clone(),
        rt.clone(),
        host.clone(),
        epoch_seen.clone(),
        fenced.clone(),
    ));
    let fence = tokio::spawn(run_fence_loop(
        client.clone(),
        rt.clone(),
        host.clone(),
        epoch_seen.clone(),
        fenced.clone(),
    ));
    let self_fence = tokio::spawn(run_self_fence_loop(
        client.clone(),
        rt.clone(),
        host.clone(),
        last_renewed,
        epoch_seen.clone(),
        fenced.clone(),
        locked,
    ));
    let sync = tokio::spawn(run_sync_loop(client.clone(), rt.clone(), host.clone()));
    let cleanup = tokio::spawn(run_cleanup_loop(client.clone(), rt.clone(), host.clone()));
    let backups = tokio::spawn(run_backup_loop(
        client.clone(),
        rt.clone(),
        host.clone(),
        fenced.clone(),
    ));
    let commands = tokio::spawn(run_command_loop(client, rt, host, epoch_seen, s3));

    // 5. Run until a loop stops (it shouldn't) or someone presses Ctrl+C / docker stop.
    tokio::select! {
        r = lease => error!(?r, "lease loop stopped"),
        r = status => error!(?r, "status loop stopped"),
        r = commands => error!(?r, "command loop stopped"),
        r = fence => error!(?r, "fence loop stopped"),
        r = cleanup => error!(?r, "cleanup loop stopped"),
        r = sync => error!(?r, "sync loop stopped"),
        r = backups => error!(?r, "backup loop stopped"),
        r = self_fence => error!(?r, "self-fence loop stopped"),
        _ = shutdown_signal() => info!("shutting down"),
    }
    Ok(())
}

async fn connect_etcd(endpoints: &[String]) -> Client {
    loop {
        match Client::connect(endpoints, None).await {
            Ok(c) => return c,
            Err(e) => {
                warn!(error = %e, "etcd not reachable yet, retrying in 1 s");
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        }
    }
}

/// Ctrl+C, or SIGTERM (what `docker stop` sends).
async fn shutdown_signal() {
    let ctrl_c = tokio::signal::ctrl_c();
    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        .expect("install SIGTERM handler");
    tokio::select! {
        _ = ctrl_c => {}
        _ = term.recv() => {}
    }
}
