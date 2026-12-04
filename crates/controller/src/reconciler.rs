//! Reconciler skeleton. Step 1: observe and log desired vs actual state. It takes no actions yet.
//!
//! Design: level-triggered. Every wake-up (a watch event or the 5 s tick) re-reads all
//! clusters and their instance statuses. The watch only makes the loop react sooner;
//! the timer means a missed watch event is caught on the next tick.

use std::collections::HashSet;
use std::ops::RangeInclusive;
use std::time::Duration;

use common::{Role, keys};
use etcd_client::{Client, WatchOptions, WatchStream};
use tracing::{info, warn};

use crate::{plan, store};

const TICK: Duration = Duration::from_secs(5);

enum Wake {
    Tick,
    Event,
    WatchBroken,
}

pub async fn run(client: Client, port_range: RangeInclusive<u16>) {
    let mut tick = tokio::time::interval(TICK);
    let mut watch: Option<WatchStream> = None;

    loop {
        if watch.is_none() {
            watch = open_watch(&client).await;
        }

        let wake = match watch.as_mut() {
            Some(stream) => tokio::select! {
                _ = tick.tick() => Wake::Tick,
                msg = stream.message() => match msg {
                    Ok(Some(_)) => Wake::Event,
                    Ok(None) => { warn!("watch stream ended"); Wake::WatchBroken }
                    Err(e) => { warn!("watch error: {e}"); Wake::WatchBroken }
                },
            },
            None => {
                tick.tick().await;
                Wake::Tick
            }
        };

        if let Wake::WatchBroken = wake {
            // Re-created at the top of the next loop. The timer keeps us going meanwhile.
            watch = None;
        }
        reconcile_all(&client, &port_range).await;
    }
}

async fn open_watch(client: &Client) -> Option<WatchStream> {
    let mut watch_client = client.watch_client();
    match watch_client
        .watch(
            keys::CLUSTERS_PREFIX,
            Some(WatchOptions::new().with_prefix()),
        )
        .await
    {
        Ok(stream) => {
            info!(prefix = keys::CLUSTERS_PREFIX, "watching for changes");
            Some(stream)
        }
        Err(e) => {
            warn!("could not start watch: {e}");
            None
        }
    }
}

async fn reconcile_all(client: &Client, port_range: &RangeInclusive<u16>) {
    let clusters = match store::list_clusters(client).await {
        Ok(c) => c,
        Err(e) => {
            warn!("reconcile: could not list clusters: {e}");
            return;
        }
    };
    // Read once per pass. A status key existing does not mean its host is alive.
    let live = match store::list_live_hosts(client).await {
        Ok(h) => h,
        Err(e) => {
            warn!("reconcile: could not list live hosts: {e}");
            return;
        }
    };
    let live_ids: HashSet<&str> = live.iter().map(|h| h.host.as_str()).collect();
    let commands = match store::list_all_commands(client).await {
        Ok(c) => c,
        Err(e) => {
            warn!("reconcile: could not list commands: {e}");
            return;
        }
    };

    // Ports held by any cluster, including ones being deleted. Grows as this pass assigns more.
    let mut used_ports: HashSet<u16> = clusters.iter().filter_map(|c| c.writer_port).collect();

    for rec in clusters {
        let id = rec.spec.id.clone();
        let statuses = match store::list_instance_status(client, &id).await {
            Ok(s) => s,
            Err(e) => {
                warn!(cluster = %id, "reconcile: could not read instance status: {e}");
                continue;
            }
        };

        let reachable = statuses
            .iter()
            .filter(|s| s.db_reachable && live_ids.contains(s.host.as_str()))
            .count();
        let primary = statuses
            .iter()
            .find(|s| s.role == Role::Primary)
            .map(|s| s.instance.as_str());

        info!(
            cluster = %id,
            phase = ?rec.phase,
            deleting = rec.spec.deleting,
            desired_replicas = rec.spec.replicas,
            actual_instances = statuses.len(),
            live_hosts = live.len(),
            reachable,
            primary = ?primary,
            "reconcile: desired vs actual"
        );

        let (topo, rev) = match store::get_topology(client, &id).await {
            Ok(Some(found)) => found,
            Ok(None) => {
                warn!(cluster = %id, "reconcile: spec has no topology; skipping");
                continue;
            }
            Err(e) => {
                warn!(cluster = %id, "reconcile: could not read topology: {e}");
                continue;
            }
        };

        let free_port = plan::lowest_free_port(port_range, &used_ports);
        if free_port.is_none() && topo.writer_port == 0 && !rec.spec.deleting {
            warn!(cluster = %id, range = ?port_range, "reconcile: no free writer port");
        }
        let plan = plan::plan(&rec.spec, &topo, &statuses, &live, &commands, free_port);
        if !plan.changed {
            continue;
        }
        match store::apply_plan(client, &id, rev, &plan).await {
            Ok(true) => {
                if plan.topology.writer_port != 0 {
                    used_ports.insert(plan.topology.writer_port);
                }
                info!(
                    cluster = %id,
                    phase = ?plan.topology.phase,
                    writer_port = plan.topology.writer_port,
                    commands = plan.commands.len(),
                    deletes = plan.delete_keys.len(),
                    "reconcile: applied plan"
                );
            }
            // The topology changed after we read it. The next tick plans again from fresh data.
            Ok(false) => info!(cluster = %id, "reconcile: topology changed; retrying next tick"),
            Err(e) => warn!(cluster = %id, "reconcile: could not apply plan: {e}"),
        }
    }
}
