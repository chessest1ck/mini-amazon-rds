//! etcd key layout.
//!
//! Which keys use an etcd lease (a leased key is deleted when its lease expires):
//!
//! | Key | Lease |
//! |---|---|
//! | `hosts/{h}` | the agent's lease, so a dead agent disappears on its own |
//! | `clusters/{c}/spec`, `clusters/{c}/topology` | none |
//! | `clusters/{c}/primary` | none, the value is the primary's instance id as plain text |
//! | `clusters/{c}/status/{i}` | none, see below |
//! | `workflows/{id}` | none |
//! | `locks/failover/{c}`, `controller/leader` | the controller's session lease |
//! | `commands/{h}/{i}` | none, the reconciler owns and rewrites them |
//!
//! `status/{i}` has no lease on purpose. The controller needs a replica's last
//! LSN during failover, so it must survive an agent restart. A status key
//! existing does not mean its host is alive: check `hosts/{h}` for that.

pub const HOSTS_PREFIX: &str = "/minirds/hosts/";
pub const CLUSTERS_PREFIX: &str = "/minirds/clusters/";
pub const WORKFLOWS_PREFIX: &str = "/minirds/workflows/";
pub const COMMANDS_PREFIX: &str = "/minirds/commands/";
pub const LEADER: &str = "/minirds/controller/leader";

pub fn host(h: &str) -> String {
    format!("{HOSTS_PREFIX}{h}")
}
/// Range prefix for every command addressed to one host. The trailing `/` keeps
/// `h1` from matching `h10`.
pub fn commands_prefix(h: &str) -> String {
    format!("{COMMANDS_PREFIX}{h}/")
}
/// The command key for one instance on one host.
pub fn command(h: &str, i: &str) -> String {
    format!("{}{i}", commands_prefix(h))
}
/// Range prefix for every key of one cluster. Use this to delete a cluster:
/// the trailing `/` keeps `orders` from also matching `orders2` or `orders-eu`.
pub fn cluster_prefix(c: &str) -> String {
    format!("{CLUSTERS_PREFIX}{c}/")
}
/// Extract the cluster id from any key under `CLUSTERS_PREFIX`, e.g.
/// `/minirds/clusters/orders/status/orders-2` -> `orders`. Returns `None` for other keys.
pub fn cluster_of(key: &str) -> Option<&str> {
    let rest = key.strip_prefix(CLUSTERS_PREFIX)?;
    let (id, _) = rest.split_once('/')?;
    if id.is_empty() { None } else { Some(id) }
}
pub fn spec(c: &str) -> String {
    format!("{}spec", cluster_prefix(c))
}
pub fn topology(c: &str) -> String {
    format!("{}topology", cluster_prefix(c))
}
/// The instance id of the cluster's primary, stored as plain text (not JSON). The proxy
/// follows this key.
pub fn primary(c: &str) -> String {
    format!("{}primary", cluster_prefix(c))
}
pub fn status(c: &str, i: &str) -> String {
    format!("{}{i}", status_prefix(c))
}
pub fn status_prefix(c: &str) -> String {
    format!("{}status/", cluster_prefix(c))
}
/// JSON `Vec<BackupInfo>`, newest last. Written by the primary's agent.
pub fn backups(c: &str) -> String {
    format!("{}backups", cluster_prefix(c))
}
/// JSON `BackupRequest`. Written by the API, read by the primary's agent.
pub fn backup_request(c: &str) -> String {
    format!("{}backup_request", cluster_prefix(c))
}
pub fn workflow(id: &str) -> String {
    format!("{WORKFLOWS_PREFIX}{id}")
}
pub fn failover_lock(c: &str) -> String {
    format!("/minirds/locks/failover/{c}")
}

/// A key under `CLUSTERS_PREFIX`, taken apart. The inverse of the builders above.
#[derive(Debug, PartialEq, Eq)]
pub enum ClusterKey<'a> {
    Spec(&'a str),
    Topology(&'a str),
    /// cluster, instance
    Status(&'a str, &'a str),
}

/// `None` for a key of any other shape.
pub fn parse_cluster_key(key: &str) -> Option<ClusterKey<'_>> {
    let (c, rest) = key.strip_prefix(CLUSTERS_PREFIX)?.split_once('/')?;
    match rest.split_once('/') {
        None if rest == "spec" => Some(ClusterKey::Spec(c)),
        None if rest == "topology" => Some(ClusterKey::Topology(c)),
        Some(("status", i)) if !i.contains('/') => Some(ClusterKey::Status(c, i)),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keys_layout() {
        assert_eq!(
            status("orders", "orders-2"),
            "/minirds/clusters/orders/status/orders-2"
        );
        assert_eq!(failover_lock("orders"), "/minirds/locks/failover/orders");
        assert_eq!(primary("orders"), "/minirds/clusters/orders/primary");
    }

    #[test]
    fn cluster_of_extracts_id() {
        assert_eq!(cluster_of(&spec("orders")), Some("orders"));
        assert_eq!(cluster_of(&status("orders", "orders-2")), Some("orders"));
        assert_eq!(cluster_of(CLUSTERS_PREFIX), None);
        assert_eq!(cluster_of("/minirds/clusters//spec"), None);
        assert_eq!(cluster_of(HOSTS_PREFIX), None);
    }

    #[test]
    fn command_keys_and_host_prefix() {
        assert_eq!(command("h1", "orders-0"), "/minirds/commands/h1/orders-0");
        assert_eq!(commands_prefix("h1"), "/minirds/commands/h1/");
        // A prefix for host h1 must not match host h10.
        assert!(!command("h10", "x-0").starts_with(&commands_prefix("h1")));
        assert!(command("h1", "x-0").starts_with(&commands_prefix("h1")));
    }

    #[test]
    fn parse_cluster_key_inverts_the_builders() {
        assert_eq!(parse_cluster_key(&spec("orders")), Some(ClusterKey::Spec("orders")));
        assert_eq!(parse_cluster_key(&topology("orders")), Some(ClusterKey::Topology("orders")));
        assert_eq!(
            parse_cluster_key(&status("orders", "orders-2")),
            Some(ClusterKey::Status("orders", "orders-2"))
        );
        for other in ["/minirds/clusters/zzz", "/minirds/clusters/c/x/y", "/minirds/clusters/c/status/a/b", LEADER] {
            assert_eq!(parse_cluster_key(other), None, "{other}");
        }
    }

    #[test]
    fn backup_keys_are_not_parsed_as_cluster_keys() {
        assert_eq!(backups("orders"), "/minirds/clusters/orders/backups");
        assert_eq!(backup_request("orders"), "/minirds/clusters/orders/backup_request");
        assert_eq!(parse_cluster_key(&backups("orders")), None);
        assert_eq!(parse_cluster_key(&backup_request("orders")), None);
        assert_eq!(cluster_of(&backups("orders")), Some("orders"));
    }

    #[test]
    fn cluster_prefix_covers_only_its_own_cluster() {
        let p = cluster_prefix("orders");
        assert_eq!(p, "/minirds/clusters/orders/");
        for key in [
            spec("orders"),
            topology("orders"),
            primary("orders"),
            status("orders", "orders-0"),
        ] {
            assert!(key.starts_with(&p), "{key}");
        }
        for other in ["orders2", "orders-eu"] {
            for key in [spec(other), topology(other), status(other, "x-0")] {
                assert!(!key.starts_with(&p), "{key}");
            }
        }
    }
}
