//! etcd key layout.
//!
//! Which keys use an etcd lease (a leased key is deleted when its lease expires):
//!
//! | Key | Lease |
//! |---|---|
//! | `hosts/{h}` | the agent's lease, so a dead agent disappears on its own |
//! | `clusters/{c}/spec`, `clusters/{c}/topology` | none |
//! | `clusters/{c}/status/{i}` | none, see below |
//! | `workflows/{id}` | none |
//! | `locks/failover/{c}`, `controller/leader` | the controller's session lease |
//!
//! `status/{i}` has no lease on purpose. The controller needs a replica's last
//! LSN during failover, so it must survive an agent restart. A status key
//! existing does not mean its host is alive: check `hosts/{h}` for that.

pub const HOSTS_PREFIX: &str = "/minirds/hosts/";
pub const CLUSTERS_PREFIX: &str = "/minirds/clusters/";
pub const WORKFLOWS_PREFIX: &str = "/minirds/workflows/";
pub const LEADER: &str = "/minirds/controller/leader";

pub fn host(h: &str) -> String {
    format!("{HOSTS_PREFIX}{h}")
}
/// Range prefix for every key of one cluster. Use this to delete a cluster:
/// the trailing `/` keeps `orders` from also matching `orders2` or `orders-eu`.
pub fn cluster_prefix(c: &str) -> String {
    format!("{CLUSTERS_PREFIX}{c}/")
}
pub fn spec(c: &str) -> String {
    format!("{}spec", cluster_prefix(c))
}
pub fn topology(c: &str) -> String {
    format!("{}topology", cluster_prefix(c))
}
pub fn status(c: &str, i: &str) -> String {
    format!("{}{i}", status_prefix(c))
}
pub fn status_prefix(c: &str) -> String {
    format!("{}status/", cluster_prefix(c))
}
pub fn workflow(id: &str) -> String {
    format!("{WORKFLOWS_PREFIX}{id}")
}
pub fn failover_lock(c: &str) -> String {
    format!("/minirds/locks/failover/{c}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keys_layout() {
        assert_eq!(status("orders", "orders-2"), "/minirds/clusters/orders/status/orders-2");
        assert_eq!(failover_lock("orders"), "/minirds/locks/failover/orders");
    }

    #[test]
    fn cluster_prefix_covers_only_its_own_cluster() {
        let p = cluster_prefix("orders");
        assert_eq!(p, "/minirds/clusters/orders/");
        for key in [spec("orders"), topology("orders"), status("orders", "orders-0")] {
            assert!(key.starts_with(&p), "{key}");
        }
        for other in ["orders2", "orders-eu"] {
            for key in [spec(other), topology(other), status(other, "x-0")] {
                assert!(!key.starts_with(&p), "{key}");
            }
        }
    }
}
