pub const HOSTS_PREFIX: &str = "/minirds/hosts/";
pub const CLUSTERS_PREFIX: &str = "/minirds/clusters/";
pub const WORKFLOWS_PREFIX: &str = "/minirds/workflows/";
pub const LEADER: &str = "/minirds/controller/leader";

pub fn host(h: &str) -> String {
    format!("{HOSTS_PREFIX}{h}")
}
pub fn spec(c: &str) -> String {
    format!("{CLUSTERS_PREFIX}{c}/spec")
}
pub fn topology(c: &str) -> String {
    format!("{CLUSTERS_PREFIX}{c}/topology")
}
pub fn status(c: &str, i: &str) -> String {
    format!("{CLUSTERS_PREFIX}{c}/status/{i}")
}
pub fn status_prefix(c: &str) -> String {
    format!("{CLUSTERS_PREFIX}{c}/status/")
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
}
