use etcd_client::{Client, ConnectOptions};

/// Connect to the etcd cluster. `etcd_client::Client` is cheap to clone, so callers
/// should clone it rather than wrap it in a lock.
pub async fn connect(endpoints: &[String]) -> Result<Client, etcd_client::Error> {
    let options = ConnectOptions::new();
    Client::connect(endpoints, Some(options)).await
}
