use common::store::Store;
use common::{ClusterSpec, ReplicationMode};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

static COUNTER: AtomicU64 = AtomicU64::new(0);

async fn store() -> Store {
    let eps: Vec<String> = std::env::var("MINIRDS_ETCD")
        .unwrap_or_else(|_| "http://127.0.0.1:2379".into())
        .split(',')
        .map(|s| s.trim().to_string())
        .collect();
    Store::connect(&eps).await.expect("connect etcd")
}

fn prefix() -> String {
    let n = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let c = COUNTER.fetch_add(1, Ordering::Relaxed);
    format!("/minirds-test/{}-{n}-{c}/", std::process::id())
}

fn spec(replicas: u32) -> ClusterSpec {
    ClusterSpec {
        id: "orders".into(),
        replicas,
        mode: ReplicationMode::Sync,
        restore: None,
        deleting: false,
    }
}

#[tokio::test]
#[ignore]
async fn put_get_roundtrip() {
    let s = store().await;
    let p = prefix();
    let k = format!("{p}spec");
    s.put(&k, &spec(2), None).await.unwrap();
    let got = s.get::<ClusterSpec>(&k).await.unwrap().unwrap();
    assert_eq!(got.value, spec(2));
    assert!(got.mod_revision > 0);
    let listed = s.list::<ClusterSpec>(&p).await.unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].0, k);
    s.delete_prefix(&p).await.unwrap();
}

#[tokio::test]
#[ignore]
async fn cas_conflict() {
    let s = store().await;
    let p = prefix();
    let k = format!("{p}spec");
    s.put(&k, &spec(1), None).await.unwrap();
    let r = s.get::<ClusterSpec>(&k).await.unwrap().unwrap().mod_revision;
    assert!(s.cas(&k, r, &spec(2)).await.unwrap());
    assert!(!s.cas(&k, r, &spec(3)).await.unwrap());
    assert_eq!(s.get::<ClusterSpec>(&k).await.unwrap().unwrap().value, spec(2));
    s.delete_prefix(&p).await.unwrap();
}

#[tokio::test]
#[ignore]
async fn cas_create_only() {
    let s = store().await;
    let p = prefix();
    let k = format!("{p}new");
    assert!(s.cas(&k, 0, &spec(1)).await.unwrap());
    assert!(!s.cas(&k, 0, &spec(1)).await.unwrap());
    s.delete_prefix(&p).await.unwrap();
}

#[tokio::test]
#[ignore]
async fn create_all_atomic() {
    let s = store().await;
    let p = prefix();
    let (k1, k2) = (format!("{p}k1"), format!("{p}k2"));
    s.put(&k2, &spec(1), None).await.unwrap();
    let kvs = vec![
        (k1.clone(), serde_json::to_value(spec(1)).unwrap()),
        (k2.clone(), serde_json::to_value(spec(2)).unwrap()),
    ];
    assert!(!s.create_all(&kvs).await.unwrap());
    assert!(s.get::<ClusterSpec>(&k1).await.unwrap().is_none());
    s.delete(&k2).await.unwrap();
    assert!(s.create_all(&kvs).await.unwrap());
    assert!(s.get::<ClusterSpec>(&k1).await.unwrap().is_some());
    s.delete_prefix(&p).await.unwrap();
}

#[tokio::test]
#[ignore]
async fn lease_expiry_deletes_key() {
    let s = store().await;
    let p = prefix();
    let k = format!("{p}leased");
    let lease = s.grant_lease(2).await.unwrap();
    s.put(&k, &spec(1), Some(lease)).await.unwrap();
    assert!(s.get::<ClusterSpec>(&k).await.unwrap().is_some());
    tokio::time::sleep(Duration::from_millis(3500)).await;
    assert!(s.get::<ClusterSpec>(&k).await.unwrap().is_none());
    assert_eq!(s.keepalive_once(lease).await.unwrap(), 0);
    s.delete_prefix(&p).await.unwrap();
}

#[tokio::test]
#[ignore]
async fn keepalive_returns_ttl() {
    let s = store().await;
    let lease = s.grant_lease(5).await.unwrap();
    let ttl = s.keepalive_once(lease).await.unwrap();
    assert!(ttl > 0 && ttl <= 5);
}

#[tokio::test]
#[ignore]
async fn watch_fires() {
    let s = store().await;
    let p = prefix();
    let mut rx = s.watch_prefix(&p).await.unwrap();
    s.put(&format!("{p}a"), &spec(1), None).await.unwrap();
    let got = tokio::time::timeout(Duration::from_secs(1), rx.recv()).await;
    assert!(matches!(got, Ok(Some(()))));
    s.delete_prefix(&p).await.unwrap();
}

#[tokio::test]
#[ignore]
async fn lock_and_campaign() {
    let s = store().await;
    let p = prefix();
    let lease = s.grant_lease(10).await.unwrap();
    let lk = s.lock(&format!("{p}lock"), lease).await.unwrap();
    s.unlock(lk).await.unwrap();
    s.campaign(&format!("{p}election"), lease, "me").await.unwrap();
    s.delete_prefix(&p).await.unwrap();
}

#[tokio::test]
#[ignore]
async fn list_raw_returns_non_json_values() {
    let s = store().await;
    let p = prefix();
    s.put(&format!("{p}good"), &spec(1), None).await.unwrap();
    let mut c = etcd_client::Client::connect(["http://127.0.0.1:2379"], None).await.unwrap();
    c.put(format!("{p}bad"), "not {json", None).await.unwrap();
    assert!(s.list::<serde_json::Value>(&p).await.is_err());
    let raw = s.list_raw(&p).await.unwrap();
    assert_eq!(raw.len(), 2);
    let bad = raw.iter().find(|(k, _)| k.ends_with("bad")).unwrap();
    assert_eq!(bad.1, b"not {json");
    s.delete_prefix(&p).await.unwrap();
}
