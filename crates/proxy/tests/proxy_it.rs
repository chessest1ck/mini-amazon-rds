//! Needs a real etcd (`MINIRDS_ETCD`, default http://127.0.0.1:2379). Run with `--ignored`.
//! The proxy lists every cluster under /minirds/clusters/, so tests run one at a time.

use common::keys;
use common::store::{Store, endpoints_from_env};
use common::{ClusterPhase, InstanceId, InstanceStatus, Role, Topology};
use minirds_proxy::server::{ProxyConfig, run};
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;

static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn etcd_ep() -> String {
    endpoints_from_env().remove(0) // one endpoint: the relay test forwards to it
}

async fn store_at(ep: &str) -> Store {
    Store::connect(&[ep.to_string()]).await.expect("connect etcd")
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port()
}

/// Fake PostgreSQL: sends "<name>\n" on connect, then echoes.
struct Backend {
    addr: String,
    conns: Arc<AtomicUsize>,
    bytes: Arc<AtomicUsize>,
    task: JoinHandle<()>,
}

impl Drop for Backend {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn backend(name: &str) -> Backend {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap().to_string();
    let conns = Arc::new(AtomicUsize::new(0));
    let bytes = Arc::new(AtomicUsize::new(0));
    let (c, b, name) = (conns.clone(), bytes.clone(), name.to_string());
    let task = tokio::spawn(async move {
        loop {
            let Ok((mut s, _)) = l.accept().await else { return };
            c.fetch_add(1, Ordering::SeqCst);
            let (b, name) = (b.clone(), name.clone());
            tokio::spawn(async move {
                if s.write_all(format!("{name}\n").as_bytes()).await.is_err() {
                    return;
                }
                let mut buf = [0u8; 1024];
                while let Ok(n) = s.read(&mut buf).await {
                    if n == 0 {
                        return;
                    }
                    b.fetch_add(n, Ordering::SeqCst);
                    if s.write_all(&buf[..n]).await.is_err() {
                        return;
                    }
                }
            });
        }
    });
    Backend { addr, conns, bytes, task }
}

/// Deletes the test cluster's keys even when the test panics.
struct Cleanup {
    ep: String,
    prefix: String,
}

impl Drop for Cleanup {
    fn drop(&mut self) {
        let (ep, prefix) = (self.ep.clone(), self.prefix.clone());
        std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
            rt.block_on(async {
                if let Err(e) = store_at(&ep).await.delete_prefix(&prefix).await {
                    eprintln!("cleanup of {prefix} failed: {e}");
                }
            });
        })
        .join()
        .unwrap();
    }
}

struct Env {
    store: Store,
    cluster: String,
    port: u16,
    addrs: Arc<Mutex<HashMap<InstanceId, String>>>,
    proxy: JoinHandle<()>,
    _cleanup: Cleanup,
    _serial: tokio::sync::MutexGuard<'static, ()>,
}

impl Drop for Env {
    fn drop(&mut self) {
        self.proxy.abort();
    }
}

async fn start(proxy_etcd: &str, stale_after: Duration) -> Env {
    let serial = SERIAL.lock().await;
    let store = store_at(&etcd_ep()).await;
    let n = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos();
    let cluster = format!("it{n:x}");
    let cleanup = Cleanup { ep: etcd_ep(), prefix: keys::cluster_prefix(&cluster) };
    let addrs: Arc<Mutex<HashMap<InstanceId, String>>> = Default::default();
    let a = addrs.clone();
    let cfg = ProxyConfig {
        listen_host: "127.0.0.1".into(),
        addr_of: Arc::new(move |i: &InstanceId| {
            a.lock().unwrap().get(i).cloned().unwrap_or_else(|| "127.0.0.1:1".into())
        }),
        stale_after,
    };
    let proxy_store = store_at(proxy_etcd).await;
    let proxy = tokio::spawn(async move {
        if let Err(e) = run(proxy_store, cfg).await {
            panic!("proxy stopped: {e:#}");
        }
    });
    Env { store, cluster, port: free_port(), addrs, proxy, _cleanup: cleanup, _serial: serial }
}

impl Env {
    fn register(&self, name: &str, b: &Backend) {
        self.addrs.lock().unwrap().insert(name.into(), b.addr.clone());
    }

    async fn topo(&self, epoch: u64, primary: Option<&str>, phase: ClusterPhase, port: u16) {
        let t = Topology {
            phase,
            epoch,
            primary: primary.map(Into::into),
            members: vec![],
            sync_names: vec![],
            writer_port: port,
            next_ordinal: 2,
        };
        self.store.put(&keys::topology(&self.cluster), &t, None).await.unwrap();
    }

    async fn status(&self, instance: &str, role: Role, epoch_seen: u64, lsn: u64) {
        let s = InstanceStatus {
            instance: instance.into(),
            host: "h1".into(),
            role,
            db_reachable: true,
            receive_lsn: lsn,
            replay_lsn: lsn,
            timeline: 1,
            epoch_seen,
            upstream: None,
            reported_at: chrono::Utc::now(),
        };
        self.store.put(&keys::status(&self.cluster, instance), &s, None).await.unwrap();
    }
}

/// Connects once and reads the backend's greeting. `None` = closed without data.
async fn greeting(port: u16) -> Option<String> {
    let mut s = TcpStream::connect(("127.0.0.1", port)).await.ok()?;
    read_line(&mut s).await
}

async fn read_line(s: &mut TcpStream) -> Option<String> {
    let mut out = Vec::new();
    let mut b = [0u8; 1];
    let r = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            match s.read(&mut b).await {
                Ok(1) if b[0] == b'\n' => return Some(()),
                Ok(1) => out.push(b[0]),
                _ => return None,
            }
        }
    })
    .await
    .expect("timed out waiting for data or close");
    r.map(|_| String::from_utf8(out).unwrap())
}

async fn wait_greeting(port: u16, want: &str, within: Duration) -> TcpStream {
    let end = Instant::now() + within;
    loop {
        if let Ok(mut s) = TcpStream::connect(("127.0.0.1", port)).await
            && read_line(&mut s).await.as_deref() == Some(want)
        {
            return s;
        }
        assert!(Instant::now() < end, "never reached {want} on port {port}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// True when the peer closed (EOF or reset) within `within`.
async fn closed_within(s: &mut TcpStream, within: Duration) -> bool {
    let mut b = [0u8; 64];
    match tokio::time::timeout(within, s.read(&mut b)).await {
        Ok(Ok(0)) | Ok(Err(_)) => true,
        Ok(Ok(_)) => panic!("unexpected data on a connection that should be closed"),
        Err(_) => false,
    }
}

async fn echo(s: &mut TcpStream) {
    s.write_all(b"ping\n").await.unwrap();
    assert_eq!(read_line(s).await.as_deref(), Some("ping"));
}

const FRESH: Duration = Duration::from_secs(5);

#[tokio::test]
#[ignore]
async fn forwards_to_primary_both_ways() {
    let env = start(&etcd_ep(), FRESH).await;
    let a = backend("a").await;
    env.register("a", &a);
    env.status("a", Role::Primary, 1, 10).await;
    env.topo(1, Some("a"), ClusterPhase::Available, env.port).await;
    let mut s = wait_greeting(env.port, "a", Duration::from_secs(5)).await;
    echo(&mut s).await;
    echo(&mut s).await;
}

#[tokio::test]
#[ignore]
async fn failover_moves_new_connections_and_drops_old() {
    let env = start(&etcd_ep(), FRESH).await;
    let (a, b) = (backend("a").await, backend("b").await);
    env.register("a", &a);
    env.register("b", &b);
    env.status("a", Role::Primary, 1, 10).await;
    env.topo(1, Some("a"), ClusterPhase::Available, env.port).await;
    let mut old = wait_greeting(env.port, "a", Duration::from_secs(5)).await;
    echo(&mut old).await;

    // bump_epoch: primary None
    env.topo(2, None, ClusterPhase::FailingOver, env.port).await;
    assert!(closed_within(&mut old, Duration::from_secs(2)).await, "old connection survived");
    assert_eq!(greeting(env.port).await, None, "connection during primary None got data");

    // set_writer: b becomes primary
    env.status("b", Role::Primary, 2, 11).await;
    env.topo(2, Some("b"), ClusterPhase::Available, env.port).await;
    let mut new = wait_greeting(env.port, "b", Duration::from_secs(5)).await;
    echo(&mut new).await;
    assert_eq!(a.conns.load(Ordering::SeqCst), 1, "a must not see new connections");
}

#[tokio::test]
#[ignore]
async fn stale_epoch_seen_is_refused() {
    let env = start(&etcd_ep(), FRESH).await;
    let a = backend("a").await;
    env.register("a", &a);
    env.status("a", Role::Primary, 1, 10).await; // epoch_seen 1 < topology epoch 2
    env.topo(2, Some("a"), ClusterPhase::Available, env.port).await;
    tokio::time::sleep(Duration::from_millis(2500)).await;
    for _ in 0..3 {
        assert_eq!(greeting(env.port).await, None);
    }
    assert_eq!(a.conns.load(Ordering::SeqCst), 0, "stale primary was dialed");
    assert_eq!(a.bytes.load(Ordering::SeqCst), 0);
    env.status("a", Role::Primary, 2, 12).await;
    wait_greeting(env.port, "a", Duration::from_secs(5)).await;
}

#[tokio::test]
#[ignore]
async fn status_change_keeps_open_connection() {
    let env = start(&etcd_ep(), FRESH).await;
    let a = backend("a").await;
    env.register("a", &a);
    env.status("a", Role::Primary, 1, 10).await;
    env.topo(1, Some("a"), ClusterPhase::Creating, env.port).await;
    let mut s = wait_greeting(env.port, "a", Duration::from_secs(5)).await;
    env.status("a", Role::Primary, 1, 99).await;
    env.topo(1, Some("a"), ClusterPhase::Available, env.port).await;
    tokio::time::sleep(Duration::from_millis(2500)).await;
    echo(&mut s).await;
}

#[tokio::test]
#[ignore]
async fn deleted_cluster_closes_listener() {
    let env = start(&etcd_ep(), FRESH).await;
    let a = backend("a").await;
    env.register("a", &a);
    env.status("a", Role::Primary, 1, 10).await;
    env.topo(1, Some("a"), ClusterPhase::Available, env.port).await;
    let mut s = wait_greeting(env.port, "a", Duration::from_secs(5)).await;
    env.store.delete_prefix(&keys::cluster_prefix(&env.cluster)).await.unwrap();
    assert!(closed_within(&mut s, Duration::from_secs(2)).await, "open connection survived delete");
    let end = Instant::now() + Duration::from_secs(3);
    while TcpStream::connect(("127.0.0.1", env.port)).await.is_ok() {
        assert!(Instant::now() < end, "listener still open after delete");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// TCP relay to etcd that the test can cut.
struct Relay {
    port: u16,
    accept: JoinHandle<()>,
    conns: Arc<Mutex<Vec<JoinHandle<()>>>>,
}

impl Relay {
    async fn start(target: String) -> Relay {
        let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = l.local_addr().unwrap().port();
        let conns: Arc<Mutex<Vec<JoinHandle<()>>>> = Default::default();
        let c = conns.clone();
        let accept = tokio::spawn(async move {
            while let Ok((mut down, _)) = l.accept().await {
                let target = target.clone();
                let h = tokio::spawn(async move {
                    if let Ok(mut up) = TcpStream::connect(target).await {
                        let _ = tokio::io::copy_bidirectional(&mut down, &mut up).await;
                    }
                });
                c.lock().unwrap().push(h);
            }
        });
        Relay { port, accept, conns }
    }

    /// Close the listener and kill every relayed connection.
    fn cut(&self) {
        self.accept.abort();
        for h in self.conns.lock().unwrap().drain(..) {
            h.abort();
        }
    }
}

#[tokio::test]
#[ignore]
async fn fails_closed_when_etcd_is_unreachable() {
    let ep = etcd_ep();
    let relay = Relay::start(ep.trim_start_matches("http://").to_string()).await;
    let env = start(&format!("http://127.0.0.1:{}", relay.port), Duration::from_secs(2)).await;
    let a = backend("a").await;
    env.register("a", &a);
    env.status("a", Role::Primary, 1, 10).await;
    env.topo(1, Some("a"), ClusterPhase::Available, env.port).await;
    let mut s = wait_greeting(env.port, "a", Duration::from_secs(5)).await;
    echo(&mut s).await;

    relay.cut();
    // stale_after 2 s, plus up to one 2 s list timeout, plus slack
    assert!(closed_within(&mut s, Duration::from_secs(6)).await, "connection survived etcd loss");
    assert_eq!(greeting(env.port).await, None, "new connection got data while etcd is unreachable");
    let before = a.conns.load(Ordering::SeqCst);
    assert_eq!(greeting(env.port).await, None);
    assert_eq!(a.conns.load(Ordering::SeqCst), before, "backend dialed while stale");
}

async fn put_raw(key: &str, bytes: &str) {
    let mut c = etcd_client::Client::connect([etcd_ep()], None).await.unwrap();
    c.put(key, bytes, None).await.unwrap();
}

#[tokio::test]
#[ignore]
async fn malformed_keys_do_not_block_other_clusters() {
    let env = start(&etcd_ep(), FRESH).await;
    let other = format!("{}x", env.cluster);
    let _other_cleanup = Cleanup { ep: etcd_ep(), prefix: keys::cluster_prefix(&other) };
    let a = backend("a").await;
    env.register("a", &a);
    // not JSON at all: another cluster's topology, and spec + status of this one
    put_raw(&keys::topology(&other), "this is {not json").await;
    put_raw(&keys::spec(&env.cluster), "\u{1}\u{2} garbage").await;
    put_raw(&keys::status(&env.cluster, "zz-9"), "<<<").await;
    env.status("a", Role::Primary, 1, 10).await;
    env.topo(1, Some("a"), ClusterPhase::Available, env.port).await;
    let mut s = wait_greeting(env.port, "a", Duration::from_secs(5)).await;
    echo(&mut s).await;
    // still fine after several refreshes
    tokio::time::sleep(Duration::from_millis(2500)).await;
    echo(&mut s).await;
    assert_eq!(greeting(env.port).await.as_deref(), Some("a"));
}

#[tokio::test]
#[ignore]
async fn status_only_changes_keep_open_connections_but_refuse_new_ones() {
    let env = start(&etcd_ep(), FRESH).await;
    let a = backend("a").await;
    env.register("a", &a);
    env.status("a", Role::Primary, 1, 10).await;
    env.topo(1, Some("a"), ClusterPhase::Available, env.port).await;
    let mut open = wait_greeting(env.port, "a", Duration::from_secs(5)).await;
    echo(&mut open).await;
    let settle = Duration::from_millis(1800); // more than one refresh

    for role in [Role::Unknown, Role::Fenced, Role::Stopped, Role::Replica] {
        env.status("a", role, 1, 11).await;
        tokio::time::sleep(settle).await;
        echo(&mut open).await;
        assert_eq!(greeting(env.port).await, None, "new connection admitted with role {role:?}");
    }
    env.status("a", Role::Primary, 0, 12).await; // epoch_seen stale
    tokio::time::sleep(settle).await;
    echo(&mut open).await;
    assert_eq!(greeting(env.port).await, None, "new connection admitted with stale epoch_seen");

    env.store.delete(&keys::status(&env.cluster, "a")).await.unwrap();
    tokio::time::sleep(settle).await;
    echo(&mut open).await;
    assert_eq!(greeting(env.port).await, None, "new connection admitted without a status");

    env.status("a", Role::Primary, 1, 13).await;
    let mut fresh = wait_greeting(env.port, "a", Duration::from_secs(5)).await;
    echo(&mut fresh).await;
    echo(&mut open).await;

    // a new epoch is not a status change: every old connection goes
    env.topo(2, Some("a"), ClusterPhase::Available, env.port).await;
    assert!(closed_within(&mut open, Duration::from_secs(2)).await, "old epoch connection survived");
    assert!(closed_within(&mut fresh, Duration::from_secs(2)).await, "old epoch connection survived");
}
