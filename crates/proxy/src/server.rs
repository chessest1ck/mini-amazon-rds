//! Writer-endpoint proxy. One TCP listener per cluster `writer_port`.
//!
//! Rule: no byte may reach a backend that is not the primary of the epoch last
//! read from etcd. So the proxy
//!   * re-lists etcd on every watch event and every second,
//!   * publishes per cluster the recorded `(epoch, primary)` and whether `route` approves it,
//!   * admits only routable ids, drops an open connection only when its id
//!     changes, and re-checks after dialing, before forwarding,
//!   * fails closed (publishes CLOSED everywhere) when no list has succeeded
//!     for `stale_after`, measured from the start of the last good list.

use crate::routing::{Route, route};
use anyhow::{Context, Result};
use common::keys::CLUSTERS_PREFIX;
use common::store::Store;
use common::{ClusterId, InstanceId, InstanceStatus, Topology};
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio::task::JoinHandle;

const LIST_TIMEOUT: Duration = Duration::from_secs(2);
const DIAL_TIMEOUT: Duration = Duration::from_secs(2);
const REFRESH_EVERY: Duration = Duration::from_secs(1);
const WATCHDOG_EVERY: Duration = Duration::from_millis(100);

pub struct ProxyConfig {
    pub listen_host: String,
    pub addr_of: Arc<dyn Fn(&InstanceId) -> String + Send + Sync>,
    pub stale_after: Duration,
}

/// What the proxy currently knows about one cluster.
///
/// `id` is the recorded `(epoch, primary)`; it is `None` when there is no
/// primary, the cluster is gone, its topology is unreadable, or the proxy is
/// stale. `routable` additionally says the primary's own status confirms it is
/// primary in this epoch. New connections need both. An open connection is
/// dropped only when `id` changes: a status change is PostgreSQL's and the
/// agent's business, a new epoch or primary is ours.
#[derive(Clone, Debug, PartialEq, Eq, Default)]
struct Published {
    id: Option<(u64, InstanceId)>,
    routable: bool,
}

impl Published {
    /// Nothing may be admitted and every open connection must go.
    const CLOSED: Published = Published { id: None, routable: false };
}

type Senders = HashMap<ClusterId, Arc<watch::Sender<Published>>>;

struct Shared {
    /// Start of the last successful list; `None` until the first one.
    last_ok: Option<Instant>,
    senders: Senders,
}

struct AbortOnDrop(JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

struct Listener {
    port: u16,
    _task: AbortOnDrop,
}

fn lock(m: &Mutex<Shared>) -> std::sync::MutexGuard<'_, Shared> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

fn set(tx: &watch::Sender<Published>, v: Published) {
    tx.send_if_modified(|cur| {
        if *cur == v {
            false
        } else {
            *cur = v;
            true
        }
    });
}

fn fail_closed(sh: &Shared) {
    for tx in sh.senders.values() {
        set(tx, Published::CLOSED);
    }
}

#[derive(Default, Debug)]
struct Parsed {
    topos: HashMap<ClusterId, Topology>,
    statuses: HashMap<ClusterId, HashMap<InstanceId, InstanceStatus>>,
    /// Clusters whose topology value could not be read.
    bad_topo: HashSet<ClusterId>,
}

/// Sort a flat listing into topologies and statuses. Keys of unknown kind are
/// ignored; a value that does not parse is logged and skipped, so it can only
/// make its own cluster unroutable.
fn parse(kvs: Vec<(String, Vec<u8>)>) -> Parsed {
    let mut out = Parsed::default();
    for (key, val) in kvs {
        let Some(rest) = key.strip_prefix(CLUSTERS_PREFIX) else { continue };
        let parts: Vec<&str> = rest.split('/').collect();
        match parts.as_slice() {
            [c, "topology"] => match serde_json::from_slice::<Topology>(&val) {
                Ok(t) => {
                    out.topos.insert(c.to_string(), t);
                }
                Err(e) => {
                    eprintln!("proxy: bad topology at {key}: {e}");
                    out.bad_topo.insert(c.to_string());
                }
            },
            [c, "status", i] => match serde_json::from_slice::<InstanceStatus>(&val) {
                Ok(s) => {
                    out.statuses.entry(c.to_string()).or_default().insert(i.to_string(), s);
                }
                Err(e) => eprintln!("proxy: bad status at {key}: {e}"),
            },
            _ => {}
        }
    }
    out
}

fn decide(topo: &Topology, statuses: Option<&HashMap<InstanceId, InstanceStatus>>) -> Published {
    let Some(primary) = topo.primary.as_ref() else {
        return Published::CLOSED;
    };
    let st = statuses.and_then(|m| m.get(primary));
    Published {
        id: Some((topo.epoch, primary.clone())),
        routable: matches!(route(topo, st), Route::To(..)),
    }
}

struct State {
    cfg: Arc<ProxyConfig>,
    shared: Arc<Mutex<Shared>>,
    listeners: HashMap<ClusterId, Listener>,
}

impl State {
    /// Apply one successful listing that started at `started`.
    async fn apply(&mut self, p: Parsed, started: Instant) {
        // Listeners first: they start out refusing (published None).
        for (c, topo) in &p.topos {
            let rx = {
                let mut sh = lock(&self.shared);
                let tx = sh
                    .senders
                    .entry(c.clone())
                    .or_insert_with(|| Arc::new(watch::channel(Published::CLOSED).0));
                tx.subscribe()
            };
            if self.listeners.get(c).is_some_and(|l| l.port != topo.writer_port) {
                self.listeners.remove(c); // aborts the old accept loop
            }
            if !self.listeners.contains_key(c) {
                match self.bind(c, topo.writer_port, rx).await {
                    Ok(l) => {
                        self.listeners.insert(c.clone(), l);
                    }
                    Err(e) => eprintln!("proxy: cluster {c}: {e:#}; will retry"),
                }
            }
        }
        // Publish and drop, under the lock, with the staleness check.
        let mut sh = lock(&self.shared);
        if started.elapsed() > self.cfg.stale_after {
            fail_closed(&sh);
            return;
        }
        sh.last_ok = Some(started);
        for (c, topo) in &p.topos {
            let v = if self.listeners.contains_key(c) {
                decide(topo, p.statuses.get(c))
            } else {
                Published::CLOSED
            };
            if let Some(tx) = sh.senders.get(c) {
                set(tx, v);
            }
        }
        let gone: Vec<ClusterId> = sh
            .senders
            .keys()
            .filter(|c| !p.topos.contains_key(*c))
            .cloned()
            .collect();
        for c in gone {
            if p.bad_topo.contains(&c) {
                // Keep the listener, refuse until the topology is readable again.
                if let Some(tx) = sh.senders.get(&c) {
                    set(tx, Published::CLOSED);
                }
            } else if let Some(tx) = sh.senders.remove(&c) {
                set(&tx, Published::CLOSED);
                self.listeners.remove(&c);
            }
        }
    }

    async fn bind(
        &self,
        cluster: &str,
        port: u16,
        rx: watch::Receiver<Published>,
    ) -> Result<Listener> {
        let l = TcpListener::bind((self.cfg.listen_host.as_str(), port))
            .await
            .with_context(|| format!("binding writer port {port}"))?;
        let cfg = self.cfg.clone();
        let cluster = cluster.to_string();
        let task = tokio::spawn(async move {
            loop {
                match l.accept().await {
                    Ok((client, _)) => {
                        let (cfg, rx, cluster) = (cfg.clone(), rx.clone(), cluster.clone());
                        tokio::spawn(async move {
                            if let Err(e) = handle(client, rx, &cfg).await {
                                eprintln!("proxy: cluster {cluster}: connection ended: {e:#}");
                            }
                        });
                    }
                    Err(e) => {
                        eprintln!("proxy: cluster {cluster}: accept failed: {e}");
                        tokio::time::sleep(Duration::from_millis(100)).await;
                    }
                }
            }
        });
        Ok(Listener { port, _task: AbortOnDrop(task) })
    }
}

/// Serve one client connection under the id it was admitted with.
async fn handle(
    mut client: TcpStream,
    mut rx: watch::Receiver<Published>,
    cfg: &ProxyConfig,
) -> Result<()> {
    // Subscribed (this receiver) before dialing: any change from here on is seen.
    let snap = rx.borrow_and_update().clone();
    let (true, Some(admitted)) = (snap.routable, snap.id) else {
        return Ok(()); // refuse: drop closes the socket, nothing was read or sent
    };
    let addr = (cfg.addr_of)(&admitted.1);
    let mut backend = tokio::time::timeout(DIAL_TIMEOUT, TcpStream::connect(&addr))
        .await
        .with_context(|| format!("dialing {addr} timed out"))?
        .with_context(|| format!("dialing {addr}"))?;
    // Re-check after dialing, before any byte moves. `borrow_and_update` marks
    // this value as seen, so anything published after it wakes `changed()` below.
    let snap = rx.borrow_and_update().clone();
    if !snap.routable || snap.id.as_ref() != Some(&admitted) {
        return Ok(());
    }
    client.set_nodelay(true)?;
    backend.set_nodelay(true)?;
    let copy = tokio::io::copy_bidirectional(&mut client, &mut backend);
    tokio::pin!(copy);
    loop {
        tokio::select! {
            r = &mut copy => {
                r.context("copying")?;
                return Ok(());
            }
            c = rx.changed() => {
                if c.is_err() || rx.borrow_and_update().id.as_ref() != Some(&admitted) {
                    return Ok(()); // dropping both sockets disconnects the client
                }
            }
        }
    }
}

async fn refresh(store: &Store) -> Result<(Parsed, Instant)> {
    let started = Instant::now();
    let kvs = tokio::time::timeout(LIST_TIMEOUT, store.list_raw(CLUSTERS_PREFIX))
        .await
        .context("listing clusters timed out")??;
    Ok((parse(kvs), started))
}

async fn next_event(rx: &mut Option<tokio::sync::mpsc::Receiver<()>>) -> Option<()> {
    match rx {
        Some(r) => r.recv().await,
        None => std::future::pending().await,
    }
}

pub async fn run(store: Store, cfg: ProxyConfig) -> Result<()> {
    let cfg = Arc::new(cfg);
    let shared = Arc::new(Mutex::new(Shared {
        last_ok: None,
        senders: HashMap::new(),
    }));
    let _watchdog = {
        let (shared, stale_after) = (shared.clone(), cfg.stale_after);
        AbortOnDrop(tokio::spawn(async move {
            loop {
                tokio::time::sleep(WATCHDOG_EVERY).await;
                let sh = lock(&shared);
                if sh.last_ok.is_none_or(|t| t.elapsed() > stale_after) {
                    fail_closed(&sh);
                }
            }
        }))
    };
    let mut state = State { cfg, shared, listeners: HashMap::new() };
    let mut events = None;
    loop {
        if events.is_none() {
            match tokio::time::timeout(LIST_TIMEOUT, store.watch_prefix(CLUSTERS_PREFIX)).await {
                Ok(Ok(rx)) => events = Some(rx),
                Ok(Err(e)) => eprintln!("proxy: starting etcd watch: {e:#}"),
                Err(_) => eprintln!("proxy: starting etcd watch timed out"),
            }
        }
        match refresh(&store).await {
            Ok((p, started)) => state.apply(p, started).await,
            Err(e) => eprintln!("proxy: refresh failed: {e:#}"),
        }
        tokio::select! {
            _ = tokio::time::sleep(REFRESH_EVERY) => {}
            ev = next_event(&mut events) => {
                if ev.is_none() {
                    eprintln!("proxy: etcd watch closed, restarting it");
                    events = None;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn topo_json(epoch: u64) -> Vec<u8> {
        json!({"phase":"available","epoch":epoch,"primary":"c-0","members":[],
               "sync_names":[],"writer_port":6500,"next_ordinal":1})
        .to_string()
        .into_bytes()
    }

    fn j(v: serde_json::Value) -> Vec<u8> {
        v.to_string().into_bytes()
    }

    #[test]
    fn parse_ignores_unknown_keys_and_survives_bad_json() {
        let kvs = vec![
            ("/minirds/clusters/good/topology".to_string(), topo_json(3)),
            ("/minirds/clusters/good/spec".to_string(), j(json!({"x": 1}))),
            ("/minirds/clusters/good/other/thing".to_string(), j(json!(1))),
            ("/minirds/clusters/bad/topology".to_string(), b"not json at all".to_vec()),
            ("/minirds/clusters/bad/status/bad-0".to_string(), b"\x00\xff".to_vec()),
            ("/minirds/clusters/zzz".to_string(), j(json!(1))),
        ];
        let p = parse(kvs);
        assert_eq!(p.topos.len(), 1);
        assert_eq!(p.topos["good"].epoch, 3);
        assert!(p.bad_topo.contains("bad"));
        assert!(p.statuses.is_empty());
    }

    #[test]
    fn decide_refuses_without_status() {
        let t: Topology = serde_json::from_slice(&topo_json(1)).unwrap();
        let want = Published { id: Some((1, "c-0".into())), routable: false };
        assert_eq!(decide(&t, None), want);
        assert_eq!(decide(&t, Some(&HashMap::new())), want);
    }
}
