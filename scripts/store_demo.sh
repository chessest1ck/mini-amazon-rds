#!/usr/bin/env bash
# Manual demo of common::store::Store against the compose etcd cluster.
# Builds a throwaway program in a temp folder, runs it, reads the keys back
# from etcd2, then removes the temp folder and the demo keys on exit.
# Needs etcd1-3 running: docker compose -f deploy/docker-compose.yml up -d etcd1 etcd2 etcd3
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
PREFIX=/minirds-demo/
DIR=$(mktemp -d)

cleanup() {
  docker exec etcd1 etcdctl del --prefix "$PREFIX" >/dev/null 2>&1 || true
  rm -rf "$DIR"
}
trap cleanup EXIT

mkdir -p "$DIR/src"
cat > "$DIR/Cargo.toml" <<EOF
[package]
name = "store-demo"
version = "0.1.0"
edition = "2024"

[dependencies]
common = { path = "$ROOT/crates/common" }
tokio = { version = "1", features = ["rt-multi-thread", "macros", "time"] }
serde_json = "1"

[workspace]
EOF
cat > "$DIR/src/main.rs" <<'EOF'
use common::store::Store;
use common::{ClusterSpec, ReplicationMode};
use std::time::Duration;

#[tokio::main]
async fn main() {
    let eps = vec!["http://127.0.0.1:2379".to_string()];
    let s = Store::connect(&eps).await.unwrap();
    let p = "/minirds-demo/";
    s.delete_prefix(p).await.unwrap();
    let spec = |r| ClusterSpec { id: "demo".into(), replicas: r, mode: ReplicationMode::Async, restore: None, deleting: false };
    let k = format!("{p}spec");

    // 1. create-only write, then a second create-only write must lose
    println!("1. create (rev 0): {}", s.cas(&k, 0, &spec(1)).await.unwrap());
    println!("   create again (rev 0): {}", s.cas(&k, 0, &spec(9)).await.unwrap());
    let v = s.get::<ClusterSpec>(&k).await.unwrap().unwrap();
    println!("   stored replicas={} mod_revision={}", v.value.replicas, v.mod_revision);

    // 2. two writers read the same revision; only the first update wins
    let rev = v.mod_revision;
    println!("2. writer A at rev {rev}: {}", s.cas(&k, rev, &spec(2)).await.unwrap());
    println!("   writer B at rev {rev}: {}", s.cas(&k, rev, &spec(3)).await.unwrap());
    println!("   stored replicas={}", s.get::<ClusterSpec>(&k).await.unwrap().unwrap().value.replicas);

    // 3. leased key disappears when the lease is not renewed
    let lease = s.grant_lease(2).await.unwrap();
    s.put(&format!("{p}host"), &"alive", Some(lease)).await.unwrap();
    println!("3. leased key present: {}", s.get::<String>(&format!("{p}host")).await.unwrap().is_some());
    tokio::time::sleep(Duration::from_secs(4)).await;
    println!("   after 4 s without renewal: present={}", s.get::<String>(&format!("{p}host")).await.unwrap().is_some());
    println!("   keepalive on expired lease -> ttl {}", s.keepalive_once(lease).await.unwrap());

    // 4. watch wakes up on a change under the prefix
    let mut rx = s.watch_prefix(p).await.unwrap();
    s.put(&format!("{p}topology"), &serde_json::json!({"epoch": 1}), None).await.unwrap();
    let woke = tokio::time::timeout(Duration::from_secs(2), rx.recv()).await.is_ok();
    println!("4. watch woke on put: {woke}");
    println!("   list under prefix: {:?}", s.list::<serde_json::Value>(p).await.unwrap().iter().map(|(k, _)| k.as_str()).collect::<Vec<_>>());
}
EOF

echo "== program output"
# Reuse the repo's target folder (ignored by git) so later runs build fast.
CARGO_TARGET_DIR="$ROOT/target/store-demo" cargo run -q --manifest-path "$DIR/Cargo.toml"

echo "== keys as seen from etcd2"
docker exec etcd2 etcdctl get --prefix "$PREFIX"
