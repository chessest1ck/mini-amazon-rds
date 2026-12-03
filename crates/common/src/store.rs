//! Single etcd access layer: leases, CAS transactions, watches, locks, election.

use anyhow::{Context, Result};
use etcd_client::{
    Client, Compare, CompareOp, GetOptions, PutOptions, Txn, TxnOp, WatchOptions,
};
use serde::{de::DeserializeOwned, Serialize};
use tokio::sync::mpsc;

#[derive(Debug, Clone)]
pub struct Versioned<T> {
    pub value: T,
    pub mod_revision: i64,
}

#[derive(Clone)]
pub struct Store {
    client: Client,
}

impl Store {
    pub async fn connect(endpoints: &[String]) -> Result<Store> {
        let client = Client::connect(endpoints, None)
            .await
            .context("connecting to etcd")?;
        Ok(Store { client })
    }

    pub async fn get<T: DeserializeOwned>(&self, key: &str) -> Result<Option<Versioned<T>>> {
        let resp = self.client.kv_client().get(key, None).await?;
        match resp.kvs().first() {
            None => Ok(None),
            Some(kv) => Ok(Some(Versioned {
                value: serde_json::from_slice(kv.value())?,
                mod_revision: kv.mod_revision(),
            })),
        }
    }

    pub async fn list<T: DeserializeOwned>(&self, prefix: &str) -> Result<Vec<(String, Versioned<T>)>> {
        let resp = self
            .client
            .kv_client()
            .get(prefix, Some(GetOptions::new().with_prefix()))
            .await?;
        resp.kvs()
            .iter()
            .map(|kv| {
                Ok((
                    kv.key_str()?.to_string(),
                    Versioned {
                        value: serde_json::from_slice(kv.value())?,
                        mod_revision: kv.mod_revision(),
                    },
                ))
            })
            .collect()
    }

    /// Every key under `prefix` with its raw value, never parsing it. Use this
    /// when one malformed value must not hide the others.
    pub async fn list_raw(&self, prefix: &str) -> Result<Vec<(String, Vec<u8>)>> {
        let resp = self
            .client
            .kv_client()
            .get(prefix, Some(GetOptions::new().with_prefix()))
            .await?;
        resp.kvs()
            .iter()
            .map(|kv| Ok((kv.key_str()?.to_string(), kv.value().to_vec())))
            .collect()
    }

    pub async fn put<T: Serialize>(&self, key: &str, v: &T, lease: Option<i64>) -> Result<()> {
        let opts = lease.map(|l| PutOptions::new().with_lease(l));
        self.client
            .kv_client()
            .put(key, serde_json::to_vec(v)?, opts)
            .await?;
        Ok(())
    }

    /// Put only if key's mod_revision == expected (0 = key must not exist). Returns false on conflict.
    pub async fn cas<T: Serialize>(&self, key: &str, expected_rev: i64, v: &T) -> Result<bool> {
        let txn = Txn::new()
            .when([Compare::mod_revision(key, CompareOp::Equal, expected_rev)])
            .and_then([TxnOp::put(key, serde_json::to_vec(v)?, None)]);
        Ok(self.client.kv_client().txn(txn).await?.succeeded())
    }

    /// Atomically create several keys, all must not exist. False if any exists.
    pub async fn create_all(&self, kvs: &[(String, serde_json::Value)]) -> Result<bool> {
        let cmps: Vec<Compare> = kvs
            .iter()
            .map(|(k, _)| Compare::create_revision(k.as_str(), CompareOp::Equal, 0))
            .collect();
        let ops = kvs
            .iter()
            .map(|(k, v)| Ok(TxnOp::put(k.as_str(), serde_json::to_vec(v)?, None)))
            .collect::<Result<Vec<_>>>()?;
        let txn = Txn::new().when(cmps).and_then(ops);
        Ok(self.client.kv_client().txn(txn).await?.succeeded())
    }

    pub async fn delete(&self, key: &str) -> Result<()> {
        self.client.kv_client().delete(key, None).await?;
        Ok(())
    }

    pub async fn delete_prefix(&self, prefix: &str) -> Result<()> {
        self.client
            .kv_client()
            .delete(prefix, Some(etcd_client::DeleteOptions::new().with_prefix()))
            .await?;
        Ok(())
    }

    pub async fn grant_lease(&self, ttl_secs: i64) -> Result<i64> {
        Ok(self.client.lease_client().grant(ttl_secs, None).await?.id())
    }

    /// Returns remaining TTL; 0 = expired or unknown lease.
    pub async fn keepalive_once(&self, lease: i64) -> Result<i64> {
        let (mut keeper, mut stream) = match self.client.lease_client().keep_alive(lease).await {
            Ok(x) => x,
            Err(e) if is_lease_not_found(&e) => return Ok(0),
            Err(e) => return Err(e.into()),
        };
        if let Err(e) = keeper.keep_alive().await {
            return if is_lease_not_found(&e) { Ok(0) } else { Err(e.into()) };
        }
        match stream.message().await {
            Ok(Some(resp)) => Ok(resp.ttl()),
            Ok(None) => Ok(0),
            Err(e) if is_lease_not_found(&e) => Ok(0),
            Err(e) => Err(e.into()),
        }
    }

    /// One `()` per watch response. The forwarding task ends when the receiver is dropped.
    pub async fn watch_prefix(&self, prefix: &str) -> Result<mpsc::Receiver<()>> {
        let mut stream = self
            .client
            .watch_client()
            .watch(prefix, Some(WatchOptions::new().with_prefix()))
            .await?;
        let (tx, rx) = mpsc::channel(16);
        tokio::spawn(async move {
            // `stream` owns the etcd watcher; it lives as long as this task.
            loop {
                match stream.message().await {
                    Ok(Some(resp)) => {
                        if resp.events().is_empty() {
                            continue;
                        }
                        if tx.send(()).await.is_err() {
                            break;
                        }
                    }
                    _ => break,
                }
            }
        });
        Ok(rx)
    }

    /// etcd lock API; returns the lock key.
    pub async fn lock(&self, key: &str, lease: i64) -> Result<Vec<u8>> {
        let opts = etcd_client::LockOptions::new().with_lease(lease);
        let resp = self.client.lock_client().lock(key, Some(opts)).await?;
        Ok(resp.key().to_vec())
    }

    pub async fn unlock(&self, lock_key: Vec<u8>) -> Result<()> {
        self.client.lock_client().unlock(lock_key).await?;
        Ok(())
    }

    /// Blocks until this caller becomes leader.
    pub async fn campaign(&self, name: &str, lease: i64, value: &str) -> Result<()> {
        self.client
            .election_client()
            .campaign(name, value, lease)
            .await?;
        Ok(())
    }
}

fn is_lease_not_found(e: &etcd_client::Error) -> bool {
    e.to_string().to_lowercase().contains("lease not found")
}
