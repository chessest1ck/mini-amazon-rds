//! Leader election between controllers.
//!
//! Every controller campaigns on `keys::LEADER` with its own 5-second lease and renews it
//! every 1.5 s, like the agent does. etcd makes the oldest campaigner the leader. If the
//! leader dies, nobody renews its lease, the election key goes away after the TTL, and the
//! next campaigner takes over.
//!
//! The rest of the controller learns about leadership through a `watch` channel. The value
//! is `None` for a follower, and the leader's key and creation revision for the leader.
//! Every write the reconciler makes is also guarded by that revision (see
//! `store::apply_plan`), so a leader that was paused and lost its lease cannot write even
//! before it notices.
//!
//! On shutdown the leader resigns: it deletes its election key (only if it is still ours) and
//! revokes its lease, so the next controller leads within a second or two instead of waiting
//! for the lease to run out.

use std::time::Duration;

use common::keys;
use etcd_client::{Client, Compare, CompareOp, Txn, TxnOp};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio::time::{MissedTickBehavior, interval, timeout};
use tracing::{info, warn};

/// How long the election key lives without a renewal.
pub const LEASE_TTL_SECS: i64 = 5;
/// How often we renew. Well under the TTL, so one slow renewal doesn't lose leadership.
pub const KEEPALIVE_EVERY: Duration = Duration::from_millis(1500);
/// Give up on one etcd call after this long. Keeps a stuck connection from holding a
/// leadership that etcd has already taken away.
const CALL_TIMEOUT: Duration = Duration::from_secs(2);
/// Pause before campaigning again after a failure.
const RETRY_AFTER: Duration = Duration::from_secs(1);

/// Proof of leadership: the election key and the revision at which it was created.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Leadership {
    pub key: String,
    pub rev: i64,
}

/// Start campaigning in the background. The receiver holds `Some` while this controller
/// is the leader. The `Resigner` stops the campaign and gives up leadership.
pub fn spawn(client: Client, id: String) -> (watch::Receiver<Option<Leadership>>, Resigner) {
    let (tx, rx) = watch::channel(None);
    let (stop_tx, stop_rx) = watch::channel(false);
    let task = tokio::spawn(run(client, id, tx, stop_rx));
    (
        rx,
        Resigner {
            stop: stop_tx,
            task,
        },
    )
}

/// Handle for shutting the election task down.
pub struct Resigner {
    stop: watch::Sender<bool>,
    task: JoinHandle<()>,
}

impl Resigner {
    /// Stop campaigning, delete our election key if we hold it, and revoke the lease.
    /// Gives up after a few seconds so shutdown cannot hang on a broken etcd.
    pub async fn resign(self) {
        self.stop.send_replace(true);
        let _ = timeout(CALL_TIMEOUT + Duration::from_secs(1), self.task).await;
    }
}

/// Why a lease ended.
enum Exit {
    /// Something went wrong. Campaign again.
    Lost(String),
    /// We were asked to stop. `resigned` is true if we were the leader.
    Shutdown { resigned: bool },
}

async fn run(
    client: Client,
    id: String,
    tx: watch::Sender<Option<Leadership>>,
    mut stop: watch::Receiver<bool>,
) {
    while !*stop.borrow() {
        match term(&client, &id, &tx, &mut stop).await {
            Exit::Shutdown { resigned: true } => {
                info!(controller = %id, "resigned leadership");
                return;
            }
            Exit::Shutdown { resigned: false } => {
                info!(controller = %id, "stopped campaigning");
                return;
            }
            Exit::Lost(reason) => {
                // Drop leadership first, so the reconciler stops before we do anything else.
                if tx.send_replace(None).is_some() {
                    info!(controller = %id, %reason, "lost leadership");
                } else {
                    warn!(controller = %id, %reason, "election failed, campaigning again");
                }
            }
        }
        // A stop request ends the pause early.
        let _ = timeout(RETRY_AFTER, stop.changed()).await;
    }
}

/// One lease: campaign, lead while the lease holds, and return why it ended.
async fn term(
    client: &Client,
    id: &str,
    tx: &watch::Sender<Option<Leadership>>,
    stop: &mut watch::Receiver<bool>,
) -> Exit {
    let mut c = client.clone();
    let lease = match timeout(CALL_TIMEOUT, c.lease_grant(LEASE_TTL_SECS, None)).await {
        Ok(Ok(resp)) => resp.id(),
        Ok(Err(e)) => return Exit::Lost(format!("could not get a lease: {e}")),
        Err(_) => return Exit::Lost("getting a lease timed out".to_string()),
    };
    // Dropping `lead_with` here is safe: the leadership it published is still in `tx`.
    let exit = tokio::select! {
        reason = lead_with(client, id, lease, tx) => Exit::Lost(reason),
        _ = stop.changed() => {
            // Tell the reconciler first, so it stops writing, then give the key up.
            let held = tx.send_replace(None);
            if let Some(held) = &held {
                resign_key(client, held).await;
            }
            Exit::Shutdown { resigned: held.is_some() }
        }
    };
    // Best effort. It lets the next campaigner in at once when only our key was lost, and it
    // removes our place in the queue when we were not the leader yet.
    let _ = timeout(CALL_TIMEOUT, c.lease_revoke(lease)).await;
    exit
}

/// Delete the election key only if it still has the revision we won it at, in one
/// transaction. Never removes another controller's key. Best effort.
async fn resign_key(client: &Client, held: &Leadership) {
    let txn = Txn::new()
        .when([Compare::create_revision(
            held.key.as_str(),
            CompareOp::Equal,
            held.rev,
        )])
        .and_then([TxnOp::delete(held.key.as_str(), None)]);
    let mut kv = client.kv_client();
    match timeout(CALL_TIMEOUT, kv.txn(txn)).await {
        Ok(Ok(resp)) if resp.succeeded() => {}
        Ok(Ok(_)) => warn!(key = %held.key, "election key is no longer ours; left it alone"),
        Ok(Err(e)) => warn!(key = %held.key, "could not delete the election key: {e}"),
        Err(_) => warn!(key = %held.key, "deleting the election key timed out"),
    }
}

async fn lead_with(
    client: &Client,
    id: &str,
    lease: i64,
    tx: &watch::Sender<Option<Leadership>>,
) -> String {
    let mut c = client.clone();
    let (mut keeper, mut answers) = match c.lease_keep_alive(lease).await {
        Ok(pair) => pair,
        Err(e) => return format!("could not renew the lease: {e}"),
    };
    let mut election = client.election_client();
    let mut kv = client.kv_client();

    // The lease must be renewed while we wait for our turn, or it would expire in the queue.
    // `campaign` returns once we are the leader.
    let campaign = election.campaign(keys::LEADER, id, lease);
    tokio::pin!(campaign);
    let mut leadership: Option<Leadership> = None;
    let mut tick = interval(KEEPALIVE_EVERY);
    tick.set_missed_tick_behavior(MissedTickBehavior::Delay);

    loop {
        tokio::select! {
            elected = &mut campaign, if leadership.is_none() => {
                let resp = match elected {
                    Ok(resp) => resp,
                    Err(e) => return format!("campaign failed: {e}"),
                };
                let Some(key) = resp.leader() else {
                    return "campaign returned no leader key".to_string();
                };
                let Ok(name) = key.key_str() else {
                    return "leader key is not text".to_string();
                };
                let won = Leadership { key: name.to_string(), rev: key.rev() };
                info!(controller = %id, key = %won.key, rev = won.rev, "became leader");
                tx.send_replace(Some(won.clone()));
                leadership = Some(won);
            }
            _ = tick.tick() => {
                let renewed = timeout(CALL_TIMEOUT, async {
                    keeper.keep_alive().await?;
                    answers.message().await
                })
                .await;
                match renewed {
                    Ok(Ok(Some(answer))) if renewed_ok(answer.ttl()) => {}
                    Ok(Ok(_)) => return format!("lease {lease} expired"),
                    Ok(Err(e)) => return format!("could not renew lease {lease}: {e}"),
                    Err(_) => return format!("renewing lease {lease} timed out"),
                }
                // The lease can be fine while the key is gone, for example when someone
                // deleted it. The reconciler's guard would refuse our writes anyway.
                if let Some(held) = &leadership {
                    let created = timeout(CALL_TIMEOUT, kv.get(held.key.as_str(), None)).await;
                    match created {
                        Ok(Ok(resp)) => {
                            let rev = resp.kvs().first().map(|k| k.create_revision());
                            if !still_ours(rev, held.rev) {
                                return "the election key is gone or was replaced".to_string();
                            }
                        }
                        Ok(Err(e)) => return format!("could not check the election key: {e}"),
                        Err(_) => return "checking the election key timed out".to_string(),
                    }
                }
            }
        }
    }
}

/// etcd answers a renewal with the time left. 0 means the lease had already expired.
fn renewed_ok(ttl: i64) -> bool {
    ttl > 0
}

/// The election key is ours while it exists with the revision we won it at.
fn still_ours(created: Option<i64>, ours: i64) -> bool {
    created == Some(ours)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_expired_lease_is_not_a_renewal() {
        assert!(renewed_ok(5));
        assert!(renewed_ok(1));
        assert!(!renewed_ok(0));
        assert!(!renewed_ok(-1));
    }

    #[test]
    fn the_key_must_exist_with_our_revision() {
        assert!(still_ours(Some(42), 42));
        assert!(!still_ours(Some(43), 42), "replaced by a newer key");
        assert!(!still_ours(None, 42), "deleted");
    }

    #[test]
    fn renewal_is_well_inside_the_ttl() {
        assert!(KEEPALIVE_EVERY * 2 < Duration::from_secs(LEASE_TTL_SECS as u64));
    }
}
