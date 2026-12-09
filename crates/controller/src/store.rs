//! etcd access for clusters. All keys come from `common::keys`.
//!
//! A cluster is two controller-visible keys: `spec` (what the user asked for) and
//! `topology` (controller-owned state; its `phase` field is the cluster's phase).

use std::collections::{BTreeMap, BTreeSet};

use common::{
    AgentCommand, BackupInfo, BackupRequest, ClusterPhase, ClusterSpec, HostInfo, InstanceStatus,
    Topology, keys,
};
use etcd_client::{Client, Compare, CompareOp, GetOptions, KeyValue, Txn, TxnOp, TxnOpResponse};

use crate::leader::Leadership;
use crate::plan::Plan;

/// A new cluster has no writer port. The reconciler assigns one at placement.
const WRITER_PORT_UNASSIGNED: u16 = 0;

#[derive(Debug, Clone, PartialEq)]
pub struct ClusterRecord {
    pub spec: ClusterSpec,
    pub phase: Option<ClusterPhase>,
    /// `None` until the reconciler assigns one.
    pub writer_port: Option<u16>,
}

fn assigned_port(port: u16) -> Option<u16> {
    (port != WRITER_PORT_UNASSIGNED).then_some(port)
}

fn record(spec: ClusterSpec, topo: Option<&Topology>) -> ClusterRecord {
    ClusterRecord {
        spec,
        phase: topo.map(|t| t.phase),
        writer_port: topo.and_then(|t| assigned_port(t.writer_port)),
    }
}

#[derive(Debug)]
pub enum StoreError {
    Etcd(etcd_client::Error),
    Decode(serde_json::Error),
    /// etcd answered, but not in a shape the code expects.
    Inconsistent(String),
}

impl From<etcd_client::Error> for StoreError {
    fn from(e: etcd_client::Error) -> Self {
        Self::Etcd(e)
    }
}

impl From<serde_json::Error> for StoreError {
    fn from(e: serde_json::Error) -> Self {
        Self::Decode(e)
    }
}

impl std::fmt::Display for StoreError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Etcd(e) => write!(f, "etcd error: {e}"),
            Self::Decode(e) => write!(f, "stored value is not valid JSON: {e}"),
            Self::Inconsistent(msg) => write!(f, "inconsistent etcd state: {msg}"),
        }
    }
}

pub enum CreateOutcome {
    /// We wrote the spec and the initial topology.
    Created(ClusterRecord),
    /// A spec already existed; this is what is stored now.
    Existing(ClusterRecord),
}

pub enum DeleteOutcome {
    /// We just marked the cluster as deleting.
    Marked(ClusterRecord),
    /// It was already marked as deleting.
    AlreadyDeleting(ClusterRecord),
    NotFound,
    /// The spec or topology changed between our read and our write. The caller should retry.
    Conflict,
}

pub enum SetReplicasOutcome {
    /// The spec now has the new replica count.
    Updated(ClusterRecord),
    /// The spec already had this count; nothing was written.
    Unchanged(ClusterRecord),
    NotFound,
    Deleting,
    /// The cluster is still being created.
    NotReady,
    /// The spec or topology changed between our read and our write. The caller should retry.
    Conflict,
}

fn initial_topology() -> Topology {
    Topology {
        phase: ClusterPhase::Creating,
        epoch: 0,
        primary: None,
        members: Vec::new(),
        sync_names: Vec::new(),
        writer_port: WRITER_PORT_UNASSIGNED,
        next_ordinal: 0,
    }
}

/// Create a cluster only if no spec exists for it. One etcd transaction writes the spec and
/// the initial topology, or, if the spec already exists, reads both back atomically.
pub async fn create_cluster(
    client: &Client,
    spec: ClusterSpec,
) -> Result<CreateOutcome, StoreError> {
    let mut kv = client.kv_client();
    let spec_key = keys::spec(&spec.id);
    let topo_key = keys::topology(&spec.id);
    let topo = initial_topology();

    let txn = Txn::new()
        .when([Compare::create_revision(
            spec_key.clone(),
            CompareOp::Equal,
            0,
        )])
        .and_then([
            TxnOp::put(spec_key.clone(), serde_json::to_vec(&spec)?, None),
            TxnOp::put(topo_key.clone(), serde_json::to_vec(&topo)?, None),
        ])
        .or_else([TxnOp::get(spec_key, None), TxnOp::get(topo_key, None)]);

    let resp = kv.txn(txn).await?;
    if resp.succeeded() {
        return Ok(CreateOutcome::Created(record(spec, Some(&topo))));
    }

    // Else-branch: the two Get ops, in order (spec, topology).
    let mut kvs = Vec::new();
    for op in resp.op_responses() {
        if let TxnOpResponse::Get(get) = op {
            kvs.extend(get.kvs().first().cloned());
        }
    }
    let mut assembled = assemble(&kvs)?;
    match assembled.remove(&spec.id).and_then(Partial::into_record) {
        Some(record) => Ok(CreateOutcome::Existing(record)),
        // The txn failed, so a spec exists, but the read did not return it.
        None => Err(StoreError::Inconsistent(format!(
            "create of {:?} failed but its spec was not returned",
            spec.id
        ))),
    }
}

/// Read one cluster's spec and phase.
pub async fn get_cluster(client: &Client, name: &str) -> Result<Option<ClusterRecord>, StoreError> {
    let mut kv = client.kv_client();
    let resp = kv
        .get(
            keys::cluster_prefix(name),
            Some(GetOptions::new().with_prefix()),
        )
        .await?;
    let mut assembled = assemble(resp.kvs())?;
    Ok(assembled.remove(name).and_then(Partial::into_record))
}

/// List all clusters that have a spec. One range read over `CLUSTERS_PREFIX`.
pub async fn list_clusters(client: &Client) -> Result<Vec<ClusterRecord>, StoreError> {
    let mut kv = client.kv_client();
    let resp = kv
        .get(keys::CLUSTERS_PREFIX, Some(GetOptions::new().with_prefix()))
        .await?;
    Ok(assemble(resp.kvs())?
        .into_values()
        .filter_map(Partial::into_record)
        .collect())
}

/// Read the instance statuses that agents have reported for one cluster.
pub async fn list_instance_status(
    client: &Client,
    cluster: &str,
) -> Result<Vec<InstanceStatus>, StoreError> {
    let mut kv = client.kv_client();
    let resp = kv
        .get(
            keys::status_prefix(cluster),
            Some(GetOptions::new().with_prefix()),
        )
        .await?;
    resp.kvs()
        .iter()
        .map(|kv| serde_json::from_slice::<InstanceStatus>(kv.value()).map_err(StoreError::from))
        .collect()
}

/// The backups the primary's agent has listed for a cluster, newest last.
/// Empty when the agent has not written any yet.
pub async fn list_backups(client: &Client, name: &str) -> Result<Vec<BackupInfo>, StoreError> {
    let mut kv = client.kv_client();
    let resp = kv.get(keys::backups(name), None).await?;
    match resp.kvs().first() {
        Some(item) => Ok(serde_json::from_slice(item.value())?),
        None => Ok(Vec::new()),
    }
}

/// Ask the primary's agent for a backup now.
pub async fn put_backup_request(
    client: &Client,
    name: &str,
    request: &BackupRequest,
) -> Result<(), StoreError> {
    let mut kv = client.kv_client();
    kv.put(keys::backup_request(name), serde_json::to_vec(request)?, None)
        .await?;
    Ok(())
}

/// Read a cluster's topology together with its `mod_revision`. The revision guards the
/// topology write in the reconciler, so a concurrent change is detected.
pub async fn get_topology(
    client: &Client,
    name: &str,
) -> Result<Option<(Topology, i64)>, StoreError> {
    let mut kv = client.kv_client();
    let resp = kv.get(keys::topology(name), None).await?;
    match resp.kvs().first() {
        Some(item) => {
            let topo = serde_json::from_slice::<Topology>(item.value())?;
            Ok(Some((topo, item.mod_revision())))
        }
        None => Ok(None),
    }
}

/// Hosts whose agent has registered. A host is live while its key exists, because the key
/// is leased to the agent. Statuses are not used for this.
pub async fn list_live_hosts(client: &Client) -> Result<Vec<HostInfo>, StoreError> {
    let mut kv = client.kv_client();
    let resp = kv
        .get(keys::HOSTS_PREFIX, Some(GetOptions::new().with_prefix()))
        .await?;
    resp.kvs()
        .iter()
        .map(|item| serde_json::from_slice::<HostInfo>(item.value()).map_err(StoreError::from))
        .collect()
}

/// Every command stored under `commands/`, each with its key.
pub async fn list_all_commands(client: &Client) -> Result<Vec<(String, AgentCommand)>, StoreError> {
    let mut kv = client.kv_client();
    let resp = kv
        .get(keys::COMMANDS_PREFIX, Some(GetOptions::new().with_prefix()))
        .await?;
    resp.kvs()
        .iter()
        .map(|item| -> Result<(String, AgentCommand), StoreError> {
            let key = item.key_str()?.to_string();
            let cmd = serde_json::from_slice::<AgentCommand>(item.value())?;
            Ok((key, cmd))
        })
        .collect()
}

/// Apply a plan in one transaction. The topology's `mod_revision` is compared first, so a
/// plan made from an older topology cannot overwrite a newer one. Returns `false` when that
/// comparison fails; the caller retries on the next tick.
///
/// The transaction also checks that the leader's election key still has the revision it was
/// won at. A controller that was paused and lost its lease finds the key gone or replaced,
/// so its write does nothing, even if it has not noticed yet.
///
/// Deletes use the exact keys from the plan, never a prefix. A key is never both put and
/// deleted in the same transaction, because etcd rejects duplicate keys in one transaction.
/// For a cluster being removed, the topology is deleted under the same guard that protects
/// its writes: if the topology changed after we read it, the delete fails too.
pub async fn apply_plan(
    client: &Client,
    cluster: &str,
    topo_rev: i64,
    leader: &Leadership,
    plan: &Plan,
) -> Result<bool, StoreError> {
    let mut kv = client.kv_client();
    let topo_key = keys::topology(cluster);
    let deletes: BTreeSet<&str> = plan.delete_keys.iter().map(String::as_str).collect();

    // Sized for the topology, the primary key, every command and every delete. Each put is
    // checked against `deletes` before its value is built, so nothing is serialized in vain.
    let mut ops = Vec::with_capacity(2 + plan.commands.len() + deletes.len());
    if !deletes.contains(topo_key.as_str()) {
        ops.push(TxnOp::put(
            topo_key.clone(),
            serde_json::to_vec(&plan.topology)?,
            None,
        ));
    }
    if let Some(instance) = &plan.primary_put {
        let key = keys::primary(cluster);
        if !deletes.contains(key.as_str()) {
            ops.push(TxnOp::put(key, instance.as_bytes().to_vec(), None));
        }
    }
    for (key, cmd) in &plan.commands {
        if !deletes.contains(key.as_str()) {
            ops.push(TxnOp::put(key.clone(), serde_json::to_vec(cmd)?, None));
        }
    }
    for key in &deletes {
        ops.push(TxnOp::delete(key.to_string(), None));
    }

    let txn = Txn::new()
        .when([
            Compare::mod_revision(topo_key, CompareOp::Equal, topo_rev),
            Compare::create_revision(leader.key.as_str(), CompareOp::Equal, leader.rev),
        ])
        .and_then(ops);
    Ok(kv.txn(txn).await?.succeeded())
}

/// Soft delete: set `spec.deleting = true` and `topology.phase = Deleting`. The reconciler
/// does the teardown later. The write is guarded by the mod_revision of both keys, so a
/// concurrent change (for example a failover writing the topology) makes this return
/// `Conflict` instead of overwriting it.
pub async fn mark_deleting(client: &Client, name: &str) -> Result<DeleteOutcome, StoreError> {
    let mut kv = client.kv_client();
    let spec_key = keys::spec(name);
    let topo_key = keys::topology(name);

    let resp = kv
        .get(
            keys::cluster_prefix(name),
            Some(GetOptions::new().with_prefix()),
        )
        .await?;
    let mut spec_kv: Option<&KeyValue> = None;
    let mut topo_kv: Option<&KeyValue> = None;
    for item in resp.kvs() {
        let key = item.key_str()?;
        if key == spec_key {
            spec_kv = Some(item);
        } else if key == topo_key {
            topo_kv = Some(item);
        }
    }
    let Some(spec_kv) = spec_kv else {
        return Ok(DeleteOutcome::NotFound);
    };
    let Some(topo_kv) = topo_kv else {
        return Err(StoreError::Inconsistent(format!(
            "cluster {name:?} has a spec but no topology"
        )));
    };

    let spec: ClusterSpec = serde_json::from_slice(spec_kv.value())?;
    let topo: Topology = serde_json::from_slice(topo_kv.value())?;
    if spec.deleting {
        return Ok(DeleteOutcome::AlreadyDeleting(record(spec, Some(&topo))));
    }

    let mut marked_spec = spec;
    marked_spec.deleting = true;
    let mut marked_topo = topo;
    marked_topo.phase = ClusterPhase::Deleting;

    let txn = Txn::new()
        .when([
            Compare::mod_revision(spec_key.clone(), CompareOp::Equal, spec_kv.mod_revision()),
            Compare::mod_revision(topo_key.clone(), CompareOp::Equal, topo_kv.mod_revision()),
        ])
        .and_then([
            TxnOp::put(spec_key, serde_json::to_vec(&marked_spec)?, None),
            TxnOp::put(topo_key, serde_json::to_vec(&marked_topo)?, None),
        ]);
    if !kv.txn(txn).await?.succeeded() {
        return Ok(DeleteOutcome::Conflict);
    }
    Ok(DeleteOutcome::Marked(record(
        marked_spec,
        Some(&marked_topo),
    )))
}

/// Change a cluster's replica count. The reconciler does the work later. Like `mark_deleting`,
/// the write is guarded by the mod_revision of the spec and the topology, so a concurrent
/// change (a delete, or the cluster leaving the phase we checked) makes this return `Conflict`.
pub async fn set_replicas(
    client: &Client,
    name: &str,
    replicas: u32,
) -> Result<SetReplicasOutcome, StoreError> {
    let mut kv = client.kv_client();
    let spec_key = keys::spec(name);
    let topo_key = keys::topology(name);

    let resp = kv
        .get(
            keys::cluster_prefix(name),
            Some(GetOptions::new().with_prefix()),
        )
        .await?;
    let mut spec_kv: Option<&KeyValue> = None;
    let mut topo_kv: Option<&KeyValue> = None;
    for item in resp.kvs() {
        let key = item.key_str()?;
        if key == spec_key {
            spec_kv = Some(item);
        } else if key == topo_key {
            topo_kv = Some(item);
        }
    }
    let Some(spec_kv) = spec_kv else {
        return Ok(SetReplicasOutcome::NotFound);
    };
    let Some(topo_kv) = topo_kv else {
        return Err(StoreError::Inconsistent(format!(
            "cluster {name:?} has a spec but no topology"
        )));
    };

    let spec: ClusterSpec = serde_json::from_slice(spec_kv.value())?;
    let topo: Topology = serde_json::from_slice(topo_kv.value())?;
    if spec.deleting {
        return Ok(SetReplicasOutcome::Deleting);
    }
    if topo.phase == ClusterPhase::Creating {
        return Ok(SetReplicasOutcome::NotReady);
    }
    if spec.replicas == replicas {
        return Ok(SetReplicasOutcome::Unchanged(record(spec, Some(&topo))));
    }

    let mut new_spec = spec;
    new_spec.replicas = replicas;
    let txn = Txn::new()
        .when([
            Compare::mod_revision(spec_key.clone(), CompareOp::Equal, spec_kv.mod_revision()),
            Compare::mod_revision(topo_key, CompareOp::Equal, topo_kv.mod_revision()),
        ])
        .and_then([TxnOp::put(spec_key, serde_json::to_vec(&new_spec)?, None)]);
    if !kv.txn(txn).await?.succeeded() {
        return Ok(SetReplicasOutcome::Conflict);
    }
    Ok(SetReplicasOutcome::Updated(record(new_spec, Some(&topo))))
}

#[derive(Default)]
struct Partial {
    spec: Option<ClusterSpec>,
    topology: Option<Topology>,
}

impl Partial {
    /// `None` when there is no spec, so there is no cluster to report.
    fn into_record(self) -> Option<ClusterRecord> {
        self.spec.map(|spec| record(spec, self.topology.as_ref()))
    }
}

/// Group raw KVs by cluster id. Only the exact `spec` and `topology` keys are decoded, so
/// `status/*` and any other keys are ignored.
fn assemble(kvs: &[KeyValue]) -> Result<BTreeMap<String, Partial>, StoreError> {
    let mut out: BTreeMap<String, Partial> = BTreeMap::new();
    for kv in kvs {
        let key = kv.key_str()?;
        let Some(id) = keys::cluster_of(key) else {
            continue;
        };
        let id = id.to_string();
        if key == keys::spec(&id) {
            out.entry(id).or_default().spec = Some(serde_json::from_slice(kv.value())?);
        } else if key == keys::topology(&id) {
            out.entry(id).or_default().topology = Some(serde_json::from_slice(kv.value())?);
        }
    }
    Ok(out)
}
