use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

pub type ClusterId = String;
pub type HostId = String;
pub type InstanceId = String;

#[derive(Hash, Eq, PartialEq, Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReplicationMode {
    Async,
    Sync,
}

#[derive(Hash, Eq, PartialEq, Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Role {
    Primary,
    Replica,
    Fenced,
    Stopped,
    Unknown,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct RestoreSource {
    pub from_cluster: ClusterId,
    pub target_time: Option<DateTime<Utc>>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ClusterSpec {
    pub id: ClusterId,
    pub replicas: u32,
    pub mode: ReplicationMode,
    pub restore: Option<RestoreSource>,
    pub deleting: bool,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Member {
    pub instance: InstanceId,
    pub host: HostId,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Topology {
    pub epoch: u64,
    pub primary: Option<InstanceId>,
    pub members: Vec<Member>,
    pub sync_names: Vec<InstanceId>,
    pub writer_port: u16,
    pub next_ordinal: u32,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct InstanceStatus {
    pub instance: InstanceId,
    pub host: HostId,
    pub role: Role,
    pub db_reachable: bool,
    pub lsn: u64,
    pub timeline: u32,
    pub epoch_seen: u64,
    pub upstream: Option<InstanceId>,
    pub reported_at: DateTime<Utc>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct HostInfo {
    pub host: HostId,
    pub agent_url: String,
}

#[derive(Hash, Eq, PartialEq, Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkflowKind {
    Failover,
    Restore,
    Rebuild,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkflowState {
    Running,
    Done,
    Failed(String),
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct WorkflowRecord {
    pub id: String,
    pub kind: WorkflowKind,
    pub cluster: ClusterId,
    pub step: String,
    pub data: serde_json::Value,
    pub state: WorkflowState,
    pub updated_at: DateTime<Utc>,
}

/// Matches `^[a-z][a-z0-9-]{2,30}$`.
pub fn valid_cluster_id(s: &str) -> bool {
    let b = s.as_bytes();
    (3..=31).contains(&b.len())
        && b[0].is_ascii_lowercase()
        && b[1..]
            .iter()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || *c == b'-')
}

pub fn instance_id(cluster: &str, ordinal: u32) -> InstanceId {
    format!("{cluster}-{ordinal}")
}

pub fn instance_addr(i: &InstanceId) -> String {
    format!("{i}:5432")
}

/// Parse a PostgreSQL LSN like "16/B374D848" into a u64.
pub fn parse_lsn(s: &str) -> Option<u64> {
    let (hi, lo) = s.split_once('/')?;
    let hi = u32::from_str_radix(hi, 16).ok()?;
    let lo = u32::from_str_radix(lo, 16).ok()?;
    Some(((hi as u64) << 32) | lo as u64)
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Utc;

    #[test]
    fn cluster_spec_roundtrips_json() {
        let spec = ClusterSpec {
            id: "orders".into(),
            replicas: 2,
            mode: ReplicationMode::Sync,
            restore: Some(RestoreSource { from_cluster: "old".into(), target_time: Some(Utc::now()) }),
            deleting: false,
        };
        let s = serde_json::to_string(&spec).unwrap();
        let back: ClusterSpec = serde_json::from_str(&s).unwrap();
        assert_eq!(spec, back);
    }

    #[test]
    fn mode_serializes_snake_case() {
        assert_eq!(serde_json::to_string(&ReplicationMode::Sync).unwrap(), "\"sync\"");
        assert_eq!(serde_json::to_string(&Role::Fenced).unwrap(), "\"fenced\"");
    }

    #[test]
    fn cluster_id_validation() {
        assert!(valid_cluster_id("orders"));
        assert!(valid_cluster_id("db-01"));
        assert!(!valid_cluster_id("Ab"));
        assert!(!valid_cluster_id("1db"));
        assert!(!valid_cluster_id("ab"));
        assert!(valid_cluster_id(&"a".repeat(31)));
        assert!(!valid_cluster_id(&"a".repeat(32)));
        assert!(!valid_cluster_id(""));
        assert!(!valid_cluster_id("ab_c"));
        assert!(!valid_cluster_id("abC"));
    }

    #[test]
    fn parse_lsn_works() {
        assert_eq!(parse_lsn("16/B374D848"), Some(0x16_B374D848));
        assert_eq!(parse_lsn("x"), None);
        assert_eq!(parse_lsn("0/0"), Some(0));
        assert_eq!(parse_lsn("1/2/3"), None);
    }

    #[test]
    fn ids_and_addr() {
        assert_eq!(instance_id("orders", 3), "orders-3");
        assert_eq!(instance_addr(&"orders-3".to_string()), "orders-3:5432");
    }
}
