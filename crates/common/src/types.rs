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

/// What the API reports as the cluster's current state.
#[derive(Hash, Eq, PartialEq, Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ClusterPhase {
    Creating,
    Available,
    FailingOver,
    Deleting,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Topology {
    pub phase: ClusterPhase,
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
    /// WAL received and flushed to disk. Failover picks the replica with the
    /// highest value. On a primary this is its current WAL position.
    /// While the database is unreachable, the last known value is kept.
    pub receive_lsn: u64,
    /// WAL already applied, so visible to queries. Never above `receive_lsn`.
    /// Not used to choose a failover candidate.
    pub replay_lsn: u64,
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

/// Where an instance's data comes from when it is restored from a backup.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RestoreFrom {
    pub prefix: String,
    pub target_time: Option<DateTime<Utc>>,
}

/// One base backup, as listed by `wal-g backup-list`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackupInfo {
    pub name: String,
    pub finish_time: DateTime<Utc>,
}

/// A request for an immediate backup, stored at `keys::backup_request`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackupRequest {
    pub requested_at: DateTime<Utc>,
}

/// Bucket that holds every cluster's backups and WAL archive.
pub const BACKUP_BUCKET: &str = "minirds-backups";

/// The S3 prefix of one cluster's backups and WAL archive.
pub fn backup_prefix(cluster: &str) -> String {
    format!("s3://{BACKUP_BUCKET}/{cluster}")
}

/// What the controller asks an agent to do with one instance.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case")]
pub enum CommandAction {
    Run {
        role: Role,
        upstream: Option<InstanceId>,
        mode: ReplicationMode,
        /// Set only on the primary of a cluster being restored from a backup.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        restore: Option<RestoreFrom>,
    },
    Stop,
    Destroy,
}

/// A command for one instance, stored at `keys::command(host, instance)`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentCommand {
    pub cluster: ClusterId,
    pub instance: InstanceId,
    pub epoch: u64,
    pub action: CommandAction,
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

/// The inverse of `parse_lsn`.
pub fn format_lsn(v: u64) -> String {
    format!("{:X}/{:X}", v >> 32, v & 0xFFFF_FFFF)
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
            restore: Some(RestoreSource {
                from_cluster: "old".into(),
                target_time: Some(Utc::now()),
            }),
            deleting: false,
        };
        let s = serde_json::to_string(&spec).unwrap();
        let back: ClusterSpec = serde_json::from_str(&s).unwrap();
        assert_eq!(spec, back);
    }

    #[test]
    fn mode_serializes_snake_case() {
        assert_eq!(
            serde_json::to_string(&ReplicationMode::Sync).unwrap(),
            "\"sync\""
        );
        assert_eq!(serde_json::to_string(&Role::Fenced).unwrap(), "\"fenced\"");
    }

    #[test]
    fn cluster_phase_is_stored_in_topology() {
        for (phase, name) in [
            (ClusterPhase::Creating, "creating"),
            (ClusterPhase::Available, "available"),
            (ClusterPhase::FailingOver, "failing_over"),
            (ClusterPhase::Deleting, "deleting"),
        ] {
            let topo = Topology {
                phase,
                epoch: 1,
                primary: Some("orders-0".into()),
                members: vec![Member {
                    instance: "orders-0".into(),
                    host: "host1".into(),
                }],
                sync_names: vec![],
                writer_port: 6500,
                next_ordinal: 1,
            };
            let v = serde_json::to_value(&topo).unwrap();
            assert_eq!(v["phase"], name);
            assert_eq!(serde_json::from_value::<Topology>(v).unwrap(), topo);
        }
    }

    #[test]
    fn status_keeps_receive_and_replay_lsn_apart() {
        let status = InstanceStatus {
            instance: "orders-1".into(),
            host: "host2".into(),
            role: Role::Replica,
            db_reachable: true,
            receive_lsn: 200,
            replay_lsn: 150,
            timeline: 1,
            epoch_seen: 1,
            upstream: Some("orders-0".into()),
            reported_at: Utc::now(),
        };
        let v = serde_json::to_value(&status).unwrap();
        assert_eq!(v["receive_lsn"], 200);
        assert_eq!(v["replay_lsn"], 150);
        assert!(v.get("lsn").is_none());
        assert_eq!(serde_json::from_value::<InstanceStatus>(v).unwrap(), status);
    }

    #[test]
    fn command_action_round_trips_and_tags() {
        let run = CommandAction::Run {
            role: Role::Primary,
            upstream: None,
            mode: ReplicationMode::Async,
            restore: None,
        };
        let v = serde_json::to_value(&run).unwrap();
        assert_eq!(v["action"], "run");
        assert_eq!(v["role"], "primary");
        assert_eq!(serde_json::from_value::<CommandAction>(v).unwrap(), run);

        for action in [CommandAction::Stop, CommandAction::Destroy] {
            let v = serde_json::to_value(&action).unwrap();
            assert_eq!(serde_json::from_value::<CommandAction>(v).unwrap(), action);
        }
        assert_eq!(
            serde_json::to_value(&CommandAction::Stop).unwrap()["action"],
            "stop"
        );
    }

    #[test]
    fn agent_command_round_trips_with_nested_action() {
        let cmd = AgentCommand {
            cluster: "orders".into(),
            instance: "orders-1".into(),
            epoch: 3,
            action: CommandAction::Run {
                role: Role::Replica,
                upstream: Some("orders-0".into()),
                mode: ReplicationMode::Sync,
                restore: None,
            },
        };
        let v = serde_json::to_value(&cmd).unwrap();
        // The action is nested under the "action" field; its own tag is "action" too.
        assert_eq!(v["action"]["action"], "run");
        assert_eq!(v["action"]["role"], "replica");
        assert_eq!(v["action"]["upstream"], "orders-0");
        assert_eq!(v["epoch"], 3);
        assert_eq!(serde_json::from_value::<AgentCommand>(v).unwrap(), cmd);
    }

    #[test]
    fn run_without_restore_field_still_parses_and_omits_it() {
        let old = serde_json::json!({"action":"run","role":"primary","upstream":null,"mode":"async"});
        let run: CommandAction = serde_json::from_value(old).unwrap();
        assert!(matches!(run, CommandAction::Run { restore: None, .. }));
        assert!(serde_json::to_value(&run).unwrap().get("restore").is_none());
        let with = CommandAction::Run {
            role: Role::Primary,
            upstream: None,
            mode: ReplicationMode::Async,
            restore: Some(RestoreFrom { prefix: backup_prefix("a"), target_time: Some(Utc::now()) }),
        };
        let v = serde_json::to_value(&with).unwrap();
        assert_eq!(v["restore"]["prefix"], "s3://minirds-backups/a");
        assert_eq!(serde_json::from_value::<CommandAction>(v).unwrap(), with);
    }

    #[test]
    fn backup_types_round_trip() {
        let b = BackupInfo { name: "base_1".into(), finish_time: Utc::now() };
        let v: Vec<BackupInfo> = serde_json::from_str(&serde_json::to_string(&vec![b.clone()]).unwrap()).unwrap();
        assert_eq!(v, vec![b]);
        let r = BackupRequest { requested_at: Utc::now() };
        assert_eq!(serde_json::from_str::<BackupRequest>(&serde_json::to_string(&r).unwrap()).unwrap(), r);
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
        assert_eq!(format_lsn(0x16_B374D848), "16/B374D848");
        assert_eq!(format_lsn(0), "0/0");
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
