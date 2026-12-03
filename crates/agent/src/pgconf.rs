use common::{InstanceId, ReplicationMode};

/// async mode, or sync mode with no replicas left, gives "" which means
/// don't wait for any replica before saying committed
pub fn sync_standby_names(mode: ReplicationMode, names: &[InstanceId]) -> String {
    if mode == ReplicationMode::Async || names.is_empty() {
        return String::new();
    }
    let quoted: Vec<String> = names.iter().map(|n| format!("\"{n}\"")).collect();
    format!("ANY 1 ({})", quoted.join(","))
}

pub fn primary_conninfo(upstream: &InstanceId, me: &InstanceId) -> String {
    format!("host={upstream} port=5432 user=postgres password=postgres application_name={me}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use common::ReplicationMode::{Async, Sync};

    #[test]
    fn sync_names_async_is_empty() {
        assert_eq!(sync_standby_names(Async, &["a-1".into()]), "");
    }

    #[test]
    fn sync_names_quorum() {
        assert_eq!(
            sync_standby_names(Sync, &["a-2".into(), "a-3".into()]),
            r#"ANY 1 ("a-2","a-3")"#
        );
    }

    #[test]
    fn sync_names_sync_empty_list() {
        assert_eq!(sync_standby_names(Sync, &[]), "");
    }

    #[test]
    fn conninfo() {
        assert_eq!(
            primary_conninfo(&"a-1".into(), &"a-2".into()),
            "host=a-1 port=5432 user=postgres password=postgres application_name=a-2"
        );
    }
}
