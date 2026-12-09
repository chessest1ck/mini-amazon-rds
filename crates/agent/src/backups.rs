//! Scheduled and on-demand base backups of the primary on this host.
//!
//! Every few seconds the agent looks at each local primary. A primary that is
//! running, reachable, not in recovery and not fenced gets a base backup
//! (`wal-g backup-push`) when one is due: none exists yet, someone asked for
//! one through the API (`backup_request`), or the last one is older than the
//! interval. The list of backups (`wal-g backup-list`) is stored in etcd at
//! `keys::backups(cluster)` for the API to serve.

use std::collections::HashMap;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use chrono::{DateTime, Utc};
use common::pg;
use common::{
    AgentCommand, BackupInfo, BackupRequest, ClusterId, CommandAction, HostId, InstanceId, Role,
    instance_addr, keys,
};
use etcd_client::Client;
use serde::Deserialize;
use tracing::{info, warn};

use crate::commands::list_commands;
use crate::fence::Fenced;
use crate::runtime::Runtime;

/// How often the loop looks at the local primaries.
pub const CHECK_EVERY: Duration = Duration::from_secs(5);
/// After a failed backup, wait at least this long before trying again.
pub const RETRY_AFTER_FAILURE: Duration = Duration::from_secs(30);
/// Time between scheduled backups when `MINIRDS_BACKUP_INTERVAL_SECS` is not set.
pub const DEFAULT_INTERVAL_SECS: i64 = 3600;
const DATA_DIR: &str = "/var/lib/postgresql/data";

/// Is a new base backup due? Pure, so it is easy to test.
/// - `last_ok`: finish time of the newest backup in `/backups`.
/// - `request`: `requested_at` of the pending `/backup_request`, if any.
/// - `have_any`: `/backups` is not empty.
pub fn backup_due(
    last_ok: Option<DateTime<Utc>>,
    request: Option<DateTime<Utc>>,
    have_any: bool,
    now: DateTime<Utc>,
    interval: chrono::Duration,
) -> bool {
    if !have_any {
        return true;
    }
    match (last_ok, request) {
        (None, _) => true,
        (Some(last), Some(req)) if req > last => true,
        (Some(last), _) => now - last >= interval,
    }
}

#[derive(Deserialize)]
struct RawBackup {
    backup_name: String,
    finish_time: DateTime<Utc>,
}

/// Parse the output of `wal-g backup-list --detail --json` into backups, oldest first.
/// Empty output (no backups yet) is an empty list.
pub fn parse_backup_list(output: &str) -> Result<Vec<BackupInfo>> {
    let trimmed = output.trim();
    if trimmed.is_empty() || trimmed == "null" {
        return Ok(Vec::new());
    }
    let raw: Vec<RawBackup> =
        serde_json::from_str(trimmed).context("cannot parse wal-g backup-list output")?;
    let mut list: Vec<BackupInfo> = raw
        .into_iter()
        .map(|b| BackupInfo { name: b.backup_name, finish_time: b.finish_time })
        .collect();
    list.sort_by_key(|b| b.finish_time);
    Ok(list)
}

/// Scheduled backup interval from `MINIRDS_BACKUP_INTERVAL_SECS`.
pub fn interval_from_env() -> chrono::Duration {
    let secs = std::env::var("MINIRDS_BACKUP_INTERVAL_SECS")
        .ok()
        .and_then(|v| v.trim().parse::<i64>().ok())
        .filter(|s| *s > 0)
        .unwrap_or(DEFAULT_INTERVAL_SECS);
    chrono::Duration::seconds(secs)
}

/// What the loop remembers about one local primary.
#[derive(Default)]
struct InstanceState {
    /// `/backups` was refreshed from `backup-list` since this loop first saw it.
    refreshed: bool,
    last_failure: Option<Instant>,
}

/// Look at the local primaries every 5 s, forever. A failed round is logged.
/// The loop is sequential, so two backups of one instance never overlap.
pub async fn run_backup_loop(mut client: Client, rt: Runtime, host: HostId, fenced: Fenced) {
    let interval = interval_from_env();
    let mut states: HashMap<InstanceId, InstanceState> = HashMap::new();
    let mut tick = tokio::time::interval(CHECK_EVERY);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tick.tick().await;
        if let Err(e) = backup_once(&mut client, &rt, &host, &fenced, interval, &mut states).await {
            warn!(%host, error = %e, "backup check failed");
        }
    }
}

async fn backup_once(
    client: &mut Client,
    rt: &Runtime,
    host: &HostId,
    fenced: &Fenced,
    interval: chrono::Duration,
    states: &mut HashMap<InstanceId, InstanceState>,
) -> Result<()> {
    let running: HashMap<InstanceId, bool> = rt.list_local(host).await?.into_iter().collect();
    let commands = list_commands(client, host).await?;
    // Forget instances that are no longer primaries here, so a later return starts fresh.
    states.retain(|i, _| commands.iter().any(|c| &c.instance == i && wants_primary(c)));
    for cmd in commands.iter().filter(|c| wants_primary(c)) {
        if running.get(&cmd.instance) != Some(&true) {
            continue;
        }
        if fenced.lock().unwrap().contains(&cmd.instance) {
            continue;
        }
        if !is_writable_primary(&cmd.instance).await {
            continue;
        }
        let state = states.entry(cmd.instance.clone()).or_default();
        if let Err(e) = backup_instance(client, rt, cmd, state, interval).await {
            warn!(instance = %cmd.instance, error = %e, "backup check failed");
        }
    }
    Ok(())
}

fn wants_primary(cmd: &AgentCommand) -> bool {
    matches!(cmd.action, CommandAction::Run { role: Role::Primary, .. })
}

/// Reachable and not in recovery (a restoring or replica instance is skipped).
async fn is_writable_primary(instance: &InstanceId) -> bool {
    let Ok(c) = pg::connect(&instance_addr(instance)).await else {
        return false;
    };
    match c.query_one("SELECT pg_is_in_recovery()", &[]).await {
        Ok(row) => !row.get::<_, bool>(0),
        Err(_) => false,
    }
}

async fn backup_instance(
    client: &mut Client,
    rt: &Runtime,
    cmd: &AgentCommand,
    state: &mut InstanceState,
    interval: chrono::Duration,
) -> Result<()> {
    if let Some(failed_at) = state.last_failure
        && failed_at.elapsed() < RETRY_AFTER_FAILURE
    {
        return Ok(());
    }
    if !state.refreshed {
        // A restarted agent does not know the state: take it from WAL-G.
        // On a brand new cluster the list is empty; a failure is not fatal here.
        match list_backups(rt, &cmd.instance).await {
            Ok(list) => put_json(client, &keys::backups(&cmd.cluster), &list).await?,
            Err(e) => warn!(instance = %cmd.instance, error = %e, "cannot list backups yet"),
        }
        state.refreshed = true;
    }
    let list: Vec<BackupInfo> = get_json(client, &keys::backups(&cmd.cluster)).await?.unwrap_or_default();
    let request: Option<BackupRequest> = get_json(client, &keys::backup_request(&cmd.cluster)).await?;
    let last_ok = list.iter().map(|b| b.finish_time).max();
    if !backup_due(last_ok, request.map(|r| r.requested_at), !list.is_empty(), Utc::now(), interval) {
        return Ok(());
    }
    match run_backup(rt, &cmd.instance, &cmd.cluster, client).await {
        Ok(()) => state.last_failure = None,
        Err(e) => {
            state.last_failure = Some(Instant::now());
            return Err(e);
        }
    }
    Ok(())
}

async fn run_backup(rt: &Runtime, instance: &InstanceId, cluster: &ClusterId, client: &mut Client) -> Result<()> {
    info!(%instance, "starting backup");
    let (code, out) = rt
        .exec_as(instance, Some("postgres"), &["wal-g", "backup-push", DATA_DIR])
        .await?;
    if code != 0 {
        bail!("wal-g backup-push exited with {code}: {}", out.trim());
    }
    let list = list_backups(rt, instance).await?;
    put_json(client, &keys::backups(cluster), &list).await?;
    info!(%instance, backups = list.len(), "backup done");
    Ok(())
}

async fn list_backups(rt: &Runtime, instance: &InstanceId) -> Result<Vec<BackupInfo>> {
    let (code, out) = rt
        .exec_as(instance, Some("postgres"), &["wal-g", "backup-list", "--detail", "--json"])
        .await?;
    if code != 0 {
        bail!("wal-g backup-list exited with {code}");
    }
    parse_backup_list(&out)
}

async fn put_json<T: serde::Serialize>(client: &mut Client, key: &str, value: &T) -> Result<()> {
    client.put(key, serde_json::to_vec(value)?, None).await?;
    Ok(())
}

async fn get_json<T: serde::de::DeserializeOwned>(client: &mut Client, key: &str) -> Result<Option<T>> {
    let resp = client.get(key, None).await?;
    match resp.kvs().first() {
        None => Ok(None),
        Some(kv) => Ok(Some(serde_json::from_slice(kv.value()).with_context(|| format!("bad JSON at {key}"))?)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn t(s: &str) -> DateTime<Utc> {
        s.parse().unwrap()
    }

    const HOUR: fn() -> chrono::Duration = || chrono::Duration::hours(1);

    #[test]
    fn due_when_there_is_no_backup() {
        assert!(backup_due(None, None, false, t("2026-12-09T10:00:00Z"), HOUR()));
    }

    #[test]
    fn not_due_right_after_a_backup() {
        let last = t("2026-12-09T10:00:00Z");
        assert!(!backup_due(Some(last), None, true, t("2026-12-09T10:30:00Z"), HOUR()));
    }

    #[test]
    fn due_when_the_interval_has_passed() {
        let last = t("2026-12-09T10:00:00Z");
        assert!(backup_due(Some(last), None, true, t("2026-12-09T11:00:00Z"), HOUR()));
    }

    #[test]
    fn due_when_a_request_is_newer_than_the_last_backup() {
        let last = t("2026-12-09T10:00:00Z");
        let req = t("2026-12-09T10:10:00Z");
        assert!(backup_due(Some(last), Some(req), true, t("2026-12-09T10:11:00Z"), HOUR()));
    }

    #[test]
    fn an_old_request_does_not_trigger_again() {
        let req = t("2026-12-09T10:00:00Z");
        let last = t("2026-12-09T10:05:00Z");
        assert!(!backup_due(Some(last), Some(req), true, t("2026-12-09T10:06:00Z"), HOUR()));
    }

    #[test]
    fn a_request_with_no_finished_backup_is_due() {
        assert!(backup_due(None, Some(t("2026-12-09T10:00:00Z")), true, t("2026-12-09T10:01:00Z"), HOUR()));
    }

    #[test]
    fn parses_wal_g_detail_json() {
        // Shape of `wal-g backup-list --detail --json` in WAL-G v3, newest listed first here
        // on purpose: the parser sorts oldest first.
        let sample = r#"[
  {"backup_name":"base_000000010000000000000004","time":"2026-12-09T10:30:02.123456Z","wal_file_name":"000000010000000000000004","storage_name":"default","start_time":"2026-12-09T10:30:00.500000Z","finish_time":"2026-12-09T10:30:02.123456Z","hostname":"orders-0","data_dir":"/var/lib/postgresql/data","pg_version":170000,"start_lsn":67108904,"finish_lsn":67109208,"is_permanent":false,"system_identifier":7447000000000000000,"uncompressed_size":23411234,"compressed_size":3011234},
  {"backup_name":"base_000000010000000000000002","time":"2026-12-09T10:00:00.5Z","wal_file_name":"000000010000000000000002","storage_name":"default","start_time":"2026-12-09T09:59:58.000000Z","finish_time":"2026-12-09T10:00:00.123456Z","hostname":"orders-0","data_dir":"/var/lib/postgresql/data","pg_version":170000,"start_lsn":33554472,"finish_lsn":33554776,"is_permanent":false}
]"#;
        let list = parse_backup_list(sample).unwrap();
        assert_eq!(list.len(), 2);
        assert_eq!(list[0].name, "base_000000010000000000000002");
        assert_eq!(list[0].finish_time, t("2026-12-09T10:00:00.123456Z"));
        assert_eq!(list[1].name, "base_000000010000000000000004");
    }

    #[test]
    fn empty_output_is_an_empty_list() {
        assert!(parse_backup_list("").unwrap().is_empty());
        assert!(parse_backup_list("  \n").unwrap().is_empty());
        assert!(parse_backup_list("[]").unwrap().is_empty());
    }

    #[test]
    fn garbage_is_an_error() {
        assert!(parse_backup_list("ERROR: no storage").is_err());
    }
}
