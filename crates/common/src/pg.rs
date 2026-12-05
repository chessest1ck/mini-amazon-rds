//! Talking to one PostgreSQL instance: connect, and ask it about its state.
//! Used by the agent (status reports) and the controller (direct health check).

use std::time::Duration;

use anyhow::{Context, Result, bail};
use tokio_postgres::error::SqlState;
use tokio_postgres::{Client, NoTls};

use crate::{InstanceId, parse_lsn};

// state checking for instance
#[derive(Clone, Debug, PartialEq)]
pub struct PgProbe {
    /// true = read-only copy (replica), false = primary.
    pub in_recovery: bool,
    /// Primary: its current WAL position. Replica: the WAL it has received.
    pub lsn: u64,
    /// WAL already applied (visible to queries). On a primary, the same as `lsn`.
    pub replay_lsn: u64,
    /// Goes up by one after every promotion.
    pub timeline: u32,
    /// Replica only: the host it is streaming from.
    pub upstream: Option<InstanceId>,
}

/// Open a connection to `addr` ("host:port"), giving up after 1 second.
pub async fn connect(addr: &str) -> Result<Client> {
    let (host, port) = addr
        .split_once(':')
        .with_context(|| format!("address must be host:port, got {addr}"))?;
    let conn_str = format!(
        "host={host} port={port} user=postgres password=postgres dbname=postgres connect_timeout=1"
    );

    let (client, connection) = tokio::time::timeout(
        Duration::from_secs(1),
        tokio_postgres::connect(&conn_str, NoTls),
    )
    .await
    .with_context(|| format!("connect to {addr} timed out"))?
    .with_context(|| format!("connect to {addr} failed"))?;

    // The connection object does the actual network work. It must run in the
    // background for as long as we use `client`.
    tokio::spawn(async move {
        let _ = connection.await;
    });
    Ok(client)
}

/// Ask the instance the four status questions.
pub async fn probe(c: &Client) -> Result<PgProbe> {
    // 1. Am I a copy?
    let in_recovery: bool = c.query_one("SELECT pg_is_in_recovery()", &[]).await?.get(0);

    // 2. How far am I?
    let lsn_sql = if in_recovery {
        "SELECT COALESCE(pg_last_wal_receive_lsn(), pg_last_wal_replay_lsn())::text"
    } else {
        "SELECT pg_current_wal_lsn()::text"
    };
    let lsn_text: Option<String> = c.query_one(lsn_sql, &[]).await?.get(0);
    let lsn = match lsn_text {
        Some(t) => match parse_lsn(&t) {
            Some(v) => v,
            None => bail!("cannot parse LSN {t:?}"),
        },
        None => 0,
    };

    // 2b. How much of it is applied? (a replica can receive faster than it replays)
    let replay_lsn = if in_recovery {
        let t: Option<String> = c
            .query_one("SELECT pg_last_wal_replay_lsn()::text", &[])
            .await?
            .get(0);
        match t {
            Some(t) => parse_lsn(&t).with_context(|| format!("cannot parse LSN {t:?}"))?,
            None => 0,
        }
    } else {
        lsn
    };

    // 3. Which timeline?
    let timeline: i32 = c
        .query_one("SELECT timeline_id FROM pg_control_checkpoint()", &[])
        .await?
        .get(0);

    // 4. Who am I copying from? (no row = not streaming right now)
    let upstream = if in_recovery {
        match c
            .query_opt("SELECT sender_host FROM pg_stat_wal_receiver", &[])
            .await?
        {
            Some(row) => row.get::<_, Option<String>>(0),
            None => None,
        }
    } else {
        None
    };

    Ok(PgProbe {
        in_recovery,
        lsn,
        replay_lsn,
        timeline: timeline as u32,
        upstream,
    })
}

/// Turn a replica into a primary (`pg_promote`), waiting up to 30 s.
/// Already a primary? Then there is nothing to do, which keeps it safe to repeat.
pub async fn promote(c: &Client) -> Result<()> {
    let in_recovery: bool = c.query_one("SELECT pg_is_in_recovery()", &[]).await?.get(0);
    if !in_recovery {
        return Ok(());
    }
    let done: bool = c
        .query_one("SELECT pg_promote(true, 30)", &[])
        .await?
        .get(0);
    if !done {
        bail!("pg_promote did not finish within 30 s");
    }
    Ok(())
}

/// `ALTER SYSTEM SET name = 'value'` and reload, like you did by hand in psql.
pub async fn set_conf_and_reload(c: &Client, name: &str, value: &str) -> Result<()> {
    if !valid_setting_name(name) {
        bail!("invalid setting name {name:?}");
    }
    let sql = format!("ALTER SYSTEM SET {name} = {}", quote_literal(value));
    c.batch_execute(&sql).await?;
    c.batch_execute("SELECT pg_reload_conf()").await?;
    Ok(())
}

/// Make the database refuse writes, and kick out everyone connected
/// (except this connection) so nobody keeps writing through an old session.
pub async fn fence_read_only(c: &Client) -> Result<()> {
    set_conf_and_reload(c, "default_transaction_read_only", "on").await?;
    c.batch_execute(
        "SELECT pg_terminate_backend(pid) FROM pg_stat_activity \
         WHERE backend_type = 'client backend' AND pid <> pg_backend_pid()",
    )
    .await?;
    Ok(())
}

/// Drop `replica`'s slot on this (primary) instance. No slot = nothing to do.
pub async fn drop_slot(c: &Client, replica: &InstanceId) -> Result<()> {
    let slot = slot_name(replica);
    let mut attempt = 1;
    loop {
        // A slot in use can't be dropped, so first disconnect the replica using it.
        c.execute(
            "SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots \
             WHERE slot_name = $1 AND active_pid IS NOT NULL",
            &[&slot],
        )
        .await?;
        let dropped = c
            .execute(
                "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = $1",
                &[&slot],
            )
            .await;
        match dropped {
            Ok(_) => return Ok(()),
            // "object in use": the replica's connection hasn't closed yet. Wait and retry.
            Err(e) if e.code() == Some(&SqlState::OBJECT_IN_USE) && attempt < 3 => {
                attempt += 1;
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
            Err(e) => return Err(e.into()),
        }
    }
}

/// "Is this database really alive?" Up to 3 tries, 500 ms apart.
/// Each try (connect + SELECT 1) must finish within 1 s. Any success = alive.
pub async fn direct_check(addr: &str) -> bool {
    for attempt in 0..3 {
        if attempt > 0 {
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        let one_try = async {
            let c = connect(addr).await?;
            c.query_one("SELECT 1", &[]).await?;
            anyhow::Ok(())
        };
        if let Ok(Ok(())) = tokio::time::timeout(Duration::from_secs(1), one_try).await {
            return true;
        }
    }
    false
}

/// Setting names are plain words like `primary_conninfo`.
fn valid_setting_name(name: &str) -> bool {
    !name.is_empty() && name.chars().all(|ch| ch.is_ascii_lowercase() || ch == '_')
}

/// Wrap text in single quotes for SQL, doubling any quote inside it.
fn quote_literal(v: &str) -> String {
    format!("'{}'", v.replace('\'', "''"))
}

/// Name of a replica's replication slot on its primary.
/// Same rule as entrypoint.sh: "orders-1" -> "slot_orders_1".
pub fn slot_name(replica: &InstanceId) -> String {
    format!("slot_{}", replica.replace('-', "_"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn slot_name_format() {
        assert_eq!(slot_name(&"orders-1".into()), "slot_orders_1");
    }

    #[test]
    fn quote_literal_doubles_quotes() {
        assert_eq!(quote_literal("on"), "'on'");
        assert_eq!(quote_literal(r#"ANY 1 ("a-2")"#), r#"'ANY 1 ("a-2")'"#);
        assert_eq!(quote_literal("it's"), "'it''s'");
    }

    #[test]
    fn setting_name_rejects_sql() {
        assert!(valid_setting_name("primary_conninfo"));
        assert!(!valid_setting_name("x; DROP TABLE t"));
        assert!(!valid_setting_name(""));
    }
}
