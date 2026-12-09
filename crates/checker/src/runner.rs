//! The two commands: `write` (insert sequential ids, record acks) and `verify`.

use crate::ackfile::read_acks;
use crate::analyze::{Ack, Report, analyze};
use anyhow::{Context, Result, bail};
use chrono::Utc;
use std::collections::HashSet;
use std::io::Write;
use std::path::Path;
use std::time::{Duration, Instant};
use tokio::time::{sleep, timeout};
use tokio_postgres::{Client, NoTls};

const OP_TIMEOUT: Duration = Duration::from_secs(5);
const VERIFY_QUERY_TIMEOUT: Duration = Duration::from_secs(60);
const RETRY_EVERY: Duration = Duration::from_millis(100);

/// "60s", "1500ms", "2m" or a bare number of seconds.
pub fn parse_duration(s: &str) -> Result<Duration> {
    let s = s.trim();
    let (num, unit_ms) = if let Some(n) = s.strip_suffix("ms") {
        (n, 1)
    } else if let Some(n) = s.strip_suffix('s') {
        (n, 1000)
    } else if let Some(n) = s.strip_suffix('m') {
        (n, 60_000)
    } else {
        (s, 1000)
    };
    let n: u64 = num.trim().parse().with_context(|| format!("bad duration {s:?} (use 60s, 1500ms, 2m)"))?;
    Ok(Duration::from_millis(n * unit_ms))
}

async fn connect(dsn: &str) -> Result<Client> {
    timeout(OP_TIMEOUT, async {
        let (client, conn) = tokio_postgres::connect(dsn, NoTls).await?;
        tokio::spawn(async move {
            if let Err(e) = conn.await {
                eprintln!("connection closed: {e}");
            }
        });
        anyhow::Ok(client)
    })
    .await
    .context("connect timed out")?
}

/// Connect, create `checks` if needed, return the client and `max(id)` (0 if empty).
async fn setup(dsn: &str) -> Result<(Client, u64)> {
    let client = connect(dsn).await?;
    timeout(OP_TIMEOUT, async {
        client
            .execute("CREATE TABLE IF NOT EXISTS checks (id bigint PRIMARY KEY, t timestamptz)", &[])
            .await?;
        let row = client.query_one("SELECT coalesce(max(id), 0) FROM checks", &[]).await?;
        anyhow::Ok((client, row.get::<_, i64>(0) as u64))
    })
    .await
    .context("setup timed out")?
}

#[derive(Debug)]
pub struct WriteSummary {
    pub acked: usize,
    /// Inserts that failed or timed out; their ids are not retried.
    pub failed: usize,
}

pub async fn write(dsn: &str, duration: Duration, out: &Path) -> Result<WriteSummary> {
    let deadline = Instant::now() + duration;

    let mut file_max = 0;
    let mut open = std::fs::OpenOptions::new();
    open.create(true).append(true);
    let mut needs_newline = false;
    if out.exists() {
        let prev = read_acks(out)?;
        file_max = prev.acks.iter().map(|a| a.id).max().unwrap_or(0);
        needs_newline = prev.needs_newline;
        // Drop a truncated last line so new lines do not glue onto it.
        std::fs::OpenOptions::new()
            .write(true)
            .open(out)
            .and_then(|f| f.set_len(prev.valid_len))
            .with_context(|| format!("truncating {}", out.display()))?;
    }
    let mut file = open.open(out).with_context(|| format!("opening {}", out.display()))?;
    if needs_newline {
        file.write_all(b"\n")?;
    }

    let (client, table_max) = loop {
        match setup(dsn).await {
            Ok(x) => break x,
            Err(e) if Instant::now() < deadline => {
                eprintln!("database not ready: {e:#}");
                sleep(RETRY_EVERY).await;
            }
            Err(e) => bail!("database never became ready: {e:#}"),
        }
    };
    let mut client = Some(client);
    let mut next_id = table_max.max(file_max) + 1;
    let mut summary = WriteSummary { acked: 0, failed: 0 };

    while Instant::now() < deadline {
        let c = match client.take() {
            Some(c) => c,
            None => match connect(dsn).await {
                Ok(c) => c,
                Err(e) => {
                    eprintln!("reconnect failed: {e:#}");
                    sleep(RETRY_EVERY).await;
                    continue;
                }
            },
        };
        let id = next_id;
        next_id += 1; // never retried: if the insert fails its outcome is unknown
        let sent_at = Utc::now();
        let res = timeout(
            OP_TIMEOUT,
            c.execute("INSERT INTO checks (id, t) VALUES ($1, now())", &[&(id as i64)]),
        )
        .await;
        match res {
            Ok(Ok(_)) => {
                let ack = Ack { id, sent_at, acked_at: Utc::now() };
                let mut line = serde_json::to_string(&ack)?;
                line.push('\n');
                file.write_all(line.as_bytes()).context("writing ack")?;
                file.flush()?;
                summary.acked += 1;
                client = Some(c);
            }
            Ok(Err(e)) => {
                eprintln!("insert {id} failed: {e}");
                summary.failed += 1;
                sleep(RETRY_EVERY).await; // client dropped: next round reconnects
            }
            Err(_) => {
                eprintln!("insert {id} timed out");
                summary.failed += 1;
                sleep(RETRY_EVERY).await;
            }
        }
    }
    if summary.acked == 0 {
        bail!("no insert was acknowledged in {duration:?} ({} failed)", summary.failed);
    }
    Ok(summary)
}

pub async fn verify(dsn: &str, acks: &Path) -> Result<Report> {
    let acks = read_acks(acks)?.acks;
    let client = connect(dsn).await?;
    let rows = timeout(VERIFY_QUERY_TIMEOUT, client.query("SELECT id FROM checks", &[]))
        .await
        .context("reading checks timed out")?
        .context("reading checks")?;
    let present: HashSet<u64> = rows.iter().map(|r| r.get::<_, i64>(0) as u64).collect();
    Ok(analyze(&acks, &present))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn durations() {
        assert_eq!(parse_duration("60s").unwrap(), Duration::from_secs(60));
        assert_eq!(parse_duration("1500ms").unwrap(), Duration::from_millis(1500));
        assert_eq!(parse_duration("2m").unwrap(), Duration::from_secs(120));
        assert_eq!(parse_duration("90").unwrap(), Duration::from_secs(90));
        assert!(parse_duration("abc").is_err());
        assert!(parse_duration("").is_err());
    }
}
