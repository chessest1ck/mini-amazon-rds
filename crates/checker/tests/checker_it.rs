//! Needs docker and the `minirds/postgres:17` image. Run with `--ignored`.
//! Each test starts its own PostgreSQL container, removed on drop.

use minirds_check::analyze::Report;
use std::process::{Command, Output, Stdio};
use std::time::{Duration, Instant};
use tokio_postgres::NoTls;

const BIN: &str = env!("CARGO_BIN_EXE_minirds-check");

static NEXT: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);

struct Pg {
    name: String,
    port: u16,
}

impl Pg {
    async fn start() -> Pg {
        let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
        let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let name = format!("minirds-check-it-{}-{n}", std::process::id());
        let pg = Pg { name, port }; // Drop removes the container even if startup fails
        let out = Command::new("docker")
            .args(["run", "-d", "--name", &pg.name, "-p", &format!("127.0.0.1:{port}:5432")])
            .args(["-e", "POSTGRES_PASSWORD=postgres", "-e", "MINIRDS_ROLE=primary"])
            .args(["-e", &format!("MINIRDS_INSTANCE={}", pg.name), "minirds/postgres:17"])
            .output()
            .unwrap();
        assert!(out.status.success(), "docker run: {}", String::from_utf8_lossy(&out.stderr));
        pg.wait_ready().await;
        pg
    }

    fn dsn(&self) -> String {
        format!("host=127.0.0.1 port={} user=postgres password=postgres dbname=postgres", self.port)
    }

    /// A real PostgreSQL handshake: docker's port proxy accepts TCP even when nothing listens,
    /// and the official entrypoint runs a temporary server during init.
    async fn wait_ready(&self) {
        let end = Instant::now() + Duration::from_secs(90);
        loop {
            if let Ok(Ok((c, conn))) =
                tokio::time::timeout(Duration::from_secs(3), tokio_postgres::connect(&self.dsn(), NoTls)).await
            {
                tokio::spawn(conn);
                if c.simple_query("select 1").await.is_ok() {
                    return;
                }
            }
            assert!(Instant::now() < end, "postgres in {} never became ready", self.name);
            tokio::time::sleep(Duration::from_millis(300)).await;
        }
    }

    async fn sql(&self, q: &str) {
        let (c, conn) = tokio_postgres::connect(&self.dsn(), NoTls).await.unwrap();
        tokio::spawn(conn);
        c.batch_execute(q).await.unwrap();
    }
}

impl Drop for Pg {
    fn drop(&mut self) {
        let _ = Command::new("docker").args(["rm", "-f", &self.name]).output();
    }
}

fn acks_path(tag: &str) -> std::path::PathBuf {
    std::env::temp_dir().join(format!("minirds-check-it-{}-{tag}.jsonl", std::process::id()))
}

fn write_cmd(pg: &Pg, secs: u32, out: &std::path::Path) -> Command {
    let mut c = Command::new(BIN);
    c.args(["write", "--dsn", &pg.dsn(), "--duration", &format!("{secs}s"), "--out"]).arg(out);
    c
}

fn verify(pg: &Pg, acks: &std::path::Path) -> Output {
    Command::new(BIN).args(["verify", "--dsn", &pg.dsn(), "--acks"]).arg(acks).output().unwrap()
}

fn report(o: &Output) -> Report {
    serde_json::from_slice(&o.stdout).unwrap_or_else(|e| {
        panic!("bad report {e}: {} / {}", String::from_utf8_lossy(&o.stdout), String::from_utf8_lossy(&o.stderr))
    })
}

#[tokio::test]
#[ignore]
async fn clean_run_reports_no_loss() {
    let pg = Pg::start().await;
    let acks = acks_path("clean");
    let _ = std::fs::remove_file(&acks);
    let o = write_cmd(&pg, 3, &acks).output().unwrap();
    assert_eq!(o.status.code(), Some(0), "{}", String::from_utf8_lossy(&o.stderr));
    let o = verify(&pg, &acks);
    assert_eq!(o.status.code(), Some(0), "{}", String::from_utf8_lossy(&o.stderr));
    let r = report(&o);
    assert!(r.acked > 10, "{r:?}");
    assert!(r.lost.is_empty());
    assert_eq!(r.unknown_present, 0);
    assert!(r.p50_ms > 0.0);

    // a second run continues after the last id instead of colliding with it
    let o = write_cmd(&pg, 1, &acks).output().unwrap();
    assert_eq!(o.status.code(), Some(0), "{}", String::from_utf8_lossy(&o.stderr));
    let r2 = report(&verify(&pg, &acks));
    assert!(r2.acked > r.acked && r2.lost.is_empty(), "{r2:?}");
    std::fs::remove_file(&acks).unwrap();
}

#[tokio::test]
#[ignore]
async fn deleted_row_is_reported_lost() {
    let pg = Pg::start().await;
    let acks = acks_path("lost");
    let _ = std::fs::remove_file(&acks);
    let o = write_cmd(&pg, 2, &acks).output().unwrap();
    assert_eq!(o.status.code(), Some(0), "{}", String::from_utf8_lossy(&o.stderr));
    pg.sql("DELETE FROM checks WHERE id = 3").await;
    let o = verify(&pg, &acks);
    assert_eq!(o.status.code(), Some(2), "{}", String::from_utf8_lossy(&o.stderr));
    assert_eq!(report(&o).lost, vec![3]);
    std::fs::remove_file(&acks).unwrap();
}

#[tokio::test]
#[ignore]
async fn survives_database_restart() {
    let pg = Pg::start().await;
    let acks = acks_path("restart");
    let _ = std::fs::remove_file(&acks);
    let child = write_cmd(&pg, 12, &acks)
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    tokio::time::sleep(Duration::from_secs(3)).await;
    let o = Command::new("docker").args(["restart", "-t", "2", &pg.name]).output().unwrap();
    assert!(o.status.success(), "{}", String::from_utf8_lossy(&o.stderr));
    let o = child.wait_with_output().unwrap();
    assert_eq!(o.status.code(), Some(0), "{}", String::from_utf8_lossy(&o.stderr));
    let o = verify(&pg, &acks);
    assert_eq!(o.status.code(), Some(0), "{}", String::from_utf8_lossy(&o.stderr));
    let r = report(&o);
    assert!(r.lost.is_empty(), "{r:?}");
    assert!(r.max_unavailable_ms > 200, "restart should show as unavailability: {r:?}");
    std::fs::remove_file(&acks).unwrap();
}
