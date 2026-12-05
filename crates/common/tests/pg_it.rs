//! Integration tests for common::pg against a real database.
//! They are #[ignore]d so plain `cargo test` skips them. To run:
//!
//!   docker run -d --name pg-it -p 55432:5432 -e POSTGRES_PASSWORD=postgres \
//!     -e MINIRDS_ROLE=primary -e MINIRDS_INSTANCE=pg-it minirds/postgres:17
//!   cargo test -p common --test pg_it -- --ignored --test-threads=1
//!
//! --test-threads=1 runs them one at a time: the fence test kicks out every
//! other connection, which would break tests running at the same moment.

use common::pg;
use tokio_postgres::error::SqlState;

const ADDR: &str = "127.0.0.1:55432";

#[tokio::test]
#[ignore]
async fn probe_primary_reports_not_in_recovery_and_lsn_grows() {
    let c = pg::connect(ADDR).await.unwrap();
    let before = pg::probe(&c).await.unwrap();
    assert!(!before.in_recovery, "a primary is not in recovery");
    assert_eq!(before.upstream, None, "a primary follows nobody");

    c.batch_execute("CREATE TABLE IF NOT EXISTS it_t (v int); INSERT INTO it_t VALUES (1);")
        .await
        .unwrap();

    let after = pg::probe(&c).await.unwrap();
    assert!(
        after.lsn > before.lsn,
        "LSN must grow after a write: {} -> {}",
        before.lsn,
        after.lsn
    );
}

#[tokio::test]
#[ignore]
async fn fence_makes_writes_fail() {
    let admin = pg::connect(ADDR).await.unwrap();
    pg::fence_read_only(&admin).await.unwrap();

    // A brand-new connection must not be able to write.
    let c = pg::connect(ADDR).await.unwrap();
    let err = c
        .batch_execute("CREATE TABLE it_fenced (v int)")
        .await
        .unwrap_err();
    assert_eq!(
        err.code(),
        Some(&SqlState::READ_ONLY_SQL_TRANSACTION),
        "{err}"
    );

    // Undo the fence so the other tests can write again.
    // Three separate calls: several statements sent in one go run as one
    // transaction, and ALTER SYSTEM is not allowed inside a transaction.
    c.batch_execute("SET default_transaction_read_only = off")
        .await
        .unwrap();
    c.batch_execute("ALTER SYSTEM RESET default_transaction_read_only")
        .await
        .unwrap();
    c.batch_execute("SELECT pg_reload_conf()").await.unwrap();
}

#[tokio::test]
#[ignore]
async fn direct_check_false_on_closed_port() {
    assert!(!pg::direct_check("127.0.0.1:1").await);
}

#[tokio::test]
#[ignore]
async fn direct_check_true_on_live_db() {
    assert!(pg::direct_check(ADDR).await);
}

#[tokio::test]
#[ignore]
async fn drop_slot_is_idempotent() {
    let c = pg::connect(ADDR).await.unwrap();
    c.batch_execute("SELECT pg_create_physical_replication_slot('slot_x_1')")
        .await
        .unwrap();

    pg::drop_slot(&c, &"x-1".to_string()).await.unwrap();
    pg::drop_slot(&c, &"x-1".to_string()).await.unwrap(); // second time: nothing to drop, still Ok

    let left: i64 = c
        .query_one(
            "SELECT count(*) FROM pg_replication_slots WHERE slot_name = 'slot_x_1'",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(left, 0);
}
