//! Postgres-backed regression tests for SQLx pool transaction hygiene under
//! cancellation.
//!
//! Skipped when `ATHENA_TEST_DATABASE_URL` is unset.

use std::time::Duration;

use athena_core_control_service::store::pg_pool_options;
use sqlx::PgPool;

async fn connect_single_connection_pool() -> Option<PgPool> {
    let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
        println!("skipped: ATHENA_TEST_DATABASE_URL not set");
        return None;
    };
    Some(
        pg_pool_options()
            .max_connections(1)
            .acquire_timeout(Duration::from_secs(5))
            .connect(&url)
            .await
            .expect("connect to ATHENA_TEST_DATABASE_URL"),
    )
}

#[tokio::test]
async fn pool_reuses_clean_idle_connections_without_false_positives() {
    let Some(pool) = connect_single_connection_pool().await else {
        return;
    };

    let initial_pid: i32 = sqlx::query_scalar!("SELECT pg_backend_pid() AS \"pid!\"")
        .fetch_one(&pool)
        .await
        .expect("query initial backend pid");

    for _ in 0..10 {
        let mut tx = pool.begin().await.expect("begin clean transaction");
        let pid: i32 = sqlx::query_scalar!("SELECT pg_backend_pid() AS \"pid!\"")
            .fetch_one(&mut *tx)
            .await
            .expect("query reused backend pid");
        assert_eq!(pid, initial_pid, "clean connection should be reused");
        tx.commit().await.expect("commit clean transaction");
    }
}

#[tokio::test]
async fn pool_discards_connection_with_leaked_open_transaction() {
    let Some(pool) = connect_single_connection_pool().await else {
        return;
    };

    // Simulate a connection returned to the pool with an open PostgreSQL
    // transaction while SQLx's client-side transaction depth is still 0 (the
    // exact desynchronization caused by cancelling `begin()` in SQLx 0.8.6).
    let poisoned_pid: i32 = {
        let mut conn = pool.acquire().await.expect("acquire initial connection");
        let pid: i32 = sqlx::query_scalar!("SELECT pg_backend_pid() AS \"pid!\"")
            .fetch_one(&mut *conn)
            .await
            .expect("query initial backend pid");
        sqlx::query!("BEGIN")
            .execute(&mut *conn)
            .await
            .expect("open raw transaction");
        // Execute one statement so a subsequent `SET TRANSACTION ISOLATION LEVEL`
        // would fail with 25001 if this connection were ever reused as idle.
        sqlx::query_scalar!("SELECT 1 AS \"one!\"")
            .fetch_one(&mut *conn)
            .await
            .expect("run query inside leaked transaction");
        pid
    };

    // Reusing the 1-connection pool must discard the poisoned connection and
    // hand out a fresh idle connection where `BEGIN` + `SET TRANSACTION` works.
    let mut tx = pool.begin().await.expect("begin on clean connection");
    sqlx::query!("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        .execute(&mut *tx)
        .await
        .expect("set isolation level on clean transaction");
    let fresh_pid: i32 = sqlx::query_scalar!("SELECT pg_backend_pid() AS \"pid!\"")
        .fetch_one(&mut *tx)
        .await
        .expect("query inside clean transaction");
    assert_ne!(
        fresh_pid, poisoned_pid,
        "poisoned connection must be discarded and replaced"
    );
    tx.commit().await.expect("commit clean transaction");
}

#[tokio::test]
async fn pool_stays_clean_across_cancelled_transaction_operations() {
    let Some(pool) = connect_single_connection_pool().await else {
        return;
    };

    // Repeatedly race transaction start/commit against very short timeouts to
    // exercise mid-flight cancellation on a single-connection pool.
    for micros in [1_u64, 5, 10, 25, 50, 100, 250, 500, 1000] {
        for _ in 0..8 {
            let _ = tokio::time::timeout(Duration::from_micros(micros), async {
                let mut tx = pool.begin().await?;
                sqlx::query!("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
                    .execute(&mut *tx)
                    .await?;
                let _ = sqlx::query_scalar!("SELECT 1 AS \"one!\"")
                    .fetch_one(&mut *tx)
                    .await?;
                tx.commit().await
            })
            .await;
        }
    }

    // After cancellation churn, a fresh read-only repeatable-read transaction
    // must succeed without any leaked transaction state.
    let mut tx = pool.begin().await.expect("begin after cancellation churn");
    sqlx::query!("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        .execute(&mut *tx)
        .await
        .expect("set isolation level after cancellation churn");
    let value = sqlx::query_scalar!("SELECT 1 AS \"one!\"")
        .fetch_one(&mut *tx)
        .await
        .expect("query after cancellation churn");
    assert_eq!(value, 1);
    tx.commit().await.expect("commit after cancellation churn");
}
