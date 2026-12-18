//! Small PostgreSQL advisory leases for cluster-wide background clocks.

use sqlx::{PgPool, Postgres, Transaction};

/// Acquire a transaction-scoped cluster lease. The returned transaction holds
/// the lease until it is committed, rolled back, or dropped after the tick.
pub async fn try_tick_lease(
    pool: &PgPool,
    key: &str,
) -> Result<Option<Transaction<'static, Postgres>>, sqlx::Error> {
    let mut transaction = pool.begin().await?;
    let acquired: bool = sqlx::query_scalar!(
        "SELECT pg_try_advisory_xact_lock(hashtextextended($1, 0)) AS \"value!\"",
        key
    )
    .fetch_one(&mut *transaction)
    .await?;
    Ok(acquired.then_some(transaction))
}
