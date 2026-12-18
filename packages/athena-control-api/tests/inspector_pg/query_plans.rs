use super::*;
use std::str::FromStr;

#[path = "catalog_reads.rs"]
mod catalog_reads;
#[path = "metric_series.rs"]
mod metric_series;

async fn generic_pool() -> PgPool {
    let options = sqlx::postgres::PgConnectOptions::from_str(
        &std::env::var("ATHENA_TEST_DATABASE_URL").unwrap(),
    )
    .unwrap()
    .options([("plan_cache_mode", "force_generic_plan")]);
    PgPoolOptions::new()
        .max_connections(1)
        .connect_with(options)
        .await
        .unwrap()
}

async fn assert_generic_reuse(pool: &PgPool, statement_fragment: &str) {
    let reused = sqlx::query_scalar!(
        "SELECT EXISTS (SELECT 1 FROM pg_prepared_statements \
         WHERE position($1 in statement) > 0 AND generic_plans > 1) AS \"reused!\"",
        statement_fragment,
    )
    .fetch_one(pool)
    .await
    .unwrap();
    assert!(
        reused,
        "expected generic plan reuse for {statement_fragment}"
    );
}
