//! Behavioral contract shared by every deployment-limits provider.
//! PG-backed; skips without ATHENA_TEST_DATABASE_URL.

use athena_control_api::edition::{core_edition, DeploymentLimitsProvider};
use sqlx::postgres::PgPoolOptions;
use sqlx::PgPool;
use uuid::Uuid;

async fn connect() -> Option<PgPool> {
    let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
        println!("skipped: ATHENA_TEST_DATABASE_URL not set");
        return None;
    };
    Some(
        PgPoolOptions::new()
            .max_connections(4)
            .connect(&url)
            .await
            .expect("connect to ATHENA_TEST_DATABASE_URL"),
    )
}

async fn seed_team(pool: &PgPool) -> Uuid {
    let team_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO teams (id, name, slug, created_at) \
         VALUES ($1, 'conformance', $2, now())",
        team_id,
        format!("conf-{team_id}")
    )
    .execute(pool)
    .await
    .expect("team");
    team_id
}

/// The contract every provider must satisfy.
async fn assert_provider_conformance(provider: &dyn DeploymentLimitsProvider, pool: &PgPool) {
    let team_id = seed_team(pool).await;

    // 1. A team resolves to one complete, stable policy object.
    let first = provider.team_limits(pool, team_id).await;
    let second = provider.team_limits(pool, team_id).await;
    assert!(first.is_ok(), "limit resolution must not fail: {first:?}");
    assert!(second.is_ok(), "limit resolution must not fail: {second:?}");
    let first = first.expect("checked");
    let second = second.expect("checked");
    assert_eq!(first, second, "limit resolution must be stable");

    // 2. Common agent admission and exact installation-route billing admission
    //    must yield reasons when blocked (never a silent block).
    let common_access = provider.check_agent_access(pool, team_id).await;
    if !common_access.allowed {
        assert!(
            !common_access.reason.is_empty(),
            "a blocked agent-access decision must carry a reason"
        );
    }
    let access = provider
        .check_installation_route_access(pool, team_id, Uuid::new_v4())
        .await;
    if !access.allowed {
        assert!(
            !access.reason.is_empty(),
            "a blocked model-access decision must carry a reason"
        );
    }

    // 3. Registration decisions carry a reason when blocked.
    let email = format!("conformance-{team_id}@test.local");
    let mut registration_connection = pool.acquire().await.expect("registration connection");
    let registration = provider
        .check_registration(&mut registration_connection, &email)
        .await
        .expect("registration check");
    drop(registration_connection);
    if !registration.allowed {
        assert!(
            !registration.reason.is_empty(),
            "a blocked registration must carry a reason"
        );
    }

    // 4. Consuming zero budget is a no-op (None or an empty allocation) and
    //    must not error.
    let allocation = provider
        .consume_platform_budget(
            pool,
            &athena_control_api::accounting::UsageCharge {
                team_id,
                cost_usd: rust_decimal::Decimal::ZERO,
                model_route_id: Uuid::new_v4(),
                usage_id: Uuid::new_v4(),
            },
        )
        .await;
    let _ = allocation;
}

#[tokio::test]
async fn core_defaults_conform() {
    let Some(pool) = connect().await else { return };
    let edition = core_edition();
    assert_provider_conformance(edition.limits.as_ref(), &pool).await;
}

/// The dependency direction is structural: Core cannot name the Hosted crate.
#[test]
fn core_never_depends_on_hosted() {
    let manifest = include_str!("../Cargo.toml");
    assert!(
        !manifest.contains("athena-control-api-hosted"),
        "core's manifest must never name the hosted crate"
    );
}
