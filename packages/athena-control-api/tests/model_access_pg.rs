//! PG-backed proof of exact route credential resolution and per-turn usage
//! accounting against the real schema. Skips without ATHENA_TEST_DATABASE_URL.

#[path = "../../athena-core-control-service/test_support/postgres_fixtures.rs"]
mod test_support;

use athena_control_api::accounting::{record_llm_usage, record_turn_usage};
use athena_control_api::edition::{
    core_edition, DeploymentLimitsProvider, ModelAccessCheck, ResolvedTeamLimits,
};
use athena_control_api::turn_driver::model_access::{
    resolve_model_access, select_constructible_session_model, ConstructibleSessionModelScan,
    ModelAccessResolution,
};
use athena_core_control_service::crypto::CredentialCipher;
use rust_decimal::Decimal;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::PgPool;
use std::{
    collections::HashMap,
    str::FromStr,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};
use tokio::time::{sleep, timeout};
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

async fn connect_named(application_name: &str) -> PgPool {
    let url = std::env::var("ATHENA_TEST_DATABASE_URL").expect("test database URL");
    let options = PgConnectOptions::from_str(&url)
        .expect("parse test database URL")
        .application_name(application_name);
    PgPoolOptions::new()
        .max_connections(1)
        .connect_with(options)
        .await
        .expect("connect named pool")
}

async fn wait_for_database_lock(pool: &PgPool, application_name: &str) {
    timeout(Duration::from_secs(5), async {
        loop {
            let waiting: bool = sqlx::query_scalar!(
                "SELECT EXISTS( \
                     SELECT 1 FROM pg_stat_activity \
                     WHERE application_name = $1 AND wait_event_type = 'Lock' \
                 ) AS \"value!\"",
                application_name
            )
            .fetch_one(pool)
            .await
            .expect("inspect usage lock wait");
            if waiting {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("usage writer reached the session lock");
}

const MODEL: &str = "athena-moneypath-test-model";
const TEST_CREDENTIAL_KEY: &str = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=";

struct RecordingBudgetProvider {
    fail_next: AtomicBool,
    teams: Mutex<Vec<Uuid>>,
}

struct ExactInstallationRouteGate {
    denied_route_id: Uuid,
    checked_route_ids: Mutex<Vec<Uuid>>,
}

#[tonic::async_trait]
impl DeploymentLimitsProvider for ExactInstallationRouteGate {
    async fn default_team_limits(
        &self,
        _pool: &PgPool,
    ) -> Result<ResolvedTeamLimits, athena_core_control_service::store::StoreError> {
        Ok(ResolvedTeamLimits::core_defaults())
    }

    async fn check_installation_route_access(
        &self,
        _pool: &PgPool,
        _team_id: Uuid,
        model_route_id: Uuid,
    ) -> ModelAccessCheck {
        self.checked_route_ids
            .lock()
            .expect("route checks lock")
            .push(model_route_id);
        ModelAccessCheck {
            allowed: model_route_id != self.denied_route_id,
            indeterminate: false,
            reason: "installation route denied by exact billing policy".to_string(),
        }
    }
}

#[tonic::async_trait]
impl DeploymentLimitsProvider for RecordingBudgetProvider {
    async fn default_team_limits(
        &self,
        _pool: &PgPool,
    ) -> Result<ResolvedTeamLimits, athena_core_control_service::store::StoreError> {
        Ok(ResolvedTeamLimits::core_defaults())
    }

    async fn consume_platform_budget(
        &self,
        _pool: &PgPool,
        charge: &athena_control_api::accounting::UsageCharge,
    ) -> Result<(), String> {
        self.teams.lock().expect("teams lock").push(charge.team_id);
        if self.fail_next.swap(false, Ordering::SeqCst) {
            return Err("transient budget failure".to_string());
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy)]
struct Fixture {
    user_id: Uuid,
    team_id: Uuid,
    lab_id: Uuid,
    model_id: Uuid,
    connection_id: Uuid,
    route_id: Uuid,
}

/// Seed one team-scoped model on an installation connection with pricing.
async fn seed_fixture(pool: &PgPool) -> Fixture {
    let user_id = Uuid::new_v4();
    test_support::seed_user_with_personal_team(
        pool,
        user_id,
        format!("moneypath-{user_id}@test.local"),
    )
    .await;

    let team_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO teams (id, name, slug, created_at) \
         VALUES ($1, 'moneypath', $2, now())",
        team_id,
        format!("moneypath-{team_id}")
    )
    .execute(pool)
    .await
    .expect("team");
    sqlx::query!(
        "INSERT INTO team_members (id, team_id, user_id, role) VALUES ($1, $2, $3, 'admin')",
        Uuid::new_v4(),
        team_id,
        user_id
    )
    .execute(pool)
    .await
    .expect("member");

    let lab_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO labs (id, creator_id, team_id, name, slug, default_branch, created_at) \
         VALUES ($1, $2, $3, 'moneypath lab', $4, 'main', now())",
        lab_id,
        user_id,
        team_id,
        format!("moneypath-lab-{lab_id}")
    )
    .execute(pool)
    .await
    .expect("lab");

    let model_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO models \
             (id, scope, team_id, model_key, name, label, provenance, \
              context_window_tokens, auto_compact_input_tokens, is_active, sort_order) \
         VALUES ($1, 'team', $2, $3, 'mp', 'MoneyPath', 'test', \
                 100000, 90000, true, 0)",
        model_id,
        team_id,
        MODEL,
    )
    .execute(pool)
    .await
    .expect("model");
    let connection_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO inference_connections \
             (id, scope, name, endpoint_url, auth_mode, secret_source, is_active, bootstrap_key) \
         VALUES ($1, 'installation', $2, 'https://inference.test/v1', 'none', 'none', true, $3)",
        connection_id,
        format!("moneypath-{connection_id}"),
        format!("moneypath-{connection_id}"),
    )
    .execute(pool)
    .await
    .expect("connection");
    let route_id = Uuid::new_v4();
    let quota_pool_key = format!("moneypath-{route_id}");
    sqlx::query!(
        "INSERT INTO inference_quota_pools (key, requests_per_minute, tokens_per_minute) \
         VALUES ($1, 1000, 100000)",
        &quota_pool_key,
    )
    .execute(pool)
    .await
    .expect("quota pool");
    sqlx::query!(
        "INSERT INTO model_routes \
             (id, model_id, inference_connection_id, adapter, \
              is_active, sort_order, quota_pool_key) \
         VALUES ($1, $2, $3, 'anthropic_messages', true, 0, $4)",
        route_id,
        model_id,
        connection_id,
        quota_pool_key,
    )
    .execute(pool)
    .await
    .expect("route");
    sqlx::query!(
        "INSERT INTO model_route_pricing \
             (id, model_route_id, input_rate_per_m, output_rate_per_m, \
              cache_read_rate_per_m, cache_write_rate_per_m) \
         VALUES ($1, $2, 3, 15, 0.3, 3.75)",
        Uuid::new_v4(),
        route_id,
    )
    .execute(pool)
    .await
    .expect("route pricing");

    Fixture {
        user_id,
        team_id,
        lab_id,
        model_id,
        connection_id,
        route_id,
    }
}

#[allow(clippy::too_many_arguments)]
async fn seed_authenticated_route(
    pool: &PgPool,
    fixture: Fixture,
    auth_mode: &str,
    secret_source: &str,
    encrypted_credential: Option<String>,
    secret_env_var: Option<&str>,
    connection_scope: &str,
) -> (Uuid, Uuid) {
    let connection_id = Uuid::new_v4();
    let route_id = Uuid::new_v4();
    let (team_id, bootstrap_key) = match connection_scope {
        "installation" => (None, Some(format!("test-connection-{connection_id}"))),
        "team" => (Some(fixture.team_id), None),
        scope => panic!("invalid test connection scope {scope:?}"),
    };
    sqlx::query!(
        "INSERT INTO inference_connections \
             (id, scope, team_id, name, endpoint_url, auth_mode, auth_header_name, \
              secret_source, encrypted_credential, secret_env_var, is_active, bootstrap_key) \
         VALUES ($1, $2, $3, $4, 'https://inference.test/v1', $5, $6, $7, $8, $9, true, $10)",
        connection_id,
        connection_scope,
        team_id,
        format!("route-{connection_id}"),
        auth_mode,
        (auth_mode == "api_key_header").then_some("x-api-key"),
        secret_source,
        encrypted_credential,
        secret_env_var,
        bootstrap_key,
    )
    .execute(pool)
    .await
    .expect("authenticated connection");
    sqlx::query!(
        "INSERT INTO model_routes \
             (id, model_id, inference_connection_id, adapter, \
              is_active, sort_order, quota_pool_key) \
         VALUES ($1, $2, $3, 'anthropic_messages', true, -1, $4)",
        route_id,
        fixture.model_id,
        connection_id,
        (connection_scope == "installation").then(|| format!("moneypath-{}", fixture.route_id)),
    )
    .execute(pool)
    .await
    .expect("authenticated route");
    (connection_id, route_id)
}

#[tokio::test]
async fn managed_compaction_cap_preserves_the_shared_model_and_team_route() {
    let Some(pool) = connect().await else { return };
    let fixture = seed_fixture(&pool).await;
    let (_, team_route_id) =
        seed_authenticated_route(&pool, fixture, "none", "none", None, None, "team").await;
    sqlx::query!(
        "UPDATE inference_quota_pools SET tokens_per_minute = 50000 WHERE key = $1",
        format!("moneypath-{}", fixture.route_id),
    )
    .execute(&pool)
    .await
    .expect("smaller managed input budget");

    for (route_id, expected_compaction) in [(fixture.route_id, 50_000), (team_route_id, 90_000)] {
        let ModelAccessResolution::Ready(access) = resolve_model_access(
            &pool,
            None,
            &Default::default(),
            &core_edition(),
            fixture.team_id,
            fixture.lab_id,
            route_id,
        )
        .await
        .expect("route resolves") else {
            panic!("route should remain executable");
        };
        assert_eq!(access.model_id, fixture.model_id);
        assert_eq!(access.context_window_tokens, 100_000);
        assert_eq!(access.auto_compact_input_tokens, expected_compaction);
    }
    let configured = sqlx::query_scalar!(
        "SELECT auto_compact_input_tokens FROM models WHERE id = $1",
        fixture.model_id,
    )
    .fetch_one(&pool)
    .await
    .expect("shared model policy");
    assert_eq!(configured, 90_000);
}

#[tokio::test]
async fn resolve_model_access_decrypts_the_exact_connection_credential() {
    let Some(pool) = connect().await else {
        return;
    };
    let fixture = seed_fixture(&pool).await;
    let cipher = CredentialCipher::from_keys(TEST_CREDENTIAL_KEY, None).expect("test cipher");
    let (connection_id, route_id) = seed_authenticated_route(
        &pool,
        fixture,
        "api_key_header",
        "encrypted",
        Some(cipher.encrypt("sk-external-secret")),
        None,
        "team",
    )
    .await;

    let resolution = resolve_model_access(
        &pool,
        Some(&cipher),
        &Default::default(),
        &core_edition(),
        fixture.team_id,
        fixture.lab_id,
        route_id,
    )
    .await
    .expect("query ok");
    let ModelAccessResolution::Ready(access) = resolution else {
        panic!("route should resolve");
    };
    assert_eq!(access.model_route_id, route_id);
    assert_eq!(access.model_id, fixture.model_id);
    assert_eq!(access.connection_id, connection_id);
    assert_eq!(access.adapter, "anthropic_messages");
    assert_eq!(access.credential.as_deref(), Some("sk-external-secret"));
    assert_eq!(access.connection_scope, "team");
    let last_used_at: Option<chrono::DateTime<chrono::Utc>> = sqlx::query_scalar!(
        "SELECT last_used_at FROM inference_connections WHERE id = $1",
        connection_id
    )
    .fetch_one(&pool)
    .await
    .expect("key usage timestamp");
    assert!(
        last_used_at.is_none(),
        "credential resolution alone is not inference usage"
    );
}

#[tokio::test]
async fn resolve_model_access_reads_only_the_route_environment_secret() {
    let Some(pool) = connect().await else {
        return;
    };
    let fixture = seed_fixture(&pool).await;
    let (connection_id, route_id) = seed_authenticated_route(
        &pool,
        fixture,
        "api_key_header",
        "environment",
        None,
        Some("MONEYPATH_ANTHROPIC_KEY"),
        "installation",
    )
    .await;

    let inference = HashMap::from([(
        "MONEYPATH_ANTHROPIC_KEY".to_string(),
        "sk-environment-secret".to_string(),
    )])
    .into();
    let resolved = resolve_model_access(
        &pool,
        None,
        &inference,
        &core_edition(),
        fixture.team_id,
        fixture.lab_id,
        route_id,
    )
    .await;

    let ModelAccessResolution::Ready(access) = resolved.expect("query ok") else {
        panic!("route should resolve");
    };
    assert_eq!(access.model_route_id, route_id);
    assert_eq!(access.connection_id, connection_id);
    assert_eq!(access.credential.as_deref(), Some("sk-environment-secret"));
    assert_eq!(access.connection_scope, "installation");
}

#[tokio::test]
async fn installation_billing_gate_receives_the_exact_route_and_never_blocks_team_routes() {
    let Some(pool) = connect().await else {
        return;
    };
    let fixture = seed_fixture(&pool).await;
    let (_, team_route_id) =
        seed_authenticated_route(&pool, fixture, "none", "none", None, None, "team").await;
    let gate = Arc::new(ExactInstallationRouteGate {
        denied_route_id: fixture.route_id,
        checked_route_ids: Mutex::new(Vec::new()),
    });
    let mut edition = core_edition();
    edition.limits = gate.clone();

    let installation = resolve_model_access(
        &pool,
        None,
        &Default::default(),
        &edition,
        fixture.team_id,
        fixture.lab_id,
        fixture.route_id,
    )
    .await
    .expect("installation route resolution");
    let ModelAccessResolution::PolicyDenied { message } = installation else {
        panic!("exact installation-route denial must win");
    };
    assert_eq!(message, "installation route denied by exact billing policy");

    let team_resolution = resolve_model_access(
        &pool,
        None,
        &Default::default(),
        &edition,
        fixture.team_id,
        fixture.lab_id,
        team_route_id,
    )
    .await
    .expect("team route resolution");
    let ModelAccessResolution::Ready(team) = team_resolution else {
        panic!("team route remains executable");
    };
    assert_eq!(team.model_route_id, team_route_id);
    assert_eq!(team.connection_scope, "team");
    assert_eq!(
        *gate.checked_route_ids.lock().expect("route checks lock"),
        vec![fixture.route_id],
        "installation billing is checked once with the durable route identity only",
    );
}

#[tokio::test]
async fn omitted_model_selection_uses_route_configuration_only() {
    let Some(pool) = connect().await else {
        return;
    };
    let fixture = seed_fixture(&pool).await;
    let (_, first_route_id) =
        seed_authenticated_route(&pool, fixture, "none", "none", None, None, "installation").await;
    let selected =
        select_constructible_session_model(&pool, None, &Default::default(), fixture.team_id)
            .await
            .expect("omitted-model selection");

    assert_eq!(
        selected,
        ConstructibleSessionModelScan::Selected(
            athena_control_api::turn_driver::model_access::ConstructibleSessionModel {
                model_route_id: first_route_id,
            }
        )
    );
}

#[tokio::test]
async fn record_llm_usage_updates_session_totals_and_writes_the_ledger() {
    let Some(pool) = connect().await else {
        return;
    };
    let fixture = seed_fixture(&pool).await;

    let session_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO athena_sessions \
             (id, lab_id, created_by_user_id, title, \
              input_tokens, output_tokens, total_turns, \
              total_cost_microusd, created_at, last_activity) \
         VALUES ($1, $2, $3, 't', 0, 0, 0, 0, \
                 now(), now())",
        session_id,
        fixture.lab_id,
        fixture.user_id
    )
    .execute(&pool)
    .await
    .expect("session");
    sqlx::query!(
        "INSERT INTO session_user_states \
             (id, session_id, user_id) \
         VALUES ($1, $2, $3)",
        Uuid::new_v4(),
        session_id,
        fixture.user_id
    )
    .execute(&pool)
    .await
    .expect("session user state");

    // Regular input $3 + output $7.50 + cache read $0.03 + cache write
    // $0.075 = $10.605. Reasoning is retained as a usage dimension but is
    // already included in the provider's output-token charge.
    record_llm_usage(
        &pool,
        &core_edition(),
        athena_control_api::accounting::UsageRecord {
            session_id: session_id,
            user_id: fixture.user_id,
            lab_id: fixture.lab_id,
            provider: athena_core_control_service::store::session_turns::CompactionUsage {
                model_id: fixture.model_id,
                model_route_id: fixture.route_id,
                inference_connection_id: fixture.connection_id,
                pricing_status:
                    athena_core_control_service::store::session_turns::CompactionPricing::Pending,
                input_tokens: 1_000_000,
                output_tokens: 500_000,
                cache_read_tokens: 100_000,
                cache_write_tokens: 20_000,
                reasoning_output_tokens: 50_000,
            },
            num_turns: 1,
            kind: "session",
            identity: &format!("test_session_usage:{session_id}:1"),
        },
    )
    .await
    .expect("record");

    let session_usage: (i64, i64, i64, i64, i64, i64) =
        athena_core_control_service::query_as_checked!(
            "SELECT input_tokens, cache_read_tokens, cache_write_tokens, reasoning_output_tokens, \
                total_cost_microusd, total_turns FROM athena_sessions WHERE id = $1",
            session_id
        )
        .fetch_one(&pool)
        .await
        .expect("session totals");
    assert_eq!(
        session_usage,
        (1_000_000, 100_000, 20_000, 50_000, 10_605_000, 1)
    );

    let ledger_usage: (i64, i64, i64, i64, Option<Decimal>, Uuid, Uuid, Uuid) =
        athena_core_control_service::query_as_checked!(
            "SELECT input_tokens, cache_read_tokens, cache_write_tokens, reasoning_output_tokens, \
                cost_usd, model_id, model_route_id, inference_connection_id \
         FROM usage_ledger \
         WHERE session_id = $1 ORDER BY created_at DESC LIMIT 1",
            session_id.to_string()
        )
        .fetch_one(&pool)
        .await
        .expect("ledger row");
    assert_eq!(
        ledger_usage,
        (
            1_000_000,
            100_000,
            20_000,
            50_000,
            Some(Decimal::new(10605, 3)),
            fixture.model_id,
            fixture.route_id,
            fixture.connection_id,
        )
    );

    // A provider retry/recovery with the same operation identity is exactly
    // once for both the ledger and the session accumulators.
    record_llm_usage(
        &pool,
        &core_edition(),
        athena_control_api::accounting::UsageRecord {
            session_id: session_id,
            user_id: fixture.user_id,
            lab_id: fixture.lab_id,
            provider: athena_core_control_service::store::session_turns::CompactionUsage {
                model_id: fixture.model_id,
                model_route_id: fixture.route_id,
                inference_connection_id: fixture.connection_id,
                pricing_status:
                    athena_core_control_service::store::session_turns::CompactionPricing::Pending,
                input_tokens: 1_000_000,
                output_tokens: 500_000,
                cache_read_tokens: 100_000,
                cache_write_tokens: 20_000,
                reasoning_output_tokens: 50_000,
            },
            num_turns: 1,
            kind: "session",
            identity: &format!("test_session_usage:{session_id}:1"),
        },
    )
    .await
    .expect("idempotent replay");
    let replayed_totals: (i64, i64, i64) = athena_core_control_service::query_as_checked!(
        "SELECT input_tokens, total_cost_microusd, total_turns \
         FROM athena_sessions WHERE id = $1",
        session_id
    )
    .fetch_one(&pool)
    .await
    .expect("replayed totals");
    assert_eq!(replayed_totals, (1_000_000, 10_605_000, 1));

    // No-op when the turn reported no tokens.
    record_llm_usage(
        &pool,
        &core_edition(),
        athena_control_api::accounting::UsageRecord {
            session_id: session_id,
            user_id: fixture.user_id,
            lab_id: fixture.lab_id,
            provider: athena_core_control_service::store::session_turns::CompactionUsage {
                model_id: fixture.model_id,
                model_route_id: fixture.route_id,
                inference_connection_id: fixture.connection_id,
                pricing_status:
                    athena_core_control_service::store::session_turns::CompactionPricing::Pending,
                input_tokens: 0,
                output_tokens: 0,
                cache_read_tokens: 0,
                cache_write_tokens: 0,
                reasoning_output_tokens: 0,
            },
            num_turns: 1,
            kind: "session",
            identity: &format!("test_session_usage:{session_id}:zero"),
        },
    )
    .await
    .expect("record noop");
    let ledger_count: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*) AS \"value!\" FROM usage_ledger WHERE session_id = $1",
        session_id.to_string()
    )
    .fetch_one(&pool)
    .await
    .expect("count");
    assert_eq!(ledger_count, 1, "zero-token turn records nothing");
}

#[tokio::test]
async fn team_connection_usage_keeps_cost_nullable() {
    let Some(pool) = connect().await else {
        return;
    };
    let fixture = seed_fixture(&pool).await;
    let cipher = CredentialCipher::from_keys(TEST_CREDENTIAL_KEY, None).expect("test cipher");
    let (connection_id, route_id) = seed_authenticated_route(
        &pool,
        fixture,
        "api_key_header",
        "encrypted",
        Some(cipher.encrypt("sk-external")),
        None,
        "team",
    )
    .await;
    let session_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO athena_sessions \
             (id, lab_id, created_by_user_id, title, input_tokens, output_tokens, \
              total_turns, total_cost_microusd, created_at, last_activity) \
         VALUES ($1, $2, $3, 'external usage', 0, 0, 0, 0, now(), now())",
        session_id,
        fixture.lab_id,
        fixture.user_id,
    )
    .execute(&pool)
    .await
    .expect("external session");

    record_llm_usage(
        &pool,
        &core_edition(),
        athena_control_api::accounting::UsageRecord {
            session_id: session_id,
            user_id: fixture.user_id,
            lab_id: fixture.lab_id,
            provider: athena_core_control_service::store::session_turns::CompactionUsage {
                model_id: fixture.model_id,
                model_route_id: route_id,
                inference_connection_id: connection_id,
                pricing_status:
                    athena_core_control_service::store::session_turns::CompactionPricing::External,
                input_tokens: 100,
                output_tokens: 50,
                cache_read_tokens: 10,
                cache_write_tokens: 5,
                reasoning_output_tokens: 0,
            },
            num_turns: 1,
            kind: "session",
            identity: &format!("external:{session_id}"),
        },
    )
    .await
    .expect("external usage");

    let ledger: (Option<Decimal>, Uuid) = athena_core_control_service::query_as_checked!(
        "SELECT cost_usd, model_route_id FROM usage_ledger \
             WHERE usage_identity = $1",
        format!("external:{session_id}"),
    )
    .fetch_one(&pool)
    .await
    .expect("external ledger");
    assert_eq!(ledger, (None, route_id));
    let total_cost: i64 = sqlx::query_scalar!(
        "SELECT total_cost_microusd FROM athena_sessions WHERE id = $1",
        session_id,
    )
    .fetch_one(&pool)
    .await
    .expect("external session total");
    assert_eq!(total_cost, 0);
}

/// Archival and billing both use session -> turn ordering. Usage waits behind
/// the session lock without holding the turn, then still records authoritative
/// cost after archival commits.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn turn_usage_serializes_with_archive_without_losing_accounting() {
    let Some(pool) = connect().await else {
        return;
    };
    let fixture = seed_fixture(&pool).await;
    let session_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO athena_sessions \
             (id, lab_id, created_by_user_id, title, \
              input_tokens, output_tokens, total_turns, \
              total_cost_microusd, created_at, last_activity) \
         VALUES ($1, $2, $3, 'usage ordering', \
                 0, 0, 0, 0, now(), now())",
        session_id,
        fixture.lab_id,
        fixture.user_id
    )
    .execute(&pool)
    .await
    .expect("usage session");
    sqlx::query!(
        "INSERT INTO session_user_states \
             (id, session_id, user_id) \
         VALUES ($1, $2, $3)",
        Uuid::new_v4(),
        session_id,
        fixture.user_id
    )
    .execute(&pool)
    .await
    .expect("session user state");
    let transcript_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO session_transcripts \
             (id, session_id, user_id, ordinal, starter_preview, status, pending_directive_count, \
              model_route_id) \
         VALUES ($1, $2, $3, 1, 'usage ordering', 'idle', 0, $4)",
        transcript_id,
        session_id,
        fixture.user_id,
        fixture.route_id,
    )
    .execute(&pool)
    .await
    .expect("usage transcript");
    let turn_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO session_turns \
             (id, session_id, transcript_id, turn_index, model_id, model_route_id, \
              inference_connection_id, phase, input_tokens, output_tokens, \
              usage_kind, usage_pricing_status, \
              raw_cost_usd, usage_cost_multiplier, effective_cost_usd, created_at) \
         VALUES ($1, $2, $3, 0, $4, $5, $6, 'complete', 1000, 500, \
                 'session', 'priced', 0.0105, 1, 0.0105, now())",
        turn_id,
        session_id,
        transcript_id,
        fixture.model_id,
        fixture.route_id,
        fixture.connection_id,
    )
    .execute(&pool)
    .await
    .expect("priced usage turn");

    let mut archive_tx = pool.begin().await.expect("begin archive ordering tx");
    sqlx::query_scalar!(
        "SELECT id FROM athena_sessions WHERE id = $1 FOR UPDATE",
        session_id
    )
    .fetch_one(&mut *archive_tx)
    .await
    .expect("lock session for archive");

    let application_name = format!("athena-usage-order-{}", Uuid::new_v4().simple());
    let usage_pool = connect_named(&application_name).await;
    let usage = tokio::spawn(async move {
        let edition = core_edition();
        let (first, duplicate) = tokio::join!(
            record_turn_usage(&usage_pool, &edition, turn_id),
            record_turn_usage(&usage_pool, &edition, turn_id),
        );
        first?;
        duplicate
    });
    wait_for_database_lock(&pool, &application_name).await;

    timeout(
        Duration::from_secs(1),
        sqlx::query_scalar!(
            "SELECT id FROM session_turns WHERE id = $1 FOR UPDATE",
            turn_id
        )
        .fetch_one(&mut *archive_tx),
    )
    .await
    .expect("usage did not lock turn before session")
    .expect("archive locked usage turn");
    sqlx::query!(
        "UPDATE athena_sessions SET archived_at = now() WHERE id = $1",
        session_id
    )
    .execute(&mut *archive_tx)
    .await
    .expect("archive usage session");
    archive_tx.commit().await.expect("commit usage archive");

    timeout(Duration::from_secs(5), usage)
        .await
        .expect("usage completed after archive")
        .expect("usage task joined")
        .expect("usage accounting succeeded");
    let durable: (bool, i64, i64, i64, bool) = athena_core_control_service::query_as_checked!(
        "SELECT turn.usage_metered_at IS NOT NULL, session.input_tokens, \
                session.output_tokens, session.total_turns, session.archived_at IS NOT NULL \
         FROM session_turns turn \
         JOIN athena_sessions session ON session.id = turn.session_id \
         WHERE turn.id = $1",
        turn_id
    )
    .fetch_one(&pool)
    .await
    .expect("inspect serialized usage");
    assert_eq!(durable, (true, 1000, 500, 1, true));
}

#[tokio::test]
async fn budget_retry_uses_the_durable_usage_ledger_team() {
    let Some(pool) = connect().await else {
        return;
    };
    let fixture = seed_fixture(&pool).await;
    let session_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO athena_sessions \
             (id, lab_id, created_by_user_id, title, \
              input_tokens, output_tokens, total_turns, \
              total_cost_microusd, created_at, last_activity) \
         VALUES ($1, $2, $3, 'usage retry', \
                 0, 0, 0, 0, now(), now())",
        session_id,
        fixture.lab_id,
        fixture.user_id
    )
    .execute(&pool)
    .await
    .expect("usage session");
    sqlx::query!(
        "INSERT INTO session_user_states \
             (id, session_id, user_id) \
         VALUES ($1, $2, $3)",
        Uuid::new_v4(),
        session_id,
        fixture.user_id
    )
    .execute(&pool)
    .await
    .expect("session user state");
    let transcript_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO session_transcripts \
             (id, session_id, user_id, ordinal, starter_preview, status, pending_directive_count, \
              model_route_id) \
         VALUES ($1, $2, $3, 1, 'usage retry', 'idle', 0, $4)",
        transcript_id,
        session_id,
        fixture.user_id,
        fixture.route_id,
    )
    .execute(&pool)
    .await
    .expect("usage transcript");
    let turn_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO session_turns \
             (id, session_id, transcript_id, turn_index, model_id, model_route_id, \
              inference_connection_id, phase, input_tokens, output_tokens, \
              usage_kind, usage_pricing_status, \
              raw_cost_usd, usage_cost_multiplier, effective_cost_usd, created_at) \
         VALUES ($1, $2, $3, 0, $4, $5, $6, 'complete', 1000, 500, \
                 'session', 'priced', 0.0105, 1, 0.0105, now())",
        turn_id,
        session_id,
        transcript_id,
        fixture.model_id,
        fixture.route_id,
        fixture.connection_id,
    )
    .execute(&pool)
    .await
    .expect("priced usage turn");

    let recorder = Arc::new(RecordingBudgetProvider {
        fail_next: AtomicBool::new(true),
        teams: Mutex::new(Vec::new()),
    });
    let mut edition = core_edition();
    edition.limits = recorder.clone();
    assert!(record_turn_usage(&pool, &edition, turn_id).await.is_err());
    let ledger_team: Uuid = sqlx::query_scalar!(
        "SELECT team_id AS \"team_id!\" FROM usage_ledger WHERE turn_id = $1 AND team_id IS NOT NULL",
        turn_id
    )
    .fetch_one(&pool)
    .await
    .expect("durable ledger team");
    assert_eq!(ledger_team, fixture.team_id);

    let replacement_team = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO teams (id, name, slug, created_at) \
         VALUES ($1, 'replacement team', $2, now())",
        replacement_team,
        format!("replacement-{replacement_team}")
    )
    .execute(&pool)
    .await
    .expect("replacement team");
    sqlx::query!(
        "UPDATE labs SET team_id = $2 WHERE id = $1",
        fixture.lab_id,
        replacement_team
    )
    .execute(&pool)
    .await
    .expect("simulate owner drift after metering");

    record_turn_usage(&pool, &edition, turn_id)
        .await
        .expect("budget retry");
    assert_eq!(
        *recorder.teams.lock().expect("teams lock"),
        vec![fixture.team_id, fixture.team_id]
    );
}
