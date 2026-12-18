//! PG-backed proof of the native startup preflight gates: a DB migrated by the
//! embedded SQLx migrator (with a reconciled inference catalog) passes, and an
//! unmigrated DB (no `_sqlx_migrations` ledger) is rejected. Each test creates
//! and drops its own throwaway database. Skips without ATHENA_TEST_DATABASE_URL.

#[path = "../../athena-core-control-service/test_support/postgres_fixtures.rs"]
mod test_support;

use athena_control_api::{
    inference_catalog::{reconcile, verify_catalog},
    preflight::{run_startup_preflight, verify_schema_at_head},
};
use rust_decimal::Decimal;
use sqlx::postgres::PgPoolOptions;
use sqlx::{Executor, PgPool};
use std::path::PathBuf;
use uuid::Uuid;

/// The core embedded schema the preflight head-check validates against.
static MIGRATOR: sqlx::migrate::Migrator = sqlx::migrate!("./migrations");

fn with_db(url: &str, db: &str) -> String {
    let (prefix, _) = url.rsplit_once('/').expect("url has a database segment");
    format!("{prefix}/{db}")
}

/// Create a fresh database on the test server; returns (scratch pool, admin pool,
/// db name) so the caller can drop it. None when the env is unset.
async fn fresh_db() -> Option<(PgPool, PgPool, String)> {
    let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
        return None;
    };
    let admin = PgPoolOptions::new()
        .max_connections(1)
        .connect(&with_db(&url, "postgres"))
        .await
        .expect("connect to ATHENA_TEST_DATABASE_URL admin database");
    let name = format!("preflight_test_{}", uuid::Uuid::new_v4().simple());
    admin
        // sqlx-static-boundary: preflight-scratch-database
        .execute(format!("CREATE DATABASE {name}").as_str())
        .await
        .expect("create scratch db");
    let pool = PgPoolOptions::new()
        .max_connections(2)
        .connect(&with_db(&url, &name))
        .await
        .expect("connect scratch db");
    Some((pool, admin, name))
}

async fn drop_db(pool: PgPool, admin: PgPool, name: String) {
    pool.close().await;
    let _ = admin
        // sqlx-static-boundary: preflight-scratch-database
        .execute(format!("DROP DATABASE IF EXISTS {name} WITH (FORCE)").as_str())
        .await;
}

fn write_inference_manifest(contents: &str) -> PathBuf {
    let path = std::env::temp_dir().join(format!(
        "athena-inference-catalog-{}.yaml",
        Uuid::new_v4().simple()
    ));
    std::fs::write(&path, contents).expect("write temporary inference manifest");
    path
}

const INITIAL_RECONCILIATION_MANIFEST: &str = r#"version: 1
quota_pools:
  - key: stable-quota
    requests_per_minute: 100
    tokens_per_minute: 1000000
connections:
  - key: stable-connection
    name: Stable connection
    endpoint_url: https://stable.example.test/v1
    auth_mode: none
  - key: retired-connection
    name: Retired connection
    endpoint_url: https://retired.example.test/v1
    auth_mode: none
models:
  - key: stable-model
    name: stable
    label: Stable
    description: Initial metadata
    context_window_tokens: 100000
    auto_compact_input_tokens: 90000
    sort_order: 0
  - key: retired-model
    name: retired
    label: Retired
    description: Retired metadata
    context_window_tokens: 100000
    auto_compact_input_tokens: 90000
    sort_order: 10
routes:
  - key: stable-route
    quota_pool: stable-quota
    model: stable-model
    connection: stable-connection
    adapter: openai_responses
    sort_order: 0
  - key: retired-route
    quota_pool: stable-quota
    model: retired-model
    connection: retired-connection
    adapter: openai_responses
    sort_order: 10
pricing:
  - route: stable-route
    input_rate_per_m: 1
    output_rate_per_m: 2
    cache_read_rate_per_m: 0.1
    cache_write_rate_per_m: 0.2
  - route: retired-route
    input_rate_per_m: 1
    output_rate_per_m: 2
    cache_read_rate_per_m: 0.1
    cache_write_rate_per_m: 0.2
default_route: stable-route
"#;

const CHANGED_RECONCILIATION_MANIFEST: &str = r#"version: 1
quota_pools:
  - key: stable-quota
    requests_per_minute: 200
    tokens_per_minute: 2000000
connections:
  - key: stable-connection
    name: Stable connection v2
    endpoint_url: https://stable.example.test/v2
    auth_mode: none
  - key: new-connection
    name: New connection
    endpoint_url: https://new.example.test/v1
    auth_mode: none
models:
  - key: stable-model
    name: stable-v2
    label: Stable v2
    description: Updated metadata
    context_window_tokens: 200000
    auto_compact_input_tokens: 180000
    sort_order: 20
  - key: new-model
    name: new
    label: New
    description: Newly installed
    context_window_tokens: 100000
    auto_compact_input_tokens: 90000
    sort_order: 0
routes:
  - key: stable-route
    quota_pool: stable-quota
    model: stable-model
    connection: stable-connection
    adapter: openai_responses
    sort_order: 20
  - key: new-route
    quota_pool: stable-quota
    model: new-model
    connection: new-connection
    adapter: openai_responses
    sort_order: 0
pricing:
  - route: stable-route
    input_rate_per_m: 99
    output_rate_per_m: 99
    cache_read_rate_per_m: 99
    cache_write_rate_per_m: 99
  - route: new-route
    input_rate_per_m: 3
    output_rate_per_m: 4
    cache_read_rate_per_m: 0.3
    cache_write_rate_per_m: 0.4
default_route: new-route
"#;

#[tokio::test]
async fn inference_catalog_preserves_pending_scheduler_and_reservations_across_reconciliation() {
    use athena_core_control::inference_admission::{Limits, Request, Scheduler};
    let Some((pool, admin, name)) = fresh_db().await else {
        return;
    };
    MIGRATOR.run(&pool).await.unwrap();
    let initial = write_inference_manifest(INITIAL_RECONCILIATION_MANIFEST);
    let changed = write_inference_manifest(CHANGED_RECONCILIATION_MANIFEST);
    reconcile(
        &athena_control_api::config::InferenceConfig::default(),
        &pool,
        Some(&initial),
    )
    .await
    .unwrap();

    let request = Request {
        id: Uuid::new_v4(),
        user_id: Uuid::new_v4(),
        tokens: 400_000,
    };
    let mut scheduler = Scheduler::default();
    scheduler.select(
        0,
        Limits {
            requests_per_minute: 100,
            tokens_per_minute: 1_000_000,
        },
        &[request],
        &[],
    );
    let state = serde_json::to_value(&scheduler).unwrap();
    sqlx::query!(
        "UPDATE inference_quota_pools SET scheduler = $1 WHERE key = 'stable-quota'",
        &state
    )
    .execute(&pool)
    .await
    .unwrap();
    let receipt_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO inference_admission_requests \
         (id, pool_key, transcript_id, directive_id, claim_token, route_id, user_id, estimated_tokens, admitted_at) \
         VALUES ($1,'stable-quota',$2,$3,$4,$5,$6,600000,clock_timestamp())",
        receipt_id, Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4(), request.user_id,
    ).execute(&pool).await.unwrap();
    reconcile(
        &athena_control_api::config::InferenceConfig::default(),
        &pool,
        Some(&initial),
    )
    .await
    .unwrap();
    reconcile(
        &athena_control_api::config::InferenceConfig::default(),
        &pool,
        Some(&changed),
    )
    .await
    .unwrap();
    let quota = sqlx::query!("SELECT requests_per_minute, tokens_per_minute, scheduler FROM inference_quota_pools WHERE key = 'stable-quota'")
        .fetch_one(&pool).await.unwrap();
    assert_eq!(
        (quota.requests_per_minute, quota.tokens_per_minute),
        (Some(200), Some(2_000_000))
    );
    assert_eq!(
        quota.scheduler, state,
        "restart or policy changes must preserve the selected request and accumulated credit"
    );
    assert_eq!(
        sqlx::query_scalar!(
            "SELECT estimated_tokens FROM inference_admission_requests WHERE id = $1",
            receipt_id
        )
        .fetch_one(&pool)
        .await
        .unwrap(),
        600_000
    );
    for path in [initial, changed] {
        std::fs::remove_file(path).unwrap();
    }
    drop_db(pool, admin, name).await;
}

#[tokio::test]
async fn preflight_passes_on_migrated_seeded_schema() {
    let Some((pool, admin, name)) = fresh_db().await else {
        println!("skipped: ATHENA_TEST_DATABASE_URL not set");
        return;
    };
    // The embedded core migrations create the schema; startup reconciles and
    // verifies the exact model-route catalog separately.
    MIGRATOR
        .run(&pool)
        .await
        .expect("apply embedded migrations");
    run_startup_preflight(&pool, &MIGRATOR)
        .await
        .expect("migrated + seeded schema must pass preflight");
    drop_db(pool, admin, name).await;
}

#[tokio::test]
async fn inference_catalog_reconciliation_preserves_operator_owned_fields() {
    let Some((pool, admin, name)) = fresh_db().await else {
        println!("skipped: ATHENA_TEST_DATABASE_URL not set");
        return;
    };
    MIGRATOR
        .run(&pool)
        .await
        .expect("apply embedded migrations");

    let manifest_path =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("config/inference-models.yaml");
    reconcile(
        &athena_control_api::config::InferenceConfig::default(),
        &pool,
        Some(&manifest_path),
    )
    .await
    .expect("reconcile inference catalog");
    verify_catalog(&pool)
        .await
        .expect("reconciled catalog satisfies runtime invariants");

    let active_model_keys = sqlx::query_scalar!(
        "SELECT model_key FROM models \
         WHERE scope = 'installation' AND is_active \
         ORDER BY sort_order, model_key"
    )
    .fetch_all(&pool)
    .await
    .expect("active installation models");
    assert_eq!(
        active_model_keys,
        [
            "claude-sonnet-5-5",
            "claude-opus-5-5",
            "claude-fable-5-2",
            "claude-haiku-5-5",
            "gpt-6.2-astra",
            "gpt-6.2-sol",
            "gpt-6-luna",
            "gemini-4-carbon",
            "gemini-4-argon",
            "gemini-4-neon",
            "gemini-4-hydrogen",
            "gemini-3.8-flash",
            "gemini-3.5-flash-lite",
        ]
    );

    let active_connection_keys = sqlx::query_scalar!(
        "SELECT bootstrap_key AS \"bootstrap_key!\" FROM inference_connections \
         WHERE scope = 'installation' AND is_active \
         ORDER BY bootstrap_key"
    )
    .fetch_all(&pool)
    .await
    .expect("active installation connections");
    assert_eq!(
        active_connection_keys,
        [
            "anthropic-managed",
            "google-gemini-managed",
            "openai-managed"
        ]
    );

    let active_route_keys = sqlx::query_scalar!(
        "SELECT bootstrap_key AS \"bootstrap_key!\" FROM model_routes \
         WHERE is_active AND bootstrap_key IS NOT NULL \
         ORDER BY sort_order, bootstrap_key"
    )
    .fetch_all(&pool)
    .await
    .expect("active installation routes");
    assert_eq!(
        active_route_keys,
        [
            "claude-sonnet-5-5-managed",
            "claude-opus-5-5-managed",
            "claude-fable-5-2-managed",
            "claude-haiku-5-5-managed",
            "gpt-6.2-astra-managed",
            "gpt-6.2-sol-managed",
            "gpt-6-luna-managed",
            "gemini-4-carbon-google",
            "gemini-4-argon-google",
            "gemini-4-neon-google",
            "gemini-4-hydrogen-google",
            "gemini-3.8-flash-google",
            "gemini-3.5-flash-lite-google",
        ]
    );

    let default_route_key = sqlx::query_scalar!(
        "SELECT route.bootstrap_key AS \"bootstrap_key!\" \
         FROM inference_catalog_settings settings \
         JOIN model_routes route ON route.id = settings.default_model_route_id \
         WHERE settings.singleton"
    )
    .fetch_one(&pool)
    .await
    .expect("default route");
    assert_eq!(default_route_key, "gemini-4-hydrogen-google");

    let default_model_id = sqlx::query_scalar!(
        "SELECT route.model_id FROM inference_catalog_settings settings \
         JOIN model_routes route ON route.id = settings.default_model_route_id \
         WHERE settings.singleton"
    )
    .fetch_one(&pool)
    .await
    .expect("default model");
    let default_route_id = sqlx::query_scalar!(
        "SELECT default_model_route_id AS \"default_model_route_id!\" \
         FROM inference_catalog_settings WHERE singleton"
    )
    .fetch_one(&pool)
    .await
    .expect("default route id");
    sqlx::query!(
        "UPDATE models SET is_active = false, updated_at = now() WHERE id = $1",
        default_model_id
    )
    .execute(&pool)
    .await
    .expect("disable default model through the operator-owned field");
    sqlx::query!(
        "UPDATE model_route_pricing SET input_rate_per_m = 42, updated_at = now() \
         WHERE model_route_id = $1",
        default_route_id
    )
    .execute(&pool)
    .await
    .expect("change operator-owned pricing");

    reconcile(
        &athena_control_api::config::InferenceConfig::default(),
        &pool,
        Some(&manifest_path),
    )
    .await
    .expect("repeat inference catalog reconciliation");
    let preserved = athena_core_control_service::query_as_checked!(
        (bool, Decimal),
        "SELECT model.is_active, pricing.input_rate_per_m \
         FROM models model \
         JOIN model_routes route ON route.model_id = model.id \
         JOIN model_route_pricing pricing ON pricing.model_route_id = route.id \
         WHERE model.id = $1 AND route.id = $2",
        default_model_id,
        default_route_id,
    )
    .fetch_one(&pool)
    .await
    .expect("preserved operator fields");
    assert_eq!(preserved, (false, Decimal::new(42, 0)));

    sqlx::query!(
        "UPDATE inference_connections SET is_active = false, updated_at = now() \
         WHERE id = ( \
           SELECT route.inference_connection_id \
           FROM inference_catalog_settings settings \
           JOIN model_routes route ON route.id = settings.default_model_route_id \
           WHERE settings.singleton \
         )"
    )
    .execute(&pool)
    .await
    .expect("temporarily disable the default route connection");
    verify_catalog(&pool)
        .await
        .expect("an unavailable default remains a valid durable catalog reference");

    drop_db(pool, admin, name).await;
}

#[tokio::test]
async fn inference_catalog_reconciles_manifest_changes_without_replacing_durable_identity() {
    let Some((pool, admin, name)) = fresh_db().await else {
        println!("skipped: ATHENA_TEST_DATABASE_URL not set");
        return;
    };
    MIGRATOR
        .run(&pool)
        .await
        .expect("apply embedded migrations");

    let initial_manifest = write_inference_manifest(INITIAL_RECONCILIATION_MANIFEST);
    reconcile(
        &athena_control_api::config::InferenceConfig::default(),
        &pool,
        Some(&initial_manifest),
    )
    .await
    .expect("install initial manifest");
    let stable_before = athena_core_control_service::query_as_checked!(
        (Uuid, Uuid, Uuid, Uuid),
        "SELECT model.id, connection.id, route.id, pricing.id \
         FROM models model \
         JOIN model_routes route ON route.model_id = model.id \
         JOIN inference_connections connection \
           ON connection.id = route.inference_connection_id \
         JOIN model_route_pricing pricing ON pricing.model_route_id = route.id \
         WHERE route.bootstrap_key = 'stable-route'"
    )
    .fetch_one(&pool)
    .await
    .expect("initial stable identity");
    sqlx::query!(
        "UPDATE models SET is_active = false, updated_at = now() WHERE id = $1",
        stable_before.0,
    )
    .execute(&pool)
    .await
    .expect("operator disables stable model");
    sqlx::query!(
        "UPDATE model_route_pricing SET input_rate_per_m = 42, updated_at = now() \
         WHERE id = $1",
        stable_before.3,
    )
    .execute(&pool)
    .await
    .expect("operator changes stable route pricing");

    let changed_manifest = write_inference_manifest(CHANGED_RECONCILIATION_MANIFEST);
    reconcile(
        &athena_control_api::config::InferenceConfig::default(),
        &pool,
        Some(&changed_manifest),
    )
    .await
    .expect("reconcile changed manifest");
    let stable_after = athena_core_control_service::query_as_checked!(
        (Uuid, Uuid, Uuid, Uuid, bool, bool, Decimal, String, String, i32),
        "SELECT model.id, connection.id, route.id, pricing.id, model.is_active, \
                model.is_manifest_present, pricing.input_rate_per_m, model.label, \
                connection.endpoint_url, route.sort_order \
         FROM models model \
         JOIN model_routes route ON route.model_id = model.id \
         JOIN inference_connections connection \
           ON connection.id = route.inference_connection_id \
         JOIN model_route_pricing pricing ON pricing.model_route_id = route.id \
         WHERE route.bootstrap_key = 'stable-route'"
    )
    .fetch_one(&pool)
    .await
    .expect("reconciled stable identity");
    assert_eq!(
        (
            stable_after.0,
            stable_after.1,
            stable_after.2,
            stable_after.3
        ),
        stable_before
    );
    assert!(
        !stable_after.4,
        "reconciliation must preserve admin availability"
    );
    assert!(stable_after.5);
    assert_eq!(
        stable_after.6,
        Decimal::new(42, 0),
        "reconciliation must preserve admin pricing"
    );
    assert_eq!(stable_after.7, "Stable v2");
    assert_eq!(stable_after.8, "https://stable.example.test/v2");
    assert_eq!(stable_after.9, 20);

    let new_identity = athena_core_control_service::query_as_checked!(
        (Uuid, Uuid, Uuid, Decimal),
        "SELECT model.id, connection.id, route.id, pricing.input_rate_per_m \
         FROM models model \
         JOIN model_routes route ON route.model_id = model.id \
         JOIN inference_connections connection \
           ON connection.id = route.inference_connection_id \
         JOIN model_route_pricing pricing ON pricing.model_route_id = route.id \
         WHERE route.bootstrap_key = 'new-route'"
    )
    .fetch_one(&pool)
    .await
    .expect("new manifest identity");
    assert_ne!(new_identity.0, stable_before.0);
    assert_ne!(new_identity.1, stable_before.1);
    assert_ne!(new_identity.2, stable_before.2);
    assert_eq!(new_identity.3, Decimal::new(3, 0));

    let default_route = sqlx::query_scalar!(
        "SELECT route.bootstrap_key AS \"bootstrap_key!\" \
         FROM inference_catalog_settings settings \
         JOIN model_routes route ON route.id = settings.default_model_route_id \
         WHERE settings.singleton"
    )
    .fetch_one(&pool)
    .await
    .expect("changed default route");
    assert_eq!(default_route, "new-route");
    let retired = athena_core_control_service::query_as_checked!(
        (bool, bool, bool),
        "SELECT model.is_manifest_present, connection.is_active, route.is_active \
         FROM models model \
         JOIN model_routes route ON route.model_id = model.id \
         JOIN inference_connections connection \
           ON connection.id = route.inference_connection_id \
         WHERE route.bootstrap_key = 'retired-route'"
    )
    .fetch_one(&pool)
    .await
    .expect("retired identity remains addressable for history");
    assert_eq!(retired, (false, false, false));

    let digest_before_conflict = sqlx::query_scalar!(
        "SELECT manifest_digest AS \"manifest_digest!\" \
         FROM inference_catalog_settings WHERE singleton"
    )
    .fetch_one(&pool)
    .await
    .expect("digest after successful reconciliation");
    let conflicting_contents = CHANGED_RECONCILIATION_MANIFEST
        .replace("label: Stable v2", "label: Must roll back")
        .replacen(
            "connection: stable-connection\n    adapter: openai_responses",
            "connection: new-connection\n    adapter: openai_responses",
            1,
        );
    let conflicting_manifest = write_inference_manifest(&conflicting_contents);
    let conflict = reconcile(
        &athena_control_api::config::InferenceConfig::default(),
        &pool,
        Some(&conflicting_manifest),
    )
    .await
    .expect_err("a bootstrap route key cannot be repointed");
    assert!(conflict.to_string().contains("immutable mapping"));
    let after_conflict = athena_core_control_service::query_as_checked!(
        (String, String, String),
        "SELECT model.label, connection.endpoint_url, \
                settings.manifest_digest AS \"manifest_digest!\" \
         FROM models model \
         JOIN model_routes route ON route.model_id = model.id \
         JOIN inference_connections connection \
           ON connection.id = route.inference_connection_id \
         CROSS JOIN inference_catalog_settings settings \
         WHERE route.bootstrap_key = 'stable-route' AND settings.singleton"
    )
    .fetch_one(&pool)
    .await
    .expect("durable identity after rejected reconciliation");
    assert_eq!(after_conflict.0, "Stable v2");
    assert_eq!(after_conflict.1, "https://stable.example.test/v2");
    assert_eq!(after_conflict.2, digest_before_conflict);

    let replacement_contents = CHANGED_RECONCILIATION_MANIFEST
        .replace("stable-route", "replacement-route")
        .replacen(
            "connection: stable-connection\n    adapter: openai_responses",
            "connection: stable-connection\n    adapter: openai_chat_completions",
            1,
        );
    let replacement_manifest = write_inference_manifest(&replacement_contents);
    reconcile(
        &athena_control_api::config::InferenceConfig::default(),
        &pool,
        Some(&replacement_manifest),
    )
    .await
    .expect("replace an immutable route identity for the same model and connection");
    let replacement = athena_core_control_service::query_as_checked!(
        (Uuid, Uuid, Uuid, bool, Uuid, bool),
        "SELECT replacement.model_id, replacement.inference_connection_id, replacement.id, \
                replacement.is_active, retired.id, retired.is_active \
         FROM model_routes replacement \
         JOIN model_routes retired \
           ON retired.model_id = replacement.model_id \
          AND retired.inference_connection_id = replacement.inference_connection_id \
         WHERE replacement.bootstrap_key = 'replacement-route' \
           AND retired.bootstrap_key = 'stable-route'"
    )
    .fetch_one(&pool)
    .await
    .expect("replacement and retired route identities");
    assert_eq!(replacement.0, stable_before.0);
    assert_eq!(replacement.1, stable_before.1);
    assert_ne!(replacement.2, replacement.4);
    assert!(replacement.3);
    assert!(!replacement.5);

    for path in [
        initial_manifest,
        changed_manifest,
        conflicting_manifest,
        replacement_manifest,
    ] {
        let _ = std::fs::remove_file(path);
    }
    drop_db(pool, admin, name).await;
}

#[tokio::test]
async fn inference_catalog_can_reconcile_explicitly_empty() {
    let Some((pool, admin, name)) = fresh_db().await else {
        println!("skipped: ATHENA_TEST_DATABASE_URL not set");
        return;
    };
    MIGRATOR
        .run(&pool)
        .await
        .expect("apply embedded migrations");

    reconcile(
        &athena_control_api::config::InferenceConfig::default(),
        &pool,
        None,
    )
    .await
    .expect("reconcile empty inference catalog");
    verify_catalog(&pool)
        .await
        .expect("empty reconciled catalog satisfies runtime invariants");

    let active_catalog_rows = sqlx::query_scalar!(
        "SELECT (SELECT count(*) FROM models WHERE is_active) + \
                (SELECT count(*) FROM inference_connections WHERE is_active) + \
                (SELECT count(*) FROM model_routes WHERE is_active) AS \"count!\""
    )
    .fetch_one(&pool)
    .await
    .expect("empty catalog row count");
    assert_eq!(active_catalog_rows, 0);
    let reconciled_without_default = sqlx::query_scalar!(
        "SELECT reconciled_at IS NOT NULL AND manifest_digest IS NOT NULL \
                AND default_model_route_id IS NULL AS \"reconciled!\" \
         FROM inference_catalog_settings WHERE singleton"
    )
    .fetch_one(&pool)
    .await
    .expect("empty catalog reconciliation state");
    assert!(reconciled_without_default);
    reconcile(
        &athena_control_api::config::InferenceConfig::default(),
        &pool,
        None,
    )
    .await
    .expect("repeat empty inference catalog reconciliation");

    drop_db(pool, admin, name).await;
}

#[tokio::test]
async fn deleting_a_workspace_cascades_its_mandatory_authoring_context() {
    let Some((pool, admin, name)) = fresh_db().await else {
        println!("skipped: ATHENA_TEST_DATABASE_URL not set");
        return;
    };
    MIGRATOR
        .run(&pool)
        .await
        .expect("apply embedded migrations");

    let unique = Uuid::new_v4().simple().to_string();
    let user_id = Uuid::new_v4();
    let team_id = Uuid::new_v4();
    let lab_id = Uuid::new_v4();
    let workspace_id = Uuid::new_v4();
    let context_id = Uuid::new_v4();
    test_support::seed_user_with_personal_team(
        &pool,
        user_id,
        format!("workspace-delete-{unique}@test.local"),
    )
    .await;
    sqlx::query!(
        "INSERT INTO teams (id, name, slug, created_at) \
         VALUES ($1, 'workspace-delete', $2, now())",
        team_id,
        format!("workspace-delete-{unique}")
    )
    .execute(&pool)
    .await
    .expect("team");
    sqlx::query!(
        "INSERT INTO labs (id, creator_id, team_id, name, slug, default_branch) \
         VALUES ($1, $2, $3, 'workspace delete', $4, 'main')",
        lab_id,
        user_id,
        team_id,
        format!("workspace-delete-lab-{unique}")
    )
    .execute(&pool)
    .await
    .expect("lab");
    sqlx::query!(
        "INSERT INTO workspaces (id, lab_id, name, repo_url) VALUES ($1, $2, 'workspace', $3)",
        workspace_id,
        lab_id,
        format!("https://example.test/{unique}.git")
    )
    .execute(&pool)
    .await
    .expect("workspace");
    sqlx::query!(
        "INSERT INTO authoring_contexts \
         (id, lab_id, workspace_id, repo_id, repo_url, branch_name, display_name) \
         VALUES ($1, $2, $3, $4, $5, 'main', 'main')",
        context_id,
        lab_id,
        workspace_id,
        format!("example.test/{unique}"),
        format!("https://example.test/{unique}.git")
    )
    .execute(&pool)
    .await
    .expect("workspace authoring context");

    sqlx::query!("DELETE FROM workspaces WHERE id = $1", workspace_id)
        .execute(&pool)
        .await
        .expect("workspace deletion should cascade its mandatory context");
    let remaining: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*)::bigint AS \"value!\" FROM authoring_contexts WHERE id = $1",
        context_id
    )
    .fetch_one(&pool)
    .await
    .expect("count context");
    assert_eq!(remaining, 0);

    drop_db(pool, admin, name).await;
}

#[tokio::test]
async fn preflight_rejects_unmigrated_db() {
    let Some((pool, admin, name)) = fresh_db().await else {
        println!("skipped: ATHENA_TEST_DATABASE_URL not set");
        return;
    };
    // No migrator run → no _sqlx_migrations ledger → the gate must refuse to boot.
    let error = verify_schema_at_head(&pool, &MIGRATOR)
        .await
        .expect_err("unmigrated DB must fail the gate");
    assert!(
        error.to_string().contains("_sqlx_migrations is absent"),
        "error should flag the missing ledger: {error}"
    );
    drop_db(pool, admin, name).await;
}

#[tokio::test]
async fn preflight_rejects_schema_behind_head() {
    let Some((pool, admin, name)) = fresh_db().await else {
        println!("skipped: ATHENA_TEST_DATABASE_URL not set");
        return;
    };
    // Migrate to head, then blank the ledger so the schema is present but an
    // embedded migration is recorded as unapplied — the stale-schema case the
    // old "≥1 row" gate could not detect. The head-check must reject it.
    MIGRATOR
        .run(&pool)
        .await
        .expect("apply embedded migrations");
    // sqlx-static-boundary: preflight-private-ledger
    pool.execute("DELETE FROM _sqlx_migrations")
        .await
        .expect("blank the migration ledger");
    let error = verify_schema_at_head(&pool, &MIGRATOR)
        .await
        .expect_err("a DB behind the embedded head must fail the gate");
    assert!(
        error.to_string().contains("behind the embedded head"),
        "error should flag the behind-head schema: {error}"
    );
    drop_db(pool, admin, name).await;
}

#[tokio::test]
async fn preflight_rejects_schema_ahead_of_binary() {
    let Some((pool, admin, name)) = fresh_db().await else {
        println!("skipped: ATHENA_TEST_DATABASE_URL not set");
        return;
    };
    MIGRATOR
        .run(&pool)
        .await
        .expect("apply embedded migrations");
    // SQLx owns this ledger table, so it is intentionally absent from the
    // application schema used to compile-check normal queries.
    // sqlx-static-boundary: preflight-private-ledger
    sqlx::query(
        "INSERT INTO _sqlx_migrations \
         (version, description, installed_on, success, checksum, execution_time) \
         VALUES (999999, 'future migration', now(), true, '\\x00', 0)",
    )
    .execute(&pool)
    .await
    .expect("insert future migration ledger row");
    let error = verify_schema_at_head(&pool, &MIGRATOR)
        .await
        .expect_err("a DB ahead of the embedded head must fail the gate");
    assert!(
        error.to_string().contains("DB is ahead of this build"),
        "error should flag the ahead-of-binary schema: {error}"
    );
    drop_db(pool, admin, name).await;
}

#[tokio::test]
async fn preflight_rejects_dirty_migration_ledger() {
    let Some((pool, admin, name)) = fresh_db().await else {
        println!("skipped: ATHENA_TEST_DATABASE_URL not set");
        return;
    };
    MIGRATOR
        .run(&pool)
        .await
        .expect("apply embedded migrations");
    // sqlx-static-boundary: preflight-private-ledger
    sqlx::query(
        "UPDATE _sqlx_migrations SET success = false \
         WHERE version = (SELECT MAX(version) FROM _sqlx_migrations)",
    )
    .execute(&pool)
    .await
    .expect("mark migration ledger dirty");
    let error = verify_schema_at_head(&pool, &MIGRATOR)
        .await
        .expect_err("a dirty migration ledger must fail the gate");
    assert!(
        error.to_string().contains("failed migration"),
        "error should flag the dirty ledger: {error}"
    );
    drop_db(pool, admin, name).await;
}
