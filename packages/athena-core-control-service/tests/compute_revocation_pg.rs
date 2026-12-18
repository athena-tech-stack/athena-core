//! Focused Postgres coverage for managed identity revocation.

#[path = "../test_support/postgres_fixtures.rs"]
mod test_support;

use std::env;

use athena_core_control_service::store::compute_identities::revoke_compute_identity;
use chrono::{Duration, Utc};
use sqlx::PgPool;
use uuid::Uuid;

fn authorization(
) -> &'static athena_core_control_service::store::authorization::AuthorizationService {
    static AUTHORIZATION: std::sync::OnceLock<
        athena_core_control_service::store::authorization::AuthorizationService,
    > = std::sync::OnceLock::new();
    AUTHORIZATION.get_or_init(Default::default)
}

struct RevocationFixture {
    lab_id: Uuid,
    user_id: Uuid,
    compute_identity_id: Uuid,
    compute_endpoint_id: Uuid,
}

async fn test_pool() -> Option<PgPool> {
    let Ok(url) = env::var("ATHENA_TEST_DATABASE_URL") else {
        println!("skipped: ATHENA_TEST_DATABASE_URL not set");
        return None;
    };
    Some(PgPool::connect(&url).await.expect("connect test database"))
}

async fn seed_revocation_fixture(pool: &PgPool) -> RevocationFixture {
    let team_id = Uuid::new_v4();
    let user_id = Uuid::new_v4();
    let lab_id = Uuid::new_v4();
    let compute_pool_id = Uuid::new_v4();
    let compute_identity_id = Uuid::new_v4();
    let compute_endpoint_id = Uuid::new_v4();
    let workspace_id = Uuid::new_v4();
    let authoring_context_id = Uuid::new_v4();
    let suffix = Uuid::new_v4().simple().to_string();

    sqlx::query!(
        "INSERT INTO teams (id, name, slug) VALUES ($1, $2, $3)",
        team_id,
        format!("revocation-{suffix}"),
        format!("revocation-{suffix}")
    )
    .execute(pool)
    .await
    .expect("seed team");
    test_support::seed_unverified_user_with_personal_team_selection(
        pool,
        user_id,
        format!("revocation-{suffix}@example.com"),
        team_id,
    )
    .await;
    sqlx::query!(
        "INSERT INTO labs (id, creator_id, team_id, name, slug, default_branch) \
         VALUES ($1, $2, $3, $4, $5, 'main')",
        lab_id,
        user_id,
        team_id,
        format!("revocation-{suffix}"),
        format!("revocation-{suffix}")
    )
    .execute(pool)
    .await
    .expect("seed lab");
    sqlx::query!(
        "INSERT INTO lab_members (id, lab_id, user_id, role) VALUES ($1, $2, $3, 'editor')",
        Uuid::new_v4(),
        lab_id,
        user_id
    )
    .execute(pool)
    .await
    .expect("seed lab membership");
    sqlx::query!(
        "INSERT INTO compute_pools (id, lab_id, scope, owner_user_id, name, metadata) \
         VALUES ($1, $2, 'lab', NULL, 'default', '{}'::jsonb)",
        compute_pool_id,
        lab_id
    )
    .execute(pool)
    .await
    .expect("seed compute pool");
    sqlx::query!(
        "INSERT INTO compute_identities \
             (id, compute_pool_id, created_by_user_id, owner_user_id, name, status, daemon_enabled, \
              allowed_backends, metadata) \
         VALUES ($1, $2, $3, $3, 'fleet', 'active', true, '[\"process\"]'::jsonb, '{}'::jsonb)",
        compute_identity_id,
        compute_pool_id,
        user_id
    )
    .execute(pool)
    .await
    .expect("seed compute identity");
    sqlx::query!(
        "INSERT INTO compute_identity_tokens (id, compute_identity_id, token_hash) \
         VALUES ($1, $2, $3)",
        Uuid::new_v4(),
        compute_identity_id,
        format!("identity-token-{suffix}")
    )
    .execute(pool)
    .await
    .expect("seed identity token");
    sqlx::query!("INSERT INTO compute_endpoints \
             (id, endpoint_instance_id, compute_pool_id, compute_identity_id, kind, machine_id, launch_id, \
              name, status, telemetry_json, connection_owner_id, connection_generation, \
              connection_lease_expires_at) \
         VALUES ($1, $1, $2, $3, 'daemon', $4, $5, 'daemon', 'connected', '{}'::jsonb, \
                 $6, 7, $7)", compute_endpoint_id, compute_pool_id, compute_identity_id, format!("machine-{suffix}"), Uuid::new_v4(), Uuid::new_v4(), Utc::now() + Duration::minutes(5))
    .execute(pool)
    .await
    .expect("seed compute endpoint");
    sqlx::query!(
        "INSERT INTO compute_endpoint_credentials \
             (id, compute_endpoint_id, kind, token_hash, expires_at) \
         VALUES ($1, $2, 'access', $3, $4)",
        Uuid::new_v4(),
        compute_endpoint_id,
        format!("endpoint-token-{suffix}"),
        Utc::now() + Duration::minutes(5)
    )
    .execute(pool)
    .await
    .expect("seed endpoint credential");
    sqlx::query!(
        "INSERT INTO compute_endpoint_backends \
             (id, compute_endpoint_id, backend, status, last_heartbeat_at) \
         VALUES ($1, $2, 'process', 'connected', now())",
        Uuid::new_v4(),
        compute_endpoint_id
    )
    .execute(pool)
    .await
    .expect("seed endpoint backend");
    sqlx::query!(
        "INSERT INTO workspaces (id, lab_id, name, repo_url) VALUES ($1, $2, 'repo', $3)",
        workspace_id,
        lab_id,
        format!("https://example.com/{suffix}.git")
    )
    .execute(pool)
    .await
    .expect("seed workspace");
    sqlx::query!(
        "INSERT INTO authoring_contexts \
             (id, lab_id, workspace_id, repo_id, repo_url, branch_name, display_name) \
         VALUES ($1, $2, $3, $4, $5, 'main', 'main')",
        authoring_context_id,
        lab_id,
        workspace_id,
        format!("repo-{suffix}"),
        format!("https://example.com/{suffix}.git")
    )
    .execute(pool)
    .await
    .expect("seed authoring context");
    sqlx::query!(
        "INSERT INTO context_materialization_bindings \
             (id, authoring_context_id, compute_endpoint_id, workspace_id, binding_kind, \
              binding_state, materialized_path) \
         VALUES ($1, $2, $3, $4, 'managed_worktree', 'active', '/tmp/repo')",
        Uuid::new_v4(),
        authoring_context_id,
        compute_endpoint_id,
        workspace_id
    )
    .execute(pool)
    .await
    .expect("seed materialization binding");

    RevocationFixture {
        lab_id,
        user_id,
        compute_identity_id,
        compute_endpoint_id,
    }
}

async fn assert_endpoint_dependents_revoked(pool: &PgPool, compute_endpoint_id: Uuid) {
    let endpoint = sqlx::query!(
        "SELECT status, connection_owner_id, connection_generation, connection_lease_expires_at \
         FROM compute_endpoints WHERE id = $1",
        compute_endpoint_id
    )
    .fetch_one(pool)
    .await
    .expect("read revoked endpoint");
    assert_eq!(endpoint.status, "revoked");
    assert!(endpoint.connection_owner_id.is_none());
    assert_eq!(endpoint.connection_generation, Some(7));
    assert!(endpoint.connection_lease_expires_at.is_none());

    let credential_revoked: bool = sqlx::query_scalar!(
        "SELECT bool_and(revoked_at IS NOT NULL) AS \"value!\" FROM compute_endpoint_credentials \
         WHERE compute_endpoint_id = $1",
        compute_endpoint_id
    )
    .fetch_one(pool)
    .await
    .expect("read endpoint credentials");
    assert!(credential_revoked);
    let backend_status: String = sqlx::query_scalar!(
        "SELECT status FROM compute_endpoint_backends WHERE compute_endpoint_id = $1",
        compute_endpoint_id
    )
    .fetch_one(pool)
    .await
    .expect("read endpoint backend");
    assert_eq!(backend_status, "disconnected");
    let binding_state: String = sqlx::query_scalar!(
        "SELECT binding_state FROM context_materialization_bindings \
         WHERE compute_endpoint_id = $1",
        compute_endpoint_id
    )
    .fetch_one(pool)
    .await
    .expect("read materialization binding");
    assert_eq!(binding_state, "released");
}

#[tokio::test]
async fn identity_revoke_releases_every_endpoint_dependent() {
    let Some(pool) = test_pool().await else {
        return;
    };
    let fixture = seed_revocation_fixture(&pool).await;

    revoke_compute_identity(
        &pool,
        authorization(),
        fixture.lab_id,
        fixture.user_id,
        fixture.compute_identity_id,
    )
    .await
    .expect("revoke identity");

    assert_endpoint_dependents_revoked(&pool, fixture.compute_endpoint_id).await;
    let mut tx = pool.begin().await.expect("revoked worker authority check");
    assert!(
        !athena_core_control_service::store::action_fence::lock_current_compute_endpoint_generation_tx(
            &mut tx, fixture.compute_endpoint_id, 7,
        ).await.expect("worker generation fence"),
        "retaining a dispatch capability must not bypass endpoint revocation",
    );
    tx.rollback().await.expect("release worker authority check");

    let token_revoked: bool = sqlx::query_scalar!(
        "SELECT bool_and(revoked_at IS NOT NULL) AS \"value!\" FROM compute_identity_tokens \
         WHERE compute_identity_id = $1",
        fixture.compute_identity_id
    )
    .fetch_one(&pool)
    .await
    .expect("read identity tokens");
    assert!(token_revoked);
}

#[tokio::test]
async fn membership_revocation_that_commits_first_blocks_identity_revocation() {
    let Some(pool) = test_pool().await else {
        return;
    };
    let fixture = seed_revocation_fixture(&pool).await;
    let mut membership_tx = pool.begin().await.expect("begin membership revocation");
    sqlx::query!(
        "DELETE FROM lab_members WHERE lab_id = $1 AND user_id = $2",
        fixture.lab_id,
        fixture.user_id,
    )
    .execute(&mut *membership_tx)
    .await
    .expect("stage membership revocation");

    let command_pool = pool.clone();
    let lab_id = fixture.lab_id;
    let user_id = fixture.user_id;
    let compute_identity_id = fixture.compute_identity_id;
    let command = tokio::spawn(async move {
        revoke_compute_identity(
            &command_pool,
            authorization(),
            lab_id,
            user_id,
            compute_identity_id,
        )
        .await
    });
    tokio::task::yield_now().await;
    membership_tx
        .commit()
        .await
        .expect("commit membership revocation");

    let error = command
        .await
        .expect("join identity revocation")
        .expect_err("revoked membership must lose the mutation");
    assert!(matches!(
        error,
        athena_core_control_service::store::StoreError::Forbidden(_)
    ));
    let status = sqlx::query_scalar!(
        "SELECT status FROM compute_identities WHERE id = $1",
        compute_identity_id,
    )
    .fetch_one(&pool)
    .await
    .expect("read identity status");
    assert_eq!(status, "active");
}
