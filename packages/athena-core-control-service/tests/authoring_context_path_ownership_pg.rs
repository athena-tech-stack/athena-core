//! Postgres-backed regression tests for physical-path ownership during
//! compute-endpoint topology reconciliation.
//!
//! Skipped when `ATHENA_TEST_DATABASE_URL` is unset.

#[path = "../test_support/postgres_fixtures.rs"]
mod test_support;

use athena_core_control_service::store::authoring_context::{
    apply_compute_endpoint_topology, ApplyComputeEndpointTopology,
    ComputeEndpointRepositoryMountInput,
};
use athena_core_control_service::store::{pg_pool_options, StoreError};
use sqlx::PgPool;
use uuid::Uuid;

struct EndpointFixture {
    lab_id: Uuid,
    compute_endpoint_id: Uuid,
}

async fn test_pool() -> Option<PgPool> {
    let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
        println!("skipped: ATHENA_TEST_DATABASE_URL not set");
        return None;
    };
    Some(
        pg_pool_options()
            .max_connections(4)
            .connect(&url)
            .await
            .expect("connect test database"),
    )
}

async fn seed_endpoint_fixture(pool: &PgPool) -> EndpointFixture {
    let team_id = Uuid::new_v4();
    let user_id = Uuid::new_v4();
    let lab_id = Uuid::new_v4();
    let compute_pool_id = Uuid::new_v4();
    let compute_identity_id = Uuid::new_v4();
    let compute_endpoint_id = Uuid::new_v4();
    let suffix = Uuid::new_v4().simple().to_string();

    sqlx::query!(
        "INSERT INTO teams (id, name, slug) VALUES ($1, $2, $3)",
        team_id,
        format!("path-own-{suffix}"),
        format!("path-own-{suffix}")
    )
    .execute(pool)
    .await
    .expect("seed team");
    test_support::seed_unverified_user_with_personal_team_selection(
        pool,
        user_id,
        format!("path-own-{suffix}@example.com"),
        team_id,
    )
    .await;
    sqlx::query!(
        "INSERT INTO team_members (id, team_id, user_id, role) \
         VALUES ($1, $2, $3, 'admin')",
        Uuid::new_v4(),
        team_id,
        user_id
    )
    .execute(pool)
    .await
    .expect("seed team member");
    sqlx::query!(
        "INSERT INTO labs (id, creator_id, team_id, name, slug, default_branch) \
         VALUES ($1, $2, $3, $4, $5, 'main')",
        lab_id,
        user_id,
        team_id,
        format!("path-own-{suffix}"),
        format!("path-own-{suffix}")
    )
    .execute(pool)
    .await
    .expect("seed lab");
    sqlx::query!(
        "INSERT INTO lab_members (id, lab_id, user_id, role) \
         VALUES ($1, $2, $3, 'editor')",
        Uuid::new_v4(),
        lab_id,
        user_id
    )
    .execute(pool)
    .await
    .expect("seed lab member");
    sqlx::query!(
        "INSERT INTO compute_pools (id, lab_id, scope, owner_user_id, name, metadata) \
         VALUES ($1, $2, 'lab', NULL, 'pool-0', '{}'::jsonb)",
        compute_pool_id,
        lab_id,
    )
    .execute(pool)
    .await
    .expect("seed compute pool");
    sqlx::query!(
        "INSERT INTO compute_identities \
             (id, compute_pool_id, created_by_user_id, owner_user_id, name, status, daemon_enabled, \
              allowed_backends, metadata) \
         VALUES ($1, $2, $3, $3, 'identity-0', 'active', true, '[\"process\"]'::jsonb, '{}'::jsonb)",
        compute_identity_id,
        compute_pool_id,
        user_id,
    )
    .execute(pool)
    .await
    .expect("seed compute identity");
    sqlx::query!(
        "INSERT INTO compute_endpoints \
             (id, compute_pool_id, compute_identity_id, kind, machine_id, endpoint_instance_id, \
              launch_id, name, status, telemetry_json) \
         VALUES ($1, $2, $3, 'daemon', $4, $5, $6, 'endpoint-0', 'pending', '{}'::jsonb)",
        compute_endpoint_id,
        compute_pool_id,
        compute_identity_id,
        format!("machine-{suffix}"),
        Uuid::new_v4(),
        Uuid::new_v4(),
    )
    .execute(pool)
    .await
    .expect("seed compute endpoint");

    EndpointFixture {
        lab_id,
        compute_endpoint_id,
    }
}

fn topology_for(
    fixture: &EndpointFixture,
    repo_id: &str,
    workspace_name: &str,
    local_path: &str,
    branch: &str,
) -> ApplyComputeEndpointTopology {
    ApplyComputeEndpointTopology {
        lab_id: fixture.lab_id,
        compute_endpoint_id: fixture.compute_endpoint_id,
        enrolled_by_user_id: None,
        repositories: vec![ComputeEndpointRepositoryMountInput {
            repo_id: repo_id.to_string(),
            workspace_name: workspace_name.to_string(),
            requested_name: None,
            local_path: Some(local_path.to_string()),
            canonical_remote_name: Some("origin".to_string()),
            current_branch: Some(branch.to_string()),
            last_commit_sha: Some("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".to_string()),
            is_dirty: false,
        }],
        workspace_limit_per_team: None,
    }
}

#[tokio::test]
async fn different_workspace_claiming_same_physical_path_returns_typed_conflict() {
    let Some(pool) = test_pool().await else {
        return;
    };
    let fixture = seed_endpoint_fixture(&pool).await;
    let shared_path = "/workspace/shared-root";

    let first = apply_compute_endpoint_topology(
        &pool,
        topology_for(
            &fixture,
            "https://example.test/org/repo-a.git",
            "repo-a",
            shared_path,
            "main",
        ),
    )
    .await
    .expect("initial enrollment succeeds");
    assert_eq!(first.repositories.len(), 1);
    let first_workspace_id = first.repositories[0].workspace_id;

    // Concurrent re-enrollment of the exact same repository/path serializes
    // cleanly under the endpoint lock and reuses the active binding.
    let (retry_a, retry_b) = tokio::join!(
        apply_compute_endpoint_topology(
            &pool,
            topology_for(
                &fixture,
                "https://example.test/org/repo-a.git",
                "repo-a",
                shared_path,
                "main",
            ),
        ),
        apply_compute_endpoint_topology(
            &pool,
            topology_for(
                &fixture,
                "https://example.test/org/repo-a.git",
                "repo-a",
                shared_path,
                "main",
            ),
        ),
    );
    retry_a.expect("first concurrent retry succeeds");
    retry_b.expect("second concurrent retry succeeds");

    // A different repository claiming the exact same physical path must fail
    // closed with a typed Conflict rather than an unhandled DB error.
    let conflict = apply_compute_endpoint_topology(
        &pool,
        topology_for(
            &fixture,
            "https://example.test/org/repo-b.git",
            "repo-b",
            shared_path,
            "main",
        ),
    )
    .await
    .expect_err("different workspace at occupied path must conflict");
    match conflict {
        StoreError::Conflict(message) => {
            assert!(
                message.contains(shared_path),
                "conflict message should identify the path: {message}"
            );
        }
        other => panic!("expected typed StoreError::Conflict, got {other:?}"),
    }

    // The original workspace's active root binding remains intact.
    let active_workspace_id: Uuid = sqlx::query_scalar!(
        "SELECT workspace_id FROM context_materialization_bindings \
         WHERE compute_endpoint_id = $1 AND materialized_path = $2 \
           AND binding_state = 'active' AND released_at IS NULL",
        fixture.compute_endpoint_id,
        shared_path,
    )
    .fetch_one(&pool)
    .await
    .expect("original active binding preserved");
    assert_eq!(active_workspace_id, first_workspace_id);
}
