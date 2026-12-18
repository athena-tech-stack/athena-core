//! Shared PostgreSQL image-build fixtures for mounted-adapter and settlement tests.
#![allow(dead_code)]
use sqlx::{postgres::PgPoolOptions, PgPool};
use uuid::Uuid;
#[path = "../../athena-core-control-service/test_support/postgres_fixtures.rs"]
mod postgres;

pub fn authorization(
) -> &'static athena_core_control_service::store::authorization::AuthorizationService {
    static AUTHORIZATION: std::sync::OnceLock<
        athena_core_control_service::store::authorization::AuthorizationService,
    > = std::sync::OnceLock::new();
    AUTHORIZATION.get_or_init(Default::default)
}

pub async fn connect() -> Option<PgPool> {
    let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
        println!("skipped: ATHENA_TEST_DATABASE_URL not set");
        return None;
    };
    Some(
        PgPoolOptions::new()
            .max_connections(8)
            .connect(&url)
            .await
            .expect("connect to ATHENA_TEST_DATABASE_URL"),
    )
}

pub struct AttachmentSeed {
    pub user_id: Uuid,
    pub lab_id: Uuid,
    pub session_id: Uuid,
    pub workspace_id: Uuid,
    pub authoring_context_id: Uuid,
    pub attachment_id: Uuid,
    pub compute_pool_id: Uuid,
    pub compute_endpoint_id: Uuid,
    pub binding_id: Uuid,
}

pub async fn seed_attachment(pool: &PgPool) -> AttachmentSeed {
    let user_id = Uuid::new_v4();
    postgres::seed_user_with_personal_team(
        pool,
        user_id,
        format!("image-claim-{user_id}@test.local"),
    )
    .await;
    let team_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO teams (id, name, slug, created_at) \
         VALUES ($1, 'image claim', $2, now())",
        team_id,
        format!("image-claim-{team_id}")
    )
    .execute(pool)
    .await
    .expect("team");
    let lab_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO labs \
             (id, creator_id, team_id, name, slug, default_branch, created_at) \
         VALUES ($1, $2, $3, 'image claim', $4, 'main', now())",
        lab_id,
        user_id,
        team_id,
        format!("image-claim-{lab_id}")
    )
    .execute(pool)
    .await
    .expect("lab");
    sqlx::query!(
        "INSERT INTO lab_members (id, lab_id, user_id, role) \
         VALUES ($1, $2, $3, 'editor')",
        Uuid::new_v4(),
        lab_id,
        user_id
    )
    .execute(pool)
    .await
    .expect("lab member");
    let session_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO athena_sessions \
             (id, lab_id, created_by_user_id, title, \
              input_tokens, output_tokens, total_turns, total_cost_microusd) \
         VALUES ($1, $2, $3, 'image claim', 0, 0, 0, 0)",
        session_id,
        lab_id,
        user_id
    )
    .execute(pool)
    .await
    .expect("session");
    sqlx::query!(
        "INSERT INTO session_user_states \
             (id, session_id, user_id) \
         VALUES ($1, $2, $3)",
        Uuid::new_v4(),
        session_id,
        user_id
    )
    .execute(pool)
    .await
    .expect("session user state");
    let workspace_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO workspaces (id, lab_id, name, repo_url) \
         VALUES ($1, $2, 'image claim', 'https://example.test/image-claim.git')",
        workspace_id,
        lab_id
    )
    .execute(pool)
    .await
    .expect("workspace");
    let context_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO authoring_contexts \
             (id, lab_id, workspace_id, repo_id, repo_url, branch_name, display_name) \
         VALUES ($1, $2, $3, $4, 'https://example.test/image-claim.git', \
                 'main', 'main')",
        context_id,
        lab_id,
        workspace_id,
        format!("image-claim-{workspace_id}")
    )
    .execute(pool)
    .await
    .expect("authoring context");
    let attachment_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO session_attachments \
             (id, session_id, user_id, workspace_id, position, seed_branch_name, \
              selected_authoring_context_id) \
         VALUES ($1, $2, $3, $4, 0, 'main', $5)",
        attachment_id,
        session_id,
        user_id,
        workspace_id,
        context_id
    )
    .execute(pool)
    .await
    .expect("attachment");
    let compute_pool_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO compute_pools \
             (id, lab_id, scope, owner_user_id, name, metadata, created_at) \
         VALUES ($1, $2, 'personal', $3, 'default', '{}'::jsonb, now())",
        compute_pool_id,
        lab_id,
        user_id
    )
    .execute(pool)
    .await
    .expect("compute pool");
    let compute_endpoint_id = Uuid::new_v4();
    sqlx::query!("INSERT INTO compute_endpoints \
             (id, endpoint_instance_id, compute_pool_id, enrolled_by_user_id, kind, machine_id, launch_id, \
              name, status, telemetry_json, connected_at, last_heartbeat_at, \
              connection_owner_id, connection_generation, connection_lease_expires_at) \
         VALUES ($1, $1, $2, $3, 'daemon', $4, $5, $6, 'connected', '{}'::jsonb, \
                 now(), now(), $7, 1, now() + interval '10 minutes')", compute_endpoint_id, compute_pool_id, user_id, format!("image-machine-{compute_endpoint_id}"), Uuid::new_v4(), format!("image-endpoint-{compute_endpoint_id}"), Uuid::new_v4())
    .execute(pool)
    .await
    .expect("compute endpoint");
    sqlx::query!(
        "INSERT INTO compute_endpoint_repository_mounts \
             (id, compute_endpoint_id, workspace_id, local_path, canonical_remote_name) \
         VALUES ($1, $2, $3, $4, 'origin')",
        Uuid::new_v4(),
        compute_endpoint_id,
        workspace_id,
        format!("/tmp/image-{compute_endpoint_id}")
    )
    .execute(pool)
    .await
    .expect("compute endpoint repository mount");
    let binding_id = Uuid::new_v4();
    sqlx::query!("INSERT INTO context_materialization_bindings \
             (id, authoring_context_id, compute_endpoint_id, workspace_id, binding_kind, binding_state, \
              materialized_path, bound_at) \
         VALUES ($1, $2, $3, $4, 'managed_worktree', 'active', $5, now())", binding_id, context_id, compute_endpoint_id, workspace_id, format!("/tmp/image-{compute_endpoint_id}"))
    .execute(pool)
    .await
    .expect("materialization binding");
    sqlx::query!(
        "INSERT INTO context_materialization_observations \
             (materialization_binding_id, authoring_context_id, connection_generation, \
              observed_head_sha, observed_is_dirty, last_seen_at) \
         VALUES ($1, $2, 1, $3, false, now())",
        binding_id,
        context_id,
        "a".repeat(40)
    )
    .execute(pool)
    .await
    .expect("binding observation");
    sqlx::query!(
        "UPDATE session_attachments \
         SET preferred_compute_endpoint_id = $2 \
         WHERE id = $1 AND user_id = $3",
        attachment_id,
        compute_endpoint_id,
        user_id
    )
    .execute(pool)
    .await
    .expect("attachment endpoint preference");
    AttachmentSeed {
        user_id,
        lab_id,
        session_id,
        workspace_id,
        authoring_context_id: context_id,
        attachment_id,
        compute_pool_id,
        compute_endpoint_id,
        binding_id,
    }
}
