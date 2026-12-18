use athena_core_control::discovery_model::{
    InspectorBuildStatus, InspectorCatalog, InspectorDescriptor,
};
use athena_core_control_service::store::inspector_projection::{
    persist_inspector_catalog, InspectorProjectionWrite,
};
use sqlx::PgPool;
use uuid::Uuid;

pub async fn seed_prepared_inspector(
    pool: &PgPool,
    user_id: Uuid,
    lab_id: Uuid,
    workspace_id: Uuid,
    authoring_context_id: Uuid,
) -> Uuid {
    let unique = Uuid::new_v4().simple().to_string();
    let compute_pool_id = Uuid::new_v4();
    let compute_endpoint_id = Uuid::new_v4();
    let binding_id = Uuid::new_v4();
    let head_sha = "a".repeat(40);
    sqlx::query!(
        "INSERT INTO compute_pools \
             (id, lab_id, scope, owner_user_id, name, metadata) \
         VALUES ($1, $2, 'lab', NULL, 'discovery', '{}'::jsonb)",
        compute_pool_id,
        lab_id
    )
    .execute(pool)
    .await
    .expect("seed compute pool");
    sqlx::query!(
        "INSERT INTO compute_endpoints \
             (id, endpoint_instance_id, compute_pool_id, enrolled_by_user_id, kind, \
              machine_id, launch_id, name, status, telemetry_json, connected_at, \
              last_heartbeat_at, connection_owner_id, connection_generation, \
              connection_lease_expires_at) \
         VALUES ($1, $1, $2, $3, 'daemon', $4, $5, $6, 'connected', \
                 '{}'::jsonb, now(), now(), $7, 1, now() + interval '10 minutes')",
        compute_endpoint_id,
        compute_pool_id,
        user_id,
        format!("discovery-machine-{unique}"),
        Uuid::new_v4(),
        format!("discovery-daemon-{unique}"),
        Uuid::new_v4()
    )
    .execute(pool)
    .await
    .expect("seed compute endpoint");
    sqlx::query!(
        "INSERT INTO compute_endpoint_repository_mounts \
             (id, compute_endpoint_id, workspace_id, local_path, canonical_remote_name) \
         VALUES ($1, $2, $3, $4, 'origin')",
        Uuid::new_v4(),
        compute_endpoint_id,
        workspace_id,
        format!("/repositories/{unique}")
    )
    .execute(pool)
    .await
    .expect("seed repository mount");
    sqlx::query!(
        "INSERT INTO context_materialization_bindings \
             (id, authoring_context_id, compute_endpoint_id, workspace_id, \
              binding_kind, binding_state, materialized_path) \
         VALUES ($1, $2, $3, $4, 'managed_worktree', 'active', $5)",
        binding_id,
        authoring_context_id,
        compute_endpoint_id,
        workspace_id,
        format!("/worktrees/{unique}")
    )
    .execute(pool)
    .await
    .expect("seed binding");
    sqlx::query!(
        "INSERT INTO context_materialization_observations \
             (materialization_binding_id, authoring_context_id, connection_generation, \
              observed_head_sha, observed_is_dirty, last_discovered_sha, last_seen_at) \
         VALUES ($1, $2, 1, $3, false, $3, now())",
        binding_id,
        authoring_context_id,
        &head_sha
    )
    .execute(pool)
    .await
    .expect("seed observation");
    super::test_support::seed_registered_inspector_bundle(pool, lab_id, &"b".repeat(64)).await;
    let catalog = InspectorCatalog {
        sequence: 1,
        error: None,
        inspectors: vec![InspectorDescriptor {
            name: "my_inspector".into(),
            display_name: None,
            description: None,
            path: Some("athenalabs/inspectors/my_inspector".into()),
            entry: Some("dist/index.html".into()),
            multi_run: None,
            build_status: Some(InspectorBuildStatus::Succeeded),
            build_error: None,
            build_log: None,
            bundle_revision: Some("b".repeat(64)),
        }],
    };
    assert!(persist_inspector_catalog(
        pool,
        InspectorProjectionWrite {
            binding_id,
            authoring_context_id,
            workspace_id,
            endpoint_id: compute_endpoint_id,
            generation: 1,
            branch_name: "main",
            materialized_path: &format!("/worktrees/{unique}"),
            catalog: &catalog,
        }
    )
    .await
    .expect("publish prepared inspector catalog"));
    binding_id
}
