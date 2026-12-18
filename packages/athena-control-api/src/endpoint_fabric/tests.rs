use super::*;
use athena_core_control::discovery_model::{
    BlockRegistry, NativeDiscoverySnapshot, REGISTRY_REVISION_V2,
};
use athena_core_control_service::store::discovery_projection::{
    upsert_live_discovery_projection_tx, DiscoveryProjectionWrite,
};
use athena_core_control_service::store::session_attachment_mutations::claim_visible_attachment_selection_mutation;
use athena_core_control_service::store::session_attachments::{
    list_session_attachment_discovery_projections, resolve_attachment_run_source_for_context,
    resolve_attachment_selection, AttachmentPlacementPolicy,
};
use athena_core_control_service::store::session_authoring_placement::{
    set_session_authoring_pool, SetSessionAuthoringPool,
};
use athena_core_control_service::store::PgCoreControlStore;
use athena_proto::{
    common::v1::{Failure, FailureCertainty, FailureKind},
    runtime::endpoint::v1::{
        command_result, endpoint_command, CommandResult, EnsureMaterializationCommand,
        GetMaterializationStatusCommand, MaterializationResult,
    },
};
use chrono::Duration as ChronoDuration;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use std::{collections::BTreeMap, str::FromStr, time::Duration};

use crate::endpoint_transport::{
    endpoint_command_round_trip, new_response_waiters, EndpointCommandRoundTripFailure,
};

mod inspector_diagnostics;
mod inspector_refresh;
mod process_recovery;
mod reconciliation;
mod resource_summaries;
mod wakeups;

fn authorization(
) -> &'static athena_core_control_service::store::authorization::AuthorizationService {
    static AUTHORIZATION: std::sync::OnceLock<
        athena_core_control_service::store::authorization::AuthorizationService,
    > = std::sync::OnceLock::new();
    AUTHORIZATION.get_or_init(Default::default)
}

#[derive(Debug)]
struct Surface {
    lab_id: Uuid,
    user_id: Uuid,
    session_id: Uuid,
    workspace_id: Uuid,
    repo_id: String,
    attachment_id: Uuid,
    authoring_context_id: Uuid,
    compute_pool_id: Uuid,
    compute_endpoint_id: Uuid,
    generation: i64,
    head_sha: String,
}

async fn test_pool() -> Option<PgPool> {
    let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
        println!("skipped: ATHENA_TEST_DATABASE_URL not set");
        return None;
    };
    Some(
        PgPoolOptions::new()
            .max_connections(4)
            .connect(&url)
            .await
            .expect("connect endpoint fabric test database"),
    )
}

async fn timeout_test_pool() -> Option<PgPool> {
    let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
        println!("skipped: ATHENA_TEST_DATABASE_URL not set");
        return None;
    };
    let options = PgConnectOptions::from_str(&url)
        .expect("parse endpoint fabric test database URL")
        .options([("statement_timeout", "100ms")]);
    Some(
        PgPoolOptions::new()
            .max_connections(1)
            .connect_with(options)
            .await
            .expect("connect timeout-scoped endpoint fabric test database"),
    )
}

async fn seed_surface(pool: &PgPool) -> Surface {
    let unique = Uuid::new_v4().simple().to_string();
    let user_id = Uuid::new_v4();
    let team_id = Uuid::new_v4();
    let lab_id = Uuid::new_v4();
    let workspace_id = Uuid::new_v4();
    let session_id = Uuid::new_v4();
    let attachment_id = Uuid::new_v4();
    let authoring_context_id = Uuid::new_v4();
    let compute_pool_id = Uuid::new_v4();
    let compute_endpoint_id = Uuid::new_v4();
    let generation = 7;
    let head_sha = "a".repeat(40);
    let repo_id = format!("projector.example/{unique}");

    crate::test_support::seed_user_with_personal_team(
        pool,
        user_id,
        format!("projector-{unique}@example.test"),
    )
    .await;
    sqlx::query!(
        "INSERT INTO teams (id, name, slug) \
             VALUES ($1, 'Projector', $2)",
        team_id,
        format!("projector-{unique}")
    )
    .execute(pool)
    .await
    .expect("seed projector team");
    sqlx::query!(
        "INSERT INTO labs (id, creator_id, team_id, name, slug, default_branch) \
             VALUES ($1, $2, $3, 'Projector', $4, 'main')",
        lab_id,
        user_id,
        team_id,
        format!("projector-{unique}")
    )
    .execute(pool)
    .await
    .expect("seed projector lab");
    sqlx::query!(
        "INSERT INTO lab_members (id, lab_id, user_id, role) \
             VALUES ($1, $2, $3, 'editor')",
        Uuid::new_v4(),
        lab_id,
        user_id
    )
    .execute(pool)
    .await
    .expect("seed projector member");
    sqlx::query!(
        "INSERT INTO workspaces (id, lab_id, name, repo_url) \
             VALUES ($1, $2, 'repo', $3)",
        workspace_id,
        lab_id,
        &repo_id
    )
    .execute(pool)
    .await
    .expect("seed projector workspace");
    sqlx::query!(
        "INSERT INTO authoring_contexts \
                 (id, lab_id, workspace_id, repo_id, repo_url, branch_name, display_name) \
             VALUES ($1, $2, $3, $4, $4, 'main', 'main')",
        authoring_context_id,
        lab_id,
        workspace_id,
        &repo_id
    )
    .execute(pool)
    .await
    .expect("seed projector context");
    sqlx::query!(
        "INSERT INTO published_branch_heads \
                 (id, lab_id, repo_id, branch_name, commit_sha) \
             VALUES ($1, $2, $3, 'main', $4)",
        Uuid::new_v4(),
        lab_id,
        &repo_id,
        &head_sha
    )
    .execute(pool)
    .await
    .expect("seed projector published head");
    sqlx::query!(
        "INSERT INTO athena_sessions \
                 (id, lab_id, created_by_user_id, title, \
                  input_tokens, output_tokens, total_turns, total_cost_microusd) \
             VALUES ($1, $2, $3, 'Projector', 0, 0, 0, 0)",
        session_id,
        lab_id,
        user_id
    )
    .execute(pool)
    .await
    .expect("seed projector session");
    sqlx::query!(
        "INSERT INTO compute_pools \
                 (id, lab_id, scope, owner_user_id, name, metadata) \
             VALUES ($1, $2, 'personal', $3, 'projector', '{}'::jsonb)",
        compute_pool_id,
        lab_id,
        user_id
    )
    .execute(pool)
    .await
    .expect("seed projector pool");
    sqlx::query!(
        "INSERT INTO compute_endpoints \
                 (id, endpoint_instance_id, compute_pool_id, enrolled_by_user_id, kind, \
                  machine_id, launch_id, name, status, telemetry_json, connected_at, \
                  last_heartbeat_at, connection_owner_id, connection_generation, \
                  connection_lease_expires_at) \
             VALUES ($1, $1, $2, $3, 'daemon', $4, $5, 'projector', 'connected', \
                     '{}'::jsonb, now(), now(), $6, $7, now() + interval '10 minutes')",
        compute_endpoint_id,
        compute_pool_id,
        user_id,
        format!("projector-machine-{unique}"),
        Uuid::new_v4(),
        Uuid::new_v4(),
        generation
    )
    .execute(pool)
    .await
    .expect("seed projector endpoint");
    sqlx::query!(
        "INSERT INTO compute_endpoint_repository_mounts \
                 (id, compute_endpoint_id, workspace_id, local_path, canonical_remote_name) \
             VALUES ($1, $2, $3, '/repos/projector', 'origin')",
        Uuid::new_v4(),
        compute_endpoint_id,
        workspace_id
    )
    .execute(pool)
    .await
    .expect("seed projector mount");
    sqlx::query!(
        "INSERT INTO session_attachments \
                 (id, session_id, user_id, workspace_id, position, seed_branch_name, \
                  selected_authoring_context_id) \
             VALUES ($1, $2, $3, $4, 0, 'main', $5)",
        attachment_id,
        session_id,
        user_id,
        workspace_id,
        authoring_context_id
    )
    .execute(pool)
    .await
    .expect("seed projector attachment");
    set_session_authoring_pool(
        pool,
        SetSessionAuthoringPool {
            lab_id,
            session_id,
            user_id,
            selected_compute_pool_id: Some(compute_pool_id),
            expected_version: 0,
        },
    )
    .await
    .expect("select projector authoring pool");

    Surface {
        lab_id,
        user_id,
        session_id,
        workspace_id,
        repo_id,
        attachment_id,
        authoring_context_id,
        compute_pool_id,
        compute_endpoint_id,
        generation,
        head_sha,
    }
}

fn marked_discovery_snapshot(marker: &str) -> NativeDiscoverySnapshot {
    NativeDiscoverySnapshot::try_new(
        BlockRegistry::try_new(REGISTRY_REVISION_V2, Vec::new(), Vec::new())
            .expect("empty test registry"),
        Vec::new(),
        Vec::new(),
        Vec::new(),
        BTreeMap::from([("test-marker".to_string(), marker.to_string())]),
    )
    .expect("marked discovery snapshot")
}

async fn seed_discovery_endpoint(
    pool: &PgPool,
    surface: &Surface,
    compute_pool_id: Uuid,
    generation: i64,
    label: &str,
) -> Uuid {
    let endpoint_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO compute_endpoints \
             (id, endpoint_instance_id, compute_pool_id, enrolled_by_user_id, kind, \
              machine_id, launch_id, name, status, telemetry_json, connected_at, \
              last_heartbeat_at, connection_owner_id, connection_generation, \
              connection_lease_expires_at) \
         VALUES ($1, $1, $2, $3, 'daemon', $4, $5, $6, 'connected', \
                 '{}'::jsonb, now(), now(), $7, $8, now() + interval '10 minutes')",
        endpoint_id,
        compute_pool_id,
        surface.user_id,
        format!("discovery-machine-{label}-{endpoint_id}"),
        Uuid::new_v4(),
        format!("discovery-{label}-{endpoint_id}"),
        Uuid::new_v4(),
        generation,
    )
    .execute(pool)
    .await
    .expect("seed discovery endpoint");
    sqlx::query!(
        "INSERT INTO compute_endpoint_repository_mounts \
             (id, compute_endpoint_id, workspace_id, local_path, canonical_remote_name) \
         VALUES ($1, $2, $3, $4, 'origin')",
        Uuid::new_v4(),
        endpoint_id,
        surface.workspace_id,
        format!("/repos/discovery-{label}"),
    )
    .execute(pool)
    .await
    .expect("seed discovery mount");
    endpoint_id
}

async fn seed_discovery_binding(
    pool: &PgPool,
    surface: &Surface,
    endpoint_id: Uuid,
    generation: i64,
    label: &str,
    marker: &str,
) -> Uuid {
    let binding_id = Uuid::new_v4();
    let materialized_path = format!("/worktrees/discovery-{label}");
    sqlx::query!(
        "INSERT INTO context_materialization_bindings \
             (id, authoring_context_id, compute_endpoint_id, workspace_id, \
              binding_kind, binding_state, materialized_path, bound_at) \
         VALUES ($1, $2, $3, $4, 'managed_worktree', 'active', $5, now())",
        binding_id,
        surface.authoring_context_id,
        endpoint_id,
        surface.workspace_id,
        materialized_path,
    )
    .execute(pool)
    .await
    .expect("seed discovery binding");
    sqlx::query!(
        "INSERT INTO context_materialization_observations \
             (materialization_binding_id, authoring_context_id, connection_generation, \
              observed_head_sha, observed_is_dirty, last_seen_at) \
         VALUES ($1, $2, $3, $4, false, now())",
        binding_id,
        surface.authoring_context_id,
        generation,
        surface.head_sha,
    )
    .execute(pool)
    .await
    .expect("seed discovery observation");
    let snapshot = marked_discovery_snapshot(marker);
    let mut tx = pool.begin().await.expect("begin discovery projection seed");
    upsert_live_discovery_projection_tx(
        &mut tx,
        DiscoveryProjectionWrite {
            materialization_binding_id: binding_id,
            authoring_context_id: surface.authoring_context_id,
            compute_endpoint_id: endpoint_id,
            connection_generation: generation,
            observed_head_sha: Some(&surface.head_sha),
            observed_is_dirty: false,
            snapshot: &snapshot,
        },
    )
    .await
    .expect("seed live discovery projection");
    tx.commit().await.expect("commit discovery projection seed");
    binding_id
}

async fn seed_discovery_compute_pool(pool: &PgPool, surface: &Surface, label: &str) -> Uuid {
    let compute_pool_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO compute_pools \
             (id, lab_id, scope, owner_user_id, name, metadata) \
         VALUES ($1, $2, 'lab', NULL, $3, '{}'::jsonb)",
        compute_pool_id,
        surface.lab_id,
        format!("discovery-{label}-{compute_pool_id}"),
    )
    .execute(pool)
    .await
    .expect("seed discovery compute pool");
    compute_pool_id
}

fn route_from_selection(
    surface: &Surface,
    selection: &athena_core_control_service::store::session_attachments::AttachmentSelectionProjection,
) -> athena_core_control::SessionAttachmentRoute {
    athena_core_control::SessionAttachmentRoute {
        attachment_id: surface.attachment_id,
        workspace_id: surface.workspace_id,
        selection_version: selection.selection_version,
        authoring_context_id: surface.authoring_context_id,
        repo_id: surface.repo_id.clone(),
        branch_name: selection.branch_name.clone(),
        published_head_sha: selection.published_head_sha.clone(),
        materialization_binding_id: selection.surface.materialization_binding_id,
        compute_endpoint_id: selection.surface.host_compute_endpoint_id,
        connection_generation: selection.surface.connection_generation,
        target_kind: selection
            .surface
            .materialization_binding_id
            .map(|_| selection.surface.target_kind.to_string()),
        worktree_path: selection.surface.worktree_path.clone(),
    }
}

fn discovery_marker(snapshot: &NativeDiscoverySnapshot) -> Option<&str> {
    snapshot.sdk_versions.get("test-marker").map(String::as_str)
}

#[tokio::test]
async fn compute_inspection_preserves_authoring_scope_and_worktree_mapping() {
    let Some(pool) = test_pool().await else {
        return;
    };
    let surface = seed_surface(&pool).await;
    seed_discovery_binding(
        &pool,
        &surface,
        surface.compute_endpoint_id,
        surface.generation,
        "compute-inspection",
        "compute-inspection",
    )
    .await;
    let other_pool = seed_discovery_compute_pool(&pool, &surface, "other-pool").await;
    let other_endpoint = seed_discovery_endpoint(
        &pool,
        &surface,
        other_pool,
        surface.generation,
        "other-pool",
    )
    .await;
    let store = PgCoreControlStore::new(pool.clone());
    let runtime = RuntimePlaneState::default();
    for endpoint_id in [surface.compute_endpoint_id, other_endpoint] {
        runtime
            .endpoints
            .register(
                athena_runtime_plane::EndpointRegistration {
                    compute_endpoint_id: endpoint_id,
                    lab_id: surface.lab_id,
                    connection_generation:
                        athena_runtime_plane::ComputeEndpointConnectionGeneration::new(
                            surface.generation as u64,
                        )
                        .unwrap(),
                    workspace_ids: [surface.workspace_id].into_iter().collect(),
                },
                chrono::Utc::now(),
            )
            .unwrap();
    }
    let document = crate::session_attachments::list_session_daemons_for_user(
        &store,
        &runtime,
        surface.lab_id,
        surface.session_id,
        surface.user_id,
    )
    .await
    .unwrap();
    athena_core_control::validate_tool_inspection_document(
        "athena_compute",
        "daemons",
        &document["compute_endpoints"],
    )
    .unwrap();
    assert_eq!(
        document["authoring_compute_pool_id"],
        surface.compute_pool_id.to_string()
    );
    assert_eq!(document["compute_endpoints"].as_array().unwrap().len(), 1);
    let endpoint = &document["compute_endpoints"][0];
    assert_eq!(
        endpoint["compute_endpoint_id"],
        surface.compute_endpoint_id.to_string()
    );
    assert_eq!(
        endpoint["repository_mounts"][0]["local_path"],
        "/repos/projector"
    );
    let attachment = &endpoint["mounted_session_attachments"][0];
    assert_eq!(
        attachment["attachment_id"],
        surface.attachment_id.to_string()
    );
    assert_eq!(
        attachment["host_compute_endpoint_id"],
        surface.compute_endpoint_id.to_string()
    );
    assert_eq!(
        attachment["worktree_path"],
        "/worktrees/discovery-compute-inspection"
    );

    // The tool pages the eligible endpoints before loading their mounts and attachments.
    for (offset, limit, expected) in [(0, 1, 1), (1, 1, 0), (0, 0, 0)] {
        let (page, total) = crate::session_attachments::session_daemon_page_for_user(
            &store,
            &runtime,
            surface.lab_id,
            surface.session_id,
            surface.user_id,
            offset,
            Some(limit),
        )
        .await
        .unwrap();
        assert_eq!(total, 1);
        assert_eq!(page.compute_endpoints.len(), expected);
        assert_eq!(
            page.authoring_compute_pool_id,
            Some(surface.compute_pool_id)
        );
        if expected == 1 {
            assert_eq!(page.compute_endpoints[0], *endpoint);
        }
    }

    // Lab inspection retains both pools and connected authoring-only endpoints.
    let summary =
        crate::compute::compute_inspection_for_user(&store, surface.lab_id, surface.user_id)
            .await
            .unwrap();
    athena_core_control::validate_tool_inspection_document("athena_compute", "summary", &summary)
        .unwrap();
    assert_eq!(summary["pools"].as_array().unwrap().len(), 2);
    for pool in summary["pools"].as_array().unwrap() {
        assert_eq!(pool["endpoints"].as_array().unwrap().len(), 1);
        assert_eq!(pool["endpoints"][0]["status"], "live");
        assert!(pool["endpoints"][0]["limit"].is_null());
        assert_eq!(pool["endpoints"][0]["backends"], serde_json::json!([]));
    }
    pool.close().await;
}

#[tokio::test]
async fn projected_discovery_keeps_binding_a_after_current_placement_moves_to_b() {
    let Some(pool) = test_pool().await else {
        return;
    };
    let surface = seed_surface(&pool).await;
    let binding_a = seed_discovery_binding(
        &pool,
        &surface,
        surface.compute_endpoint_id,
        surface.generation,
        "binding-a",
        "binding-a",
    )
    .await;
    let selection = resolve_attachment_selection(
        &pool,
        surface.lab_id,
        surface.session_id,
        surface.user_id,
        surface.attachment_id,
    )
    .await
    .expect("resolve binding A selection")
    .expect("binding A selection");
    assert_eq!(
        selection.surface.materialization_binding_id,
        Some(binding_a)
    );
    let route = route_from_selection(&surface, &selection);

    let pool_b = seed_discovery_compute_pool(&pool, &surface, "binding-b").await;
    let generation_b = surface.generation + 1;
    let endpoint_b =
        seed_discovery_endpoint(&pool, &surface, pool_b, generation_b, "binding-b").await;
    let binding_b = seed_discovery_binding(
        &pool,
        &surface,
        endpoint_b,
        generation_b,
        "binding-b",
        "binding-b",
    )
    .await;
    set_session_authoring_pool(
        &pool,
        SetSessionAuthoringPool {
            lab_id: surface.lab_id,
            session_id: surface.session_id,
            user_id: surface.user_id,
            selected_compute_pool_id: Some(pool_b),
            expected_version: 1,
        },
    )
    .await
    .expect("move current placement policy to binding B");

    let current = list_session_attachment_discovery_projections(
        &pool,
        surface.lab_id,
        surface.session_id,
        surface.user_id,
        &[surface.attachment_id],
    )
    .await
    .expect("load current binding B projection");
    assert_eq!(current[0].materialization_binding_id, Some(binding_b));

    let store = PgCoreControlStore::new(pool.clone());
    let runtime = athena_runtime_plane_service::state::RuntimePlaneState::default();
    let pinned = crate::discovery::resolve_attachment_discovery_for_route_over(
        &store,
        &runtime,
        None,
        60,
        surface.lab_id,
        surface.session_id,
        surface.user_id,
        &route,
        crate::discovery::AttachmentDiscoveryReadPolicy::Projected,
        &tokio_util::sync::CancellationToken::new(),
    )
    .await
    .expect("resolve pinned binding A discovery");
    assert_eq!(
        pinned.origin,
        crate::discovery::AttachmentDiscoveryOrigin::LiveProjection
    );
    assert_eq!(discovery_marker(&pinned.snapshot), Some("binding-a"));
    assert_eq!(
        pinned.run_source.materialization_binding_id,
        Some(binding_a)
    );

    let unpinned = crate::discovery::resolve_attachment_discovery_for_context_over(
        &store,
        &runtime,
        None,
        60,
        surface.lab_id,
        surface.session_id,
        surface.user_id,
        surface.attachment_id,
        surface.authoring_context_id,
        crate::discovery::AttachmentDiscoveryReadPolicy::Projected,
        &tokio_util::sync::CancellationToken::new(),
    )
    .await
    .expect("resolve current binding B discovery");
    assert_eq!(discovery_marker(&unpinned.snapshot), Some("binding-b"));
}

#[tokio::test]
async fn hostless_projected_discovery_uses_published_after_a_binding_appears() {
    let Some(pool) = test_pool().await else {
        return;
    };
    let surface = seed_surface(&pool).await;
    let placed_pool = seed_discovery_compute_pool(&pool, &surface, "hostless-placed").await;
    set_session_authoring_pool(
        &pool,
        SetSessionAuthoringPool {
            lab_id: surface.lab_id,
            session_id: surface.session_id,
            user_id: surface.user_id,
            selected_compute_pool_id: Some(placed_pool),
            expected_version: 1,
        },
    )
    .await
    .expect("capture hostless placement policy");
    let hostless = resolve_attachment_run_source_for_context(
        &pool,
        surface.lab_id,
        surface.user_id,
        surface.attachment_id,
        surface.authoring_context_id,
    )
    .await
    .expect("resolve hostless source")
    .expect("hostless source");
    assert_eq!(hostless.materialization_binding_id, None);
    let route = athena_core_control::SessionAttachmentRoute {
        attachment_id: surface.attachment_id,
        workspace_id: surface.workspace_id,
        selection_version: hostless.selection_version,
        authoring_context_id: surface.authoring_context_id,
        repo_id: surface.repo_id.clone(),
        branch_name: hostless.branch_name.clone().expect("hostless branch"),
        published_head_sha: hostless.published_head_sha.clone(),
        materialization_binding_id: None,
        compute_endpoint_id: None,
        connection_generation: None,
        target_kind: None,
        worktree_path: None,
    };
    let published = marked_discovery_snapshot("published");
    let published_payload = published
        .to_storage_json()
        .expect("published discovery payload");
    sqlx::query!(
        "INSERT INTO published_snapshots \
             (id, lab_id, repo_id, commit_sha, manifest, discovery_payload, \
              sdk_versions, scan_errors, created_at) \
         VALUES ($1, $2, $3, $4, '{}'::jsonb, $5, '{}'::jsonb, '[]'::jsonb, now())",
        Uuid::new_v4(),
        surface.lab_id,
        surface.repo_id,
        surface.head_sha,
        published_payload,
    )
    .execute(&pool)
    .await
    .expect("seed published discovery fallback");

    let placed_generation = surface.generation + 1;
    let placed_endpoint = seed_discovery_endpoint(
        &pool,
        &surface,
        placed_pool,
        placed_generation,
        "hostless-placed",
    )
    .await;
    let placed_binding = seed_discovery_binding(
        &pool,
        &surface,
        placed_endpoint,
        placed_generation,
        "hostless-placed",
        "placed-live",
    )
    .await;
    let current = list_session_attachment_discovery_projections(
        &pool,
        surface.lab_id,
        surface.session_id,
        surface.user_id,
        &[surface.attachment_id],
    )
    .await
    .expect("load newly placed projection");
    assert_eq!(current[0].materialization_binding_id, Some(placed_binding));

    let store = PgCoreControlStore::new(pool.clone());
    let runtime = athena_runtime_plane_service::state::RuntimePlaneState::default();
    let pinned = crate::discovery::resolve_attachment_discovery_for_route_over(
        &store,
        &runtime,
        None,
        60,
        surface.lab_id,
        surface.session_id,
        surface.user_id,
        &route,
        crate::discovery::AttachmentDiscoveryReadPolicy::Projected,
        &tokio_util::sync::CancellationToken::new(),
    )
    .await
    .expect("resolve hostless pinned discovery");
    assert_eq!(
        pinned.origin,
        crate::discovery::AttachmentDiscoveryOrigin::PublishedSnapshot
    );
    assert_eq!(discovery_marker(&pinned.snapshot), Some("published"));
    assert_eq!(pinned.run_source.materialization_binding_id, None);

    let unpinned = crate::discovery::resolve_attachment_discovery_for_context_over(
        &store,
        &runtime,
        None,
        60,
        surface.lab_id,
        surface.session_id,
        surface.user_id,
        surface.attachment_id,
        surface.authoring_context_id,
        crate::discovery::AttachmentDiscoveryReadPolicy::Projected,
        &tokio_util::sync::CancellationToken::new(),
    )
    .await
    .expect("resolve newly placed discovery");
    assert_eq!(discovery_marker(&unpinned.snapshot), Some("placed-live"));
}

fn ensure_command(
    command_id: Uuid,
    generation: i64,
    materialization: MaterializationFence,
    head_sha: &str,
) -> EndpointCommand {
    let mut command = EndpointCommand {
        command_id: command_id.to_string(),
        target_connection_generation: u64::try_from(generation).expect("test generation"),
        deadline_unix_ms: u64::try_from(
            (Utc::now() + ChronoDuration::minutes(1)).timestamp_millis(),
        )
        .expect("test deadline"),
        payload_digest: Vec::new(),
        payload: Some(endpoint_command::Payload::EnsureMaterialization(
            EnsureMaterializationCommand {
                materialization: Some(materialization),
                commit_sha: head_sha.to_owned(),
                requested_path: None,
            },
        )),
    };
    command.payload_digest = endpoint_command_payload_digest(&command).to_vec();
    command
}

fn status_command(
    command_id: Uuid,
    generation: i64,
    materialization: MaterializationFence,
    expected_path: &str,
) -> EndpointCommand {
    let mut command = EndpointCommand {
        command_id: command_id.to_string(),
        target_connection_generation: u64::try_from(generation).expect("test generation"),
        deadline_unix_ms: u64::try_from(
            (Utc::now() + ChronoDuration::minutes(1)).timestamp_millis(),
        )
        .expect("test deadline"),
        payload_digest: Vec::new(),
        payload: Some(endpoint_command::Payload::GetMaterializationStatus(
            GetMaterializationStatusCommand {
                materialization: Some(materialization),
                expected_path: expected_path.to_owned(),
            },
        )),
    };
    command.payload_digest = endpoint_command_payload_digest(&command).to_vec();
    command
}

fn materialization_result(
    command_id: Uuid,
    result_id: Uuid,
    materialization: MaterializationFence,
    head_sha: &str,
    path: &str,
) -> CommandResult {
    CommandResult {
        fence: None,
        command_id: command_id.to_string(),
        result_id: result_id.to_string(),
        outcome: Some(command_result::Outcome::Materialization(
            MaterializationResult {
                materialization: Some(materialization),
                materialized_path: path.to_owned(),
                head_sha: Some(head_sha.to_owned()),
                is_dirty: false,
            },
        )),
    }
}

fn failure_result(command_id: Uuid, result_id: Uuid, code: &str) -> CommandResult {
    CommandResult {
        fence: None,
        command_id: command_id.to_string(),
        result_id: result_id.to_string(),
        outcome: Some(command_result::Outcome::Failure(Failure {
            code: code.to_owned(),
            message: "outcome unknown".to_string(),
            retryable: false,
            kind: FailureKind::FailedPrecondition as i32,
            certainty: FailureCertainty::Unknown as i32,
        })),
    }
}

async fn persist_completed_command(
    pool: &PgPool,
    endpoint_id: Uuid,
    generation: i64,
    command: &EndpointCommand,
    result: &CommandResult,
) {
    let command_id = Uuid::parse_str(&command.command_id).expect("command id");
    let result_id = Uuid::parse_str(&result.result_id).expect("result id");
    sqlx::query!(
        "INSERT INTO compute_endpoint_outbound_commands \
                 (id, compute_endpoint_id, target_connection_generation, payload_proto, \
                  payload_digest, expires_at, accepted_at, result_id, result_proto, \
                  completed_at) \
             VALUES ($1, $2, $3, $4, $5, now() + interval '1 minute', now(), \
                     $6, $7, now())",
        command_id,
        endpoint_id,
        generation,
        command.encode_to_vec(),
        &command.payload_digest,
        result_id,
        result.encode_to_vec()
    )
    .execute(pool)
    .await
    .expect("persist completed endpoint command");
}

async fn assert_projected(pool: &PgPool, surface: &Surface, binding_id: Uuid, claim_id: Uuid) {
    let binding: (Uuid, Uuid, Uuid, i64, String, bool) =
        athena_core_control_service::query_as_checked!(
            "SELECT binding.id, binding.authoring_context_id, \
                        binding.compute_endpoint_id, observation.connection_generation, \
                        observation.observed_head_sha, observation.observed_is_dirty \
                 FROM context_materialization_bindings binding \
                 JOIN context_materialization_observations observation \
                   ON observation.materialization_binding_id = binding.id \
                 WHERE binding.id = $1",
            binding_id
        )
        .fetch_one(pool)
        .await
        .expect("projected binding");
    assert_eq!(
        binding,
        (
            binding_id,
            surface.authoring_context_id,
            surface.compute_endpoint_id,
            surface.generation,
            surface.head_sha.clone(),
            false,
        )
    );
    let attachment_endpoint: Option<Uuid> = sqlx::query_scalar!(
        "SELECT preferred_compute_endpoint_id FROM session_attachments WHERE id = $1",
        surface.attachment_id
    )
    .fetch_one(pool)
    .await
    .expect("projected attachment preference");
    assert_eq!(attachment_endpoint, Some(surface.compute_endpoint_id));
    let claim_status: String = sqlx::query_scalar!(
        "SELECT status FROM session_attachment_mutation_claims WHERE id = $1",
        claim_id
    )
    .fetch_one(pool)
    .await
    .expect("projected claim status");
    assert_eq!(claim_status, "completed");
}

fn persistence_fence(surface: &Surface) -> MaterializationFence {
    MaterializationFence {
        workspace_id: surface.workspace_id.to_string(),
        authoring_context_id: surface.authoring_context_id.to_string(),
        context_materialization_binding_id: Uuid::new_v4().to_string(),
        branch_name: "main".to_owned(),
    }
}

fn persistence_ingress(surface: &Surface, command: &EndpointCommand) -> EndpointCommandIngress {
    EndpointCommandIngress {
        command_id: Uuid::parse_str(&command.command_id).expect("command id"),
        compute_endpoint_id: surface.compute_endpoint_id,
        target_connection_generation: ComputeEndpointConnectionGeneration::new(
            u64::try_from(surface.generation).expect("positive test generation"),
        )
        .expect("positive test generation"),
        command_proto: command.encode_to_vec(),
        persisted: None,
    }
}

#[tokio::test]
async fn malformed_worker_envelope_is_indeterminate() {
    let Some(pool) = test_pool().await else {
        return;
    };
    let ingress = EndpointCommandIngress {
        command_id: Uuid::new_v4(),
        compute_endpoint_id: Uuid::new_v4(),
        target_connection_generation: ComputeEndpointConnectionGeneration::new(1)
            .expect("positive generation"),
        command_proto: vec![0xff],
        persisted: None,
    };

    assert!(matches!(
        persist_one_command(&pool, &ingress).await,
        EndpointCommandPersistenceAck::Indeterminate { .. }
    ));
}

#[tokio::test]
async fn persistence_serializes_matching_commands_across_replicas() {
    let Some(pool) = test_pool().await else {
        return;
    };
    let surface = seed_surface(&pool).await;
    let command = ensure_command(
        Uuid::new_v4(),
        surface.generation,
        persistence_fence(&surface),
        &surface.head_sha,
    );
    let first = persistence_ingress(&surface, &command);
    let second = persistence_ingress(&surface, &command);

    let (first_outcome, second_outcome) = tokio::join!(
        persist_one_command(&pool, &first),
        persist_one_command(&pool, &second)
    );

    assert_eq!(first_outcome, EndpointCommandPersistenceAck::Persisted);
    assert_eq!(second_outcome, EndpointCommandPersistenceAck::Persisted);
    let persisted: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*) AS \"count!\" FROM compute_endpoint_outbound_commands WHERE id = $1",
        first.command_id,
    )
    .fetch_one(&pool)
    .await
    .expect("count persisted command");
    assert_eq!(persisted, 1);
}

#[tokio::test]
async fn local_admission_failure_does_not_claim_a_preexisting_id_is_absent() {
    let Some(pool) = test_pool().await else {
        return;
    };
    let surface = seed_surface(&pool).await;
    let generation = ComputeEndpointConnectionGeneration::new(
        u64::try_from(surface.generation).expect("positive generation"),
    )
    .expect("positive generation");
    let command = ensure_command(
        Uuid::new_v4(),
        surface.generation,
        persistence_fence(&surface),
        &surface.head_sha,
    );
    let ingress = persistence_ingress(&surface, &command);
    assert_eq!(
        persist_one_command(&pool, &ingress).await,
        EndpointCommandPersistenceAck::Persisted
    );

    let runtime = RuntimePlaneState::default();
    let (closed_tx, closed_rx) = tokio::sync::mpsc::channel(1);
    drop(closed_rx);
    *runtime
        .endpoint_command_ingress
        .lock()
        .expect("endpoint ingress lock") = Some(closed_tx);
    let failure = endpoint_command_round_trip(
        &runtime,
        &new_response_waiters(),
        surface.compute_endpoint_id,
        generation,
        command,
        Duration::from_millis(100),
        None,
    )
    .await
    .expect_err("closed local ingress cannot inspect global command state");
    assert!(matches!(
        failure,
        EndpointCommandRoundTripFailure::Indeterminate(_)
    ));
    let persisted: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*) AS \"count!\" FROM compute_endpoint_outbound_commands WHERE id = $1",
        ingress.command_id,
    )
    .fetch_one(&pool)
    .await
    .expect("count preexisting command");
    assert_eq!(persisted, 1);
}

#[tokio::test]
async fn persistence_conflict_is_indeterminate_across_replicas() {
    let Some(pool) = test_pool().await else {
        return;
    };
    let surface = seed_surface(&pool).await;
    let command_id = Uuid::new_v4();
    let first_command = ensure_command(
        command_id,
        surface.generation,
        persistence_fence(&surface),
        &surface.head_sha,
    );
    let second_command = ensure_command(
        command_id,
        surface.generation,
        persistence_fence(&surface),
        &"b".repeat(40),
    );
    let first = persistence_ingress(&surface, &first_command);
    let second = persistence_ingress(&surface, &second_command);

    let (first_outcome, second_outcome) = tokio::join!(
        persist_one_command(&pool, &first),
        persist_one_command(&pool, &second)
    );

    assert!(matches!(
        (&first_outcome, &second_outcome),
        (
            EndpointCommandPersistenceAck::Persisted,
            EndpointCommandPersistenceAck::Indeterminate { .. }
        ) | (
            EndpointCommandPersistenceAck::Indeterminate { .. },
            EndpointCommandPersistenceAck::Persisted
        )
    ));
    let persisted: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*) AS \"count!\" FROM compute_endpoint_outbound_commands WHERE id = $1",
        command_id,
    )
    .fetch_one(&pool)
    .await
    .expect("count conflicted command");
    assert_eq!(persisted, 1);
}

#[tokio::test]
async fn matching_expired_duplicate_remains_definitely_persisted() {
    let Some(pool) = test_pool().await else {
        return;
    };
    let surface = seed_surface(&pool).await;
    let mut command = ensure_command(
        Uuid::new_v4(),
        surface.generation,
        persistence_fence(&surface),
        &surface.head_sha,
    );
    command.deadline_unix_ms =
        u64::try_from((Utc::now() - ChronoDuration::seconds(1)).timestamp_millis())
            .expect("past test deadline");
    command.payload_digest = endpoint_command_payload_digest(&command).to_vec();
    let ingress = persistence_ingress(&surface, &command);
    sqlx::query!(
        "INSERT INTO compute_endpoint_outbound_commands \
             (id, compute_endpoint_id, target_connection_generation, payload_proto, \
              payload_digest, expires_at) \
         VALUES ($1, $2, $3, $4, $5, now() - interval '1 second')",
        ingress.command_id,
        ingress.compute_endpoint_id,
        surface.generation,
        &ingress.command_proto,
        &command.payload_digest,
    )
    .execute(&pool)
    .await
    .expect("seed expired persisted command");

    assert_eq!(
        persist_one_command(&pool, &ingress).await,
        EndpointCommandPersistenceAck::Persisted
    );
}

#[tokio::test]
async fn expired_absent_command_is_definitely_not_persisted() {
    let Some(pool) = test_pool().await else {
        return;
    };
    let surface = seed_surface(&pool).await;
    let mut command = ensure_command(
        Uuid::new_v4(),
        surface.generation,
        persistence_fence(&surface),
        &surface.head_sha,
    );
    command.deadline_unix_ms =
        u64::try_from((Utc::now() - ChronoDuration::seconds(1)).timestamp_millis())
            .expect("past test deadline");
    command.payload_digest = endpoint_command_payload_digest(&command).to_vec();
    let ingress = persistence_ingress(&surface, &command);

    assert!(matches!(
        persist_one_command(&pool, &ingress).await,
        EndpointCommandPersistenceAck::NotPersisted { .. }
    ));
    let persisted: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*) AS \"count!\" FROM compute_endpoint_outbound_commands WHERE id = $1",
        ingress.command_id,
    )
    .fetch_one(&pool)
    .await
    .expect("count expired command");
    assert_eq!(persisted, 0);
}

#[tokio::test]
async fn vanished_generation_is_definitely_not_persisted() {
    let Some(pool) = test_pool().await else {
        return;
    };
    let surface = seed_surface(&pool).await;
    let command = ensure_command(
        Uuid::new_v4(),
        surface.generation,
        persistence_fence(&surface),
        &surface.head_sha,
    );
    let ingress = persistence_ingress(&surface, &command);
    sqlx::query!(
        "UPDATE compute_endpoints \
         SET status = 'disconnected', connection_owner_id = NULL, \
             connection_generation = NULL, connection_lease_expires_at = NULL \
         WHERE id = $1",
        surface.compute_endpoint_id,
    )
    .execute(&pool)
    .await
    .expect("disconnect generation before persistence");

    assert!(matches!(
        persist_one_command(&pool, &ingress).await,
        EndpointCommandPersistenceAck::NotPersisted { .. }
    ));
    let persisted: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*) AS \"count!\" FROM compute_endpoint_outbound_commands WHERE id = $1",
        ingress.command_id,
    )
    .fetch_one(&pool)
    .await
    .expect("count rejected command");
    assert_eq!(persisted, 0);
}

#[tokio::test]
async fn authority_query_failure_after_absence_remains_indeterminate() {
    let (Some(pool), Some(timeout_pool)) = (test_pool().await, timeout_test_pool().await) else {
        return;
    };
    let surface = seed_surface(&pool).await;
    let command = ensure_command(
        Uuid::new_v4(),
        surface.generation,
        persistence_fence(&surface),
        &surface.head_sha,
    );
    let ingress = persistence_ingress(&surface, &command);
    let mut blocker = pool.begin().await.expect("authority blocker transaction");
    sqlx::query!("LOCK TABLE compute_endpoints IN EXCLUSIVE MODE")
        .execute(&mut *blocker)
        .await
        .expect("block generation authority query while allowing plain reads");

    assert!(matches!(
        persist_one_command(&timeout_pool, &ingress).await,
        EndpointCommandPersistenceAck::Indeterminate { .. }
    ));
    blocker.rollback().await.expect("release authority blocker");
    let persisted: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*) AS \"count!\" FROM compute_endpoint_outbound_commands WHERE id = $1",
        ingress.command_id,
    )
    .fetch_one(&pool)
    .await
    .expect("count authority-rejected command");
    assert_eq!(persisted, 0);
}

#[tokio::test]
async fn insert_query_failure_before_commit_remains_indeterminate() {
    let (Some(pool), Some(timeout_pool)) = (test_pool().await, timeout_test_pool().await) else {
        return;
    };
    let surface = seed_surface(&pool).await;
    let command = ensure_command(
        Uuid::new_v4(),
        surface.generation,
        persistence_fence(&surface),
        &surface.head_sha,
    );
    let ingress = persistence_ingress(&surface, &command);
    let mut blocker = pool.begin().await.expect("insert blocker transaction");
    sqlx::query!("LOCK TABLE compute_endpoint_outbound_commands IN SHARE MODE")
        .execute(&mut *blocker)
        .await
        .expect("block row inserts while allowing the absence lookup");

    assert!(matches!(
        persist_one_command(&timeout_pool, &ingress).await,
        EndpointCommandPersistenceAck::Indeterminate { .. }
    ));
    blocker.rollback().await.expect("release insert blocker");
    let persisted: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*) AS \"count!\" FROM compute_endpoint_outbound_commands WHERE id = $1",
        ingress.command_id,
    )
    .fetch_one(&pool)
    .await
    .expect("count insert-failed command");
    assert_eq!(persisted, 0);
}

async fn retarget_materialization_checkout(
    pool: &PgPool,
    surface: &mut Surface,
    command_id: Uuid,
    claim: athena_core_control_service::store::session_attachment_mutations::AttachmentMutationClaim,
) {
    use athena_core_control_service::store::session_attachment_mutations::require_mutation_checkout_tx;
    let previous_generation = surface.generation;
    surface.generation += 1;
    sqlx::query!(
        "UPDATE compute_endpoints SET connection_generation = $2 WHERE id = $1",
        surface.compute_endpoint_id,
        surface.generation,
    )
    .execute(pool)
    .await
    .expect("advance endpoint generation");
    let mut tx = pool.begin().await.expect("retarget transaction");
    athena_core_control_service::store::session_attachments::retarget_live_materialization_intents_tx(
        &mut tx,
        Uuid::new_v4(),
        surface.compute_endpoint_id,
        previous_generation,
        surface.generation,
    )
    .await
    .expect("unrelated command leaves the reservation alone");
    require_mutation_checkout_tx(
        &mut tx,
        claim,
        surface.compute_endpoint_id,
        previous_generation,
        None,
    )
    .await
    .expect("unrelated command must not advance this checkout fence");
    athena_core_control_service::store::session_attachments::retarget_live_materialization_intents_tx(
        &mut tx,
        command_id,
        surface.compute_endpoint_id,
        previous_generation,
        surface.generation,
    )
    .await
    .expect("retarget materialization intent");
    assert!(require_mutation_checkout_tx(
        &mut tx,
        claim,
        surface.compute_endpoint_id,
        previous_generation,
        None,
    )
    .await
    .is_err());
    require_mutation_checkout_tx(
        &mut tx,
        claim,
        surface.compute_endpoint_id,
        surface.generation,
        None,
    )
    .await
    .expect("recovered command retains its checkout reservation");
    tx.commit().await.expect("commit retarget");
}

#[tokio::test]
async fn retargeted_initialization_generation_projects_without_a_local_waiter() {
    let Some(pool) = test_pool().await else {
        return;
    };
    let mut surface = seed_surface(&pool).await;
    let scope = athena_core_control::authoring_placement::AuthoringPlacementScope::new(
        Some(surface.compute_pool_id),
        1,
    )
    .expect("test scope");
    let claim = claim_visible_attachment_selection_mutation(
        &pool,
        authorization(),
        surface.lab_id,
        surface.session_id,
        surface.user_id,
        surface.attachment_id,
        surface.authoring_context_id,
        1,
        "attachment_initialization",
        ChronoDuration::minutes(2),
    )
    .await
    .expect("claim initialization");
    let command_id = crate::endpoint_transport::endpoint_command_id(
        surface.compute_endpoint_id,
        &format!(
            "session-attachment-initialize:{}:{}",
            claim.id, claim.claim_token
        ),
    );
    let plan = prepare_attachment_initialization(
        &pool,
        command_id,
        claim,
        surface.lab_id,
        surface.workspace_id,
        1,
        scope,
        surface.compute_endpoint_id,
        surface.generation,
        "/repos/projector",
        "origin",
        "main",
        &surface.head_sha,
        ChronoDuration::minutes(2),
    )
    .await
    .expect("prepare initialization intent");
    retarget_materialization_checkout(&pool, &mut surface, command_id, claim).await;
    let fence = MaterializationFence {
        workspace_id: surface.workspace_id.to_string(),
        authoring_context_id: surface.authoring_context_id.to_string(),
        context_materialization_binding_id: plan.id.to_string(),
        branch_name: "main".to_owned(),
    };
    let command = ensure_command(
        command_id,
        surface.generation,
        fence.clone(),
        &surface.head_sha,
    );
    let result = materialization_result(
        command_id,
        Uuid::new_v4(),
        fence,
        &surface.head_sha,
        "/worktrees/projected-initialization",
    );
    persist_completed_command(
        &pool,
        surface.compute_endpoint_id,
        surface.generation,
        &command,
        &result,
    )
    .await;

    assert_eq!(
        project_completed_materializations(&pool, Some(&[Uuid::new_v4()]), &Default::default())
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        project_completed_materializations(&pool, Some(&[command_id]), &Default::default())
            .await
            .unwrap(),
        1
    );
    assert!(!project_completed_materialization(&pool, command_id)
        .await
        .unwrap());
    assert_projected(&pool, &surface, plan.id, plan.claim.id).await;
    let status: String = sqlx::query_scalar!(
        "SELECT status FROM session_attachment_initialization_intents WHERE id = $1",
        plan.id
    )
    .fetch_one(&pool)
    .await
    .expect("initialization intent status");
    assert_eq!(status, "succeeded");
}

#[tokio::test]
async fn ambiguous_initialization_ensure_results_retain_the_intent_and_claim() {
    let Some(pool) = test_pool().await else {
        return;
    };
    for code in [
        Some("request_timeout"),
        Some(athena_proto::transport::COMMAND_OUTCOME_AMBIGUOUS_CODE),
        Some(""),
        None,
    ] {
        let surface = seed_surface(&pool).await;
        let scope = athena_core_control::authoring_placement::AuthoringPlacementScope::new(
            Some(surface.compute_pool_id),
            1,
        )
        .expect("test scope");
        let claim = claim_visible_attachment_selection_mutation(
            &pool,
            authorization(),
            surface.lab_id,
            surface.session_id,
            surface.user_id,
            surface.attachment_id,
            surface.authoring_context_id,
            1,
            "attachment_initialization",
            ChronoDuration::minutes(2),
        )
        .await
        .expect("claim initialization");
        let command_id = crate::endpoint_transport::endpoint_command_id(
            surface.compute_endpoint_id,
            &format!(
                "session-attachment-initialize:{}:{}",
                claim.id, claim.claim_token
            ),
        );
        let plan = prepare_attachment_initialization(
            &pool,
            command_id,
            claim,
            surface.lab_id,
            surface.workspace_id,
            1,
            scope,
            surface.compute_endpoint_id,
            surface.generation,
            "/repos/projector",
            "origin",
            "main",
            &surface.head_sha,
            ChronoDuration::minutes(2),
        )
        .await
        .expect("prepare initialization intent");
        let fence = MaterializationFence {
            workspace_id: surface.workspace_id.to_string(),
            authoring_context_id: surface.authoring_context_id.to_string(),
            context_materialization_binding_id: plan.id.to_string(),
            branch_name: "main".to_owned(),
        };
        let command = ensure_command(command_id, surface.generation, fence, &surface.head_sha);
        let result = code.map_or_else(
            || CommandResult {
                fence: None,
                command_id: command_id.to_string(),
                result_id: Uuid::new_v4().to_string(),
                outcome: None,
            },
            |code| failure_result(command_id, Uuid::new_v4(), code),
        );
        persist_completed_command(
            &pool,
            surface.compute_endpoint_id,
            surface.generation,
            &command,
            &result,
        )
        .await;

        // Malformed results may be rejected at protocol decoding, before
        // exact validation. Either rejection must retain the intent and claim.
        project_completed_materialization(&pool, command_id)
            .await
            .expect_err("ambiguous initialization must not project");
        let intent_status: String = sqlx::query_scalar!(
            "SELECT status FROM session_attachment_initialization_intents WHERE id = $1",
            plan.id
        )
        .fetch_one(&pool)
        .await
        .expect("retained initialization intent");
        let claim_status: String = sqlx::query_scalar!(
            "SELECT status FROM session_attachment_mutation_claims WHERE id = $1",
            plan.claim.id
        )
        .fetch_one(&pool)
        .await
        .expect("retained initialization claim");
        assert_eq!(intent_status, "dispatching");
        assert_eq!(claim_status, "active");
    }
}

#[tokio::test]
async fn failed_initialization_settlement_persists_the_outcome_for_joiners() {
    let Some(pool) = test_pool().await else {
        return;
    };
    for background in [false, true] {
        let surface = seed_surface(&pool).await;
        let scope = athena_core_control::authoring_placement::AuthoringPlacementScope::new(
            Some(surface.compute_pool_id),
            1,
        )
        .expect("test scope");
        let claim = claim_visible_attachment_selection_mutation(
            &pool,
            authorization(),
            surface.lab_id,
            surface.session_id,
            surface.user_id,
            surface.attachment_id,
            surface.authoring_context_id,
            1,
            "attachment_initialization",
            ChronoDuration::minutes(2),
        )
        .await
        .expect("claim initialization");
        let command_id = crate::endpoint_transport::endpoint_command_id(
            surface.compute_endpoint_id,
            &format!(
                "session-attachment-initialize:{}:{}",
                claim.id, claim.claim_token
            ),
        );
        let plan = prepare_attachment_initialization(
            &pool,
            command_id,
            claim,
            surface.lab_id,
            surface.workspace_id,
            1,
            scope,
            surface.compute_endpoint_id,
            surface.generation,
            "/repos/projector",
            "origin",
            "main",
            &surface.head_sha,
            ChronoDuration::minutes(2),
        )
        .await
        .expect("prepare initialization intent");
        let fence = MaterializationFence {
            workspace_id: surface.workspace_id.to_string(),
            authoring_context_id: surface.authoring_context_id.to_string(),
            context_materialization_binding_id: plan.id.to_string(),
            branch_name: "main".to_owned(),
        };
        let command = ensure_command(command_id, surface.generation, fence, &surface.head_sha);
        let mut result = failure_result(command_id, Uuid::new_v4(), "checkout_prepare_failed");
        if let Some(command_result::Outcome::Failure(failure)) = result.outcome.as_mut() {
            failure.certainty = FailureCertainty::Known as i32;
            failure.message = "Git seed could not be fetched".into();
        }
        let store = PgCoreControlStore::new(pool.clone());
        let app = crate::session_api::SessionApplication::new(
            store,
            RuntimePlaneState::default(),
            crate::runtime::RuntimeWorkerGateway::new(None, std::time::Duration::from_secs(5)),
            None,
            Default::default(),
            new_response_waiters(),
            "settlement-tests".into(),
            20,
        );
        let mut waiters = Vec::new();
        for _ in 0..2 {
            let app = app.clone();
            let caller = crate::run_api::RunCaller::Human {
                user_id: surface.user_id,
            };
            let command = crate::session_api::PrepareSessionCommand {
                session_id: surface.session_id,
                target: crate::session_api::SessionPreparationTarget::Repo {
                    attachment_id: surface.attachment_id,
                    expected_selection_version: 1,
                },
            };
            waiters.push(tokio::spawn(async move {
                app.prepare_session(&caller, command).await
            }));
        }
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        assert!(waiters.iter().all(|waiter| !waiter.is_finished()));
        persist_completed_command(
            &pool,
            surface.compute_endpoint_id,
            surface.generation,
            &command,
            &result,
        )
        .await;

        // Recovery has no foreground preparation wrapper to record the result.
        if background {
            project_completed_materialization(&pool, command_id)
                .await
                .unwrap_err();
        } else {
            crate::session_attachments::settlement::settle_initialization(&pool, &plan, result)
                .await
                .unwrap_err();
        }
        let mut tx = pool.begin().await.unwrap();
        assert!(!athena_core_control_service::store::session_attachment_mutations::attachment_mutation_in_progress_tx(
            &mut tx, surface.attachment_id,
        ).await.unwrap());
        let failure = athena_core_control_service::store::session_attachments::attachment_preparation_failure_tx(
            &mut tx, surface.attachment_id, surface.user_id, 1,
        ).await.unwrap().expect("released claim must have a durable failure");
        assert_eq!(failure.code, "checkout_prepare_failed");
        tx.commit().await.unwrap();
        for waiter in waiters {
            let error = tokio::time::timeout(std::time::Duration::from_secs(5), waiter)
                .await
                .unwrap()
                .unwrap()
                .unwrap_err();
            assert_eq!(error.failure, failure);
        }
        let intent_status: String = sqlx::query_scalar!(
            "SELECT status FROM session_attachment_initialization_intents WHERE id = $1",
            plan.id
        )
        .fetch_one(&pool)
        .await
        .expect("retained initialization intent");
        let claim_status: String = sqlx::query_scalar!(
            "SELECT status FROM session_attachment_mutation_claims WHERE id = $1",
            plan.claim.id
        )
        .fetch_one(&pool)
        .await
        .expect("retained initialization claim");
        assert_eq!(intent_status, "failed");
        assert_eq!(claim_status, "failed");
    }
}

#[tokio::test]
async fn completed_explicit_placement_projects_without_a_process_local_waiter() {
    assert_explicit_placement_projection(false).await;
}

#[tokio::test]
async fn retargeted_explicit_placement_projects_without_a_process_local_waiter() {
    assert_explicit_placement_projection(true).await;
}

async fn assert_explicit_placement_projection(retarget: bool) {
    let Some(pool) = test_pool().await else {
        return;
    };
    let mut surface = seed_surface(&pool).await;
    let scope = athena_core_control::authoring_placement::AuthoringPlacementScope::new(
        Some(surface.compute_pool_id),
        1,
    )
    .expect("test scope");
    let claim = claim_visible_attachment_selection_mutation(
        &pool,
        authorization(),
        surface.lab_id,
        surface.session_id,
        surface.user_id,
        surface.attachment_id,
        surface.authoring_context_id,
        1,
        "attachment_placement",
        ChronoDuration::minutes(2),
    )
    .await
    .expect("claim placement");
    let command_id = Uuid::new_v4();
    let plan = prepare_attachment_placement(
        &pool,
        command_id,
        claim,
        surface.compute_endpoint_id,
        surface.generation,
        AttachmentPlacementPolicy::PublishedHead,
        ChronoDuration::minutes(2),
        Some(1),
        Some(scope),
    )
    .await
    .expect("prepare placement intent");
    if retarget {
        retarget_materialization_checkout(&pool, &mut surface, command_id, claim).await;
    }
    let fence = MaterializationFence {
        workspace_id: surface.workspace_id.to_string(),
        authoring_context_id: surface.authoring_context_id.to_string(),
        context_materialization_binding_id: plan.intent_id.to_string(),
        branch_name: "main".to_owned(),
    };
    let command = ensure_command(
        command_id,
        surface.generation,
        fence.clone(),
        &surface.head_sha,
    );
    let result = materialization_result(
        command_id,
        Uuid::new_v4(),
        fence,
        &surface.head_sha,
        "/worktrees/projected-placement",
    );
    persist_completed_command(
        &pool,
        surface.compute_endpoint_id,
        surface.generation,
        &command,
        &result,
    )
    .await;

    assert!(project_completed_materialization(&pool, command_id)
        .await
        .unwrap());
    assert!(!project_completed_materialization(&pool, command_id)
        .await
        .unwrap());
    assert_projected(&pool, &surface, plan.intent_id, plan.claim.id).await;
    let status: (String, Option<Uuid>) = athena_core_control_service::query_as_checked!(
        "SELECT status, target_materialization_binding_id \
                 FROM session_attachment_placement_intents WHERE id = $1",
        plan.intent_id
    )
    .fetch_one(&pool)
    .await
    .expect("placement intent status");
    assert_eq!(status, ("succeeded".to_owned(), Some(plan.intent_id)));
}

#[tokio::test]
async fn ambiguous_placement_ensure_results_retain_the_intent_and_claim() {
    let Some(pool) = test_pool().await else {
        return;
    };
    for code in [
        Some("request_timeout"),
        Some(athena_proto::transport::COMMAND_OUTCOME_AMBIGUOUS_CODE),
        Some(""),
        None,
    ] {
        let surface = seed_surface(&pool).await;
        let scope = athena_core_control::authoring_placement::AuthoringPlacementScope::new(
            Some(surface.compute_pool_id),
            1,
        )
        .expect("test scope");
        let claim = claim_visible_attachment_selection_mutation(
            &pool,
            authorization(),
            surface.lab_id,
            surface.session_id,
            surface.user_id,
            surface.attachment_id,
            surface.authoring_context_id,
            1,
            "attachment_placement",
            ChronoDuration::minutes(2),
        )
        .await
        .expect("claim placement");
        let command_id = Uuid::new_v4();
        let plan = prepare_attachment_placement(
            &pool,
            command_id,
            claim,
            surface.compute_endpoint_id,
            surface.generation,
            AttachmentPlacementPolicy::PublishedHead,
            ChronoDuration::minutes(2),
            Some(1),
            Some(scope),
        )
        .await
        .expect("prepare placement intent");
        let fence = MaterializationFence {
            workspace_id: surface.workspace_id.to_string(),
            authoring_context_id: surface.authoring_context_id.to_string(),
            context_materialization_binding_id: plan.intent_id.to_string(),
            branch_name: "main".to_owned(),
        };
        let command = ensure_command(command_id, surface.generation, fence, &surface.head_sha);
        let result = code.map_or_else(
            || CommandResult {
                fence: None,
                command_id: command_id.to_string(),
                result_id: Uuid::new_v4().to_string(),
                outcome: None,
            },
            |code| failure_result(command_id, Uuid::new_v4(), code),
        );
        persist_completed_command(
            &pool,
            surface.compute_endpoint_id,
            surface.generation,
            &command,
            &result,
        )
        .await;

        // Malformed results may be rejected at protocol decoding, before
        // exact validation. Either rejection must retain the intent and claim.
        project_completed_materialization(&pool, command_id)
            .await
            .expect_err("ambiguous placement must not project");
        let intent_status: (String, Option<Uuid>) = athena_core_control_service::query_as_checked!(
            "SELECT status, target_materialization_binding_id \
                 FROM session_attachment_placement_intents WHERE id = $1",
            plan.intent_id
        )
        .fetch_one(&pool)
        .await
        .expect("retained placement intent");
        let claim_status: String = sqlx::query_scalar!(
            "SELECT status FROM session_attachment_mutation_claims WHERE id = $1",
            plan.claim.id
        )
        .fetch_one(&pool)
        .await
        .expect("retained placement claim");
        assert_eq!(intent_status, ("dispatching".to_owned(), None));
        assert_eq!(claim_status, "active");
    }
}

#[tokio::test]
async fn completed_repository_root_reuse_projects_the_exact_pinned_path() {
    let Some(pool) = test_pool().await else {
        return;
    };
    let surface = seed_surface(&pool).await;
    let binding_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO context_materialization_bindings \
                 (id, authoring_context_id, compute_endpoint_id, workspace_id, \
                  binding_kind, binding_state, materialized_path) \
             VALUES ($1, $2, $3, $4, 'repository_root', 'active', '/repos/projector')",
        binding_id,
        surface.authoring_context_id,
        surface.compute_endpoint_id,
        surface.workspace_id,
    )
    .execute(&pool)
    .await
    .expect("seed exact repository-root binding");
    sqlx::query!(
        "INSERT INTO context_materialization_observations \
                 (materialization_binding_id, authoring_context_id, connection_generation, \
                  observed_head_sha, observed_is_dirty, last_seen_at) \
             VALUES ($1, $2, $3, $4, false, now())",
        binding_id,
        surface.authoring_context_id,
        surface.generation,
        &surface.head_sha,
    )
    .execute(&pool)
    .await
    .expect("seed exact repository-root observation");
    let scope = athena_core_control::authoring_placement::AuthoringPlacementScope::new(
        Some(surface.compute_pool_id),
        1,
    )
    .expect("test scope");
    let claim = claim_visible_attachment_selection_mutation(
        &pool,
        authorization(),
        surface.lab_id,
        surface.session_id,
        surface.user_id,
        surface.attachment_id,
        surface.authoring_context_id,
        1,
        "attachment_placement",
        ChronoDuration::minutes(2),
    )
    .await
    .expect("claim repository-root reuse");
    let command_id = Uuid::new_v4();
    let plan = prepare_attachment_placement(
        &pool,
        command_id,
        claim,
        surface.compute_endpoint_id,
        surface.generation,
        AttachmentPlacementPolicy::ReuseExisting,
        ChronoDuration::minutes(2),
        Some(1),
        Some(scope),
    )
    .await
    .expect("prepare repository-root reuse");
    assert_eq!(plan.target_kind, "repository_root");
    assert_eq!(plan.target_materialization_binding_id, Some(binding_id));
    assert_eq!(
        plan.target_materialized_path.as_deref(),
        Some("/repos/projector")
    );
    let fence = MaterializationFence {
        workspace_id: surface.workspace_id.to_string(),
        authoring_context_id: surface.authoring_context_id.to_string(),
        context_materialization_binding_id: binding_id.to_string(),
        branch_name: "main".to_owned(),
    };
    let command = status_command(
        command_id,
        surface.generation,
        fence.clone(),
        "/repos/projector",
    );
    let result = materialization_result(
        command_id,
        Uuid::new_v4(),
        fence,
        &surface.head_sha,
        "/repos/projector",
    );
    persist_completed_command(
        &pool,
        surface.compute_endpoint_id,
        surface.generation,
        &command,
        &result,
    )
    .await;

    assert!(project_completed_materialization(&pool, command_id)
        .await
        .unwrap());
    assert!(!project_completed_materialization(&pool, command_id)
        .await
        .unwrap());
    assert_projected(&pool, &surface, binding_id, plan.claim.id).await;
    let status: (String, Option<Uuid>) = athena_core_control_service::query_as_checked!(
        "SELECT status, target_materialization_binding_id \
             FROM session_attachment_placement_intents WHERE id = $1",
        plan.intent_id
    )
    .fetch_one(&pool)
    .await
    .expect("repository-root placement intent status");
    assert_eq!(status, ("succeeded".to_owned(), Some(binding_id)));
}

async fn prepare_attachment_initialization(
    pool: &sqlx::PgPool,
    command_id: Uuid,
    claim: athena_core_control_service::store::session_attachment_mutations::AttachmentMutationClaim,
    lab_id: Uuid,
    workspace_id: Uuid,
    selection_version: i32,
    authoring_placement_scope: athena_core_control::authoring_placement::AuthoringPlacementScope,
    target_compute_endpoint_id: Uuid,
    target_connection_generation: i64,
    target_repository_mount_path: &str,
    target_repository_remote_name: &str,
    branch_name: &str,
    head_sha: &str,
    lease_duration: chrono::Duration,
) -> Result<
    athena_core_control_service::store::session_attachments::AttachmentInitializationPlan,
    athena_core_control_service::store::StoreError,
> {
    let mut tx = pool.begin().await?;
    let plan = athena_core_control_service::store::session_attachments::prepare_attachment_initialization_tx(&mut tx, command_id, claim, lab_id, workspace_id, selection_version, authoring_placement_scope, target_compute_endpoint_id, target_connection_generation, target_repository_mount_path, target_repository_remote_name, branch_name, head_sha, lease_duration).await?;
    tx.commit().await?;
    Ok(plan)
}

async fn prepare_attachment_placement(
    pool: &sqlx::PgPool,
    operation_id: Uuid,
    claim: athena_core_control_service::store::session_attachment_mutations::AttachmentMutationClaim,
    target_compute_endpoint_id: Uuid,
    target_connection_generation: i64,
    policy: athena_core_control_service::store::session_attachments::AttachmentPlacementPolicy,
    lease_duration: chrono::Duration,
    expected_selection_version: Option<i32>,
    expected_authoring_placement_scope: Option<
        athena_core_control::authoring_placement::AuthoringPlacementScope,
    >,
) -> Result<
    athena_core_control_service::store::session_attachments::AttachmentPlacementPlan,
    athena_core_control_service::store::StoreError,
> {
    let mut tx = pool.begin().await?;
    let plan =
        athena_core_control_service::store::session_attachments::prepare_attachment_placement_tx(
            &mut tx,
            operation_id,
            claim,
            target_compute_endpoint_id,
            target_connection_generation,
            policy,
            lease_duration,
            expected_selection_version,
            expected_authoring_placement_scope,
            None,
        )
        .await?;
    tx.commit().await?;
    Ok(plan)
}

#[tokio::test]
async fn attachment_intent_and_exact_command_share_commit_and_settlement() {
    use crate::endpoint_command_journal as journal;
    use crate::session_attachments::settlement;
    use athena_core_control_service::store::session_attachments as attachments;
    let Some(pool) = test_pool().await else {
        return;
    };
    for initialize in [true, false] {
        let surface = seed_surface(&pool).await;
        let claim = claim_visible_attachment_selection_mutation(
            &pool,
            authorization(),
            surface.lab_id,
            surface.session_id,
            surface.user_id,
            surface.attachment_id,
            surface.authoring_context_id,
            1,
            if initialize {
                "attachment_initialization"
            } else {
                "attachment_placement"
            },
            ChronoDuration::minutes(2),
        )
        .await
        .unwrap();
        let command_id = Uuid::new_v4();
        // Crash before commit, deterministic enqueue rejection, then a successful commit.
        for phase in 0..3 {
            let mut tx = pool.begin().await.unwrap();
            journal::lock_enqueue_tx(&mut tx, command_id).await.unwrap();
            let scope = athena_core_control::authoring_placement::AuthoringPlacementScope::new(
                Some(surface.compute_pool_id),
                1,
            )
            .unwrap();
            let initialization = if initialize {
                Some(
                    attachments::prepare_attachment_initialization_tx(
                        &mut tx,
                        command_id,
                        claim,
                        surface.lab_id,
                        surface.workspace_id,
                        1,
                        scope,
                        surface.compute_endpoint_id,
                        surface.generation,
                        "/repos/projector",
                        "origin",
                        "main",
                        &surface.head_sha,
                        ChronoDuration::minutes(2),
                    )
                    .await
                    .unwrap(),
                )
            } else {
                None
            };
            let placement = if !initialize {
                Some(
                    attachments::prepare_attachment_placement_tx(
                        &mut tx,
                        command_id,
                        claim,
                        surface.compute_endpoint_id,
                        surface.generation,
                        attachments::AttachmentPlacementPolicy::PublishedHead,
                        ChronoDuration::minutes(2),
                        Some(1),
                        Some(scope),
                        None,
                    )
                    .await
                    .unwrap(),
                )
            } else {
                None
            };
            let binding_id = initialization
                .as_ref()
                .map(|plan| plan.id)
                .or_else(|| {
                    placement.as_ref().map(|plan| {
                        plan.target_materialization_binding_id
                            .unwrap_or(plan.intent_id)
                    })
                })
                .unwrap();
            let fence = MaterializationFence {
                workspace_id: surface.workspace_id.to_string(),
                authoring_context_id: surface.authoring_context_id.to_string(),
                context_materialization_binding_id: binding_id.to_string(),
                branch_name: "main".into(),
            };
            let mut command = ensure_command(
                command_id,
                surface.generation,
                fence.clone(),
                &surface.head_sha,
            );
            if phase == 1 {
                command.deadline_unix_ms = 1;
            }
            if phase == 0 {
                journal::enqueue_tx(
                    &mut tx,
                    &journal::ingress(surface.compute_endpoint_id, &command).unwrap(),
                )
                .await
                .unwrap();
                assert!(!attachment_command_visible(&pool, command_id).await);
                tx.rollback().await.unwrap();
            } else if phase == 1 {
                let error =
                    settlement::commit_command_intent(tx, surface.compute_endpoint_id, &command)
                        .await
                        .unwrap_err();
                assert_eq!(
                    error.failure.certainty,
                    athena_core_control::FailureCertainty::Known
                );
            } else {
                settlement::commit_command_intent(tx, surface.compute_endpoint_id, &command)
                    .await
                    .unwrap();
                assert!(attachment_command_visible(&pool, command_id).await);
                let stored = sqlx::query_scalar!(
                    "SELECT payload_proto FROM compute_endpoint_outbound_commands WHERE id = $1",
                    command_id
                )
                .fetch_one(&pool)
                .await
                .unwrap();
                assert_eq!(stored, command.encode_to_vec());
                let result = materialization_result(
                    command_id,
                    Uuid::new_v4(),
                    fence,
                    &surface.head_sha,
                    "/worktrees/atomic-settlement",
                );
                let process_id = sqlx::query_scalar!(
                    "SELECT connection_owner_id FROM compute_endpoints WHERE id = $1",
                    surface.compute_endpoint_id
                )
                .fetch_one(&pool)
                .await
                .unwrap()
                .unwrap();
                let identity = crate::endpoint_transport::EndpointSessionIdentity {
                    compute_endpoint_id: surface.compute_endpoint_id,
                    compute_pool_id: surface.compute_pool_id,
                    connection_generation: surface.generation as u64,
                    transport_session_id: Uuid::new_v4(),
                    role: athena_proto::runtime::endpoint::v1::EndpointRole::Sync,
                    cancellation: tokio_util::sync::CancellationToken::new(),
                    credential_expires_unix_ms: u64::MAX,
                    capabilities: Vec::new(),
                    worker_limit: None,
                    backends: Vec::new(),
                    telemetry: serde_json::json!({}),
                };
                assert_eq!(
                    journal::persist_command_result(&pool, process_id, &identity, result.clone())
                        .await
                        .unwrap(),
                    athena_proto::runtime::endpoint::v1::DurableAckDisposition::Applied
                );
                assert_eq!(
                    journal::persist_command_result(&pool, process_id, &identity, result.clone())
                        .await
                        .unwrap(),
                    athena_proto::runtime::endpoint::v1::DurableAckDisposition::AlreadyApplied
                );
                let mut conflict = result.clone();
                conflict.result_id = Uuid::new_v4().to_string();
                assert_eq!(
                    journal::persist_command_result(&pool, process_id, &identity, conflict)
                        .await
                        .unwrap_err()
                        .code(),
                    tonic::Code::DataLoss
                );
                if let Some(plan) = &initialization {
                    let (foreground, recovery) = tokio::join!(
                        settlement::settle_initialization(&pool, plan, result.clone()),
                        settlement::project_completed_materialization(&pool, command_id),
                    );
                    assert_eq!(foreground.unwrap(), binding_id);
                    recovery.unwrap();
                    assert_eq!(
                        settlement::settle_initialization(&pool, plan, result)
                            .await
                            .unwrap(),
                        binding_id
                    );
                } else {
                    let plan = placement.as_ref().unwrap();
                    let (foreground, recovery) = tokio::join!(
                        settlement::settle_placement(&pool, plan, Some(result.clone())),
                        settlement::project_completed_materialization(&pool, command_id),
                    );
                    assert_eq!(foreground.unwrap().binding_id, binding_id);
                    recovery.unwrap();
                    assert_eq!(
                        settlement::settle_placement(&pool, plan, Some(result))
                            .await
                            .unwrap()
                            .binding_id,
                        binding_id
                    );
                }
                assert_projected(&pool, &surface, binding_id, claim.id).await;
                continue;
            }
            assert!(!attachment_command_visible(&pool, command_id).await);
            let initialization =
                attachments::load_attachment_initialization_plan(&pool, command_id)
                    .await
                    .unwrap();
            let placement =
                attachments::load_attachment_placement_plan_for_projection(&pool, command_id, true)
                    .await
                    .unwrap();
            assert!(
                initialization.is_none() && placement.is_none(),
                "rolled-back enqueue left an intent"
            );
        }
    }
}

async fn attachment_command_visible(pool: &PgPool, command_id: Uuid) -> bool {
    sqlx::query_scalar!("SELECT EXISTS (SELECT 1 FROM compute_endpoint_outbound_commands WHERE id = $1) AS \"exists!\"", command_id)
        .fetch_one(pool).await.unwrap()
}

#[tokio::test]
async fn automatic_preparation_preserves_checkout_continuity_before_unrelated_binding() {
    use crate::endpoint_transport::take_local_response_waiter;
    use athena_proto::runtime::endpoint::v1::ManagedWorktreeFoundResult;
    let Some(pool) = test_pool().await else {
        return;
    };
    for (found, dirty, live_source, explicit) in [
        (true, true, false, false),
        (false, true, false, false),
        (false, false, false, false),
        (false, true, true, false),
        (true, true, true, false),
        (true, true, false, true),
        (false, true, false, true),
    ] {
        let surface = seed_surface(&pool).await;
        let source = seed_discovery_binding(
            &pool,
            &surface,
            surface.compute_endpoint_id,
            surface.generation,
            "source",
            "source",
        )
        .await;
        let destination_pool = if live_source {
            let pool_id = seed_discovery_compute_pool(&pool, &surface, "destination").await;
            set_session_authoring_pool(
                &pool,
                SetSessionAuthoringPool {
                    lab_id: surface.lab_id,
                    session_id: surface.session_id,
                    user_id: surface.user_id,
                    selected_compute_pool_id: Some(pool_id),
                    expected_version: 1,
                },
            )
            .await
            .unwrap();
            pool_id
        } else {
            surface.compute_pool_id
        };
        let unrelated = seed_discovery_endpoint(
            &pool,
            &surface,
            destination_pool,
            surface.generation,
            "unrelated",
        )
        .await;
        let unrelated_binding = seed_discovery_binding(
            &pool,
            &surface,
            unrelated,
            surface.generation,
            "unrelated",
            "unrelated",
        )
        .await;
        let successor = seed_discovery_endpoint(
            &pool,
            &surface,
            destination_pool,
            surface.generation,
            "successor",
        )
        .await;
        if !explicit {
            sqlx::query!("UPDATE compute_endpoints target SET machine_id = source.machine_id FROM compute_endpoints source WHERE source.id = $1 AND target.id = $2", surface.compute_endpoint_id, successor)
            .execute(&pool).await.unwrap();
            sqlx::query!("UPDATE compute_endpoint_repository_mounts target SET local_path = source.local_path FROM compute_endpoint_repository_mounts source WHERE source.compute_endpoint_id = $1 AND target.compute_endpoint_id = $2 AND source.workspace_id = $3 AND target.workspace_id = $3", surface.compute_endpoint_id, successor, surface.workspace_id)
            .execute(&pool).await.unwrap();
        }
        sqlx::query!(
            "UPDATE session_attachments SET preferred_compute_endpoint_id = $2 WHERE id = $1",
            surface.attachment_id,
            surface.compute_endpoint_id
        )
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query!("UPDATE context_materialization_observations SET observed_is_dirty = $2, observation_confidence = 'exact' WHERE materialization_binding_id = $1", source, dirty)
            .execute(&pool).await.unwrap();
        if !live_source {
            sqlx::query!("UPDATE compute_endpoints SET status = 'disconnected', connection_owner_id = NULL, connection_lease_expires_at = NULL WHERE id = $1", surface.compute_endpoint_id)
            .execute(&pool).await.unwrap();
        }
        let runtime = RuntimePlaneState::default();
        let generation = athena_runtime_plane::ComputeEndpointConnectionGeneration::new(
            surface.generation as u64,
        )
        .unwrap();
        let endpoints = if live_source {
            vec![surface.compute_endpoint_id, unrelated, successor]
        } else {
            vec![unrelated, successor]
        };
        for endpoint in endpoints {
            runtime
                .endpoints
                .register(
                    athena_runtime_plane::EndpointRegistration {
                        compute_endpoint_id: endpoint,
                        lab_id: surface.lab_id,
                        connection_generation: generation,
                        workspace_ids: [surface.workspace_id].into_iter().collect(),
                    },
                    Utc::now(),
                )
                .unwrap();
        }
        let store = PgCoreControlStore::new(pool.clone());
        let waiters = new_response_waiters();
        let (sender, mut receiver) = tokio::sync::mpsc::channel(8);
        *runtime.endpoint_command_ingress.lock().unwrap() = Some(sender);
        let prepare = async {
            if explicit {
                let selection = resolve_attachment_selection(
                    &pool,
                    surface.lab_id,
                    surface.session_id,
                    surface.user_id,
                    surface.attachment_id,
                )
                .await
                .unwrap()
                .unwrap();
                let route = route_from_selection(&surface, &selection);
                let input = serde_json::json!({"attachment_id": surface.attachment_id, "compute_endpoint_id": successor, "strategy": "adopt"});
                let meta = athena_core_control::validate_and_classify_session_tool(
                    "athena_place_session_attachment",
                    &input,
                )
                .unwrap();
                crate::session_attachments::execute_session_repo_tool_for_user(
                    &store,
                    &runtime,
                    &waiters,
                    surface.lab_id,
                    surface.session_id,
                    surface.user_id,
                    None,
                    "athena_place_session_attachment",
                    input,
                    &meta,
                    Some(route),
                    vec![],
                    &tokio_util::sync::CancellationToken::new(),
                )
                .await
                .map(axum::Json)
            } else {
                crate::session_attachments::prepare_session_attachment_for_user(
                    &store,
                    &runtime,
                    &waiters,
                    surface.lab_id,
                    surface.session_id,
                    surface.user_id,
                    surface.attachment_id,
                )
                .await
            }
        };
        let daemon = async {
            // B already has a binding. The first command must still ask C
            // about A's exact checkout, even though A's dirty bytes cannot port.
            for index in 0..if found || live_source { 2 } else { 1 } {
                let ingress = receiver.recv().await.unwrap();
                assert_eq!(
                    ingress.compute_endpoint_id,
                    if index == 1 && !found {
                        surface.compute_endpoint_id
                    } else {
                        successor
                    }
                );
                let command = EndpointCommand::decode(ingress.command_proto.as_slice()).unwrap();
                let response = match command.payload.unwrap() {
                    endpoint_command::Payload::FindManagedWorktree(probe) => {
                        assert_eq!(index, 0);
                        assert!(!probe.branch_name.is_empty());
                        CommandResult {
                            command_id: ingress.command_id.to_string(),
                            result_id: Uuid::new_v4().to_string(),
                            fence: None,
                            outcome: Some(command_result::Outcome::ManagedWorktreeFound(
                                ManagedWorktreeFoundResult {
                                    worktree_path: found
                                        .then(|| "/worktrees/git-discovered-checkout".to_owned()),
                                },
                            )),
                        }
                    }
                    endpoint_command::Payload::GetMaterializationStatus(status) => {
                        assert!(live_source && !found && index == 1);
                        assert_eq!(
                            status
                                .materialization
                                .as_ref()
                                .unwrap()
                                .context_materialization_binding_id,
                            source.to_string()
                        );
                        // A changed from dirty to clean while outside the selected pool.
                        // Refresh must establish portable proof before choosing B.
                        materialization_result(
                            ingress.command_id,
                            Uuid::new_v4(),
                            status.materialization.unwrap(),
                            &surface.head_sha,
                            "/worktrees/discovery-source",
                        )
                    }
                    endpoint_command::Payload::AdoptManagedWorktree(adopt) => {
                        assert_eq!(index, 1);
                        assert_eq!(adopt.worktree_path, "/worktrees/git-discovered-checkout");
                        let mut result = materialization_result(
                            ingress.command_id,
                            Uuid::new_v4(),
                            adopt.materialization.unwrap(),
                            &surface.head_sha,
                            "/worktrees/git-discovered-checkout",
                        );
                        if let Some(command_result::Outcome::Materialization(ref mut observation)) =
                            result.outcome
                        {
                            observation.is_dirty = dirty;
                        }
                        result
                    }
                    payload => panic!("unexpected preparation command: {payload:?}"),
                };
                let ack = persist_one_command(&pool, &ingress).await;
                assert_eq!(ack, EndpointCommandPersistenceAck::Persisted);
                ingress.persisted.unwrap().send(ack).unwrap();
                take_local_response_waiter(
                    &runtime,
                    &waiters,
                    ingress.compute_endpoint_id,
                    &generation,
                    ingress.command_id,
                )
                .unwrap()
                .send(response)
                .unwrap();
            }
        };
        let (result, ()) = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            tokio::join!(prepare, daemon)
        })
        .await
        .unwrap_or_else(|error| {
            panic!("found={found}, dirty={dirty}, live={live_source}: {error}")
        });
        runtime.shutdown.cancel();
        let preference = sqlx::query_scalar!(
            "SELECT preferred_compute_endpoint_id FROM session_attachments WHERE id = $1",
            surface.attachment_id
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        if found {
            let _ = result.unwrap();
            assert_eq!(preference, Some(successor));
            assert_eq!(
                sqlx::query_scalar!(
                    "SELECT binding_state FROM context_materialization_bindings WHERE id = $1",
                    source
                )
                .fetch_one(&pool)
                .await
                .unwrap(),
                if explicit { "active" } else { "released" }
            );
        } else if dirty && !live_source {
            let error = result.unwrap_err();
            assert_eq!(
                error.failure.certainty,
                athena_core_control::FailureCertainty::Known
            );
            assert_eq!(preference, Some(surface.compute_endpoint_id));
        } else {
            let _ = result.unwrap();
            assert_eq!(preference, Some(unrelated));
        }
        assert_eq!(
            sqlx::query_scalar!(
                "SELECT binding_state FROM context_materialization_bindings WHERE id = $1",
                unrelated_binding
            )
            .fetch_one(&pool)
            .await
            .unwrap(),
            "active"
        );
        let commands = sqlx::query_scalar!("SELECT count(*) FROM compute_endpoint_outbound_commands WHERE compute_endpoint_id = $1", unrelated)
            .fetch_one(&pool).await.unwrap();
        assert_eq!(
            commands,
            Some(0),
            "B cannot bypass the preferred checkout probe"
        );
    }
}
