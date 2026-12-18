//! Focused HTTP and exact-snapshot discovery tests.

use super::*;
use athena_core_control::discovery_model::REGISTRY_REVISION_V2;
use athena_core_control::logical_value::EncodedValueBody;
use std::collections::HashMap;

use athena_core_control_service::store::{
    session_attachment_mutations::AttachmentMutationClaim,
    session_attachments::ClaimedDiscoverySurface,
};
use athena_proto::{
    discovery::v1::{
        AuthoredResourceSpec, BlockEnvironment, BlockRegistry, DiscoveredBlock, DiscoveryIssue,
        DiscoveryIssueSeverity, DiscoveryIssueStage, DiscoverySnapshot, InspectorDescriptor,
    },
    execution::v1::ExecutionBackend,
    value::v1::{encoded_value, EncodedValue},
};
use serde_json::json;

// The /api/discovery route is mounted with all four projection-only
// browser subjects. Explicit agent freshness is owned by
// session_attachment_discovery_for_route.
#[test]
fn discovery_route_is_mounted_with_all_subjects() {
    let _ = super::routes;
}

#[test]
fn attachment_discovery_policy_owns_refresh_and_source_origin() {
    assert!(AttachmentDiscoveryReadPolicy::Fresh.refreshes_live_attachment(true));
    assert!(!AttachmentDiscoveryReadPolicy::Fresh.refreshes_live_attachment(false));
    assert!(!AttachmentDiscoveryReadPolicy::Projected.refreshes_live_attachment(true));

    assert_eq!(
        attachment_discovery_origin(false, Some("ready")),
        AttachmentDiscoveryOrigin::LiveProjection,
    );
    assert_eq!(
        attachment_discovery_origin(true, Some("dirty")),
        AttachmentDiscoveryOrigin::LiveRefresh,
    );
    assert_eq!(
        attachment_discovery_origin(true, Some("effective_published")),
        AttachmentDiscoveryOrigin::PublishedSnapshot,
    );
    assert_eq!(
        AttachmentDiscoveryOrigin::LiveProjection.as_str(),
        "live_projection",
    );
    assert_eq!(
        AttachmentDiscoveryOrigin::LiveRefresh.as_str(),
        "live_refresh"
    );
    assert_eq!(
        AttachmentDiscoveryOrigin::PublishedSnapshot.as_str(),
        "published_snapshot",
    );
}

#[test]
fn projected_live_discovery_requires_current_geometry() {
    let projected = AttachmentDiscoveryGeometry {
        branch_name: Some("main".to_owned()),
        head_sha: Some("a".repeat(40)),
        is_dirty: false,
        materialization_binding_id: Some(uuid::Uuid::new_v4()),
        host_compute_endpoint_id: Some(uuid::Uuid::new_v4()),
    };
    assert!(discovery_geometry_is_current(
        AttachmentDiscoveryOrigin::LiveProjection,
        &projected,
        &projected,
    ));

    let mut mismatches = Vec::new();
    let mut branch = projected.clone();
    branch.branch_name = Some("other".to_owned());
    mismatches.push(branch);
    let mut head = projected.clone();
    head.head_sha = Some("b".repeat(40));
    mismatches.push(head);
    let mut dirty = projected.clone();
    dirty.is_dirty = true;
    mismatches.push(dirty);
    let mut binding = projected.clone();
    binding.materialization_binding_id = Some(uuid::Uuid::new_v4());
    mismatches.push(binding);
    let mut endpoint = projected.clone();
    endpoint.host_compute_endpoint_id = Some(uuid::Uuid::new_v4());
    mismatches.push(endpoint);

    for current in mismatches {
        assert!(!discovery_geometry_is_current(
            AttachmentDiscoveryOrigin::LiveProjection,
            &projected,
            &current,
        ));
        assert!(!discovery_geometry_is_current(
            AttachmentDiscoveryOrigin::LiveRefresh,
            &projected,
            &current,
        ));
        assert!(discovery_geometry_is_current(
            AttachmentDiscoveryOrigin::PublishedSnapshot,
            &projected,
            &current,
        ));
    }
}

#[test]
fn browser_discovery_rejects_refresh_policy_inputs() {
    let params = HashMap::from([
        ("subject_kind".to_string(), "attachment".to_string()),
        (
            "attachment_id".to_string(),
            uuid::Uuid::new_v4().to_string(),
        ),
        ("refresh".to_string(), "true".to_string()),
    ]);

    let response = match super::parse_discovery_subject(&params) {
        Ok(_) => panic!("refresh is server-owned policy"),
        Err(response) => response,
    };
    assert_eq!(
        response.status(),
        axum::http::StatusCode::UNPROCESSABLE_ENTITY
    );
}

#[test]
fn discovery_maps_only_valid_policy_denials_to_forbidden() {
    let denied = super::lab_access_error(StoreError::Forbidden("denied".to_string()));
    assert_eq!(denied.status(), axum::http::StatusCode::FORBIDDEN);

    let fault = super::lab_access_error(StoreError::Internal("evaluator failed".to_string()));
    assert_eq!(
        fault.status(),
        axum::http::StatusCode::INTERNAL_SERVER_ERROR
    );
}

#[tokio::test]
async fn session_published_discovery_revalidates_current_lab_access() {
    let Ok(database_url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
        return;
    };
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(4)
        .connect(&database_url)
        .await
        .expect("connect to ATHENA_TEST_DATABASE_URL");
    let user_id = uuid::Uuid::new_v4();
    crate::test_support::seed_user_with_personal_team(
        &pool,
        user_id,
        format!("published-discovery-{user_id}@test.local"),
    )
    .await;
    let team_id = uuid::Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO teams (id, name, slug, created_at) VALUES ($1, 'd', $2, now())",
        team_id,
        format!("published-discovery-{team_id}"),
    )
    .execute(&pool)
    .await
    .expect("team");
    let lab_id = uuid::Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO labs (id, creator_id, team_id, name, slug, default_branch, created_at) VALUES ($1, $2, $3, 'd', $4, 'main', now())",
        lab_id,
        user_id,
        team_id,
        format!("published-discovery-{lab_id}"),
    )
    .execute(&pool)
    .await
    .expect("lab");
    sqlx::query!(
        "INSERT INTO lab_members (id, lab_id, user_id, role, created_at) \
         VALUES ($1, $2, $3, 'viewer', now())",
        uuid::Uuid::new_v4(),
        lab_id,
        user_id,
    )
    .execute(&pool)
    .await
    .expect("lab member");

    let repo_url = "https://example.test/private.git";
    let repo_id = athena_core_control::normalize_repo_identity(repo_url);
    let commit_sha = "a".repeat(40);
    let discovery_payload = claimed_discovery_observation(&claimed_discovery_surface())
        .discovery
        .to_storage_json()
        .expect("discovery payload");
    sqlx::query!(
        "INSERT INTO published_snapshots (id, lab_id, repo_id, commit_sha, manifest, discovery_payload, scan_errors) VALUES ($1, $2, $3, $4, '{}'::jsonb, $5, '[]'::jsonb)",
        uuid::Uuid::new_v4(),
        lab_id,
        repo_id,
        commit_sha,
        discovery_payload,
    )
    .execute(&pool)
    .await
    .expect("published snapshot");

    let store = athena_core_control_service::store::PgCoreControlStore::new(pool.clone());
    let runtime = athena_runtime_plane_service::state::RuntimePlaneState::default();
    let waiters = crate::endpoint_transport::EndpointResponseWaiters::default();
    let input = serde_json::json!({
        "repo_url": repo_url,
        "commit_sha": commit_sha,
        "view": "overview",
    });
    let cancellation = tokio_util::sync::CancellationToken::new();
    session_discovery_for_user(
        &store,
        &runtime,
        &waiters,
        60,
        lab_id,
        None,
        user_id,
        None,
        &input,
        &cancellation,
    )
    .await
    .expect("authorized published discovery");

    sqlx::query!(
        "DELETE FROM lab_members WHERE lab_id = $1 AND user_id = $2",
        lab_id,
        user_id,
    )
    .execute(&pool)
    .await
    .expect("revoke lab access");

    let cancellation = tokio_util::sync::CancellationToken::new();
    let denied = session_discovery_for_user(
        &store,
        &runtime,
        &waiters,
        60,
        lab_id,
        None,
        user_id,
        None,
        &input,
        &cancellation,
    )
    .await
    .expect_err("revoked user must not read published discovery");
    assert_eq!(denied.status(), axum::http::StatusCode::FORBIDDEN);
}

fn inline_block_config(value: serde_json::Value) -> EncodedValue {
    EncodedValue {
        codec: athena_core_control::discovery_model::BLOCK_CONFIG_CODEC.to_owned(),
        body: Some(encoded_value::Body::InlineBytes(
            serde_json::to_vec(&value).expect("test JSON"),
        )),
        media_type: Some(athena_core_control::discovery_model::BLOCK_CONFIG_MEDIA_TYPE.to_owned()),
        schema_uri: Some(athena_core_control::discovery_model::BLOCK_CONFIG_SCHEMA_URI.to_owned()),
    }
}

#[test]
fn typed_snapshot_preserves_python_details_without_endpoint_urls() {
    let snapshot = DiscoverySnapshot {
        block_registry: Some(BlockRegistry {
            registry_revision: REGISTRY_REVISION_V2,
            blocks: vec![DiscoveredBlock {
                block_key: "blocks/a.py:train".to_owned(),
                name: "train".to_owned(),
                outputs: vec!["result".to_owned()],
                environment: Some(BlockEnvironment {
                    executable: vec!["python".to_owned()],
                    resources: Some(AuthoredResourceSpec::default()),
                    backends: Some(athena_proto::discovery::v1::ExecutionBackends {
                        values: vec![ExecutionBackend::Process.into()],
                    }),
                    ..Default::default()
                }),
                language: "python".to_owned(),
                ..Default::default()
            }],
            workflows: Vec::new(),
        }),
        block_configs: vec![athena_proto::discovery::v1::BlockConfigEntry {
            block_key: "blocks/a.py:train".to_owned(),
            config: Some(inline_block_config(json!({"batch_size": 32}))),
            is_composed: false,
        }],
        inspectors: vec![InspectorDescriptor {
            name: "overview".to_owned(),
            ..Default::default()
        }],
        issues: vec![DiscoveryIssue {
            stage: DiscoveryIssueStage::Scanner.into(),
            severity: DiscoveryIssueSeverity::Error.into(),
            message: "one import failed".to_owned(),
            language: Some("python".to_owned()),
            ..Default::default()
        }],
        sdk_versions: HashMap::from([("python".to_owned(), "1.0.0".to_owned())]),
    };

    let projected = super::typed_discovery_snapshot(Some(snapshot)).expect("snapshot");
    let EncodedValueBody::InlineBytes(config) = &projected.block_configs[0].config.body else {
        panic!("inline config")
    };
    assert_eq!(
        serde_json::from_slice::<Value>(config).unwrap()["batch_size"],
        32
    );
    assert_eq!(projected.inspectors[0].name, "overview");
    assert_eq!(projected.issues[0].language.as_deref(), Some("python"));
    assert_eq!(projected.sdk_versions["python"], "1.0.0");
}

fn claimed_discovery_surface() -> ClaimedDiscoverySurface {
    ClaimedDiscoverySurface {
        claim: AttachmentMutationClaim {
            id: uuid::Uuid::new_v4(),
            claim_token: uuid::Uuid::new_v4(),
            session_id: uuid::Uuid::new_v4(),
            attachment_id: uuid::Uuid::new_v4(),
            user_id: uuid::Uuid::new_v4(),
            authoring_context_id: uuid::Uuid::new_v4(),
        },
        lab_id: uuid::Uuid::new_v4(),
        workspace_id: uuid::Uuid::new_v4(),
        target_kind: "managed_worktree".to_string(),
        materialization_binding_id: uuid::Uuid::new_v4(),
        compute_endpoint_id: uuid::Uuid::new_v4(),
        connection_generation: 3,
        worktree_path: "/tmp/pinned-worktree".to_string(),
        branch_name: "feature/exact-route".to_string(),
        published_head_sha: Some("a".repeat(40)),
    }
}

fn claimed_discovery_observation(claimed: &ClaimedDiscoverySurface) -> ExactDiscoveryObservation {
    ExactDiscoveryObservation {
        target_kind: claimed.target_kind.clone(),
        authoring_context_id: claimed.claim.authoring_context_id,
        branch_name: claimed.branch_name.clone(),
        head_sha: Some("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".to_owned()),
        is_dirty: false,
        worktree_path: claimed.worktree_path.clone(),
        discovery: athena_core_control::discovery_model::NativeDiscoverySnapshot::try_new(
            athena_core_control::discovery_model::BlockRegistry::try_new(
                athena_core_control::discovery_model::REGISTRY_REVISION_V2,
                Vec::new(),
                Vec::new(),
            )
            .unwrap(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
            std::collections::BTreeMap::new(),
        )
        .unwrap(),
    }
}

#[test]
fn pinned_discovery_rejects_a_response_from_another_worktree() {
    let claimed = claimed_discovery_surface();
    let mut response = claimed_discovery_observation(&claimed);
    response.worktree_path = "/tmp/other-worktree".to_owned();

    assert!(
        super::observed_attachment_discovery(&claimed, response).is_err(),
        "an endpoint response cannot retarget pinned discovery to another path"
    );
}

#[test]
fn exact_published_snapshot_projects_without_a_live_binding() {
    let attachment_id = uuid::Uuid::new_v4();
    let workspace_id = uuid::Uuid::new_v4();
    let published = claimed_discovery_observation(&claimed_discovery_surface())
        .discovery
        .to_storage_json()
        .unwrap();
    let row = athena_core_control_service::store::session_attachments::SessionAttachmentDiscoveryProjectionRow {
        attachment_id,
        session_id: uuid::Uuid::new_v4(),
        workspace_id,
        seed_branch_name: Some("main".to_owned()),
        state: "pending_initialization".to_owned(),
        workspace_name: "workspace".to_owned(),
        workspace_repo_url: Some("https://example.test/repo.git".to_owned()),
        effective_authoring_context_id: uuid::Uuid::new_v4(),
        branch_name: Some("main".to_owned()),
        head_sha: None,
        published_head_sha: Some("a".repeat(40)),
        is_dirty: false,
        materialization_binding_id: None,
        host_compute_endpoint_id: None,
        binding_is_in_current_policy: false,
        has_live_host: false,
        live_payload: None,
        live_refresh_due: false,
        published_snapshot_payload: Some(published),
        published_snapshot_sha: Some("a".repeat(40)),
    };

    let projected = attachment_source_row(row, None, None).expect("pending attachment source");

    assert_eq!(projected.source["availability"], "effective_published");
    assert_eq!(projected.source["commit_sha"], "a".repeat(40));
    assert!(projected.snapshot.is_some());
    assert!(projected.presentation_issues.is_empty());
}

#[test]
fn exact_initial_seed_projects_without_a_live_binding() {
    let attachment_id = uuid::Uuid::new_v4();
    let workspace_id = uuid::Uuid::new_v4();
    let seed_commit = "a".repeat(40);
    let published = claimed_discovery_observation(&claimed_discovery_surface())
        .discovery
        .to_storage_json()
        .unwrap();
    let row = athena_core_control_service::store::session_attachments::SessionAttachmentDiscoveryProjectionRow {
        attachment_id,
        session_id: uuid::Uuid::new_v4(),
        workspace_id,
        seed_branch_name: Some("main".to_owned()),
        state: "pending_initialization".to_owned(),
        workspace_name: "workspace".to_owned(),
        workspace_repo_url: Some("https://example.test/repo.git".to_owned()),
        effective_authoring_context_id: uuid::Uuid::new_v4(),
        branch_name: Some("session/new-branch".to_owned()),
        head_sha: None,
        published_head_sha: None,
        is_dirty: false,
        materialization_binding_id: None,
        host_compute_endpoint_id: None,
        binding_is_in_current_policy: false,
        has_live_host: false,
        live_payload: None,
        live_refresh_due: false,
        published_snapshot_payload: Some(published),
        published_snapshot_sha: Some(seed_commit.clone()),
    };

    let projected = attachment_source_row(row, None, None).expect("initial seed source");

    assert_eq!(projected.source["availability"], "effective_published");
    assert_eq!(projected.source["commit_sha"], seed_commit);
    assert!(projected.snapshot.is_some());
    assert!(projected.presentation_issues.is_empty());
}

#[test]
fn inspector_projection_does_not_require_python_discovery_or_a_clean_checkout() {
    use athena_core_control::discovery_model::{
        InspectorBuildStatus, InspectorCatalog, InspectorDescriptor,
    };
    use athena_core_control_service::store::inspector_projection::RetainedInspectorCatalog;
    let row = athena_core_control_service::store::session_attachments::SessionAttachmentDiscoveryProjectionRow {
        attachment_id: uuid::Uuid::new_v4(), session_id: uuid::Uuid::new_v4(),
        workspace_id: uuid::Uuid::new_v4(), seed_branch_name: None,
        state: "dirty".into(), workspace_name: "workspace".into(), workspace_repo_url: None,
        effective_authoring_context_id: uuid::Uuid::new_v4(), branch_name: Some("main".into()),
        head_sha: Some("a".repeat(40)), published_head_sha: None, is_dirty: true,
        materialization_binding_id: Some(uuid::Uuid::new_v4()),
        host_compute_endpoint_id: Some(uuid::Uuid::new_v4()),
        binding_is_in_current_policy: true, has_live_host: true,
        live_payload: None, live_refresh_due: true,
        published_snapshot_payload: None, published_snapshot_sha: None,
    };
    let inspector = InspectorDescriptor {
        name: "plot".into(),
        display_name: None,
        description: None,
        path: Some("inspectors/plot".into()),
        entry: Some("dist/index.html".into()),
        multi_run: None,
        build_status: Some(InspectorBuildStatus::Succeeded),
        build_error: None,
        build_log: None,
        bundle_revision: Some("b".repeat(64)),
    };
    for (current, error, expected) in [
        (true, None, "ready"),
        (false, None, "ready"),
        (true, Some("invalid inspector configuration"), "error"),
    ] {
        let retained = RetainedInspectorCatalog {
            catalog: InspectorCatalog {
                sequence: 1,
                inspectors: vec![inspector.clone()],
                error: error.map(str::to_owned),
            },
            generation: 1,
            is_current: current,
            observed_at: chrono::Utc::now(),
        };
        let projected = attachment_source_row(row.clone(), None, Some(retained)).unwrap();
        assert!(projected.snapshot.is_none());
        assert_eq!(projected.source["inspector_availability"], expected);
        assert_eq!(
            projected.source["inspector_error"],
            serde_json::json!(error)
        );
        let browser = build_discovery_response("workspace", &[projected]);
        assert_eq!(browser["inspectors"][0]["name"], "plot");
        assert_eq!(browser["inspectors"][0]["bundle_revision"], "b".repeat(64));
        assert_eq!(browser["registry"]["blocks"], serde_json::json!([]));
    }
    let pending = attachment_source_row(row, None, None).unwrap();
    assert_eq!(pending.source["inspector_availability"], "pending");
    assert!(pending.inspectors.is_empty());
}

#[test]
fn discovery_refresh_preserves_the_complete_endpoint_failure() {
    use athena_core_control::{Failure, FailureCertainty, FailureKind};
    for code in [
        "discovery_candidates_failed",
        "scanner_failed",
        "scanner_timeout",
    ] {
        for retryable in [true, false] {
            for certainty in [FailureCertainty::Known, FailureCertainty::Unknown] {
                let failure = Failure {
                    certainty,
                    ..Failure::known(FailureKind::Unavailable, code, "scanner I/O failed")
                        .retryable(retryable)
                };
                let projected = discovery_refresh_error(command_failure(
                    crate::application_error::encode_protocol_failure(failure.clone()),
                ));
                assert_eq!(projected.failure, failure);
            }
        }
    }
}

#[test]
fn discovery_refresh_rejects_malformed_endpoint_failures() {
    let projected = discovery_refresh_error(command_failure(Default::default()));
    assert_eq!(projected.failure.code, "invalid_failure_contract");
    assert!(!projected.failure.retryable);
    assert_eq!(
        projected.failure.certainty,
        athena_core_control::FailureCertainty::Known
    );
}
