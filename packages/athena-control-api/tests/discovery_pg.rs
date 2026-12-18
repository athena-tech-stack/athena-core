//! Canonical projection-only discovery for caller-owned session attachments.

#[path = "../../athena-core-control-service/test_support/postgres_fixtures.rs"]
mod test_support;

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

use athena_control_api::{auth::AuthConfig, discovery, endpoint_transport::new_response_waiters};
use athena_core_control::{
    discovery_model::{
        AuthoredResourceSpec, BlockConfigEntry, BlockEnvironment, BlockRegistry, DiscoveredBlock,
        ExecutionBackend, InspectorBuildStatus, InspectorDescriptor, NativeDiscoverySnapshot,
        BLOCK_CONFIG_CODEC, BLOCK_CONFIG_MEDIA_TYPE, BLOCK_CONFIG_SCHEMA_URI, REGISTRY_REVISION_V2,
    },
    logical_value::{EncodedValue, EncodedValueBody},
};
use athena_core_control_service::store::{
    discovery_projection::{
        release_refresh_claim, renew_refresh_claim, resolve_refresh_target, try_claim_refresh,
    },
    PgCoreControlStore,
};
use athena_proto::{
    discovery::v1::{
        BlockRegistry as ProtoBlockRegistry, DiscoverySnapshot as ProtoDiscoverySnapshot,
    },
    runtime::endpoint::v1::{
        command_result, endpoint_command, CommandResult, DiscoveryInspectionResult,
        DiscoveryResult, EndpointCommand, MaterializationResult,
    },
};
use athena_runtime_plane::EndpointRegistration;
use athena_runtime_plane_service::state::{EndpointCommandPersistenceAck, RuntimePlaneState};
use axum::{
    body::Body,
    http::{Request, StatusCode},
    Router,
};
use prost::Message;
use serde_json::Value;
use sqlx::{postgres::PgPoolOptions, PgPool};
use tower::ServiceExt;
use uuid::Uuid;

struct Seed {
    lab_id: Uuid,
    user_ids: [Uuid; 2],
    session_id: Uuid,
    attachment_ids: [Uuid; 2],
    authoring_context_id: Uuid,
    compute_endpoint_id: Uuid,
}

#[tokio::test]
async fn heartbeat_refreshes_stale_discovery_without_an_inspector_catalog() {
    use athena_control_api::endpoint_transport::{
        AuthenticatedEndpoint, EndpointSessionAuthority, PgEndpointSessionAuthority,
    };
    use athena_core_control_service::store::{
        compute_endpoints::{
            enroll_and_connect_compute_endpoint, get_compute_endpoint, ComputeEnrollmentAuthority,
            EnrollAndConnectComputeEndpoint, EnrollComputeEndpoint,
        },
        discovery_projection::load_live_discovery_projection,
    };
    use athena_proto::runtime::endpoint::v1::{
        AuthoringContextObservation, EndpointHeartbeat, EndpointRole, Hello, MaterializationFence,
        ObservationConfidence, SessionFence,
    };
    use std::time::Duration;

    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let target = resolve_refresh_target(&pool, seed.authoring_context_id, seed.compute_endpoint_id)
        .await
        .unwrap()
        .unwrap();
    let runtime = RuntimePlaneState::default();
    let store = PgCoreControlStore::new(pool.clone());
    let endpoint = get_compute_endpoint(&pool, seed.compute_endpoint_id)
        .await
        .unwrap();
    let connected = enroll_and_connect_compute_endpoint(
        &pool,
        store.authorization(),
        EnrollAndConnectComputeEndpoint {
            enrollment: EnrollComputeEndpoint {
                kubernetes_config: None,
                compute_pool_id: endpoint.compute_pool_id,
                authority: ComputeEnrollmentAuthority::Human {
                    user_id: seed.user_ids[0],
                },
                kind: "daemon".into(),
                machine_id: endpoint.machine_id,
                endpoint_instance_id: seed.compute_endpoint_id,
                expected_connection_generation: Some(1),
                launch_id: Uuid::new_v4(),
                name: endpoint.name,
                worker_limit: Some(0),
                telemetry: serde_json::json!({}),
                initial_status: "connected".into(),
                reservation_expires_at: None,
            },
            connection_owner_id: runtime.process_id,
            connection_lease_expires_at: chrono::Utc::now() + chrono::Duration::minutes(5),
            backends: vec![],
            live_endpoint_limit_per_team: None,
        },
    )
    .await
    .unwrap();
    let waiters = new_response_waiters();
    let authority = PgEndpointSessionAuthority::new(
        store,
        runtime.clone(),
        AuthConfig::default(),
        Default::default(),
        waiters.clone(),
    );
    let identity = authority
        .adopt(
            &AuthenticatedEndpoint {
                compute_endpoint_id: seed.compute_endpoint_id,
                role: EndpointRole::Sync,
                credential_expires_unix_ms: u64::MAX,
            },
            &Hello {
                compute_endpoint_id: seed.compute_endpoint_id.to_string(),
                machine_id: connected.endpoint.machine_id,
                role: EndpointRole::Sync as i32,
                connection_generation: connected.endpoint.connection_generation.unwrap() as u64,
                ..Default::default()
            },
            Uuid::new_v4(),
        )
        .await
        .unwrap();
    let (command_tx, mut command_rx) = tokio::sync::mpsc::channel(8);
    *runtime.endpoint_command_ingress.lock().unwrap() = Some(command_tx);
    let fence = SessionFence {
        compute_endpoint_id: seed.compute_endpoint_id.to_string(),
        connection_generation: identity.connection_generation,
        transport_session_id: identity.transport_session_id.to_string(),
    };
    let mut heartbeat = EndpointHeartbeat {
        fence: Some(fence),
        authoring_contexts: vec![AuthoringContextObservation {
            materialization: Some(MaterializationFence {
                workspace_id: target.workspace_id.to_string(),
                authoring_context_id: target.authoring_context_id.to_string(),
                context_materialization_binding_id: target.materialization_binding_id.to_string(),
                branch_name: target.branch_name.clone(),
            }),
            materialized_path: target.materialized_path,
            observed_head_sha: Some("a".repeat(40)),
            is_dirty: false,
            confidence: ObservationConfidence::Exact as i32,
            inspector_catalog: None,
        }],
        ..Default::default()
    };

    // Reconnect, external edits, a changed HEAD, and returning to clean refresh through
    // the same coordinator, without a browser request or an inspector catalog.
    for (head, dirty) in [
        ("a".repeat(40), false),
        ("a".repeat(40), true),
        ("b".repeat(40), true),
        ("b".repeat(40), false),
    ] {
        heartbeat.authoring_contexts[0].observed_head_sha = Some(head.clone());
        heartbeat.authoring_contexts[0].is_dirty = dirty;
        authority.heartbeat(&identity, &heartbeat).await.unwrap();
        assert!(
            load_live_discovery_projection(&pool, target.materialization_binding_id)
                .await
                .unwrap()
                .is_none()
        );
        let mut discoveries = 0;
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                tokio::select! {
                    ingress = command_rx.recv() => {
                        let ingress = ingress.expect("discovery command ingress");
                        let command = EndpointCommand::decode(ingress.command_proto.as_slice()).unwrap();
                        ingress.persisted.unwrap().send(EndpointCommandPersistenceAck::Persisted).unwrap();
                        let outcome = match command.payload {
                            Some(endpoint_command::Payload::GetMaterializationStatus(status)) => {
                                command_result::Outcome::Materialization(MaterializationResult {
                                    materialization: status.materialization,
                                    materialized_path: status.expected_path,
                                    head_sha: Some(head.clone()), is_dirty: dirty,
                                })
                            }
                            Some(endpoint_command::Payload::InspectDiscovery(inspect)) => {
                                command_result::Outcome::DiscoveryInspection(DiscoveryInspectionResult {
                                    materialization: inspect.materialization,
                                    commit_sha: inspect.commit_sha, timeout_seconds: 745,
                                })
                            }
                            Some(endpoint_command::Payload::DiscoverWorkspace(discover)) => {
                                discoveries += 1;
                                command_result::Outcome::Discovery(DiscoveryResult {
                                    materialization: discover.materialization,
                                    snapshot: Some(ProtoDiscoverySnapshot {
                                        block_registry: Some(ProtoBlockRegistry {
                                            registry_revision: REGISTRY_REVISION_V2, ..Default::default()
                                        }), ..Default::default()
                                    }),
                                })
                            }
                            payload => panic!("unexpected heartbeat refresh command: {payload:?}"),
                        };
                        waiters.lock().unwrap().remove(&ingress.command_id).unwrap().send(CommandResult {
                            command_id: ingress.command_id.to_string(),
                            result_id: Uuid::new_v4().to_string(),
                            outcome: Some(outcome), ..Default::default()
                        }).unwrap();
                    }
                    _ = tokio::time::sleep(Duration::from_millis(20)) => {
                        if load_live_discovery_projection(&pool, target.materialization_binding_id)
                            .await.unwrap().is_some() { break; }
                    }
                }
            }
        }).await.expect("heartbeat must repair stale discovery");
        assert_eq!(discoveries, 1);
        authority.heartbeat(&identity, &heartbeat).await.unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(200), command_rx.recv())
                .await
                .is_err()
        );
    }

    // A rejected heartbeat cannot invalidate or schedule discovery.
    heartbeat.fence.as_mut().unwrap().connection_generation += 1;
    heartbeat.authoring_contexts[0].is_dirty = true;
    assert!(authority.heartbeat(&identity, &heartbeat).await.is_err());
    assert!(
        load_live_discovery_projection(&pool, target.materialization_binding_id)
            .await
            .unwrap()
            .is_some()
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(200), command_rx.recv())
            .await
            .is_err()
    );
    runtime.drain_owned_tasks(Duration::from_secs(1)).await;
}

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

async fn seed(pool: &PgPool) -> Seed {
    let unique = Uuid::new_v4().simple().to_string();
    let user_ids = [Uuid::new_v4(), Uuid::new_v4()];
    let team_id = Uuid::new_v4();
    let lab_id = Uuid::new_v4();
    let session_id = Uuid::new_v4();
    let workspace_id = Uuid::new_v4();
    let authoring_context_id = Uuid::new_v4();
    let attachment_ids = [Uuid::new_v4(), Uuid::new_v4()];
    let compute_pool_id = Uuid::new_v4();
    let compute_endpoint_id = Uuid::new_v4();
    let binding_id = Uuid::new_v4();
    let head_sha = "a".repeat(40);
    let repo_id = format!("example.test/{unique}");

    for (index, user_id) in user_ids.iter().enumerate() {
        test_support::seed_user_with_personal_team(
            pool,
            *user_id,
            format!("discovery-{index}-{unique}@example.test"),
        )
        .await;
    }
    sqlx::query!(
        "INSERT INTO teams (id, name, slug) \
         VALUES ($1, 'Discovery', $2)",
        team_id,
        format!("discovery-{unique}")
    )
    .execute(pool)
    .await
    .expect("seed team");
    sqlx::query!(
        "INSERT INTO team_storage_usage (id, team_id, managed_blob_bytes) \
         VALUES ($1, $2, 0)",
        Uuid::new_v4(),
        team_id
    )
    .execute(pool)
    .await
    .expect("seed canonical team storage usage");
    for user_id in user_ids {
        sqlx::query!(
            "INSERT INTO team_members (id, team_id, user_id, role) \
             VALUES ($1, $2, $3, 'member')",
            Uuid::new_v4(),
            team_id,
            user_id
        )
        .execute(pool)
        .await
        .expect("seed team member");
    }
    sqlx::query!(
        "INSERT INTO labs (id, creator_id, team_id, name, slug, default_branch) \
         VALUES ($1, $2, $3, 'Discovery', $4, 'main')",
        lab_id,
        user_ids[0],
        team_id,
        format!("discovery-{unique}")
    )
    .execute(pool)
    .await
    .expect("seed lab");
    for (index, user_id) in user_ids.iter().enumerate() {
        let role = if index == 0 { "editor" } else { "viewer" };
        sqlx::query!(
            "INSERT INTO lab_members (id, lab_id, user_id, role) \
             VALUES ($1, $2, $3, $4)",
            Uuid::new_v4(),
            lab_id,
            user_id,
            role
        )
        .execute(pool)
        .await
        .expect("seed lab member");
    }
    sqlx::query!(
        "INSERT INTO athena_sessions \
             (id, lab_id, created_by_user_id, title, \
              input_tokens, output_tokens, total_turns, total_cost_microusd) \
         VALUES ($1, $2, $3, 'Shared discovery', 0, 0, 0, 0)",
        session_id,
        lab_id,
        user_ids[0]
    )
    .execute(pool)
    .await
    .expect("seed shared session");
    for user_id in user_ids {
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
        .expect("seed session user state");
    }
    sqlx::query!(
        "INSERT INTO workspaces (id, lab_id, name, repo_url) \
         VALUES ($1, $2, 'repo', $3)",
        workspace_id,
        lab_id,
        format!("https://example.test/{unique}.git")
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
        &repo_id,
        format!("https://example.test/{unique}.git")
    )
    .execute(pool)
    .await
    .expect("seed authoring context");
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
    .expect("seed published head");
    for (user_id, attachment_id) in user_ids.iter().zip(attachment_ids.iter()) {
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
        .expect("seed attachment");
    }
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
        user_ids[0],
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
    let block_key = "blocks/shared.py:shared_block";
    let payload = NativeDiscoverySnapshot::try_new(
        BlockRegistry::try_new(
            REGISTRY_REVISION_V2,
            vec![DiscoveredBlock {
                block_key: block_key.to_string(),
                name: "shared_block".to_string(),
                inputs: Vec::new(),
                outputs: Vec::new(),
                config_ref: None,
                secrets: Vec::new(),
                environment: BlockEnvironment {
                    image: None,
                    image_spec: None,
                    executable: vec!["python".to_string()],
                    resources: AuthoredResourceSpec::default(),
                    backends: vec![ExecutionBackend::Process],
                    environment_variables: Vec::new(),
                },
                description: None,
                language: "python".to_string(),
            }],
            Vec::new(),
        )
        .expect("test registry"),
        vec![BlockConfigEntry {
            block_key: block_key.to_string(),
            config: EncodedValue {
                codec: BLOCK_CONFIG_CODEC.to_string(),
                body: EncodedValueBody::InlineBytes(b"{}".to_vec()),
                media_type: Some(BLOCK_CONFIG_MEDIA_TYPE.to_string()),
                schema_uri: Some(BLOCK_CONFIG_SCHEMA_URI.to_string()),
            },
            is_composed: false,
        }],
        vec![InspectorDescriptor {
            name: "chart".to_string(),
            display_name: Some("Chart".to_string()),
            description: None,
            path: Some("athenalabs/inspectors/chart".to_string()),
            entry: Some("dist/index.html".to_string()),
            multi_run: Some(false),
            build_status: Some(InspectorBuildStatus::Succeeded),
            build_error: None,
            build_log: None,
            bundle_revision: None,
        }],
        Vec::new(),
        BTreeMap::from([("python".to_string(), "test".to_string())]),
    )
    .expect("test discovery")
    .to_storage_json()
    .expect("test storage projection");
    sqlx::query!(
        "INSERT INTO live_discovery_payloads \
             (materialization_binding_id, authoring_context_id, compute_endpoint_id, \
              connection_generation, observed_head_sha, observed_is_dirty, payload) \
         VALUES ($1, $2, $3, 1, $4, false, $5)",
        binding_id,
        authoring_context_id,
        compute_endpoint_id,
        &head_sha,
        payload
    )
    .execute(pool)
    .await
    .expect("seed live discovery");
    for attachment_id in attachment_ids {
        sqlx::query!(
            "UPDATE session_attachments \
             SET preferred_compute_endpoint_id = $1 \
             WHERE id = $2",
            compute_endpoint_id,
            attachment_id
        )
        .execute(pool)
        .await
        .expect("seed attachment endpoint preference");
    }
    Seed {
        lab_id,
        user_ids,
        session_id,
        attachment_ids,
        authoring_context_id,
        compute_endpoint_id,
    }
}

async fn get(router: &Router, uri: &str, token: &str) -> (StatusCode, Value) {
    let response = router
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri(uri)
                .header("Authorization", format!("Bearer {token}"))
                .body(Body::empty())
                .expect("build discovery request"),
        )
        .await
        .expect("discovery response");
    let status = response.status();
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("read discovery response");
    (status, serde_json::from_slice(&body).unwrap_or(Value::Null))
}

#[tokio::test]
async fn lab_members_resolve_only_their_own_attachment_sources_without_browser_refresh_work() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let auth = AuthConfig::default();
    let mut tokens = Vec::new();
    for user_id in seed.user_ids {
        tokens.push(
            athena_control_api::auth_routes::issue_browser_session(&pool, &auth, user_id)
                .await
                .expect("browser token")
                .0,
        );
    }
    let runtime = athena_runtime_plane_service::state::RuntimePlaneState::default();
    let waiters = new_response_waiters();
    let router = discovery::routes(
        PgCoreControlStore::new(pool.clone()),
        runtime.clone(),
        auth,
        waiters.clone(),
    );
    for (index, token) in tokens.iter().enumerate() {
        let own_attachment_id = seed.attachment_ids[index];
        let uri = format!(
            "/api/discovery?subject_kind=attachment_collection&lab_id={}&attachment_ids={}",
            seed.lab_id, own_attachment_id
        );
        let (status, body) = get(&router, &uri, token).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let sources = body["sources"].as_array().expect("sources");
        assert_eq!(sources.len(), 1);
        assert_eq!(
            sources[0]["source_id"],
            format!("attachment:{own_attachment_id}")
        );
        assert_eq!(sources[0]["source_kind"], "attachment");
        assert_eq!(sources[0]["attachment_id"], own_attachment_id.to_string());
        assert_eq!(sources[0]["branch_name"], "main");
        assert_eq!(body["registry"]["blocks"][0]["name"], "shared_block");

        let foreign_uri = format!(
            "/api/discovery?subject_kind=attachment_collection&lab_id={}&attachment_ids={}",
            seed.lab_id,
            seed.attachment_ids[1 - index]
        );
        let (foreign_status, _) = get(&router, &foreign_uri, token).await;
        assert_eq!(foreign_status, StatusCode::NOT_FOUND);
    }

    tokio::task::yield_now().await;
    assert!(waiters.lock().expect("waiters").is_empty());
    let _ = (
        seed.session_id,
        seed.authoring_context_id,
        seed.compute_endpoint_id,
    );
}

#[tokio::test]
async fn discovery_refresh_claim_renewal_outlives_the_original_expiry() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let target = resolve_refresh_target(&pool, seed.authoring_context_id, seed.compute_endpoint_id)
        .await
        .unwrap()
        .expect("live discovery target");
    let claim = try_claim_refresh(&pool, target)
        .await
        .unwrap()
        .expect("discovery refresh claim");
    sqlx::query!(
        "UPDATE authoring_context_discovery_refresh_claims \
         SET expires_at = now() + interval '500 milliseconds' \
         WHERE materialization_binding_id = $1 AND claim_token = $2",
        claim.target.materialization_binding_id,
        claim.claim_token,
    )
    .execute(&pool)
    .await
    .unwrap();

    assert!(renew_refresh_claim(&pool, &claim).await.unwrap());
    tokio::time::sleep(std::time::Duration::from_millis(750)).await;
    let still_live = sqlx::query_scalar!(
        "SELECT expires_at > now() AS \"still_live!\" \
         FROM authoring_context_discovery_refresh_claims \
         WHERE materialization_binding_id = $1 AND claim_token = $2",
        claim.target.materialization_binding_id,
        claim.claim_token,
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(still_live, "renewed lease expired at its original deadline");
    release_refresh_claim(&pool, &claim).await.unwrap();
}

#[tokio::test]
async fn preparation_refresh_to_published_uses_the_exact_runnable_snapshot() {
    use athena_control_api::{
        config::ExpansionSafetyLimits, edition::core_edition, run_api::RunLaunchServices,
        runs_browser,
    };
    use athena_core_control::{
        discovery_model::DiscoveredWorkflow,
        workflow_model::{WorkflowInterface, WorkflowIr, WorkflowSpec, WorkflowValidationMode},
        AttachmentSourceRevision, RunLaunchSource, RunStatus,
    };

    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let workflow_key = "workflows/published.py:published";
    let published = NativeDiscoverySnapshot::try_new(
        BlockRegistry::try_new(
            REGISTRY_REVISION_V2,
            Vec::new(),
            vec![DiscoveredWorkflow {
                workflow_key: workflow_key.to_owned(),
                name: "Published workflow".to_owned(),
                spec: WorkflowSpec::try_new(
                    WorkflowInterface {
                        inputs: vec![],
                        outputs: vec![],
                    },
                    WorkflowIr {
                        nodes: vec![],
                        outputs: vec![],
                    },
                    WorkflowValidationMode::Complete,
                )
                .unwrap(),
                description: None,
                language: "python".to_owned(),
            }],
        )
        .unwrap(),
        Vec::new(),
        Vec::new(),
        Vec::new(),
        BTreeMap::from([("python".to_owned(), "test".to_owned())]),
    )
    .unwrap()
    .to_storage_json()
    .unwrap();
    sqlx::query!(
        "INSERT INTO published_snapshots \
         (id, lab_id, repo_id, commit_sha, manifest, discovery_payload, scan_errors) \
         SELECT $1, lab_id, repo_id, $2, '{}'::jsonb, $3, '[]'::jsonb \
         FROM authoring_contexts WHERE id = $4",
        Uuid::new_v4(),
        "a".repeat(40),
        published,
        seed.authoring_context_id,
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query!(
        "UPDATE context_materialization_observations SET observed_is_dirty = true \
         WHERE authoring_context_id = $1",
        seed.authoring_context_id,
    )
    .execute(&pool)
    .await
    .unwrap();

    let runtime = RuntimePlaneState::default();
    runtime
        .endpoints
        .register(
            EndpointRegistration {
                compute_endpoint_id: seed.compute_endpoint_id,
                lab_id: seed.lab_id,
                connection_generation:
                    athena_runtime_plane::ComputeEndpointConnectionGeneration::new(1).unwrap(),
                workspace_ids: BTreeSet::new(),
            },
            chrono::Utc::now(),
        )
        .unwrap();
    let waiters = new_response_waiters();
    let response_waiters = waiters.clone();
    let (command_tx, mut command_rx) = tokio::sync::mpsc::channel(8);
    *runtime.endpoint_command_ingress.lock().unwrap() = Some(command_tx);
    let command_task = tokio::spawn(async move {
        while let Some(ingress) = command_rx.recv().await {
            let command = EndpointCommand::decode(ingress.command_proto.as_slice()).unwrap();
            ingress
                .persisted
                .unwrap()
                .send(EndpointCommandPersistenceAck::Persisted)
                .unwrap();
            let outcome = match command.payload {
                Some(endpoint_command::Payload::GetMaterializationStatus(status)) => {
                    command_result::Outcome::Materialization(MaterializationResult {
                        materialization: status.materialization,
                        materialized_path: status.expected_path,
                        head_sha: Some("a".repeat(40)),
                        is_dirty: false,
                    })
                }
                Some(endpoint_command::Payload::InspectDiscovery(inspect)) => {
                    command_result::Outcome::DiscoveryInspection(DiscoveryInspectionResult {
                        materialization: inspect.materialization,
                        commit_sha: inspect.commit_sha,
                        timeout_seconds: 745,
                    })
                }
                Some(endpoint_command::Payload::DiscoverWorkspace(discover)) => {
                    // Live discovery deliberately omits the published workflow.
                    // Runnable creation must compile the immutable snapshot.
                    command_result::Outcome::Discovery(DiscoveryResult {
                        materialization: discover.materialization,
                        snapshot: Some(ProtoDiscoverySnapshot {
                            block_registry: Some(ProtoBlockRegistry {
                                registry_revision: REGISTRY_REVISION_V2,
                                ..Default::default()
                            }),
                            ..Default::default()
                        }),
                    })
                }
                payload => panic!("published source must not require mutation: {payload:?}"),
            };
            response_waiters
                .lock()
                .unwrap()
                .remove(&ingress.command_id)
                .unwrap()
                .send(CommandResult {
                    fence: None,
                    command_id: ingress.command_id.to_string(),
                    result_id: Uuid::new_v4().to_string(),
                    outcome: Some(outcome),
                })
                .unwrap();
        }
    });
    let auth = AuthConfig::default();
    let (token, _) =
        athena_control_api::auth_routes::issue_browser_session(&pool, &auth, seed.user_ids[0])
            .await
            .unwrap();
    let store = PgCoreControlStore::new(pool.clone());
    let router = runs_browser::create::create_routes(
        auth,
        RunLaunchServices {
            store: store.clone(),
            runtime,
            edition: core_edition(),
            credential_cipher: None,
            inference: Arc::default(),
            response_waiters: waiters,
            attachment_claim_lease_ttl_seconds: 60,
            expansion_safety: ExpansionSafetyLimits::default(),
        },
    );
    let response = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        router.oneshot(
            Request::builder()
                .method("POST")
                .uri(format!("/api/v1/labs/{}/runs/prepare-and-start", seed.lab_id))
                .header("authorization", format!("Bearer {token}"))
                .header("content-type", "application/json")
                .body(Body::from(
                    serde_json::json!({
                        "workflow": {
                            "source_id": format!("attachment:{}", seed.attachment_ids[0]),
                            "workflow_key": workflow_key,
                        },
                        "idempotency_key": Uuid::new_v4().to_string(),
                        "run_profile": {
                            "source": "inline",
                            "document": {
                                "execution": {
                                    "defaults": {
                                        "pool": {"scope": "COMPUTE_POOL_SCOPE_LAB", "name": "discovery"}
                                    }
                                }
                            }
                        },
                    })
                    .to_string(),
                ))
                .unwrap(),
        ),
    )
    .await
    .expect("preparation completes")
    .unwrap();
    command_task.abort();
    let status = response.status();
    let body: Value = serde_json::from_slice(
        &axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let run_id = Uuid::parse_str(body["id"].as_str().unwrap()).unwrap();
    let run = store.get_run_api_snapshot(run_id).await.unwrap();
    assert_eq!(run.status, RunStatus::Running);
    run.launch_source
        .require_runnable()
        .expect("immutable runnable source");
    let RunLaunchSource::Attachment {
        attachment_id,
        revision: AttachmentSourceRevision::Published { commit_sha },
        ..
    } = run.launch_source
    else {
        panic!("expected published attachment revision");
    };
    assert_eq!(attachment_id, seed.attachment_ids[0]);
    assert_eq!(commit_sha, "a".repeat(40));
}

#[tokio::test]
async fn independent_inspector_projection_fences_stale_observations() {
    use athena_core_control::discovery_model::InspectorCatalog;
    use athena_core_control_service::store::inspector_projection::{
        persist_inspector_catalog, read_inspector_catalog, InspectorProjectionWrite,
    };
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let target = resolve_refresh_target(&pool, seed.authoring_context_id, seed.compute_endpoint_id)
        .await
        .unwrap()
        .unwrap();
    let catalog = InspectorCatalog {
        sequence: 2,
        inspectors: Vec::new(),
        error: None,
    };
    let write = |catalog| InspectorProjectionWrite {
        binding_id: target.materialization_binding_id,
        authoring_context_id: target.authoring_context_id,
        workspace_id: target.workspace_id,
        endpoint_id: target.compute_endpoint_id,
        generation: target.connection_generation,
        branch_name: &target.branch_name,
        materialized_path: &target.materialized_path,
        catalog,
    };
    assert!(persist_inspector_catalog(&pool, write(&catalog))
        .await
        .unwrap());
    assert!(!persist_inspector_catalog(&pool, write(&catalog))
        .await
        .unwrap());
    let older = InspectorCatalog {
        sequence: 1,
        error: Some("late failure".into()),
        ..catalog.clone()
    };
    assert!(!persist_inspector_catalog(&pool, write(&older))
        .await
        .unwrap());
    let newer = InspectorCatalog {
        sequence: 3,
        ..catalog.clone()
    };
    let mut stale = write(&newer);
    stale.generation += 1;
    assert!(!persist_inspector_catalog(&pool, stale).await.unwrap());
    let mut stale = write(&newer);
    stale.branch_name = "other-branch";
    assert!(!persist_inspector_catalog(&pool, stale).await.unwrap());
    let mut stale = write(&newer);
    stale.materialized_path = "/different/checkout";
    assert!(!persist_inspector_catalog(&pool, stale).await.unwrap());
    let mut stale = write(&newer);
    stale.authoring_context_id = Uuid::new_v4();
    assert!(!persist_inspector_catalog(&pool, stale).await.unwrap());
    let retained = read_inspector_catalog(
        &pool,
        target.materialization_binding_id,
        target.authoring_context_id,
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(retained.catalog, catalog);
    assert!(retained.is_current);
    assert!(
        read_inspector_catalog(&pool, target.materialization_binding_id, Uuid::new_v4(),)
            .await
            .unwrap()
            .is_none()
    );
    assert!(persist_inspector_catalog(&pool, write(&newer))
        .await
        .unwrap());
}
