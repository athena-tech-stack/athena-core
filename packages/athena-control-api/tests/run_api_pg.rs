//! PostgreSQL-backed behavioral oracle for the public Protobuf Run API.
//!
//! The scenario exercises the generated Tonic client against the real Axum
//! service adapter. It skips when `ATHENA_TEST_DATABASE_URL` is unset.

#[path = "run_api_pg/list_pages.rs"]
mod list_pages;
#[path = "run_api_pg/readiness.rs"]
mod readiness;
#[path = "run_api_pg/sdk_surfaces.rs"]
mod sdk_surfaces;
#[path = "../../athena-core-control-service/test_support/postgres_fixtures.rs"]
mod test_support;

use std::{
    collections::BTreeMap,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::Duration,
};

use athena_control_api::{
    auth::AuthConfig,
    compute_actions::BlockWorkerGrpcAdapter,
    config::{ExpansionSafetyLimits, RunEngineConfig},
    data_plane::DataPlaneState,
    edition::core_edition,
    endpoint_transport::new_response_waiters,
    http::with_run_and_block_worker_grpc_services,
    run_api::{run_api_services_from_parts, RunLaunchServices},
    run_engine::{initial_attempt_specs_from_payload, spawn_run_coordinator, wake_scheduler},
    runs_browser,
};
use athena_core_control::{
    cross_repo::CodeRef,
    discovery_model::{
        AuthoredResourceSpec, BlockConfigEntry, BlockEnvironment, BlockInput, BlockRegistry,
        DiscoveredBlock, DiscoveredWorkflow, ExecutionBackend, NativeDiscoverySnapshot,
        BLOCK_CONFIG_CODEC, BLOCK_CONFIG_MEDIA_TYPE, BLOCK_CONFIG_SCHEMA_URI, REGISTRY_REVISION_V2,
    },
    logical_value::{EncodedValue, EncodedValueBody},
    workflow_compile_native::{
        compile_native_workflow_snapshot, project_logical_value, NativeCompileRequest,
    },
    workflow_model::{
        CallNode, CallSource, NamedValueExpression, ValueExpression, WorkflowInput,
        WorkflowInterface, WorkflowIr, WorkflowNode, WorkflowNodeKind, WorkflowSpec,
        WorkflowValidationMode, WorkflowValueType,
    },
    AttemptStatus, BlockCompletion, PublishedRefSelector, RunLaunchSource, RunStatus,
    RunnerCapabilities, RuntimeCallbackKind,
};
use athena_core_control_service::store::{
    storage_usage::StorageAdmissionPolicy, ActionAttemptCapability, ActionAttemptIdentity,
    ActionAttemptMatch, AttemptCallbackCommit, AttemptCallbackIdentity, AttemptCallbackOwner,
    AttemptClaimRelease, AttemptDispatchClaim, AttemptProjectionRow, EventAppend,
    EventQueryDirection, EventQueryFilter, PgCoreControlStore, PreparedRunAdmission,
    PreparedRunCreate, RunEventCursorPosition,
};
use athena_proto::{
    common::v1 as common_pb, execution::v1 as execution_pb, google::rpc as rpc_pb, run::v1 as pb,
    runtime::block::v1 as block_pb, value::v1 as value_pb, workflow::v1 as workflow_pb,
};
use athena_runtime_plane_service::state::RuntimePlaneState;
use axum::{
    body::Body,
    http::{Request as HttpRequest, StatusCode},
};
use prost::Message;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use sqlx::{
    postgres::{PgConnectOptions, PgPoolOptions},
    PgPool,
};
use tokio::{net::TcpListener, task::JoinHandle, time::sleep};
use tonic::{metadata::MetadataValue, Code, Request};
use tower::ServiceExt;
use uuid::Uuid;

const PARENT_WORKFLOW_KEY: &str = "workflows/search.py:search";
const CHILD_WORKFLOW_KEY: &str = "workflows/evaluate.py:evaluate";
const PARENT_NODE_ID: &str = "search";
const CHILD_NODE_ID: &str = "evaluate";
const HUGE_INTEGER: &str = "100000000000000000000000000000000000000000000000000000000000000000123";

#[derive(Debug)]
struct Fixture {
    user_id: Uuid,
    lab_id: Uuid,
    compute_pool_id: Uuid,
    compute_endpoint_id: Uuid,
    compute_endpoint_backend_id: Uuid,
    repo_url: String,
    commit_sha: String,
    discovery_snapshot: NativeDiscoverySnapshot,
    result_artifact_id: Uuid,
}

#[derive(Clone)]
struct ActionLease {
    identity: ActionAttemptIdentity,
}

struct EventOracle {
    application_name: String,
    pool: PgPool,
    store: PgCoreControlStore,
    token: String,
    endpoint: String,
    run_ids: Vec<Uuid>,
    starting_event_sequences: BTreeMap<Uuid, i64>,
    acquisitions: Arc<AtomicUsize>,
    user_id: Uuid,
    lab_id: Uuid,
    runtime: RuntimePlaneState,
    notifications: JoinHandle<()>,
    server: JoinHandle<()>,
}

impl EventOracle {
    fn starting_event_sequence(&self, run_id: Uuid) -> i64 {
        *self
            .starting_event_sequences
            .get(&run_id)
            .expect("Run-event oracle owns the requested Run")
    }
}

impl Drop for EventOracle {
    fn drop(&mut self) {
        self.runtime.shutdown.cancel();
        self.notifications.abort();
        self.server.abort();
    }
}

async fn connect() -> Option<PgPool> {
    let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
        println!("skipped: ATHENA_TEST_DATABASE_URL not set");
        return None;
    };
    Some(
        PgPoolOptions::new()
            .max_connections(12)
            .connect(&url)
            .await
            .expect("connect public Run API test database"),
    )
}

async fn event_oracle_pool(
    application_name: &str,
    acquisitions: Arc<AtomicUsize>,
) -> Option<PgPool> {
    let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
        println!("skipped: ATHENA_TEST_DATABASE_URL not set");
        return None;
    };
    let options = url
        .parse::<PgConnectOptions>()
        .expect("parse public Run-event API test database URL")
        .application_name(application_name);
    Some(
        PgPoolOptions::new()
            .max_connections(12)
            .before_acquire(move |_, _| {
                acquisitions.fetch_add(1, Ordering::SeqCst);
                Box::pin(async { Ok(true) })
            })
            .connect_with(options)
            .await
            .expect("connect public Run-event API test database"),
    )
}

fn discovery_snapshot() -> NativeDiscoverySnapshot {
    let environment = BlockEnvironment {
        image: None,
        image_spec: None,
        executable: vec!["python".into()],
        resources: AuthoredResourceSpec::default(),
        backends: vec![ExecutionBackend::Process],
        environment_variables: vec![],
    };
    let blocks = vec![
        DiscoveredBlock {
            block_key: "blocks/search.py:search".into(),
            name: "Search".into(),
            inputs: vec![],
            outputs: vec!["result".into()],
            config_ref: None,
            secrets: vec![],
            environment: environment.clone(),
            description: None,
            language: "python".into(),
        },
        DiscoveredBlock {
            block_key: "blocks/evaluate.py:evaluate".into(),
            name: "Evaluate".into(),
            inputs: vec![BlockInput {
                name: "candidate".into(),
                source_type: "control_value".into(),
                value_type: WorkflowValueType::ControlValue,
                required: true,
            }],
            outputs: vec!["score".into()],
            config_ref: None,
            secrets: vec![],
            environment,
            description: None,
            language: "python".into(),
        },
    ];
    let call =
        |id: &str, label: &str, block_key: &str, inputs: Vec<NamedValueExpression>| WorkflowNode {
            id: id.into(),
            label: label.into(),
            kind: WorkflowNodeKind::Call(CallNode {
                source: CallSource::Block(block_key.into()),
                code_selector: None,
                allow_failure: false,
            }),
            inputs,
        };
    let workflows = vec![
        DiscoveredWorkflow {
            workflow_key: PARENT_WORKFLOW_KEY.into(),
            name: "Search".into(),
            spec: WorkflowSpec::try_new(
                WorkflowInterface {
                    inputs: vec![],
                    outputs: vec!["result".into()],
                },
                WorkflowIr {
                    nodes: vec![call(
                        PARENT_NODE_ID,
                        "Search driver",
                        "blocks/search.py:search",
                        vec![],
                    )],
                    outputs: vec![NamedValueExpression {
                        name: "result".into(),
                        value: ValueExpression::OutputReference {
                            node_id: PARENT_NODE_ID.into(),
                            output_name: "result".into(),
                        },
                    }],
                },
                WorkflowValidationMode::Complete,
            )
            .unwrap(),
            description: None,
            language: "python".into(),
        },
        DiscoveredWorkflow {
            workflow_key: CHILD_WORKFLOW_KEY.into(),
            name: "Evaluate".into(),
            spec: WorkflowSpec::try_new(
                WorkflowInterface {
                    inputs: vec![WorkflowInput {
                        name: "candidate".into(),
                        value_type: WorkflowValueType::ControlValue,
                        required: true,
                        default_value: None,
                        description: None,
                        validation_schema: None,
                    }],
                    outputs: vec!["score".into()],
                },
                WorkflowIr {
                    nodes: vec![call(
                        CHILD_NODE_ID,
                        "Evaluate candidate",
                        "blocks/evaluate.py:evaluate",
                        vec![NamedValueExpression {
                            name: "candidate".into(),
                            value: ValueExpression::InputReference("candidate".into()),
                        }],
                    )],
                    outputs: vec![NamedValueExpression {
                        name: "score".into(),
                        value: ValueExpression::OutputReference {
                            node_id: CHILD_NODE_ID.into(),
                            output_name: "score".into(),
                        },
                    }],
                },
                WorkflowValidationMode::Complete,
            )
            .unwrap(),
            description: None,
            language: "python".into(),
        },
    ];
    let configs = blocks
        .iter()
        .map(|block| BlockConfigEntry {
            block_key: block.block_key.clone(),
            config: EncodedValue {
                codec: BLOCK_CONFIG_CODEC.into(),
                body: EncodedValueBody::InlineBytes(b"{}".to_vec()),
                media_type: Some(BLOCK_CONFIG_MEDIA_TYPE.into()),
                schema_uri: Some(BLOCK_CONFIG_SCHEMA_URI.into()),
            },
            is_composed: false,
        })
        .collect();
    NativeDiscoverySnapshot::try_new(
        BlockRegistry::try_new(REGISTRY_REVISION_V2, blocks, workflows).unwrap(),
        configs,
        vec![],
        vec![],
        BTreeMap::from([("python".into(), "test".into())]),
    )
    .unwrap()
}

async fn seed_fixture(pool: &PgPool) -> Fixture {
    let user_id = Uuid::new_v4();
    let team_id = Uuid::new_v4();
    let lab_id = Uuid::new_v4();
    let compute_pool_id = Uuid::new_v4();
    let compute_endpoint_id = Uuid::new_v4();
    let compute_endpoint_backend_id = Uuid::new_v4();
    let result_artifact_id = Uuid::new_v4();
    let unique = Uuid::new_v4().simple().to_string();
    let repo_url = format!("https://example.test/run-api-{unique}.git");
    let commit_sha = format!("{:x}", Sha256::digest(unique.as_bytes()))[..40].to_string();
    let discovery_snapshot = discovery_snapshot();
    let stored_discovery_snapshot = discovery_snapshot
        .to_storage_json()
        .expect("storage projection");

    test_support::seed_user_with_personal_team(
        pool,
        user_id,
        format!("run-api-{unique}@example.test"),
    )
    .await;
    sqlx::query!(
        "INSERT INTO teams (id, name, slug) VALUES ($1, $2, $3)",
        team_id,
        "Run API Test",
        format!("run-api-{unique}")
    )
    .execute(pool)
    .await
    .expect("seed Run API team");
    sqlx::query!(
        "INSERT INTO team_storage_usage (id, team_id, managed_blob_bytes) \
         VALUES ($1, $2, 0) ON CONFLICT (team_id) DO NOTHING",
        Uuid::new_v4(),
        team_id,
    )
    .execute(pool)
    .await
    .expect("seed canonical team storage usage");
    sqlx::query!(
        "INSERT INTO team_members (id, team_id, user_id, role) \
         VALUES ($1, $2, $3, 'admin')",
        Uuid::new_v4(),
        team_id,
        user_id
    )
    .execute(pool)
    .await
    .expect("seed Run API team membership");
    sqlx::query!(
        "INSERT INTO labs (id, creator_id, team_id, name, slug, default_branch) \
         VALUES ($1, $2, $3, $4, $5, 'main')",
        lab_id,
        user_id,
        team_id,
        "Run API Lab",
        format!("run-api-lab-{unique}")
    )
    .execute(pool)
    .await
    .expect("seed Run API lab");
    sqlx::query!(
        "INSERT INTO lab_members (id, lab_id, user_id, role) \
         VALUES ($1, $2, $3, 'editor')",
        Uuid::new_v4(),
        lab_id,
        user_id
    )
    .execute(pool)
    .await
    .expect("seed Run API lab membership");
    sqlx::query!(
        "INSERT INTO compute_pools (id, lab_id, scope, owner_user_id, name, metadata) \
         VALUES ($1, $2, 'personal', $3, 'default', '{}'::jsonb)",
        compute_pool_id,
        lab_id,
        user_id
    )
    .execute(pool)
    .await
    .expect("seed Run API compute pool");
    sqlx::query!(
        "INSERT INTO compute_endpoints \
         (id, endpoint_instance_id, compute_pool_id, enrolled_by_user_id, kind, machine_id, launch_id, name, \
          status, telemetry_json, connection_owner_id, connection_generation, \
          connection_lease_expires_at) \
         VALUES ($1, $1, $2, $3, 'runner', $4, $5, $6, 'connected', '{}'::jsonb, $7, 1, \
                 now() + interval '5 minutes')",
        compute_endpoint_id,
        compute_pool_id,
        user_id,
        format!("run-api-machine-{unique}"),
        Uuid::new_v4(),
        format!("run-api-runner-{unique}"),
        Uuid::new_v4(),
    )
    .execute(pool)
    .await
    .expect("seed Run API compute endpoint");
    sqlx::query!(
        "INSERT INTO compute_endpoint_backends \
         (id, compute_endpoint_id, backend, status) \
         VALUES ($1, $2, 'process', 'connected')",
        compute_endpoint_backend_id,
        compute_endpoint_id
    )
    .execute(pool)
    .await
    .expect("seed Run API process backend");
    sqlx::query!(
        "INSERT INTO published_snapshots \
         (id, lab_id, repo_id, commit_sha, manifest, discovery_payload, scan_errors) \
         VALUES ($1, $2, $3, $4, '{}'::jsonb, $5, '[]'::jsonb)",
        Uuid::new_v4(),
        lab_id,
        athena_core_control::normalize_repo_identity(&repo_url),
        &commit_sha,
        &stored_discovery_snapshot
    )
    .execute(pool)
    .await
    .expect("seed exact published workflow snapshot");
    sqlx::query!(
        "INSERT INTO artifacts \
         (id, lab_id, created_by, name, tags, metadata, source_kind, external_uri) \
         VALUES ($1, $2, $3, 'evaluation-score', ARRAY[]::varchar[], '{}'::jsonb, \
                 'external', 's3://run-api/evaluation-score')",
        result_artifact_id,
        lab_id,
        user_id
    )
    .execute(pool)
    .await
    .expect("seed Run API result artifact");

    Fixture {
        user_id,
        lab_id,
        compute_pool_id,
        compute_endpoint_id,
        compute_endpoint_backend_id,
        repo_url,
        commit_sha,
        discovery_snapshot,
        result_artifact_id,
    }
}

fn browser_launch_body(fixture: &Fixture, idempotency_key: &str) -> Value {
    json!({
        "idempotency_key": idempotency_key,
        "workflow": {
            "repo_url": fixture.repo_url,
            "commit_sha": fixture.commit_sha,
            "workflow_key": PARENT_WORKFLOW_KEY,
        },
        "inputs": {},
        "run_profile": null,
    })
}

async fn issue_browser_token(pool: &PgPool, user_id: Uuid) -> String {
    athena_control_api::auth_routes::issue_browser_session(pool, &AuthConfig::default(), user_id)
        .await
        .expect("issue browser Run launch session")
        .0
}

async fn post_browser_launch(
    router: &axum::Router,
    fixture: &Fixture,
    token: &str,
    path_suffix: &str,
    body: &Value,
) -> axum::response::Response {
    router
        .clone()
        .oneshot(
            HttpRequest::builder()
                .method("POST")
                .uri(format!("/api/v1/labs/{}/runs{path_suffix}", fixture.lab_id))
                .header("authorization", format!("Bearer {token}"))
                .header("content-type", "application/json")
                .body(Body::from(body.to_string()))
                .expect("build browser Run launch request"),
        )
        .await
        .expect("browser Run launch response")
}

fn browser_launch_router(store: PgCoreControlStore) -> axum::Router {
    runs_browser::create::create_routes(
        AuthConfig::default(),
        RunLaunchServices {
            store,
            runtime: RuntimePlaneState::default(),
            edition: core_edition(),
            credential_cipher: None,
            inference: Arc::default(),
            response_waiters: new_response_waiters(),
            attachment_claim_lease_ttl_seconds: 60,
            expansion_safety: ExpansionSafetyLimits::default(),
        },
    )
}

#[tokio::test]
async fn block_policy_admission_checks_runtime_only_pools_under_run_principal() {
    let Some(pool) = connect().await else {
        return;
    };
    let fixture = seed_fixture(&pool).await;
    let mut other = seed_fixture(&pool).await;
    other.lab_id = fixture.lab_id;
    seed_personal_process_pool(&pool, &other, "private-eval").await;
    let token = issue_browser_token(&pool, fixture.user_id).await;
    let store = PgCoreControlStore::new(pool.clone());
    let router = browser_launch_router(store.clone());
    let mut body = browser_launch_body(&fixture, &format!("block-policy-{}", Uuid::new_v4()));
    body["run_profile"] = json!({"source":"inline", "document": {
        "execution": {"overrides": [{"block":{"repo_url": fixture.repo_url,
            "block_key":"runtime_only.py:evaluate"},
                "pool":{"scope":"COMPUTE_POOL_SCOPE_PERSONAL", "name":"private-eval"},
                "placement":{"priority":8}
            }]}
    }});
    let denied = post_browser_launch(&router, &fixture, &token, "", &body).await;
    assert!(
        denied.status().is_client_error(),
        "another user's personal pool must not authorize this rule"
    );

    seed_personal_process_pool(&pool, &fixture, "private-eval").await;
    body["idempotency_key"] = json!(format!("block-policy-valid-{}", Uuid::new_v4()));
    let created = post_browser_launch(&router, &fixture, &token, "", &body).await;
    assert_eq!(created.status(), StatusCode::CREATED);
    let response: Value = serde_json::from_slice(
        &axum::body::to_bytes(created.into_body(), usize::MAX)
            .await
            .unwrap(),
    )
    .unwrap();
    let run_id = Uuid::parse_str(response["id"].as_str().unwrap()).unwrap();
    let projection = store.get_run_browser_inspection(run_id).await.unwrap();
    let plan = projection.plan.compiled_plan.unwrap();
    assert_eq!(plan.execution_policies.overrides.len(), 1);
    let rule = &plan.execution_policies.overrides[0];
    assert_eq!(
        match &rule.target {
            athena_core_control::node_target::NodeTarget::Block(block) =>
                Some(block.repo_url.as_str()),
            _ => None,
        },
        Some(athena_core_control::normalize_repo_identity(&fixture.repo_url).as_str())
    );
    assert_eq!(rule.overlay["pool_ref"]["name"], "private-eval");
    assert_eq!(rule.overlay["placement"]["priority"], 8);
    assert!(rule.overlay["placement"]
        .get("system_retry_limit")
        .is_none());
    assert!(
        projection
            .attempts
            .iter()
            .all(|attempt| attempt.parent_attempt_id.is_none()),
        "the complete runtime-only policy is frozen before any child exists"
    );
}

#[tokio::test]
async fn prepare_and_start_honors_bundle_choice_for_an_already_published_commit() {
    use athena_core_control_service::store::code_bundles::{
        claim_code_bundle_promotion, prepare_code_bundle_upload, register_code_bundle,
        CodeBundleRegistration, CodeBundleRegistrationSource, CodeBundleUploadCreate,
    };
    use athena_core_control_service::store::storage_usage::StorageAdmissionPolicy;

    let Some(pool) = connect().await else { return };
    let fixture = seed_fixture(&pool).await;
    let router = browser_launch_router(PgCoreControlStore::new(pool.clone()));
    let token = issue_browser_token(&pool, fixture.user_id).await;
    let prepare = async |body: &Value| {
        let response =
            post_browser_launch(&router, &fixture, &token, "/prepare-and-start", body).await;
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        (status, serde_json::from_slice::<Value>(&bytes).unwrap())
    };

    let mut body = browser_launch_body(&fixture, "default-bundle-choice");
    let (status, first) = prepare(&body).await;
    assert_eq!(status, StatusCode::CREATED, "{first}");
    body["upload_code_bundle"] = json!(false);
    let (status, replay) = prepare(&body).await;
    assert_eq!(status, StatusCode::CREATED, "{replay}");
    assert_eq!(first["id"], replay["id"]);

    body["upload_code_bundle"] = json!(true);
    let (status, conflict) = prepare(&body).await;
    assert_eq!(status, StatusCode::CONFLICT, "{conflict}");
    body["idempotency_key"] = json!("explicit-bundle-choice");
    let (status, missing) = prepare(&body).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{missing}");
    assert!(
        missing.to_string().contains("no enrolled workspace"),
        "{missing}"
    );

    let upload_id = Uuid::new_v4();
    let content_hash = "a".repeat(64);
    let upload = CodeBundleUploadCreate {
        upload_id,
        lab_id: fixture.lab_id,
        repo_url: athena_core_control::normalize_repo_identity(&fixture.repo_url),
        commit_sha: fixture.commit_sha.clone(),
        storage_key: athena_data_plane::code_bundle_key(&fixture.lab_id.to_string(), &content_hash),
        staging_key: athena_data_plane::code_bundle_upload_staging_key(&upload_id.to_string()),
        content_hash,
        size_bytes: 42,
        created_by: Some(fixture.user_id),
        storage_policy: StorageAdmissionPolicy::hard_cap(1000).unwrap(),
    };
    prepare_code_bundle_upload(&pool, &upload).await.unwrap();
    let mut registration = CodeBundleRegistration {
        upload_id,
        lab_id: upload.lab_id,
        repo_url: upload.repo_url,
        commit_sha: upload.commit_sha,
        storage_key: upload.storage_key,
        content_hash: upload.content_hash,
        size_bytes: upload.size_bytes,
        created_by: upload.created_by,
        storage_policy: upload.storage_policy,
        promotion_claim_id: None,
        source: CodeBundleRegistrationSource::ExistingCanonicalObject,
    };
    registration.promotion_claim_id = claim_code_bundle_promotion(
        &pool,
        &registration,
        chrono::Utc::now() + chrono::Duration::minutes(5),
    )
    .await
    .unwrap()
    .claim_id;
    register_code_bundle(&pool, &registration).await.unwrap();
    let (status, bundled) = prepare(&body).await;
    assert_eq!(status, StatusCode::CREATED, "{bundled}");
    assert_ne!(first["id"], bundled["id"]);
}

#[tokio::test]
async fn removed_lab_member_cannot_replay_browser_run_create() {
    let Some(pool) = connect().await else {
        return;
    };
    let fixture = seed_fixture(&pool).await;
    test_support::require_explicit_lab_membership(&pool, fixture.lab_id, fixture.user_id).await;
    let token = issue_browser_token(&pool, fixture.user_id).await;
    let router = browser_launch_router(PgCoreControlStore::new(pool.clone()));
    let body = browser_launch_body(&fixture, &format!("removed-create-{}", Uuid::new_v4()));

    let created = post_browser_launch(&router, &fixture, &token, "", &body).await;
    assert_eq!(created.status(), StatusCode::CREATED);
    sqlx::query!(
        "DELETE FROM lab_members WHERE lab_id = $1 AND user_id = $2",
        fixture.lab_id,
        fixture.user_id,
    )
    .execute(&pool)
    .await
    .expect("remove browser Run launch member");

    let replay = post_browser_launch(&router, &fixture, &token, "", &body).await;
    assert_eq!(replay.status(), StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn removed_lab_member_cannot_start_a_replayed_browser_run() {
    let Some(pool) = connect().await else {
        return;
    };
    let fixture = seed_fixture(&pool).await;
    test_support::require_explicit_lab_membership(&pool, fixture.lab_id, fixture.user_id).await;
    let token = issue_browser_token(&pool, fixture.user_id).await;
    let store = PgCoreControlStore::new(pool.clone());
    let router = browser_launch_router(store.clone());
    let body = browser_launch_body(&fixture, &format!("removed-start-{}", Uuid::new_v4()));

    let created = post_browser_launch(&router, &fixture, &token, "", &body).await;
    assert_eq!(created.status(), StatusCode::CREATED);
    let created_body: Value = serde_json::from_slice(
        &axum::body::to_bytes(created.into_body(), usize::MAX)
            .await
            .expect("read created browser Run"),
    )
    .expect("decode created browser Run");
    let run_id = Uuid::parse_str(
        created_body["id"]
            .as_str()
            .expect("created browser Run has an id"),
    )
    .expect("created browser Run id is a UUID");
    assert_eq!(
        store.get_run_status(run_id).await.unwrap(),
        RunStatus::Created
    );

    sqlx::query!(
        "DELETE FROM lab_members WHERE lab_id = $1 AND user_id = $2",
        fixture.lab_id,
        fixture.user_id,
    )
    .execute(&pool)
    .await
    .expect("remove browser Run start member");

    let replay = post_browser_launch(&router, &fixture, &token, "/prepare-and-start", &body).await;
    assert_eq!(replay.status(), StatusCode::FORBIDDEN);
    assert_eq!(
        store.get_run_status(run_id).await.unwrap(),
        RunStatus::Created,
        "authorization must fail before replay can start the durable Run",
    );
}

async fn seed_personal_process_pool(
    pool: &PgPool,
    fixture: &Fixture,
    name: &str,
) -> (Uuid, Uuid, Uuid) {
    let compute_pool_id = Uuid::new_v4();
    let compute_endpoint_id = Uuid::new_v4();
    let compute_endpoint_backend_id = Uuid::new_v4();
    let unique = Uuid::new_v4().simple().to_string();
    sqlx::query!(
        "INSERT INTO compute_pools (id, lab_id, scope, owner_user_id, name, metadata) \
         VALUES ($1, $2, 'personal', $3, $4, '{}'::jsonb)",
        compute_pool_id,
        fixture.lab_id,
        fixture.user_id,
        name,
    )
    .execute(pool)
    .await
    .expect("seed alternate Run API compute pool");
    sqlx::query!(
        "INSERT INTO compute_endpoints \
         (id, endpoint_instance_id, compute_pool_id, enrolled_by_user_id, kind, machine_id, launch_id, name, \
          status, telemetry_json, connection_owner_id, connection_generation, \
          connection_lease_expires_at) \
         VALUES ($1, $1, $2, $3, 'runner', $4, $5, $6, 'connected', '{}'::jsonb, $7, 1, \
                 now() + interval '5 minutes')",
        compute_endpoint_id,
        compute_pool_id,
        fixture.user_id,
        format!("run-api-alternate-machine-{unique}"),
        Uuid::new_v4(),
        format!("run-api-alternate-runner-{unique}"),
        Uuid::new_v4(),
    )
    .execute(pool)
    .await
    .expect("seed alternate Run API compute endpoint");
    sqlx::query!(
        "INSERT INTO compute_endpoint_backends \
         (id, compute_endpoint_id, backend, status) \
         VALUES ($1, $2, 'process', 'connected')",
        compute_endpoint_backend_id,
        compute_endpoint_id,
    )
    .execute(pool)
    .await
    .expect("seed alternate Run API process backend");
    (
        compute_pool_id,
        compute_endpoint_id,
        compute_endpoint_backend_id,
    )
}

fn launch_source(fixture: &Fixture) -> RunLaunchSource {
    RunLaunchSource::PublishedRef {
        repo_id: athena_core_control::normalize_repo_identity(&fixture.repo_url),
        repo_url: fixture.repo_url.clone(),
        requested_ref: PublishedRefSelector::Commit {
            commit_sha: fixture.commit_sha.clone(),
        },
        commit_sha: fixture.commit_sha.clone(),
    }
}

async fn create_parent_run(
    store: &PgCoreControlStore,
    fixture: &Fixture,
    _safety: ExpansionSafetyLimits,
) -> Uuid {
    let code_ref = CodeRef::try_new(&fixture.repo_url, &fixture.commit_sha).unwrap();
    let compiled_plan = compile_native_workflow_snapshot(
        &NativeCompileRequest {
            discovery_snapshot: &fixture.discovery_snapshot,
            workflow_key: PARENT_WORKFLOW_KEY,
            code_ref: &code_ref,
            input_values: &[],
            config_overrides: None,
            launch_policy: None,
            gates: Vec::new(),
            cross_repo: &BTreeMap::new(),
        },
        &project_logical_value,
    )
    .expect("compile parent workflow");
    let initial_attempts =
        initial_attempt_specs_from_payload(&compiled_plan).expect("parent attempts");
    let created = store
        .create_prepared_run(
            &format!("run-api-parent-create-{}", Uuid::new_v4()),
            PreparedRunCreate {
                lab_id: fixture.lab_id,
                experiment_id: None,
                principal_user_id: fixture.user_id,
                principal_credential_id: None,
                authority: athena_core_control::AgentAuthority::Owner,
                launch_source: launch_source(fixture),
                root_selection_fence: None,
                name: Some("Run API parent".to_string()),
                workflow_key: PARENT_WORKFLOW_KEY.to_string(),
                launch_session_id: None,
                launch_transcript_id: None,
                wake_transcript_seed: None,
                admission: PreparedRunAdmission {
                    max_concurrent_runs_for_team: i64::MAX,
                    storage_policy: StorageAdmissionPolicy::hard_cap(i64::MAX)
                        .expect("unlimited test storage"),
                },
                compiled_plan,
                gates: Vec::new(),
                initial_attempts,
                launch_command: None,
            },
        )
        .await
        .expect("create parent Run");
    let run_id = created.run_id;
    store
        .transition_run_status(
            &format!("run-api-parent-start-{}", Uuid::new_v4()),
            run_id,
            RunStatus::Created,
            RunStatus::Running,
            None,
        )
        .await
        .expect("start parent Run");
    run_id
}

async fn wait_for_attempt(
    store: &PgCoreControlStore,
    run_id: Uuid,
    node_id: &str,
    expected: AttemptStatus,
) -> AttemptProjectionRow {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    loop {
        let attempts = store
            .list_run_attempts(run_id)
            .await
            .expect("list Run attempts");
        let states = attempts
            .iter()
            .map(|attempt| {
                (
                    attempt.node_id.clone(),
                    attempt.status,
                    attempt.error_message.clone(),
                )
            })
            .collect::<Vec<_>>();
        if let Some(attempt) = attempts
            .into_iter()
            .find(|attempt| attempt.node_id == node_id && attempt.status == expected)
        {
            return attempt;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for Run {run_id} node {node_id} to reach {expected:?}; \
             attempts={states:?}"
        );
        sleep(Duration::from_millis(20)).await;
    }
}

async fn wait_for_run_status(store: &PgCoreControlStore, run_id: Uuid, expected: RunStatus) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    loop {
        let status = store.get_run_status(run_id).await.expect("read Run status");
        if status == expected {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for Run {run_id} to reach {expected:?}; current={status:?}"
        );
        sleep(Duration::from_millis(20)).await;
    }
}

async fn wait_for_policy_barrier(store: &PgCoreControlStore, run_id: Uuid) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    loop {
        let caught_up: bool = sqlx::query_scalar!(
            r#"
        SELECT policy.applied_sequence = head.available_sequence AS "caught_up!"
        FROM run_policy_state policy
        JOIN run_event_heads head ON head.run_id = policy.run_id
        WHERE policy.run_id = $1
        "#,
            run_id,
        )
        .fetch_one(store.pool())
        .await
        .expect("read Run API policy cursor");
        if caught_up {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for Run {run_id} policy evaluation"
        );
        sleep(Duration::from_millis(20)).await;
    }
}

fn spawn_test_policy_evaluator(
    store: PgCoreControlStore,
    runtime: RuntimePlaneState,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            let outcome = tokio::select! {
                _ = runtime.shutdown.cancelled() => break,
                outcome = store.evaluate_next_policy_batch(512) => {
                    outcome.expect("evaluate durable run policy")
                }
            };
            if outcome.is_some() {
                wake_scheduler(&runtime);
            } else {
                tokio::select! {
                    _ = runtime.shutdown.cancelled() => break,
                    _ = sleep(Duration::from_millis(20)) => {}
                }
            }
        }
    })
}

async fn claim_and_start(
    store: &PgCoreControlStore,
    fixture: &Fixture,
    attempt: &AttemptProjectionRow,
    generation: i64,
    tag: &str,
) -> ActionLease {
    wait_for_policy_barrier(store, attempt.run_id).await;
    let dispatch_id = format!("run-api-{tag}-{}", attempt.execution_attempt_id);
    let dispatch_token = format!("run-api-token-{tag}-{}", attempt.execution_attempt_id);
    store
        .claim_attempt_dispatch(
            &format!("run-api-claim-{tag}-{}", Uuid::new_v4()),
            attempt.execution_attempt_id,
            AttemptDispatchClaim {
                max_concurrent_attempts_per_run: 10_000,
                dispatch_id: dispatch_id.clone(),
                dispatch_token: dispatch_token.clone(),
                claimed_connection_generation: generation,
                connection_owner_id: None,
                workspace_id: None,
                compute_pool_id: fixture.compute_pool_id,
                effective_cache_key: attempt.effective_cache_key.clone(),
                execution_backend: athena_core_control::discovery_model::ExecutionBackend::Process,
                compute_endpoint_id: Some(fixture.compute_endpoint_id),
                compute_endpoint_backend_id: fixture.compute_endpoint_backend_id,
                node_config: attempt.node_config.clone(),
                node_inputs: attempt.node_inputs.clone(),
                node_environment: attempt.node_environment.clone(),
                code_bundle_ref: None,
                lease_expires_at: None,
                dispatch_message: None,
                runner_capabilities: RunnerCapabilities::Process,
            },
        )
        .await
        .expect("claim Run attempt");
    wait_for_policy_barrier(store, attempt.run_id).await;
    let identity = ActionAttemptIdentity {
        execution_attempt_id: attempt.execution_attempt_id,
        compute_endpoint_id: fixture.compute_endpoint_id,
        compute_endpoint_backend_id: fixture.compute_endpoint_backend_id,

        dispatch_id,
        capability: ActionAttemptCapability::new(dispatch_token).expect("action capability"),
    };
    let started = athena_core_control_service::store::action_tasks::claim_action_task(
        store.pool(),
        None,
        athena_core_control_service::store::ActionTaskClaim {
            identity: identity.clone(),
            lease_ttl_seconds: 120,
        },
    )
    .await
    .expect("claim Run task inputs");
    assert_eq!(
        started.attempt.expect("started attempt").status,
        AttemptStatus::Running
    );
    ActionLease { identity }
}

fn action_request<T>(message: T, lease: &ActionLease) -> Request<T> {
    let mut request = Request::new(message);
    let values = [
        (
            "authorization",
            format!("Bearer {}", lease.identity.capability.expose()),
        ),
        ("x-athena-dispatch-id", lease.identity.dispatch_id.clone()),
        (
            "x-athena-execution-attempt-id",
            lease.identity.execution_attempt_id.to_string(),
        ),
        (
            "x-athena-compute-endpoint-id",
            lease.identity.compute_endpoint_id.to_string(),
        ),
        (
            "x-athena-compute-endpoint-backend-id",
            lease.identity.compute_endpoint_backend_id.to_string(),
        ),
    ];
    for (name, value) in values {
        request.metadata_mut().insert(
            name,
            MetadataValue::try_from(value).expect("valid action metadata"),
        );
    }
    request
}

fn block_worker_request<T>(message: T, lease: &ActionLease) -> Request<T> {
    let mut request = Request::new(message);
    let values = [
        (
            "x-athena-worker-admission",
            lease.identity.capability.expose().to_string(),
        ),
        ("x-athena-dispatch-id", lease.identity.dispatch_id.clone()),
        (
            "x-athena-execution-attempt-id",
            lease.identity.execution_attempt_id.to_string(),
        ),
        (
            "x-athena-compute-endpoint-id",
            lease.identity.compute_endpoint_id.to_string(),
        ),
        (
            "x-athena-compute-endpoint-backend-id",
            lease.identity.compute_endpoint_backend_id.to_string(),
        ),
    ];
    for (name, value) in values {
        request.metadata_mut().insert(
            name,
            MetadataValue::try_from(value).expect("valid Block worker metadata"),
        );
    }
    request
}

fn human_request<T>(message: T, token: &str) -> Request<T> {
    let mut request = Request::new(message);
    request.metadata_mut().insert(
        "authorization",
        MetadataValue::try_from(format!("Bearer {token}"))
            .expect("valid browser authorization metadata"),
    );
    request
}

fn launch_request(fixture: &Fixture, candidate: &str) -> pb::LaunchRunRequest {
    pb::LaunchRunRequest {
        // Action launch authority is derived only from the current attempt.
        lab_id: None,
        workflow_key: CHILD_WORKFLOW_KEY.to_string(),
        source: Some(pb::RequestedRunSource {
            source: Some(pb::requested_run_source::Source::PublishedCommit(
                pb::PublishedCommitSelector {
                    repo_url: fixture.repo_url.clone(),
                    commit_sha: fixture.commit_sha.clone(),
                },
            )),
        }),
        inputs: vec![execution_pb::NamedRuntimeInput {
            name: "candidate".to_string(),
            value: Some(execution_pb::RuntimeInput {
                source: Some(execution_pb::runtime_input::Source::NewValue(
                    value_pb::Value {
                        kind: Some(value_pb::value::Kind::ObjectValue(value_pb::ObjectValue {
                            fields: vec![
                                value_pb::ObjectField {
                                    name: "label".to_string(),
                                    value: Some(value_pb::Value {
                                        kind: Some(value_pb::value::Kind::StringValue(
                                            candidate.to_string(),
                                        )),
                                    }),
                                },
                                value_pb::ObjectField {
                                    name: "large_integer".to_string(),
                                    value: Some(value_pb::Value {
                                        kind: Some(value_pb::value::Kind::IntegerDecimal(
                                            HUGE_INTEGER.to_string(),
                                        )),
                                    }),
                                },
                            ],
                        })),
                    },
                )),
            }),
        }],
        profile: Some(pb::RunProfileSelection {
            selection: Some(pb::run_profile_selection::Selection::NoProfile(
                pb::NoRunProfile {},
            )),
        }),
        idempotency_key: "search:generation-0:candidate-a:rollout-0".to_string(),
    }
}

fn rpc_error_reason(status: &tonic::Status) -> String {
    let detail = rpc_pb::Status::decode(status.details()).expect("decode google.rpc.Status");
    detail
        .details
        .iter()
        .find(|detail| detail.type_url.ends_with("athena.common.v1.Failure"))
        .map(|detail| common_pb::Failure::decode(detail.value.as_slice()))
        .transpose()
        .expect("decode athena.common.v1.Failure")
        .expect("athena.common.v1.Failure detail")
        .code
}

async fn complete_artifact_output(
    store: &PgCoreControlStore,
    fixture: &Fixture,
    child: &AttemptProjectionRow,
    generation: i64,
    output_name: &str,
) -> athena_core_control_service::store::ExecutionOutputProjectionRow {
    sqlx::query!(
        "UPDATE artifacts SET run_id = $2, node_id = $3 WHERE id = $1",
        fixture.result_artifact_id,
        child.run_id,
        &child.node_id,
    )
    .execute(store.pool())
    .await
    .expect("assign result artifact to the child Run node");
    let lease = claim_and_start(store, fixture, child, generation, "child").await;
    let completed = store
        .commit_attempt_callback(
            |output| output.value.validate("output"),
            &format!("run-api-child-complete-{}", Uuid::new_v4()),
            AttemptCallbackCommit {
                identity: AttemptCallbackIdentity {
                    dispatch_id: lease.identity.dispatch_id.clone(),
                    capability: lease.identity.capability.clone(),
                    owner: AttemptCallbackOwner::ComputeEndpoint {
                        execution_attempt_id: child.execution_attempt_id,
                        run_id: child.run_id,
                        node_id: child.node_id.clone(),
                        compute_endpoint_id: fixture.compute_endpoint_id,
                        compute_endpoint_backend_id: fixture.compute_endpoint_backend_id,
                        connection_generation: generation,
                    },
                },
                kind: RuntimeCallbackKind::BlockComplete,
                completion: Some(BlockCompletion::Outputs {
                    outputs: BTreeMap::from([(
                        output_name.to_string(),
                        athena_core_control::logical_value::LogicalValue::ArtifactRef(
                            athena_core_control::logical_value::ArtifactRef {
                                artifact_id: fixture.result_artifact_id.to_string(),
                                name: None,
                                external_uri: None,
                                content: None,
                            },
                        ),
                    )]),
                }),
                failure: None,
            },
        )
        .await
        .expect("complete child attempt");
    assert_eq!(
        completed.attempt.expect("completed child attempt").status,
        AttemptStatus::Succeeded
    );
    completed
        .outputs
        .into_iter()
        .next()
        .expect("published artifact output")
}

async fn read_visible_event_watch_responses(
    stream: &mut tonic::Streaming<pb::WatchRunEventsResponse>,
    count: usize,
) -> Vec<pb::WatchRunEventsResponse> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let mut responses = Vec::with_capacity(count);
    while responses.len() < count {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        let response = tokio::time::timeout(remaining, stream.message())
            .await
            .expect("Run-event watch response timeout")
            .expect("Run-event watch status")
            .expect("Run-event watch ended");
        assert!(
            response.resume_token.starts_with("re1."),
            "every watch response carries a signed atomic cursor",
        );
        if response.event.is_some() {
            responses.push(response);
        }
    }
    responses
}

async fn wait_for_blocked_event_delivery_sealers(
    pool: &PgPool,
    application_name: &str,
    expected: i64,
) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let blocked = sqlx::query_scalar!(
            r#"
            SELECT COUNT(*)::bigint AS "count!"
            FROM pg_stat_activity
            WHERE datname = current_database()
              AND pid <> pg_backend_pid()
              AND application_name = $1
              AND wait_event_type = 'Lock'
              AND query LIKE '%run_event_delivery_state%'
              AND query LIKE '%FOR UPDATE%'
            "#,
            application_name,
        )
        .fetch_one(pool)
        .await
        .expect("inspect blocked durable event-delivery sealers");
        if blocked >= expected {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "expected {expected} blocked durable event-delivery sealers, observed {blocked}",
        );
        sleep(Duration::from_millis(10)).await;
    }
}

async fn event_oracle(
    run_count: usize,
) -> Option<(
    EventOracle,
    pb::run_event_service_client::RunEventServiceClient<tonic::transport::Channel>,
)> {
    assert!(run_count > 0);
    let application_name = format!("athena-run-event-oracle-{}", Uuid::new_v4().simple());
    let acquisitions = Arc::new(AtomicUsize::new(0));
    let pool = event_oracle_pool(&application_name, acquisitions.clone()).await?;
    let store = PgCoreControlStore::new(pool.clone());
    let fixture = seed_fixture(&pool).await;
    let safety = ExpansionSafetyLimits::default();
    let mut run_ids = Vec::with_capacity(run_count);
    for _ in 0..run_count {
        run_ids.push(create_parent_run(&store, &fixture, safety).await);
    }
    let starting_event_sequences = store
        .get_run_event_high_waters(&run_ids)
        .await
        .expect("capture committed lifecycle journal heads")
        .into_iter()
        .map(|high_water| (high_water.run_id, high_water.available_sequence))
        .collect::<BTreeMap<_, _>>();
    assert_eq!(starting_event_sequences.len(), run_ids.len());
    assert!(
        starting_event_sequences
            .values()
            .all(|sequence| *sequence > 0),
        "prepared Runs retain their committed lifecycle journal prefix",
    );

    let auth = AuthConfig::default();
    let (token, _) =
        athena_control_api::auth_routes::issue_browser_session(&pool, &auth, fixture.user_id)
            .await
            .expect("issue Run-event Proto oracle session");
    let runtime = RuntimePlaneState::default();
    let notifications =
        athena_control_api::session_fanout::SessionStreamFanout::new(pool.clone(), runtime.clone())
            .start_listener()
            .await
            .expect("start production notification listener");
    let router = run_api_services_from_parts(
        athena_core_control::references::ReferenceUrls::new("https://frontend.example").unwrap(),
        store.clone(),
        runtime.clone(),
        core_edition(),
        None,
        Default::default(),
        new_response_waiters(),
        safety,
        60,
        DataPlaneState::default(),
        auth,
        60,
    )
    .into_axum_router();
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind Run-event Proto oracle");
    let address = listener.local_addr().expect("Run-event Proto address");
    let server = tokio::spawn(async move {
        axum::serve(listener, router)
            .await
            .expect("serve Run-event Proto oracle");
    });
    let endpoint = format!("http://{address}");
    let client = pb::run_event_service_client::RunEventServiceClient::connect(endpoint.clone())
        .await
        .expect("connect generated Run-event client");
    Some((
        EventOracle {
            application_name,
            pool,
            store,
            token,
            endpoint,
            run_ids,
            starting_event_sequences,
            acquisitions,
            user_id: fixture.user_id,
            lab_id: fixture.lab_id,
            runtime,
            notifications,
            server,
        },
        client,
    ))
}

#[tokio::test]
async fn proto_event_watch_is_idle_until_its_run_changes_and_resumes_without_replay() {
    let Some((oracle, mut client)) = event_oracle(2).await else {
        return;
    };
    let run_id = oracle.run_ids[0];
    let mut request = event_watch_request(&[run_id], "scoped-wake");
    request.start = pb::RunEventWatchStart::Latest.into();
    let mut watch = client
        .watch_run_events(human_request(request.clone(), &oracle.token))
        .await
        .unwrap()
        .into_inner();
    watch.message().await.unwrap().unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    let idle = oracle.acquisitions.load(Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert_eq!(
        oracle.acquisitions.load(Ordering::SeqCst),
        idle,
        "an idle event watch must not poll the database every 100ms"
    );
    append_named_log(&oracle, oracle.run_ids[1], "scoped-wake", "unrelated").await;
    let unrelated = oracle.acquisitions.load(Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(
        oracle.acquisitions.load(Ordering::SeqCst),
        unrelated,
        "an unrelated Run must not trigger authorized journal reads"
    );
    let first = append_named_log(&oracle, run_id, "scoped-wake", "first").await;
    let delivered = tokio::time::timeout(Duration::from_secs(2), watch.message())
        .await
        .expect("commit notification must wake the stream before recovery")
        .unwrap()
        .unwrap();
    assert_eq!(delivered.event.as_ref().unwrap().event_id, first.id as u64);
    drop(watch);
    let second = append_named_log(&oracle, run_id, "scoped-wake", "while disconnected").await;
    request.start = pb::RunEventWatchStart::Unspecified.into();
    request.resume_token = Some(delivered.resume_token);
    let mut resumed = client
        .watch_run_events(human_request(request, &oracle.token))
        .await
        .unwrap()
        .into_inner();
    assert!(resumed.message().await.unwrap().unwrap().event.is_none());
    let recovered = tokio::time::timeout(Duration::from_secs(2), resumed.message())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(recovered.event.unwrap().event_id, second.id as u64);
    assert!(
        tokio::time::timeout(Duration::from_millis(200), resumed.message())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn proto_event_watch_recovers_a_missed_hint_with_the_existing_cursor() {
    let Some((oracle, mut client)) = event_oracle(1).await else {
        return;
    };
    let mut request = event_watch_request(&oracle.run_ids, "lost-hint");
    request.start = pb::RunEventWatchStart::Latest.into();
    let mut watch = client
        .watch_run_events(human_request(request, &oracle.token))
        .await
        .unwrap()
        .into_inner();
    watch.message().await.unwrap().unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    oracle.notifications.abort();
    let committed = append_named_log(&oracle, oracle.run_ids[0], "lost-hint", "durable").await;
    let recovered = tokio::time::timeout(Duration::from_secs(7), watch.message())
        .await
        .expect("bounded recovery must read a committed event even without its hint")
        .unwrap()
        .unwrap();
    assert_eq!(recovered.event.unwrap().event_id, committed.id as u64);
    assert!(
        tokio::time::timeout(Duration::from_millis(200), watch.message())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn proto_event_watch_rechecks_revoked_authority_without_a_journal_write() {
    let Some((oracle, mut client)) = event_oracle(1).await else {
        return;
    };
    test_support::require_explicit_lab_membership(&oracle.pool, oracle.lab_id, oracle.user_id)
        .await;
    let mut request = event_watch_request(&oracle.run_ids, "revocation");
    request.start = pb::RunEventWatchStart::Latest.into();
    let mut watch = client
        .watch_run_events(human_request(request, &oracle.token))
        .await
        .unwrap()
        .into_inner();
    watch.message().await.unwrap().unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    sqlx::query!(
        "DELETE FROM lab_members WHERE lab_id = $1 AND user_id = $2",
        oracle.lab_id,
        oracle.user_id,
    )
    .execute(&oracle.pool)
    .await
    .unwrap();
    let denied = tokio::time::timeout(Duration::from_secs(7), watch.message())
        .await
        .expect("idle streams must recheck current authority within the recovery bound")
        .expect_err("revoked membership must end the watch");
    assert_eq!(denied.code(), Code::PermissionDenied);
}

#[tokio::test]
async fn proto_event_watch_drains_multiple_pages_without_waiting_for_another_hint() {
    let Some((oracle, mut client)) = event_oracle(1).await else {
        return;
    };
    let run_id = oracle.run_ids[0];
    // One committed batch exceeds the watch page size and produces one coalesced hint.
    sqlx::query!(
        "WITH head AS (UPDATE run_event_heads SET available_sequence = available_sequence + 600, \
         policy_pending = true WHERE run_id = $1 RETURNING available_sequence) \
         INSERT INTO events (run_id, run_sequence, event_type, event_name, payload) \
         SELECT $1, head.available_sequence - 600 + ordinal, 'log', 'many-pages', \
         '{\"level\":\"info\",\"message\":\"page\",\"source\":\"test\"}'::jsonb \
         FROM head CROSS JOIN generate_series(1, 600) AS ordinal",
        run_id,
    )
    .execute(&oracle.pool)
    .await
    .unwrap();
    let mut watch = client
        .watch_run_events(human_request(
            event_watch_request(&[run_id], "many-pages"),
            &oracle.token,
        ))
        .await
        .unwrap()
        .into_inner();
    assert!(watch.message().await.unwrap().unwrap().event.is_none());
    let events = tokio::time::timeout(
        Duration::from_secs(4),
        read_visible_event_watch_responses(&mut watch, 600),
    )
    .await
    .expect("a full page must immediately continue durable replay");
    assert_eq!(events.len(), 600);
    for pair in events.windows(2) {
        assert_eq!(
            pair[1].event.as_ref().unwrap().run_sequence,
            pair[0].event.as_ref().unwrap().run_sequence + 1
        );
    }
}

async fn append_named_log(
    oracle: &EventOracle,
    run_id: Uuid,
    event_name: &str,
    message: &str,
) -> athena_core_control_service::store::EventProjectionRow {
    oracle
        .store
        .append_event(
            &format!("run-api-journal-oracle:{}", Uuid::new_v4()),
            EventAppend {
                run_id,
                execution_attempt_id: None,
                event_type: "log".to_string(),
                event_name: Some(event_name.to_string()),
                node_id: None,
                payload: json!({
                    "level": "info",
                    "message": message,
                    "source": "run-api-pg"
                }),
            },
        )
        .await
        .expect("append named Run log")
        .event
}

fn event_watch_request(run_ids: &[Uuid], event_name: &str) -> pb::WatchRunEventsRequest {
    pb::WatchRunEventsRequest {
        run_ids: run_ids.iter().map(Uuid::to_string).collect(),
        event_types: vec![pb::RunEventType::Log as i32],
        event_name: Some(event_name.to_string()),
        node_id: None,
        resume_token: None,
        start: pb::RunEventWatchStart::Beginning as i32,
    }
}

#[tokio::test]
async fn browser_preview_and_runtime_agree_on_cache_reuse_and_recheck_deleted_outputs() {
    let Some(pool) = connect().await else {
        return;
    };
    let store = PgCoreControlStore::new(pool.clone());
    let fixture = seed_fixture(&pool).await;
    let router = browser_launch_router(store.clone());
    let token = issue_browser_token(&pool, fixture.user_id).await;
    let body = browser_launch_body(&fixture, "preview-cache-resolution");

    async fn preview(router: &axum::Router, fixture: &Fixture, token: &str, body: &Value) -> Value {
        let response = post_browser_launch(router, fixture, token, "/preview", body).await;
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), 2 * 1024 * 1024)
            .await
            .expect("read preview");
        let payload: Value = serde_json::from_slice(&bytes).expect("preview JSON");
        assert_eq!(status, StatusCode::OK, "{payload}");
        payload["nodes"][0].clone()
    }

    let missing = preview(&router, &fixture, &token, &body).await;
    assert_eq!(missing["resolution"], "executed");
    assert_eq!(missing["reason"], "cache miss");
    let safety = ExpansionSafetyLimits::default();
    let runtime = RuntimePlaneState::default();
    let coordinator = spawn_run_coordinator(
        athena_control_api::data_plane::DataPlaneState::default(),
        store.clone(),
        runtime.clone(),
        athena_control_api::edition::core_edition().limits,
        RunEngineConfig {
            max_concurrent_ticks: 2,
            poll_interval: Duration::from_millis(20),
            lease_ttl: std::time::Duration::from_secs(15),
            idle_recheck: std::time::Duration::from_millis(50),
            expansion_safety: safety,
        },
    );
    let policy_evaluator = spawn_test_policy_evaluator(store.clone(), runtime.clone());
    let source_run_id = create_parent_run(&store, &fixture, safety).await;
    wake_scheduler(&runtime);
    let source = wait_for_attempt(
        &store,
        source_run_id,
        PARENT_NODE_ID,
        AttemptStatus::PendingPlacement,
    )
    .await;
    assert_eq!(source.resolution.as_deref(), Some("executed"));
    assert_eq!(
        source.effective_cache_key.as_deref(),
        missing["source"]["effective_cache_key"].as_str()
    );
    let published = complete_artifact_output(&store, &fixture, &source, 1, "result").await;

    let hit = preview(&router, &fixture, &token, &body).await;
    assert_eq!(hit["resolution"], "cached");
    assert_eq!(
        hit["source"]["execution_output_id"],
        json!(published.execution_output_id)
    );
    let target_run_id = create_parent_run(&store, &fixture, safety).await;
    wake_scheduler(&runtime);
    let target = wait_for_attempt(
        &store,
        target_run_id,
        PARENT_NODE_ID,
        AttemptStatus::Succeeded,
    )
    .await;
    assert_eq!(target.resolution.as_deref(), Some("cached"));
    assert_eq!(target.effective_cache_key, source.effective_cache_key);
    let reused = store
        .list_execution_outputs(target_run_id, Some(PARENT_NODE_ID), false)
        .await
        .unwrap();
    assert_eq!(reused.len(), 1);
    assert_eq!(
        reused[0].output_generation_id,
        published.output_generation_id
    );
    assert_eq!(
        reused[0].source_execution_output_id,
        Some(published.execution_output_id)
    );

    let mut forced_body = body.clone();
    forced_body["run_profile"] = json!({
        "source": "inline",
        "document": {"execution": {"overrides": [
            {"node": PARENT_NODE_ID, "resolution": {"mode": "RESOLUTION_MODE_EXECUTE"}}
        ]}},
    });
    let forced = preview(&router, &fixture, &token, &forced_body).await;
    assert_eq!(forced["resolution"], "executed");
    assert_eq!(forced["reason"], "forced execute");

    // A preview is advisory: execution must recheck the current output set.
    assert_eq!(
        preview(&router, &fixture, &token, &body).await["resolution"],
        "cached"
    );
    store
        .tombstone_execution_outputs(
            &format!("preview-source-delete-{}", Uuid::new_v4()),
            vec![published.execution_output_id, reused[0].execution_output_id],
            "preview cache changed before execution".into(),
        )
        .await
        .expect("delete cached outputs between preview and execution");
    let fallback_run_id = create_parent_run(&store, &fixture, safety).await;
    wake_scheduler(&runtime);
    let fallback = wait_for_attempt(
        &store,
        fallback_run_id,
        PARENT_NODE_ID,
        AttemptStatus::PendingPlacement,
    )
    .await;
    assert_eq!(fallback.resolution.as_deref(), Some("executed"));
    assert!(store
        .list_execution_outputs(fallback_run_id, Some(PARENT_NODE_ID), false)
        .await
        .unwrap()
        .is_empty());
    runtime.shutdown.cancel();
    coordinator.await.expect("stop resolution test coordinator");
    policy_evaluator
        .await
        .expect("stop resolution test policy evaluator");
}

fn empty_profile_spec() -> pb::RunProfileSpec {
    pb::RunProfileSpec {
        config_overrides: Vec::new(),
        execution: None,
        gate_policy: Some(pb::GatePolicy { gates: Vec::new() }),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn public_run_api_action_launch_recovery_result_and_metric_oracle() {
    let Some(pool) = connect().await else {
        return;
    };
    let store = PgCoreControlStore::new(pool.clone());
    let fixture = seed_fixture(&pool).await;
    test_support::require_explicit_lab_membership(&pool, fixture.lab_id, fixture.user_id).await;
    let safety = ExpansionSafetyLimits::default();
    let runtime = RuntimePlaneState::default();
    let notifications =
        athena_control_api::session_fanout::SessionStreamFanout::new(pool.clone(), runtime.clone())
            .start_listener()
            .await
            .expect("start production notification listener");
    let coordinator = spawn_run_coordinator(
        athena_control_api::data_plane::DataPlaneState::default(),
        store.clone(),
        runtime.clone(),
        athena_control_api::edition::core_edition().limits,
        RunEngineConfig {
            max_concurrent_ticks: 2,
            poll_interval: Duration::from_millis(20),
            lease_ttl: std::time::Duration::from_secs(15),
            idle_recheck: std::time::Duration::from_millis(50),
            expansion_safety: safety,
        },
    );
    let policy_evaluator = spawn_test_policy_evaluator(store.clone(), runtime.clone());

    let parent_run_id = create_parent_run(&store, &fixture, safety).await;
    wake_scheduler(&runtime);
    let parent = wait_for_attempt(
        &store,
        parent_run_id,
        PARENT_NODE_ID,
        AttemptStatus::PendingPlacement,
    )
    .await;
    let first_parent_lease = claim_and_start(&store, &fixture, &parent, 1, "parent-first").await;

    // URL signing is local; these credentials and endpoints are test-only.
    let read_data_plane = DataPlaneState::from_pairs(
        [
            ("MANAGED_ARTIFACT_STORE_PROVIDER", "s3"),
            ("MANAGED_ARTIFACT_STORE_S3_BUCKET", "run-read-test"),
            (
                "MANAGED_ARTIFACT_STORE_S3_ENDPOINT_URL",
                "http://127.0.0.1:9",
            ),
            (
                "MANAGED_ARTIFACT_STORE_S3_RUNNER_ENDPOINT_URL",
                "http://127.0.0.1:9",
            ),
            ("MANAGED_ARTIFACT_STORE_S3_ACCESS_KEY_ID", "test-access"),
            ("MANAGED_ARTIFACT_STORE_S3_SECRET_ACCESS_KEY", "test-secret"),
        ]
        .into_iter()
        .map(|(key, value)| (key.into(), value.into()))
        .collect(),
    );
    let run_services = run_api_services_from_parts(
        athena_core_control::references::ReferenceUrls::new("https://frontend.example").unwrap(),
        store.clone(),
        runtime.clone(),
        core_edition(),
        None,
        Default::default(),
        new_response_waiters(),
        safety,
        60,
        read_data_plane.clone(),
        AuthConfig::default(),
        60,
    );
    let block_worker = BlockWorkerGrpcAdapter::new(
        store.clone(),
        runtime.clone(),
        core_edition(),
        read_data_plane.clone(),
        60,
    );
    let router =
        with_run_and_block_worker_grpc_services(axum::Router::new(), run_services, block_worker);
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind Run API test server");
    let address = listener.local_addr().expect("Run API test address");
    let server = tokio::spawn(async move {
        axum::serve(listener, router)
            .await
            .expect("serve Run API oracle");
    });
    let mut client = pb::run_service_client::RunServiceClient::connect(format!("http://{address}"))
        .await
        .expect("connect generated Run client");
    let mut event_client =
        pb::run_event_service_client::RunEventServiceClient::connect(format!("http://{address}"))
            .await
            .expect("connect generated Run event client");
    let mut block_worker =
        block_pb::block_worker_service_client::BlockWorkerServiceClient::connect(format!(
            "http://{address}"
        ))
        .await
        .expect("connect generated Block worker client");

    let launch = launch_request(&fixture, "candidate-a");
    let unauthenticated = client
        .launch_run(launch.clone())
        .await
        .expect_err("launch without the action capability must fail");
    assert_eq!(unauthenticated.code(), Code::Unauthenticated);

    sqlx::query!(
        "UPDATE compute_endpoint_backends SET lane_limit = 1 WHERE id = $1",
        fixture.compute_endpoint_backend_id,
    )
    .execute(&pool)
    .await
    .expect("constrain parent lane for the queued-child oracle");
    let mut queued_launch = launch_request(&fixture, "queued-child");
    queued_launch.idempotency_key =
        "search:generation-0:candidate-queued-child:rollout-0".to_string();
    let queued_child = client
        .launch_run(action_request(queued_launch, &first_parent_lease))
        .await
        .expect("one-lane child launch must enter the ordinary placement queue")
        .into_inner();
    let queued_child_run_id = Uuid::parse_str(&queued_child.run_id).expect("queued child Run UUID");
    let queued_child_attempt = wait_for_attempt(
        &store,
        queued_child_run_id,
        CHILD_NODE_ID,
        AttemptStatus::PendingPlacement,
    )
    .await;
    assert_eq!(
        queued_child_attempt.compute_pool_id,
        Some(fixture.compute_pool_id),
        "action-created child nodes use the same pool queue as ordinary DAG nodes"
    );
    client
        .kill_run(action_request(
            pb::KillRunRequest {
                run_id: queued_child.run_id,
                idempotency_key: "kill:queued-child-oracle".to_string(),
            },
            &first_parent_lease,
        ))
        .await
        .expect("close queued child oracle Run");

    let (alternate_pool_id, _, _) =
        seed_personal_process_pool(&pool, &fixture, "child-evaluations").await;
    let mut cross_pool_launch = launch.clone();
    cross_pool_launch.idempotency_key =
        "search:generation-0:candidate-cross-pool:rollout-0".to_string();
    cross_pool_launch.profile = Some(pb::RunProfileSelection {
        selection: Some(pb::run_profile_selection::Selection::InlineProfile(
            pb::InlineRunProfile {
                spec: Some(pb::RunProfileSpec {
                    config_overrides: Vec::new(),
                    execution: Some(execution_pb::WorkflowLaunchPolicy {
                        defaults: Some(execution_pb::NodeLaunchPolicy {
                            pool: Some(execution_pb::ComputePoolRef {
                                scope: execution_pb::ComputePoolScope::Personal as i32,
                                name: "child-evaluations".to_string(),
                            }),
                            resolution: None,
                            code_transport: None,
                            placement: None,
                        }),
                        overrides: Vec::new(),
                    }),
                    gate_policy: Some(pb::GatePolicy { gates: Vec::new() }),
                }),
            },
        )),
    });
    let cross_pool = client
        .launch_run(action_request(cross_pool_launch, &first_parent_lease))
        .await
        .expect("child targeted to a free pool must not inherit the occupied parent pool")
        .into_inner();
    let cross_pool_run_id = Uuid::parse_str(&cross_pool.run_id).expect("cross-pool Run UUID");
    let cross_pool_attempt = wait_for_attempt(
        &store,
        cross_pool_run_id,
        CHILD_NODE_ID,
        AttemptStatus::PendingPlacement,
    )
    .await;
    assert_eq!(
        cross_pool_attempt.compute_pool_id,
        Some(alternate_pool_id),
        "launch admission and ordinary dispatch must resolve the same child pool"
    );
    client
        .kill_run(action_request(
            pb::KillRunRequest {
                run_id: cross_pool.run_id,
                idempotency_key: "kill:cross-pool-oracle".to_string(),
            },
            &first_parent_lease,
        ))
        .await
        .expect("close cross-pool oracle Run");

    sqlx::query!(
        "UPDATE compute_endpoint_backends SET lane_limit = NULL WHERE id = $1",
        fixture.compute_endpoint_backend_id,
    )
    .execute(&pool)
    .await
    .expect("restore unbounded test capacity");

    let created = client
        .launch_run(action_request(launch.clone(), &first_parent_lease))
        .await
        .expect("launch independent child Run")
        .into_inner();
    let child_run_id = Uuid::parse_str(&created.run_id).expect("child Run UUID");
    assert_ne!(
        child_run_id, cross_pool_run_id,
        "one active action capability must launch multiple distinct child Runs sequentially"
    );
    assert_eq!(
        cross_pool.lab_id, created.lab_id,
        "every action-scoped launch must derive the same lab from the parent attempt"
    );
    assert_eq!(created.lab_id, fixture.lab_id.to_string());
    let published = match created
        .launch_source
        .expect("durable launch source")
        .source
        .expect("launch source variant")
    {
        pb::run_launch_source::Source::Published(source) => source,
        other => panic!("expected exact published source, got {other:?}"),
    };
    assert_eq!(published.repo_url, fixture.repo_url);
    assert_eq!(published.resolved_commit_sha, fixture.commit_sha);
    assert_eq!(
        published.requested_ref,
        Some(
            pb::published_run_launch_source::RequestedRef::RequestedCommitSha(
                fixture.commit_sha.clone()
            )
        )
    );

    sqlx::query!(
        "UPDATE runs SET status = 'created', started_at = NULL WHERE id = $1",
        child_run_id,
    )
    .execute(&pool)
    .await
    .expect("recreate committed launch before its start command");
    sqlx::query!(
        "DELETE FROM core_control_idempotency_keys \
         WHERE request_id = $1 AND command_kind = 'transition_run_status'",
        format!("run-api:launch-start:{child_run_id}"),
    )
    .execute(&pool)
    .await
    .expect("remove the start command that was never sent in the lost-response fixture");
    let immediate_replay = client
        .launch_run(action_request(launch.clone(), &first_parent_lease))
        .await
        .expect("replay must finish a committed launch whose start response was lost")
        .into_inner();
    assert_eq!(immediate_replay.run_id, created.run_id);
    assert_eq!(immediate_replay.status, pb::RunStatus::Running as i32);
    assert_eq!(
        store
            .get_run_status(child_run_id)
            .await
            .expect("read replay-started Run status"),
        RunStatus::Running
    );

    let conflict = client
        .launch_run(action_request(
            launch_request(&fixture, "candidate-b"),
            &first_parent_lease,
        ))
        .await
        .expect_err("changed request must conflict");
    assert_eq!(conflict.code(), Code::AlreadyExists);
    assert_eq!(rpc_error_reason(&conflict), "idempotency_conflict");

    let lineage = sqlx::query!(
        "SELECT parent_run_id, parent_node_id, parent_execution_attempt_id \
         FROM runs WHERE id = $1",
        child_run_id
    )
    .fetch_one(&pool)
    .await
    .expect("read child Run lineage");
    assert_eq!(lineage.parent_run_id, Some(parent_run_id));
    assert_eq!(lineage.parent_node_id.as_deref(), Some(PARENT_NODE_ID));
    assert_eq!(
        lineage.parent_execution_attempt_id,
        Some(parent.execution_attempt_id)
    );

    let child = wait_for_attempt(
        &store,
        child_run_id,
        CHILD_NODE_ID,
        AttemptStatus::PendingPlacement,
    )
    .await;
    let expected_candidate: Value = serde_json::from_str(&format!(
        r#"{{"label":"candidate-a","large_integer":{HUGE_INTEGER}}}"#
    ))
    .expect("exact candidate value");
    assert_eq!(
        child
            .node_inputs
            .as_ref()
            .and_then(|inputs| inputs.get("candidate")),
        Some(
            &serde_json::to_value(athena_core_control::runtime_input::RuntimeInput::NewValue(
                athena_core_control::logical_value::LogicalValue::from_exact_json(
                    &expected_candidate
                )
                .unwrap(),
            ),)
            .unwrap()
        ),
        "arbitrary-size launch integers survive typed admission and persistence"
    );

    sqlx::query!(
        "UPDATE runs SET held_nodes = $2 WHERE id = $1",
        child_run_id,
        json!({"manual-hold": {"source": "test","review_id":"hold-1"}}),
    )
    .execute(&pool)
    .await
    .expect("seed held node for transactional action mutation");
    let release_request = pb::ReleaseHeldNodesRequest {
        expected_review_ids: [("manual-hold".into(), "hold-1".into())].into(),
        run_id: child_run_id.to_string(),
        idempotency_key: "release:current-action".to_string(),
        node_ids: vec!["manual-hold".to_string()],
        input_json: None,
    };
    let released = client
        .release_held_nodes(action_request(release_request.clone(), &first_parent_lease))
        .await
        .expect("current action fence releases held node")
        .into_inner();
    assert!(released.held_node_ids.is_empty());
    let released_resource_version = released.resource_version;

    store
        .release_attempt_claim(
            &format!("run-api-parent-release-{}", Uuid::new_v4()),
            parent.execution_attempt_id,
            AttemptClaimRelease {
                identity: first_parent_lease.identity.clone(),
                retryable: true,
                reason: "test parent process restart".to_string(),
                details: None,
                observed_at: chrono::Utc::now(),
            },
        )
        .await
        .expect("requeue parent action");
    sqlx::query!(
        "UPDATE compute_endpoints SET connection_generation = 2 WHERE id = $1",
        fixture.compute_endpoint_id
    )
    .execute(&pool)
    .await
    .expect("advance endpoint connection generation");
    let requeued_parent = wait_for_attempt(
        &store,
        parent_run_id,
        PARENT_NODE_ID,
        AttemptStatus::PendingPlacement,
    )
    .await;
    let retry_parent_lease =
        claim_and_start(&store, &fixture, &requeued_parent, 2, "parent-retry").await;

    let retry_replay = client
        .launch_run(action_request(launch, &retry_parent_lease))
        .await
        .expect("recover child Run after parent retry")
        .into_inner();
    assert_eq!(retry_replay.run_id, child_run_id.to_string());
    let recovered = client
        .get_run(action_request(
            pb::GetRunRequest {
                run_id: child_run_id.to_string(),
            },
            &retry_parent_lease,
        ))
        .await
        .expect("recover child Run handle")
        .into_inner();
    assert_eq!(recovered.run_id, child_run_id.to_string());

    let mut watch = client
        .watch_runs(action_request(
            pb::WatchRunsRequest {
                run_ids: vec![child_run_id.to_string()],
            },
            &retry_parent_lease,
        ))
        .await
        .expect("watch child Run")
        .into_inner();
    let initial = tokio::time::timeout(Duration::from_secs(5), watch.message())
        .await
        .expect("initial watch timeout")
        .expect("initial watch status")
        .expect("initial watch response");
    let initial_version = match initial.update {
        Some(pb::watch_runs_response::Update::Snapshot(snapshot)) => {
            assert_eq!(snapshot.run_id, child_run_id.to_string());
            assert!(snapshot.resource_version > 0);
            snapshot.resource_version
        }
        other => panic!("expected initial Run snapshot, got {other:?}"),
    };
    let barrier = tokio::time::timeout(Duration::from_secs(5), watch.message())
        .await
        .expect("watch barrier timeout")
        .expect("watch barrier status")
        .expect("watch barrier response");
    assert!(matches!(
        barrier.update,
        Some(pb::watch_runs_response::Update::SnapshotComplete(_))
    ));

    store
        .append_event(
            &format!("run-api-reward-first-{}", Uuid::new_v4()),
            EventAppend {
                run_id: child_run_id,
                execution_attempt_id: Some(child.execution_attempt_id),
                event_type: "metric".to_string(),
                event_name: Some("reward".to_string()),
                node_id: Some(CHILD_NODE_ID.to_string()),
                payload: json!({"value": 0.25}),
            },
        )
        .await
        .expect("append first reward while child is running");
    store
        .append_event(
            &format!("run-api-reward-latest-{}", Uuid::new_v4()),
            EventAppend {
                run_id: child_run_id,
                execution_attempt_id: Some(child.execution_attempt_id),
                event_type: "metric".to_string(),
                event_name: Some("reward".to_string()),
                node_id: Some(CHILD_NODE_ID.to_string()),
                payload: json!({"value": 0.875}),
            },
        )
        .await
        .expect("append latest reward while child is running");

    let mut expected_event_ids = Vec::new();
    let mut expected_event_sequences = BTreeMap::new();
    for index in 0..7 {
        let event = store
            .append_event(
                &format!("run-api-page-event-{index}-{}", Uuid::new_v4()),
                EventAppend {
                    run_id: child_run_id,
                    execution_attempt_id: Some(child.execution_attempt_id),
                    event_type: "progress".to_string(),
                    event_name: Some("page".to_string()),
                    node_id: Some(CHILD_NODE_ID.to_string()),
                    payload: json!({"current": index, "total": 7}),
                },
            )
            .await
            .expect("append pagination oracle event while child is running");
        let event_id = event.event.id as u64;
        expected_event_ids.push(event_id);
        expected_event_sequences.insert(event_id, event.event.run_sequence as u64);
    }

    let unrelated_run_id = create_parent_run(&store, &fixture, safety).await;
    event_client
        .query_run_events(action_request(
            pb::QueryRunEventsRequest {
                run_ids: vec![unrelated_run_id.to_string()],
                event_types: Vec::new(),
                event_name: None,
                node_id: None,
                order: pb::RunEventOrder::Ascending as i32,
                page: Some(common_pb::PageRequest {
                    page_size: 10,
                    page_token: None,
                }),
            },
            &retry_parent_lease,
        ))
        .await
        .expect("action can read another same-lab Run journal");
    store
        .request_run_kill(
            &format!("run-api-unrelated-cleanup-{}", Uuid::new_v4()),
            unrelated_run_id,
        )
        .await
        .expect("close unrelated authorization fixture");

    let mut fixed_snapshot_ids = Vec::new();
    for index in 0..3 {
        let event = store
            .append_event(
                &format!("run-api-fixed-snapshot-{index}-{}", Uuid::new_v4()),
                EventAppend {
                    run_id: child_run_id,
                    execution_attempt_id: Some(child.execution_attempt_id),
                    event_type: "progress".to_string(),
                    event_name: Some("fixed-snapshot".to_string()),
                    node_id: Some(CHILD_NODE_ID.to_string()),
                    payload: json!({"current": index, "total": 4}),
                },
            )
            .await
            .expect("append fixed-snapshot event");
        fixed_snapshot_ids.push(event.event.id as u64);
    }
    let fixed_first = event_client
        .query_run_events(action_request(
            pb::QueryRunEventsRequest {
                run_ids: vec![child_run_id.to_string()],
                event_types: vec![pb::RunEventType::Progress as i32],
                event_name: Some("fixed-snapshot".to_string()),
                node_id: None,
                order: pb::RunEventOrder::Ascending as i32,
                page: Some(common_pb::PageRequest {
                    page_size: 1,
                    page_token: None,
                }),
            },
            &retry_parent_lease,
        ))
        .await
        .expect("capture fixed Run-event query snapshot")
        .into_inner();
    assert_eq!(
        fixed_first
            .events
            .iter()
            .map(|event| event.event_id)
            .collect::<Vec<_>>(),
        fixed_snapshot_ids[..1],
    );
    let fixed_cursor = fixed_first
        .page
        .and_then(|page| page.next_page_token)
        .expect("fixed snapshot cursor");
    assert!(fixed_cursor.starts_with("re1."));

    let post_snapshot = store
        .append_event(
            &format!("run-api-post-snapshot-{}", Uuid::new_v4()),
            EventAppend {
                run_id: child_run_id,
                execution_attempt_id: Some(child.execution_attempt_id),
                event_type: "progress".to_string(),
                event_name: Some("fixed-snapshot".to_string()),
                node_id: Some(CHILD_NODE_ID.to_string()),
                payload: json!({"current": 3, "total": 4}),
            },
        )
        .await
        .expect("append event after fixed snapshot capture");
    let fixed_second = event_client
        .query_run_events(action_request(
            pb::QueryRunEventsRequest {
                run_ids: vec![child_run_id.to_string()],
                event_types: vec![pb::RunEventType::Progress as i32],
                event_name: Some("fixed-snapshot".to_string()),
                node_id: None,
                order: pb::RunEventOrder::Ascending as i32,
                page: Some(common_pb::PageRequest {
                    page_size: 10,
                    page_token: Some(fixed_cursor.clone()),
                }),
            },
            &retry_parent_lease,
        ))
        .await
        .expect("continue fixed Run-event query snapshot")
        .into_inner();
    assert_eq!(
        fixed_second
            .events
            .iter()
            .map(|event| event.event_id)
            .collect::<Vec<_>>(),
        fixed_snapshot_ids[1..],
    );
    assert!(
        fixed_second
            .events
            .iter()
            .all(|event| event.event_id != post_snapshot.event.id as u64),
        "events committed after cursor capture stay outside the fixed snapshot",
    );

    let scope_mismatch = event_client
        .query_run_events(action_request(
            pb::QueryRunEventsRequest {
                run_ids: vec![child_run_id.to_string()],
                event_types: vec![pb::RunEventType::Progress as i32],
                event_name: Some("different-scope".to_string()),
                node_id: None,
                order: pb::RunEventOrder::Ascending as i32,
                page: Some(common_pb::PageRequest {
                    page_size: 10,
                    page_token: Some(fixed_cursor),
                }),
            },
            &retry_parent_lease,
        ))
        .await
        .expect_err("cursor scope mismatch");
    assert_eq!(scope_mismatch.code(), Code::FailedPrecondition);
    assert_eq!(
        rpc_error_reason(&scope_mismatch),
        "page_token_scope_mismatch"
    );
    let invalid_cursor = event_client
        .query_run_events(action_request(
            pb::QueryRunEventsRequest {
                run_ids: vec![child_run_id.to_string()],
                event_types: Vec::new(),
                event_name: None,
                node_id: None,
                order: pb::RunEventOrder::Ascending as i32,
                page: Some(common_pb::PageRequest {
                    page_size: 10,
                    page_token: Some("re1.invalid.invalid".to_string()),
                }),
            },
            &retry_parent_lease,
        ))
        .await
        .expect_err("invalid signed cursor");
    assert_eq!(invalid_cursor.code(), Code::InvalidArgument);
    assert_eq!(rpc_error_reason(&invalid_cursor), "invalid_page_token");

    let mut expected_multi_watch_ids = BTreeMap::<String, Vec<u64>>::new();
    for index in 0..6 {
        let (run_id, execution_attempt_id, node_id) = if index % 2 == 0 {
            (
                parent_run_id,
                retry_parent_lease.identity.execution_attempt_id,
                PARENT_NODE_ID,
            )
        } else {
            (child_run_id, child.execution_attempt_id, CHILD_NODE_ID)
        };
        let event = store
            .append_event(
                &format!("run-api-multi-watch-{index}-{}", Uuid::new_v4()),
                EventAppend {
                    run_id,
                    execution_attempt_id: Some(execution_attempt_id),
                    event_type: "progress".to_string(),
                    event_name: Some("multi-watch-reconnect".to_string()),
                    node_id: Some(node_id.to_string()),
                    payload: json!({"current": index, "total": 8}),
                },
            )
            .await
            .expect("append multi-Run watch event");
        expected_multi_watch_ids
            .entry(run_id.to_string())
            .or_default()
            .push(event.event.id as u64);
    }
    let multi_watch_request = pb::WatchRunEventsRequest {
        run_ids: vec![parent_run_id.to_string(), child_run_id.to_string()],
        event_types: vec![pb::RunEventType::Progress as i32],
        event_name: Some("multi-watch-reconnect".to_string()),
        node_id: None,
        resume_token: None,
        start: pb::RunEventWatchStart::Beginning as i32,
    };
    let unauthenticated_watch = event_client
        .watch_run_events(multi_watch_request.clone())
        .await
        .expect_err("Run-event watch without a capability must fail");
    assert_eq!(unauthenticated_watch.code(), Code::Unauthenticated);

    let mut multi_watch = event_client
        .watch_run_events(action_request(
            multi_watch_request.clone(),
            &retry_parent_lease,
        ))
        .await
        .expect("start multi-Run watch from beginning")
        .into_inner();
    let initial_multi_checkpoint =
        tokio::time::timeout(Duration::from_secs(5), multi_watch.message())
            .await
            .expect("multi-Run initial checkpoint timeout")
            .expect("multi-Run initial checkpoint status")
            .expect("multi-Run initial checkpoint");
    assert!(initial_multi_checkpoint.event.is_none());
    assert!(initial_multi_checkpoint.resume_token.starts_with("re1."));
    let prefix = read_visible_event_watch_responses(&mut multi_watch, 3).await;
    let resume_token = prefix
        .last()
        .expect("multi-Run prefix")
        .resume_token
        .clone();
    drop(multi_watch);

    for index in 6..8 {
        let (run_id, execution_attempt_id, node_id) = if index % 2 == 0 {
            (
                parent_run_id,
                retry_parent_lease.identity.execution_attempt_id,
                PARENT_NODE_ID,
            )
        } else {
            (child_run_id, child.execution_attempt_id, CHILD_NODE_ID)
        };
        let event = store
            .append_event(
                &format!("run-api-multi-watch-{index}-{}", Uuid::new_v4()),
                EventAppend {
                    run_id,
                    execution_attempt_id: Some(execution_attempt_id),
                    event_type: "progress".to_string(),
                    event_name: Some("multi-watch-reconnect".to_string()),
                    node_id: Some(node_id.to_string()),
                    payload: json!({"current": index, "total": 8}),
                },
            )
            .await
            .expect("append post-disconnect multi-Run watch event");
        expected_multi_watch_ids
            .entry(run_id.to_string())
            .or_default()
            .push(event.event.id as u64);
    }

    let mut resumed_multi_watch = event_client
        .watch_run_events(action_request(
            pb::WatchRunEventsRequest {
                resume_token: Some(resume_token.clone()),
                start: pb::RunEventWatchStart::Unspecified as i32,
                ..multi_watch_request
            },
            &retry_parent_lease,
        ))
        .await
        .expect("resume multi-Run watch from its exact vector cursor")
        .into_inner();
    let resumed_multi_checkpoint =
        tokio::time::timeout(Duration::from_secs(5), resumed_multi_watch.message())
            .await
            .expect("resumed multi-Run checkpoint timeout")
            .expect("resumed multi-Run checkpoint status")
            .expect("resumed multi-Run checkpoint");
    assert!(resumed_multi_checkpoint.event.is_none());
    assert_eq!(resumed_multi_checkpoint.resume_token, resume_token);
    let suffix = read_visible_event_watch_responses(
        &mut resumed_multi_watch,
        expected_multi_watch_ids
            .values()
            .map(Vec::len)
            .sum::<usize>()
            - prefix.len(),
    )
    .await;
    let mut observed_multi_watch_ids = BTreeMap::<String, Vec<u64>>::new();
    for response in prefix.iter().chain(&suffix) {
        let event = response.event.as_ref().expect("visible event");
        observed_multi_watch_ids
            .entry(event.run_id.clone())
            .or_default()
            .push(event.event_id);
    }
    assert_eq!(
        observed_multi_watch_ids, expected_multi_watch_ids,
        "the vector cursor must preserve each Run's order without reconnect duplicates or gaps",
    );
    drop(resumed_multi_watch);

    let watch_request = pb::WatchRunEventsRequest {
        run_ids: vec![child_run_id.to_string()],
        event_types: vec![pb::RunEventType::Progress as i32],
        event_name: Some("watch-reconnect".to_string()),
        node_id: Some(CHILD_NODE_ID.to_string()),
        resume_token: None,
        start: pb::RunEventWatchStart::Latest as i32,
    };
    let mut event_watch = event_client
        .watch_run_events(action_request(watch_request.clone(), &retry_parent_lease))
        .await
        .expect("start durable Run-event watch")
        .into_inner();
    let initial = tokio::time::timeout(Duration::from_secs(5), event_watch.message())
        .await
        .expect("initial event-watch checkpoint timeout")
        .expect("initial event-watch checkpoint status")
        .expect("initial event-watch checkpoint");
    assert!(initial.event.is_none());
    let initial_checkpoint = initial.resume_token;
    assert!(initial_checkpoint.starts_with("re1."));

    let first_watched = store
        .append_event(
            &format!("run-api-watch-first-{}", Uuid::new_v4()),
            EventAppend {
                run_id: child_run_id,
                execution_attempt_id: Some(child.execution_attempt_id),
                event_type: "progress".to_string(),
                event_name: Some("watch-reconnect".to_string()),
                node_id: Some(CHILD_NODE_ID.to_string()),
                payload: json!({"current": 1, "total": 2}),
            },
        )
        .await
        .expect("append first watched Run event");
    let first_watched_id = first_watched.event.id as u64;
    let first_event = tokio::time::timeout(Duration::from_secs(5), event_watch.message())
        .await
        .expect("first watched event timeout")
        .expect("first watched event status")
        .expect("first watched event");
    let event = first_event.event.expect("first watched event payload");
    assert_eq!(event.event_id, first_watched_id);
    assert_eq!(
        event.execution_attempt_id.as_deref(),
        Some(child.execution_attempt_id.to_string().as_str()),
    );
    let resume_token = first_event.resume_token;
    assert!(resume_token.starts_with("re1."));
    assert_ne!(resume_token, initial_checkpoint);
    drop(event_watch);

    let second_watched = store
        .append_event(
            &format!("run-api-watch-second-{}", Uuid::new_v4()),
            EventAppend {
                run_id: child_run_id,
                execution_attempt_id: Some(child.execution_attempt_id),
                event_type: "progress".to_string(),
                event_name: Some("watch-reconnect".to_string()),
                node_id: Some(CHILD_NODE_ID.to_string()),
                payload: json!({"current": 2, "total": 2}),
            },
        )
        .await
        .expect("append second watched Run event");
    let second_watched_id = second_watched.event.id as u64;
    let mut resumed_watch = event_client
        .watch_run_events(action_request(
            pb::WatchRunEventsRequest {
                resume_token: Some(resume_token.clone()),
                start: pb::RunEventWatchStart::Unspecified as i32,
                ..watch_request
            },
            &retry_parent_lease,
        ))
        .await
        .expect("resume durable Run-event watch")
        .into_inner();
    let resumed_initial = tokio::time::timeout(Duration::from_secs(5), resumed_watch.message())
        .await
        .expect("resumed event-watch checkpoint timeout")
        .expect("resumed event-watch checkpoint status")
        .expect("resumed event-watch checkpoint");
    assert!(resumed_initial.event.is_none());
    let resumed_checkpoint = resumed_initial.resume_token;
    assert_eq!(
        resumed_checkpoint, resume_token,
        "reconnection must begin at the caller's exact signed checkpoint",
    );
    let resumed_event = tokio::time::timeout(Duration::from_secs(5), resumed_watch.message())
        .await
        .expect("resumed watched event timeout")
        .expect("resumed watched event status")
        .expect("resumed watched event");
    let event = resumed_event
        .event
        .expect("only the second event after reconnection");
    assert_eq!(event.event_id, second_watched_id);
    assert_ne!(event.event_id, first_watched_id);
    assert_eq!(event.run_sequence, second_watched.event.run_sequence as u64);
    assert_ne!(resumed_event.resume_token, resume_token);
    drop(resumed_watch);

    sqlx::query!(
        "UPDATE runs SET held_nodes = $2 WHERE id = $1",
        child_run_id,
        json!({"manual-hold": {"source": "test","review_id":"hold-2"}}),
    )
    .execute(&pool)
    .await
    .expect("seed held node for transactional action mutation");
    let stale_parent_lease = first_parent_lease.clone();
    let stale_release = client
        .release_held_nodes(action_request(
            pb::ReleaseHeldNodesRequest {
                expected_review_ids: [("manual-hold".into(), "hold-1".into())].into(),
                run_id: child_run_id.to_string(),
                idempotency_key: release_request.idempotency_key.clone(),
                node_ids: vec!["manual-hold".to_string()],
                input_json: None,
            },
            &stale_parent_lease,
        ))
        .await
        .expect_err("stale action fence must fail before held-node mutation");
    assert_eq!(stale_release.code(), Code::PermissionDenied);
    let held_after_stale: Option<Value> =
        sqlx::query_scalar!("SELECT held_nodes FROM runs WHERE id = $1", child_run_id)
            .fetch_one(&pool)
            .await
            .expect("read held nodes after stale action");
    assert!(
        held_after_stale
            .as_ref()
            .and_then(Value::as_object)
            .is_some_and(|held| held.contains_key("manual-hold")),
        "failed action authorization must leave the mutation untouched",
    );

    store
        .append_event(
            &format!("run-api-release-response-loss-{}", Uuid::new_v4()),
            EventAppend {
                run_id: child_run_id,
                execution_attempt_id: Some(child.execution_attempt_id),
                event_type: "progress".to_string(),
                event_name: Some("after-release-response".to_string()),
                node_id: Some(CHILD_NODE_ID.to_string()),
                payload: json!({"current": 1, "total": 1}),
            },
        )
        .await
        .expect("advance Run state after the original release response");
    let release_replay = client
        .release_held_nodes(action_request(release_request.clone(), &retry_parent_lease))
        .await
        .expect("held-node release retry preserves idempotency key")
        .into_inner();
    assert_eq!(release_replay.run_id, child_run_id.to_string());
    assert!(release_replay.held_node_ids.is_empty());
    assert_eq!(
        release_replay.resource_version, released_resource_version,
        "exact replay returns the original response projection, not later Run state",
    );

    let held = sqlx::query_scalar!("SELECT held_nodes FROM runs WHERE id = $1", child_run_id)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert!(
        held.unwrap().get("manual-hold").is_some(),
        "replay preserves the second hold"
    );
    let stale = pb::ReleaseHeldNodesRequest {
        idempotency_key: "release:stale".into(),
        ..release_request.clone()
    };
    let error = client
        .release_held_nodes(action_request(stale, &retry_parent_lease))
        .await
        .unwrap_err();
    assert!(error.message().contains("changed"), "{error}");
    let fresh_release = pb::ReleaseHeldNodesRequest {
        expected_review_ids: [("manual-hold".into(), "hold-2".into())].into(),
        idempotency_key: "release:next-occurrence".into(),
        ..release_request
    };
    let fresh = client
        .release_held_nodes(action_request(fresh_release, &retry_parent_lease))
        .await
        .unwrap()
        .into_inner();
    assert!(fresh.held_node_ids.is_empty());
    assert_ne!(fresh.resource_version, released_resource_version);

    complete_artifact_output(&store, &fixture, &child, 2, "score").await;
    wake_scheduler(&runtime);
    wait_for_run_status(&store, child_run_id, RunStatus::Succeeded).await;
    let terminal = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let response = watch
                .message()
                .await
                .expect("terminal watch status")
                .expect("terminal watch response");
            if let Some(pb::watch_runs_response::Update::Snapshot(snapshot)) = response.update {
                if snapshot.status == pb::RunStatus::Succeeded as i32 {
                    break snapshot;
                }
            }
        }
    })
    .await
    .expect("terminal watch timeout");
    assert_eq!(terminal.run_id, child_run_id.to_string());
    assert!(terminal.is_terminal);
    assert!(terminal.resource_version > initial_version);
    drop(watch);

    let result = client
        .list_run_outputs(action_request(
            pb::ListRunOutputsRequest {
                run_id: child_run_id.to_string(),
                ..Default::default()
            },
            &retry_parent_lease,
        ))
        .await
        .expect("read terminal child result")
        .into_inner();
    let outputs = match result.result {
        Some(pb::run_output_page::Result::Outputs(outputs)) => outputs,
        other => panic!("expected named child outputs, got {other:?}"),
    };
    assert_eq!(outputs.outputs.len(), 1);
    assert_eq!(outputs.outputs[0].name, "score");
    let selected = client
        .get_run_output(action_request(
            pb::GetRunOutputRequest {
                run_id: child_run_id.to_string(),
                name: "score".into(),
            },
            &retry_parent_lease,
        ))
        .await
        .expect("select one child output")
        .into_inner();
    assert_eq!(selected, outputs.outputs[0]);

    let output = outputs.outputs[0]
        .output
        .as_ref()
        .expect("score execution output");
    assert_eq!(output.run_id, child_run_id.to_string());
    assert_eq!(
        output.execution_attempt_id.as_deref(),
        None,
        "workflow result projection remains distinct from an attempt occurrence"
    );
    assert!(
        output.source_execution_output_id.is_some(),
        "workflow result preserves its exact source occurrence"
    );
    let result_execution_output_id =
        Uuid::parse_str(&output.execution_output_id).expect("result execution output UUID");
    let source_attempt_output_id = Uuid::parse_str(
        output
            .source_execution_output_id
            .as_deref()
            .expect("workflow result source occurrence"),
    )
    .expect("source execution output UUID");
    assert!(
        !athena_core_control_service::store::load_run_input_outputs(
            &pool,
            fixture.lab_id,
            &[source_attempt_output_id],
        )
        .await
        .expect("check attempt-owned source output visibility")
        .is_empty(),
        "attempt-owned occurrences are available for authorized Run input admission",
    );
    assert!(
        athena_core_control_service::store::load_run_input_outputs(
            &pool,
            Uuid::new_v4(),
            &[result_execution_output_id],
        )
        .await
        .expect("check cross-lab output visibility")
        .is_empty(),
        "a public output must remain scoped to its owning lab",
    );
    match output.value.as_ref().and_then(|value| value.kind.as_ref()) {
        Some(value_pb::value::Kind::ArtifactRef(artifact)) => {
            assert_eq!(artifact.artifact_id, fixture.result_artifact_id.to_string());
        }
        other => panic!("expected artifact score output, got {other:?}"),
    }

    let mut reuse_launch = launch_request(&fixture, "ignored-copied-value");
    reuse_launch.idempotency_key =
        "search:generation-1:candidate-from-output:rollout-0".to_string();
    reuse_launch.inputs = vec![execution_pb::NamedRuntimeInput {
        name: "candidate".to_string(),
        value: Some(execution_pb::RuntimeInput {
            source: Some(execution_pb::runtime_input::Source::ExecutionOutputId(
                result_execution_output_id.to_string(),
            )),
        }),
    }];
    let reuse = client
        .launch_run(action_request(reuse_launch, &retry_parent_lease))
        .await
        .expect("reuse artifact-valued result by its exact output occurrence")
        .into_inner();
    let reuse_run_id = Uuid::parse_str(&reuse.run_id).expect("reuse Run UUID");
    let reuse_lineage = sqlx::query!(
        "SELECT source_execution_output_id, artifact_id \
         FROM run_input_lineage \
         WHERE run_id = $1 AND input_path = '/candidate'",
        reuse_run_id,
    )
    .fetch_one(&pool)
    .await
    .expect("read exact reused-output lineage");
    assert_eq!(
        reuse_lineage.source_execution_output_id,
        Some(result_execution_output_id)
    );
    assert_eq!(
        reuse_lineage.artifact_id, None,
        "hydration must not downgrade an output occurrence to bare artifact ownership"
    );
    client
        .kill_run(action_request(
            pb::KillRunRequest {
                run_id: reuse.run_id,
                idempotency_key: "kill:reused-output-oracle".to_string(),
            },
            &retry_parent_lease,
        ))
        .await
        .expect("close reused-output oracle Run");

    let worker_id = format!("run-api-oracle-{}", Uuid::new_v4());
    let opened = block_worker
        .open_worker(block_worker_request(
            block_pb::OpenWorkerRequest {
                worker_id: worker_id.clone(),
                worker_version: env!("CARGO_PKG_VERSION").to_string(),
                protocol_revision: block_pb::BlockWorkerProtocolRevision::ExactV18.into(),
                process_id: 1,
            },
            &retry_parent_lease,
        ))
        .await
        .expect("open typed Block worker")
        .into_inner();
    let worker_fence = block_pb::WorkerFence {
        worker_id,
        worker_session_id: opened.worker_session_id,
    };

    readiness::assert_readiness_observations(
        &pool,
        &store,
        &mut block_worker,
        &worker_fence,
        &retry_parent_lease,
    )
    .await;

    let response_loss_bytes = b"public-artifact-preparation-response-loss";
    let response_loss_digest = Sha256::digest(response_loss_bytes);
    let response_loss_hash = format!("{response_loss_digest:x}");
    sqlx::query!(
        "INSERT INTO managed_artifact_blobs \
             (id, lab_id, content_hash, size_bytes, ref_count, created_at, updated_at) \
         VALUES ($1, $2, $3, $4, 1, now(), now())",
        Uuid::new_v4(),
        fixture.lab_id,
        &response_loss_hash,
        i64::try_from(response_loss_bytes.len()).expect("test artifact length fits i64"),
    )
    .execute(&pool)
    .await
    .expect("seed content-addressed bytes for artifact preparation replay");
    let artifact_upload_id = Uuid::new_v4();
    let artifact_prepare = block_pb::PrepareArtifactUploadRequest {
        fence: Some(worker_fence.clone()),
        task_id: retry_parent_lease.identity.execution_attempt_id.to_string(),
        sha256: response_loss_digest.to_vec(),
        byte_length: u64::try_from(response_loss_bytes.len())
            .expect("test artifact length fits u64"),
        media_type: Some("application/octet-stream".to_string()),
        artifact_upload_id: artifact_upload_id.to_string(),
    };
    let lost_prepare_response = block_worker
        .prepare_artifact_upload(block_worker_request(
            artifact_prepare.clone(),
            &retry_parent_lease,
        ))
        .await
        .expect("first artifact preparation commits before its response is discarded");
    drop(lost_prepare_response);
    let recovered_prepare = block_worker
        .prepare_artifact_upload(block_worker_request(
            artifact_prepare.clone(),
            &retry_parent_lease,
        ))
        .await
        .expect("exact replay recovers the artifact preparation")
        .into_inner();
    assert_eq!(
        recovered_prepare.artifact_upload_id,
        artifact_upload_id.to_string()
    );
    assert!(!recovered_prepare.upload_required);
    assert!(recovered_prepare.target.is_none());
    assert_eq!(
        sqlx::query_scalar!(
            "SELECT COUNT(*)::bigint AS \"count!\" FROM artifact_uploads WHERE id = $1",
            artifact_upload_id,
        )
        .fetch_one(&pool)
        .await
        .expect("count replayed artifact upload reservation"),
        1,
    );
    let mut conflicting_prepare = artifact_prepare;
    conflicting_prepare.byte_length += 1;
    let conflict = block_worker
        .prepare_artifact_upload(block_worker_request(
            conflicting_prepare,
            &retry_parent_lease,
        ))
        .await
        .expect_err("reusing an artifact upload identity with different intent must fail");
    assert_eq!(conflict.code(), Code::FailedPrecondition);

    let commit = block_pb::CommitArtifactUploadRequest {
        fence: Some(worker_fence.clone()),
        task_id: retry_parent_lease.identity.execution_attempt_id.to_string(),
        artifact_upload_id: artifact_upload_id.to_string(),
        registration: Some(block_pb::ArtifactRegistration {
            name: "response-loss-artifact".to_owned(),
            ..Default::default()
        }),
    };
    // The mounted worker adapter must recover the same publication after its
    // first response is lost, while retaining its attempt and commit fences.
    let first_commit = block_worker
        .commit_artifact_upload(block_worker_request(commit.clone(), &retry_parent_lease))
        .await
        .expect("first artifact commit")
        .into_inner();
    let replay = block_worker
        .commit_artifact_upload(block_worker_request(commit.clone(), &retry_parent_lease))
        .await
        .expect("recover committed artifact after response loss")
        .into_inner();
    assert_eq!(first_commit, replay);
    let mut changed = commit.clone();
    changed.registration.as_mut().unwrap().name = "different-commit-intent".to_owned();
    assert_eq!(
        block_worker
            .commit_artifact_upload(block_worker_request(changed, &retry_parent_lease))
            .await
            .expect_err("finalized replay must retain its commit digest")
            .code(),
        Code::FailedPrecondition
    );
    let mut changed = commit;
    changed.task_id = Uuid::new_v4().to_string();
    assert!(
        block_worker
            .commit_artifact_upload(block_worker_request(changed, &retry_parent_lease))
            .await
            .is_err(),
        "finalized replay must retain its exact attempt owner"
    );

    let in_progress_bytes = b"artifact-commit-in-progress";
    let in_progress_digest = Sha256::digest(in_progress_bytes);
    let in_progress_upload_id = Uuid::new_v4();
    let in_progress_owner =
        athena_core_control_service::store::artifacts_write::ArtifactUploadOwner::Attempt(
            retry_parent_lease.identity.execution_attempt_id,
        );
    athena_core_control_service::store::artifacts_write::reserve_upload_session(
        store.pool(),
        None,
        &athena_core_control_service::store::artifacts_write::UploadSessionCreate {
            upload_id: in_progress_upload_id,
            lab_id: fixture.lab_id,
            content_hash: format!("{in_progress_digest:x}"),
            size_bytes: i64::try_from(in_progress_bytes.len())
                .expect("test artifact length fits i64"),
            mime_type: Some("application/octet-stream".to_string()),
            owner: in_progress_owner,
        },
        StorageAdmissionPolicy::hard_cap(i64::MAX).expect("test storage policy"),
    )
    .await
    .expect("reserve upload before its commit starts");
    let in_progress_claim =
        athena_core_control_service::store::artifacts_write::claim_upload_promotion(
            store.pool(),
            None,
            in_progress_upload_id,
            in_progress_owner,
        )
        .await
        .expect("claim upload for commit");
    let claim_id = in_progress_claim
        .claim_id
        .expect("pending upload has a promotion claim");
    let replay_during_commit = block_worker
        .prepare_artifact_upload(block_worker_request(
            block_pb::PrepareArtifactUploadRequest {
                fence: Some(worker_fence.clone()),
                task_id: retry_parent_lease.identity.execution_attempt_id.to_string(),
                sha256: in_progress_digest.to_vec(),
                byte_length: u64::try_from(in_progress_bytes.len())
                    .expect("test artifact length fits u64"),
                media_type: Some("application/octet-stream".to_string()),
                artifact_upload_id: in_progress_upload_id.to_string(),
            },
            &retry_parent_lease,
        ))
        .await
        .expect_err("preparation must not borrow a commit's live promotion claim");
    assert_eq!(replay_during_commit.code(), Code::Unavailable);
    let unchanged_claim = sqlx::query!(
        "SELECT status AS \"status!\", promotion_claim_id AS \"promotion_claim_id?\" \
         FROM artifact_uploads WHERE id = $1",
        in_progress_upload_id,
    )
    .fetch_one(&pool)
    .await
    .expect("read live promotion claim after preparation replay");
    assert_eq!(unchanged_claim.status, "promoting");
    assert_eq!(unchanged_claim.promotion_claim_id, Some(claim_id));

    let reused_input_bytes = format!("reused-runtime-input:{}", parent_run_id).into_bytes();
    let reused_input_digest = Sha256::digest(&reused_input_bytes);
    let reused_input_hash = format!("{reused_input_digest:x}");
    sqlx::query!(
        "INSERT INTO managed_artifact_blobs \
             (id, lab_id, content_hash, size_bytes, ref_count, created_at, updated_at) \
         VALUES ($1, $2, $3, $4, 1, now(), now())",
        Uuid::new_v4(),
        fixture.lab_id,
        &reused_input_hash,
        i64::try_from(reused_input_bytes.len()).expect("test input length fits i64"),
    )
    .execute(&pool)
    .await
    .expect("seed content-addressed runtime input bytes");
    let reused_input = block_worker
        .prepare_runtime_call_input_upload(block_worker_request(
            block_pb::PrepareRuntimeCallInputUploadRequest {
                fence: Some(worker_fence.clone()),
                task_id: retry_parent_lease.identity.execution_attempt_id.to_string(),
                call_key: "oracle:reused-input".to_string(),
                input_name: "candidate/data".to_string(),
                sha256: reused_input_digest.to_vec(),
                byte_length: u64::try_from(reused_input_bytes.len())
                    .expect("test input length fits u64"),
                media_type: Some("application/json".to_string()),
                codec: Some("json".to_string()),
            },
            &retry_parent_lease,
        ))
        .await
        .expect("adopt already-managed runtime input without another upload")
        .into_inner();
    assert!(!reused_input.upload_required);
    assert!(reused_input.target.is_none());
    let committed_input = reused_input
        .committed_input
        .as_ref()
        .expect("reused bytes return the committed runtime input");
    match committed_input
        .source
        .as_ref()
        .and_then(|source| match source {
            execution_pb::runtime_input::Source::NewValue(value) => value.kind.as_ref(),
            _ => None,
        }) {
        Some(value_pb::value::Kind::BlobRef(blob)) => {
            assert_eq!(blob.content_digest, reused_input_hash);
            assert_eq!(blob.codec.as_deref(), Some("json"));
        }
        other => panic!("expected a committed BlobRef for reused input, got {other:?}"),
    }
    let reused_ledger = sqlx::query!(
        "SELECT upload.status AS \"status!\", input.value_ref AS \"value_ref!\" \
         FROM runtime_call_input_uploads input \
         JOIN artifact_uploads upload ON upload.id = input.upload_id \
         WHERE input.parent_execution_attempt_id = $1 \
           AND input.call_key = 'oracle:reused-input' \
           AND input.input_name = 'candidate/data'",
        retry_parent_lease.identity.execution_attempt_id,
    )
    .fetch_one(&pool)
    .await
    .expect("read adopted runtime input ledger");
    assert_eq!(reused_ledger.status, "finalized");
    assert_eq!(
        reused_ledger.value_ref.get("codec").and_then(Value::as_str),
        Some("json")
    );
    sqlx::query!(
        "UPDATE compute_endpoint_backends SET lane_limit = 1 WHERE id = $1",
        fixture.compute_endpoint_backend_id,
    )
    .execute(&pool)
    .await
    .expect("constrain the runtime-call parent to its occupied lane");
    let runtime_call = block_worker
        .create_runtime_call(block_worker_request(
            block_pb::CreateRuntimeCallRequest {
                fence: Some(worker_fence.clone()),
                task_id: retry_parent_lease.identity.execution_attempt_id.to_string(),
                call_key: "oracle:reused-input".to_string(),
                source: Some(workflow_pb::CallSource {
                    source: Some(workflow_pb::call_source::Source::BlockKey(
                        "blocks/evaluate.py:evaluate".to_string(),
                    )),
                }),
                code_selector: None,
                inputs: vec![execution_pb::NamedRuntimeInput {
                    name: "candidate".into(),
                    value: Some(execution_pb::RuntimeInput {
                        source: Some(execution_pb::runtime_input::Source::Object(
                            execution_pb::RuntimeInputObject {
                                fields: vec![
                                    execution_pb::NamedRuntimeInput {
                                        name: "data".into(),
                                        value: Some(committed_input.clone()),
                                    },
                                    execution_pb::NamedRuntimeInput {
                                        name: "label".into(),
                                        value: Some(execution_pb::RuntimeInput {
                                            source: Some(
                                                execution_pb::runtime_input::Source::NewValue(
                                                    value_pb::Value {
                                                        kind: Some(
                                                            value_pb::value::Kind::StringValue(
                                                                "nested".into(),
                                                            ),
                                                        ),
                                                    },
                                                ),
                                            ),
                                        }),
                                    },
                                ],
                            },
                        )),
                    }),
                }],
            },
            &retry_parent_lease,
        ))
        .await
        .expect("create a runtime call even when its child must wait for placement")
        .into_inner();
    assert_eq!(runtime_call.call_key, "oracle:reused-input");
    let runtime_call_id =
        Uuid::parse_str(&runtime_call.runtime_call_id).expect("runtime call UUID");
    let runtime_child = wait_for_attempt(
        &store,
        parent_run_id,
        &format!("runtime/{runtime_call_id}/root"),
        AttemptStatus::PendingPlacement,
    )
    .await;
    assert_eq!(
        runtime_child.compute_pool_id,
        Some(fixture.compute_pool_id),
        "runtime-call children use the ordinary DAG placement queue"
    );
    sqlx::query!(
        "UPDATE compute_endpoint_backends SET lane_limit = NULL WHERE id = $1",
        fixture.compute_endpoint_backend_id,
    )
    .execute(&pool)
    .await
    .expect("restore unbounded capacity after the runtime-call queue oracle");
    let runtime_input = sqlx::query_scalar!(
        r#"SELECT input.value AS "value!"
           FROM runtime_call_inputs input
           JOIN runtime_calls call ON call.id = input.runtime_call_id
           WHERE call.parent_execution_attempt_id = $1
             AND call.call_key = 'oracle:reused-input'
             AND input.input_name = 'candidate'"#,
        retry_parent_lease.identity.execution_attempt_id,
    )
    .fetch_one(&pool)
    .await
    .expect("read accepted reused runtime input");
    assert_eq!(runtime_input["kind"], "object");
    assert_eq!(runtime_input["value"][0][0], "data");
    assert_eq!(runtime_input["value"][0][1]["value"]["kind"], "blob_ref");
    assert_eq!(
        runtime_input["value"][0][1]["value"]["value"]["content_digest"],
        reused_input_hash
    );
    assert_eq!(
        runtime_input["value"][0][1]["value"]["value"]["blob_id"],
        format!("sha256:{reused_input_hash}")
    );
    assert_eq!(runtime_input["value"][1][0], "label");
    assert_eq!(runtime_input["value"][1][1]["value"]["value"], "nested");
    let artifact_meta = block_worker
        .get_artifact(block_worker_request(
            block_pb::GetArtifactRequest {
                fence: Some(worker_fence.clone()),
                task_id: retry_parent_lease.identity.execution_attempt_id.to_string(),
                artifact_id: fixture.result_artifact_id.to_string(),
            },
            &retry_parent_lease,
        ))
        .await
        .expect("resolve child-owned result artifact metadata")
        .into_inner();
    let result_artifact_id = fixture.result_artifact_id.to_string();
    assert_eq!(
        artifact_meta
            .artifact
            .as_ref()
            .map(|artifact| artifact.artifact_id.as_str()),
        Some(result_artifact_id.as_str()),
    );

    let owned_download = block_worker
        .acquire_artifact_download(block_worker_request(
            block_pb::AcquireArtifactDownloadRequest {
                fence: Some(worker_fence.clone()),
                task_id: retry_parent_lease.identity.execution_attempt_id.to_string(),
                artifact_id: first_commit
                    .artifact
                    .as_ref()
                    .expect("managed artifact reference")
                    .artifact_id
                    .clone(),
            },
            &retry_parent_lease,
        ))
        .await
        .expect("original Run/node retains artifact download access")
        .into_inner();
    assert!(owned_download.url.contains("X-Amz-Signature="));

    let unrelated_artifact_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO artifacts \
         (id, lab_id, created_by, name, tags, metadata, source_kind, external_uri) \
         VALUES ($1, $2, $3, 'unrelated-result', ARRAY[]::varchar[], '{}'::jsonb, \
                 'external', 's3://run-api/unrelated-result')",
        unrelated_artifact_id,
        fixture.lab_id,
        fixture.user_id,
    )
    .execute(&pool)
    .await
    .expect("seed unrelated same-lab artifact");
    let unrelated_artifact = block_worker
        .get_artifact(block_worker_request(
            block_pb::GetArtifactRequest {
                fence: Some(worker_fence),
                task_id: retry_parent_lease.identity.execution_attempt_id.to_string(),
                artifact_id: unrelated_artifact_id.to_string(),
            },
            &retry_parent_lease,
        ))
        .await
        .expect("authorized same-lab artifact read")
        .into_inner();
    assert_eq!(
        unrelated_artifact
            .artifact
            .expect("artifact reference")
            .artifact_id,
        unrelated_artifact_id.to_string()
    );

    let reward = client
        .get_run_metric(action_request(
            pb::GetRunMetricRequest {
                run_id: child_run_id.to_string(),
                name: "reward".to_string(),
            },
            &retry_parent_lease,
        ))
        .await
        .expect("read latest reward")
        .into_inner();
    assert_eq!(reward.value, Some(0.875));

    for (order, expected) in [
        (pb::RunEventOrder::Ascending, expected_event_ids.clone()),
        (
            pb::RunEventOrder::Descending,
            expected_event_ids.iter().rev().copied().collect(),
        ),
    ] {
        let mut actual = Vec::new();
        let mut page_token = None;
        loop {
            let page = event_client
                .query_run_events(action_request(
                    pb::QueryRunEventsRequest {
                        run_ids: vec![child_run_id.to_string()],
                        event_types: vec![pb::RunEventType::Progress as i32],
                        event_name: Some("page".to_string()),
                        node_id: None,
                        order: order as i32,
                        page: Some(common_pb::PageRequest {
                            page_size: 3,
                            page_token,
                        }),
                    },
                    &retry_parent_lease,
                ))
                .await
                .expect("query paginated Run events")
                .into_inner();
            for event in &page.events {
                assert_eq!(
                    event.run_sequence, expected_event_sequences[&event.event_id],
                    "protobuf must project the durable per-Run sequence",
                );
                assert_eq!(
                    event.execution_attempt_id.as_deref(),
                    Some(child.execution_attempt_id.to_string().as_str()),
                    "protobuf must preserve attempt lineage",
                );
            }
            actual.extend(page.events.into_iter().map(|event| event.event_id));
            page_token = page.page.and_then(|page| page.next_page_token);
            if let Some(token) = &page_token {
                assert!(
                    token.starts_with("re1."),
                    "Run API must reuse the signed vector cursor grammar",
                );
            }
            if page_token.is_none() {
                break;
            }
        }
        assert_eq!(actual, expected);
    }

    // A new controller may observe the old controller's Run without adopting it.
    let observer_run_id = create_parent_run(&store, &fixture, safety).await;
    wake_scheduler(&runtime);
    let observer = wait_for_attempt(
        &store,
        observer_run_id,
        PARENT_NODE_ID,
        AttemptStatus::PendingPlacement,
    )
    .await;
    let observer_lease = claim_and_start(&store, &fixture, &observer, 2, "observer").await;
    let before_reads = store
        .get_attempt(observer.execution_attempt_id)
        .await
        .unwrap();
    let observed = client
        .get_run(action_request(
            pb::GetRunRequest {
                run_id: child_run_id.to_string(),
            },
            &observer_lease,
        ))
        .await
        .expect("new controller reads previous controller's child")
        .into_inner();
    assert_eq!(observed.status, pb::RunStatus::Succeeded as i32);
    let observed_output = client
        .get_run_output(action_request(
            pb::GetRunOutputRequest {
                run_id: child_run_id.to_string(),
                name: "score".into(),
            },
            &observer_lease,
        ))
        .await
        .expect("new controller reads a previous result")
        .into_inner();
    assert_eq!(observed_output, selected);
    client
        .list_run_outputs(action_request(
            pb::ListRunOutputsRequest {
                run_id: child_run_id.to_string(),
                ..Default::default()
            },
            &observer_lease,
        ))
        .await
        .expect("new controller can enumerate results");
    let observed_metric = client
        .get_run_metric(action_request(
            pb::GetRunMetricRequest {
                run_id: child_run_id.to_string(),
                name: "reward".into(),
            },
            &observer_lease,
        ))
        .await
        .expect("new controller reads previous metrics")
        .into_inner();
    assert_eq!(observed_metric.value, Some(0.875));
    let mut observer_watch = client
        .watch_runs(action_request(
            pb::WatchRunsRequest {
                run_ids: vec![child_run_id.to_string()],
            },
            &observer_lease,
        ))
        .await
        .expect("new controller can wait on previous Run")
        .into_inner();
    let snapshot = tokio::time::timeout(Duration::from_secs(5), observer_watch.message())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(matches!(
        snapshot.update,
        Some(pb::watch_runs_response::Update::Snapshot(_))
    ));
    drop(observer_watch);
    let after_reads = store
        .get_attempt(observer.execution_attempt_id)
        .await
        .unwrap();
    assert_eq!(
        after_reads.lease_expires_at, before_reads.lease_expires_at,
        "Run reads and watches must not renew the caller's execution lease"
    );
    assert_eq!(
        after_reads.last_observed_at, before_reads.last_observed_at,
        "Run reads and watches are not worker activity"
    );

    let observer_worker_id = format!("run-read-observer-{}", Uuid::new_v4());
    let observer_open = block_worker
        .open_worker(block_worker_request(
            block_pb::OpenWorkerRequest {
                worker_id: observer_worker_id.clone(),
                worker_version: env!("CARGO_PKG_VERSION").into(),
                protocol_revision: block_pb::BlockWorkerProtocolRevision::ExactV18.into(),
                process_id: 1,
            },
            &observer_lease,
        ))
        .await
        .expect("open observer worker")
        .into_inner();
    let observer_fence = block_pb::WorkerFence {
        worker_id: observer_worker_id,
        worker_session_id: observer_open.worker_session_id,
    };
    let artifact_request = block_pb::GetArtifactRequest {
        fence: Some(observer_fence.clone()),
        task_id: observer.execution_attempt_id.to_string(),
        artifact_id: fixture.result_artifact_id.to_string(),
    };
    let artifact_read = block_worker
        .get_artifact(block_worker_request(
            artifact_request.clone(),
            &observer_lease,
        ))
        .await
        .expect("another controller can read the same-lab artifact")
        .into_inner();
    assert_eq!(
        artifact_read
            .artifact
            .expect("artifact reference")
            .artifact_id,
        fixture.result_artifact_id.to_string()
    );

    let artifact_download = block_worker
        .acquire_artifact_download(block_worker_request(
            block_pb::AcquireArtifactDownloadRequest {
                fence: Some(observer_fence.clone()),
                task_id: observer.execution_attempt_id.to_string(),
                artifact_id: first_commit
                    .artifact
                    .as_ref()
                    .expect("managed artifact reference")
                    .artifact_id
                    .clone(),
            },
            &observer_lease,
        ))
        .await
        .expect("another controller can download same-lab artifact data")
        .into_inner();
    assert!(artifact_download.url.contains("X-Amz-Signature="));

    // Publish a managed data value through the canonical store writer so the
    // exact output-to-content reference, rather than a bare hash, grants download.
    let bulk_output = store.create_execution_output(
        &format!("cross-controller-bulk-{}", Uuid::new_v4()),
        athena_core_control_service::store::ExecutionOutputCreate {
            owner: athena_core_control_service::store::ExecutionOutputOwner::Run,
            lab_id: fixture.lab_id, run_id: child_run_id, node_id: "__workflow__".into(),
            output_name: "bulk".into(), resolution_origin: "executed".into(),
            effective_cache_key: None, output_generation_id: Uuid::new_v4(),
            value: athena_core_control::logical_value::LogicalValue::BlobRef(
                athena_core_control::logical_value::BlobRef {
                    blob_id: format!("sha256:{response_loss_hash}"),
                    content_digest: response_loss_hash.clone(),
                    size_bytes: response_loss_bytes.len() as u64,
                    media_type: Some("application/octet-stream".into()), codec: Some("bytes".into()),
                },
            ),
            name: None, tags: vec![], metadata: json!({}),
            source_execution_output_id: None, code_sha: None,
            blob_sources: BTreeMap::from([(String::new(),
                athena_core_control_service::store::ManagedExecutionOutputSource::ExistingManagedContent)]),
        },
    ).await.expect("publish previous Run's managed data output").output;
    let download_request = pb::AcquireOutputDownloadRequest {
        execution_output_id: bulk_output.execution_output_id.to_string(),
        blob_id: format!("sha256:{response_loss_hash}"),
        value_path: vec![],
    };
    let download = client
        .acquire_output_download(action_request(download_request.clone(), &observer_lease))
        .await
        .expect("new controller downloads an authorized output blob")
        .into_inner();
    assert!(download.url.contains("X-Amz-Signature="));
    let wrong_blob = pb::AcquireOutputDownloadRequest {
        blob_id: format!("sha256:{reused_input_hash}"),
        ..download_request.clone()
    };
    assert_eq!(
        client
            .acquire_output_download(action_request(wrong_blob, &observer_lease))
            .await
            .expect_err("read grant does not authorize unrelated bytes")
            .code(),
        Code::NotFound
    );

    list_pages::verify_list_page_authority(
        &store,
        &observer,
        &observer_lease,
        &observer_fence,
        &bulk_output,
        &mut client,
        &mut block_worker,
    )
    .await;

    // Exercise the pluggable policy rather than treating membership as blanket access.
    #[derive(Debug)]
    struct DenyRead(athena_core_control::LabAction);
    impl athena_core_control::RolePolicyEvaluator for DenyRead {
        fn policy_revision(&self) -> &str {
            athena_core_control::BUILTIN_ROLE_POLICY_REVISION
        }
        fn evaluate(
            &self,
            request: &athena_core_control::RolePolicyRequest,
        ) -> Result<
            athena_core_control::AuthorizationDecision,
            athena_core_control::PolicyEvaluationError,
        > {
            if request.action() == athena_core_control::ScopeAction::Lab(self.0) {
                return Ok(athena_core_control::AuthorizationDecision::deny(
                    self.policy_revision(),
                    athena_core_control::AuthorizationReason::ActionNotGranted,
                ));
            }
            athena_core_control::BuiltInRolePolicy.evaluate(request)
        }
    }
    use athena_core_control_service::store::lab_access::{
        require_action_read_access, LabReadAction,
    };
    let read_match = ActionAttemptMatch {
        identity: observer_lease.identity.clone(),
        accepted_statuses: vec![AttemptStatus::Running],
    };
    let read_authority = store
        .inspect_action_read_authority(&read_match)
        .await
        .unwrap()
        .unwrap();
    // Reads enforce the same complete attempt identity as mutations.
    let mut invalid_matches = Vec::new();
    let mut wrong = read_match.clone();
    wrong.identity.compute_endpoint_id = Uuid::new_v4();
    invalid_matches.push(wrong);
    let mut wrong = read_match.clone();
    wrong.identity.compute_endpoint_backend_id = Uuid::new_v4();
    invalid_matches.push(wrong);
    let mut wrong = read_match.clone();
    wrong.identity.capability = ActionAttemptCapability::new("wrong-dispatch-capability").unwrap();
    invalid_matches.push(wrong);
    let mut wrong = read_match.clone();
    wrong.identity.dispatch_id = "wrong-dispatch".into();
    invalid_matches.push(wrong);
    let mut wrong = read_match.clone();
    wrong.accepted_statuses = vec![AttemptStatus::PendingPlacement];
    invalid_matches.push(wrong);
    for invalid in invalid_matches {
        assert!(store
            .inspect_action_read_authority(&invalid)
            .await
            .unwrap()
            .is_none());
    }
    for action in [
        LabReadAction::Runs,
        LabReadAction::Events,
        LabReadAction::Artifacts,
    ] {
        let authorization =
            athena_core_control_service::store::authorization::AuthorizationService::new(Arc::new(
                DenyRead(action.lab_action()),
            ));
        let error = require_action_read_access(
            &pool,
            &authorization,
            &read_authority,
            fixture.lab_id,
            action,
        )
        .await
        .expect_err("runtime read must honor the injected role policy");
        assert!(matches!(
            error,
            athena_core_control_service::store::StoreError::Forbidden(_)
        ));
    }

    let mut forward = launch_request(&fixture, "observer-forward");
    forward.idempotency_key = "observer-forward-output".into();
    forward.inputs = vec![execution_pb::NamedRuntimeInput {
        name: "candidate".into(),
        value: Some(execution_pb::RuntimeInput {
            source: Some(execution_pb::runtime_input::Source::ExecutionOutputId(
                result_execution_output_id.to_string(),
            )),
        }),
    }];
    let forwarded_output = client
        .launch_run(action_request(forward.clone(), &observer_lease))
        .await
        .expect("authorized output reference forwarding")
        .into_inner();
    let forwarded_output_id = Uuid::parse_str(&forwarded_output.run_id).unwrap();
    assert_eq!(sqlx::query_scalar!(
        "SELECT source_execution_output_id FROM run_input_lineage WHERE run_id = $1 AND input_path = '/candidate'",
        forwarded_output_id,
    ).fetch_one(&pool).await.unwrap(), Some(result_execution_output_id));
    forward.idempotency_key = "observer-forward-artifact".into();
    forward.inputs[0].value = Some(execution_pb::RuntimeInput {
        source: Some(execution_pb::runtime_input::Source::NewValue(
            value_pb::Value {
                kind: Some(value_pb::value::Kind::ArtifactRef(value_pb::ArtifactRef {
                    artifact_id: fixture.result_artifact_id.to_string(),
                    ..Default::default()
                })),
            },
        )),
    });
    let forwarded_artifact = client
        .launch_run(action_request(forward.clone(), &observer_lease))
        .await
        .expect("authorized artifact reference forwarding")
        .into_inner();
    let forwarded_artifact_id = Uuid::parse_str(&forwarded_artifact.run_id).unwrap();
    assert_eq!(
        sqlx::query_scalar!(
        "SELECT artifact_id FROM run_input_lineage WHERE run_id = $1 AND input_path = '/candidate'",
        forwarded_artifact_id,
    )
        .fetch_one(&pool)
        .await
        .unwrap(),
        Some(fixture.result_artifact_id)
    );

    // Even membership in both labs cannot widen this execution's lab scope.
    let other_fixture = seed_fixture(&pool).await;
    let other_run = create_parent_run(&store, &other_fixture, safety).await;
    sqlx::query!(
        "INSERT INTO lab_members (id, lab_id, user_id, role) VALUES ($1, $2, $3, 'viewer')",
        Uuid::new_v4(),
        other_fixture.lab_id,
        fixture.user_id,
    )
    .execute(&pool)
    .await
    .expect("grant observer principal access to the other lab");
    assert_eq!(
        client
            .get_run(action_request(
                pb::GetRunRequest {
                    run_id: other_run.to_string()
                },
                &observer_lease,
            ))
            .await
            .expect_err("runtime read cannot cross labs")
            .code(),
        Code::PermissionDenied
    );
    let mut other_artifact_request = artifact_request.clone();
    other_artifact_request.artifact_id = other_fixture.result_artifact_id.to_string();
    assert_eq!(
        block_worker
            .get_artifact(block_worker_request(
                other_artifact_request,
                &observer_lease
            ))
            .await
            .expect_err("artifact read cannot cross labs")
            .code(),
        Code::PermissionDenied
    );
    let mut stale_lease = observer_lease.clone();
    stale_lease.identity.capability =
        ActionAttemptCapability::new("stale-observer-capability").unwrap();
    assert_eq!(
        client
            .get_run(action_request(
                pb::GetRunRequest {
                    run_id: child_run_id.to_string()
                },
                &stale_lease,
            ))
            .await
            .expect_err("read requires a current capability")
            .code(),
        Code::PermissionDenied
    );

    let before_watch = store
        .get_attempt(observer.execution_attempt_id)
        .await
        .unwrap();
    let mut observer_events = event_client
        .watch_run_events(action_request(
            pb::WatchRunEventsRequest {
                run_ids: vec![child_run_id.to_string()],
                start: pb::RunEventWatchStart::Latest.into(),
                ..Default::default()
            },
            &observer_lease,
        ))
        .await
        .expect("observe old controller's events")
        .into_inner();
    tokio::time::timeout(Duration::from_secs(5), observer_events.message())
        .await
        .unwrap()
        .unwrap()
        .expect("initial event checkpoint");
    // Exercise another authorized read without manufacturing worker activity.
    runtime.control_wakeups.run_events.mark(child_run_id);
    sleep(Duration::from_millis(350)).await;
    let after_watch = store
        .get_attempt(observer.execution_attempt_id)
        .await
        .unwrap();
    assert_eq!(
        after_watch.lease_expires_at, before_watch.lease_expires_at,
        "event watch reads must not renew the caller's execution lease"
    );
    assert_eq!(
        after_watch.last_observed_at, before_watch.last_observed_at,
        "event watch reads must not manufacture worker activity"
    );
    sqlx::query!(
        "DELETE FROM lab_members WHERE lab_id = $1 AND user_id = $2",
        fixture.lab_id,
        fixture.user_id,
    )
    .execute(&pool)
    .await
    .expect("revoke launch principal's lab membership");
    let kill = client
        .kill_run(action_request(
            pb::KillRunRequest {
                run_id: child_run_id.to_string(),
                idempotency_key: "observer-kill".into(),
            },
            &observer_lease,
        ))
        .await
        .expect_err("revoked membership forbids Run control");
    assert_eq!(kill.code(), Code::PermissionDenied);
    let release = client
        .release_held_nodes(action_request(
            pb::ReleaseHeldNodesRequest {
                expected_review_ids: [("manual-hold".into(), "hold-1".into())].into(),
                run_id: child_run_id.to_string(),
                node_ids: vec![CHILD_NODE_ID.into()],
                idempotency_key: "observer-release".into(),
                input_json: None,
            },
            &observer_lease,
        ))
        .await
        .expect_err("revoked membership forbids releasing a hold");
    assert_eq!(release.code(), Code::PermissionDenied);
    assert_eq!(
        client
            .get_run(action_request(
                pb::GetRunRequest {
                    run_id: child_run_id.to_string()
                },
                &observer_lease,
            ))
            .await
            .expect_err("read checks current membership")
            .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        client
            .get_run_output(action_request(
                pb::GetRunOutputRequest {
                    run_id: child_run_id.to_string(),
                    name: "score".into()
                },
                &observer_lease,
            ))
            .await
            .expect_err("result read checks current membership")
            .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        client
            .acquire_output_download(action_request(download_request, &observer_lease))
            .await
            .expect_err("blob download checks current permission")
            .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        block_worker
            .get_artifact(block_worker_request(
                artifact_request.clone(),
                &observer_lease
            ))
            .await
            .expect_err("artifact read checks current membership")
            .code(),
        Code::PermissionDenied
    );
    forward.idempotency_key = "observer-forward-revoked".into();
    assert_eq!(
        client
            .launch_run(action_request(forward, &observer_lease))
            .await
            .expect_err("reference admission checks current membership")
            .code(),
        Code::PermissionDenied
    );
    let event_revocation = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match observer_events.message().await {
                Err(error) => break error,
                Ok(Some(_)) => continue,
                Ok(None) => panic!("event watch must report revoked authority"),
            }
        }
    })
    .await
    .expect("event watch revocation timeout");
    assert_eq!(event_revocation.code(), Code::PermissionDenied);

    runtime.shutdown.cancel();
    tokio::time::timeout(Duration::from_secs(5), coordinator)
        .await
        .expect("Run coordinator shutdown timeout")
        .expect("Run coordinator task");
    tokio::time::timeout(Duration::from_secs(5), policy_evaluator)
        .await
        .expect("policy evaluator shutdown timeout")
        .expect("policy evaluator task");
    tokio::time::timeout(Duration::from_secs(5), notifications)
        .await
        .expect("notification listener shutdown timeout")
        .expect("notification listener task");
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn proto_event_watch_keeps_an_atomic_wider_seal_complete() {
    let Some((oracle, mut earlier_client)) = event_oracle(2).await else {
        return;
    };
    let captured_run = oracle.run_ids[0];
    let later_run = oracle.run_ids[1];
    let later_starting_sequence = oracle.starting_event_sequence(later_run);
    let captured = [
        append_named_log(&oracle, captured_run, "wider-seal", "captured-1").await,
        append_named_log(&oracle, captured_run, "wider-seal", "captured-2").await,
    ];
    let narrow_high_waters = oracle
        .store
        .get_run_event_high_waters(&oracle.run_ids)
        .await
        .expect("capture the pre-race high-water vector");
    assert_eq!(
        narrow_high_waters
            .iter()
            .find(|high_water| high_water.run_id == later_run)
            .map(|high_water| high_water.available_sequence),
        Some(later_starting_sequence),
        "the first watch must capture a genuinely narrower vector",
    );

    // Hold the singleton delivery-order row so both Proto watches complete
    // admission and then block in the real durable sealer. The first watch
    // starts from the narrower vector captured above. The second starts only
    // after another Run commits an event and therefore owns the wider vector.
    let mut delivery_gate = oracle.pool.begin().await.expect("delivery-order gate");
    sqlx::query_scalar!(
        "SELECT assigned_sequence \
         FROM run_event_delivery_state \
         WHERE singleton = 1 \
         FOR UPDATE"
    )
    .fetch_one(&mut *delivery_gate)
    .await
    .expect("hold the durable event-delivery lock");

    let watch_request = event_watch_request(&oracle.run_ids, "wider-seal");
    let mut earlier_watch = earlier_client
        .watch_run_events(human_request(watch_request.clone(), &oracle.token))
        .await
        .expect("start the earlier Proto event watch")
        .into_inner();
    let narrow_checkpoint = tokio::time::timeout(Duration::from_secs(5), earlier_watch.message())
        .await
        .expect("earlier watch checkpoint timeout")
        .expect("earlier watch checkpoint status")
        .expect("earlier watch checkpoint");
    assert!(narrow_checkpoint.event.is_none());
    assert!(narrow_checkpoint.resume_token.starts_with("re1."));
    wait_for_blocked_event_delivery_sealers(&oracle.pool, &oracle.application_name, 1).await;

    let appended_after_capture =
        append_named_log(&oracle, later_run, "wider-seal", "after-capture").await;
    let wider_high_waters = oracle
        .store
        .get_run_event_high_waters(&oracle.run_ids)
        .await
        .expect("capture the wider committed high-water vector");
    assert_eq!(
        wider_high_waters
            .iter()
            .find(|high_water| high_water.run_id == later_run)
            .map(|high_water| high_water.available_sequence),
        Some(later_starting_sequence + 1),
    );

    let mut wider_client =
        pb::run_event_service_client::RunEventServiceClient::connect(oracle.endpoint.clone())
            .await
            .expect("connect the wider Proto event watcher");
    let mut wider_watch = wider_client
        .watch_run_events(human_request(watch_request, &oracle.token))
        .await
        .expect("start the wider Proto event watch")
        .into_inner();
    let wider_checkpoint = tokio::time::timeout(Duration::from_secs(5), wider_watch.message())
        .await
        .expect("wider watch checkpoint timeout")
        .expect("wider watch checkpoint status")
        .expect("wider watch checkpoint");
    assert!(wider_checkpoint.event.is_none());
    assert!(wider_checkpoint.resume_token.starts_with("re1."));
    assert_ne!(
        narrow_checkpoint.resume_token, wider_checkpoint.resume_token,
        "the concurrent watches must start from genuinely different high-water vectors",
    );
    wait_for_blocked_event_delivery_sealers(&oracle.pool, &oracle.application_name, 2).await;

    delivery_gate
        .commit()
        .await
        .expect("release both durable event-delivery sealers");
    let (earlier_responses, wider_responses) = tokio::join!(
        read_visible_event_watch_responses(&mut earlier_watch, 3),
        read_visible_event_watch_responses(&mut wider_watch, 3),
    );

    let delivered_rows = oracle
        .store
        .list_delivered_events(EventQueryFilter {
            run_ids: oracle.run_ids.clone(),
            event_types: vec!["log".to_string()],
            event_name: Some("wider-seal".to_string()),
            node_id: None,
            node_id_exact: false,
            metric_steps: Default::default(),
            direction: EventQueryDirection::Forward,
            positions: wider_high_waters
                .iter()
                .map(|high_water| RunEventCursorPosition {
                    run_id: high_water.run_id,
                    position: high_water.retained_from_sequence - 1,
                    snapshot_upper: high_water.available_sequence,
                })
                .collect(),
            limit: 8_192,
        })
        .await
        .expect("read the durably sealed multi-Run delivery prefix");
    assert!(
        delivered_rows
            .windows(2)
            .all(|rows| rows[0].delivery_sequence < rows[1].delivery_sequence),
        "the two sealers must produce one monotonic durable delivery order",
    );
    let delivered_ids = delivered_rows
        .iter()
        .map(|row| row.event.id as u64)
        .collect::<Vec<_>>();
    let earlier_ids = earlier_responses
        .iter()
        .map(|response| response.event.as_ref().expect("earlier event").event_id)
        .collect::<Vec<_>>();
    let wider_ids = wider_responses
        .iter()
        .map(|response| response.event.as_ref().expect("wider event").event_id)
        .collect::<Vec<_>>();
    assert_eq!(earlier_ids, delivered_ids);
    assert_eq!(wider_ids, delivered_ids);

    let mut expected_ids = captured
        .iter()
        .map(|event| event.id as u64)
        .chain(std::iter::once(appended_after_capture.id as u64))
        .collect::<Vec<_>>();
    expected_ids.sort_unstable();
    let mut actual_ids = delivered_ids;
    actual_ids.sort_unstable();
    assert_eq!(
        actual_ids, expected_ids,
        "neither concurrent Proto watcher may strand an event from the wider seal",
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn proto_event_watch_orders_reverse_commits_without_replay() {
    let Some((oracle, mut client)) = event_oracle(2).await else {
        return;
    };
    let delayed_run = oracle.run_ids[0];
    let committed_run = oracle.run_ids[1];

    let mut delayed_tx = oracle
        .pool
        .begin()
        .await
        .expect("delayed event transaction");
    let delayed_sequence = sqlx::query_scalar!(
        "UPDATE run_event_heads \
         SET available_sequence = available_sequence + 1, policy_pending = true \
         WHERE run_id = $1 \
         RETURNING available_sequence",
        delayed_run,
    )
    .fetch_one(&mut *delayed_tx)
    .await
    .expect("reserve delayed Run sequence");
    assert_eq!(
        delayed_sequence,
        oracle.starting_event_sequence(delayed_run) + 1,
    );
    let delayed_id = sqlx::query_scalar!(
        "INSERT INTO events \
             (run_id, run_sequence, event_type, event_name, payload) \
         VALUES ($1, $2, 'log', 'reverse-commit', $3) \
         RETURNING id",
        delayed_run,
        delayed_sequence,
        json!({
            "level": "info",
            "message": "lower-id-commits-later",
            "source": "run-api-pg"
        }),
    )
    .fetch_one(&mut *delayed_tx)
    .await
    .expect("insert the lower uncommitted event ID");
    let committed = append_named_log(
        &oracle,
        committed_run,
        "reverse-commit",
        "higher-id-commits-first",
    )
    .await;
    assert_eq!(
        committed.run_sequence,
        oracle.starting_event_sequence(committed_run) + 1,
    );
    assert!(delayed_id < committed.id);

    let request = event_watch_request(&oracle.run_ids, "reverse-commit");
    let mut first_watch = client
        .watch_run_events(human_request(request.clone(), &oracle.token))
        .await
        .expect("watch the committed journal prefix")
        .into_inner();
    let initial = tokio::time::timeout(Duration::from_secs(5), first_watch.message())
        .await
        .expect("initial reverse-commit checkpoint timeout")
        .expect("initial reverse-commit checkpoint status")
        .expect("initial reverse-commit checkpoint");
    assert!(initial.event.is_none());
    let first = read_visible_event_watch_responses(&mut first_watch, 1)
        .await
        .pop()
        .expect("first committed event");
    assert_eq!(
        first.event.as_ref().map(|event| event.event_id),
        Some(committed.id as u64),
    );
    let resume_token = first.resume_token;
    drop(first_watch);

    delayed_tx
        .commit()
        .await
        .expect("commit the lower event ID second");

    let mut resumed_watch = client
        .watch_run_events(human_request(
            pb::WatchRunEventsRequest {
                resume_token: Some(resume_token.clone()),
                start: pb::RunEventWatchStart::Unspecified as i32,
                ..request
            },
            &oracle.token,
        ))
        .await
        .expect("resume from the atomic Proto checkpoint")
        .into_inner();
    let resumed_checkpoint = tokio::time::timeout(Duration::from_secs(5), resumed_watch.message())
        .await
        .expect("resumed reverse-commit checkpoint timeout")
        .expect("resumed reverse-commit checkpoint status")
        .expect("resumed reverse-commit checkpoint");
    assert!(resumed_checkpoint.event.is_none());
    assert_eq!(resumed_checkpoint.resume_token, resume_token);
    let second = read_visible_event_watch_responses(&mut resumed_watch, 1)
        .await
        .pop()
        .expect("later-committed event");
    assert_eq!(
        second.event.as_ref().map(|event| event.event_id),
        Some(delayed_id as u64),
    );
    assert_ne!(
        second.event.as_ref().map(|event| event.event_id),
        Some(committed.id as u64),
        "reconnect must not replay the already acknowledged event",
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn proto_event_watch_waits_for_a_missing_predecessor_sequence() {
    let Some((oracle, mut client)) = event_oracle(1).await else {
        return;
    };
    let run_id = oracle.run_ids[0];
    let starting_sequence = oracle.starting_event_sequence(run_id);
    let predecessor_sequence = starting_sequence + 1;
    let successor_sequence = starting_sequence + 2;
    // This test deliberately exposes a committed successor while its
    // predecessor remains uncommitted. Fence only this Run's policy cursor
    // until the journal is contiguous; the DB-wide evaluator uses the same
    // row lock with SKIP LOCKED and can continue evaluating every other Run.
    let mut policy_fence = oracle.pool.begin().await.expect("policy cursor fence");
    sqlx::query_scalar!(
        "SELECT applied_sequence FROM run_policy_state WHERE run_id = $1 FOR UPDATE",
        run_id,
    )
    .fetch_one(&mut *policy_fence)
    .await
    .expect("fence policy evaluation for the adversarial journal");
    sqlx::query!(
        "UPDATE run_event_heads \
         SET available_sequence = $2, policy_pending = true \
         WHERE run_id = $1",
        run_id,
        successor_sequence,
    )
    .execute(&oracle.pool)
    .await
    .expect("publish the adversarial Run high-water");

    let mut delayed_tx = oracle.pool.begin().await.expect("delayed predecessor");
    let predecessor_id = sqlx::query_scalar!(
        "INSERT INTO events \
             (run_id, run_sequence, event_type, event_name, payload) \
         VALUES ($1, $2, 'log', 'missing-predecessor', $3) \
         RETURNING id",
        run_id,
        predecessor_sequence,
        json!({
            "level": "info",
            "message": "predecessor",
            "source": "run-api-pg"
        }),
    )
    .fetch_one(&mut *delayed_tx)
    .await
    .expect("insert the invisible predecessor");
    let successor_id = sqlx::query_scalar!(
        "INSERT INTO events \
             (run_id, run_sequence, event_type, event_name, payload) \
         VALUES ($1, $2, 'log', 'missing-predecessor', $3) \
         RETURNING id",
        run_id,
        successor_sequence,
        json!({
            "level": "info",
            "message": "successor",
            "source": "run-api-pg"
        }),
    )
    .fetch_one(&oracle.pool)
    .await
    .expect("commit the visible successor");
    assert!(predecessor_id < successor_id);

    let mut watch = client
        .watch_run_events(human_request(
            event_watch_request(&oracle.run_ids, "missing-predecessor"),
            &oracle.token,
        ))
        .await
        .expect("watch the adversarial Run journal")
        .into_inner();
    let initial = tokio::time::timeout(Duration::from_secs(5), watch.message())
        .await
        .expect("initial missing-predecessor checkpoint timeout")
        .expect("initial missing-predecessor checkpoint status")
        .expect("initial missing-predecessor checkpoint");
    assert!(initial.event.is_none());
    let lifecycle_checkpoint = tokio::time::timeout(Duration::from_secs(5), watch.message())
        .await
        .expect("lifecycle-prefix checkpoint timeout")
        .expect("lifecycle-prefix checkpoint status")
        .expect("lifecycle-prefix checkpoint");
    assert!(lifecycle_checkpoint.event.is_none());
    assert_ne!(
        lifecycle_checkpoint.resume_token, initial.resume_token,
        "the filtered checkpoint must advance over the retained lifecycle prefix",
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(350), watch.message())
            .await
            .is_err(),
        "the successor must remain unsealed while its predecessor is invisible",
    );
    let successor_delivery = sqlx::query_scalar!(
        "SELECT delivery_sequence FROM events WHERE id = $1",
        successor_id,
    )
    .fetch_one(&oracle.pool)
    .await
    .expect("read successor delivery state");
    assert_eq!(successor_delivery, None);

    delayed_tx.commit().await.expect("commit the predecessor");
    policy_fence
        .commit()
        .await
        .expect("release the policy evaluator after the journal is contiguous");
    let responses = read_visible_event_watch_responses(&mut watch, 2).await;
    assert_eq!(
        responses
            .iter()
            .map(|response| response.event.as_ref().expect("visible event").run_sequence)
            .collect::<Vec<_>>(),
        [predecessor_sequence as u64, successor_sequence as u64,],
    );
    assert_eq!(
        responses
            .iter()
            .map(|response| response.event.as_ref().expect("visible event").event_id)
            .collect::<Vec<_>>(),
        [predecessor_id as u64, successor_id as u64],
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn proto_event_query_and_watch_report_retention_gaps() {
    let Some((oracle, mut client)) = event_oracle(1).await else {
        return;
    };
    let run_id = oracle.run_ids[0];
    let mut retained_events = Vec::new();
    for index in 1..=3 {
        retained_events.push(
            append_named_log(
                &oracle,
                run_id,
                "retention-gap",
                &format!("retained-{index}"),
            )
            .await,
        );
    }
    let retention_floor = retained_events
        .last()
        .expect("retention fixture appends events")
        .run_sequence;

    let first_page = client
        .query_run_events(human_request(
            pb::QueryRunEventsRequest {
                run_ids: vec![run_id.to_string()],
                event_types: vec![pb::RunEventType::Log as i32],
                event_name: Some("retention-gap".to_string()),
                node_id: None,
                order: pb::RunEventOrder::Ascending as i32,
                page: Some(common_pb::PageRequest {
                    page_size: 1,
                    page_token: None,
                }),
            },
            &oracle.token,
        ))
        .await
        .expect("capture a Proto query cursor")
        .into_inner();
    let page_token = first_page
        .page
        .and_then(|page| page.next_page_token)
        .expect("query continuation token");

    let watch_request = event_watch_request(&oracle.run_ids, "retention-gap");
    let mut watch = client
        .watch_run_events(human_request(watch_request.clone(), &oracle.token))
        .await
        .expect("capture a Proto watch cursor")
        .into_inner();
    let watch_checkpoint = tokio::time::timeout(Duration::from_secs(5), watch.message())
        .await
        .expect("initial retention checkpoint timeout")
        .expect("initial retention checkpoint status")
        .expect("initial retention checkpoint")
        .resume_token;
    drop(watch);

    sqlx::query!(
        "UPDATE run_event_heads SET retained_from_sequence = $2 WHERE run_id = $1",
        run_id,
        retention_floor,
    )
    .execute(&oracle.pool)
    .await
    .expect("advance the Run-event retention floor");

    let query_error = client
        .query_run_events(human_request(
            pb::QueryRunEventsRequest {
                run_ids: vec![run_id.to_string()],
                event_types: vec![pb::RunEventType::Log as i32],
                event_name: Some("retention-gap".to_string()),
                node_id: None,
                order: pb::RunEventOrder::Ascending as i32,
                page: Some(common_pb::PageRequest {
                    page_size: 10,
                    page_token: Some(page_token),
                }),
            },
            &oracle.token,
        ))
        .await
        .expect_err("query cursor below the retention floor");
    assert_eq!(query_error.code(), Code::FailedPrecondition);
    assert_eq!(rpc_error_reason(&query_error), "event_retention_gap");

    let watch_error = client
        .watch_run_events(human_request(
            pb::WatchRunEventsRequest {
                resume_token: Some(watch_checkpoint),
                start: pb::RunEventWatchStart::Unspecified as i32,
                ..watch_request
            },
            &oracle.token,
        ))
        .await
        .expect_err("watch cursor below the retention floor");
    assert_eq!(watch_error.code(), Code::FailedPrecondition);
    assert_eq!(rpc_error_reason(&watch_error), "event_retention_gap");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn proto_run_profile_resources_are_atomic_and_canonical() {
    let Some((oracle, _event_client)) = event_oracle(1).await else {
        return;
    };
    let lab_id = sqlx::query_scalar!("SELECT lab_id FROM runs WHERE id = $1", oracle.run_ids[0])
        .fetch_one(&oracle.pool)
        .await
        .expect("read profile oracle lab");
    let mut client =
        pb::run_profile_service_client::RunProfileServiceClient::connect(oracle.endpoint.clone())
            .await
            .expect("connect generated Run Profile client");

    let outsider_id = Uuid::new_v4();
    test_support::seed_user_with_personal_team(
        &oracle.pool,
        outsider_id,
        format!("run-profile-outsider-{outsider_id}@example.test"),
    )
    .await;
    let (outsider_token, _) = athena_control_api::auth_routes::issue_browser_session(
        &oracle.pool,
        &AuthConfig::default(),
        outsider_id,
    )
    .await
    .expect("issue outsider session");
    for run_id in [oracle.run_ids[0], Uuid::new_v4()] {
        let concealed = client
            .create_run_profile_from_run(human_request(
                pb::CreateRunProfileFromRunRequest {
                    lab_id: lab_id.to_string(),
                    run_id: run_id.to_string(),
                    name: "Must Stay Concealed".to_string(),
                },
                &outsider_token,
            ))
            .await
            .expect_err("outsider cannot probe Run existence through profile creation");
        assert_eq!(
            concealed.code(),
            Code::PermissionDenied,
            "existing and missing Run identities have the same outsider result",
        );
    }

    let mut selected_profile = empty_profile_spec();
    selected_profile.execution = Some(execution_pb::WorkflowLaunchPolicy {
        overrides: vec![
            execution_pb::ExecutionOverride {
                target: Some(execution_pb::execution_override::Target::Block(
                    athena_proto::workflow::v1::BlockRef {
                        repo_url: "example.test/repo".into(),
                        block_key: "train.py:train".into(),
                    },
                )),
                placement: Some(execution_pb::PlacementPolicy {
                    priority: Some(7),
                    ..Default::default()
                }),
                ..Default::default()
            },
            execution_pb::ExecutionOverride {
                target: Some(execution_pb::execution_override::Target::Node(
                    r"sweep\[[0-9]+\]/train".into(),
                )),
                placement: Some(execution_pb::PlacementPolicy {
                    queue_timeout_seconds: Some(120),
                    ..Default::default()
                }),
                ..Default::default()
            },
        ],
        ..Default::default()
    });
    let imported = client
        .import_run_profiles(human_request(
            pb::ImportRunProfilesRequest {
                lab_id: lab_id.to_string(),
                profiles: vec![
                    pb::RunProfileImport {
                        name: "Zeta".to_string(),
                        spec: Some(selected_profile.clone()),
                    },
                    pb::RunProfileImport {
                        name: "Alpha".to_string(),
                        spec: Some(empty_profile_spec()),
                    },
                ],
            },
            &oracle.token,
        ))
        .await
        .expect("atomically import Run Profiles over Proto")
        .into_inner()
        .profiles;
    assert_eq!(
        imported
            .iter()
            .map(|profile| profile.name.as_str())
            .collect::<Vec<_>>(),
        ["Zeta", "Alpha"],
        "the import response preserves manifest order",
    );
    assert!(imported
        .iter()
        .all(|profile| profile.lab_id == lab_id.to_string()),);

    let existing_foreign_profile_id = imported[0].profile_id.clone();
    let missing_profile_id = Uuid::new_v4().to_string();
    for profile_id in [
        existing_foreign_profile_id.clone(),
        missing_profile_id.clone(),
    ] {
        let concealed = client
            .get_run_profile(human_request(
                pb::GetRunProfileRequest { profile_id },
                &outsider_token,
            ))
            .await
            .expect_err("outsider cannot probe Run Profile existence through get");
        assert_eq!(
            concealed.code(),
            Code::NotFound,
            "existing and missing foreign Profile identities have the same get result",
        );
    }
    for profile_id in [existing_foreign_profile_id, missing_profile_id] {
        let concealed = client
            .delete_run_profile(human_request(
                pb::DeleteRunProfileRequest { profile_id },
                &outsider_token,
            ))
            .await
            .expect_err("outsider cannot probe Run Profile existence through delete");
        assert_eq!(
            concealed.code(),
            Code::NotFound,
            "existing and missing foreign Profile identities have the same delete result",
        );
    }

    let listed = client
        .list_run_profiles(human_request(
            pb::ListRunProfilesRequest {
                lab_id: lab_id.to_string(),
            },
            &oracle.token,
        ))
        .await
        .expect("list imported Run Profiles")
        .into_inner();
    assert_eq!(
        listed
            .profiles
            .iter()
            .map(|profile| profile.name.as_str())
            .collect::<Vec<_>>(),
        ["Alpha", "Zeta"],
        "the resource owner preserves canonical list ordering",
    );

    let fetched = client
        .get_run_profile(human_request(
            pb::GetRunProfileRequest {
                profile_id: imported[0].profile_id.clone(),
            },
            &oracle.token,
        ))
        .await
        .expect("get one imported Run Profile")
        .into_inner();
    assert_eq!(fetched.name, "Zeta");
    assert_eq!(
        fetched
            .spec
            .as_ref()
            .unwrap()
            .execution
            .as_ref()
            .unwrap()
            .overrides,
        selected_profile.execution.as_ref().unwrap().overrides
    );
    let yaml: Value = serde_yaml::from_str(&fetched.read_only_yaml).unwrap();
    assert!(yaml["execution"].get("nodes").is_none());
    assert!(yaml["execution"].get("blocks").is_none());
    assert!(yaml["execution"]["overrides"][0].get("policy").is_none());
    let policies =
        athena_core_control::launch_policy::ExecutionPolicies::compile(Some(&yaml["execution"]))
            .unwrap();
    let policy = policies
        .resolve(
            "sweep[3]/train",
            Some(("example.test/repo", "train.py:train")),
        )
        .unwrap();
    assert_eq!(policy.placement.priority, 7);
    assert_eq!(policy.placement.queue_timeout_s, 120);

    let invalid_import = client
        .import_run_profiles(human_request(
            pb::ImportRunProfilesRequest {
                lab_id: lab_id.to_string(),
                profiles: vec![
                    pb::RunProfileImport {
                        name: "Must Not Commit".to_string(),
                        spec: Some(empty_profile_spec()),
                    },
                    pb::RunProfileImport {
                        name: " ".to_string(),
                        spec: Some(empty_profile_spec()),
                    },
                ],
            },
            &oracle.token,
        ))
        .await
        .expect_err("one invalid manifest entry rejects the complete import");
    assert_eq!(invalid_import.code(), Code::InvalidArgument);
    let after_invalid = client
        .list_run_profiles(human_request(
            pb::ListRunProfilesRequest {
                lab_id: lab_id.to_string(),
            },
            &oracle.token,
        ))
        .await
        .expect("list profiles after rejected import")
        .into_inner();
    assert!(
        after_invalid
            .profiles
            .iter()
            .all(|profile| profile.name != "Must Not Commit"),
        "validation completes before the atomic store mutation",
    );

    let removed_id = imported[0].profile_id.clone();
    let removed = client
        .delete_run_profile(human_request(
            pb::DeleteRunProfileRequest {
                profile_id: removed_id.clone(),
            },
            &oracle.token,
        ))
        .await
        .expect("delete one Run Profile through Proto")
        .into_inner();
    assert_eq!(removed.profile_id, removed_id);
    let missing = client
        .get_run_profile(human_request(
            pb::GetRunProfileRequest {
                profile_id: removed_id,
            },
            &oracle.token,
        ))
        .await
        .expect_err("deleted Run Profile is absent");
    assert_eq!(missing.code(), Code::NotFound);
}

#[tokio::test]
async fn rest_launch_lab_api_key_persists_authority_and_action_reads_enforce_custom_role_ceiling() {
    let Some(pool) = connect().await else {
        return;
    };
    let fixture = seed_fixture(&pool).await;
    let store = PgCoreControlStore::new(pool.clone());

    sqlx::query!(
        "UPDATE lab_members SET role = 'admin' WHERE lab_id = $1 AND user_id = $2",
        fixture.lab_id,
        fixture.user_id,
    )
    .execute(&pool)
    .await
    .expect("promote fixture user to admin");

    let editor_key = store
        .create_lab_credential(
            fixture.lab_id,
            fixture.user_id,
            athena_core_control::ApiCredentialKind::LabApiKey,
            "REST Launch Editor Key",
            athena_core_control::LabRoleRef::built_in(athena_core_control::LabRole::Editor),
            None,
        )
        .await
        .expect("create editor lab key");

    // 1. Launching via REST v1 with a scoped Editor Lab API key persists runs.authority_* and principal_credential_id.
    let router = browser_launch_router(store.clone());
    let body = browser_launch_body(&fixture, &format!("rest-editor-key-{}", Uuid::new_v4()));
    let created = router
        .clone()
        .oneshot(
            HttpRequest::builder()
                .method("POST")
                .uri(format!("/api/v1/labs/{}/runs", fixture.lab_id))
                .header("authorization", format!("Bearer {}", editor_key.token))
                .header("content-type", "application/json")
                .body(Body::from(body.to_string()))
                .expect("build REST v1 launch request"),
        )
        .await
        .expect("REST v1 launch response");
    assert_eq!(created.status(), StatusCode::CREATED);
    let created_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(created.into_body(), usize::MAX)
            .await
            .unwrap(),
    )
    .unwrap();
    let editor_run_id = Uuid::parse_str(created_json["id"].as_str().expect("run id")).unwrap();
    let persisted = sqlx::query!(
        "SELECT authority_kind, authority_role, authority_custom_role_id, principal_credential_id \
         FROM runs WHERE id = $1",
        editor_run_id,
    )
    .fetch_one(&pool)
    .await
    .expect("read persisted REST-launched run authority");
    assert_eq!(persisted.authority_kind, "lab_role");
    assert_eq!(persisted.authority_role.as_deref(), Some("editor"));
    assert_eq!(persisted.authority_custom_role_id, None);
    assert_eq!(
        persisted.principal_credential_id,
        Some(editor_key.credential.id)
    );

    // 2. Custom role granting ViewRuns + CreateRuns + ManageRuns (omitting ViewArtifacts and ViewRunProfiles).
    let custom_role = store
        .create_lab_role(
            fixture.lab_id,
            fixture.user_id,
            "Runs Only No Artifacts Or Profiles",
            None,
            &[
                athena_core_control::LabAction::ViewRuns.id().to_string(),
                athena_core_control::LabAction::CreateRuns.id().to_string(),
                athena_core_control::LabAction::ManageRuns.id().to_string(),
            ],
        )
        .await
        .expect("create custom narrowed role");
    let custom_key = store
        .create_lab_credential(
            fixture.lab_id,
            fixture.user_id,
            athena_core_control::ApiCredentialKind::LabApiKey,
            "REST Narrowed Custom Key",
            athena_core_control::LabRoleRef::custom(custom_role.id),
            None,
        )
        .await
        .expect("create custom-role lab key");

    let custom_body = browser_launch_body(&fixture, &format!("rest-custom-key-{}", Uuid::new_v4()));
    let mut with_bundle = custom_body.clone();
    with_bundle["upload_code_bundle"] = json!(true);
    let denied = post_browser_launch(
        &router,
        &fixture,
        &custom_key.token,
        "/prepare-and-start",
        &with_bundle,
    )
    .await;
    assert_eq!(denied.status(), StatusCode::FORBIDDEN);
    let custom_created = router
        .oneshot(
            HttpRequest::builder()
                .method("POST")
                .uri(format!("/api/v1/labs/{}/runs", fixture.lab_id))
                .header("authorization", format!("Bearer {}", custom_key.token))
                .header("content-type", "application/json")
                .body(Body::from(custom_body.to_string()))
                .expect("build custom REST v1 launch request"),
        )
        .await
        .expect("custom REST v1 launch response");
    assert_eq!(custom_created.status(), StatusCode::CREATED);
    let custom_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(custom_created.into_body(), usize::MAX)
            .await
            .unwrap(),
    )
    .unwrap();
    let custom_run_id =
        Uuid::parse_str(custom_json["id"].as_str().expect("custom run id")).unwrap();

    // Start the custom-authority run, let the coordinator place the attempt, and claim an executing attempt.
    let runtime = RuntimePlaneState::default();
    let coordinator = spawn_run_coordinator(
        athena_control_api::data_plane::DataPlaneState::default(),
        store.clone(),
        runtime.clone(),
        athena_control_api::edition::core_edition().limits,
        RunEngineConfig {
            max_concurrent_ticks: 2,
            poll_interval: Duration::from_millis(20),
            lease_ttl: std::time::Duration::from_secs(15),
            idle_recheck: std::time::Duration::from_millis(50),
            expansion_safety: ExpansionSafetyLimits::default(),
        },
    );
    let policy_evaluator = spawn_test_policy_evaluator(store.clone(), runtime.clone());
    store
        .transition_run_status(
            &format!("start-custom-{}", Uuid::new_v4()),
            custom_run_id,
            athena_core_control::lifecycle::RunStatus::Created,
            athena_core_control::lifecycle::RunStatus::Running,
            None,
        )
        .await
        .expect("start custom-authority run");
    wake_scheduler(&runtime);
    let initial_attempt = store
        .list_run_attempts(custom_run_id)
        .await
        .expect("list attempts")
        .into_iter()
        .next()
        .expect("initial attempt");
    let attempt = wait_for_attempt(
        &store,
        custom_run_id,
        &initial_attempt.node_id,
        AttemptStatus::PendingPlacement,
    )
    .await;
    let lease = claim_and_start(&store, &fixture, &attempt, 1, "custom-read-ceiling").await;

    // ActionReadAuthority projects the custom run authority and enforces it on LabReadAction.
    let read_authority = store
        .inspect_action_read_authority(&ActionAttemptMatch {
            identity: lease.identity.clone(),
            accepted_statuses: vec![AttemptStatus::Running],
        })
        .await
        .expect("inspect action read authority")
        .expect("active action read authority");
    assert_eq!(
        read_authority.run_authority,
        athena_core_control::AgentAuthority::LabRole {
            role: athena_core_control::LabRoleRef::custom(custom_role.id),
        }
    );
    athena_core_control_service::store::lab_access::require_action_read_access(
        store.pool(),
        store.authorization(),
        &read_authority,
        fixture.lab_id,
        athena_core_control_service::store::lab_access::LabReadAction::Runs,
    )
    .await
    .expect("custom role grants ViewRuns");
    let artifacts_err = athena_core_control_service::store::lab_access::require_action_read_access(
        store.pool(),
        store.authorization(),
        &read_authority,
        fixture.lab_id,
        athena_core_control_service::store::lab_access::LabReadAction::Artifacts,
    )
    .await
    .expect_err("custom role omits ViewArtifacts and must fail closed");
    assert!(
        matches!(
            artifacts_err,
            athena_core_control_service::store::StoreError::Forbidden(_)
        ),
        "expected Forbidden, got {artifacts_err:?}"
    );

    // RunProfileService::get_run_profile also enforces ViewRunProfiles for action callers.
    let read_data_plane = DataPlaneState::from_pairs(Default::default());
    let run_services = run_api_services_from_parts(
        athena_core_control::references::ReferenceUrls::new("https://frontend.example").unwrap(),
        store.clone(),
        runtime.clone(),
        core_edition(),
        None,
        Default::default(),
        new_response_waiters(),
        ExpansionSafetyLimits::default(),
        60,
        read_data_plane.clone(),
        AuthConfig::default(),
        60,
    );
    let block_worker =
        BlockWorkerGrpcAdapter::new(store.clone(), runtime, core_edition(), read_data_plane, 60);
    let grpc_router =
        with_run_and_block_worker_grpc_services(axum::Router::new(), run_services, block_worker);
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind RunProfile test server");
    let address = listener.local_addr().expect("RunProfile test address");
    let _server = tokio::spawn(async move {
        axum::serve(listener, grpc_router)
            .await
            .expect("serve RunProfile test server");
    });
    let mut profile_client = pb::run_profile_service_client::RunProfileServiceClient::connect(
        format!("http://{address}"),
    )
    .await
    .expect("connect RunProfile client");
    let human_token = issue_browser_token(&pool, fixture.user_id).await;
    let profile = profile_client
        .create_run_profile(human_request(
            pb::CreateRunProfileRequest {
                lab_id: fixture.lab_id.to_string(),
                name: format!("Action Ceiling Profile {}", Uuid::new_v4()),
                spec: Some(empty_profile_spec()),
            },
            &human_token,
        ))
        .await
        .expect("create profile as human")
        .into_inner();
    let profile_err = profile_client
        .get_run_profile(action_request(
            pb::GetRunProfileRequest {
                profile_id: profile.profile_id,
            },
            &lease,
        ))
        .await
        .expect_err("action under custom role lacking ViewRunProfiles must be rejected");
    assert_eq!(profile_err.code(), Code::PermissionDenied);
    coordinator.abort();
    policy_evaluator.abort();
}
