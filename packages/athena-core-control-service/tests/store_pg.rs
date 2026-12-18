//! Postgres-backed integration tests for the durable core-control store.
//!
//! These exercise `PgCoreControlStore` against a real, baseline-migrated
//! Postgres so the SQLx queries that own durable truth are covered end to end.
//! They are gated on `ATHENA_TEST_DATABASE_URL`: when it is unset (e.g. a plain
//! `cargo test --workspace` with no database available) every test prints a skip
//! line and returns, so the suite stays green without a database.
//!
//! A disposable, migrated Postgres and this env var are wired up by
//! `scripts/test-core-control-service-isolated.sh`, which runs this target as
//! part of the isolated core-control smoke.
//!
//! Fixtures are seeded with per-test random UUIDs and never truncate shared
//! tables, so the tests are independent and re-runnable against the same
//! database. Runs, plans, attempts, and outputs are created through the store's
//! own public API (`PgCoreControlStore`); ambient prerequisite rows
//! (users/teams/labs/workspaces/authoring contexts/compute pools/sessions/
//! transcripts) are inserted via raw SQL, mirroring the seed pattern in the
//! isolation script.

#[path = "../test_support/postgres_fixtures.rs"]
mod test_support;

#[path = "store_pg/attempt_resource_pg.rs"]
mod attempt_resource_pg;

#[path = "store_pg/scale_cutover_pg.rs"]
mod scale_cutover_pg;

#[path = "store_pg/lab_settings_pg.rs"]
mod lab_settings_pg;

use athena_core_control::runtime_input::RuntimeInput;
use athena_core_control::tool_permission::{PermissionAction, PermissionDecision};
use athena_core_control::workflow_model::{
    executable::{ExecutableExpander, ExecutableNodeKind, ExecutableWorkflow},
    executable_test_support as xt,
};
use std::collections::BTreeSet;
use std::{collections::BTreeMap, env, str::FromStr, time::Duration};

use athena_core_control::logical_value::{ArtifactRef, BlobRef, LogicalValue};
use athena_core_control::resources::{DockerGpuCapability, KubernetesAcceleratorProfile};
use athena_core_control::workflow_model::{
    BranchNode, CallNode, CallSource, NamedValueExpression, ValueExpression, WorkflowInterface,
    WorkflowIr, WorkflowNode, WorkflowNodeKind, WorkflowSpec,
};
use athena_core_control::{
    AttachmentSourceRevision, AttemptExpansionState, AttemptStatus, BlockCompletion, Failure,
    FailureKind, GateActionDefinition, GatePredicate, PublishedRefSelector, ResourceAllocation,
    RunAttachmentSelectionFence, RunLaunchSource, RunStatus, RunnerCapabilities,
    RuntimeCallParentCompletionDecision, RuntimeCallState, RuntimeCallbackKind,
    WakeGateActionParams,
};
use athena_core_control_service::store::session_api_authority::SessionApiPrincipal;
use athena_core_control_service::store::session_runtime_claims::TranscriptDriverClaim;
use athena_core_control_service::store::storage_usage::StorageAdmissionPolicy;
use athena_core_control_service::store::{
    authoring_context::{
        ApplyComputeEndpointHeartbeat, HeartbeatBindingApply, HeartbeatMaterializationApply,
    },
    compute_endpoints::{
        enroll_compute_endpoint, ComputeEndpointBackendRegistration, EnrollComputeEndpoint,
    },
    session_process_sessions::{
        create_starting as create_process_session,
        record_observation as record_process_observation, CreateProcessSessionRoute,
    },
};
use athena_core_control_service::store::{
    ActionAttemptCapability, ActionAttemptIdentity, ActionAttemptMatch, ActionEventAppend,
    ActiveAttemptRestore, AttemptCallbackCommit, AttemptCallbackIdentity, AttemptCallbackOwner,
    AttemptClaimRelease, AttemptDispatchClaim, AttemptDispatchDeferral, AttemptDispatchOutcome,
    AttemptExpansionApply, AttemptLeaseRenewal, AttemptPlacementUpdate, AttemptProjectionRow,
    AttemptStatusUpdate, CreatePreparedRunOutcome, EventAppend, EventAppendOutcome,
    ExecutionOutputCreate, ExecutionOutputOwner, ExecutionOutputTarget, InitialAttemptSpec,
    ManagedExecutionOutputSource, PgCoreControlStore, PreparedRunAdmission, PreparedRunCreate,
    PreparedRunGate, PreparedRunLaunchCommand, PreparedRunLaunchIdentity, PreparingRunCreate,
    PreparingRunFinalization, ReviewDecision, RunApiOutputPageRow, RunInputLineageCreate,
    RunLiveNotification, RunOutputSelection, RunPreparationClaimOutcome, RunPreparationIdentity,
    RunPreparationPhase, RunWakeTranscriptSeed, RuntimeCallActionRequest,
    RuntimeCallChildrenMaterialize, RuntimeCallCreate, RuntimeCallInputCreate,
    RuntimeCallReconcile, StoreConflictKind, StoreError, RUN_OUTPUT_NODE_ID,
};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::PgPool;
use tokio::time::{sleep, timeout};
use uuid::Uuid;

const TEST_CREDENTIAL_KEY: &str = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=";

fn resource_allocation(value: serde_json::Value) -> ResourceAllocation {
    ResourceAllocation::from_value(value).expect("canonical resource allocation")
}

fn run_failure(message: impl Into<String>) -> Failure {
    Failure::known(FailureKind::Internal, "run_failed", message)
}

mod model_route_fixture;
use model_route_fixture::seed_model_route;

#[path = "store_pg/attempt_concurrency_pg.rs"]
mod attempt_concurrency_pg;
#[path = "store_pg/compute_identity_cutover_pg.rs"]
mod compute_identity_cutover_pg;
#[path = "store_pg/dispatch_retry_pg.rs"]
mod dispatch_retry_pg;
#[path = "store_pg/endpoint_heartbeat_pg.rs"]
mod endpoint_heartbeat_pg;
#[path = "store_pg/enrollment_admission_pg.rs"]
mod enrollment_admission_pg;
#[path = "store_pg/event_lifecycle_pg.rs"]
mod event_lifecycle_pg;
#[path = "store_pg/gate_policy_pg.rs"]
mod gate_policy_pg;
#[path = "store_pg/inspector_reliability_pg.rs"]
mod inspector_reliability_pg;
#[path = "store_pg/output_lists_pg.rs"]
mod output_lists_pg;
#[path = "store_pg/run_summaries_pg.rs"]
mod run_summaries_pg;
#[path = "store_pg/scheduler_reads_pg.rs"]
mod scheduler_reads_pg;

#[path = "store_pg/read_wire.rs"]
mod read_wire;
use read_wire::WireCounter;
#[path = "store_pg/read_query_cutover_pg.rs"]
mod read_query_cutover_pg;
#[path = "store_pg/run_reads_pg.rs"]
mod run_reads_pg;

fn authorization(
) -> &'static athena_core_control_service::store::authorization::AuthorizationService {
    static AUTHORIZATION: std::sync::OnceLock<
        athena_core_control_service::store::authorization::AuthorizationService,
    > = std::sync::OnceLock::new();
    AUTHORIZATION.get_or_init(Default::default)
}

fn adaptive_named(name: &str, value: ValueExpression) -> NamedValueExpression {
    NamedValueExpression {
        name: name.to_string(),
        value,
    }
}

fn adaptive_literal(value: LogicalValue) -> ValueExpression {
    ValueExpression::Literal(value)
}

fn adaptive_call_node(id: &str, inputs: Vec<NamedValueExpression>) -> WorkflowNode {
    WorkflowNode {
        id: id.to_string(),
        label: id.to_string(),
        kind: WorkflowNodeKind::Call(CallNode {
            source: CallSource::Block("blocks.py:block".to_string()),
            code_selector: None,
            allow_failure: false,
        }),
        inputs,
    }
}

fn adaptive_ir(nodes: Vec<WorkflowNode>, outputs: Vec<NamedValueExpression>) -> WorkflowIr {
    WorkflowIr { nodes, outputs }
}

fn adaptive_blob(
    blob_id: Uuid,
    content_digest: &str,
    size_bytes: u64,
    media_type: Option<&str>,
    codec: Option<&str>,
) -> LogicalValue {
    LogicalValue::BlobRef(BlobRef {
        blob_id: blob_id.to_string(),
        content_digest: content_digest.to_string(),
        size_bytes,
        media_type: media_type.map(str::to_string),
        codec: codec.map(str::to_string),
    })
}

/// Connect a store to the test database, or return `None` (after printing the
/// skip line) when `ATHENA_TEST_DATABASE_URL` is unset.
async fn connect_store() -> Option<PgCoreControlStore> {
    let Ok(url) = env::var("ATHENA_TEST_DATABASE_URL") else {
        println!("skipped: ATHENA_TEST_DATABASE_URL not set");
        return None;
    };
    let pool = PgPoolOptions::new()
        .max_connections(5)
        .connect(&url)
        .await
        .expect("connect to ATHENA_TEST_DATABASE_URL");
    Some(PgCoreControlStore::new(pool))
}

#[tokio::test]
async fn materialization_heartbeat_rejects_branch_context_mismatch_transactionally() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let connection_owner_id = Uuid::new_v4();
    sqlx::query!(
        "UPDATE compute_endpoints \
         SET kind = 'daemon', connection_owner_id = $2, endpoint_instance_id = $3 \
         WHERE id = $1",
        seed.compute_endpoint_id,
        connection_owner_id,
        Uuid::new_v4(),
    )
    .execute(store.pool())
    .await
    .expect("make endpoint a connected sync daemon");
    let materialization_binding_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO context_materialization_bindings \
             (id, authoring_context_id, compute_endpoint_id, workspace_id, binding_kind, \
              binding_state, materialized_path) \
         VALUES ($1, $2, $3, $4, 'managed_worktree', 'active', $5)",
        materialization_binding_id,
        seed.authoring_context_id,
        seed.compute_endpoint_id,
        seed.workspace_id,
        "/tmp/athena-original",
    )
    .execute(store.pool())
    .await
    .expect("seed exact materialization binding");

    let heartbeat = |branch_name: &str, materialized_path: &str| ApplyComputeEndpointHeartbeat {
        compute_endpoint_id: seed.compute_endpoint_id,
        connection_owner_id,
        connection_generation: seed.connection_generation,
        connection_lease_expires_at: chrono::Utc::now() + chrono::Duration::minutes(5),
        telemetry: serde_json::json!({"test": "materialization-branch-fence"}),
        worker_limit: None,
        backends: vec![ComputeEndpointBackendRegistration {
            backend: athena_core_control::discovery_model::ExecutionBackend::Process,
            lane_limit: None,
        }],
        bindings: Vec::new(),
        materializations: vec![HeartbeatMaterializationApply {
            materialization_binding_id,
            authoring_context_id: seed.authoring_context_id,
            workspace_id: seed.workspace_id,
            branch_name: branch_name.to_owned(),
            materialized_path: materialized_path.to_owned(),
            observed_head_sha: Some("0123456789abcdef0123456789abcdef01234567".to_owned()),
            observed_is_dirty: false,
            observation_confidence: "exact".to_owned(),
        }],
    };

    assert!(matches!(
        store
            .apply_compute_endpoint_status_heartbeat(heartbeat(
                "feature/not-the-context",
                "/tmp/athena-wrong-branch",
            ))
            .await,
        Err(StoreError::Conflict(message))
            if message.contains("AuthoringContext branch and binding fence")
    ));
    let after_mismatch = sqlx::query_scalar!(
        "SELECT materialized_path FROM context_materialization_bindings WHERE id = $1",
        materialization_binding_id,
    )
    .fetch_one(store.pool())
    .await
    .expect("read binding after rejected heartbeat");
    assert_eq!(after_mismatch, "/tmp/athena-original");
    let mismatched_observation_exists = sqlx::query_scalar!(
        "SELECT EXISTS ( \
             SELECT 1 FROM context_materialization_observations \
             WHERE materialization_binding_id = $1 \
         ) AS \"exists!\"",
        materialization_binding_id,
    )
    .fetch_one(store.pool())
    .await
    .expect("check rejected observation");
    assert!(!mismatched_observation_exists);

    store
        .apply_compute_endpoint_status_heartbeat(heartbeat("main", "/tmp/athena-canonical-branch"))
        .await
        .expect("accept canonical branch observation");
    let accepted = sqlx::query!(
        "SELECT binding.materialized_path, observation.connection_generation, \
                observation.observation_confidence, observation.updated_at \
         FROM context_materialization_bindings binding \
         JOIN context_materialization_observations observation \
           ON observation.materialization_binding_id = binding.id \
         WHERE binding.id = $1",
        materialization_binding_id,
    )
    .fetch_one(store.pool())
    .await
    .expect("read accepted materialization observation");
    assert_eq!(accepted.materialized_path, "/tmp/athena-canonical-branch");
    assert_eq!(
        accepted.connection_generation,
        Some(seed.connection_generation)
    );
    assert_eq!(accepted.observation_confidence, "exact");

    store
        .apply_compute_endpoint_status_heartbeat(heartbeat("main", "/tmp/athena-canonical-branch"))
        .await
        .expect("accept repeated canonical materialization observation");
    let repeated_version = sqlx::query_scalar!(
        "SELECT updated_at FROM context_materialization_observations \
         WHERE materialization_binding_id = $1",
        materialization_binding_id,
    )
    .fetch_one(store.pool())
    .await
    .expect("read repeated materialization observation version");
    assert_eq!(repeated_version, accepted.updated_at);
}

#[tokio::test]
async fn materialization_heartbeat_ignores_an_orphaned_local_registry_entry() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let connection_owner_id = Uuid::new_v4();
    sqlx::query!(
        "UPDATE compute_endpoints \
         SET kind = 'daemon', connection_owner_id = $2, endpoint_instance_id = $3 \
         WHERE id = $1",
        seed.compute_endpoint_id,
        connection_owner_id,
        Uuid::new_v4(),
    )
    .execute(store.pool())
    .await
    .expect("make endpoint a connected sync daemon");
    let orphaned_binding_id = Uuid::new_v4();

    store
        .apply_compute_endpoint_status_heartbeat(ApplyComputeEndpointHeartbeat {
            compute_endpoint_id: seed.compute_endpoint_id,
            connection_owner_id,
            connection_generation: seed.connection_generation,
            connection_lease_expires_at: chrono::Utc::now() + chrono::Duration::minutes(5),
            telemetry: serde_json::json!({"test": "orphaned-local-materialization"}),
            worker_limit: None,
            backends: vec![ComputeEndpointBackendRegistration {
                backend: athena_core_control::discovery_model::ExecutionBackend::Process,
                lane_limit: None,
            }],
            bindings: Vec::new(),
            materializations: vec![HeartbeatMaterializationApply {
                materialization_binding_id: orphaned_binding_id,
                authoring_context_id: seed.authoring_context_id,
                workspace_id: seed.workspace_id,
                branch_name: "main".to_owned(),
                materialized_path: "/tmp/athena-orphaned-worktree".to_owned(),
                observed_head_sha: Some("0123456789abcdef0123456789abcdef01234567".to_owned()),
                observed_is_dirty: false,
                observation_confidence: "exact".to_owned(),
            }],
        })
        .await
        .expect("orphaned local registry entry must not poison the endpoint heartbeat");

    let persisted = sqlx::query_scalar!(
        "SELECT EXISTS ( \
             SELECT 1 FROM context_materialization_observations \
             WHERE materialization_binding_id = $1 \
         ) AS \"exists!\"",
        orphaned_binding_id,
    )
    .fetch_one(store.pool())
    .await
    .expect("check ignored orphan observation");
    assert!(!persisted);
}

#[tokio::test]
async fn unchanged_repository_heartbeat_does_not_claim_a_surface_mutation() {
    let Some(store) = connect_store().await else {
        return;
    };
    for managed in [false, true] {
        let seed = seed(store.pool()).await;
        let connection_owner_id = Uuid::new_v4();
        let root_binding_id = Uuid::new_v4();
        let head_sha = "0123456789abcdef0123456789abcdef01234567";
        let local_path = "/tmp/athena-unchanged-root";
        let workspace = sqlx::query!(
            "SELECT name, repo_url AS \"repo_url!\" FROM workspaces WHERE id = $1",
            seed.workspace_id,
        )
        .fetch_one(store.pool())
        .await
        .expect("read workspace");

        sqlx::query!(
            "UPDATE compute_endpoints \
         SET kind = 'daemon', connection_owner_id = $2, endpoint_instance_id = $3 \
         WHERE id = $1",
            seed.compute_endpoint_id,
            connection_owner_id,
            Uuid::new_v4(),
        )
        .execute(store.pool())
        .await
        .expect("make endpoint a connected sync daemon");
        sqlx::query!(
            "UPDATE authoring_contexts SET display_name = $2 WHERE id = $1",
            seed.authoring_context_id,
            &workspace.name,
        )
        .execute(store.pool())
        .await
        .expect("align the canonical context display name");
        sqlx::query!(
            "INSERT INTO compute_endpoint_repository_mounts \
             (id, compute_endpoint_id, workspace_id, local_path, canonical_remote_name) \
         VALUES ($1, $2, $3, $4, 'origin')",
            Uuid::new_v4(),
            seed.compute_endpoint_id,
            seed.workspace_id,
            local_path,
        )
        .execute(store.pool())
        .await
        .expect("seed repository mount");
        sqlx::query!(
            "INSERT INTO context_materialization_bindings \
             (id, authoring_context_id, compute_endpoint_id, workspace_id, binding_kind, \
              binding_state, materialized_path) \
         VALUES ($1, $2, $3, $4, $6, 'active', $5)",
            root_binding_id,
            seed.authoring_context_id,
            seed.compute_endpoint_id,
            seed.workspace_id,
            if managed {
                "/worktrees/main"
            } else {
                local_path
            },
            if managed {
                "managed_worktree"
            } else {
                "repository_root"
            },
        )
        .execute(store.pool())
        .await
        .expect("seed context binding");
        sqlx::query!(
            "INSERT INTO context_materialization_observations \
             (materialization_binding_id, authoring_context_id, connection_generation, \
              observed_head_sha, observed_is_dirty, observation_confidence, last_seen_at) \
         VALUES ($1, $2, $3, $4, false, 'exact', now() - interval '1 hour')",
            root_binding_id,
            seed.authoring_context_id,
            seed.connection_generation,
            head_sha,
        )
        .execute(store.pool())
        .await
        .expect("seed current root observation");
        let observation_version = sqlx::query_scalar!(
            "SELECT updated_at FROM context_materialization_observations \
         WHERE materialization_binding_id = $1",
            root_binding_id,
        )
        .fetch_one(store.pool())
        .await
        .expect("read initial observation version");

        let mut command = ApplyComputeEndpointHeartbeat {
            compute_endpoint_id: seed.compute_endpoint_id,
            connection_owner_id,
            connection_generation: seed.connection_generation,
            connection_lease_expires_at: chrono::Utc::now() + chrono::Duration::minutes(5),
            telemetry: serde_json::json!({"test": "unchanged-root"}),
            worker_limit: None,
            backends: vec![ComputeEndpointBackendRegistration {
                backend: athena_core_control::discovery_model::ExecutionBackend::Process,
                lane_limit: None,
            }],
            bindings: vec![HeartbeatBindingApply {
                workspace_id: seed.workspace_id,
                repo_url: Some(workspace.repo_url),
                canonical_remote_name: Some("origin".to_owned()),
                current_branch: Some("main".to_owned()),
                current_branch_supplied: true,
                last_commit_sha: Some(head_sha.to_owned()),
                last_commit_sha_supplied: true,
                is_dirty: Some(false),
                is_dirty_supplied: true,
            }],
            materializations: Vec::new(),
        };
        let unchanged = store
            .apply_compute_endpoint_status_heartbeat(command.clone())
            .await
            .expect("apply an unchanged repository heartbeat");
        assert!(unchanged.changed_workspace_ids.is_empty());

        let reconcile_claims = sqlx::query_scalar!(
            "SELECT COUNT(*)::bigint AS \"count!\" \
         FROM session_attachment_mutation_claims \
         WHERE authoring_context_id = $1 \
           AND operation_kind = 'workspace_binding_reconcile'",
            seed.authoring_context_id,
        )
        .fetch_one(store.pool())
        .await
        .expect("count reconcile mutation claims");
        assert_eq!(reconcile_claims, 0);
        let observation = sqlx::query!(
            "SELECT last_seen_at > now() - interval '1 minute' AS \"fresh!\", \
                updated_at \
         FROM context_materialization_observations \
         WHERE materialization_binding_id = $1",
            root_binding_id,
        )
        .fetch_one(store.pool())
        .await
        .expect("read refreshed observation timestamp");
        assert_eq!(
            observation.fresh, !managed,
            "root reports must not refresh managed observations"
        );
        assert_eq!(observation.updated_at, observation_version);

        if !managed {
            sqlx::query!(
                "UPDATE context_materialization_observations
                         SET connection_generation = NULL WHERE materialization_binding_id = $1",
                root_binding_id
            )
            .execute(store.pool())
            .await
            .unwrap();
            store
                .apply_compute_endpoint_status_heartbeat(command.clone())
                .await
                .unwrap();
            let generation = sqlx::query_scalar!(
                "SELECT connection_generation FROM context_materialization_observations
                WHERE materialization_binding_id = $1",
                root_binding_id
            )
            .fetch_one(store.pool())
            .await
            .unwrap();
            assert_eq!(
                generation, None,
                "a repository report cannot acknowledge a binding"
            );
        }

        for change in 0..3 {
            match change {
                0 => command.bindings[0].last_commit_sha = Some("b".repeat(40)),
                1 => command.bindings[0].is_dirty = Some(true),
                _ => command.bindings[0].current_branch = None,
            }
            let changed = store
                .apply_compute_endpoint_status_heartbeat(command.clone())
                .await
                .unwrap();
            assert_eq!(
                changed.changed_workspace_ids,
                if managed {
                    vec![]
                } else {
                    vec![seed.workspace_id]
                },
                "root change {change}, managed {managed}"
            );
            let repeated = store
                .apply_compute_endpoint_status_heartbeat(command.clone())
                .await
                .unwrap();
            assert!(
                repeated.changed_workspace_ids.is_empty(),
                "repeated root change {change}"
            );
        }
    }
}

#[tokio::test]
async fn runtime_call_ledger_replays_materializes_and_closes_durably() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let (run_id, parent_attempt_id) = placed_attempt(&store, &seed).await;
    store
        .claim_attempt_dispatch(
            &request_id("runtime-call-claim"),
            parent_attempt_id,
            dispatch_claim("runtime-call", &seed),
        )
        .await
        .expect("claim runtime-call parent");
    store
        .transition_attempt_status(
            &request_id("runtime-call-running"),
            run_id,
            "node-a",
            1,
            AttemptStatus::Dispatched,
            AttemptStatus::Running,
            empty_status_update(),
        )
        .await
        .expect("start runtime-call parent");

    let action_match = ActionAttemptMatch {
        identity: ActionAttemptIdentity {
            execution_attempt_id: parent_attempt_id,
            compute_endpoint_id: seed.compute_endpoint_id,
            compute_endpoint_backend_id: seed.compute_endpoint_backend_id,

            dispatch_id: "dispatch-runtime-call".to_string(),
            capability: ActionAttemptCapability::new("token-runtime-call")
                .expect("runtime-call capability"),
        },
        accepted_statuses: vec![AttemptStatus::Running],
    };
    let resolved_request = serde_json::json!({
        "source": {"kind": "block", "block_key": "blocks/score.py:score"},
        "exact_code_ref": {"repo_url": "example.test/repo", "commit_sha": "abc123"},
        "inputs": {},
    });
    let create = RuntimeCallCreate {
        action_match: action_match.clone(),
        call_key: "score:0".to_string(),
        request_hash: athena_core_control::canonical_runtime_call_request_hash(&resolved_request),
        source: resolved_request["source"].clone(),
        exact_code_ref: resolved_request["exact_code_ref"].clone(),
        expected_output_names: Vec::new(),
        inputs: Vec::new(),
    };
    let created = store
        .create_runtime_call(create.clone())
        .await
        .expect("create runtime call");
    assert!(!created.idempotent_replay);
    assert_eq!(created.call.state, RuntimeCallState::Pending);
    assert_eq!(created.call.version, 1);

    let replay = store
        .create_runtime_call(create.clone())
        .await
        .expect("replay runtime call");
    assert!(replay.idempotent_replay);
    assert_eq!(replay.call.runtime_call_id, created.call.runtime_call_id);

    let mut changed = create;
    changed.request_hash = athena_core_control::canonical_runtime_call_request_hash(
        &serde_json::json!({"different": true}),
    );
    assert!(matches!(
        store.create_runtime_call(changed).await,
        Err(StoreError::Conflict(_))
    ));

    let child_node_id = format!("runtime/{}/root", created.call.runtime_call_id);
    let mut child =
        initial_attempt_spec_with_output_names(&child_node_id, vec!["value".to_string()]);
    child.parent_node_id = Some("node-a".to_string());
    child.parent_attempt_id = Some(parent_attempt_id);
    let materialize = RuntimeCallChildrenMaterialize {
        runtime_call_id: created.call.runtime_call_id,
        expected_version: created.call.version,
        child_root_node_id: child_node_id.clone(),
        child_attempts: vec![child],
        admission: athena_core_control_service::store::ExpansionAdmission {
            max_state_bytes: 1_000_000,
        },
    };
    let materialized = store
        .materialize_runtime_call_children(materialize.clone())
        .await
        .expect("materialize runtime-call child");
    assert!(!materialized.idempotent_replay);
    assert_eq!(materialized.call.state, RuntimeCallState::Running);
    assert_eq!(materialized.call.version, 2);
    assert_eq!(materialized.child_attempts.len(), 1);
    assert_eq!(
        materialized.child_attempts[0].runtime_call_id,
        Some(created.call.runtime_call_id)
    );

    let materialized_replay = store
        .materialize_runtime_call_children(materialize)
        .await
        .expect("replay runtime-call child materialization");
    assert!(materialized_replay.idempotent_replay);
    assert_eq!(materialized_replay.child_attempts.len(), 1);
    store
        .mark_attempt_pending_placement(
            &request_id("runtime-call-child-placement"),
            materialized_replay.child_attempts[0].execution_attempt_id,
            seed.compute_pool_id,
            placement_update(),
        )
        .await
        .expect("place runtime-call child");

    let action_request = RuntimeCallActionRequest {
        action_match,
        call_key: "score:0".to_string(),
    };
    let canceled = store
        .cancel_runtime_call(action_request.clone())
        .await
        .expect("request runtime-call cancellation");
    assert!(canceled.changed);
    let canceled_call = canceled.call.expect("canceled call");
    assert_eq!(canceled_call.state, RuntimeCallState::Running);
    assert!(canceled_call.cancel_requested_at.is_some());
    drain_run_policy(&store, run_id).await;
    let candidates = store
        .list_pending_placement_attempts(seed.compute_pool_id, None, &[], Some("process"), &[])
        .await
        .expect("list candidates after cancellation");
    assert!(candidates.iter().all(|attempt| attempt.execution_attempt_id
        != materialized_replay.child_attempts[0].execution_attempt_id));
    assert!(matches!(
        store
            .claim_attempt_dispatch(
                &request_id("runtime-call-child-canceled-claim"),
                materialized_replay.child_attempts[0].execution_attempt_id,
                dispatch_claim("runtime-call-child-canceled", &seed),
            )
            .await,
        Ok(AttemptDispatchOutcome::Deferred(
            AttemptDispatchDeferral::RuntimeCallInactive
        ))
    ));

    store
        .transition_attempt_status(
            &request_id("runtime-call-child-failed"),
            run_id,
            &child_node_id,
            1,
            AttemptStatus::PendingPlacement,
            AttemptStatus::Failed,
            AttemptStatusUpdate {
                error_message: Some("child failed".to_string()),
                ..empty_status_update()
            },
        )
        .await
        .expect("fail runtime-call child");
    let failed = store
        .reconcile_runtime_call(RuntimeCallReconcile {
            runtime_call_id: created.call.runtime_call_id,
            expected_version: canceled_call.version,
            new_state: RuntimeCallState::Failed,
            child_root_node_id: None,
            outputs: BTreeMap::new(),
            error_kind: Some("child_failed".to_string()),
            error_message: Some("child failed".to_string()),
        })
        .await
        .expect("reconcile failed runtime call");
    assert!(failed.changed);
    assert_eq!(
        failed.call.as_ref().map(|call| call.state),
        Some(RuntimeCallState::Failed)
    );

    let consumed = store
        .consume_runtime_call(action_request)
        .await
        .expect("consume failed runtime call");
    assert!(consumed.changed);
    assert!(consumed
        .call
        .as_ref()
        .and_then(|call| call.result_consumed_at)
        .is_some());
    let completion = store
        .runtime_call_parent_completion_for_attempt(parent_attempt_id)
        .await
        .expect("inspect parent runtime calls");
    assert_eq!(
        completion.decision,
        RuntimeCallParentCompletionDecision::Complete
    );
}

#[tokio::test]
async fn runtime_call_reconciliation_pages_past_a_waiting_prefix() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let (run_id, parent_attempt_id) = placed_attempt(&store, &seed).await;
    let waiting_ids = (0..128).map(|_| Uuid::new_v4()).collect::<Vec<_>>();
    let waiting_keys = (0..128)
        .map(|index| format!("waiting-{index:03}"))
        .collect::<Vec<_>>();
    sqlx::query!(
        r#"
        INSERT INTO runtime_calls (
            id,
            parent_execution_attempt_id, run_id,
            call_key,
            request_hash,
            state,
            source,
            exact_code_ref,
            expected_output_names,
            child_root_node_id,
            created_at,
            updated_at
        )
        SELECT seeded.id,
               $3, (SELECT run_id FROM execution_attempts WHERE id = $3),
               seeded.call_key,
               $4,
               'running',
               '{"kind":"block","block_key":"blocks/waiting.py:waiting"}'::jsonb,
               '{"repo_url":"example.test/store-fixture","commit_sha":"abc123"}'::jsonb,
               '[]'::jsonb,
               'runtime/waiting/root',
               now() - interval '1 day',
               now() - interval '1 day'
        FROM UNNEST($1::uuid[], $2::text[]) AS seeded(id, call_key)
        "#,
        &waiting_ids,
        &waiting_keys,
        parent_attempt_id,
        "7".repeat(64),
    )
    .execute(store.pool())
    .await
    .expect("seed waiting reconciliation prefix");
    let pending_id = Uuid::new_v4();
    sqlx::query!(
        r#"
        INSERT INTO runtime_calls (
            id,
            parent_execution_attempt_id, run_id,
            call_key,
            request_hash,
            state,
            source,
            exact_code_ref,
            expected_output_names,
            created_at,
            updated_at
        )
        VALUES (
            $1, $2, (SELECT run_id FROM execution_attempts WHERE id = $2), 'later-pending', $3, 'pending',
            '{"kind":"block","block_key":"blocks/later.py:later"}'::jsonb,
            '{"repo_url":"example.test/store-fixture","commit_sha":"abc123"}'::jsonb,
            '[]'::jsonb,
            now(), now()
        )
        "#,
        pending_id,
        parent_attempt_id,
        "6".repeat(64),
    )
    .execute(store.pool())
    .await
    .expect("seed later pending runtime call");

    let first = store
        .list_reconcilable_runtime_calls(run_id, None, 128)
        .await
        .expect("read first reconciliation page");
    assert_eq!(first.calls.len(), 128);
    assert!(first
        .calls
        .iter()
        .all(|call| call.state == RuntimeCallState::Running));
    let cursor = first.next_cursor.expect("waiting prefix has a next page");
    let second = store
        .list_reconcilable_runtime_calls(run_id, Some(cursor), 128)
        .await
        .expect("read second reconciliation page");
    assert_eq!(
        second
            .calls
            .iter()
            .map(|call| call.runtime_call_id)
            .collect::<Vec<_>>(),
        vec![pending_id]
    );
    assert!(second.next_cursor.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn runtime_call_output_publication_rechecks_after_concurrent_tombstone() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let (run_id, parent_attempt_id) = placed_attempt(&store, &seed).await;
    store
        .claim_attempt_dispatch(
            &request_id("runtime-output-publication-parent-claim"),
            parent_attempt_id,
            dispatch_claim("runtime-output-publication-parent", &seed),
        )
        .await
        .expect("claim runtime-output publication parent");
    store
        .transition_attempt_status(
            &request_id("runtime-output-publication-parent-running"),
            run_id,
            "node-a",
            1,
            AttemptStatus::Dispatched,
            AttemptStatus::Running,
            empty_status_update(),
        )
        .await
        .expect("start runtime-output publication parent");
    let authored_request = serde_json::json!({
        "source": {"kind": "block", "block_key": "blocks/source.py:source"},
        "inputs": {},
    });
    let created = store
        .create_runtime_call(RuntimeCallCreate {
            action_match: ActionAttemptMatch {
                identity: ActionAttemptIdentity {
                    execution_attempt_id: parent_attempt_id,
                    compute_endpoint_id: seed.compute_endpoint_id,
                    compute_endpoint_backend_id: seed.compute_endpoint_backend_id,

                    dispatch_id: "dispatch-runtime-output-publication-parent".to_string(),
                    capability: ActionAttemptCapability::new(
                        "token-runtime-output-publication-parent",
                    )
                    .expect("capability"),
                },
                accepted_statuses: vec![AttemptStatus::Running],
            },
            call_key: "output-race".to_string(),
            request_hash: athena_core_control::canonical_runtime_call_request_hash(
                &authored_request,
            ),
            source: authored_request["source"].clone(),
            exact_code_ref: serde_json::json!({
                "repo_url": "example.test/store-fixture",
                "commit_sha": TEST_COMMIT_SHA,
            }),
            expected_output_names: vec!["value".to_string()],
            inputs: Vec::new(),
        })
        .await
        .expect("create output-race runtime call");
    let child_node_id = format!("runtime/{}/root", created.call.runtime_call_id);
    let mut child = initial_attempt_spec(&child_node_id);
    child.parent_node_id = Some("node-a".to_string());
    child.parent_attempt_id = Some(parent_attempt_id);
    let materialized = store
        .materialize_runtime_call_children(RuntimeCallChildrenMaterialize {
            runtime_call_id: created.call.runtime_call_id,
            expected_version: created.call.version,
            child_root_node_id: child_node_id.clone(),
            child_attempts: vec![child],
            admission: athena_core_control_service::store::ExpansionAdmission {
                max_state_bytes: 1_000_000,
            },
        })
        .await
        .expect("materialize output-race child");
    let child_attempt_id = materialized.child_attempts[0].execution_attempt_id;
    let execution_output_id = Uuid::new_v4();
    sqlx::query!(
        "WITH inserted AS (
            INSERT INTO execution_outputs (id, owner_kind, execution_attempt_id, lab_id, run_id,
                node_id, output_name, resolution_origin, output_generation_id, value, tags, output_metadata)
            VALUES ($1, 'attempt', $2, $3, $4, $5, 'value', 'executed', $1, $6, '[]', '{}')
            RETURNING id)
         INSERT INTO execution_output_references (execution_output_id, path, content_hash)
         SELECT id, '', $7 FROM inserted",
        execution_output_id, child_attempt_id, seed.lab_id, run_id, child_node_id,
        sqlx::types::Json(LogicalValue::BlobRef(BlobRef { blob_id: format!("sha256:{}", "5".repeat(64)), content_digest: "5".repeat(64).to_string(), size_bytes: 0, media_type: Some("application/json".into()), codec: Some("json".into()) })) as _, "5".repeat(64),
    ).execute(store.pool()).await.expect("seed live child execution output");
    sqlx::query!(
        "UPDATE execution_attempts SET status = 'succeeded' WHERE id = $1",
        child_attempt_id
    )
    .execute(store.pool())
    .await
    .expect("terminalize output-race child");

    let mut tombstone_tx = store.pool().begin().await.expect("begin tombstone winner");
    sqlx::query_scalar!(
        "SELECT id AS \"id!\" FROM execution_outputs WHERE id = $1 FOR UPDATE",
        execution_output_id,
    )
    .fetch_one(&mut *tombstone_tx)
    .await
    .expect("lock output for tombstone winner");
    let reconcile_application = format!("athena-rt-out-{}", Uuid::new_v4().simple());
    let reconcile_store = PgCoreControlStore::new(connect_named_pool(&reconcile_application).await);
    let runtime_call_id = created.call.runtime_call_id;
    let expected_version = materialized.call.version;
    let reconcile = tokio::spawn(async move {
        reconcile_store
            .reconcile_runtime_call(RuntimeCallReconcile {
                runtime_call_id,
                expected_version,
                new_state: RuntimeCallState::Succeeded,
                child_root_node_id: None,
                outputs: BTreeMap::from([("value".to_string(), execution_output_id)]),
                error_kind: None,
                error_message: None,
            })
            .await
    });
    wait_for_database_lock(store.pool(), &reconcile_application).await;
    sqlx::query!(
        "UPDATE execution_outputs SET deleted_at = now(), deleted_reason = 'race_test' \
         WHERE id = $1",
        execution_output_id,
    )
    .execute(&mut *tombstone_tx)
    .await
    .expect("tombstone locked output");
    tombstone_tx
        .commit()
        .await
        .expect("commit tombstone winner");

    assert!(matches!(
        timeout(Duration::from_secs(5), reconcile)
            .await
            .expect("reconciliation finishes after tombstone")
            .expect("reconciliation task"),
        Err(StoreError::Conflict(message)) if message.contains("is not the live")
    ));
    let state = sqlx::query_scalar!(
        "SELECT state AS \"state!\" FROM runtime_calls WHERE id = $1",
        created.call.runtime_call_id,
    )
    .fetch_one(store.pool())
    .await
    .expect("read runtime call after lost publication race");
    assert_eq!(state, "running");
    let output_count = sqlx::query_scalar!(
        "SELECT COUNT(*)::bigint AS \"count!\" FROM runtime_call_outputs \
         WHERE runtime_call_id = $1",
        created.call.runtime_call_id,
    )
    .fetch_one(store.pool())
    .await
    .expect("count runtime outputs after lost publication race");
    assert_eq!(output_count, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn artifact_deletion_rechecks_a_concurrent_runtime_output_publication_pin() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let (run_id, parent_attempt_id) = placed_attempt(&store, &seed).await;
    store
        .claim_attempt_dispatch(
            &request_id("runtime-output-pin-parent-claim"),
            parent_attempt_id,
            dispatch_claim("runtime-output-pin-parent", &seed),
        )
        .await
        .expect("claim runtime-output pin parent");
    store
        .transition_attempt_status(
            &request_id("runtime-output-pin-parent-running"),
            run_id,
            "node-a",
            1,
            AttemptStatus::Dispatched,
            AttemptStatus::Running,
            empty_status_update(),
        )
        .await
        .expect("start runtime-output pin parent");
    let authored_request = serde_json::json!({
        "source": {"kind": "block", "block_key": "blocks/source.py:source"},
        "inputs": {},
    });
    let created = store
        .create_runtime_call(RuntimeCallCreate {
            action_match: ActionAttemptMatch {
                identity: ActionAttemptIdentity {
                    execution_attempt_id: parent_attempt_id,
                    compute_endpoint_id: seed.compute_endpoint_id,
                    compute_endpoint_backend_id: seed.compute_endpoint_backend_id,

                    dispatch_id: "dispatch-runtime-output-pin-parent".to_string(),
                    capability: ActionAttemptCapability::new("token-runtime-output-pin-parent")
                        .expect("capability"),
                },
                accepted_statuses: vec![AttemptStatus::Running],
            },
            call_key: "output-pin-race".to_string(),
            request_hash: athena_core_control::canonical_runtime_call_request_hash(
                &authored_request,
            ),
            source: authored_request["source"].clone(),
            exact_code_ref: serde_json::json!({
                "repo_url": "example.test/store-fixture",
                "commit_sha": TEST_COMMIT_SHA,
            }),
            expected_output_names: vec!["value".to_string()],
            inputs: Vec::new(),
        })
        .await
        .expect("create output-pin runtime call");
    let child_node_id = format!("runtime/{}/root", created.call.runtime_call_id);
    let mut child =
        initial_attempt_spec_with_output_names(&child_node_id, vec!["value".to_string()]);
    child.parent_node_id = Some("node-a".to_string());
    child.parent_attempt_id = Some(parent_attempt_id);
    let materialized = store
        .materialize_runtime_call_children(RuntimeCallChildrenMaterialize {
            runtime_call_id: created.call.runtime_call_id,
            expected_version: created.call.version,
            child_root_node_id: child_node_id.clone(),
            child_attempts: vec![child],
            admission: athena_core_control_service::store::ExpansionAdmission {
                max_state_bytes: 1_000_000,
            },
        })
        .await
        .expect("materialize output-pin child");
    let child_attempt_id = materialized.child_attempts[0].execution_attempt_id;
    let artifact_id = Uuid::new_v4();
    sqlx::query!(
        r#"
        INSERT INTO artifacts (
            id,
            lab_id,
            run_id,
            node_id,
            created_by,
            name,
            tags,
            metadata,
            source_kind
        )
        VALUES (
            $1, $2, $3, $4, $5, 'runtime-output-pin',
            ARRAY[]::varchar[], '{}'::jsonb, 'execution'
        )
        "#,
        artifact_id,
        seed.lab_id,
        run_id,
        child_node_id,
        seed.user_id,
    )
    .execute(store.pool())
    .await
    .expect("seed artifact for output-pin race");
    let execution_output_id = Uuid::new_v4();
    sqlx::query!(
        "WITH inserted AS (
            INSERT INTO execution_outputs (id, owner_kind, execution_attempt_id, lab_id, run_id,
                node_id, output_name, resolution_origin, output_generation_id, value, tags, output_metadata)
            VALUES ($1, 'attempt', $2, $3, $4, $5, 'value', 'executed', $1, $6, '[]', '{}')
            RETURNING id)
         INSERT INTO execution_output_references (execution_output_id, path, artifact_id)
         SELECT id, '', $7 FROM inserted",
        execution_output_id, child_attempt_id, seed.lab_id, run_id, child_node_id,
        sqlx::types::Json(LogicalValue::ArtifactRef(ArtifactRef { artifact_id: artifact_id.to_string(), name: None, external_uri: None, content: None })) as _, artifact_id,
    ).execute(store.pool()).await.expect("seed live artifact-backed child output");
    sqlx::query!(
        "UPDATE execution_attempts SET status = 'succeeded' WHERE id = $1",
        child_attempt_id
    )
    .execute(store.pool())
    .await
    .expect("terminalize output-pin child");

    let mut blocker = store.pool().begin().await.expect("begin output blocker");
    sqlx::query_scalar!(
        "SELECT id AS \"id!\" FROM execution_outputs WHERE id = $1 FOR UPDATE",
        execution_output_id,
    )
    .fetch_one(&mut *blocker)
    .await
    .expect("lock output before publication");

    let reconcile_application = format!("athena-rt-publish-{}", Uuid::new_v4().simple());
    let reconcile_store = PgCoreControlStore::new(connect_named_pool(&reconcile_application).await);
    let runtime_call_id = created.call.runtime_call_id;
    let expected_version = materialized.call.version;
    let reconcile = tokio::spawn(async move {
        reconcile_store
            .reconcile_runtime_call(RuntimeCallReconcile {
                runtime_call_id,
                expected_version,
                new_state: RuntimeCallState::Succeeded,
                child_root_node_id: None,
                outputs: BTreeMap::from([("value".to_string(), execution_output_id)]),
                error_kind: None,
                error_message: None,
            })
            .await
    });
    wait_for_database_lock(store.pool(), &reconcile_application).await;

    let delete_application = format!("athena-rt-delete-{}", Uuid::new_v4().simple());
    let delete_pool = connect_named_pool(&delete_application).await;
    let deletion = tokio::spawn(async move {
        athena_core_control_service::store::artifacts_write::delete_artifact(
            &delete_pool,
            artifact_id,
            "runtime_output_publication_pin_race",
        )
        .await
    });
    wait_for_database_lock(store.pool(), &delete_application).await;
    blocker
        .commit()
        .await
        .expect("release output publication winner");

    let reconciled = timeout(Duration::from_secs(5), reconcile)
        .await
        .expect("publication finishes after blocker")
        .expect("publication task")
        .expect("publication wins the output lock");
    assert_eq!(
        reconciled.call.as_ref().map(|call| call.state),
        Some(RuntimeCallState::Succeeded)
    );
    assert!(matches!(
        timeout(Duration::from_secs(5), deletion)
            .await
            .expect("deletion rechecks after publication")
            .expect("deletion task"),
        Err(StoreError::Conflict(message)) if message.contains("pinned by its live parent attempt")
    ));
    let artifact_exists = sqlx::query_scalar!(
        "SELECT EXISTS (SELECT 1 FROM artifacts WHERE id = $1) AS \"exists!\"",
        artifact_id,
    )
    .fetch_one(store.pool())
    .await
    .expect("inspect artifact after lost deletion race");
    assert!(artifact_exists);
    let deleted_at = sqlx::query_scalar!(
        "SELECT deleted_at FROM execution_outputs WHERE id = $1",
        execution_output_id,
    )
    .fetch_one(store.pool())
    .await
    .expect("inspect output after lost deletion race");
    assert!(deleted_at.is_none());
}

#[tokio::test]
async fn runtime_call_input_lineage_uses_available_outputs_without_consumption_grants() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let (run_id, parent_attempt_id) = placed_attempt(&store, &seed).await;
    store
        .claim_attempt_dispatch(
            &request_id("runtime-call-input-lineage-claim"),
            parent_attempt_id,
            dispatch_claim("runtime-call-input-lineage", &seed),
        )
        .await
        .expect("claim runtime-call input parent");
    store
        .transition_attempt_status(
            &request_id("runtime-call-input-lineage-running"),
            run_id,
            "node-a",
            1,
            AttemptStatus::Dispatched,
            AttemptStatus::Running,
            empty_status_update(),
        )
        .await
        .expect("start runtime-call input parent");

    let source_output = consumed_runtime_data_output(
        &store,
        &seed,
        parent_attempt_id,
        "runtime-call-input-lineage",
        "source:0",
        &"e".repeat(64),
    )
    .await;
    let source_output_id = source_output.execution_output_id;
    let source_call_id = sqlx::query_scalar!(
        "UPDATE runtime_calls SET result_consumed_at = NULL WHERE parent_execution_attempt_id = $1 AND call_key = 'source:0' RETURNING id",
        parent_attempt_id,
    ).fetch_one(store.pool()).await.expect("make successful source unconsumed");

    let action_match = ActionAttemptMatch {
        identity: ActionAttemptIdentity {
            execution_attempt_id: parent_attempt_id,
            compute_endpoint_id: seed.compute_endpoint_id,
            compute_endpoint_backend_id: seed.compute_endpoint_backend_id,

            dispatch_id: "dispatch-runtime-call-input-lineage".to_string(),
            capability: ActionAttemptCapability::new("token-runtime-call-input-lineage")
                .expect("capability"),
        },
        accepted_statuses: vec![AttemptStatus::Running],
    };
    let forged_source_value = serde_json::json!({
        "__data_ref__": true,
        "execution_output_id": source_output_id,
        "storage_key": "f".repeat(64),
        "content_hash": "f".repeat(64),
        "format": "pickle",
        "mime_type": "application/x-forged",
        "size_bytes": 999_999,
        "name": "forged-name",
        "step_id": "forged-step",
        "tags": ["forged-tag"],
        "metadata": {"forged": true},
        "unexpected": "discarded",
    });
    let dependent_request = serde_json::json!({
        "source": {"kind": "block", "block_key": "blocks/dependent.py:dependent"},
        "inputs": {"source": forged_source_value.clone()},
    });
    let create = RuntimeCallCreate {
        action_match: action_match.clone(),
        call_key: "dependent:0".to_string(),
        request_hash: athena_core_control::canonical_runtime_call_request_hash(&dependent_request),
        source: dependent_request["source"].clone(),
        exact_code_ref: serde_json::json!({
            "repo_url": "example.test/store-fixture",
            "commit_sha": TEST_COMMIT_SHA,
        }),
        expected_output_names: Vec::new(),
        inputs: vec![RuntimeCallInputCreate {
            input_name: "source".to_string(),
            value: RuntimeInput::ExistingExecutionOutput(source_output_id),
        }],
    };

    let unconsumed = store
        .create_runtime_call(create.clone())
        .await
        .expect("available output does not require a consumption grant");

    sqlx::query!(
        "UPDATE runtime_calls SET result_consumed_at = now() WHERE id = $1",
        source_call_id,
    )
    .execute(store.pool())
    .await
    .expect("consume source runtime call");
    let accepted = store
        .create_runtime_call(create.clone())
        .await
        .expect("consumed successful source output is valid lineage");
    assert_eq!(
        accepted.call.runtime_call_id,
        unconsumed.call.runtime_call_id
    );
    assert_eq!(accepted.call.state, RuntimeCallState::Pending);
    assert_eq!(
        accepted.call.inputs[0].value,
        RuntimeInput::ExistingExecutionOutput(source_output_id)
    );
    let accepted_inputs = accepted.call.inputs.clone();
    drop(accepted);
    let replay = store
        .create_runtime_call(create.clone())
        .await
        .expect("replay after the canonicalized admission response is lost");
    assert!(replay.idempotent_replay);
    assert_eq!(replay.call.inputs, accepted_inputs);

    let mut nested_create = create.clone();
    nested_create.call_key = "dependent:nested".into();
    nested_create.request_hash = "6".repeat(64);
    nested_create.inputs[0].value = RuntimeInput::Object(vec![(
        "items/~".into(),
        RuntimeInput::List(vec![
            RuntimeInput::ExistingExecutionOutput(source_output_id),
            RuntimeInput::NewValue(LogicalValue::Bool(true)),
            RuntimeInput::ExistingExecutionOutput(source_output_id),
        ]),
    )]);
    let nested = store
        .create_runtime_call(nested_create.clone())
        .await
        .expect("nested references admitted");
    assert_eq!(nested.call.inputs[0].value, nested_create.inputs[0].value);
    let paths = sqlx::query_scalar!(
        r#"SELECT input_path FROM runtime_call_input_lineage WHERE runtime_call_id = $1 ORDER BY input_path"#,
        nested.call.runtime_call_id,
    ).fetch_all(store.pool()).await.unwrap();
    assert_eq!(paths, ["source/items~1~0/0", "source/items~1~0/2"]);
    let mut unauthorized = nested_create;
    unauthorized.call_key = "dependent:unauthorized-nested".into();
    unauthorized.inputs[0].value =
        RuntimeInput::List(vec![RuntimeInput::ExistingExecutionOutput(Uuid::new_v4())]);
    assert!(matches!(
        store.create_runtime_call(unauthorized).await,
        Err(StoreError::NotFound {
            entity: "ExecutionOutput",
            ..
        })
    ));

    sqlx::query!(
        "UPDATE runtime_calls SET state = 'failed' WHERE id = $1",
        source_call_id,
    )
    .execute(store.pool())
    .await
    .expect("make source call unsuccessful");
    let failed_source_request = serde_json::json!({
        "source": {"kind": "block", "block_key": "blocks/dependent.py:dependent"},
        "inputs": {"source": {"execution_output_id": source_output_id}},
        "ordinal": 1,
    });
    let failed_source_create = RuntimeCallCreate {
        action_match,
        call_key: "dependent:1".to_string(),
        request_hash: athena_core_control::canonical_runtime_call_request_hash(
            &failed_source_request,
        ),
        source: failed_source_request["source"].clone(),
        exact_code_ref: serde_json::json!({
            "repo_url": "example.test/store-fixture",
            "commit_sha": TEST_COMMIT_SHA,
        }),
        expected_output_names: Vec::new(),
        inputs: vec![RuntimeCallInputCreate {
            input_name: "source".to_string(),
            value: RuntimeInput::ExistingExecutionOutput(source_output_id),
        }],
    };
    store
        .create_runtime_call(failed_source_create)
        .await
        .expect("call ledger state does not revoke a completed source output");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_duplicate_runtime_call_submission_has_one_call_and_child_identity() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let (run_id, parent_attempt_id) = placed_attempt(&store, &seed).await;
    store
        .claim_attempt_dispatch(
            &request_id("runtime-call-concurrent-claim"),
            parent_attempt_id,
            dispatch_claim("runtime-call-concurrent", &seed),
        )
        .await
        .expect("claim concurrent runtime-call parent");
    store
        .transition_attempt_status(
            &request_id("runtime-call-concurrent-running"),
            run_id,
            "node-a",
            1,
            AttemptStatus::Dispatched,
            AttemptStatus::Running,
            empty_status_update(),
        )
        .await
        .expect("start concurrent runtime-call parent");

    let authored_request = serde_json::json!({
        "source": {"kind": "block", "block_key": "blocks/concurrent.py:child"},
        "inputs": {},
    });
    let create = RuntimeCallCreate {
        action_match: ActionAttemptMatch {
            identity: ActionAttemptIdentity {
                execution_attempt_id: parent_attempt_id,
                compute_endpoint_id: seed.compute_endpoint_id,
                compute_endpoint_backend_id: seed.compute_endpoint_backend_id,

                dispatch_id: "dispatch-runtime-call-concurrent".to_string(),
                capability: ActionAttemptCapability::new("token-runtime-call-concurrent")
                    .expect("capability"),
            },
            accepted_statuses: vec![AttemptStatus::Running],
        },
        call_key: "concurrent:0".to_string(),
        request_hash: athena_core_control::canonical_runtime_call_request_hash(&authored_request),
        source: authored_request["source"].clone(),
        exact_code_ref: serde_json::json!({
            "repo_url": "example.test/store-fixture",
            "commit_sha": TEST_COMMIT_SHA,
        }),
        expected_output_names: Vec::new(),
        inputs: Vec::new(),
    };
    let (left, right) = tokio::join!(
        store.create_runtime_call(create.clone()),
        store.create_runtime_call(create.clone())
    );
    let left = left.expect("left duplicate submission");
    let right = right.expect("right duplicate submission");
    assert_eq!(left.call.runtime_call_id, right.call.runtime_call_id);
    assert_eq!(
        usize::from(left.idempotent_replay) + usize::from(right.idempotent_replay),
        1
    );
    let call_count = sqlx::query_scalar!(
        r#"
        SELECT COUNT(*)::bigint AS "count!"
        FROM runtime_calls
        WHERE parent_execution_attempt_id = $1
          AND call_key = 'concurrent:0'
        "#,
        parent_attempt_id,
    )
    .fetch_one(store.pool())
    .await
    .expect("count concurrent runtime calls");
    assert_eq!(call_count, 1);

    let mut next_call = create.clone();
    next_call.call_key = "concurrent:1".to_string();
    next_call.request_hash =
        athena_core_control::canonical_runtime_call_request_hash(&serde_json::json!({
            "source": next_call.source.clone(),
            "inputs": {},
            "ordinal": 1,
        }));
    let next = store
        .create_runtime_call(next_call)
        .await
        .expect("a parent can create another durable call");
    assert_ne!(next.call.runtime_call_id, left.call.runtime_call_id);

    let runtime_call_id = left.call.runtime_call_id;
    let child_node_id = format!("runtime/{runtime_call_id}/root");
    let mut child = initial_attempt_spec(&child_node_id);
    child.parent_node_id = Some("node-a".to_string());
    child.parent_attempt_id = Some(parent_attempt_id);
    let materialize = RuntimeCallChildrenMaterialize {
        runtime_call_id,
        expected_version: left.call.version,
        child_root_node_id: child_node_id.clone(),
        child_attempts: vec![child],
        admission: athena_core_control_service::store::ExpansionAdmission {
            max_state_bytes: 1_000_000,
        },
    };
    let (left_child, right_child) = tokio::join!(
        store.materialize_runtime_call_children(materialize.clone()),
        store.materialize_runtime_call_children(materialize)
    );
    let left_child = left_child.expect("left child materialization");
    let right_child = right_child.expect("right child materialization");
    assert_eq!(
        usize::from(left_child.idempotent_replay) + usize::from(right_child.idempotent_replay),
        1
    );
    assert_eq!(
        left_child.child_attempts[0].execution_attempt_id,
        right_child.child_attempts[0].execution_attempt_id
    );
    let child_count = sqlx::query_scalar!(
        r#"
        SELECT COUNT(*)::bigint AS "count!"
        FROM execution_attempts
        WHERE runtime_call_id = $1
          AND node_id = $2
        "#,
        runtime_call_id,
        child_node_id,
    )
    .fetch_one(store.pool())
    .await
    .expect("count concurrent runtime-call children");
    assert_eq!(child_count, 1);

    let mut changed = create;
    changed.request_hash = athena_core_control::canonical_runtime_call_request_hash(
        &serde_json::json!({"different": true}),
    );
    assert!(matches!(
        store.create_runtime_call(changed).await,
        Err(StoreError::Conflict(message))
            if message.contains("different authored request")
    ));
}

#[tokio::test]
async fn runtime_call_and_child_survive_parent_requeue_and_restart() {
    let Some(store) = connect_store().await else {
        return;
    };
    let mut seed = seed(store.pool()).await;
    let (run_id, parent_attempt_id) = placed_attempt(&store, &seed).await;
    store
        .claim_attempt_dispatch(
            &request_id("requeue-old-claim"),
            parent_attempt_id,
            dispatch_claim("requeue-old", &seed),
        )
        .await
        .expect("claim original parent generation");
    store
        .transition_attempt_status(
            &request_id("requeue-old-running"),
            run_id,
            "node-a",
            1,
            AttemptStatus::Dispatched,
            AttemptStatus::Running,
            empty_status_update(),
        )
        .await
        .expect("start original parent generation");
    let original_identity = ActionAttemptIdentity {
        execution_attempt_id: parent_attempt_id,
        compute_endpoint_id: seed.compute_endpoint_id,
        compute_endpoint_backend_id: seed.compute_endpoint_backend_id,

        dispatch_id: "dispatch-requeue-old".to_string(),
        capability: ActionAttemptCapability::new("token-requeue-old").expect("capability"),
    };
    let authored_request = serde_json::json!({
        "source": {"kind": "block", "block_key": "blocks/requeue.py:child"},
        "inputs": {},
    });
    let request_hash = athena_core_control::canonical_runtime_call_request_hash(&authored_request);
    let created = store
        .create_runtime_call(RuntimeCallCreate {
            action_match: ActionAttemptMatch {
                identity: original_identity.clone(),
                accepted_statuses: vec![AttemptStatus::Running],
            },
            call_key: "requeue:0".to_string(),
            request_hash: request_hash.clone(),
            source: authored_request["source"].clone(),
            exact_code_ref: serde_json::json!({
                "repo_url": "example.test/store-fixture",
                "commit_sha": TEST_COMMIT_SHA,
            }),
            expected_output_names: Vec::new(),
            inputs: Vec::new(),
        })
        .await
        .expect("persist runtime call before parent requeue");
    let child_node_id = format!("runtime/{}/root", created.call.runtime_call_id);
    let mut child = initial_attempt_spec(&child_node_id);
    child.parent_node_id = Some("node-a".to_string());
    child.parent_attempt_id = Some(parent_attempt_id);
    let materialized = store
        .materialize_runtime_call_children(RuntimeCallChildrenMaterialize {
            runtime_call_id: created.call.runtime_call_id,
            expected_version: created.call.version,
            child_root_node_id: child_node_id.clone(),
            child_attempts: vec![child],
            admission: athena_core_control_service::store::ExpansionAdmission {
                max_state_bytes: 1_000_000,
            },
        })
        .await
        .expect("materialize unstarted descendant before parent restart");
    store
        .release_attempt_claim(
            &request_id("requeue-parent-release"),
            parent_attempt_id,
            AttemptClaimRelease {
                identity: original_identity,
                retryable: true,
                reason: "parent process restarted".to_string(),
                details: None,
                observed_at: chrono::Utc::now(),
            },
        )
        .await
        .expect("requeue parent attempt");
    drain_run_policy(&store, run_id).await;

    seed.connection_generation += 1;
    sqlx::query!(
        "UPDATE compute_endpoints SET connection_generation = $2 WHERE id = $1",
        seed.compute_endpoint_id,
        seed.connection_generation,
    )
    .execute(store.pool())
    .await
    .expect("advance endpoint generation");
    store
        .claim_attempt_dispatch(
            &request_id("requeue-new-claim"),
            parent_attempt_id,
            dispatch_claim("requeue-new", &seed),
        )
        .await
        .expect("claim current parent generation");
    store
        .transition_attempt_status(
            &request_id("requeue-new-running"),
            run_id,
            "node-a",
            1,
            AttemptStatus::Dispatched,
            AttemptStatus::Running,
            empty_status_update(),
        )
        .await
        .expect("start current parent generation");

    let restarted_store = PgCoreControlStore::new(store.pool().clone());
    let replayed = restarted_store
        .create_runtime_call(RuntimeCallCreate {
            action_match: ActionAttemptMatch {
                identity: ActionAttemptIdentity {
                    execution_attempt_id: parent_attempt_id,
                    compute_endpoint_id: seed.compute_endpoint_id,
                    compute_endpoint_backend_id: seed.compute_endpoint_backend_id,

                    dispatch_id: "dispatch-requeue-new".to_string(),
                    capability: ActionAttemptCapability::new("token-requeue-new")
                        .expect("current capability"),
                },
                accepted_statuses: vec![AttemptStatus::Running],
            },
            call_key: "requeue:0".to_string(),
            request_hash,
            source: authored_request["source"].clone(),
            exact_code_ref: serde_json::json!({
                "repo_url": "example.test/store-fixture",
                "commit_sha": TEST_COMMIT_SHA,
            }),
            expected_output_names: Vec::new(),
            inputs: Vec::new(),
        })
        .await
        .expect("replay durable call after parent restart");
    assert!(replayed.idempotent_replay);
    assert_eq!(replayed.call.runtime_call_id, created.call.runtime_call_id);
    assert_eq!(replayed.call.version, materialized.call.version);

    let child_attempt = &materialized.child_attempts[0];
    restarted_store
        .mark_attempt_pending_placement(
            &request_id("requeue-child-place"),
            child_attempt.execution_attempt_id,
            seed.compute_pool_id,
            placement_update(),
        )
        .await
        .expect("place durable child after parent restart");
    drain_run_policy(&restarted_store, run_id).await;
    restarted_store
        .claim_attempt_dispatch(
            &request_id("requeue-child-claim"),
            child_attempt.execution_attempt_id,
            dispatch_claim("requeue-child", &seed),
        )
        .await
        .expect("ordinary scheduler claims durable child on the replacement generation");
}

#[tokio::test]
async fn run_kill_terminalizes_runtime_calls() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let (run_id, parent_attempt_id) = placed_attempt(&store, &seed).await;
    let runtime_call_id = Uuid::new_v4();
    sqlx::query!(
        r#"
        INSERT INTO runtime_calls (
            id,
            parent_execution_attempt_id, run_id,
            call_key,
            request_hash,
            state,
            source,
            exact_code_ref,
            expected_output_names
        )
        VALUES (
            $1, $2, (SELECT run_id FROM execution_attempts WHERE id = $2), 'cancel:0', $3, 'running',
            '{"kind":"block","block_key":"blocks/cancel.py:cancel"}'::jsonb,
            '{"repo_url":"example.test/store-fixture","commit_sha":"abc123"}'::jsonb,
            '[]'::jsonb
        )
        "#,
        runtime_call_id,
        parent_attempt_id,
        "c".repeat(64),
    )
    .execute(store.pool())
    .await
    .expect("seed runtime call");

    let killed = store
        .request_run_kill(&request_id("runtime-call-run-kill"), run_id)
        .await
        .expect("kill run with active runtime call");
    assert_eq!(killed.status, RunStatus::Killed);
    let row = sqlx::query!(
        r#"
        SELECT state, error_kind
        FROM runtime_calls
        WHERE id = $1
        "#,
        runtime_call_id,
    )
    .fetch_one(store.pool())
    .await
    .expect("inspect terminal runtime call");
    assert_eq!(row.state, "killed");
    assert_eq!(row.error_kind.as_deref(), Some("parent_run_terminated"));
}

#[tokio::test]
async fn pending_runtime_call_children_follow_the_ordinary_pool_queue() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    sqlx::query!(
        "UPDATE compute_endpoints SET worker_limit = 1 WHERE id = $1",
        seed.compute_endpoint_id,
    )
    .execute(store.pool())
    .await
    .expect("limit parent endpoint to one worker");
    sqlx::query!(
        "UPDATE compute_endpoint_backends SET lane_limit = 1 WHERE id = $1",
        seed.compute_endpoint_backend_id,
    )
    .execute(store.pool())
    .await
    .expect("limit parent backend to one lane");
    let (run_id, parent_attempt_id) = placed_attempt(&store, &seed).await;
    store
        .claim_attempt_dispatch(
            &request_id("reserved-child-parent-claim"),
            parent_attempt_id,
            dispatch_claim("reserved-child-parent", &seed),
        )
        .await
        .expect("claim runtime-call parent");
    store
        .transition_attempt_status(
            &request_id("reserved-child-parent-running"),
            run_id,
            "node-a",
            1,
            AttemptStatus::Dispatched,
            AttemptStatus::Running,
            empty_status_update(),
        )
        .await
        .expect("start runtime-call parent");
    let authored_request = serde_json::json!({
        "source": {"kind": "block", "block_key": "blocks/reserved.py:child"},
        "inputs": {},
    });
    let created = store
        .create_runtime_call(RuntimeCallCreate {
            action_match: ActionAttemptMatch {
                identity: ActionAttemptIdentity {
                    execution_attempt_id: parent_attempt_id,
                    compute_endpoint_id: seed.compute_endpoint_id,
                    compute_endpoint_backend_id: seed.compute_endpoint_backend_id,

                    dispatch_id: "dispatch-reserved-child-parent".to_string(),
                    capability: ActionAttemptCapability::new("token-reserved-child-parent")
                        .expect("capability"),
                },
                accepted_statuses: vec![AttemptStatus::Running],
            },
            call_key: "reserved:0".to_string(),
            request_hash: athena_core_control::canonical_runtime_call_request_hash(
                &authored_request,
            ),
            source: authored_request["source"].clone(),
            exact_code_ref: serde_json::json!({
                "repo_url": "example.test/store-fixture",
                "commit_sha": TEST_COMMIT_SHA,
            }),
            expected_output_names: Vec::new(),
            inputs: Vec::new(),
        })
        .await
        .expect("persist child call while the parent holds the only lane");
    let child_node_id = format!("runtime/{}/root", created.call.runtime_call_id);
    let mut child = initial_attempt_spec(&child_node_id);
    child.parent_node_id = Some("node-a".to_string());
    child.parent_attempt_id = Some(parent_attempt_id);
    let materialized = store
        .materialize_runtime_call_children(RuntimeCallChildrenMaterialize {
            runtime_call_id: created.call.runtime_call_id,
            expected_version: created.call.version,
            child_root_node_id: child_node_id.clone(),
            child_attempts: vec![child],
            admission: athena_core_control_service::store::ExpansionAdmission {
                max_state_bytes: 1_000_000,
            },
        })
        .await
        .expect("materialize child through the ordinary run engine path");
    let child_attempt = materialized
        .child_attempts
        .into_iter()
        .next()
        .expect("runtime-call child");
    store
        .mark_attempt_pending_placement(
            &request_id("reserved-child-placement"),
            child_attempt.execution_attempt_id,
            seed.compute_pool_id,
            placement_update(),
        )
        .await
        .expect("place child on the ordinary queue");
    drain_run_policy(&store, run_id).await;
    let (ordinary_run_id, ordinary_attempt_id) = placed_attempt(&store, &seed).await;

    let other_endpoint_id = Uuid::new_v4();
    let other_backend_id = Uuid::new_v4();
    sqlx::query!(
        r#"
        INSERT INTO compute_endpoints (
            id,
            endpoint_instance_id,
            compute_pool_id,
            enrolled_by_user_id,
            kind,
            machine_id,
            launch_id,
            name,
            status,
            telemetry_json,
            connection_owner_id,
            connection_generation,
            connection_lease_expires_at
        )
        VALUES (
            $1, $1, $2, $3, 'runner', $4, $5, 'other-runner', 'connected',
            '{}'::jsonb, $6, $7, now() + interval '5 minutes'
        )
        "#,
        other_endpoint_id,
        seed.compute_pool_id,
        seed.user_id,
        format!("machine-{}", Uuid::new_v4()),
        Uuid::new_v4(),
        Uuid::new_v4(),
        seed.connection_generation,
    )
    .execute(store.pool())
    .await
    .expect("seed compatible endpoint");
    sqlx::query!(
        "INSERT INTO compute_endpoint_backends (id, compute_endpoint_id, backend, status) \
         VALUES ($1, $2, 'process', 'connected')",
        other_backend_id,
        other_endpoint_id,
    )
    .execute(store.pool())
    .await
    .expect("seed compatible backend");

    let candidates = store
        .list_pending_placement_attempts(seed.compute_pool_id, None, &[], Some("process"), &[])
        .await
        .expect("list pool candidates");
    assert!(candidates
        .iter()
        .any(|attempt| attempt.execution_attempt_id == child_attempt.execution_attempt_id));
    assert!(candidates
        .iter()
        .any(|attempt| attempt.execution_attempt_id == ordinary_attempt_id));

    let mut other_endpoint_claim = dispatch_claim("compatible-other-endpoint", &seed);
    other_endpoint_claim.compute_endpoint_id = Some(other_endpoint_id);
    other_endpoint_claim.compute_endpoint_backend_id = other_backend_id;
    let mut capped_child_claim = other_endpoint_claim.clone();
    capped_child_claim.max_concurrent_attempts_per_run = 1;
    let deferred = store
        .claim_attempt_dispatch(
            &request_id("waiting-parent-retains-run-slot"),
            child_attempt.execution_attempt_id,
            capped_child_claim,
        )
        .await
        .expect("check child capacity on another endpoint");
    assert_eq!(
        deferred,
        AttemptDispatchOutcome::Deferred(AttemptDispatchDeferral::RunCapacityUnavailable,)
    );
    assert_eq!(
        store.get_attempt(parent_attempt_id).await.unwrap().status,
        AttemptStatus::Running
    );
    assert!(store
        .get_attempt(child_attempt.execution_attempt_id)
        .await
        .unwrap()
        .dispatch_id
        .is_none());
    store
        .claim_attempt_dispatch(
            &request_id("compatible-other-endpoint-claim"),
            child_attempt.execution_attempt_id,
            other_endpoint_claim,
        )
        .await
        .expect("compatible endpoint in the pool claims runtime-call child");
    let claimed_child = store
        .get_attempt(child_attempt.execution_attempt_id)
        .await
        .expect("inspect claimed runtime-call child");
    assert_eq!(claimed_child.compute_endpoint_id, Some(other_endpoint_id));
    assert_eq!(
        claimed_child.compute_endpoint_backend_id,
        Some(other_backend_id)
    );
    assert_eq!(
        store
            .get_run_status(ordinary_run_id)
            .await
            .expect("ordinary run remains live"),
        RunStatus::Running
    );
}

async fn connect_named_pool(application_name: &str) -> PgPool {
    let url = env::var("ATHENA_TEST_DATABASE_URL").expect("test database URL");
    let options = PgConnectOptions::from_str(&url)
        .expect("parse test database URL")
        .application_name(application_name);
    PgPoolOptions::new()
        .max_connections(1)
        .connect_with(options)
        .await
        .expect("connect named test pool")
}

async fn wait_for_database_lock(pool: &PgPool, application_name: &str) {
    timeout(Duration::from_secs(5), async {
        loop {
            let waiting: bool = sqlx::query_scalar!(
                r#"
                SELECT EXISTS (
                    SELECT 1
                    FROM pg_stat_activity
                    WHERE application_name = $1
                      AND wait_event_type = 'Lock'
                ) AS "exists!"
                "#,
                application_name,
            )
            .fetch_one(pool)
            .await
            .expect("inspect lock wait");
            if waiting {
                return;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("database session entered a lock wait");
}

/// Ambient rows the store does not own but every run depends on.
struct Seed {
    lab_id: Uuid,
    team_id: Uuid,
    user_id: Uuid,
    workspace_id: Uuid,
    authoring_context_id: Uuid,
    compute_pool_id: Uuid,
    compute_endpoint_id: Uuid,
    compute_endpoint_backend_id: Uuid,
    connection_generation: i64,
    session_id: Uuid,
    attachment_id: Uuid,
    transcript_id: Uuid,
    model_route_id: Uuid,
    runtime_claim_token: Uuid,
    runtime_owner_process_id: Uuid,
}

impl Seed {
    fn driver_claim(&self) -> TranscriptDriverClaim {
        TranscriptDriverClaim {
            transcript_id: self.transcript_id,
            team_id: self.team_id,
            lifecycle_generation: 1,
            claim_token: self.runtime_claim_token,
            owner_process_id: self.runtime_owner_process_id,
        }
    }
}

/// Insert the minimal user/team/lab/compute_pool/session/transcript chain a run
/// needs, using fresh random UUIDs so parallel and repeat runs never collide.
async fn seed(pool: &PgPool) -> Seed {
    let mut seed = Seed {
        lab_id: Uuid::new_v4(),
        team_id: Uuid::new_v4(),
        user_id: Uuid::new_v4(),
        workspace_id: Uuid::new_v4(),
        authoring_context_id: Uuid::new_v4(),
        compute_pool_id: Uuid::new_v4(),
        compute_endpoint_id: Uuid::new_v4(),
        compute_endpoint_backend_id: Uuid::new_v4(),
        connection_generation: 1,
        session_id: Uuid::new_v4(),
        attachment_id: Uuid::new_v4(),
        transcript_id: Uuid::new_v4(),
        model_route_id: Uuid::nil(),
        runtime_claim_token: Uuid::new_v4(),
        runtime_owner_process_id: Uuid::new_v4(),
    };
    let unique = Uuid::new_v4().simple().to_string();

    test_support::seed_user_with_personal_team(
        pool,
        seed.user_id,
        format!("store-pg-{unique}@example.test"),
    )
    .await;
    sqlx::query!(
        "INSERT INTO teams (id, name, slug) VALUES ($1, $2, $3)",
        seed.team_id,
        "Store PG Test",
        format!("store-pg-team-{unique}")
    )
    .execute(pool)
    .await
    .expect("seed team");
    sqlx::query!(
        "INSERT INTO team_members (id, team_id, user_id, role) VALUES ($1, $2, $3, 'admin')",
        Uuid::new_v4(),
        seed.team_id,
        seed.user_id,
    )
    .execute(pool)
    .await
    .expect("seed team admin");
    sqlx::query!(
        "INSERT INTO team_storage_usage (id, team_id, managed_blob_bytes) \
         VALUES ($1, $2, 0)",
        Uuid::new_v4(),
        seed.team_id,
    )
    .execute(pool)
    .await
    .expect("seed canonical team storage usage");
    seed.model_route_id =
        seed_model_route(pool, seed.team_id, "anthropic_messages", "claude-smoke")
            .await
            .model_route_id;
    sqlx::query!(
        "INSERT INTO labs (id, creator_id, team_id, name, slug, description, default_branch) \
         VALUES ($1, $2, $3, $4, $5, NULL, 'main')",
        seed.lab_id,
        seed.user_id,
        seed.team_id,
        "Store PG Test Lab",
        format!("store-pg-lab-{unique}")
    )
    .execute(pool)
    .await
    .expect("seed lab");
    sqlx::query!(
        "INSERT INTO lab_members (id, lab_id, user_id, role) \
         VALUES ($1, $2, $3, 'editor')",
        Uuid::new_v4(),
        seed.lab_id,
        seed.user_id
    )
    .execute(pool)
    .await
    .expect("seed lab membership");
    let repo_url = format!("https://example.test/{}.git", seed.workspace_id);
    sqlx::query!(
        "INSERT INTO workspaces (id, lab_id, name, repo_url) VALUES ($1, $2, $3, $4)",
        seed.workspace_id,
        seed.lab_id,
        format!("store-pg-workspace-{unique}"),
        &repo_url
    )
    .execute(pool)
    .await
    .expect("seed workspace");
    sqlx::query!(
        "INSERT INTO authoring_contexts \
             (id, lab_id, workspace_id, repo_id, repo_url, branch_name, display_name) \
         VALUES ($1, $2, $3, $4, $5, 'main', 'Store PG main')",
        seed.authoring_context_id,
        seed.lab_id,
        seed.workspace_id,
        athena_core_control::normalize_repo_identity(&repo_url),
        &repo_url
    )
    .execute(pool)
    .await
    .expect("seed authoring context");
    sqlx::query!(
        "INSERT INTO compute_pools (id, lab_id, scope, name, metadata) \
         VALUES ($1, $2, 'lab', 'default', '{}'::jsonb)",
        seed.compute_pool_id,
        seed.lab_id
    )
    .execute(pool)
    .await
    .expect("seed compute_pool");
    sqlx::query!(
        "INSERT INTO compute_endpoints \
         (id, endpoint_instance_id, compute_pool_id, enrolled_by_user_id, kind, machine_id, launch_id, name, \
          status, telemetry_json, connection_owner_id, connection_generation, \
          connection_lease_expires_at) \
         VALUES ($1, $1, $2, $3, 'runner', $4, $5, $6, 'connected', '{}'::jsonb, $7, $8, \
                 now() + interval '5 minutes')",
        seed.compute_endpoint_id,
        seed.compute_pool_id,
        seed.user_id,
        format!("machine-{unique}"),
        Uuid::new_v4(),
        format!("compute_endpoint-{unique}"),
        Uuid::new_v4(),
        seed.connection_generation
    )
    .execute(pool)
    .await
    .expect("seed dispatch compute_endpoint");
    sqlx::query!(
        "INSERT INTO compute_endpoint_backends \
         (id, compute_endpoint_id, backend, status) \
         VALUES ($1, $2, 'process', 'connected')",
        seed.compute_endpoint_backend_id,
        seed.compute_endpoint_id
    )
    .execute(pool)
    .await
    .expect("seed dispatch process backend");
    sqlx::query!(
        "INSERT INTO athena_sessions \
         (id, lab_id, created_by_user_id, title, \
          input_tokens, output_tokens, total_turns, total_cost_microusd) \
         VALUES ($1, $2, $3, 'Store PG Session', \
          0, 0, 0, 0)",
        seed.session_id,
        seed.lab_id,
        seed.user_id
    )
    .execute(pool)
    .await
    .expect("seed session");
    sqlx::query!(
        "INSERT INTO session_user_states \
         (id, session_id, user_id) \
         VALUES ($1, $2, $3)",
        Uuid::new_v4(),
        seed.session_id,
        seed.user_id
    )
    .execute(pool)
    .await
    .expect("seed session user state");
    sqlx::query!(
        "INSERT INTO session_attachments \
             (id, session_id, user_id, workspace_id, position, seed_branch_name, \
              selected_authoring_context_id, preferred_compute_endpoint_id) \
         VALUES ($1, $2, $3, $4, 0, 'main', $5, $6)",
        seed.attachment_id,
        seed.session_id,
        seed.user_id,
        seed.workspace_id,
        seed.authoring_context_id,
        seed.compute_endpoint_id
    )
    .execute(pool)
    .await
    .expect("seed attachment");
    sqlx::query!(
        "INSERT INTO session_transcripts \
         (id, session_id, user_id, ordinal, starter_preview, status, pending_directive_count, \
          model_route_id) \
         VALUES ($1, $2, $3, 1, 'store pg', 'idle', 0, $4)",
        seed.transcript_id,
        seed.session_id,
        seed.user_id,
        seed.model_route_id,
    )
    .execute(pool)
    .await
    .expect("seed transcript");
    let claim = seed.driver_claim();
    sqlx::query!(
        "INSERT INTO session_transcript_runtime_claims \
             (transcript_id, team_id, lifecycle_generation, claim_token, owner_process_id, \
              lease_expires_at, claimed_at, updated_at) \
         VALUES ($1, $2, $3, $4, $5, now() + interval '90 seconds', now(), now())",
        claim.transcript_id,
        claim.team_id,
        claim.lifecycle_generation,
        claim.claim_token,
        claim.owner_process_id
    )
    .execute(pool)
    .await
    .expect("seed transcript driver claim");

    seed
}

// Revocation fixtures exercise an explicit lab grant, without team-admin or
// default-role authority keeping the principal authorized after removal.
async fn require_explicit_lab_membership(store: &PgCoreControlStore, seed: &Seed) {
    store
        .update_lab_default_team_role(seed.lab_id, seed.user_id, None)
        .await
        .unwrap();
    sqlx::query!(
        "UPDATE team_members SET role = 'member' WHERE team_id = $1 AND user_id = $2",
        seed.team_id,
        seed.user_id,
    )
    .execute(store.pool())
    .await
    .unwrap();
}

async fn seed_connected_runner_endpoint(
    pool: &PgPool,
    seed: &Seed,
    connection_generation: i64,
) -> (Uuid, Uuid) {
    let compute_endpoint_id = Uuid::new_v4();
    let compute_endpoint_backend_id = Uuid::new_v4();
    let unique = Uuid::new_v4().simple().to_string();
    sqlx::query!(
        "INSERT INTO compute_endpoints \
         (id, endpoint_instance_id, compute_pool_id, enrolled_by_user_id, kind, machine_id, launch_id, name, \
          status, telemetry_json, connection_owner_id, connection_generation, \
          connection_lease_expires_at) \
         VALUES ($1, $1, $2, $3, 'runner', $4, $5, $6, 'connected', '{}'::jsonb, $7, $8, \
                 now() + interval '5 minutes')",
        compute_endpoint_id,
        seed.compute_pool_id,
        seed.user_id,
        format!("runner-machine-{unique}"),
        Uuid::new_v4(),
        format!("runner-{unique}"),
        Uuid::new_v4(),
        connection_generation
    )
    .execute(pool)
    .await
    .expect("seed connected runner endpoint");
    sqlx::query!(
        "INSERT INTO compute_endpoint_backends (id, compute_endpoint_id, backend, status) \
         VALUES ($1, $2, 'process', 'connected')",
        compute_endpoint_backend_id,
        compute_endpoint_id
    )
    .execute(pool)
    .await
    .expect("seed connected process backend");
    (compute_endpoint_id, compute_endpoint_backend_id)
}

fn request_id(tag: &str) -> String {
    format!("store-pg-{tag}-{}", Uuid::new_v4())
}

fn assert_session_not_found<T>(result: Result<T, StoreError>, session_id: Uuid) {
    match result {
        Err(StoreError::NotFound {
            entity: "Session",
            id,
        }) => assert_eq!(id, session_id),
        Err(error) => panic!("expected archived session to be not found, got {error}"),
        Ok(_) => panic!("expected archived session mutation to be rejected"),
    }
}

fn assert_agent_not_found<T>(result: Result<T, StoreError>, agent_id: Uuid) {
    match result {
        Err(StoreError::NotFound {
            entity: "Agent",
            id,
        }) => assert_eq!(id, agent_id),
        Err(error) => panic!("expected inactive Agent to be not found, got {error}"),
        Ok(_) => panic!("expected inactive Agent mutation to be rejected"),
    }
}

fn assert_agent_closed<T>(result: Result<T, StoreError>) {
    match result {
        Err(error) if error.conflict_kind() == Some(StoreConflictKind::AgentClosed) => {}
        Err(error) => panic!("expected AGENT_CLOSED, got {error}"),
        Ok(_) => panic!("expected closed Agent mutation to be rejected"),
    }
}

fn assert_transcript_not_found<T>(result: Result<T, StoreError>, transcript_id: Uuid) {
    match result {
        Err(StoreError::NotFound {
            entity: "SessionTranscript",
            id,
        }) => assert_eq!(id, transcript_id),
        Err(error) => panic!("expected ended transcript to be not found, got {error}"),
        Ok(_) => panic!("expected ended transcript mutation to be rejected"),
    }
}

struct RunningTurnCallSeed {
    directive_id: Uuid,
    turn_id: Uuid,
    call_id: Uuid,
}

async fn seed_running_turn_call(pool: &PgPool, seed: &Seed) -> RunningTurnCallSeed {
    let fixture = RunningTurnCallSeed {
        directive_id: Uuid::new_v4(),
        turn_id: Uuid::new_v4(),
        call_id: Uuid::new_v4(),
    };
    sqlx::query!(
        "INSERT INTO session_directives \
             (id, transcript_id, kind, status, payload, created_at) \
         VALUES ($1, $2, 'user_message', 'processing', '{}'::jsonb, now())",
        fixture.directive_id,
        seed.transcript_id
    )
    .execute(pool)
    .await
    .expect("seed runtime directive");
    sqlx::query!(
        "INSERT INTO session_turns \
             (id, session_id, transcript_id, source_directive_id, turn_index, model_id, \
              model_route_id, inference_connection_id, phase, created_at) \
         SELECT $1, $2, $3, $4, 0, route.model_id, route.id, \
                route.inference_connection_id, 'scheduling', now() \
         FROM model_routes route WHERE route.id = $5",
        fixture.turn_id,
        seed.session_id,
        seed.transcript_id,
        fixture.directive_id,
        seed.model_route_id,
    )
    .execute(pool)
    .await
    .expect("seed runtime turn");
    sqlx::query!(
        "INSERT INTO session_turn_calls \
             (id, turn_id, tool_index, tool_name, tool_input, routing_facts, invocation_meta, \
              permission_decision, state, created_at, started_at) \
         VALUES ($1, $2, 0, 'session_test', '{}'::jsonb, '{}'::jsonb, '{}'::jsonb, \
                 '{}'::jsonb, 'running', now(), now())",
        fixture.call_id,
        fixture.turn_id
    )
    .execute(pool)
    .await
    .expect("seed running runtime call");
    fixture
}

async fn seed_process_materialization(pool: &PgPool, seed: &Seed) -> Uuid {
    let binding_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO context_materialization_bindings \
             (id, authoring_context_id, compute_endpoint_id, workspace_id, binding_kind, \
              binding_state, materialized_path) \
         VALUES ($1, $2, $3, $4, 'managed_worktree', 'active', $5)",
        binding_id,
        seed.authoring_context_id,
        seed.compute_endpoint_id,
        seed.workspace_id,
        format!("/tmp/process-session-{binding_id}"),
    )
    .execute(pool)
    .await
    .expect("seed process-session materialization");
    binding_id
}

#[tokio::test]
async fn endpoint_generation_replacement_closes_only_active_superseded_processes() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let binding_id = seed_process_materialization(store.pool(), &seed).await;
    let active_call = seed_running_turn_call(store.pool(), &seed).await;
    let active_route = create_process_session(
        store.pool(),
        CreateProcessSessionRoute {
            id: active_call.call_id,
            session_id: seed.session_id,
            transcript_id: Some(seed.transcript_id),
            user_id: seed.user_id,
            attachment_id: seed.attachment_id,
            start_turn_call_id: Some(active_call.call_id),
            compute_endpoint_id: seed.compute_endpoint_id,
            connection_generation: seed.connection_generation,
            materialization_binding_id: binding_id,
            tty: true,
        },
    )
    .await
    .expect("create active process session");
    let running_projection = serde_json::json!({
        "process_session_id": active_route.id,
        "phase": "running",
        "running": true,
        "tty": true,
    });
    record_process_observation(
        store.pool(),
        &active_route,
        Uuid::new_v4(),
        "running",
        None,
        &running_projection,
    )
    .await
    .expect("record running process");

    let exited_call_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO session_turn_calls \
             (id, turn_id, tool_index, tool_name, tool_input, routing_facts, invocation_meta, \
              permission_decision, state, created_at, started_at) \
         VALUES ($1, $2, 1, 'session_test', '{}'::jsonb, '{}'::jsonb, '{}'::jsonb, \
                 '{}'::jsonb, 'running', now(), now())",
        exited_call_id,
        active_call.turn_id,
    )
    .execute(store.pool())
    .await
    .expect("seed second runtime call");
    let exited_route = create_process_session(
        store.pool(),
        CreateProcessSessionRoute {
            id: exited_call_id,
            session_id: seed.session_id,
            transcript_id: Some(seed.transcript_id),
            user_id: seed.user_id,
            attachment_id: seed.attachment_id,
            start_turn_call_id: Some(exited_call_id),
            compute_endpoint_id: seed.compute_endpoint_id,
            connection_generation: seed.connection_generation,
            materialization_binding_id: binding_id,
            tty: false,
        },
    )
    .await
    .expect("create terminal process session");
    let exited_projection = serde_json::json!({
        "process_session_id": exited_route.id,
        "phase": "exited",
        "running": false,
        "tty": false,
        "marker": "preserve-first-terminal-observation",
    });
    record_process_observation(
        store.pool(),
        &exited_route,
        Uuid::new_v4(),
        "exited",
        Some(0),
        &exited_projection,
    )
    .await
    .expect("record exited process");

    let endpoint = sqlx::query!(
        "SELECT machine_id, launch_id, name, worker_limit, telemetry_json \
         FROM compute_endpoints WHERE id = $1",
        seed.compute_endpoint_id,
    )
    .fetch_one(store.pool())
    .await
    .expect("load endpoint enrollment");
    let same_launch = enroll_compute_endpoint(
        store.pool(),
        store.authorization(),
        EnrollComputeEndpoint {
            kubernetes_config: None,
            compute_pool_id: seed.compute_pool_id,
            authority: athena_core_control_service::store::compute_endpoints::ComputeEnrollmentAuthority::Human { user_id: seed.user_id },
            kind: "runner".to_string(),
            machine_id: endpoint.machine_id.clone(),
            endpoint_instance_id: seed.compute_endpoint_id,
            expected_connection_generation: Some(seed.connection_generation),
            launch_id: endpoint.launch_id,
            name: endpoint.name.clone(),
            worker_limit: endpoint.worker_limit,
            telemetry: endpoint.telemetry_json.clone(),
            initial_status: "disconnected".to_string(),
            reservation_expires_at: None,
        },
    )
    .await
    .expect("same-launch reconnect");
    assert_eq!(same_launch.superseded_connection_generation, None);
    let state_after_reconnect = sqlx::query_scalar!(
        "SELECT state FROM session_process_sessions WHERE id = $1",
        active_route.id,
    )
    .fetch_one(store.pool())
    .await
    .expect("read active process after reconnect");
    assert_eq!(state_after_reconnect, "running");

    let replacement = enroll_compute_endpoint(
        store.pool(),
        store.authorization(),
        EnrollComputeEndpoint {
            kubernetes_config: None,
            compute_pool_id: seed.compute_pool_id,
            authority: athena_core_control_service::store::compute_endpoints::ComputeEnrollmentAuthority::Human { user_id: seed.user_id },
            kind: "runner".to_string(),
            machine_id: format!("replacement-{}", Uuid::new_v4()),
            endpoint_instance_id: seed.compute_endpoint_id,
            expected_connection_generation: Some(seed.connection_generation),
            launch_id: Uuid::new_v4(),
            name: endpoint.name,
            worker_limit: endpoint.worker_limit,
            telemetry: endpoint.telemetry_json,
            initial_status: "disconnected".to_string(),
            reservation_expires_at: None,
        },
    )
    .await
    .expect("replace endpoint launch");
    assert_eq!(
        replacement.superseded_connection_generation,
        Some(seed.connection_generation)
    );
    assert_eq!(
        replacement.endpoint.connection_generation,
        Some(seed.connection_generation + 1)
    );

    let stale_start_call_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO session_turn_calls \
             (id, turn_id, tool_index, tool_name, tool_input, routing_facts, invocation_meta, \
              permission_decision, state, created_at, started_at) \
         VALUES ($1, $2, 2, 'session_test', '{}'::jsonb, '{}'::jsonb, '{}'::jsonb, \
                 '{}'::jsonb, 'running', now(), now())",
        stale_start_call_id,
        active_call.turn_id,
    )
    .execute(store.pool())
    .await
    .expect("seed stale-generation runtime call");
    let stale_start = create_process_session(
        store.pool(),
        CreateProcessSessionRoute {
            id: stale_start_call_id,
            session_id: seed.session_id,
            transcript_id: Some(seed.transcript_id),
            user_id: seed.user_id,
            attachment_id: seed.attachment_id,
            start_turn_call_id: Some(stale_start_call_id),
            compute_endpoint_id: seed.compute_endpoint_id,
            connection_generation: seed.connection_generation,
            materialization_binding_id: binding_id,
            tty: false,
        },
    )
    .await;
    assert!(matches!(
        stale_start,
        Err(StoreError::Conflict(message))
            if message == "process session endpoint generation is no longer current"
    ));

    let lost_route = athena_core_control_service::store::session_process_sessions::load_for_actor(
        store.pool(),
        active_route.id,
        seed.session_id,
        Some(seed.transcript_id),
        seed.user_id,
    )
    .await
    .expect("load generation-lost process")
    .expect("generation-lost process exists");
    assert_eq!(lost_route.state, "lost");
    let lost_projection = lost_route
        .terminal_projection()
        .expect("valid terminal projection")
        .expect("terminal result")
        .clone();
    assert_eq!(lost_projection["phase"], "lost");
    assert_eq!(
        lost_projection["process_session_id"],
        active_route.id.to_string()
    );

    let stale_observation = record_process_observation(
        store.pool(),
        &active_route,
        Uuid::new_v4(),
        "running",
        None,
        &running_projection,
    )
    .await
    .expect("stale observation returns durable terminal result");
    assert_eq!(stale_observation, lost_projection);

    let preserved_terminal =
        athena_core_control_service::store::session_process_sessions::load_for_actor(
            store.pool(),
            exited_route.id,
            seed.session_id,
            Some(seed.transcript_id),
            seed.user_id,
        )
        .await
        .expect("load existing terminal process")
        .expect("terminal process exists");
    assert_eq!(preserved_terminal.state, "exited");
    assert_eq!(
        preserved_terminal
            .terminal_projection()
            .expect("valid exited projection"),
        Some(&exited_projection)
    );
    let has_active = sqlx::query_scalar!(
        "SELECT EXISTS(SELECT 1 FROM session_process_sessions \
         WHERE session_id = $1 AND state IN ('starting', 'running', 'outcome_unknown')) \
         AS \"value!\"",
        seed.session_id,
    )
    .fetch_one(store.pool())
    .await
    .expect("inspect active process guard");
    assert!(!has_active);
}

fn plan_for(node_id: &str) -> ExecutableWorkflow {
    xt::workflow(BTreeMap::from([(node_id.into(), xt::leaf(node_id))]))
}

fn default_plan() -> ExecutableWorkflow {
    plan_for("node-a")
}

const TEST_COMMIT_SHA: &str = "abc123";

fn seed_repo_url(seed: &Seed) -> String {
    format!("https://example.test/{}.git", seed.workspace_id)
}

fn seed_repo_id(seed: &Seed) -> String {
    athena_core_control::normalize_repo_identity(&seed_repo_url(seed))
}

fn attachment_launch_source(seed: &Seed, revision: AttachmentSourceRevision) -> RunLaunchSource {
    RunLaunchSource::Attachment {
        attachment_id: seed.attachment_id,
        workspace_id: seed.workspace_id,
        authoring_context_id: seed.authoring_context_id,
        repo_id: seed_repo_id(seed),
        repo_url: seed_repo_url(seed),
        branch_name: "main".to_string(),
        revision,
    }
}

fn root_selection_fence(seed: &Seed) -> RunAttachmentSelectionFence {
    RunAttachmentSelectionFence {
        attachment_id: seed.attachment_id,
        selected_authoring_context_id: seed.authoring_context_id,
        selection_version: 1,
    }
}

async fn seed_alternate_context(pool: &PgPool, seed: &Seed, branch_name: &str) -> Uuid {
    sqlx::query_scalar!(
        "INSERT INTO authoring_contexts \
             (id, lab_id, workspace_id, repo_id, repo_url, branch_name, display_name) \
         VALUES ($1, $2, $3, $4, $5, $6, $6) \
         RETURNING id",
        Uuid::new_v4(),
        seed.lab_id,
        seed.workspace_id,
        seed_repo_id(seed),
        seed_repo_url(seed),
        branch_name
    )
    .fetch_one(pool)
    .await
    .expect("seed alternate authoring context")
}

fn published_attachment_launch_source(seed: &Seed) -> RunLaunchSource {
    attachment_launch_source(
        seed,
        AttachmentSourceRevision::Published {
            commit_sha: TEST_COMMIT_SHA.to_string(),
        },
    )
}

fn preparing_attachment_launch_source(seed: &Seed) -> RunLaunchSource {
    attachment_launch_source(
        seed,
        AttachmentSourceRevision::Preparing {
            observed_head_sha: TEST_COMMIT_SHA.to_string(),
            is_dirty: true,
        },
    )
}

fn published_ref_launch_source() -> RunLaunchSource {
    let repo_url = "https://example.test/published.git".to_string();
    RunLaunchSource::PublishedRef {
        repo_id: athena_core_control::normalize_repo_identity(&repo_url),
        repo_url,
        requested_ref: PublishedRefSelector::Commit {
            commit_sha: TEST_COMMIT_SHA.to_string(),
        },
        commit_sha: TEST_COMMIT_SHA.to_string(),
    }
}

fn plan_for_source(mut plan: ExecutableWorkflow, source: &RunLaunchSource) -> ExecutableWorkflow {
    plan.root_code_ref = athena_core_control::cross_repo::CodeRef::try_new(
        source.repo_url(),
        source.commit_sha().unwrap(),
    )
    .unwrap();
    plan
}

fn canonical_test_plan(plan: ExecutableWorkflow, source: &RunLaunchSource) -> ExecutableWorkflow {
    let mut plan = plan_for_source(plan, source);
    for node in plan.execution.values_mut() {
        node.code_ref = plan.root_code_ref.clone();
        for ancestor in &mut node.expansion_ancestry {
            ancestor.repo_url = node.code_ref.repo_url.clone();
            ancestor.commit_sha = node.code_ref.commit_sha.clone();
        }
    }
    plan
}

fn initial_attempts_for_test_plan(plan: &ExecutableWorkflow) -> Vec<InitialAttemptSpec> {
    plan.execution
        .iter()
        .map(|(id, node)| {
            let mut spec = initial_attempt_spec(id);
            spec.materialized_node = node.clone();
            spec
        })
        .collect()
}

fn replace_prepared_test_plan(command: &mut PreparedRunCreate, plan: ExecutableWorkflow) {
    let plan = canonical_test_plan(plan, &command.launch_source);
    command.initial_attempts = initial_attempts_for_test_plan(&plan);
    command.compiled_plan = plan;
}

fn empty_status_update() -> AttemptStatusUpdate {
    AttemptStatusUpdate {
        error_message: None,
        resolution: None,
        effective_cache_key: None,
        outputs: Vec::new(),
        workspace_id: None,
        compute_endpoint_id: None,
        compute_pool_id: None,
        clear_dispatch_claim: false,
    }
}

/// Create a run + compiled plan + experiment through the store's own command.
fn prepared_run(seed: &Seed, plan: ExecutableWorkflow) -> PreparedRunCreate {
    let launch_source = published_attachment_launch_source(seed);
    let plan = canonical_test_plan(plan, &launch_source);
    let initial_attempts = initial_attempts_for_test_plan(&plan);
    PreparedRunCreate {
        admission: PreparedRunAdmission {
            max_concurrent_runs_for_team: i64::MAX,
            storage_policy: StorageAdmissionPolicy::hard_cap(i64::MAX).unwrap(),
        },
        lab_id: seed.lab_id,
        experiment_id: None,
        principal_user_id: seed.user_id,
        principal_credential_id: None,
        authority: athena_core_control::AgentAuthority::Owner,
        launch_source,
        root_selection_fence: Some(root_selection_fence(seed)),
        name: Some("store pg run".to_string()),
        workflow_key: "store-pg:workflow".to_string(),
        launch_session_id: Some(seed.session_id),
        launch_transcript_id: Some(seed.transcript_id),
        wake_transcript_seed: None,
        compiled_plan: plan,
        gates: Vec::new(),
        initial_attempts,
        launch_command: None,
    }
}

fn prepared_public_launch(
    seed: &Seed,
    idempotency_key: &str,
    request_digest: &str,
    action_match: Option<ActionAttemptMatch>,
    input_lineage: Vec<RunInputLineageCreate>,
) -> PreparedRunCreate {
    let mut run = prepared_run(seed, default_plan());
    run.launch_command = Some(PreparedRunLaunchCommand {
        idempotency_key: idempotency_key.to_string(),
        request_digest: request_digest.to_string(),
        action_match,
        mcp_repl: None,
        input_lineage,
    });
    run
}

fn launch_identity(
    seed: &Seed,
    idempotency_key: &str,
    request_digest: &str,
    action_match: Option<ActionAttemptMatch>,
) -> PreparedRunLaunchIdentity {
    PreparedRunLaunchIdentity {
        lab_id: seed.lab_id,
        principal_user_id: seed.user_id,
        idempotency_key: idempotency_key.to_string(),
        request_digest: request_digest.to_string(),
        action_match,
        mcp_repl: None,
    }
}

fn artifact_launch_input(input_path: &str, artifact_id: Uuid) -> RunInputLineageCreate {
    RunInputLineageCreate {
        upload_id: None,
        input_path: input_path.to_string(),
        source_execution_output_id: None,
        artifact_id: Some(artifact_id),
    }
}

fn data_launch_input(input_path: &str, execution_output_id: Uuid) -> RunInputLineageCreate {
    RunInputLineageCreate {
        upload_id: None,
        input_path: input_path.to_string(),
        source_execution_output_id: Some(execution_output_id),
        artifact_id: None,
    }
}

async fn seed_external_launch_artifact(
    pool: &PgPool,
    seed: &Seed,
    run_id: Option<Uuid>,
    node_id: Option<&str>,
    tag: &str,
) -> Uuid {
    let artifact_id = Uuid::new_v4();
    sqlx::query!(
        r#"
        INSERT INTO artifacts (
            id,
            content_hash,
            lab_id,
            run_id,
            node_id,
            created_by,
            name,
            tags,
            metadata,
            source_kind,
            external_uri
        )
        VALUES (
            $1, $2, $3, $4, $5, $6, $7,
            ARRAY[]::varchar[], '{}'::jsonb, 'external_file', $8
        )
        "#,
        artifact_id,
        "a".repeat(64),
        seed.lab_id,
        run_id,
        node_id,
        seed.user_id,
        format!("launch-{tag}"),
        format!("s3://launch-tests/{tag}.bin"),
    )
    .execute(pool)
    .await
    .expect("seed external launch artifact");
    artifact_id
}

async fn seed_launch_run_data_output(
    pool: &PgPool,
    seed: &Seed,
    run_id: Uuid,
    tag: &str,
) -> (Uuid, String) {
    let output_id = Uuid::new_v4();
    let content_hash = "b".repeat(64);
    sqlx::query!(
        "WITH inserted AS (
            INSERT INTO execution_outputs (id, owner_kind, lab_id, run_id, node_id, output_name,
                resolution_origin, output_generation_id, value, tags, output_metadata)
            VALUES ($1, 'run', $2, $3, '__workflow__', $4, 'executed', $1, $5, '[]', '{}')
            RETURNING id)
         INSERT INTO execution_output_references (execution_output_id, path, content_hash)
         SELECT id, '', $6 FROM inserted",
        output_id,
        seed.lab_id,
        run_id,
        format!("launch-{tag}"),
        sqlx::types::Json(LogicalValue::BlobRef(BlobRef {
            blob_id: format!("sha256:{}", content_hash),
            content_digest: content_hash.to_string(),
            size_bytes: 17,
            media_type: Some("application/json".into()),
            codec: Some("json".into())
        })) as _,
        &content_hash,
    )
    .execute(pool)
    .await
    .expect("seed workflow-root data output");
    (output_id, content_hash)
}

fn preparing_run(seed: &Seed) -> PreparingRunCreate {
    PreparingRunCreate {
        lab_id: seed.lab_id,
        experiment_id: None,
        principal_user_id: seed.user_id,
        principal_credential_id: None,
        authority: athena_core_control::AgentAuthority::Owner,
        launch_source: preparing_attachment_launch_source(seed),
        root_selection_fence: Some(root_selection_fence(seed)),
        name: Some("store pg preparing run".to_string()),
        workflow_key: "store-pg:workflow".to_string(),
        launch_session_id: Some(seed.session_id),
        launch_transcript_id: Some(seed.transcript_id),
        wake_transcript_seed: None,
        admission: PreparedRunAdmission {
            max_concurrent_runs_for_team: i64::MAX,
            storage_policy: StorageAdmissionPolicy::hard_cap(i64::MAX).unwrap(),
        },
        gates: Vec::new(),
        preparation_snapshot: serde_json::json!({"version": 1}),
        launch_command: None,
    }
}

fn initial_attempt_spec(node_id: &str) -> InitialAttemptSpec {
    initial_attempt_spec_with_output_names(node_id, Vec::new())
}

fn initial_attempt_spec_with_output_names(
    node_id: &str,
    output_names: Vec<String>,
) -> InitialAttemptSpec {
    let file_path = "blocks/store_fixture.py";
    let entrypoint = "store_fixture";
    let repo_url = "example.test/store-fixture";
    InitialAttemptSpec {
        node_id: node_id.to_string(),
        parent_node_id: None,
        parent_attempt_id: None,
        status: AttemptStatus::Pending,
        resolution: "executed".to_string(),
        materialized_node: {
            let mut node = xt::leaf(node_id);
            node.policy = xt::policy(serde_json::json!({
                "placement": {
                    "backends": ["process"],
                    "queue_timeout_s": 30,
                    "priority": 5,
                    "system_retry_limit": 2,
                    "block_retry_limit": 0,
                    "max_execution_s": 300,
                    "runner_reconnect_grace_s": 60,
                    "unschedulable_timeout_s": 120
                }
            }));
            node.code_ref =
                athena_core_control::cross_repo::CodeRef::try_new(repo_url, TEST_COMMIT_SHA)
                    .unwrap();
            let ExecutableNodeKind::Leaf(leaf) = &mut node.kind else {
                unreachable!()
            };
            leaf.block_key = format!("{file_path}:{entrypoint}");
            leaf.output_names = output_names;
            node.expansion_ancestry = vec![athena_core_control::ExpansionIdentity::block(
                &node.code_ref,
                &format!("{file_path}:{entrypoint}"),
            )
            .unwrap()];
            node
        },
        placement_backends: vec![athena_core_control::discovery_model::ExecutionBackend::Process],
    }
}

async fn create_run(
    store: &PgCoreControlStore,
    seed: &Seed,
    plan: ExecutableWorkflow,
) -> CreatePreparedRunOutcome {
    let created = store
        .create_prepared_run(&request_id("create-run"), prepared_run(seed, plan))
        .await
        .expect("create prepared run");
    drain_run_policy(store, created.run_id).await;
    created
}

/// Advance the durable policy consumer through every journal fact currently
/// committed for one fixture run.
///
/// Production workers own this asynchronously. Store tests that immediately
/// cross a policy barrier must make that worker boundary explicit instead of
/// weakening the barrier or relying on another parallel test's evaluator.
async fn drain_run_policy(store: &PgCoreControlStore, run_id: Uuid) {
    timeout(Duration::from_secs(10), async {
        loop {
            let (applied_sequence, available_sequence): (i64, i64) =
                athena_core_control_service::query_as_checked!(
                    "SELECT policy.applied_sequence, head.available_sequence \
                 FROM run_policy_state policy \
                 JOIN run_event_heads head ON head.run_id = policy.run_id \
                 WHERE policy.run_id = $1",
                    run_id,
                )
                .fetch_one(store.pool())
                .await
                .expect("read fixture run policy cursor");
            if applied_sequence == available_sequence {
                break;
            }
            if store
                .evaluate_next_policy_batch(512)
                .await
                .expect("evaluate pending fixture policy batch")
                .is_none()
            {
                sleep(Duration::from_millis(5)).await;
            }
        }
    })
    .await
    .expect("fixture run policy caught up to its journal high-water mark");
}

/// Read the initial attempt created atomically with its prepared run.
async fn create_attempt(
    store: &PgCoreControlStore,
    run_id: Uuid,
    node_id: &str,
) -> AttemptProjectionRow {
    store
        .list_run_attempts(run_id)
        .await
        .expect("list initial attempts")
        .into_iter()
        .find(|attempt| attempt.node_id == node_id)
        .expect("initial attempt exists")
}

async fn reserve_output_preparation(
    pool: &PgPool,
    create: &athena_core_control_service::store::execution_output_preparations::ExecutionOutputPreparationCreate,
) -> Result<
    athena_core_control_service::store::execution_output_preparations::ExecutionOutputPreparationReservation,
    StoreError,
>{
    let mut tx = pool.begin().await?;
    let reservation = athena_core_control_service::store::execution_output_preparations::reserve_execution_output_preparation_tx(
        &mut tx,
        create,
        StorageAdmissionPolicy::hard_cap(i64::MAX).expect("unbounded test storage policy"),
    )
    .await?;
    tx.commit().await?;
    Ok(reservation)
}

#[tokio::test]
async fn output_preparation_replay_has_one_authoritative_identity_and_rejects_drift() {
    use athena_core_control_service::store::execution_output_preparations::{
        ExecutionOutputPreparationCreate, ExecutionOutputPreparationKind,
    };

    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let run = create_run(&store, &seed, default_plan()).await;
    let attempt = create_attempt(&store, run.run_id, "node-a").await;
    let base = ExecutionOutputPreparationCreate {
        id: Uuid::new_v4(),
        execution_attempt_id: attempt.execution_attempt_id,
        dispatch_id: "dispatch-output-preparation".into(),
        lab_id: seed.lab_id,
        output_name: "summary".to_string(),
        kind: ExecutionOutputPreparationKind::Value,
        content_hash: "a".repeat(64),
        size_bytes: 128,
        mime_type: Some("application/json".to_string()),
        codec: Some("json".to_string()),
        source_artifact_id: None,
    };
    let mut concurrent_replay = base.clone();
    concurrent_replay.id = Uuid::new_v4();

    let (left, right) = tokio::join!(
        reserve_output_preparation(store.pool(), &base),
        reserve_output_preparation(store.pool(), &concurrent_replay),
    );
    let left = left.expect("first output preparation");
    let right = right.expect("concurrent exact replay");
    assert_eq!(left.preparation.id, right.preparation.id);
    assert_eq!(
        left.upload.as_ref().map(|upload| upload.id),
        Some(left.preparation.id)
    );
    assert_eq!(
        right.upload.as_ref().map(|upload| upload.id),
        Some(left.preparation.id)
    );
    assert_ne!(left.inserted, right.inserted);

    let preparation_count = sqlx::query_scalar!(
        "SELECT COUNT(*)::bigint AS \"count!\" FROM execution_output_preparations \
         WHERE execution_attempt_id = $1 AND output_name = 'summary'",
        attempt.execution_attempt_id,
    )
    .fetch_one(store.pool())
    .await
    .expect("count output preparations");
    let upload_count = sqlx::query_scalar!(
        "SELECT COUNT(*)::bigint AS \"count!\" FROM artifact_uploads WHERE id = $1",
        left.preparation.id,
    )
    .fetch_one(store.pool())
    .await
    .expect("count output uploads");
    assert_eq!((preparation_count, upload_count), (1, 1));

    let mut conflicting = base;
    conflicting.id = Uuid::new_v4();
    conflicting.size_bytes += 1;
    assert!(matches!(
        reserve_output_preparation(store.pool(), &conflicting).await,
        Err(StoreError::Conflict(message))
            if message.contains("different content metadata")
    ));
}

#[tokio::test]
async fn artifact_upload_identity_replays_exactly_and_binds_one_commit_payload() {
    use athena_core_control_service::store::artifacts_write::{
        bind_upload_commit_hash, reserve_upload_session, ArtifactUploadOwner, UploadSessionCreate,
    };

    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let run = create_run(&store, &seed, default_plan()).await;
    let attempt = create_attempt(&store, run.run_id, "node-a").await;
    let owner = ArtifactUploadOwner::Attempt(attempt.execution_attempt_id);
    let upload = UploadSessionCreate {
        upload_id: Uuid::new_v4(),
        lab_id: seed.lab_id,
        content_hash: "b".repeat(64),
        size_bytes: 256,
        mime_type: Some("application/octet-stream".to_string()),
        owner,
    };
    let policy = StorageAdmissionPolicy::hard_cap(i64::MAX).unwrap();

    let (left, right) = tokio::join!(
        reserve_upload_session(store.pool(), None, &upload, policy),
        reserve_upload_session(store.pool(), None, &upload, policy),
    );
    assert_eq!(
        left.expect("first artifact preparation").id,
        right.expect("concurrent artifact preparation replay").id,
    );
    let upload_count = sqlx::query_scalar!(
        "SELECT COUNT(*)::bigint AS \"count!\" FROM artifact_uploads WHERE id = $1",
        upload.upload_id,
    )
    .fetch_one(store.pool())
    .await
    .expect("count artifact upload identities");
    assert_eq!(upload_count, 1);

    let mut conflicting = upload.clone();
    conflicting.size_bytes += 1;
    assert!(matches!(
        reserve_upload_session(store.pool(), None, &conflicting, policy).await,
        Err(StoreError::Conflict(message))
            if message.contains("different reservation")
    ));

    let first_digest = "c".repeat(64);
    bind_upload_commit_hash(store.pool(), upload.upload_id, owner, &first_digest)
        .await
        .expect("bind first commit request");
    bind_upload_commit_hash(store.pool(), upload.upload_id, owner, &first_digest)
        .await
        .expect("replay exact commit request");
    assert!(matches!(
        bind_upload_commit_hash(store.pool(), upload.upload_id, owner, &"d".repeat(64)).await,
        Err(StoreError::Conflict(message))
            if message.contains("different registration metadata")
    ));
}

#[tokio::test]
async fn run_launch_admission_enforces_the_two_canonical_families() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;

    let attachment = store
        .create_prepared_run(
            &request_id("attachment-launch-family"),
            prepared_run(&seed, default_plan()),
        )
        .await
        .expect("attachment run with exact session provenance");
    assert_eq!(
        store
            .get_run_browser_inspection(attachment.run_id)
            .await
            .unwrap()
            .overview
            .summary
            .launch_source,
        published_attachment_launch_source(&seed)
    );

    let mut lab = prepared_run(&seed, default_plan());
    lab.launch_source = published_ref_launch_source();
    lab.root_selection_fence = None;
    replace_prepared_test_plan(&mut lab, default_plan());
    lab.launch_session_id = None;
    lab.launch_transcript_id = None;
    let lab = store
        .create_prepared_run(&request_id("lab-launch-family"), lab)
        .await
        .expect("lab run without session provenance");
    assert_eq!(
        store
            .get_run_browser_inspection(lab.run_id)
            .await
            .unwrap()
            .overview
            .summary
            .launch_source,
        published_ref_launch_source()
    );

    let unknown_user_id = Uuid::new_v4();
    let mut lab_with_unknown_principal = prepared_run(&seed, default_plan());
    lab_with_unknown_principal.launch_source = published_ref_launch_source();
    lab_with_unknown_principal.root_selection_fence = None;
    replace_prepared_test_plan(&mut lab_with_unknown_principal, default_plan());
    lab_with_unknown_principal.launch_session_id = None;
    lab_with_unknown_principal.launch_transcript_id = None;
    lab_with_unknown_principal.principal_user_id = unknown_user_id;
    let error = store
        .create_prepared_run(
            &request_id("lab-with-unknown-runtime-principal"),
            lab_with_unknown_principal,
        )
        .await
        .expect_err("lab-owned run principal must be an existing user");
    assert!(matches!(
        error,
        StoreError::NotFound { entity: "User", id } if id == unknown_user_id
    ));

    let mut lab_with_session = prepared_run(&seed, default_plan());
    lab_with_session.launch_source = published_ref_launch_source();
    lab_with_session.root_selection_fence = None;
    replace_prepared_test_plan(&mut lab_with_session, default_plan());
    let contextual_lab = store
        .create_prepared_run(&request_id("lab-with-session-provenance"), lab_with_session)
        .await
        .expect("lab-owned run may carry contextual session provenance");
    assert_eq!(
        store
            .get_run_browser_inspection(contextual_lab.run_id)
            .await
            .unwrap()
            .overview
            .summary
            .launch_source,
        published_ref_launch_source()
    );
    assert_eq!(
        store
            .get_run_browser_inspection(contextual_lab.run_id)
            .await
            .unwrap()
            .overview
            .summary
            .launch_session_id,
        Some(seed.session_id)
    );

    let mut authoring_context_without_transcript = prepared_run(&seed, default_plan());
    authoring_context_without_transcript.launch_transcript_id = None;
    store
        .create_prepared_run(
            &request_id("authoring-context-without-transcript"),
            authoring_context_without_transcript,
        )
        .await
        .expect("authoring-context run may omit conversational delivery");

    let mut authoring_context_without_session = preparing_run(&seed);
    authoring_context_without_session.launch_session_id = None;
    authoring_context_without_session.launch_transcript_id = None;
    let error = store
        .create_preparing_run(
            &request_id("authoring-context-without-session"),
            authoring_context_without_session,
        )
        .await
        .expect_err("authoring-context run requires exact session provenance");
    assert!(matches!(
        error,
        StoreError::Validation(message)
            if message == "attachment runs require launch_session_id"
    ));
}

#[tokio::test]
async fn attachment_run_rejects_a_changed_root_selection() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let command = prepared_run(&seed, default_plan());
    let alternate = seed_alternate_context(store.pool(), &seed, "feature/other").await;
    sqlx::query!(
        "UPDATE session_attachments \
         SET selected_authoring_context_id = $3, version = version + 1 \
         WHERE id = $1 AND user_id = $2",
        seed.attachment_id,
        seed.user_id,
        alternate
    )
    .execute(store.pool())
    .await
    .expect("change root selection");

    let error = store
        .create_prepared_run(&request_id("changed-root-selection"), command)
        .await
        .expect_err("changed root selection must fail admission");
    assert!(matches!(
        error,
        StoreError::Conflict(message)
            if message == "root attachment selection changed before run admission"
    ));
}

#[tokio::test]
async fn attachment_run_selection_version_detects_a_to_b_to_a() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let reserved = store
        .create_preparing_run(
            &request_id("round-trip-root-selection-reserve"),
            preparing_run(&seed),
        )
        .await
        .expect("reserve against selection version one");
    let alternate = seed_alternate_context(store.pool(), &seed, "feature/round-trip").await;
    for selected_context_id in [alternate, seed.authoring_context_id] {
        sqlx::query!(
            "UPDATE session_attachments \
             SET selected_authoring_context_id = $3, version = version + 1 \
             WHERE id = $1 AND user_id = $2",
            seed.attachment_id,
            seed.user_id,
            selected_context_id
        )
        .execute(store.pool())
        .await
        .expect("round-trip root selection");
    }

    let prepared = prepared_run(&seed, default_plan());
    let finalization = PreparingRunFinalization {
        launch_source: prepared.launch_source,
        root_selection_fence: prepared.root_selection_fence,
        workflow_key: prepared.workflow_key,
        compiled_plan: prepared.compiled_plan,
        initial_attempts: prepared.initial_attempts,
    };
    let error = store
        .finalize_and_start_preparing_run(
            &request_id("round-trip-root-selection-finalize"),
            reserved.run_id,
            finalization,
        )
        .await
        .expect_err("A -> B -> A must fail the reservation's original selection fence");
    assert!(matches!(
        error,
        StoreError::Conflict(message)
            if message == "root attachment selection changed before run admission"
    ));
}

#[tokio::test]
async fn unrelated_attachment_selection_changes_do_not_retarget_root_admission() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let sibling_attachment_id = Uuid::new_v4();
    let sibling_initial =
        seed_alternate_context(store.pool(), &seed, "feature/sibling-initial").await;
    sqlx::query!(
        "INSERT INTO session_attachments \
             (id, session_id, user_id, workspace_id, position, seed_branch_name, \
              selected_authoring_context_id) \
         VALUES ($1, $2, $3, $4, 1, 'main', $5)",
        sibling_attachment_id,
        seed.session_id,
        seed.user_id,
        seed.workspace_id,
        sibling_initial
    )
    .execute(store.pool())
    .await
    .expect("seed sibling attachment");
    let command = prepared_run(&seed, default_plan());
    let alternate = seed_alternate_context(store.pool(), &seed, "feature/sibling-next").await;
    sqlx::query!(
        "UPDATE session_attachments \
         SET selected_authoring_context_id = $3, version = version + 1 \
         WHERE id = $1 AND user_id = $2",
        sibling_attachment_id,
        seed.user_id,
        alternate
    )
    .execute(store.pool())
    .await
    .expect("change sibling selection");

    store
        .create_prepared_run(&request_id("unrelated-selection-change"), command)
        .await
        .expect("only the exact root selection fences admission");
}

#[tokio::test]
async fn transcriptless_attachment_run_rejects_another_lab_members_attachment() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let peer_user_id = Uuid::new_v4();
    test_support::seed_user_with_personal_team(
        store.pool(),
        peer_user_id,
        format!("foreign-attachment-principal-{peer_user_id}@example.test"),
    )
    .await;
    sqlx::query!(
        "INSERT INTO lab_members (id, lab_id, user_id, role) \
         VALUES ($1, $2, $3, 'editor')",
        Uuid::new_v4(),
        seed.lab_id,
        peer_user_id
    )
    .execute(store.pool())
    .await
    .expect("seed peer lab membership");

    let mut command = preparing_run(&seed);
    command.principal_user_id = peer_user_id;
    command.launch_transcript_id = None;
    let error = store
        .create_preparing_run(&request_id("transcriptless-foreign-attachment"), command)
        .await
        .expect_err("another lab member cannot launch from the owner's attachment");
    assert!(matches!(
        error,
        StoreError::Conflict(message)
            if message == "root attachment selection changed before run admission"
    ));

    let run_count: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*)::bigint AS \"value!\" FROM runs WHERE lab_id = $1",
        seed.lab_id
    )
    .fetch_one(store.pool())
    .await
    .expect("count rejected transcriptless launch");
    assert_eq!(run_count, 0);
}

#[tokio::test]
async fn launch_transcript_must_belong_to_the_durable_principal() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;

    let mut wrong_principal = prepared_run(&seed, default_plan());
    let wrong_principal_id = Uuid::new_v4();
    test_support::seed_user_with_personal_team(
        store.pool(),
        wrong_principal_id,
        format!("wrong-run-principal-{wrong_principal_id}@example.test"),
    )
    .await;
    sqlx::query!(
        "INSERT INTO lab_members (id, lab_id, user_id, role) \
         VALUES ($1, $2, $3, 'editor')",
        Uuid::new_v4(),
        seed.lab_id,
        wrong_principal_id,
    )
    .execute(store.pool())
    .await
    .expect("authorize wrong transcript principal in the lab");
    wrong_principal.principal_user_id = wrong_principal_id;
    let error = store
        .create_prepared_run(&request_id("wrong-launch-principal"), wrong_principal)
        .await
        .expect_err("session launch by another transcript principal must fail");
    assert!(matches!(
        error,
        StoreError::Conflict(message)
            if message == "launch transcript does not belong to the run principal"
    ));

    let run_count: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*)::bigint AS \"value!\" FROM runs WHERE runs.lab_id = $1",
        seed.lab_id
    )
    .fetch_one(store.pool())
    .await
    .expect("count rejected session launches");
    assert_eq!(run_count, 0);
}

#[tokio::test]
async fn preparing_run_reserves_then_atomically_attaches_the_immutable_plan_and_starts() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let reserve_request_id = request_id("reserve-preparing");
    let reservation = preparing_run(&seed);
    let reserved = store
        .create_preparing_run(&reserve_request_id, reservation.clone())
        .await
        .expect("reserve preparing run");
    assert!(matches!(
        reserved.notification,
        Some(RunLiveNotification::Created { ref run })
            if run.run_id == reserved.run_id && run.status == RunStatus::Preparing
    ));
    let durable_status: String =
        sqlx::query_scalar!("SELECT status FROM runs WHERE id = $1", reserved.run_id)
            .fetch_one(store.pool())
            .await
            .expect("read preparing status");
    assert_eq!(durable_status, "preparing");
    let preparing_notification_projection =
        athena_core_control_service::store::load_run_live_status_projection(
            store.pool(),
            reserved.run_id,
        )
        .await
        .expect("project preparing run without a compiled plan");
    assert_eq!(
        preparing_notification_projection.status,
        RunStatus::Preparing
    );
    let plan_count: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*)::bigint AS \"count!\" FROM compiled_execution_plans WHERE run_id = $1",
        reserved.run_id,
    )
    .fetch_one(store.pool())
    .await
    .expect("count plans before finalization");
    assert_eq!(plan_count, 0);
    let browser_projection = store
        .get_run_browser_inspection(reserved.run_id)
        .await
        .expect("browser projection preserves a planless preparing run");
    assert_eq!(
        browser_projection.overview.summary.status,
        RunStatus::Preparing
    );
    assert_eq!(
        browser_projection.overview.summary.principal_user_id,
        Some(seed.user_id)
    );
    assert!(browser_projection.plan.execution_plan_id.is_none());
    assert!(browser_projection.plan.compiled_plan.is_none());
    assert!(browser_projection.attempts.is_empty());

    let reserve_replay = store
        .create_preparing_run(&reserve_request_id, reservation)
        .await
        .expect("replay preparing reservation");
    assert_eq!(reserve_replay.run_id, reserved.run_id);
    assert!(reserve_replay.idempotent_replay);
    assert!(reserve_replay.notification.is_none());

    let prepared = prepared_run(&seed, default_plan());
    let finalization = PreparingRunFinalization {
        launch_source: prepared.launch_source,
        root_selection_fence: prepared.root_selection_fence,
        workflow_key: prepared.workflow_key,
        compiled_plan: prepared.compiled_plan,
        initial_attempts: prepared.initial_attempts,
    };
    let finalize_request_id = request_id("finalize-preparing");
    let finalized = store
        .finalize_and_start_preparing_run(
            &finalize_request_id,
            reserved.run_id,
            finalization.clone(),
        )
        .await
        .expect("finalize preparing run");
    assert_eq!(
        store.get_run_status(finalized.run_id).await.unwrap(),
        RunStatus::Running
    );
    assert_eq!(
        store
            .get_run_browser_inspection(finalized.run_id)
            .await
            .unwrap()
            .latest_attempts
            .len(),
        1
    );
    assert!(matches!(
        finalized.notification,
        Some(RunLiveNotification::Status { ref run })
            if run.run_id == reserved.run_id && run.status == RunStatus::Running
    ));

    let finalize_replay = store
        .finalize_and_start_preparing_run(&finalize_request_id, reserved.run_id, finalization)
        .await
        .expect("replay preparing finalization");
    assert!(finalize_replay.idempotent_replay);
    assert!(finalize_replay.notification.is_none());
    let plan_count: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*)::bigint AS \"count!\" FROM compiled_execution_plans WHERE run_id = $1",
        reserved.run_id,
    )
    .fetch_one(store.pool())
    .await
    .expect("count plans after finalization");
    assert_eq!(plan_count, 1);
}

#[tokio::test]
async fn preparing_run_failure_is_durable_and_ordinary_start_cannot_bypass_finalization() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;

    let blocked = store
        .create_preparing_run(
            &request_id("reserve-preparing-start-guard"),
            preparing_run(&seed),
        )
        .await
        .expect("reserve preparing run for start guard");
    let start_error = store
        .transition_run_status(
            &request_id("ordinary-start-preparing"),
            blocked.run_id,
            RunStatus::Preparing,
            RunStatus::Running,
            None,
        )
        .await
        .expect_err("ordinary start must not bypass preparing finalization");
    assert!(matches!(start_error, StoreError::Conflict(_)));
    assert_eq!(
        store
            .get_run_status(blocked.run_id)
            .await
            .expect("read guarded preparing run"),
        RunStatus::Preparing
    );

    let failure_request_id = request_id("fail-preparing-after-source-error");
    let failed = store
        .fail_preparing_run(
            &failure_request_id,
            blocked.run_id,
            run_failure("publication failed"),
        )
        .await
        .expect("terminalize failed preparation");
    assert_eq!(failed.status, RunStatus::Failed);
    assert!(matches!(
        failed.notification,
        Some(RunLiveNotification::Status { ref run })
            if run.run_id == blocked.run_id && run.status == RunStatus::Failed
    ));
    assert_eq!(
        store
            .get_run_status(blocked.run_id)
            .await
            .expect("read failed preparing run"),
        RunStatus::Failed
    );
    let failed_browser_projection = store
        .get_run_browser_inspection(blocked.run_id)
        .await
        .expect("browser projection preserves failed-before-plan history");
    assert_eq!(
        failed_browser_projection.overview.summary.status,
        RunStatus::Failed
    );
    assert_eq!(
        failed_browser_projection
            .overview
            .summary
            .failure
            .as_ref()
            .map(|failure| failure.message.as_str()),
        Some("publication failed")
    );
    assert!(failed_browser_projection.plan.execution_plan_id.is_none());
    assert!(failed_browser_projection.plan.compiled_plan.is_none());
    assert!(failed_browser_projection.attempts.is_empty());
    let failed_notification_projection =
        athena_core_control_service::store::load_run_live_status_projection(
            store.pool(),
            blocked.run_id,
        )
        .await
        .expect("project failed preparation without a compiled plan");
    assert_eq!(failed_notification_projection.status, RunStatus::Failed);

    let failure_replay = store
        .fail_preparing_run(
            &failure_request_id,
            blocked.run_id,
            run_failure("publication failed"),
        )
        .await
        .expect("replay failed preparation");
    assert!(failure_replay.idempotent_replay);
    assert!(failure_replay.notification.is_none());

    sqlx::query!(
        "UPDATE runs SET status = 'killed' WHERE id = $1",
        blocked.run_id
    )
    .execute(store.pool())
    .await
    .expect("seed unsupported terminal planless state");
    let invalid_planless = store
        .get_run_browser_inspection(blocked.run_id)
        .await
        .expect_err("only preparing and failed runs may be planless");
    assert!(matches!(
        invalid_planless,
        StoreError::Conflict(message)
            if message
                == format!(
                    "run {} with status Killed cannot be projected without an execution plan",
                    blocked.run_id
                )
    ));
}

#[tokio::test]
async fn run_lifecycle_commands_return_one_notification_only_for_the_committing_call() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;

    let create_request_id = request_id("live-create");
    let create_command = prepared_run(&seed, default_plan());
    let created = store
        .create_prepared_run(&create_request_id, create_command.clone())
        .await
        .expect("create run with notification outcome");
    let run_id = created.run_id;
    assert!(matches!(
        created.notification,
        Some(RunLiveNotification::Created { ref run })
            if run.lab_id == seed.lab_id
                && run.run_id == run_id
                && run.status == RunStatus::Created
    ));
    let create_replay = store
        .create_prepared_run(&create_request_id, create_command)
        .await
        .expect("replay run creation");
    assert!(create_replay.idempotent_replay);
    assert!(create_replay.notification.is_none());

    let start_request_id = request_id("live-status");
    let started = store
        .transition_run_status(
            &start_request_id,
            run_id,
            RunStatus::Created,
            RunStatus::Running,
            None,
        )
        .await
        .expect("transition run with notification outcome");
    assert!(matches!(
        started.notification,
        Some(RunLiveNotification::Status { ref run })
            if run.lab_id == seed.lab_id
                && run.run_id == run_id
                && run.status == RunStatus::Running
    ));
    let start_replay = store
        .transition_run_status(
            &start_request_id,
            run_id,
            RunStatus::Created,
            RunStatus::Running,
            None,
        )
        .await
        .expect("replay run transition");
    assert!(start_replay.idempotent_replay);
    assert!(start_replay.notification.is_none());

    store
        .transition_run_status(
            &request_id("live-terminal"),
            run_id,
            RunStatus::Running,
            RunStatus::Succeeded,
            None,
        )
        .await
        .expect("terminalize run before deletion");
    drain_run_policy(&store, run_id).await;
    let delete_request_id = request_id("live-delete");
    let deleted = store
        .delete_authorized_run(
            &delete_request_id,
            &SessionApiPrincipal::Human {
                user_id: seed.user_id,
            },
            seed.lab_id,
            athena_core_control_service::store::RunDeletionSelector::Id(run_id),
        )
        .await
        .expect("delete run with notification outcome");
    assert_eq!(deleted.notifications.len(), 1);
    assert!(matches!(
        deleted.notifications.as_slice(),
        [RunLiveNotification::Deleted { lab_id, run_id: deleted_run_id }]
            if *lab_id == seed.lab_id && *deleted_run_id == run_id
    ));
    let foreign_delete = store
        .delete_authorized_run(
            &delete_request_id,
            &SessionApiPrincipal::Human {
                user_id: Uuid::new_v4(),
            },
            seed.lab_id,
            athena_core_control_service::store::RunDeletionSelector::Id(run_id),
        )
        .await
        .expect_err("foreign principal cannot replay another user's deletion receipt");
    assert_eq!(
        foreign_delete.conflict_kind(),
        Some(StoreConflictKind::IdempotencyConflict)
    );
    let delete_replay = store
        .delete_authorized_run(
            &delete_request_id,
            &SessionApiPrincipal::Human {
                user_id: seed.user_id,
            },
            seed.lab_id,
            athena_core_control_service::store::RunDeletionSelector::Id(run_id),
        )
        .await
        .expect("replay run deletion");
    assert!(delete_replay.idempotent_replay);
    assert!(delete_replay.notifications.is_empty());
}

#[tokio::test]
async fn bulk_delete_receipt_binds_the_exact_principal_and_normalized_run_set() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let first = store
        .create_prepared_run(
            &request_id("bulk-delete-identity-first"),
            prepared_run(&seed, default_plan()),
        )
        .await
        .expect("create first bulk-delete Run")
        .run_id;
    let second = store
        .create_prepared_run(
            &request_id("bulk-delete-identity-second"),
            prepared_run(&seed, default_plan()),
        )
        .await
        .expect("create second bulk-delete Run")
        .run_id;
    for (index, run_id) in [first, second].into_iter().enumerate() {
        store
            .transition_run_status(
                &request_id(&format!("bulk-delete-terminal-{index}")),
                run_id,
                RunStatus::Created,
                RunStatus::Killed,
                None,
            )
            .await
            .expect("terminalize bulk-delete Run");
        drain_run_policy(&store, run_id).await;
    }

    let key = request_id("bulk-delete-exact-batch");
    let deleted = store
        .bulk_delete_runs_as_user(&key, seed.user_id, vec![first])
        .await
        .expect("delete exact first batch");
    assert_eq!(deleted.deleted_runs, 1);

    let changed = store
        .bulk_delete_runs_as_user(&key, seed.user_id, vec![first, second])
        .await
        .expect_err("same key cannot expand a committed bulk-delete batch");
    assert_eq!(
        changed.conflict_kind(),
        Some(StoreConflictKind::IdempotencyConflict)
    );
    assert_eq!(
        store
            .get_run_status(second)
            .await
            .expect("changed batch did not delete the second Run"),
        RunStatus::Killed
    );

    let foreign = store
        .bulk_delete_runs_as_user(&key, Uuid::new_v4(), vec![first])
        .await
        .expect_err("foreign principal cannot replay a bulk-delete receipt");
    assert_eq!(
        foreign.conflict_kind(),
        Some(StoreConflictKind::IdempotencyConflict)
    );
    sqlx::query!(
        "DELETE FROM lab_members WHERE lab_id = $1 AND user_id = $2",
        seed.lab_id,
        seed.user_id,
    )
    .execute(store.pool())
    .await
    .expect("revoke membership after bulk-delete commit");
    let replay = store
        .bulk_delete_runs_as_user(&key, seed.user_id, vec![first])
        .await
        .expect("original principal replays before mutable authorization");
    assert!(replay.idempotent_replay);
    assert_eq!(replay.deleted_runs, 1);
}

#[tokio::test]
async fn deleted_public_launch_keeps_its_identity_and_run_numbers_are_never_reused() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let key = format!("launch:deleted-tombstone:{}", Uuid::new_v4());
    let digest = "a".repeat(64);
    let created = store
        .create_prepared_run(
            &request_id("deleted-launch-create"),
            prepared_public_launch(&seed, &key, &digest, None, Vec::new()),
        )
        .await
        .expect("create launch that will be deleted");
    let deleted_run_id = created.run_id;
    let deleted_run_number = created.run_number;
    let terminal_key = request_id("deleted-launch-terminal");
    store
        .transition_run_status(
            &terminal_key,
            deleted_run_id,
            RunStatus::Created,
            RunStatus::Killed,
            None,
        )
        .await
        .expect("terminalize launch before deletion");
    drain_run_policy(&store, deleted_run_id).await;
    let delete_key = request_id("deleted-launch-delete");
    store
        .delete_run(&delete_key, deleted_run_id)
        .await
        .expect("delete launched Run");

    let launch_tombstone = sqlx::query!(
        "SELECT run_id, result FROM core_control_idempotency_keys \
         WHERE request_id = $1 AND command_kind = 'launch_run'",
        key,
    )
    .fetch_one(store.pool())
    .await
    .expect("load retained launch tombstone");
    assert!(launch_tombstone.run_id.is_none());
    assert_eq!(
        launch_tombstone.result["deleted"],
        serde_json::Value::Bool(true)
    );
    let ordinary_mutation_receipts = sqlx::query_scalar!(
        "SELECT COUNT(*)::bigint AS \"value!\" FROM core_control_idempotency_keys \
         WHERE request_id = $1",
        terminal_key,
    )
    .fetch_one(store.pool())
    .await
    .expect("count cascaded ordinary mutation receipts");
    assert_eq!(ordinary_mutation_receipts, 0);
    let delete_receipt_run_id = sqlx::query_scalar!(
        "SELECT run_id FROM core_control_idempotency_keys \
         WHERE request_id = $1 AND command_kind = 'delete_run'",
        delete_key,
    )
    .fetch_one(store.pool())
    .await
    .expect("load retained delete receipt");
    assert!(delete_receipt_run_id.is_none());

    assert!(matches!(
        store
            .preflight_prepared_run_launch(launch_identity(&seed, &key, &digest, None))
            .await,
        Err(error)
            if error.conflict_kind() == Some(StoreConflictKind::RunLaunchDeleted)
    ));
    assert!(matches!(
        store
            .preflight_prepared_run_launch(launch_identity(
                &seed,
                &key,
                &"b".repeat(64),
                None,
            ))
            .await,
        Err(error)
            if error.conflict_kind()
                == Some(StoreConflictKind::IdempotencyConflict)
    ));

    let later = store
        .create_prepared_run(
            &request_id("deleted-launch-later"),
            prepared_run(&seed, default_plan()),
        )
        .await
        .expect("create later Run");
    assert!(later.run_number > deleted_run_number);
    assert_ne!(later.run_id, deleted_run_id);
}

#[tokio::test]
async fn run_deletion_waits_on_launch_identity_before_taking_the_run_lock() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let launch_key = format!("launch:delete-lock-order:{}", Uuid::new_v4());
    let digest = "c".repeat(64);
    let run_id = store
        .create_prepared_run(
            &request_id("delete-lock-order-create"),
            prepared_public_launch(&seed, &launch_key, &digest, None, Vec::new()),
        )
        .await
        .expect("create launch lock-order Run")
        .run_id;
    store
        .transition_run_status(
            &request_id("delete-lock-order-terminal"),
            run_id,
            RunStatus::Created,
            RunStatus::Killed,
            None,
        )
        .await
        .expect("terminalize launch lock-order Run");
    drain_run_policy(&store, run_id).await;

    let mut launch_replay = store.pool().begin().await.expect("begin launch replay");
    sqlx::query_scalar!(
        "SELECT request_id FROM core_control_idempotency_keys \
         WHERE command_kind = 'launch_run' AND run_id = $1 FOR UPDATE",
        run_id,
    )
    .fetch_one(&mut *launch_replay)
    .await
    .expect("hold launch identity");

    let application_name = format!("delete-lock-order-{}", Uuid::new_v4().simple());
    let options = env::var("ATHENA_TEST_DATABASE_URL")
        .expect("database URL remains available")
        .parse::<PgConnectOptions>()
        .expect("parse delete lock-order database URL")
        .application_name(&application_name);
    let deletion_pool = PgPoolOptions::new()
        .max_connections(1)
        .connect_with(options)
        .await
        .expect("connect tagged deletion pool");
    let deletion_store = PgCoreControlStore::new(deletion_pool);
    let delete_task = tokio::spawn(async move {
        deletion_store
            .delete_run(&request_id("delete-lock-order-command"), run_id)
            .await
    });

    let wait_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let blocked = sqlx::query_scalar!(
            "SELECT EXISTS ( \
                 SELECT 1 FROM pg_stat_activity \
                 WHERE datname = current_database() \
                   AND application_name = $1 \
                   AND wait_event_type = 'Lock' \
                   AND query LIKE '%core_control_idempotency_keys%' \
             ) AS \"exists!\"",
            application_name,
        )
        .fetch_one(store.pool())
        .await
        .expect("observe deletion waiting on launch identity");
        if blocked {
            break;
        }
        assert!(
            tokio::time::Instant::now() < wait_deadline,
            "Run deletion never waited on the launch identity",
        );
        sleep(Duration::from_millis(10)).await;
    }

    timeout(
        Duration::from_secs(1),
        sqlx::query_scalar!("SELECT id FROM runs WHERE id = $1 FOR KEY SHARE", run_id)
            .fetch_one(&mut *launch_replay),
    )
    .await
    .expect("deletion must not hold the Run while waiting on launch identity")
    .expect("launch replay can still lock its Run");
    launch_replay
        .rollback()
        .await
        .expect("release launch identity");
    timeout(Duration::from_secs(5), delete_task)
        .await
        .expect("deletion completes after launch replay")
        .expect("join launch lock-order deletion")
        .expect("delete launch lock-order Run");
}

#[tokio::test]
async fn deletion_waits_for_policy_and_never_cascades_through_descendants() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let parent = create_run(&store, &seed, default_plan()).await;
    let child = create_run(&store, &seed, default_plan()).await;
    let parent_id = parent.run_id;
    let child_id = child.run_id;
    let parent_attempt_id = store
        .get_run_browser_inspection(parent.run_id)
        .await
        .unwrap()
        .latest_attempts[0]
        .execution_attempt_id;
    sqlx::query!(
        "UPDATE runs \
         SET parent_run_id = $2, parent_node_id = 'node-a', \
             parent_execution_attempt_id = $3 \
         WHERE id = $1",
        child_id,
        parent_id,
        parent_attempt_id,
    )
    .execute(store.pool())
    .await
    .expect("link retained child Run");
    for (tag, run_id) in [("parent", parent_id), ("child", child_id)] {
        store
            .transition_run_status(
                &request_id(&format!("delete-tree-{tag}-terminal")),
                run_id,
                RunStatus::Created,
                RunStatus::Killed,
                None,
            )
            .await
            .expect("terminalize deletion fixture");
    }

    assert!(matches!(
        store
            .delete_run(&request_id("delete-policy-behind"), parent_id)
            .await,
        Err(StoreError::Conflict(message)) if message.contains("policy")
    ));
    drain_run_policy(&store, parent_id).await;
    drain_run_policy(&store, child_id).await;
    assert!(matches!(
        store
            .delete_run(&request_id("delete-retained-parent"), parent_id)
            .await,
        Err(StoreError::Conflict(message)) if message.contains("descendant")
    ));
    assert_eq!(
        store
            .get_run_status(child_id)
            .await
            .expect("retained child survives parent rejection"),
        RunStatus::Killed
    );
    store
        .delete_run(&request_id("delete-child-first"), child_id)
        .await
        .expect("delete child explicitly");
    store
        .delete_run(&request_id("delete-parent-last"), parent_id)
        .await
        .expect("delete parent after descendants");
}

#[tokio::test]
async fn lab_deletion_fails_closed_while_run_cleanup_is_active() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let run = create_run(&store, &seed, default_plan()).await;

    assert!(matches!(
        store
            .delete_lab_with_terminal_runs(seed.user_id, seed.lab_id, chrono::Utc::now())
            .await,
        Err(StoreError::Conflict(message))
            if message.contains("preparations, and attempts to be terminal")
    ));
    assert_eq!(
        store
            .get_run_status(run.run_id)
            .await
            .expect("active Run survives rejected Lab deletion"),
        RunStatus::Created
    );
    let lab_exists = sqlx::query_scalar!(
        "SELECT EXISTS(SELECT 1 FROM labs WHERE id = $1) AS \"exists!\"",
        seed.lab_id,
    )
    .fetch_one(store.pool())
    .await
    .expect("check Lab after rejected deletion");
    assert!(lab_exists);
}

#[tokio::test]
async fn lab_deletion_belongs_to_the_parent_team_admin() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let member_id = Uuid::new_v4();
    test_support::seed_user_with_personal_team(
        store.pool(),
        member_id,
        format!("lab-delete-member-{member_id}@example.test"),
    )
    .await;
    sqlx::query!(
        "INSERT INTO team_members (id, team_id, user_id, role) \
         VALUES ($1, $2, $3, 'member')",
        Uuid::new_v4(),
        seed.team_id,
        member_id,
    )
    .execute(store.pool())
    .await
    .expect("seed team member");
    sqlx::query!(
        "INSERT INTO lab_members (id, lab_id, user_id, role) \
         VALUES ($1, $2, $3, 'editor')",
        Uuid::new_v4(),
        seed.lab_id,
        member_id,
    )
    .execute(store.pool())
    .await
    .expect("seed lab editor");

    assert!(matches!(
        store
            .delete_lab_with_terminal_runs(member_id, seed.lab_id, chrono::Utc::now())
            .await,
        Err(StoreError::Forbidden(_))
    ));
    let lab_exists = sqlx::query_scalar!(
        "SELECT EXISTS(SELECT 1 FROM labs WHERE id = $1) AS \"exists!\"",
        seed.lab_id,
    )
    .fetch_one(store.pool())
    .await
    .expect("check Lab after denied deletion");
    assert!(lab_exists);

    sqlx::query!(
        "DELETE FROM lab_members WHERE lab_id = $1 AND user_id = $2",
        seed.lab_id,
        seed.user_id,
    )
    .execute(store.pool())
    .await
    .expect("remove team admin's lab membership");
    store
        .delete_lab_with_terminal_runs(seed.user_id, seed.lab_id, chrono::Utc::now())
        .await
        .expect("team admin deletes Lab without a Lab membership");
}

#[tokio::test]
async fn lab_deletion_and_resource_first_session_authorization_do_not_deadlock() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let mut session_mutation = store.pool().begin().await.expect("session mutation");
    sqlx::query_scalar!(
        "SELECT id FROM athena_sessions WHERE id = $1 FOR UPDATE",
        seed.session_id,
    )
    .fetch_one(&mut *session_mutation)
    .await
    .expect("lock Session first");

    let application_name = format!("lab-delete-lock-order-{}", Uuid::new_v4());
    let delete_pool = connect_named_pool(&application_name).await;
    let delete_store = PgCoreControlStore::new(delete_pool);
    let lab_id = seed.lab_id;
    let user_id = seed.user_id;
    let deletion = tokio::spawn(async move {
        delete_store
            .delete_lab_with_terminal_runs(user_id, lab_id, chrono::Utc::now())
            .await
    });
    wait_for_database_lock(store.pool(), &application_name).await;

    timeout(
        Duration::from_secs(2),
        athena_core_control_service::store::authorization::authorize_lab_action_after_resource_lock_tx(
            &mut session_mutation,
            authorization(),
            seed.lab_id,
            seed.user_id,
            athena_core_control::LabAction::ManageSessions,
        ),
    )
    .await
    .expect("membership recheck must not wait behind Lab deletion")
    .expect("resource-first Session authorization");
    session_mutation
        .commit()
        .await
        .expect("release Session mutation");

    timeout(Duration::from_secs(5), deletion)
        .await
        .expect("Lab deletion completes without deadlock")
        .expect("Lab deletion task")
        .expect("Lab deletion");
    let lab_exists = sqlx::query_scalar!(
        "SELECT EXISTS(SELECT 1 FROM labs WHERE id = $1) AS \"exists!\"",
        seed.lab_id,
    )
    .fetch_one(store.pool())
    .await
    .expect("check deleted Lab");
    assert!(!lab_exists);
}

#[tokio::test]
async fn lab_deletion_enqueues_exact_deduplicated_managed_storage() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let retained_lab_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO labs (id, creator_id, team_id, name, slug, default_branch) \
         VALUES ($1, $2, $3, 'Retained Lab', $4, 'main')",
        retained_lab_id,
        seed.user_id,
        seed.team_id,
        format!("retained-storage-{}", Uuid::new_v4()),
    )
    .execute(store.pool())
    .await
    .expect("seed retained Lab");

    let deleted_artifact_hash = "1".repeat(64);
    let retained_artifact_hash = "2".repeat(64);
    for (lab_id, content_hash, size_bytes) in [
        (seed.lab_id, deleted_artifact_hash.as_str(), 30_i64),
        (retained_lab_id, retained_artifact_hash.as_str(), 7_i64),
    ] {
        sqlx::query!(
            "INSERT INTO managed_artifact_blobs \
                 (id, lab_id, content_hash, size_bytes, ref_count) \
             VALUES ($1, $2, $3, $4, 0)",
            Uuid::new_v4(),
            lab_id,
            content_hash,
            size_bytes,
        )
        .execute(store.pool())
        .await
        .expect("seed managed artifact identity");
    }

    let shared_bundle_hash = "3".repeat(64);
    let distinct_bundle_hash = "4".repeat(64);
    let retained_bundle_hash = "5".repeat(64);
    for (lab_id, revision, content_hash, size_bytes) in [
        (seed.lab_id, "a", shared_bundle_hash.as_str(), 40_i64),
        (seed.lab_id, "b", shared_bundle_hash.as_str(), 40_i64),
        (seed.lab_id, "c", distinct_bundle_hash.as_str(), 50_i64),
        (retained_lab_id, "d", retained_bundle_hash.as_str(), 11_i64),
    ] {
        sqlx::query!(
            "INSERT INTO code_bundles \
                 (id, lab_id, repo_url, commit_sha, storage_key, content_hash, \
                  size_bytes, created_by) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
            Uuid::new_v4(),
            lab_id,
            format!("https://example.test/{lab_id}.git"),
            revision.repeat(40),
            format!("bundle/{lab_id}/{content_hash}"),
            content_hash,
            size_bytes,
            seed.user_id,
        )
        .execute(store.pool())
        .await
        .expect("seed code bundle identity");
    }
    let artifact_upload_blob_key = format!("artifact-uploads/{}/final", Uuid::new_v4());
    let artifact_upload_staging_key = format!("artifact-uploads/{}/staging", Uuid::new_v4());
    sqlx::query!(
        "INSERT INTO artifact_uploads \
             (id, lab_id, expected_content_hash, expected_size_bytes, blob_key, \
              staging_key, status, owner_kind, created_by) \
         VALUES ($1, $2, $3, 13, $4, $5, 'pending', 'user', $6)",
        Uuid::new_v4(),
        seed.lab_id,
        "6".repeat(64),
        &artifact_upload_blob_key,
        &artifact_upload_staging_key,
        seed.user_id,
    )
    .execute(store.pool())
    .await
    .expect("seed artifact upload objects");
    let code_upload_storage_key = format!("code-bundle-uploads/{}/final", Uuid::new_v4());
    let code_upload_staging_key = format!("code-bundle-uploads/{}/staging", Uuid::new_v4());
    sqlx::query!(
        "INSERT INTO code_bundle_uploads \
             (id, lab_id, repo_url, commit_sha, expected_content_hash, \
              expected_size_bytes, storage_key, staging_key, status, created_by) \
         VALUES ($1, $2, 'https://example.test/upload.git', $3, $4, 17, $5, $6, \
                 'pending', $7)",
        Uuid::new_v4(),
        seed.lab_id,
        "6".repeat(40),
        "7".repeat(64),
        &code_upload_storage_key,
        &code_upload_staging_key,
        seed.user_id,
    )
    .execute(store.pool())
    .await
    .expect("seed code bundle upload objects");
    sqlx::query!(
        "UPDATE team_storage_usage SET managed_blob_bytes = 138 WHERE team_id = $1",
        seed.team_id,
    )
    .execute(store.pool())
    .await
    .expect("seed exact team storage aggregate");

    let delete_not_before = "2100-01-01T00:00:00Z"
        .parse::<chrono::DateTime<chrono::Utc>>()
        .expect("fixed deletion eligibility");
    store
        .delete_lab_with_terminal_runs(seed.user_id, seed.lab_id, delete_not_before)
        .await
        .expect("delete Lab and enqueue its physical storage");

    let managed_blob_bytes = sqlx::query_scalar!(
        "SELECT managed_blob_bytes FROM team_storage_usage WHERE team_id = $1",
        seed.team_id,
    )
    .fetch_one(store.pool())
    .await
    .expect("read charged team storage aggregate");
    assert_eq!(managed_blob_bytes, 138);
    let lab_exists = sqlx::query_scalar!(
        "SELECT EXISTS(SELECT 1 FROM labs WHERE id = $1) AS \"exists!\"",
        seed.lab_id,
    )
    .fetch_one(store.pool())
    .await
    .expect("read deleted Lab");
    assert!(!lab_exists);
    let queued = sqlx::query!(
        "SELECT store_role AS \"store_role!\", object_key AS \"object_key!\", \
                accounted_bytes AS \"accounted_bytes!\", not_before AS \"not_before!\" \
         FROM managed_storage_deletions WHERE lab_id = $1 \
         ORDER BY store_role, object_key",
        seed.lab_id,
    )
    .fetch_all(store.pool())
    .await
    .expect("read durable storage deletions");
    assert_eq!(queued.len(), 7);
    assert!(queued
        .iter()
        .all(|deletion| deletion.not_before == delete_not_before));
    let queued_objects = queued
        .iter()
        .map(|deletion| {
            (
                (deletion.store_role.clone(), deletion.object_key.clone()),
                deletion.accounted_bytes,
            )
        })
        .collect::<BTreeMap<_, _>>();
    assert_eq!(
        queued_objects.get(&(
            "managed_artifact".to_string(),
            athena_data_plane::managed_blob_key(&seed.lab_id.to_string(), &deleted_artifact_hash,),
        )),
        Some(&30),
    );
    assert_eq!(
        queued_objects.get(&(
            "code_bundle".to_string(),
            format!("bundle/{}/{shared_bundle_hash}", seed.lab_id),
        )),
        Some(&40),
    );
    assert_eq!(
        queued_objects.get(&(
            "code_bundle".to_string(),
            format!("bundle/{}/{distinct_bundle_hash}", seed.lab_id),
        )),
        Some(&50),
    );
    for (store_role, object_key) in [
        ("managed_artifact", artifact_upload_blob_key.as_str()),
        ("managed_artifact", artifact_upload_staging_key.as_str()),
        ("code_bundle", code_upload_storage_key.as_str()),
        ("code_bundle", code_upload_staging_key.as_str()),
    ] {
        assert_eq!(
            queued_objects.get(&(store_role.to_string(), object_key.to_string())),
            Some(&0),
        );
    }
    assert_eq!(
        queued.iter().map(|row| row.accounted_bytes).sum::<i64>(),
        120
    );
    assert!(
        athena_core_control_service::store::storage_usage::claim_next_managed_storage_deletion_for_lab(
            store.pool(),
            Some(seed.lab_id),
            chrono::Utc::now() + chrono::Duration::minutes(5),
        )
        .await
        .expect("inspect future deletion queue")
        .is_none()
    );

    sqlx::query!(
        "UPDATE managed_storage_deletions SET not_before = now() - interval '1 second' \
         WHERE lab_id = $1",
        seed.lab_id,
    )
    .execute(store.pool())
    .await
    .expect("make deletion queue eligible");
    for _ in 0..queued.len() {
        let claim =
            athena_core_control_service::store::storage_usage::claim_next_managed_storage_deletion_for_lab(
                store.pool(),
                Some(seed.lab_id),
                chrono::Utc::now() + chrono::Duration::minutes(5),
            )
            .await
            .expect("claim storage deletion")
            .expect("eligible storage deletion");
        assert_eq!(claim.lab_id, seed.lab_id);
        assert!(
            athena_core_control_service::store::storage_usage::complete_managed_storage_deletion(
                store.pool(),
                &claim,
            )
            .await
            .expect("complete confirmed storage deletion")
        );
    }
    let managed_blob_bytes = sqlx::query_scalar!(
        "SELECT managed_blob_bytes FROM team_storage_usage WHERE team_id = $1",
        seed.team_id,
    )
    .fetch_one(store.pool())
    .await
    .expect("read released team storage aggregate");
    assert_eq!(managed_blob_bytes, 18);
    let retained_bytes = sqlx::query_scalar!(
        "SELECT \
             (COALESCE((SELECT SUM(size_bytes) FROM managed_artifact_blobs WHERE lab_id = $1), 0) \
             + COALESCE((SELECT SUM(size_bytes) FROM ( \
                 SELECT MAX(size_bytes) AS size_bytes FROM code_bundles \
                 WHERE lab_id = $1 GROUP BY content_hash \
               ) bundles), 0))::bigint AS \"bytes!\"",
        retained_lab_id,
    )
    .fetch_one(store.pool())
    .await
    .expect("read retained physical storage");
    assert_eq!(retained_bytes, managed_blob_bytes);
}

#[tokio::test]
async fn managed_storage_deletion_finalization_rolls_back_on_accounting_underflow() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let content_hash = "6".repeat(64);
    sqlx::query!(
        "INSERT INTO managed_artifact_blobs \
             (id, lab_id, content_hash, size_bytes, ref_count) \
         VALUES ($1, $2, $3, 10, 0)",
        Uuid::new_v4(),
        seed.lab_id,
        &content_hash,
    )
    .execute(store.pool())
    .await
    .expect("seed physical storage");
    sqlx::query!(
        "UPDATE team_storage_usage SET managed_blob_bytes = 5 WHERE team_id = $1",
        seed.team_id,
    )
    .execute(store.pool())
    .await
    .expect("seed invalid aggregate");

    store
        .delete_lab_with_terminal_runs(seed.user_id, seed.lab_id, chrono::Utc::now())
        .await
        .expect("delete Lab while retaining accounted storage");
    let claim =
        athena_core_control_service::store::storage_usage::claim_next_managed_storage_deletion_for_lab(
            store.pool(),
            Some(seed.lab_id),
            chrono::Utc::now() + chrono::Duration::minutes(5),
        )
        .await
        .expect("claim managed storage deletion")
        .expect("queued managed storage deletion");
    assert!(matches!(
        athena_core_control_service::store::storage_usage::complete_managed_storage_deletion(
            store.pool(),
            &claim,
        )
        .await,
        Err(StoreError::Conflict(message)) if message.contains("cannot become negative")
    ));
    let state: (bool, bool, Option<i64>, i64) = athena_core_control_service::query_as_checked!(
        "SELECT \
             EXISTS(SELECT 1 FROM labs WHERE id = $1), \
             EXISTS(SELECT 1 FROM managed_artifact_blobs WHERE lab_id = $1), \
             (SELECT managed_blob_bytes FROM team_storage_usage WHERE team_id = $2), \
             (SELECT COUNT(*)::bigint FROM managed_storage_deletions WHERE lab_id = $1)",
        seed.lab_id,
        seed.team_id,
    )
    .fetch_one(store.pool())
    .await
    .expect("read retained deletion obligation");
    assert_eq!(state, (false, false, Some(5), 1));
}

fn placement_update() -> AttemptPlacementUpdate {
    AttemptPlacementUpdate {
        input_uploads: Default::default(),
        input_sources: Default::default(),
        effective_cache_key: Some("cache-node-a".to_string()),
        node_config: Some(serde_json::json!({})),
        node_inputs: Some(serde_json::json!({})),
        node_environment: Some(serde_json::json!({})),
        placement_backends: vec![athena_core_control::discovery_model::ExecutionBackend::Process],
        queue_timeout_seconds: Some(30),
        priority: Some(5),
        error_message: None,
    }
}

async fn seed_attempt_artifact_inputs(pool: &PgPool, attempt_id: Uuid, ids: Vec<String>) {
    // Fixture for tests that begin after input preparation. The preparation
    // boundary itself is exercised by the artifact-provenance integration test.
    sqlx::query!(
        "UPDATE execution_attempts SET input_artifact_ids = $2 WHERE id = $1",
        attempt_id,
        serde_json::json!(ids)
    )
    .execute(pool)
    .await
    .unwrap();
}

fn dispatch_claim(tag: &str, seed: &Seed) -> AttemptDispatchClaim {
    AttemptDispatchClaim {
        max_concurrent_attempts_per_run: 10_000,
        dispatch_id: format!("dispatch-{tag}"),
        dispatch_token: format!("token-{tag}"),
        claimed_connection_generation: seed.connection_generation,
        connection_owner_id: None,
        workspace_id: None,
        compute_pool_id: seed.compute_pool_id,
        effective_cache_key: Some("cache-node-a".to_string()),
        execution_backend: athena_core_control::discovery_model::ExecutionBackend::Process,
        compute_endpoint_id: Some(seed.compute_endpoint_id),
        compute_endpoint_backend_id: seed.compute_endpoint_backend_id,
        node_config: Some(serde_json::json!({})),
        node_inputs: Some(serde_json::json!({})),
        node_environment: Some(serde_json::json!({})),
        code_bundle_ref: Some(serde_json::Value::Null),
        lease_expires_at: None,
        dispatch_message: None,
        runner_capabilities: athena_core_control::RunnerCapabilities::Process,
    }
}

fn compute_endpoint_callback_identity(
    tag: &str,
    execution_attempt_id: Uuid,
    run_id: Uuid,
    compute_endpoint_id: Uuid,
    compute_endpoint_backend_id: Uuid,
    connection_generation: i64,
) -> AttemptCallbackIdentity {
    AttemptCallbackIdentity {
        dispatch_id: format!("dispatch-{tag}"),
        capability: ActionAttemptCapability::new(format!("token-{tag}"))
            .expect("compute_endpoint callback capability"),
        owner: AttemptCallbackOwner::ComputeEndpoint {
            execution_attempt_id,
            run_id,
            node_id: "node-a".to_string(),
            compute_endpoint_id,
            compute_endpoint_backend_id,
            connection_generation,
        },
    }
}

fn action_callback_identity(
    tag: &str,
    execution_attempt_id: Uuid,
    compute_endpoint_id: Uuid,
    compute_endpoint_backend_id: Uuid,
    _connection_generation: i64,
) -> AttemptCallbackIdentity {
    AttemptCallbackIdentity {
        dispatch_id: format!("dispatch-{tag}"),
        capability: ActionAttemptCapability::new(format!("token-{tag}"))
            .expect("action callback capability"),
        owner: AttemptCallbackOwner::Action {
            execution_attempt_id,
            compute_endpoint_id,
            compute_endpoint_backend_id,
        },
    }
}

/// Drive a fresh running attempt up to `pending_placement`, including the
/// asynchronous policy-consumer boundaries a scheduler observes in production,
/// and return `(run_id, attempt_id)`.
async fn placed_attempt(store: &PgCoreControlStore, seed: &Seed) -> (Uuid, Uuid) {
    placed_attempt_with_output_names(store, seed, Vec::new()).await
}

async fn placed_attempt_with_output_names(
    store: &PgCoreControlStore,
    seed: &Seed,
    output_names: Vec<&str>,
) -> (Uuid, Uuid) {
    let run = create_run(store, seed, {
        let plan = xt::workflow(std::collections::BTreeMap::from([("node-a".into(), {
            let mut node = {
                let mut node = xt::leaf("node-a");
                if let ExecutableNodeKind::Leaf(leaf) = &mut node.kind {
                    leaf.output_names = output_names.into_iter().map(str::to_owned).collect();
                }
                node
            };
            node.plan_node_id = "node-a".into();
            node
        })]));
        plan
    })
    .await;
    let run_id = run.run_id;
    store
        .transition_run_status(
            &request_id("start-run"),
            run_id,
            RunStatus::Created,
            RunStatus::Running,
            None,
        )
        .await
        .expect("start run before placement");
    let attempt_id = create_attempt(store, run_id, "node-a")
        .await
        .execution_attempt_id;
    store
        .mark_attempt_pending_placement(
            &request_id("pending-placement"),
            attempt_id,
            seed.compute_pool_id,
            placement_update(),
        )
        .await
        .expect("mark pending placement");
    drain_run_policy(store, run_id).await;
    (run_id, attempt_id)
}

async fn publish_artifact_ref_output(
    store: &PgCoreControlStore,
    seed: &Seed,
    output_name: &str,
    content_hash: &str,
    tag: &str,
) -> (Uuid, Uuid) {
    let (run_id, attempt_id) =
        placed_attempt_with_output_names(store, seed, vec![output_name]).await;
    let artifact_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO artifacts \
         (id, content_hash, lab_id, run_id, node_id, created_by, name, tags, metadata, \
          source_kind) \
         VALUES ($1, $2, $3, $4, 'node-a', $5, $6, ARRAY[]::varchar[], '{}'::jsonb, \
                 'execution')",
        artifact_id,
        content_hash,
        seed.lab_id,
        run_id,
        seed.user_id,
        format!("{output_name}.bin"),
    )
    .execute(store.pool())
    .await
    .expect("seed reusable artifact output");
    store
        .claim_attempt_dispatch(
            &request_id(&format!("{tag}-claim")),
            attempt_id,
            dispatch_claim(tag, seed),
        )
        .await
        .expect("claim reusable artifact source");
    store
        .commit_attempt_callback(
            |output| output.value.validate("output"),
            &request_id(&format!("{tag}-complete")),
            AttemptCallbackCommit {
                identity: compute_endpoint_callback_identity(
                    tag,
                    attempt_id,
                    run_id,
                    seed.compute_endpoint_id,
                    seed.compute_endpoint_backend_id,
                    seed.connection_generation,
                ),
                kind: RuntimeCallbackKind::BlockComplete,
                completion: Some(BlockCompletion::Outputs {
                    outputs: BTreeMap::from([(
                        output_name.to_string(),
                        LogicalValue::ArtifactRef(ArtifactRef {
                            artifact_id: artifact_id.to_string(),
                            name: None,
                            external_uri: None,
                            content: None,
                        }),
                    )]),
                }),
                failure: None,
            },
        )
        .await
        .expect("publish reusable artifact source");
    let execution_output_id = sqlx::query_scalar!(
        "SELECT id AS \"id!\" FROM execution_outputs \
         WHERE execution_attempt_id = $1 AND output_name = $2 AND deleted_at IS NULL",
        attempt_id,
        output_name,
    )
    .fetch_one(store.pool())
    .await
    .expect("load reusable source output");
    (run_id, execution_output_id)
}

async fn start_run(store: &PgCoreControlStore, run_id: Uuid, tag: &str) {
    store
        .transition_run_status(
            &request_id(tag),
            run_id,
            RunStatus::Created,
            RunStatus::Running,
            None,
        )
        .await
        .expect("start fixture run");
    drain_run_policy(store, run_id).await;
}

async fn consumed_runtime_data_output(
    store: &PgCoreControlStore,
    seed: &Seed,
    parent_attempt_id: Uuid,
    parent_dispatch_tag: &str,
    call_key: &str,
    content_hash: &str,
) -> athena_core_control_service::store::ExecutionOutputProjectionRow {
    use athena_core_control_service::store::artifacts_write::{
        claim_upload_promotion, complete_upload_promotion, ArtifactUploadOwner,
    };

    let action_match = ActionAttemptMatch {
        identity: ActionAttemptIdentity {
            execution_attempt_id: parent_attempt_id,
            compute_endpoint_id: seed.compute_endpoint_id,
            compute_endpoint_backend_id: seed.compute_endpoint_backend_id,

            dispatch_id: format!("dispatch-{parent_dispatch_tag}"),
            capability: ActionAttemptCapability::new(format!("token-{parent_dispatch_tag}"))
                .expect("parent runtime-call capability"),
        },
        accepted_statuses: vec![AttemptStatus::Running],
    };
    let authored_request = serde_json::json!({
        "source": {"kind": "block", "block_key": "blocks/source.py:source"},
        "inputs": {},
    });
    let created = store
        .create_runtime_call(RuntimeCallCreate {
            action_match: action_match.clone(),
            call_key: call_key.to_string(),
            request_hash: athena_core_control::canonical_runtime_call_request_hash(
                &authored_request,
            ),
            source: authored_request["source"].clone(),
            exact_code_ref: serde_json::json!({
                "repo_url": "example.test/store-fixture",
                "commit_sha": TEST_COMMIT_SHA,
            }),
            expected_output_names: vec!["value".to_string()],
            inputs: Vec::new(),
        })
        .await
        .expect("create canonical runtime call");
    let child_node_id = format!("runtime/{}/root", created.call.runtime_call_id);
    let mut child =
        initial_attempt_spec_with_output_names(&child_node_id, vec!["value".to_string()]);
    child.parent_node_id = Some("node-a".to_string());
    child.parent_attempt_id = Some(parent_attempt_id);
    let materialized = store
        .materialize_runtime_call_children(RuntimeCallChildrenMaterialize {
            runtime_call_id: created.call.runtime_call_id,
            expected_version: created.call.version,
            child_root_node_id: child_node_id,
            child_attempts: vec![child],
            admission: athena_core_control_service::store::ExpansionAdmission {
                max_state_bytes: 1_000_000,
            },
        })
        .await
        .expect("materialize canonical runtime child");
    let child_attempt_id = materialized.child_attempts[0].execution_attempt_id;
    store
        .mark_attempt_pending_placement(
            &request_id("adaptive-lineage-child-place"),
            child_attempt_id,
            seed.compute_pool_id,
            placement_update(),
        )
        .await
        .expect("place canonical runtime child");
    drain_run_policy(store, created.call.run_id).await;
    let child_tag = format!("adaptive-lineage-child-{child_attempt_id}");
    store
        .claim_attempt_dispatch(
            &request_id("adaptive-lineage-child-claim"),
            child_attempt_id,
            dispatch_claim(&child_tag, seed),
        )
        .await
        .expect("claim canonical runtime child");

    let upload_id = Uuid::new_v4();
    let upload_owner = ArtifactUploadOwner::Attempt(child_attempt_id);
    reserve_output_preparation(
        store.pool(),
        &athena_core_control_service::store::execution_output_preparations::ExecutionOutputPreparationCreate {
            id: upload_id, execution_attempt_id: child_attempt_id, dispatch_id: format!("dispatch-{child_tag}"), lab_id: seed.lab_id,
            output_name: "value".into(),
            kind: athena_core_control_service::store::execution_output_preparations::ExecutionOutputPreparationKind::Value,
            content_hash: content_hash.to_string(), size_bytes: 128, mime_type: Some("application/json".into()), codec: Some("json".into()),
            source_artifact_id: None,
        },
    ).await.expect("reserve canonical child output upload");
    let promotion =
        claim_upload_promotion(store.pool(), Some(authorization()), upload_id, upload_owner)
            .await
            .expect("claim canonical child output promotion");
    if promotion.promotion_required {
        complete_upload_promotion(
            store.pool(),
            Some(authorization()),
            upload_id,
            upload_owner,
            promotion.claim_id.expect("pending upload promotion claim"),
        )
        .await
        .expect("complete canonical child output upload");
    }
    let child_callback = store
        .commit_attempt_callback(
            |output| output.value.validate("output"),
            &request_id("adaptive-lineage-child-complete"),
            AttemptCallbackCommit {
                identity: action_callback_identity(
                    &child_tag,
                    child_attempt_id,
                    seed.compute_endpoint_id,
                    seed.compute_endpoint_backend_id,
                    seed.connection_generation,
                ),
                kind: RuntimeCallbackKind::BlockComplete,
                completion: Some(BlockCompletion::Outputs {
                    outputs: BTreeMap::from([(
                        "value".to_string(),
                        LogicalValue::BlobRef(BlobRef {
                            blob_id: upload_id.to_string(),
                            content_digest: content_hash.to_string(),
                            size_bytes: 128,
                            media_type: Some("application/json".into()),
                            codec: Some("json".into()),
                        }),
                    )]),
                }),
                failure: None,
            },
        )
        .await
        .expect("publish canonical runtime child output");
    let output = child_callback
        .outputs
        .first()
        .expect("canonical child execution output")
        .clone();
    let execution_output_id = output.execution_output_id;
    let reconciled = store
        .reconcile_runtime_call(RuntimeCallReconcile {
            runtime_call_id: created.call.runtime_call_id,
            expected_version: materialized.call.version,
            new_state: RuntimeCallState::Succeeded,
            child_root_node_id: None,
            outputs: BTreeMap::from([("value".to_string(), execution_output_id)]),
            error_kind: None,
            error_message: None,
        })
        .await
        .expect("reconcile canonical runtime output");
    assert_eq!(
        reconciled.call.as_ref().map(|call| call.state),
        Some(RuntimeCallState::Succeeded)
    );
    store
        .consume_runtime_call(RuntimeCallActionRequest {
            action_match,
            call_key: call_key.to_string(),
        })
        .await
        .expect("consume canonical runtime output");
    output
}

async fn running_claimed_attempt_with_output_names(
    store: &PgCoreControlStore,
    seed: &Seed,
    dispatch_tag: &str,
    output_names: Vec<&str>,
) -> (Uuid, Uuid) {
    let (run_id, attempt_id) = placed_attempt_with_output_names(store, seed, output_names).await;
    store
        .claim_attempt_dispatch(
            &request_id(&format!("{dispatch_tag}-claim")),
            attempt_id,
            dispatch_claim(dispatch_tag, seed),
        )
        .await
        .expect("claim running fixture attempt");
    store
        .transition_attempt_status(
            &request_id(&format!("{dispatch_tag}-running")),
            run_id,
            "node-a",
            1,
            AttemptStatus::Dispatched,
            AttemptStatus::Running,
            empty_status_update(),
        )
        .await
        .expect("start running fixture attempt");
    (run_id, attempt_id)
}

async fn managed_blob_state(
    pool: &sqlx::PgPool,
    lab_id: Uuid,
    content_hash: &str,
) -> Option<(i32, bool)> {
    athena_core_control_service::query_as_checked!(
        (i32, Option<chrono::DateTime<chrono::Utc>>),
        "SELECT ref_count, gc_pending_at FROM managed_artifact_blobs \
         WHERE lab_id = $1 AND content_hash = $2",
        lab_id,
        content_hash
    )
    .fetch_optional(pool)
    .await
    .expect("managed blob state")
    .map(|(ref_count, gc_pending_at)| (ref_count, gc_pending_at.is_some()))
}

async fn activate_action_attempt(
    store: &PgCoreControlStore,
    seed: &Seed,
    run_id: Uuid,
    node_id: &str,
    tag: &str,
    input_artifact_ids: Vec<String>,
) -> ActionAttemptMatch {
    let attempt = create_attempt(store, run_id, node_id).await;
    store
        .mark_attempt_pending_placement(
            &request_id(&format!("{tag}-placement")),
            attempt.execution_attempt_id,
            seed.compute_pool_id,
            placement_update(),
        )
        .await
        .expect("place action attempt");
    drain_run_policy(store, run_id).await;
    let claim = dispatch_claim(tag, seed);
    seed_attempt_artifact_inputs(
        store.pool(),
        attempt.execution_attempt_id,
        input_artifact_ids,
    )
    .await;
    store
        .claim_attempt_dispatch(
            &request_id(&format!("{tag}-claim")),
            attempt.execution_attempt_id,
            claim,
        )
        .await
        .expect("claim action attempt");
    store
        .transition_attempt_status(
            &request_id(&format!("{tag}-running")),
            run_id,
            node_id,
            attempt.attempt_number,
            AttemptStatus::Dispatched,
            AttemptStatus::Running,
            empty_status_update(),
        )
        .await
        .expect("start action attempt");
    ActionAttemptMatch {
        identity: ActionAttemptIdentity {
            execution_attempt_id: attempt.execution_attempt_id,
            compute_endpoint_id: seed.compute_endpoint_id,
            compute_endpoint_backend_id: seed.compute_endpoint_backend_id,

            dispatch_id: format!("dispatch-{tag}"),
            capability: ActionAttemptCapability::new(format!("token-{tag}"))
                .expect("action capability"),
        },
        accepted_statuses: vec![AttemptStatus::Running],
    }
}

// ---------------------------------------------------------------------------
// Runtime-call ownership at the canonical Run lifecycle boundary.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn run_terminalization_closes_calls_and_rejects_unfinished_success() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;

    let (failed_run_id, failed_parent_attempt_id) = placed_attempt(&store, &seed).await;
    store
        .claim_attempt_dispatch(
            &request_id("runtime-call-terminal-parent-claim"),
            failed_parent_attempt_id,
            dispatch_claim("runtime-call-terminal-parent", &seed),
        )
        .await
        .expect("claim parent before direct Run failure");
    store
        .transition_attempt_status(
            &request_id("runtime-call-terminal-parent-running"),
            failed_run_id,
            "node-a",
            1,
            AttemptStatus::Dispatched,
            AttemptStatus::Running,
            empty_status_update(),
        )
        .await
        .expect("start parent before direct Run failure");
    let failed_call_id = Uuid::new_v4();
    sqlx::query!(
        r#"
        INSERT INTO runtime_calls (
            id, parent_execution_attempt_id, run_id, call_key, request_hash, state,
            source, exact_code_ref, expected_output_names
        )
        VALUES (
            $1, $2, (SELECT run_id FROM execution_attempts WHERE id = $2), 'terminal:failure', $3, 'pending',
            '{"kind":"block","block_key":"blocks/child.py:child"}'::jsonb,
            '{"repo_url":"example.test/store-fixture","commit_sha":"abc123"}'::jsonb,
            '[]'::jsonb
        )
        "#,
        failed_call_id,
        failed_parent_attempt_id,
        "f".repeat(64),
    )
    .execute(store.pool())
    .await
    .expect("seed pending runtime call");
    let child_node_id = format!("runtime/{failed_call_id}/root");
    let mut child = initial_attempt_spec(&child_node_id);
    child.parent_node_id = Some("node-a".to_string());
    child.parent_attempt_id = Some(failed_parent_attempt_id);
    let materialized = store
        .materialize_runtime_call_children(RuntimeCallChildrenMaterialize {
            runtime_call_id: failed_call_id,
            expected_version: 1,
            child_root_node_id: child_node_id.clone(),
            child_attempts: vec![child],
            admission: athena_core_control_service::store::ExpansionAdmission {
                max_state_bytes: 1_000_000,
            },
        })
        .await
        .expect("materialize child before direct Run failure");
    let child_attempt_id = materialized.child_attempts[0].execution_attempt_id;
    store
        .mark_attempt_pending_placement(
            &request_id("runtime-call-terminal-child-placement"),
            child_attempt_id,
            seed.compute_pool_id,
            placement_update(),
        )
        .await
        .expect("place child before direct Run failure");
    drain_run_policy(&store, failed_run_id).await;
    store
        .claim_attempt_dispatch(
            &request_id("runtime-call-terminal-child-claim"),
            child_attempt_id,
            dispatch_claim("runtime-call-terminal-child", &seed),
        )
        .await
        .expect("claim child before direct Run failure");
    store
        .transition_attempt_status(
            &request_id("runtime-call-terminal-child-running"),
            failed_run_id,
            &child_node_id,
            1,
            AttemptStatus::Dispatched,
            AttemptStatus::Running,
            empty_status_update(),
        )
        .await
        .expect("start child before direct Run failure");

    store
        .transition_run_status(
            &request_id("runtime-call-direct-failure"),
            failed_run_id,
            RunStatus::Running,
            RunStatus::Failed,
            Some(run_failure("fixture failure")),
        )
        .await
        .expect("fail Run through the canonical lifecycle path");
    let failed_call = sqlx::query!(
        "SELECT state, error_kind FROM runtime_calls WHERE id = $1",
        failed_call_id,
    )
    .fetch_one(store.pool())
    .await
    .expect("inspect call closed by Run failure");
    assert_eq!(failed_call.state, "killed");
    assert_eq!(
        failed_call.error_kind.as_deref(),
        Some("parent_run_terminated")
    );
    let unfinished_attempts = sqlx::query!(
        r#"
        SELECT id, status, kill_requested_at
        FROM execution_attempts
        WHERE id = ANY($1)
        ORDER BY id
        "#,
        &[failed_parent_attempt_id, child_attempt_id],
    )
    .fetch_all(store.pool())
    .await
    .expect("inspect attempts closed by Run failure");
    assert_eq!(unfinished_attempts.len(), 2);
    assert!(unfinished_attempts
        .iter()
        .all(|attempt| attempt.status == "killing" && attempt.kill_requested_at.is_some()));
    let mut action_tx = store
        .pool()
        .begin()
        .await
        .expect("begin stale action probe");
    let stale_action =
        athena_core_control_service::store::action_fence::lock_current_action_attempt_tx(
            &mut action_tx,
            &ActionAttemptMatch {
                identity: ActionAttemptIdentity {
                    execution_attempt_id: failed_parent_attempt_id,
                    compute_endpoint_id: seed.compute_endpoint_id,
                    compute_endpoint_backend_id: seed.compute_endpoint_backend_id,

                    dispatch_id: "dispatch-runtime-call-terminal-parent".to_string(),
                    capability: ActionAttemptCapability::new("token-runtime-call-terminal-parent")
                        .expect("stale action capability"),
                },
                accepted_statuses: vec![AttemptStatus::Killing],
            },
        )
        .await
        .expect("probe stale terminal-Run action");
    assert!(stale_action.is_none());
    action_tx
        .rollback()
        .await
        .expect("rollback stale action probe");
    let observed_at = chrono::Utc::now();
    expire_attempt_ownership(store.pool(), failed_parent_attempt_id, observed_at).await;
    expire_attempt_ownership(store.pool(), child_attempt_id, observed_at).await;
    let swept = store
        .sweep_attempt_deadlines(
            &request_id("runtime-call-terminal-failure-sweep"),
            seed.lab_id,
            observed_at,
            30,
        )
        .await
        .expect("drain backend attempts after terminal Run failure");
    assert_eq!(swept.unconfirmed_cancellation_count, 2);
    assert!(swept.notifications.is_empty());
    assert_eq!(
        db_attempt_status(store.pool(), failed_parent_attempt_id).await,
        "failed"
    );
    assert_eq!(
        db_attempt_status(store.pool(), child_attempt_id).await,
        "failed"
    );

    let (success_run_id, success_parent_attempt_id) = placed_attempt(&store, &seed).await;
    let unfinished_call_id = Uuid::new_v4();
    sqlx::query!(
        r#"
        INSERT INTO runtime_calls (
            id, parent_execution_attempt_id, run_id, call_key, request_hash, state,
            source, exact_code_ref, expected_output_names
        )
        VALUES (
            $1, $2, (SELECT run_id FROM execution_attempts WHERE id = $2), 'terminal:unfinished', $3, 'running',
            '{"kind":"block","block_key":"blocks/child.py:child"}'::jsonb,
            '{"repo_url":"example.test/store-fixture","commit_sha":"abc123"}'::jsonb,
            '[]'::jsonb
        )
        "#,
        unfinished_call_id,
        success_parent_attempt_id,
        "e".repeat(64),
    )
    .execute(store.pool())
    .await
    .expect("seed unfinished runtime call");

    let success = store
        .transition_run_status(
            &request_id("runtime-call-invalid-success"),
            success_run_id,
            RunStatus::Running,
            RunStatus::Succeeded,
            None,
        )
        .await;
    assert!(matches!(
        success,
        Err(StoreError::Conflict(message))
            if message == "Run cannot succeed with unfinished runtime calls"
    ));
    assert_eq!(
        store
            .get_run_status(success_run_id)
            .await
            .expect("Run remains live after rejected success"),
        RunStatus::Running
    );
    let unfinished = sqlx::query!(
        "SELECT state FROM runtime_calls WHERE id = $1",
        unfinished_call_id,
    )
    .fetch_one(store.pool())
    .await
    .expect("inspect unfinished call after rejected success");
    assert_eq!(unfinished.state, "running");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pending_placement_deferral_rotates_only_eligible_still_pending_attempts() {
    let Some(store) = connect_store().await else {
        return;
    };
    let pool = store.pool().clone();
    let seed = seed(&pool).await;
    let run = create_run(
        &store,
        &seed,
        xt::workflow(std::collections::BTreeMap::from([
            ("node-a".into(), xt::leaf("node-a")),
            ("node-b".into(), xt::leaf("node-b")),
            ("node-c".into(), xt::leaf("node-c")),
            ("node-d".into(), xt::leaf("node-d")),
            ("node-e".into(), xt::leaf("node-e")),
        ])),
    )
    .await;
    store
        .transition_run_status(
            &request_id("placement-fairness-start"),
            run.run_id,
            RunStatus::Created,
            RunStatus::Running,
            None,
        )
        .await
        .expect("start fairness fixture run");
    let mut attempt_ids = BTreeMap::new();
    for node_id in ["node-a", "node-b", "node-c", "node-d", "node-e"] {
        let attempt_id = create_attempt(&store, run.run_id, node_id)
            .await
            .execution_attempt_id;
        let mut update = placement_update();
        if node_id == "node-d" {
            update.priority = Some(6);
        }
        if node_id == "node-e" {
            update.placement_backends =
                vec![athena_core_control::discovery_model::ExecutionBackend::Kubernetes];
        }
        store
            .mark_attempt_pending_placement(
                &request_id("placement-fairness"),
                attempt_id,
                seed.compute_pool_id,
                update,
            )
            .await
            .expect("place fairness fixture");
        attempt_ids.insert(node_id, attempt_id);
    }
    drain_run_policy(&store, run.run_id).await;

    let base = chrono::Utc::now() - chrono::Duration::minutes(10);
    for (offset, node_id) in [
        (0, "node-a"),
        (1, "node-b"),
        (2, "node-c"),
        (0, "node-d"),
        (0, "node-e"),
    ] {
        let queued_at = base + chrono::Duration::seconds(offset);
        sqlx::query!(
            "UPDATE execution_attempts \
             SET enqueued_at = $2, last_observed_at = $2 \
             WHERE id = $1",
            attempt_ids[node_id],
            queued_at
        )
        .execute(&pool)
        .await
        .expect("set deterministic placement order");
    }

    let process_node_ids = store
        .list_pending_placement_attempts(seed.compute_pool_id, None, &[], Some("process"), &[])
        .await
        .expect("list process candidates")
        .into_iter()
        .map(|attempt| attempt.node_id)
        .collect::<Vec<_>>();
    assert_eq!(process_node_ids, ["node-a", "node-b", "node-c", "node-d"]);
    let kubernetes_node_ids = store
        .list_pending_placement_attempts(seed.compute_pool_id, None, &[], Some("kubernetes"), &[])
        .await
        .expect("list kubernetes candidates")
        .into_iter()
        .map(|attempt| attempt.node_id)
        .collect::<Vec<_>>();
    assert_eq!(kubernetes_node_ids, ["node-e"]);

    store
        .defer_pending_placement_attempts(&[attempt_ids["node-a"], attempt_ids["node-b"]])
        .await
        .expect("defer inspected process candidates");
    let first_deferral = store
        .get_attempt(attempt_ids["node-a"])
        .await
        .expect("read first deferred attempt")
        .last_observed_at
        .expect("deferred attempt has database observation time");
    assert_eq!(
        store
            .get_attempt(attempt_ids["node-b"])
            .await
            .expect("read batch-deferred attempt")
            .last_observed_at,
        Some(first_deferral),
        "one database statement gives the deferred batch one cursor time"
    );
    let rotated_node_ids = store
        .list_pending_placement_attempts(seed.compute_pool_id, None, &[], Some("process"), &[])
        .await
        .expect("list rotated process candidates")
        .into_iter()
        .map(|attempt| attempt.node_id)
        .collect::<Vec<_>>();
    assert_eq!(
        rotated_node_ids,
        ["node-c", "node-a", "node-b", "node-d"],
        "deferral rotates within one priority without allowing lower-priority work to overtake"
    );

    let mut blocking_tx = pool.begin().await.expect("begin deferral ordering fixture");
    sqlx::query!(
        "SELECT id FROM execution_attempts WHERE id = $1 FOR UPDATE",
        attempt_ids["node-a"]
    )
    .fetch_one(&mut *blocking_tx)
    .await
    .expect("lock pending attempt before stale deferral");
    let stale_application_name = format!("placement-stale-deferral-{}", Uuid::new_v4().simple());
    let stale_store = PgCoreControlStore::new(connect_named_pool(&stale_application_name).await);
    let stale_attempt_id = attempt_ids["node-a"];
    let stale_deferral = tokio::spawn(async move {
        stale_store
            .defer_pending_placement_attempts(&[stale_attempt_id])
            .await
    });
    wait_for_database_lock(&pool, &stale_application_name).await;
    let newer_database_observation: chrono::DateTime<chrono::Utc> = sqlx::query_scalar!(
        "UPDATE execution_attempts \
         SET last_observed_at = statement_timestamp() \
         WHERE id = $1 \
         RETURNING last_observed_at AS \"last_observed_at!\"",
        attempt_ids["node-a"]
    )
    .fetch_one(&mut *blocking_tx)
    .await
    .expect("advance cursor while stale statement waits");
    blocking_tx
        .commit()
        .await
        .expect("release stale deferral lock");
    stale_deferral
        .await
        .expect("stale deferral task joins")
        .expect("stale deferral completes");
    assert_eq!(
        store
            .get_attempt(attempt_ids["node-a"])
            .await
            .expect("read database-ordered deferral")
            .last_observed_at,
        Some(newer_database_observation),
        "a statement that began before the lock holder's update must not move the cursor backwards"
    );

    store
        .claim_attempt_dispatch(
            &request_id("placement-fairness-claim"),
            attempt_ids["node-b"],
            dispatch_claim("placement-fairness", &seed),
        )
        .await
        .expect("claim one inspected attempt");
    let claimed_observed_at = store
        .get_attempt(attempt_ids["node-b"])
        .await
        .expect("read claimed attempt")
        .last_observed_at;
    store
        .defer_pending_placement_attempts(&[attempt_ids["node-b"], attempt_ids["node-c"]])
        .await
        .expect("defer across a concurrent claim");
    let claimed = store
        .get_attempt(attempt_ids["node-b"])
        .await
        .expect("read status-guarded attempt");
    assert_eq!(claimed.status, AttemptStatus::Dispatched);
    assert_eq!(
        claimed.last_observed_at, claimed_observed_at,
        "a delayed deferral must not mutate an attempt claimed by another poll"
    );
}

async fn db_attempt_status(pool: &PgPool, attempt_id: Uuid) -> String {
    sqlx::query_scalar!(
        "SELECT status FROM execution_attempts WHERE id = $1",
        attempt_id
    )
    .fetch_one(pool)
    .await
    .expect("read attempt status")
}

/// Read `(dispatch_id, dispatch_token, claimed_connection_generation)` for an attempt.
async fn db_dispatch_identity(
    pool: &PgPool,
    attempt_id: Uuid,
) -> (Option<String>, Option<String>, Option<i64>) {
    let row = sqlx::query!(
        "SELECT dispatch_id, dispatch_token, claimed_connection_generation \
         FROM execution_attempts WHERE id = $1",
        attempt_id
    )
    .fetch_one(pool)
    .await
    .expect("read dispatch identity");
    (
        row.dispatch_id,
        row.dispatch_token,
        row.claimed_connection_generation,
    )
}

async fn expire_attempt_ownership(
    pool: &PgPool,
    attempt_id: Uuid,
    observed_at: chrono::DateTime<chrono::Utc>,
) {
    let expired_at = observed_at - chrono::Duration::seconds(120);
    sqlx::query!(
        "UPDATE execution_attempts \
         SET lease_expires_at = $2, last_observed_at = $2, runner_reconnect_grace_s = 60 \
         WHERE id = $1",
        attempt_id,
        expired_at
    )
    .execute(pool)
    .await
    .expect("expire attempt ownership");
}

#[tokio::test]
async fn prepared_run_creation_is_atomic_and_enforces_active_run_admission() {
    let Some(store) = connect_store().await else {
        return;
    };
    let pool = store.pool().clone();
    let seed = seed(&pool).await;

    let mut incomplete = prepared_run(&seed, default_plan());
    incomplete.initial_attempts.clear();
    let error = store
        .create_prepared_run(&request_id("atomic-incomplete"), incomplete)
        .await
        .expect_err("prepared run owns its complete initial ledger");
    assert!(matches!(error, StoreError::Validation(_)));

    let mut invalid = prepared_run(&seed, default_plan());
    let mut invalid_attempt = invalid.initial_attempts[0].clone();
    invalid_attempt.status = AttemptStatus::Running;
    invalid.initial_attempts = vec![invalid_attempt];
    let error = store
        .create_prepared_run(&request_id("atomic-invalid"), invalid)
        .await
        .expect_err("invalid initial attempt rolls back the run");
    assert!(matches!(error, StoreError::Validation(_)));
    let run_count: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*)::bigint AS \"value!\" FROM runs WHERE runs.lab_id = $1",
        seed.lab_id
    )
    .fetch_one(&pool)
    .await
    .expect("count rolled-back runs");
    assert_eq!(run_count, 0);
    let usage_before_create: i64 = sqlx::query_scalar!(
        "SELECT COALESCE(usage.managed_blob_bytes, 0) AS \"value!\" \
         FROM labs lab \
         LEFT JOIN team_storage_usage usage ON usage.team_id = lab.team_id \
         WHERE lab.id = $1",
        seed.lab_id
    )
    .fetch_one(&pool)
    .await
    .expect("read storage usage after rejected creates");
    assert_eq!(usage_before_create, 0);

    let mut first = prepared_run(&seed, default_plan());
    first.admission.max_concurrent_runs_for_team = 1;
    let first_replay = first.clone();
    let first_request_id = request_id("atomic-valid");
    let created = store
        .create_prepared_run(&first_request_id, first)
        .await
        .expect("atomic prepared run");
    let persisted: i64 = sqlx::query_scalar!(
        "SELECT COUNT(attempt.id)::bigint AS \"value!\" \
         FROM runs run \
         LEFT JOIN execution_attempts attempt ON attempt.run_id = run.id \
         WHERE run.id = $1",
        created.run_id
    )
    .fetch_one(&pool)
    .await
    .expect("atomic run projection");
    assert_eq!(persisted, 1);
    let usage_after_create: i64 = sqlx::query_scalar!(
        "SELECT usage.managed_blob_bytes \
         FROM team_storage_usage usage \
         JOIN labs lab ON lab.team_id = usage.team_id \
         WHERE lab.id = $1",
        seed.lab_id
    )
    .fetch_one(&pool)
    .await
    .expect("read storage usage after run create");
    assert_eq!(usage_after_create, 0);

    let replayed = store
        .create_prepared_run(&first_request_id, first_replay)
        .await
        .expect("replay prepared run create");
    assert!(replayed.idempotent_replay);
    assert_eq!(replayed.run_id, created.run_id);
    let usage_after_replay: i64 = sqlx::query_scalar!(
        "SELECT usage.managed_blob_bytes \
         FROM team_storage_usage usage \
         JOIN labs lab ON lab.team_id = usage.team_id \
         WHERE lab.id = $1",
        seed.lab_id
    )
    .fetch_one(&pool)
    .await
    .expect("read storage usage after replay");
    assert_eq!(usage_after_replay, 0);

    let other_user = Uuid::new_v4();
    test_support::seed_user_with_personal_team(
        &pool,
        other_user,
        format!("run-quota-{other_user}@example.test"),
    )
    .await;
    sqlx::query!(
        "INSERT INTO team_members (id, team_id, user_id, role) \
         VALUES ($1, $2, $3, 'member')",
        Uuid::new_v4(),
        seed.team_id,
        other_user
    )
    .execute(&pool)
    .await
    .expect("insert second run creator membership");
    let second_lab_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO labs (id, creator_id, team_id, name, slug, description, default_branch) \
         VALUES ($1, $2, $3, 'Run quota second lab', $4, NULL, 'main')",
        second_lab_id,
        other_user,
        seed.team_id,
        format!("run-quota-second-{second_lab_id}")
    )
    .execute(&pool)
    .await
    .expect("insert second lab in quota team");
    sqlx::query!(
        "INSERT INTO lab_members (id, lab_id, user_id, role) \
         VALUES ($1, $2, $3, 'editor')",
        Uuid::new_v4(),
        second_lab_id,
        other_user,
    )
    .execute(&pool)
    .await
    .expect("insert second lab editor membership");
    let mut second = prepared_run(&seed, default_plan());
    second.lab_id = second_lab_id;
    second.launch_source = published_ref_launch_source();
    second.root_selection_fence = None;
    replace_prepared_test_plan(&mut second, default_plan());
    second.launch_session_id = None;
    second.launch_transcript_id = None;
    second.principal_user_id = other_user;
    second.admission.max_concurrent_runs_for_team = 1;
    let error = store
        .create_prepared_run(&request_id("quota-rejected"), second)
        .await
        .expect_err("active-run quota");
    assert!(
        matches!(
            &error,
            StoreError::Forbidden(message)
                if message == "Concurrent run quota exceeded: maximum 1 active runs"
        ),
        "unexpected run admission error: {error:?}"
    );
    let usage_after_rejection: i64 = sqlx::query_scalar!(
        "SELECT usage.managed_blob_bytes \
         FROM team_storage_usage usage \
         JOIN labs lab ON lab.team_id = usage.team_id \
         WHERE lab.id = $1",
        seed.lab_id
    )
    .fetch_one(&pool)
    .await
    .expect("read storage usage after quota rejection");
    assert_eq!(usage_after_rejection, 0);
}

async fn observed_pause(
    store: &PgCoreControlStore,
    run_id: Uuid,
    input: Option<serde_json::Value>,
) -> ReviewDecision<String> {
    let snapshot = store.get_run_api_snapshot(run_id).await.unwrap();
    ReviewDecision {
        expected: snapshot.pause_review_id.unwrap().to_string(),
        input,
    }
}

#[tokio::test]
async fn authorized_run_transition_commits_one_audit_and_replays_without_duplication() {
    let Some(store) = connect_store().await else {
        return;
    };
    let pool = store.pool().clone();
    let seed = seed(&pool).await;
    let created = store
        .create_prepared_run(
            &request_id("authorized-transition-create"),
            prepared_run(&seed, default_plan()),
        )
        .await
        .expect("create running run");
    let key = request_id("authorized-transition");
    let outcome = store
        .transition_authorized_run_status(
            seed.user_id,
            &key,
            created.run_id,
            RunStatus::Created,
            RunStatus::Running,
            "run.start",
        )
        .await
        .expect("start with transactional authority");
    assert!(!outcome.idempotent_replay);
    let changed = store
        .transition_authorized_run_status(
            seed.user_id,
            &key,
            created.run_id,
            RunStatus::Created,
            RunStatus::Paused,
            "run.pause",
        )
        .await
        .expect_err("same principal and key reject changed semantics");
    assert_eq!(
        changed.conflict_kind(),
        Some(StoreConflictKind::IdempotencyConflict)
    );
    let foreign_principal = Uuid::new_v4();
    let foreign = store
        .transition_authorized_run_status(
            foreign_principal,
            &key,
            created.run_id,
            RunStatus::Created,
            RunStatus::Running,
            "run.start",
        )
        .await
        .expect_err("foreign principal cannot replay another user's receipt");
    assert_eq!(
        foreign.conflict_kind(),
        Some(StoreConflictKind::IdempotencyConflict)
    );
    sqlx::query!(
        "DELETE FROM lab_members WHERE lab_id = $1 AND user_id = $2",
        seed.lab_id,
        seed.user_id,
    )
    .execute(&pool)
    .await
    .expect("revoke membership after committed command");
    let replay = store
        .transition_authorized_run_status(
            seed.user_id,
            &key,
            created.run_id,
            RunStatus::Created,
            RunStatus::Running,
            "run.start",
        )
        .await
        .expect("exact replay precedes current membership");
    assert!(replay.idempotent_replay);
    let audit_count = sqlx::query_scalar!(
        "SELECT COUNT(*)::bigint AS \"value!\" FROM audit_logs \
         WHERE action = 'run.start' AND resource_id = $1",
        created.run_id.to_string(),
    )
    .fetch_one(&pool)
    .await
    .expect("count transition audits");
    assert_eq!(audit_count, 1);
}

#[tokio::test]
async fn prepared_run_storage_admission_is_atomic_and_replay_is_authoritative() {
    let Some(store) = connect_store().await else {
        return;
    };
    let pool = store.pool().clone();
    let seed = seed(&pool).await;

    // Repeated upload sessions for one physical code-bundle identity reserve
    // its bytes once in the canonical projection.
    let code_bundle_hash = "a".repeat(64);
    for (status, suffix) in [("pending", "first"), ("promoting", "second")] {
        let (promotion_claim_id, promotion_claim_expires_at) = if status == "promoting" {
            (
                Some(Uuid::new_v4()),
                Some(chrono::Utc::now() + chrono::Duration::minutes(5)),
            )
        } else {
            (None, None)
        };
        sqlx::query!(
            "INSERT INTO code_bundle_uploads \
                 (id, lab_id, repo_url, commit_sha, expected_content_hash, \
                  expected_size_bytes, storage_key, status, created_by, \
                  promotion_claim_id, promotion_claim_expires_at) \
             VALUES ($1, $2, $3, $4, $5, 60, $6, $7, $8, $9, $10)",
            Uuid::new_v4(),
            seed.lab_id,
            format!("https://example.test/{suffix}.git"),
            format!("commit-{suffix}"),
            &code_bundle_hash,
            format!("code-bundles/{suffix}"),
            status,
            seed.user_id,
            promotion_claim_id,
            promotion_claim_expires_at
        )
        .execute(&pool)
        .await
        .expect("seed duplicate code-bundle reservation");
    }

    // An in-flight cleanup claim still owns its distinct physical object, so
    // `abandoning` remains part of the active reservation projection.
    let abandoning_hash = "c".repeat(64);
    sqlx::query!(
        "INSERT INTO code_bundle_uploads \
             (id, lab_id, repo_url, commit_sha, expected_content_hash, \
              expected_size_bytes, storage_key, status, created_by, \
              promotion_claim_id, promotion_claim_expires_at) \
         VALUES ($1, $2, 'https://example.test/abandoning.git', \
                 'commit-abandoning', $3, 40, $4, 'abandoning', $5, $6, $7)",
        Uuid::new_v4(),
        seed.lab_id,
        &abandoning_hash,
        "code-bundles/abandoning",
        seed.user_id,
        Uuid::new_v4(),
        chrono::Utc::now() + chrono::Duration::minutes(5)
    )
    .execute(&pool)
    .await
    .expect("seed abandoning code-bundle reservation");

    let mut accepted = prepared_run(&seed, default_plan());
    accepted.admission.storage_policy = StorageAdmissionPolicy::hard_cap(100).unwrap();
    let mut replay = accepted.clone();
    // A replay must return the committed result even when the caller's newly
    // resolved quota is now below the current projection.
    replay.admission.storage_policy = StorageAdmissionPolicy::hard_cap(0).unwrap();
    let accepted_request_id = request_id("storage-admission-accepted");
    let created = store
        .create_prepared_run(&accepted_request_id, accepted)
        .await
        .expect("duplicate reservations fit at their deduplicated size");

    let artifact_hash = "b".repeat(64);
    sqlx::query!(
        "INSERT INTO artifact_uploads \
             (id, lab_id, expected_content_hash, expected_size_bytes, blob_key, \
              status, owner_kind, created_by) \
         VALUES ($1, $2, $3, 50, $4, 'pending', 'user', $5)",
        Uuid::new_v4(),
        seed.lab_id,
        artifact_hash,
        format!("artifacts/{}", Uuid::new_v4()),
        seed.user_id
    )
    .execute(&pool)
    .await
    .expect("seed additional artifact reservation");

    let replayed = store
        .create_prepared_run(&accepted_request_id, replay)
        .await
        .expect("prepared-run replay bypasses current storage admission");
    assert!(replayed.idempotent_replay);
    assert_eq!(replayed.run_id, created.run_id);

    let rejected_request_id = request_id("storage-admission-rejected");
    let mut rejected = prepared_run(&seed, default_plan());
    rejected.admission.storage_policy = StorageAdmissionPolicy::hard_cap(149).unwrap();
    let error = store
        .create_prepared_run(&rejected_request_id, rejected)
        .await
        .expect_err("canonical 150-byte reservation projection exceeds quota by one byte");
    assert!(matches!(
        error,
        StoreError::Forbidden(message)
            if message
                == "Delete old runs to free space or ask the deployment admin to raise the storage quota."
    ));

    let experiment_count: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*)::bigint AS \"value!\" FROM experiments WHERE lab_id = $1",
        seed.lab_id
    )
    .fetch_one(&pool)
    .await
    .expect("count experiments after storage rejection");
    let run_count: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*)::bigint AS \"value!\" FROM runs WHERE runs.lab_id = $1",
        seed.lab_id
    )
    .fetch_one(&pool)
    .await
    .expect("count runs after storage rejection");
    let rejected_idempotency_count: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*)::bigint AS \"value!\" FROM core_control_idempotency_keys \
         WHERE request_id = $1 AND command_kind = 'create_prepared_run'",
        &rejected_request_id
    )
    .fetch_one(&pool)
    .await
    .expect("count rejected prepared-run idempotency rows");
    let usage_after_replay_and_rejection: i64 = sqlx::query_scalar!(
        "SELECT managed_blob_bytes FROM team_storage_usage WHERE team_id = $1",
        seed.team_id
    )
    .fetch_one(&pool)
    .await
    .expect("read usage after replay and storage rejection");

    assert_eq!(experiment_count, 1);
    assert_eq!(run_count, 1);
    assert_eq!(rejected_idempotency_count, 0);
    assert_eq!(usage_after_replay_and_rejection, 0);

    let mut metered = prepared_run(&seed, default_plan());
    metered.admission.storage_policy = StorageAdmissionPolicy::metered_overage(0).unwrap();
    let metered = store
        .create_prepared_run(&request_id("storage-admission-metered"), metered)
        .await
        .expect("metered storage policy permits the exact projection to exceed its limit");
    assert!(!metered.idempotent_replay);
}

#[tokio::test]
async fn event_retry_replays_one_durable_event() {
    let Some(store) = connect_store().await else {
        return;
    };
    let pool = store.pool().clone();
    let seed = seed(&pool).await;
    let run = create_run(&store, &seed, default_plan()).await;
    let run_id = run.run_id;
    let request_id = request_id("event-retry");
    let event = EventAppend {
        run_id,
        execution_attempt_id: None,
        event_type: "log".to_string(),
        event_name: Some("worker-ready".to_string()),
        node_id: Some("node-a".to_string()),
        payload: serde_json::json!({
            "level": "info",
            "message": "worker ready",
            "source": "store-pg",
        }),
    };

    let first = store
        .append_event(&request_id, event.clone())
        .await
        .expect("append event");
    let retry = store
        .append_event(&request_id, event)
        .await
        .expect("replay event");
    let event_count: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*)::bigint AS \"value!\" FROM events WHERE run_id = $1",
        run_id
    )
    .fetch_one(&pool)
    .await
    .expect("count event retry rows");

    let EventAppendOutcome {
        event: first_event,
        idempotent_replay: first_replay,
    } = first;
    let EventAppendOutcome {
        event: retry_event,
        idempotent_replay: retry_replay,
    } = retry;
    assert!(!first_replay);
    assert!(retry_replay);
    assert_eq!(retry_event.id, first_event.id);
    assert_eq!(event_count, 1);
}

#[tokio::test]
async fn request_run_kill_response_loss_replays_persisted_result_once() {
    let Some(store) = connect_store().await else {
        return;
    };
    let pool = store.pool().clone();
    let seed = seed(&pool).await;
    let (run_id, attempt_id) = placed_attempt(&store, &seed).await;
    let mut claim = dispatch_claim("run-kill-response-loss", &seed);
    claim.workspace_id = Some(seed.workspace_id);
    store
        .claim_attempt_dispatch(
            &request_id("run-kill-response-loss-claim"),
            attempt_id,
            claim,
        )
        .await
        .expect("claim response-loss run-kill attempt");

    let event_count_before: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*)::bigint AS \"value!\" FROM events WHERE run_id = $1",
        run_id
    )
    .fetch_one(&pool)
    .await
    .expect("count events before run kill");
    let kill_request_id = request_id("run-kill-response-loss");
    let first = store
        .request_run_kill(&kill_request_id, run_id)
        .await
        .expect("commit run kill before losing its response");
    assert!(!first.idempotent_replay);
    assert!(matches!(
        first.notification.as_ref(),
        Some(RunLiveNotification::Status { run })
            if run.run_id == run_id && run.status == RunStatus::Killing
    ));
    assert_eq!(first.status, RunStatus::Killing);
    assert_eq!(first.local_attempt_count, 0);
    assert_eq!(first.unstarted_attempt_count, 0);
    assert_eq!(first.backend_attempt_count, 1);
    let persisted_result = (
        first.status,
        first.local_attempt_count,
        first.unstarted_attempt_count,
        first.backend_attempt_count,
    );
    let attempt_after_first = store
        .get_attempt(attempt_id)
        .await
        .expect("read attempt after first run kill");
    assert_eq!(attempt_after_first.status, AttemptStatus::Killing);
    let event_count_after_first: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*)::bigint AS \"value!\" FROM events WHERE run_id = $1",
        run_id
    )
    .fetch_one(&pool)
    .await
    .expect("count effects after first run kill");
    assert_eq!(event_count_after_first, event_count_before + 1);
    let command_scope = run_id.to_string();
    let ledger_after_first = sqlx::query!(
        r#"
        SELECT run_id AS "run_id!", result
        FROM core_control_idempotency_keys
        WHERE request_id = $1
          AND command_kind = 'request_run_kill'
          AND command_scope = $2
        FOR UPDATE
        "#,
        &kill_request_id,
        &command_scope,
    )
    .fetch_one(&pool)
    .await
    .expect("read first durable run-kill outcome");
    assert_eq!(ledger_after_first.run_id, run_id);
    assert_eq!(
        ledger_after_first.result,
        serde_json::json!({"status":"killing","local_attempt_count":0,"unstarted_attempt_count":0,"backend_attempt_count":1})
    );
    drop(first);

    let replay = store
        .request_run_kill(&kill_request_id, run_id)
        .await
        .expect("replay run kill after losing the first response");
    assert!(replay.idempotent_replay);
    assert!(replay.notification.is_none());
    assert_eq!(
        (
            replay.status,
            replay.local_attempt_count,
            replay.unstarted_attempt_count,
            replay.backend_attempt_count,
        ),
        persisted_result
    );
    let attempt_after_replay = store
        .get_attempt(attempt_id)
        .await
        .expect("read attempt after run-kill replay");
    assert_eq!(attempt_after_replay, attempt_after_first);
    let event_count_after_replay: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*)::bigint AS \"value!\" FROM events WHERE run_id = $1",
        run_id
    )
    .fetch_one(&pool)
    .await
    .expect("count effects after run-kill replay");
    assert_eq!(event_count_after_replay, event_count_after_first);
    let ledger_after_replay = sqlx::query!(
        r#"
        SELECT run_id AS "run_id!", result
        FROM core_control_idempotency_keys
        WHERE request_id = $1
          AND command_kind = 'request_run_kill'
          AND command_scope = $2
        FOR UPDATE
        "#,
        &kill_request_id,
        &command_scope,
    )
    .fetch_one(&pool)
    .await
    .expect("read replayed durable run-kill outcome");
    assert_eq!(ledger_after_replay.run_id, run_id);
    assert_eq!(ledger_after_replay.result, ledger_after_first.result);
}

#[tokio::test]
async fn request_run_kill_interrupts_exact_controller_agent_work_without_closing_agents() {
    let Some(store) = connect_store().await else {
        return;
    };
    let pool = store.pool().clone();
    let seed = seed(&pool).await;
    let run_id = create_run(&store, &seed, default_plan()).await.run_id;
    let controller_node_id = "controller-node";

    sqlx::query!(
        "UPDATE session_transcripts \
         SET controller_run_id = $2, controller_node_id = $3, status = 'processing' \
         WHERE id = $1",
        seed.transcript_id,
        run_id,
        controller_node_id,
    )
    .execute(&pool)
    .await
    .expect("mark active controller Agent");
    let active_directive_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO session_directives \
             (id, transcript_id, kind, status, payload, created_at, started_at) \
         VALUES ($1, $2, 'user_message', 'processing', '{}'::jsonb, now(), now())",
        active_directive_id,
        seed.transcript_id,
    )
    .execute(&pool)
    .await
    .expect("seed active controller Agent work");

    let queued_transcript_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO session_transcripts \
             (id, session_id, user_id, controller_run_id, controller_node_id, ordinal, \
              starter_preview, status, pending_directive_count, model_route_id) \
         VALUES ($1, $2, $3, $4, $5, 2, 'queued controller work', 'idle', 0, $6)",
        queued_transcript_id,
        seed.session_id,
        seed.user_id,
        run_id,
        controller_node_id,
        seed.model_route_id,
    )
    .execute(&pool)
    .await
    .expect("seed queued controller Agent");
    let queued_directive_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO session_directives \
             (id, transcript_id, kind, status, payload, created_at) \
         VALUES ($1, $2, 'user_message', 'pending', '{}'::jsonb, now())",
        queued_directive_id,
        queued_transcript_id,
    )
    .execute(&pool)
    .await
    .expect("seed queued controller Agent work");

    let idle_transcript_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO session_transcripts \
             (id, session_id, user_id, controller_run_id, controller_node_id, ordinal, \
              starter_preview, status, pending_directive_count, model_route_id) \
         VALUES ($1, $2, $3, $4, $5, 3, 'idle controller Agent', 'idle', 0, $6)",
        idle_transcript_id,
        seed.session_id,
        seed.user_id,
        run_id,
        controller_node_id,
        seed.model_route_id,
    )
    .execute(&pool)
    .await
    .expect("seed idle controller Agent");

    let unrelated_run_id = Uuid::new_v4();
    let unrelated_transcript_id = Uuid::new_v4();
    let unrelated_directive_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO session_transcripts \
             (id, session_id, user_id, controller_run_id, controller_node_id, ordinal, \
              starter_preview, status, pending_directive_count, model_route_id) \
         VALUES ($1, $2, $3, $4, 'other-controller', 4, \
                 'other controller Agent', 'processing', 0, $5)",
        unrelated_transcript_id,
        seed.session_id,
        seed.user_id,
        unrelated_run_id,
        seed.model_route_id,
    )
    .execute(&pool)
    .await
    .expect("seed unrelated controller Agent");
    sqlx::query!(
        "INSERT INTO session_directives \
             (id, transcript_id, kind, status, payload, created_at, started_at) \
         VALUES ($1, $2, 'user_message', 'processing', '{}'::jsonb, now(), now())",
        unrelated_directive_id,
        unrelated_transcript_id,
    )
    .execute(&pool)
    .await
    .expect("seed unrelated controller work");

    let kill_request_id = request_id("run-kill-controller-agents");
    store
        .request_run_kill(&kill_request_id, run_id)
        .await
        .expect("kill Run and interrupt its controller Agents");

    let active = athena_core_control_service::query_as_checked!(
        (String, bool, i64),
        "SELECT source.status, transcript.ended_at IS NULL, \
                (SELECT COUNT(*) FROM session_directives interrupt \
                 WHERE interrupt.transcript_id = transcript.id \
                   AND interrupt.kind = 'interrupt') \
         FROM session_directives source \
         JOIN session_transcripts transcript ON transcript.id = source.transcript_id \
         WHERE source.id = $1",
        active_directive_id,
    )
    .fetch_one(&pool)
    .await
    .expect("inspect active controller Agent after Run kill");
    assert_eq!(active, ("processing".to_string(), true, 1));

    let queued = athena_core_control_service::query_as_checked!(
        (String, bool, i64),
        "SELECT queued.status, transcript.ended_at IS NULL, \
                (SELECT COUNT(*) FROM session_directives interrupt \
                 WHERE interrupt.transcript_id = transcript.id \
                   AND interrupt.kind = 'interrupt') \
         FROM session_directives queued \
         JOIN session_transcripts transcript ON transcript.id = queued.transcript_id \
         WHERE queued.id = $1",
        queued_directive_id,
    )
    .fetch_one(&pool)
    .await
    .expect("inspect queued controller Agent after Run kill");
    assert_eq!(queued, ("interrupted".to_string(), true, 1));

    let idle = athena_core_control_service::query_as_checked!(
        (bool, i64),
        "SELECT transcript.ended_at IS NULL, \
                (SELECT COUNT(*) FROM session_directives directive \
                 WHERE directive.transcript_id = transcript.id) \
         FROM session_transcripts transcript WHERE transcript.id = $1",
        idle_transcript_id,
    )
    .fetch_one(&pool)
    .await
    .expect("inspect idle controller Agent after Run kill");
    assert_eq!(idle, (true, 0));

    let unrelated = athena_core_control_service::query_as_checked!(
        (String, i64),
        "SELECT source.status, \
                (SELECT COUNT(*) FROM session_directives interrupt \
                 WHERE interrupt.transcript_id = source.transcript_id \
                   AND interrupt.kind = 'interrupt') \
         FROM session_directives source WHERE source.id = $1",
        unrelated_directive_id,
    )
    .fetch_one(&pool)
    .await
    .expect("inspect unrelated controller Agent after Run kill");
    assert_eq!(unrelated, ("processing".to_string(), 0));

    let interrupt_reason: Option<String> = sqlx::query_scalar!(
        "SELECT payload ->> 'reason' FROM session_directives \
         WHERE transcript_id = $1 AND kind = 'interrupt'",
        seed.transcript_id,
    )
    .fetch_one(&pool)
    .await
    .expect("read Run-kill interrupt reason");
    assert_eq!(interrupt_reason.as_deref(), Some("Run kill requested"));

    let later_directive_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO session_directives \
             (id, transcript_id, kind, status, payload, created_at) \
         VALUES ($1, $2, 'user_message', 'pending', '{}'::jsonb, now())",
        later_directive_id,
        idle_transcript_id,
    )
    .execute(&pool)
    .await
    .expect("admit fresh controller Agent work after Run kill");

    let replay = store
        .request_run_kill(&kill_request_id, run_id)
        .await
        .expect("replay Run kill");
    assert!(replay.idempotent_replay);
    let interrupt_count: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*) AS \"value!\" FROM session_directives \
         WHERE transcript_id = ANY($1) AND kind = 'interrupt'",
        &[seed.transcript_id, queued_transcript_id][..],
    )
    .fetch_one(&pool)
    .await
    .expect("count exact Run-kill interrupts after replay");
    assert_eq!(interrupt_count, 2);
    let later_status: String = sqlx::query_scalar!(
        "SELECT status FROM session_directives WHERE id = $1",
        later_directive_id,
    )
    .fetch_one(&pool)
    .await
    .expect("inspect work admitted after the Run-kill boundary");
    assert_eq!(later_status, "pending");
}

#[tokio::test]
async fn release_held_nodes_response_loss_replay_binds_normalized_node_set() {
    use sha2::{Digest, Sha256};

    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let run_id = create_run(&store, &seed, default_plan()).await.run_id;
    sqlx::query!(
        "UPDATE runs SET held_nodes = $2 WHERE id = $1",
        run_id,
        serde_json::json!({
            "node-a": {"reason": "test"},
            "node-b": {"reason": "test"},
            "node-c": {"reason": "test"},
        }),
    )
    .execute(store.pool())
    .await
    .expect("seed held-node release fixture");

    let key = request_id("release-held-nodes-digest");
    let first = store
        .release_held_nodes(
            &key,
            run_id,
            vec![
                " node-b ".to_string(),
                "node-a".to_string(),
                "node-b".to_string(),
            ],
            Some(seed.user_id),
            "ui".to_string(),
            None,
        )
        .await
        .expect("release normalized held-node set");
    assert!(!first.idempotent_replay);
    assert_eq!(first.released_node_ids, vec!["node-a", "node-b"]);
    assert_eq!(
        first.held_nodes,
        Some(serde_json::json!({"node-c": {"reason": "test"}}))
    );
    let first_released_node_ids = first.released_node_ids.clone();
    let first_held_nodes = first.held_nodes.clone();
    drop(first);

    let intervening = store
        .release_held_nodes(
            &request_id("release-held-nodes-intervening"),
            run_id,
            vec!["node-c".to_string()],
            Some(seed.user_id),
            "ui".to_string(),
            None,
        )
        .await
        .expect("release the remaining node before replaying the first command");
    assert_eq!(intervening.held_nodes, None);

    let replay = store
        .release_held_nodes(
            &key,
            run_id,
            vec!["node-a".to_string(), "node-b".to_string()],
            None,
            "agent".to_string(),
            None,
        )
        .await
        .expect("replay after the original held-node response is lost");
    assert!(replay.idempotent_replay);
    assert_eq!(replay.released_node_ids, first_released_node_ids);
    assert_eq!(replay.held_nodes, first_held_nodes);

    assert!(matches!(
        store
            .release_held_nodes(
                &key,
                run_id,
                vec!["node-c".to_string()],
                Some(seed.user_id),
                "ui".to_string(),
                None,
            )
            .await,
        Err(StoreError::Conflict(message))
            if message.contains("different normalized node set")
    ));
    let held_nodes = sqlx::query_scalar!("SELECT held_nodes FROM runs WHERE id = $1", run_id,)
        .fetch_one(store.pool())
        .await
        .expect("read held nodes after conflicting replay");
    assert_eq!(held_nodes, None);
    let release_events = sqlx::query_scalar!(
        "SELECT COUNT(*)::bigint AS \"count!\" FROM events \
         WHERE run_id = $1 AND event_type = 'nodes_released'",
        run_id,
    )
    .fetch_one(store.pool())
    .await
    .expect("count held-node release events");
    assert_eq!(release_events, 2);

    let ledger = sqlx::query!(
        "SELECT request_digest, result FROM core_control_idempotency_keys \
         WHERE request_id = $1 AND command_kind = 'release_held_nodes' \
           AND command_scope = $2",
        &key,
        run_id.to_string(),
    )
    .fetch_one(store.pool())
    .await
    .expect("read held-node release ledger");
    let canonical_ids = serde_json::to_string(&vec!["node-a", "node-b"])
        .expect("serialize canonical held-node IDs");
    let expected_digest = format!("{:x}", Sha256::digest(canonical_ids.as_bytes()));
    assert_eq!(
        ledger.request_digest.as_deref(),
        Some(expected_digest.as_str())
    );
    assert_eq!(
        ledger.result,
        serde_json::json!({
            "released_node_ids": ["node-a", "node-b"],
            "held_nodes": {"node-c": {"reason": "test"}},
        })
    );
}

#[tokio::test]
async fn concurrent_release_held_nodes_same_key_converges_after_run_fence() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let run_id = create_run(&store, &seed, default_plan()).await.run_id;
    sqlx::query!(
        "UPDATE runs SET held_nodes = $2 WHERE id = $1",
        run_id,
        serde_json::json!({
            "node-a": {"reason": "test"},
            "node-b": {"reason": "test"},
        }),
    )
    .execute(store.pool())
    .await
    .expect("seed concurrent held-node release fixture");

    // Hold the run fence while both requests start. An implementation that
    // reads the absent ledger before taking this fence lets both requests
    // proceed with stale replay knowledge after the blocker commits.
    let mut blocker = store.pool().begin().await.expect("begin run blocker");
    let _held_nodes = sqlx::query_scalar!(
        r#"
        SELECT held_nodes
        FROM runs
        WHERE id = $1
        FOR UPDATE
        "#,
        run_id,
    )
    .fetch_one(&mut *blocker)
    .await
    .expect("lock run before concurrent release");

    let key = request_id("release-held-nodes-concurrent");
    let left = store.release_held_nodes(
        &key,
        run_id,
        vec!["node-b".to_string(), "node-a".to_string()],
        Some(seed.user_id),
        "ui".to_string(),
        None,
    );
    let right = store.release_held_nodes(
        &key,
        run_id,
        vec![" node-a ".to_string(), "node-b".to_string()],
        None,
        "agent".to_string(),
        None,
    );
    let release_blocker = async move {
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        blocker.commit().await.expect("release run blocker");
    };
    let (left, right, ()) = tokio::join!(left, right, release_blocker);
    let left = left.expect("left concurrent release");
    let right = right.expect("right concurrent release");

    assert_eq!(
        usize::from(left.idempotent_replay) + usize::from(right.idempotent_replay),
        1
    );
    assert_eq!(left.released_node_ids, vec!["node-a", "node-b"]);
    assert_eq!(right.released_node_ids, left.released_node_ids);
    assert_eq!(left.held_nodes, None);
    assert_eq!(right.held_nodes, None);

    let release_events = sqlx::query_scalar!(
        "SELECT COUNT(*)::bigint AS \"count!\" FROM events \
         WHERE run_id = $1 AND event_type = 'nodes_released'",
        run_id,
    )
    .fetch_one(store.pool())
    .await
    .expect("count concurrent held-node release events");
    assert_eq!(release_events, 1);
    let ledger = sqlx::query!(
        "SELECT request_digest, result FROM core_control_idempotency_keys \
         WHERE request_id = $1 AND command_kind = 'release_held_nodes' \
           AND command_scope = $2",
        &key,
        run_id.to_string(),
    )
    .fetch_one(store.pool())
    .await
    .expect("read concurrent held-node release ledger");
    assert_eq!(
        ledger.result,
        serde_json::json!({
            "released_node_ids": ["node-a", "node-b"],
            "held_nodes": null,
        })
    );
    assert!(ledger.request_digest.is_some());
}

#[tokio::test]
async fn run_api_snapshots_are_compact_ordered_versioned_and_bounded() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let first = create_run(&store, &seed, default_plan()).await;
    let second = create_run(&store, &seed, default_plan()).await;
    let first_id = first.run_id;
    let second_id = second.run_id;

    let initial = store
        .get_run_api_snapshots(&[second_id, first_id])
        .await
        .expect("read ordered Run API snapshots");
    assert_eq!(
        initial.iter().map(|run| run.run_id).collect::<Vec<_>>(),
        vec![second_id, first_id]
    );
    assert_eq!(initial[1].lab_id, seed.lab_id);
    assert_eq!(initial[1].workflow_key, "store-pg:workflow");
    assert_eq!(
        initial[1].launch_source,
        published_attachment_launch_source(&seed)
    );
    assert_eq!(initial[1].status, RunStatus::Created);
    assert!(!initial[1].is_terminal);
    assert!(initial[1].failure.is_none());
    assert!(initial[1].created_at <= chrono::Utc::now());
    assert!(initial[1].started_at.is_none());
    assert!(initial[1].completed_at.is_none());
    assert!(initial[1].capabilities.can_start);
    let created_version = initial[1].resource_version;

    start_run(&store, first_id, "run-api-snapshot-start").await;
    let started = store
        .get_run_api_snapshot(first_id)
        .await
        .expect("read started Run API snapshot");
    assert_eq!(started.status, RunStatus::Running);
    assert!(started.started_at.is_some());
    assert!(started.capabilities.can_pause);
    assert!(started.capabilities.can_kill);
    assert!(started.resource_version > created_version);

    sqlx::query!(
        "UPDATE runs SET held_nodes = $2 WHERE id = $1",
        first_id,
        serde_json::json!({
            "z-node": {"reason": "test"},
            "a-node": {"reason": "test"},
        }),
    )
    .execute(store.pool())
    .await
    .expect("seed held nodes");
    store
        .append_event(
            &request_id("run-api-snapshot-held"),
            EventAppend {
                run_id: first_id,
                execution_attempt_id: None,
                event_type: "nodes_held".to_string(),
                event_name: Some("nodes_held".to_string()),
                node_id: None,
                payload: serde_json::json!({
                    "node_ids": ["z-node", "a-node"],
                    "gate_id": Uuid::new_v4().to_string(),
                    "gate_firing_id": Uuid::new_v4().to_string(),
                    "gate_name": "snapshot-fixture",
                }),
            },
        )
        .await
        .expect("record held-node state version");
    let held = store
        .get_run_api_snapshot(first_id)
        .await
        .expect("read held Run API snapshot");
    assert_eq!(held.held_node_ids, vec!["a-node", "z-node"]);
    assert!(held.resource_version > started.resource_version);

    store
        .fail_active_run(
            &request_id("run-api-snapshot-failure"),
            first_id,
            run_failure("candidate evaluation failed"),
        )
        .await
        .expect("fail snapshot fixture");
    let failed = store
        .get_run_api_snapshot(first_id)
        .await
        .expect("read failed Run API snapshot");
    assert_eq!(failed.status, RunStatus::Failed);
    assert!(failed.is_terminal);
    assert!(failed.held_node_ids.is_empty());
    assert!(failed.completed_at.is_some());
    assert_eq!(
        failed
            .failure
            .as_ref()
            .map(|failure| (failure.code.as_str(), failure.message.as_str(),)),
        Some(("run_failed", "candidate evaluation failed"))
    );
    assert!(!failed.capabilities.can_start);
    assert!(!failed.capabilities.can_pause);
    assert!(!failed.capabilities.can_resume);
    assert!(!failed.capabilities.can_kill);
    assert!(failed.resource_version > held.resource_version);

    let oversized = (0..=1_000).map(|_| Uuid::new_v4()).collect::<Vec<_>>();
    assert!(matches!(
        store.get_run_api_snapshots(&oversized).await,
        Err(StoreError::LimitExceeded {
            resource: "Run snapshot IDs",
            scope: "one read",
            limit: 1_000,
        })
    ));
    assert!(matches!(
        store.get_run_api_snapshots(&[second_id, second_id]).await,
        Err(StoreError::Validation(message))
            if message == "Run snapshot IDs must be unique"
    ));
    assert!(matches!(
        store.get_run_api_snapshot(Uuid::new_v4()).await,
        Err(StoreError::NotFound { entity: "Run", .. })
    ));
}

#[tokio::test]
async fn run_api_result_uses_terminal_root_outputs_in_interface_order() {
    use athena_core_control_service::store::artifacts_write::{
        claim_upload_promotion, complete_upload_promotion, reserve_upload_session,
        ArtifactUploadOwner, UploadSessionCreate,
    };

    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let workflow_spec = WorkflowSpec {
        interface: WorkflowInterface {
            inputs: vec![],
            outputs: vec!["z_artifact".to_string(), "a_data".to_string()],
        },
        ir: adaptive_ir(
            vec![],
            vec![
                adaptive_named(
                    "a_data",
                    adaptive_literal(LogicalValue::Integer("7".into())),
                ),
                adaptive_named("z_artifact", adaptive_literal(LogicalValue::Null)),
            ],
        ),
    };
    let mut plan = xt::workflow(BTreeMap::new());
    plan.workflow_spec = workflow_spec;
    let run = create_run(&store, &seed, plan).await;
    let run_id = run.run_id;

    let data_hash = "d".repeat(64);
    let upload_id = Uuid::new_v4();
    let upload_owner = ArtifactUploadOwner::Run(run_id);
    reserve_upload_session(
        store.pool(),
        Some(authorization()),
        &UploadSessionCreate {
            upload_id,
            lab_id: seed.lab_id,
            content_hash: data_hash.clone(),
            size_bytes: 17,
            mime_type: Some("application/json".to_string()),
            owner: upload_owner,
        },
        StorageAdmissionPolicy::hard_cap(i64::MAX).unwrap(),
    )
    .await
    .expect("reserve Run result upload");
    let promotion =
        claim_upload_promotion(store.pool(), Some(authorization()), upload_id, upload_owner)
            .await
            .expect("claim Run result upload promotion");
    complete_upload_promotion(
        store.pool(),
        Some(authorization()),
        upload_id,
        upload_owner,
        promotion.claim_id.expect("Run result promotion claim"),
    )
    .await
    .expect("complete Run result upload promotion");
    let data_output = store
        .create_execution_output(
            &request_id("run-api-data-output"),
            ExecutionOutputCreate {
                owner: ExecutionOutputOwner::Run,
                lab_id: seed.lab_id,
                run_id,
                node_id: RUN_OUTPUT_NODE_ID.to_string(),
                output_name: "a_data".to_string(),
                resolution_origin: "executed".to_string(),
                effective_cache_key: None,
                output_generation_id: Uuid::new_v4(),

                name: Some("score.json".to_string()),
                tags: Vec::new(),
                metadata: serde_json::json!({}),

                source_execution_output_id: None,
                code_sha: None,
                value: LogicalValue::BlobRef(BlobRef {
                    blob_id: format!("sha256:{}", data_hash.clone()),
                    content_digest: data_hash.clone(),
                    size_bytes: 17,
                    media_type: Some("application/json".to_string()),
                    codec: Some("json".to_string()),
                }),
                blob_sources: BTreeMap::from([(
                    "".into(),
                    ManagedExecutionOutputSource::Upload { upload_id },
                )]),
            },
        )
        .await
        .expect("create data Run output");

    let source_artifact_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO artifacts \
             (id, content_hash, lab_id, created_by, name, tags, metadata, \
              source_kind, external_uri) \
         VALUES ($1, $2, $3, $4, 'winner-model', \
                 ARRAY[]::varchar[], '{}'::jsonb, 'external_file', \
                 's3://models/winner.bin')",
        source_artifact_id,
        "a".repeat(64),
        seed.lab_id,
        seed.user_id,
    )
    .execute(store.pool())
    .await
    .expect("seed artifact Run output");
    let artifact_output = store
        .create_execution_output(
            &request_id("run-api-artifact-output"),
            ExecutionOutputCreate {
                owner: ExecutionOutputOwner::Run,
                lab_id: seed.lab_id,
                run_id,
                node_id: RUN_OUTPUT_NODE_ID.to_string(),
                output_name: "z_artifact".to_string(),
                resolution_origin: "executed".to_string(),
                effective_cache_key: None,
                output_generation_id: Uuid::new_v4(),

                name: Some("winner-model".to_string()),
                tags: Vec::new(),
                metadata: serde_json::json!({}),

                source_execution_output_id: None,
                code_sha: None,
                value: LogicalValue::ArtifactRef(ArtifactRef {
                    artifact_id: source_artifact_id.to_string(),
                    name: None,
                    external_uri: None,
                    content: None,
                }),
                blob_sources: BTreeMap::new(),
            },
        )
        .await
        .expect("create artifact Run output");

    start_run(&store, run_id, "run-api-result-start").await;
    store
        .transition_run_status(
            &request_id("run-api-result-succeed"),
            run_id,
            RunStatus::Running,
            RunStatus::Succeeded,
            None,
        )
        .await
        .expect("complete result fixture");
    let result = store
        .get_run_api_outputs(
            run_id,
            RunOutputSelection::Page {
                offset: 0,
                limit: 128,
            },
        )
        .await
        .expect("read terminal Run result");
    let RunApiOutputPageRow::Outputs {
        run_id: result_run_id,
        outputs,
        next_offset,
    } = result
    else {
        panic!("succeeded Run must project outputs");
    };
    assert_eq!(result_run_id, run_id);
    assert_eq!(next_offset, None);
    assert_eq!(
        outputs
            .iter()
            .map(|output| output.name.as_str())
            .collect::<Vec<_>>(),
        vec!["z_artifact", "a_data"]
    );
    match &outputs[0].value {
        LogicalValue::ArtifactRef(artifact) => {
            let occurrence_id = artifact_output
                .output
                .references
                .iter()
                .find_map(|reference| reference.artifact_id)
                .expect("artifact output owns a current-Run occurrence");
            assert_eq!(
                outputs[0].execution_output_id,
                artifact_output.output.execution_output_id
            );
            assert_eq!(artifact.artifact_id, occurrence_id.to_string());
            assert_eq!(occurrence_id, source_artifact_id);
            assert_eq!(artifact.name.as_deref(), Some("winner-model"));
            assert_eq!(
                artifact.external_uri.as_deref(),
                Some("s3://models/winner.bin")
            );
        }
        other => panic!("expected artifact output, got {other:?}"),
    }
    match &outputs[1].value {
        LogicalValue::BlobRef(data) => {
            assert_eq!(
                outputs[1].execution_output_id,
                data_output.output.execution_output_id
            );
            assert_eq!(data.codec.as_deref(), Some("json"));
            assert_eq!(data.content_digest, data_hash);
            assert_eq!(data.size_bytes, 17);
            assert_eq!(data.media_type.as_deref(), Some("application/json"));
        }
        other => panic!("expected data output, got {other:?}"),
    }

    for (offset, name) in ["z_artifact", "a_data"].into_iter().enumerate() {
        let RunApiOutputPageRow::Outputs {
            outputs: page,
            next_offset,
            ..
        } = store
            .get_run_api_outputs(run_id, RunOutputSelection::Page { offset, limit: 1 })
            .await
            .unwrap()
        else {
            panic!("expected page");
        };
        assert_eq!(page.len(), 1);
        assert_eq!(page[0].name, name);
        assert_eq!(next_offset, (offset == 0).then_some(1));
    }

    sqlx::query!(
        "UPDATE execution_outputs \
         SET deleted_at = now(), deleted_reason = 'test_deleted' \
         WHERE id = $1",
        data_output.output.execution_output_id,
    )
    .execute(store.pool())
    .await
    .expect("tombstone one root output");
    let RunApiOutputPageRow::Outputs {
        outputs: selected, ..
    } = store
        .get_run_api_outputs(run_id, RunOutputSelection::Name("z_artifact".into()))
        .await
        .unwrap()
    else {
        panic!("expected selected output");
    };
    assert_eq!(
        selected.len(),
        1,
        "selection must not read an unavailable sibling"
    );
    assert_eq!(selected[0].name, "z_artifact");

    assert!(matches!(
        store.get_run_api_outputs(run_id, RunOutputSelection::Page { offset: 0, limit: 128 }).await,
        Err(StoreError::Conflict(message))
            if message.contains("workflow output 'a_data' is unavailable")
    ));

    let failed = create_run(&store, &seed, default_plan()).await;
    start_run(&store, failed.run_id, "run-api-result-failure-start").await;
    store
        .fail_active_run(
            &request_id("run-api-result-failure"),
            failed.run_id,
            Failure::outcome_unknown(
                FailureKind::Unavailable,
                "evaluation_provider_unavailable",
                "evaluation crashed",
            )
            .retryable(true),
        )
        .await
        .expect("fail result fixture");
    assert_eq!(
        store
            .get_run_api_outputs(
                failed.run_id,
                RunOutputSelection::Page {
                    offset: 0,
                    limit: 128
                }
            )
            .await
            .expect("read terminal failure result"),
        RunApiOutputPageRow::TerminalError {
            run_id: failed.run_id,
            status: RunStatus::Failed,
            failure: Failure::outcome_unknown(
                FailureKind::Unavailable,
                "evaluation_provider_unavailable",
                "evaluation crashed",
            )
            .retryable(true),
        }
    );
}

#[tokio::test]
async fn run_api_metric_returns_the_latest_finite_numeric_value() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let run = create_run(&store, &seed, default_plan()).await;
    let run_id = run.run_id;
    let execution_attempt_id = sqlx::query_scalar!(
        r#"SELECT id AS "id!" FROM execution_attempts WHERE run_id = $1 LIMIT 1"#,
        run_id,
    )
    .fetch_one(store.pool())
    .await
    .expect("read metric fixture attempt");

    assert_eq!(
        store
            .get_run_api_metric(run_id, "reward")
            .await
            .expect("read absent metric")
            .value,
        None
    );
    let first = store
        .append_event(
            &request_id("run-api-metric-first"),
            EventAppend {
                run_id,
                execution_attempt_id: Some(execution_attempt_id),
                event_type: "metric".to_string(),
                event_name: Some("reward".to_string()),
                node_id: Some("node-a".to_string()),
                payload: serde_json::json!({"value": 0.0}),
            },
        )
        .await
        .expect("append zero reward");
    let second = store
        .append_event(
            &request_id("run-api-metric-second"),
            EventAppend {
                run_id,
                execution_attempt_id: Some(execution_attempt_id),
                event_type: "metric".to_string(),
                event_name: Some("reward".to_string()),
                node_id: Some("node-a".to_string()),
                payload: serde_json::json!({"value": 0.875}),
            },
        )
        .await
        .expect("append latest reward");
    let metric = store
        .get_run_api_metric(run_id, "reward")
        .await
        .expect("read latest reward");
    assert_eq!(metric.run_id, run_id);
    assert_eq!(metric.metric_name, "reward");
    assert_eq!(metric.event_id, Some(second.event.id as u64));
    assert_eq!(metric.value, Some(0.875));
    assert!(second.event.id > first.event.id);

    sqlx::query!(
        "UPDATE events \
         SET payload = '{\"value\":\"not-a-number\"}'::jsonb \
         WHERE id = $1",
        second.event.id,
    )
    .execute(store.pool())
    .await
    .expect("seed invalid latest metric");
    assert!(matches!(
        store.get_run_api_metric(run_id, "reward").await,
        Err(StoreError::Conflict(message))
            if message.contains("non-finite or non-numeric latest value")
    ));
    assert!(matches!(
        store.get_run_api_metric(run_id, " reward").await,
        Err(StoreError::Validation(_))
    ));
    assert!(matches!(
        store.get_run_api_metric(Uuid::new_v4(), "reward").await,
        Err(StoreError::NotFound { entity: "Run", .. })
    ));
}

#[tokio::test]
async fn public_launch_same_digest_replays_and_preflights_before_source_resolution() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let key = format!("launch:replay:{}", Uuid::new_v4());
    let digest = "1".repeat(64);
    let artifact_id =
        seed_external_launch_artifact(store.pool(), &seed, None, None, "human-replay").await;
    let command = prepared_public_launch(
        &seed,
        &key,
        &digest,
        None,
        vec![artifact_launch_input("/dataset", artifact_id)],
    );

    let created = store
        .create_prepared_run(&request_id("public-launch-created"), command.clone())
        .await
        .expect("create public launch");
    assert!(!created.idempotent_replay);

    let recovered = store
        .preflight_prepared_run_launch(launch_identity(&seed, &key, &digest, None))
        .await
        .expect("preflight public launch")
        .expect("existing public launch");
    assert_eq!(recovered.run_id, created.run_id);

    let replay = store
        .create_prepared_run(&request_id("public-launch-replay"), command)
        .await
        .expect("replay public launch");
    assert!(replay.idempotent_replay);
    assert_eq!(replay.run_id, created.run_id);

    let ledger = sqlx::query!(
        r#"
        SELECT command_scope,
               request_digest,
               run_id
        FROM core_control_idempotency_keys
        WHERE command_kind = 'launch_run'
          AND lab_id = $1
          AND principal_user_id = $2
          AND request_id = $3
        "#,
        seed.lab_id,
        seed.user_id,
        &key,
    )
    .fetch_one(store.pool())
    .await
    .expect("read public launch ledger");
    assert_eq!(
        ledger.command_scope,
        format!("human:{}:{}", seed.lab_id, seed.user_id)
    );
    assert_eq!(ledger.request_digest.as_deref(), Some(digest.as_str()));
    assert_eq!(ledger.run_id, Some(created.run_id));
    let lineage_artifact_id = sqlx::query_scalar!(
        "SELECT artifact_id FROM run_input_lineage \
         WHERE run_id = $1 AND input_path = '/dataset'",
        created.run_id,
    )
    .fetch_one(store.pool())
    .await
    .expect("read public launch lineage");
    assert_eq!(lineage_artifact_id, Some(artifact_id));
}

#[tokio::test]
async fn public_launch_changed_digest_conflicts_explicitly() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let key = format!("launch:digest:{}", Uuid::new_v4());
    let first_digest = "2".repeat(64);
    let changed_digest = "3".repeat(64);
    store
        .create_prepared_run(
            &request_id("public-launch-digest-first"),
            prepared_public_launch(&seed, &key, &first_digest, None, Vec::new()),
        )
        .await
        .expect("create first launch identity");

    assert!(matches!(
        store
            .preflight_prepared_run_launch(launch_identity(
                &seed,
                &key,
                &changed_digest,
                None,
            ))
            .await,
        Err(error)
            if error.conflict_kind()
                == Some(StoreConflictKind::IdempotencyConflict)
    ));
    assert!(matches!(
        store
            .create_prepared_run(
                &request_id("public-launch-digest-changed"),
                prepared_public_launch(&seed, &key, &changed_digest, None, Vec::new()),
            )
            .await,
        Err(error)
            if error.conflict_kind()
                == Some(StoreConflictKind::IdempotencyConflict)
    ));
}

#[tokio::test]
async fn public_publish_and_run_reservation_replays_with_its_exact_selection_fence() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let key = format!("launch:preparing:{}", Uuid::new_v4());
    let digest = "4".repeat(64);
    let artifact_id =
        seed_external_launch_artifact(store.pool(), &seed, None, None, "preparing-pin").await;
    let command = PreparedRunLaunchCommand {
        idempotency_key: key.clone(),
        request_digest: digest.clone(),
        action_match: None,
        mcp_repl: None,
        input_lineage: vec![artifact_launch_input("/dataset", artifact_id)],
    };
    let mut preparing = preparing_run(&seed);
    let selection_fence = preparing
        .root_selection_fence
        .expect("preparing fixture has a root selection fence");
    let admitted_snapshot = serde_json::json!({
        "version": 1,
        "effective_profile": "P1",
        "wake_model": "M1",
    });
    preparing.preparation_snapshot = admitted_snapshot.clone();
    preparing.launch_command = Some(command.clone());

    let created = store
        .create_preparing_run(&request_id("public-preparing-created"), preparing.clone())
        .await
        .expect("reserve public Publish-and-Run");
    assert!(!created.idempotent_replay);
    let preflight = store
        .preflight_prepared_run_launch(launch_identity(&seed, &key, &digest, None))
        .await
        .expect("preflight public Publish-and-Run")
        .expect("reserved public Publish-and-Run");
    assert_eq!(preflight.run_id, created.run_id);
    assert_eq!(preflight.root_selection_fence, Some(selection_fence));
    let pinned_artifact_id = sqlx::query_scalar!(
        "SELECT artifact_id FROM run_input_lineage \
         WHERE run_id = $1 AND input_path = '/dataset'",
        created.run_id,
    )
    .fetch_one(store.pool())
    .await
    .expect("read preparing Run input lineage");
    assert_eq!(pinned_artifact_id, Some(artifact_id));

    let mut replay_reservation = preparing.clone();
    replay_reservation.preparation_snapshot = serde_json::json!({
        "version": 1,
        "effective_profile": "P2",
        "wake_model": "M2",
    });
    let replay = store
        .create_preparing_run(&request_id("public-preparing-replay"), replay_reservation)
        .await
        .expect("replay public Publish-and-Run reservation");
    assert!(replay.idempotent_replay);
    assert_eq!(replay.run_id, created.run_id);
    let claimed = store
        .claim_run_preparation(
            RunPreparationIdentity {
                run_id: created.run_id,
                idempotency_key: key.clone(),
                request_digest: digest.clone(),
            },
            60,
        )
        .await
        .expect("claim replayed public preparation");
    assert!(matches!(
        claimed,
        RunPreparationClaimOutcome::Owned {
            preparation_snapshot,
            ..
        } if preparation_snapshot == admitted_snapshot
    ));

    let mut changed_meaning = preparing.clone();
    changed_meaning
        .launch_command
        .as_mut()
        .expect("public command")
        .request_digest = "5".repeat(64);
    assert!(matches!(
        store
            .create_preparing_run(
                &request_id("public-preparing-changed-meaning"),
                changed_meaning,
            )
            .await,
        Err(error)
            if error.conflict_kind()
                == Some(StoreConflictKind::IdempotencyConflict)
    ));

    let mut changed_selection = preparing;
    changed_selection.root_selection_fence = Some(RunAttachmentSelectionFence {
        selection_version: selection_fence.selection_version + 1,
        ..selection_fence
    });
    assert!(matches!(
        store
            .create_preparing_run(
                &request_id("public-preparing-changed-selection"),
                changed_selection,
            )
            .await,
        Err(error)
            if error.conflict_kind()
                == Some(StoreConflictKind::IdempotencyConflict)
    ));

    let ledger = sqlx::query!(
        r#"
        SELECT result
        FROM core_control_idempotency_keys
        WHERE command_kind = 'launch_run'
          AND lab_id = $1
          AND principal_user_id = $2
          AND request_id = $3
        "#,
        seed.lab_id,
        seed.user_id,
        &key,
    )
    .fetch_one(store.pool())
    .await
    .expect("read Publish-and-Run launch ledger");
    let result: serde_json::Value = ledger.result;
    assert_eq!(result["run_id"], serde_json::json!(created.run_id));
    assert_eq!(
        result["root_selection_fence"]["selection_version"],
        serde_json::json!(selection_fence.selection_version)
    );
    let run_count = sqlx::query_scalar!(
        "SELECT COUNT(*) AS \"count!\" FROM runs WHERE id = $1",
        created.run_id,
    )
    .fetch_one(store.pool())
    .await
    .expect("count reserved public Run");
    assert_eq!(run_count, 1);
}

#[tokio::test]
async fn public_publish_and_run_preparation_is_leased_fenced_and_takeover_safe() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let key = format!("launch:preparation-lease:{}", Uuid::new_v4());
    let digest = "6".repeat(64);
    let command = PreparedRunLaunchCommand {
        idempotency_key: key.clone(),
        request_digest: digest.clone(),
        action_match: None,
        mcp_repl: None,
        input_lineage: Vec::new(),
    };
    let mut reservation = preparing_run(&seed);
    reservation.launch_command = Some(command);
    let reserved = store
        .create_preparing_run(&request_id("leased-preparation-reserve"), reservation)
        .await
        .expect("reserve leased preparation");
    let identity = RunPreparationIdentity {
        run_id: reserved.run_id,
        idempotency_key: key,
        request_digest: digest,
    };

    let first = store
        .claim_run_preparation(identity.clone(), 60)
        .await
        .expect("claim first preparation owner");
    let RunPreparationClaimOutcome::Owned {
        claim: first_claim,
        phase: RunPreparationPhase::Reserved,
        commit_sha: None,
        preparation_snapshot: _,
    } = first
    else {
        panic!("first preparation caller must own the lease");
    };
    sqlx::query!(
        "UPDATE runs SET created_at = now() - interval '1 day' WHERE id = $1",
        reserved.run_id,
    )
    .execute(store.pool())
    .await
    .expect("age Run without aging its live preparation");
    assert!(
        !store
            .list_stale_preparing_runs(1)
            .await
            .expect("list stale preparations")
            .iter()
            .any(|candidate| *candidate == reserved.run_id),
        "a heartbeat-owned preparation must not become stale because its Run is old"
    );
    assert!(matches!(
        store
            .claim_run_preparation(identity.clone(), 60)
            .await
            .expect("observe live preparation owner"),
        RunPreparationClaimOutcome::Busy {
            phase: RunPreparationPhase::Reserved,
            ..
        }
    ));
    store
        .advance_run_preparation(first_claim, RunPreparationPhase::Committing, None, 60)
        .await
        .expect("checkpoint first owner commit phase");

    sqlx::query!(
        "UPDATE run_preparations SET lease_expires_at = now() - interval '1 second' WHERE run_id = $1",
        reserved.run_id,
    )
    .execute(store.pool())
    .await
    .expect("expire first preparation owner");
    let takeover = store
        .claim_run_preparation(identity, 60)
        .await
        .expect("take over expired preparation owner");
    let RunPreparationClaimOutcome::Owned {
        claim: takeover_claim,
        phase: RunPreparationPhase::Committing,
        commit_sha: None,
        preparation_snapshot: _,
    } = takeover
    else {
        panic!("takeover must resume the durable commit phase");
    };
    assert!(takeover_claim.fence_generation > first_claim.fence_generation);
    assert!(matches!(
        store
            .advance_run_preparation(
                first_claim,
                RunPreparationPhase::Publishing,
                Some("commit-a".to_string()),
                60,
            )
            .await,
        Err(error)
            if error.conflict_kind() == Some(StoreConflictKind::RunPreparationLeaseLost)
    ));
    assert!(matches!(
        store
            .fail_owned_preparing_run(
                &request_id("stale-preparation-fail"),
                first_claim,
                run_failure("stale owner"),
            )
            .await,
        Err(error)
            if error.conflict_kind() == Some(StoreConflictKind::RunPreparationLeaseLost)
    ));

    store
        .advance_run_preparation(
            takeover_claim,
            RunPreparationPhase::Publishing,
            Some("commit-a".to_string()),
            60,
        )
        .await
        .expect("checkpoint takeover publication phase");
    assert!(matches!(
        store
            .advance_run_preparation(
                takeover_claim,
                RunPreparationPhase::Publishing,
                Some("commit-b".to_string()),
                60,
            )
            .await,
        Err(StoreError::Conflict(message)) if message.contains("checkpoint cannot change")
    ));
    store
        .advance_run_preparation(takeover_claim, RunPreparationPhase::Finalizing, None, 60)
        .await
        .expect("checkpoint takeover finalization phase");
    let prepared = prepared_run(&seed, default_plan());
    let finalization = PreparingRunFinalization {
        launch_source: prepared.launch_source,
        root_selection_fence: prepared.root_selection_fence,
        workflow_key: prepared.workflow_key,
        compiled_plan: prepared.compiled_plan,
        initial_attempts: prepared.initial_attempts,
    };
    assert!(matches!(
        store
            .finalize_and_start_owned_preparing_run(
                &request_id("stale-preparation-finalize"),
                first_claim,
                finalization.clone(),
            )
            .await,
        Err(error)
            if error.conflict_kind() == Some(StoreConflictKind::RunPreparationLeaseLost)
    ));
    let finalized = store
        .finalize_and_start_owned_preparing_run(
            &request_id("takeover-preparation-finalize"),
            takeover_claim,
            finalization,
        )
        .await
        .expect("current preparation owner finalizes");
    assert_eq!(
        store.get_run_status(finalized.run_id).await.unwrap(),
        RunStatus::Running
    );
    let preparation = sqlx::query!(
        "SELECT phase, fence_token, lease_expires_at FROM run_preparations WHERE run_id = $1",
        reserved.run_id,
    )
    .fetch_one(store.pool())
    .await
    .expect("read completed preparation");
    assert_eq!(preparation.phase, "completed");
    assert!(preparation.fence_token.is_none());
    assert!(preparation.lease_expires_at.is_none());
}

#[tokio::test]
async fn action_launch_ancestry_fails_closed_but_existing_replay_survives() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;

    let replay_parent = create_run(&store, &seed, default_plan()).await;
    let replay_parent_id = replay_parent.run_id;
    start_run(
        &store,
        replay_parent_id,
        "action-launch-ancestry-replay-parent",
    )
    .await;
    let replay_action = activate_action_attempt(
        &store,
        &seed,
        replay_parent_id,
        "node-a",
        "action-launch-ancestry-replay",
        Vec::new(),
    )
    .await;
    let replay_key = format!("launch:ancestry-replay:{}", Uuid::new_v4());
    let replay_command = prepared_public_launch(
        &seed,
        &replay_key,
        &"7".repeat(64),
        Some(replay_action.clone()),
        Vec::new(),
    );
    let child = store
        .create_prepared_run(
            &request_id("action-launch-ancestry-first"),
            replay_command.clone(),
        )
        .await
        .expect("create child before ancestry disappears");
    sqlx::query!(
        "UPDATE runs \
         SET parent_run_id = $2, parent_node_id = 'node-a', parent_execution_attempt_id = $3 \
         WHERE id = $1",
        replay_parent_id,
        replay_parent_id,
        replay_action.identity.execution_attempt_id,
    )
    .execute(store.pool())
    .await
    .expect("create a self-cycle in the parent ancestry fixture");

    let replay = store
        .create_prepared_run(
            &request_id("action-launch-ancestry-existing-replay"),
            replay_command,
        )
        .await
        .expect("existing launch replays before ancestry validation");
    assert!(replay.idempotent_replay);
    assert_eq!(replay.run_id, child.run_id);
    assert!(matches!(
        store
            .create_prepared_run(
                &request_id("action-launch-ancestry-broken-new"),
                prepared_public_launch(
                    &seed,
                    &format!("launch:ancestry-broken:{}", Uuid::new_v4()),
                    &"8".repeat(64),
                    Some(replay_action),
                    Vec::new(),
                ),
            )
            .await,
        Err(error)
            if error.conflict_kind() == Some(StoreConflictKind::ChildRunAncestryInvalid)
    ));

    let mut chain = Vec::new();
    for _ in 0..=64 {
        chain.push(create_run(&store, &seed, default_plan()).await.run_id);
    }
    for pair in chain.windows(2) {
        sqlx::query!(
            "UPDATE runs \
             SET parent_run_id = $1, parent_node_id = 'node-a', \
                 parent_execution_attempt_id = $3 \
             WHERE id = $2",
            pair[0],
            pair[1],
            Uuid::new_v4(),
        )
        .execute(store.pool())
        .await
        .expect("link child Run ancestry fixture");
    }
    let deepest_parent_id = *chain.last().expect("deep ancestry parent");
    start_run(
        &store,
        deepest_parent_id,
        "action-launch-ancestry-depth-parent",
    )
    .await;
    let deepest_action = activate_action_attempt(
        &store,
        &seed,
        deepest_parent_id,
        "node-a",
        "action-launch-ancestry-depth",
        Vec::new(),
    )
    .await;
    assert!(matches!(
        store
            .create_prepared_run(
                &request_id("action-launch-ancestry-depth-child"),
                prepared_public_launch(
                    &seed,
                    &format!("launch:ancestry-depth:{}", Uuid::new_v4()),
                    &"9".repeat(64),
                    Some(deepest_action),
                    Vec::new(),
                ),
            )
            .await,
        Err(StoreError::LimitExceeded {
            resource: "child Run ancestry depth",
            scope: "launch chain",
            limit: 64,
        })
    ));
}

#[tokio::test]
async fn action_launch_replay_accepts_a_replacement_attempt_for_the_same_run_node() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let parent = create_run(&store, &seed, default_plan()).await;
    let parent_run_id = parent.run_id;
    start_run(&store, parent_run_id, "action-launch-retry-parent").await;
    let first_action = activate_action_attempt(
        &store,
        &seed,
        parent_run_id,
        "node-a",
        "action-launch-first",
        Vec::new(),
    )
    .await;
    let key = format!("launch:action-retry:{}", Uuid::new_v4());
    let digest = "4".repeat(64);
    let child = store
        .create_prepared_run(
            &request_id("action-launch-first-child"),
            prepared_public_launch(&seed, &key, &digest, Some(first_action.clone()), Vec::new()),
        )
        .await
        .expect("create action-owned child");
    let first_attempt_id = first_action.identity.execution_attempt_id;
    let replacement_attempt_id = Uuid::new_v4();
    sqlx::query!(
        r#"
        WITH superseded AS (
            UPDATE execution_attempts
            SET status = 'failed',
                error_message = 'superseded by retry fixture',
                completed_at = now()
            WHERE id = $1
            RETURNING *
        )
        INSERT INTO execution_attempts
        SELECT (
            jsonb_populate_record(
                NULL::execution_attempts,
                to_jsonb(superseded) || jsonb_build_object(
                    'id', $2::uuid,
                    'attempt_number', 2,
                    'status', 'running',
                    'dispatch_id', 'dispatch-action-launch-replacement',
                    'dispatch_token', 'token-action-launch-replacement',
                    'error_message', NULL::text,
                    'completed_at', NULL::timestamptz
                )
            )
        ).*
        FROM superseded
        "#,
        first_attempt_id,
        replacement_attempt_id,
    )
    .execute(store.pool())
    .await
    .expect("seed a replacement action attempt without rewriting exact attempt history");
    let mut replacement_action = first_action;
    replacement_action.identity.execution_attempt_id = replacement_attempt_id;
    replacement_action.identity.dispatch_id = "dispatch-action-launch-replacement".to_string();
    replacement_action.identity.capability =
        ActionAttemptCapability::new("token-action-launch-replacement").expect("capability");

    let recovered = store
        .preflight_prepared_run_launch(launch_identity(
            &seed,
            &key,
            &digest,
            Some(replacement_action.clone()),
        ))
        .await
        .expect("preflight replacement action")
        .expect("existing child");
    assert_eq!(recovered.run_id, child.run_id);
    let replay = store
        .create_prepared_run(
            &request_id("action-launch-replacement-replay"),
            prepared_public_launch(&seed, &key, &digest, Some(replacement_action), Vec::new()),
        )
        .await
        .expect("replay from replacement action");
    assert!(replay.idempotent_replay);
    assert_eq!(replay.run_id, child.run_id);

    let stored_creator = sqlx::query_scalar!(
        "SELECT parent_execution_attempt_id FROM runs WHERE id = $1",
        child.run_id,
    )
    .fetch_one(store.pool())
    .await
    .expect("read first creating attempt");
    assert_eq!(stored_creator, Some(first_attempt_id));
    let stored_scope = sqlx::query_scalar!(
        "SELECT command_scope FROM core_control_idempotency_keys \
         WHERE request_id = $1 AND command_kind = 'launch_run' AND run_id = $2",
        &key,
        child.run_id,
    )
    .fetch_one(store.pool())
    .await
    .expect("read stable action launch scope");
    assert_eq!(stored_scope, format!("action:{parent_run_id}:node-a"));
}

#[tokio::test]
async fn launch_key_is_local_to_each_server_derived_launch_scope() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let first_parent = create_run(
        &store,
        &seed,
        xt::workflow(std::collections::BTreeMap::from([
            ("node-a".into(), xt::leaf("node-a")),
            ("node-b".into(), xt::leaf("node-b")),
        ])),
    )
    .await;
    let first_parent_run_id = first_parent.run_id;
    start_run(
        &store,
        first_parent_run_id,
        "action-launch-scope-first-parent",
    )
    .await;
    let first_action = activate_action_attempt(
        &store,
        &seed,
        first_parent_run_id,
        "node-a",
        "action-launch-scope-first",
        Vec::new(),
    )
    .await;
    let sibling_action = activate_action_attempt(
        &store,
        &seed,
        first_parent_run_id,
        "node-b",
        "action-launch-scope-sibling",
        Vec::new(),
    )
    .await;

    let second_parent = create_run(&store, &seed, plan_for("node-c")).await;
    let second_parent_run_id = second_parent.run_id;
    start_run(
        &store,
        second_parent_run_id,
        "action-launch-scope-second-parent",
    )
    .await;
    let second_action = activate_action_attempt(
        &store,
        &seed,
        second_parent_run_id,
        "node-c",
        "action-launch-scope-second",
        Vec::new(),
    )
    .await;

    let key = format!("launch:scoped-key:{}", Uuid::new_v4());
    let first_digest = "5".repeat(64);
    let sibling_digest = "6".repeat(64);
    let second_digest = "7".repeat(64);
    let human_digest = "8".repeat(64);
    let first_child = store
        .create_prepared_run(
            &request_id("action-launch-scope-first-child"),
            prepared_public_launch(
                &seed,
                &key,
                &first_digest,
                Some(first_action.clone()),
                Vec::new(),
            ),
        )
        .await
        .expect("create first action-scoped child");
    let sibling_child = store
        .create_prepared_run(
            &request_id("action-launch-scope-sibling-child"),
            prepared_public_launch(
                &seed,
                &key,
                &sibling_digest,
                Some(sibling_action.clone()),
                Vec::new(),
            ),
        )
        .await
        .expect("reuse raw key from a sibling node in the same Run");
    let second_child = store
        .create_prepared_run(
            &request_id("action-launch-scope-second-child"),
            prepared_public_launch(
                &seed,
                &key,
                &second_digest,
                Some(second_action.clone()),
                Vec::new(),
            ),
        )
        .await
        .expect("reuse raw key from an unrelated action Run node");
    let human_child = store
        .create_prepared_run(
            &request_id("action-launch-scope-human-child"),
            prepared_public_launch(&seed, &key, &human_digest, None, Vec::new()),
        )
        .await
        .expect("reuse raw key from the human launch scope");
    assert_ne!(first_child.run_id, sibling_child.run_id);
    assert_ne!(sibling_child.run_id, second_child.run_id);
    assert_ne!(first_child.run_id, human_child.run_id);
    assert_ne!(second_child.run_id, human_child.run_id);
    assert_ne!(sibling_child.run_id, human_child.run_id);

    let replay = store
        .create_prepared_run(
            &request_id("action-launch-scope-sibling-replay"),
            prepared_public_launch(
                &seed,
                &key,
                &sibling_digest,
                Some(sibling_action),
                Vec::new(),
            ),
        )
        .await
        .expect("replay the same scoped action launch");
    assert!(replay.idempotent_replay);
    assert_eq!(replay.run_id, sibling_child.run_id);
    assert!(matches!(
        store
            .preflight_prepared_run_launch(launch_identity(
                &seed,
                &key,
                &"9".repeat(64),
                Some(first_action),
            ))
            .await,
        Err(error)
            if error.conflict_kind()
                == Some(StoreConflictKind::IdempotencyConflict)
    ));

    let ledgers = sqlx::query!(
        r#"
        SELECT command_scope,
               request_digest,
               run_id
        FROM core_control_idempotency_keys
        WHERE request_id = $1
          AND command_kind = 'launch_run'
        ORDER BY command_scope
        "#,
        &key,
    )
    .fetch_all(store.pool())
    .await
    .expect("read independently scoped launch ledgers");
    assert_eq!(ledgers.len(), 4);
    for (scope, digest, run_id) in [
        (
            format!("action:{first_parent_run_id}:node-a"),
            first_digest,
            first_child.run_id,
        ),
        (
            format!("action:{first_parent_run_id}:node-b"),
            sibling_digest,
            sibling_child.run_id,
        ),
        (
            format!("action:{second_parent_run_id}:node-c"),
            second_digest,
            second_child.run_id,
        ),
        (
            format!("human:{}:{}", seed.lab_id, seed.user_id),
            human_digest,
            human_child.run_id,
        ),
    ] {
        let ledger = ledgers
            .iter()
            .find(|ledger| ledger.command_scope == scope)
            .expect("expected server-derived launch scope");
        assert_eq!(ledger.request_digest.as_deref(), Some(digest.as_str()));
        assert_eq!(ledger.run_id, Some(run_id));
    }
}

#[tokio::test]
async fn action_launch_replay_waits_on_ledger_before_locking_parent_run() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let parent = create_run(&store, &seed, default_plan()).await;
    let parent_run_id = parent.run_id;
    start_run(&store, parent_run_id, "action-launch-lock-order-parent").await;
    let action = activate_action_attempt(
        &store,
        &seed,
        parent_run_id,
        "node-a",
        "action-launch-lock-order",
        Vec::new(),
    )
    .await;
    let key = format!("launch:action-lock-order:{}", Uuid::new_v4());
    let digest = "d".repeat(64);
    let child_run_id = store
        .create_prepared_run(
            &request_id("action-launch-lock-order-child"),
            prepared_public_launch(&seed, &key, &digest, Some(action.clone()), Vec::new()),
        )
        .await
        .expect("create action child for lock-order replay")
        .run_id;

    let scope = format!("action:{parent_run_id}:node-a");
    let mut ledger_owner = store.pool().begin().await.expect("begin ledger owner");
    sqlx::query_scalar!(
        "SELECT request_id FROM core_control_idempotency_keys \
         WHERE request_id = $1 AND command_kind = 'launch_run' \
           AND command_scope = $2 FOR UPDATE",
        &key,
        &scope,
    )
    .fetch_one(&mut *ledger_owner)
    .await
    .expect("hold action launch ledger");

    let application_name = format!("action-launch-lock-order-{}", Uuid::new_v4().simple());
    let options = env::var("ATHENA_TEST_DATABASE_URL")
        .expect("database URL remains available")
        .parse::<PgConnectOptions>()
        .expect("parse action launch lock-order database URL")
        .application_name(&application_name);
    let replay_pool = PgPoolOptions::new()
        .max_connections(1)
        .connect_with(options)
        .await
        .expect("connect tagged action replay pool");
    let replay_store = PgCoreControlStore::new(replay_pool);
    let replay_identity = launch_identity(&seed, &key, &digest, Some(action));
    let replay_task = tokio::spawn(async move {
        replay_store
            .preflight_prepared_run_launch(replay_identity)
            .await
    });

    let wait_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let blocked = sqlx::query_scalar!(
            "SELECT EXISTS ( \
                 SELECT 1 FROM pg_stat_activity \
                 WHERE datname = current_database() \
                   AND application_name = $1 \
                   AND wait_event_type = 'Lock' \
                   AND query LIKE '%core_control_idempotency_keys%' \
             ) AS \"exists!\"",
            application_name,
        )
        .fetch_one(store.pool())
        .await
        .expect("observe action replay waiting on its launch ledger");
        if blocked {
            break;
        }
        assert!(
            tokio::time::Instant::now() < wait_deadline,
            "action replay never waited on its launch ledger",
        );
        sleep(Duration::from_millis(10)).await;
    }

    timeout(
        Duration::from_secs(1),
        sqlx::query_scalar!(
            "SELECT id FROM runs WHERE id = $1 FOR KEY SHARE",
            parent_run_id,
        )
        .fetch_one(&mut *ledger_owner),
    )
    .await
    .expect("action replay must not lock its parent Run while waiting on the ledger")
    .expect("ledger owner can still lock the parent Run");
    ledger_owner
        .rollback()
        .await
        .expect("release action launch ledger");

    let replay = timeout(Duration::from_secs(5), replay_task)
        .await
        .expect("action replay completes after ledger release")
        .expect("join action launch replay")
        .expect("replay action launch")
        .expect("existing action child");
    assert_eq!(replay.run_id, child_run_id);
}

#[tokio::test]
async fn invalid_action_lineage_rolls_back_child_plan_attempts_and_launch_ledger() {
    let Some(store) = connect_store().await else {
        return;
    };
    let other_lab = seed(store.pool()).await;
    let seed = seed(store.pool()).await;
    let declared =
        seed_external_launch_artifact(store.pool(), &seed, None, None, "declared-input").await;
    let unrelated =
        seed_external_launch_artifact(store.pool(), &other_lab, None, None, "other-lab-input")
            .await;
    let parent = create_run(&store, &seed, default_plan()).await;
    let parent_run_id = parent.run_id;
    start_run(&store, parent_run_id, "action-lineage-parent").await;
    let action = activate_action_attempt(
        &store,
        &seed,
        parent_run_id,
        "node-a",
        "action-lineage",
        vec![declared.to_string()],
    )
    .await;
    let key = format!("launch:invalid-lineage:{}", Uuid::new_v4());
    let before_runs = sqlx::query_scalar!(
        "SELECT COUNT(*)::bigint AS \"count!\" FROM runs WHERE lab_id = $1",
        seed.lab_id,
    )
    .fetch_one(store.pool())
    .await
    .expect("count Runs before rejected launch");

    assert!(matches!(
        store
            .create_prepared_run(
                &request_id("action-invalid-lineage"),
                prepared_public_launch(
                    &seed,
                    &key,
                    &"6".repeat(64),
                    Some(action),
                    vec![artifact_launch_input("/dataset", unrelated)],
                ),
            )
            .await,
        Err(StoreError::Forbidden(message))
            if message.contains("unavailable to this lab")
    ));
    let after_runs = sqlx::query_scalar!(
        "SELECT COUNT(*)::bigint AS \"count!\" FROM runs WHERE lab_id = $1",
        seed.lab_id,
    )
    .fetch_one(store.pool())
    .await
    .expect("count Runs after rejected launch");
    assert_eq!(after_runs, before_runs);
    let ledger_count = sqlx::query_scalar!(
        "SELECT COUNT(*)::bigint AS \"count!\" \
         FROM core_control_idempotency_keys \
         WHERE command_kind = 'launch_run' AND request_id = $1",
        &key,
    )
    .fetch_one(store.pool())
    .await
    .expect("count rejected launch ledgers");
    assert_eq!(ledger_count, 0);
}

#[tokio::test]
async fn action_child_run_remains_independent_after_parent_failure() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let parent = create_run(&store, &seed, default_plan()).await;
    let parent_run_id = parent.run_id;
    start_run(&store, parent_run_id, "independent-child-parent").await;
    let action = activate_action_attempt(
        &store,
        &seed,
        parent_run_id,
        "node-a",
        "independent-child-action",
        Vec::new(),
    )
    .await;
    let child = store
        .create_prepared_run(
            &request_id("independent-child-create"),
            prepared_public_launch(
                &seed,
                &format!("launch:independent:{}", Uuid::new_v4()),
                &"7".repeat(64),
                Some(action),
                Vec::new(),
            ),
        )
        .await
        .expect("create independent child");

    store
        .fail_active_run(
            &request_id("independent-child-parent-fail"),
            parent_run_id,
            run_failure("parent failed after launching child"),
        )
        .await
        .expect("fail parent Run");
    assert_eq!(
        store
            .get_run_status(child.run_id)
            .await
            .expect("read child status"),
        RunStatus::Created
    );
    start_run(&store, child.run_id, "independent-child-start-after-parent").await;
    assert_eq!(
        store
            .get_run_status(child.run_id)
            .await
            .expect("read started child status"),
        RunStatus::Running
    );
}

#[tokio::test]
async fn action_owned_child_outputs_and_artifacts_are_authorized_and_pinned() {
    use athena_core_control_service::store::artifacts_write::delete_artifact;

    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let parent = create_run(&store, &seed, default_plan()).await;
    let parent_run_id = parent.run_id;
    start_run(&store, parent_run_id, "owned-child-input-parent").await;
    let action = activate_action_attempt(
        &store,
        &seed,
        parent_run_id,
        "node-a",
        "owned-child-input-action",
        Vec::new(),
    )
    .await;
    let source_child = store
        .create_prepared_run(
            &request_id("owned-source-child-create"),
            prepared_public_launch(
                &seed,
                &format!("launch:owned-source:{}", Uuid::new_v4()),
                &"8".repeat(64),
                Some(action.clone()),
                Vec::new(),
            ),
        )
        .await
        .expect("create source child");
    let source_artifact = seed_external_launch_artifact(
        store.pool(),
        &seed,
        Some(source_child.run_id),
        Some("producer"),
        "owned-source",
    )
    .await;
    let (source_output, source_hash) =
        seed_launch_run_data_output(store.pool(), &seed, source_child.run_id, "owned-source").await;
    // This fixture inserts the producer output directly to model a previously
    // committed result. Keep the same managed-content reference invariant as
    // the real execution-output writer.
    sqlx::query!(
        "INSERT INTO managed_artifact_blobs \
             (id, lab_id, content_hash, size_bytes, ref_count) \
         VALUES ($1, $2, $3, 17, 1)",
        Uuid::new_v4(),
        seed.lab_id,
        source_hash,
    )
    .execute(store.pool())
    .await
    .expect("seed managed source output identity");
    start_run(&store, source_child.run_id, "owned-source-start").await;
    store
        .transition_run_status(
            &request_id("owned-source-complete"),
            source_child.run_id,
            RunStatus::Running,
            RunStatus::Succeeded,
            None,
        )
        .await
        .expect("the source Run must succeed before its output is forwarded");
    let runtime_request = serde_json::json!({
        "source": {"kind": "block", "block_key": "blocks/consumer.py:consumer"},
        "exact_code_ref": {
            "repo_url": "example.test/store-fixture",
            "commit_sha": TEST_COMMIT_SHA
        },
        "inputs": {
            "model": {
                "__artifact_ref__": true,
                "artifact_id": source_artifact,
            }
        },
    });
    let runtime_call = store
        .create_runtime_call(RuntimeCallCreate {
            action_match: action.clone(),
            call_key: "owned-child-artifact:consumer".to_string(),
            request_hash: athena_core_control::canonical_runtime_call_request_hash(
                &runtime_request,
            ),
            source: runtime_request["source"].clone(),
            exact_code_ref: runtime_request["exact_code_ref"].clone(),
            expected_output_names: Vec::new(),
            inputs: vec![RuntimeCallInputCreate {
                input_name: "model".to_string(),
                value: RuntimeInput::NewValue(LogicalValue::ArtifactRef(ArtifactRef {
                    artifact_id: source_artifact.to_string(),
                    name: Some("forged-name".to_string()),
                    external_uri: Some("file:///forged".to_string()),
                    content: None,
                })),
            }],
        })
        .await
        .expect("child-owned artifact is valid adaptive Block input");
    let consumer = store
        .create_prepared_run(
            &request_id("owned-consumer-child-create"),
            prepared_public_launch(
                &seed,
                &format!("launch:owned-consumer:{}", Uuid::new_v4()),
                &"9".repeat(64),
                Some(action),
                vec![
                    artifact_launch_input("/model", source_artifact),
                    data_launch_input("/scores", source_output),
                ],
            ),
        )
        .await
        .expect("create consumer from owned child outputs");
    let lineage_count = sqlx::query_scalar!(
        "SELECT COUNT(*)::bigint AS \"count!\" FROM run_input_lineage WHERE run_id = $1",
        consumer.run_id,
    )
    .fetch_one(store.pool())
    .await
    .expect("count owned child lineage");
    assert_eq!(lineage_count, 2);

    assert!(matches!(
        store
            .tombstone_execution_outputs(
                &request_id("active-consumer-output-pin"),
                vec![source_output],
                "active_consumer_pin".to_string(),
            )
            .await,
        Err(StoreError::Conflict(message)) if message.contains("active run")
    ));
    assert!(matches!(
        delete_artifact(store.pool(), source_artifact, "active_consumer_pin").await,
        Err(StoreError::Conflict(message)) if message.contains("active run")
    ));
    start_run(&store, consumer.run_id, "owned-consumer-start").await;
    store
        .transition_run_status(
            &request_id("owned-consumer-complete"),
            consumer.run_id,
            RunStatus::Running,
            RunStatus::Succeeded,
            None,
        )
        .await
        .expect("complete consumer child");
    store
        .tombstone_execution_outputs(
            &request_id("terminal-consumer-releases-output-pin"),
            vec![source_output],
            "terminal_consumer_releases_pin".to_string(),
        )
        .await
        .expect("terminal consumer no longer pins source output");
    sqlx::query!(
        "UPDATE runtime_calls \
         SET state = 'failed', updated_at = now() \
         WHERE id = $1",
        runtime_call.call.runtime_call_id,
    )
    .execute(store.pool())
    .await
    .expect("terminalize adaptive child-artifact consumer");
    delete_artifact(
        store.pool(),
        source_artifact,
        "terminal_consumer_releases_pin",
    )
    .await
    .expect("terminal consumer no longer pins source artifact");
}

#[tokio::test]
async fn action_event_and_release_retries_replay_after_ownership_is_cleared() {
    let Some(store) = connect_store().await else {
        return;
    };
    let pool = store.pool().clone();
    let seed = seed(&pool).await;
    let (run_id, attempt_id) = placed_attempt(&store, &seed).await;
    let connection_generation = 2_i64;
    let (compute_endpoint_id, compute_endpoint_backend_id) =
        seed_connected_runner_endpoint(&pool, &seed, connection_generation).await;

    let mut claim = dispatch_claim("action-retry", &seed);
    claim.compute_endpoint_id = Some(compute_endpoint_id);
    claim.compute_endpoint_backend_id = compute_endpoint_backend_id;
    claim.claimed_connection_generation = connection_generation;
    claim.lease_expires_at = Some(chrono::Utc::now() + chrono::Duration::seconds(60));
    store
        .claim_attempt_dispatch(&request_id("action-retry-claim"), attempt_id, claim)
        .await
        .expect("claim action retry attempt");

    let identity = ActionAttemptIdentity {
        execution_attempt_id: attempt_id,
        compute_endpoint_id,
        compute_endpoint_backend_id,

        dispatch_id: "dispatch-action-retry".to_string(),
        capability: ActionAttemptCapability::new("token-action-retry").expect("capability"),
    };
    let action_match = ActionAttemptMatch {
        identity: identity.clone(),
        accepted_statuses: vec![AttemptStatus::Dispatched, AttemptStatus::Running],
    };
    let first_match = store
        .match_action_attempt(action_match.clone())
        .await
        .expect("match current action");
    let second_match = store
        .match_action_attempt(action_match.clone())
        .await
        .expect("repeat current action match");
    assert_eq!(
        first_match
            .attempt
            .expect("first current action")
            .execution_attempt_id,
        second_match
            .attempt
            .expect("second current action")
            .execution_attempt_id,
    );
    let match_idempotency_rows: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*)::bigint AS \"value!\" FROM core_control_idempotency_keys \
         WHERE run_id = $1 AND command_kind = 'match_action_attempt'",
        run_id
    )
    .fetch_one(&pool)
    .await
    .expect("count action match idempotency rows");
    assert_eq!(match_idempotency_rows, 0);

    let concurrent_action_event = ActionEventAppend {
        request_id: Uuid::new_v4().to_string(),
        action_match: action_match.clone(),
        event_type: "log".to_string(),
        event_name: Some("canonical-action-checkpoint".to_string()),
        payload: serde_json::json!({
            "level": "info",
            "message": "canonical action checkpoint",
        }),
    };
    let concurrent_action_event_replay = concurrent_action_event.clone();
    let (left_action_event, right_action_event) = tokio::join!(
        store.append_action_event(concurrent_action_event.clone()),
        store.append_action_event(concurrent_action_event),
    );
    let left_action_event = left_action_event.expect("left canonical action event");
    let right_action_event = right_action_event.expect("right canonical action event");
    assert_eq!(left_action_event.event.id, right_action_event.event.id);
    assert_ne!(
        left_action_event.idempotent_replay,
        right_action_event.idempotent_replay
    );
    let mut foreign_action_event = concurrent_action_event_replay.clone();
    foreign_action_event.action_match.identity.capability =
        ActionAttemptCapability::new("token-from-foreign-action").expect("foreign capability");
    let foreign_action_error = store
        .append_action_event(foreign_action_event)
        .await
        .expect_err("foreign action principal cannot replay another action receipt");
    assert_eq!(
        foreign_action_error.conflict_kind(),
        Some(StoreConflictKind::IdempotencyConflict)
    );
    let action_events = (0..3)
        .map(|index| ActionEventAppend {
            request_id: Uuid::new_v4().to_string(),
            action_match: action_match.clone(),
            event_type: "log".to_string(),
            event_name: Some(format!("action-event-{index}")),
            payload: serde_json::json!({
                "level": "info",
                "message": format!("action event {index}"),
            }),
        })
        .collect::<Vec<_>>();
    let mut first_outcomes = Vec::new();
    for event in &action_events {
        first_outcomes.push(
            store
                .append_action_event(event.clone())
                .await
                .expect("append action event"),
        );
    }
    assert!(first_outcomes
        .iter()
        .all(|outcome| !outcome.idempotent_replay));
    let mut retry_outcomes = Vec::new();
    for event in &action_events {
        retry_outcomes.push(
            store
                .append_action_event(event.clone())
                .await
                .expect("retry action event"),
        );
    }
    assert!(retry_outcomes
        .iter()
        .all(|outcome| outcome.idempotent_replay));
    assert_eq!(retry_outcomes[0].event.id, first_outcomes[0].event.id);

    let release_request_id = request_id("action-release-retry");
    let release = AttemptClaimRelease {
        identity,
        retryable: true,
        reason: "runner shutdown".to_string(),
        details: Some(serde_json::json!({"source": "store-pg"})),
        observed_at: chrono::Utc::now(),
    };
    let first_release = store
        .release_attempt_claim(&release_request_id, attempt_id, release.clone())
        .await
        .expect("release action claim");
    let release_replay = store
        .release_attempt_claim(&release_request_id, attempt_id, release)
        .await
        .expect("replay released action claim");
    let action_event_after_release = store
        .append_action_event(concurrent_action_event_replay)
        .await;

    let event_count: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*)::bigint AS \"value!\" FROM events \
         WHERE run_id = $1 AND event_name = 'canonical-action-checkpoint'",
        run_id
    )
    .fetch_one(&pool)
    .await
    .expect("count action checkpoint events");
    let placement_failure_count: i64 = sqlx::query_scalar!(
        "SELECT jsonb_array_length(COALESCE(placement_failures, '[]'::jsonb))::bigint AS \"value!\" \
         FROM execution_attempts WHERE id = $1",
        attempt_id
    )
    .fetch_one(&pool)
    .await
    .expect("count release placement failures");

    assert_eq!(first_release.action, "requeued");
    assert!(release_replay.idempotent_replay);
    assert_eq!(release_replay.action, first_release.action);
    assert_eq!(
        release_replay.attempt.status,
        AttemptStatus::PendingPlacement
    );
    let action_event_after_release =
        action_event_after_release.expect("exact action event receipt survives ownership release");
    assert!(action_event_after_release.idempotent_replay);
    assert_eq!(
        action_event_after_release.event.id,
        left_action_event.event.id
    );
    assert_eq!(event_count, 1);
    assert_eq!(placement_failure_count, 1);
}

#[tokio::test]
async fn action_task_handoff_is_atomic_replayable_and_lab_scoped() {
    use athena_core_control_service::crypto::CredentialCipher;
    use athena_core_control_service::store::{action_tasks, credentials as creds, ActionTaskClaim};

    let Some(store) = connect_store().await else {
        return;
    };
    let pool = store.pool().clone();
    let primary = seed(&pool).await;
    let other = seed(&pool).await;
    let cipher = CredentialCipher::from_keys(TEST_CREDENTIAL_KEY, None).expect("test cipher");
    creds::create_secret_credential(
        &pool,
        authorization(),
        &cipher,
        primary.lab_id,
        "API_KEY",
        "current-lab-value",
        None,
        primary.user_id,
    )
    .await
    .expect("seed current-lab secret");
    creds::create_secret_credential(
        &pool,
        authorization(),
        &cipher,
        other.lab_id,
        "OTHER_ONLY",
        "wrong-lab-value",
        None,
        other.user_id,
    )
    .await
    .expect("seed wrong-lab secret");

    let (run_id, attempt_id) = placed_attempt(&store, &primary).await;
    let mut node = store
        .get_attempt(attempt_id)
        .await
        .unwrap()
        .materialized_node
        .unwrap();
    let ExecutableNodeKind::Leaf(leaf) = &mut node.kind else {
        unreachable!()
    };
    leaf.secrets = vec!["API_KEY".into(), "OTHER_ONLY".into()];
    sqlx::query!(
        "UPDATE execution_attempts SET materialized_node = $2 WHERE id = $1",
        attempt_id,
        node.to_storage_json()
    )
    .execute(&pool)
    .await
    .expect("declare action secrets");
    let mut dispatch = dispatch_claim("task-handoff", &primary);
    dispatch.lease_expires_at = Some(chrono::Utc::now() + chrono::Duration::seconds(30));
    store
        .claim_attempt_dispatch(&request_id("task-handoff-claim"), attempt_id, dispatch)
        .await
        .expect("claim task handoff attempt");
    let identity = ActionAttemptIdentity {
        execution_attempt_id: attempt_id,
        compute_endpoint_id: primary.compute_endpoint_id,
        compute_endpoint_backend_id: primary.compute_endpoint_backend_id,

        dispatch_id: "dispatch-task-handoff".to_string(),
        capability: ActionAttemptCapability::new("token-task-handoff").expect("capability"),
    };

    let concurrent_left = action_tasks::claim_action_task(
        &pool,
        Some(&cipher),
        ActionTaskClaim {
            identity: identity.clone(),
            lease_ttl_seconds: 120,
        },
    );
    let concurrent_right = action_tasks::claim_action_task(
        &pool,
        Some(&cipher),
        ActionTaskClaim {
            identity: identity.clone(),
            lease_ttl_seconds: 120,
        },
    );
    let (left, right) = tokio::join!(concurrent_left, concurrent_right);
    let left = left.expect("left concurrent task fetch");
    let right = right.expect("right concurrent task fetch");
    assert_eq!(usize::from(left.started) + usize::from(right.started), 1);
    assert_eq!(
        usize::from(left.idempotent_replay) + usize::from(right.idempotent_replay),
        1
    );
    let first = if left.started { left } else { right };
    assert!(first.started);
    assert!(!first.idempotent_replay);
    assert_eq!(
        first.attempt.as_ref().expect("attempt").status,
        AttemptStatus::Running
    );
    assert!(first
        .attempt
        .as_ref()
        .expect("attempt")
        .started_at
        .is_some());
    assert_eq!(
        first.secrets,
        BTreeMap::from([("API_KEY".to_string(), "current-lab-value".to_string())])
    );

    sqlx::query!(
        "UPDATE execution_attempts SET claimed_connection_generation = 2, dispatch_token = 'replacement-worker-token' \
         WHERE id = $1",
        attempt_id
    )
    .execute(&pool)
    .await
    .expect("simulate reconnect rebind");
    sqlx::query!(
        "UPDATE compute_endpoints SET connection_generation = 2 WHERE id = $1",
        primary.compute_endpoint_id
    )
    .execute(&pool)
    .await
    .expect("advance endpoint generation");
    let stale_generation = action_tasks::claim_action_task(
        &pool,
        Some(&cipher),
        ActionTaskClaim {
            identity: identity.clone(),
            lease_ttl_seconds: 120,
        },
    )
    .await
    .expect("stale generation is an ordinary miss");
    assert!(stale_generation.attempt.is_none());
    assert!(!stale_generation.started);
    assert!(!stale_generation.idempotent_replay);

    let current_identity = ActionAttemptIdentity {
        capability: ActionAttemptCapability::new("replacement-worker-token").unwrap(),
        ..identity.clone()
    };
    let replay = action_tasks::claim_action_task(
        &pool,
        Some(&cipher),
        ActionTaskClaim {
            identity: current_identity.clone(),
            lease_ttl_seconds: 120,
        },
    )
    .await
    .expect("current-generation action task replay");
    assert!(!replay.started);
    assert!(replay.idempotent_replay);
    assert_eq!(replay.secrets, first.secrets);

    let wrong_capability = action_tasks::claim_action_task(
        &pool,
        Some(&cipher),
        ActionTaskClaim {
            identity: ActionAttemptIdentity {
                capability: ActionAttemptCapability::new("wrong-token").expect("capability"),
                ..current_identity.clone()
            },
            lease_ttl_seconds: 120,
        },
    )
    .await
    .expect("wrong capability is an ordinary miss");
    assert!(wrong_capability.attempt.is_none());

    let wrong_attempt = action_tasks::claim_action_task(
        &pool,
        Some(&cipher),
        ActionTaskClaim {
            identity: ActionAttemptIdentity {
                execution_attempt_id: Uuid::new_v4(),
                ..current_identity
            },
            lease_ttl_seconds: 120,
        },
    )
    .await
    .expect("wrong attempt id is an ordinary miss");
    assert!(wrong_attempt.attempt.is_none());

    let renewed_lease: Option<chrono::DateTime<chrono::Utc>> = sqlx::query_scalar!(
        "SELECT lease_expires_at FROM execution_attempts WHERE id = $1",
        attempt_id
    )
    .fetch_one(&pool)
    .await
    .expect("read renewed task lease");
    assert!(renewed_lease.is_some_and(|lease| lease > chrono::Utc::now()));

    sqlx::query!(
        "UPDATE execution_attempts SET status = 'succeeded' WHERE id = $1",
        attempt_id
    )
    .execute(&pool)
    .await
    .expect("terminalize task fixture");
    let terminal = action_tasks::claim_action_task(
        &pool,
        Some(&cipher),
        ActionTaskClaim {
            identity,
            lease_ttl_seconds: 120,
        },
    )
    .await
    .expect("terminal capability is an ordinary miss");
    assert!(terminal.attempt.is_none());

    let started_events: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*)::bigint AS \"value!\" FROM events \
         WHERE run_id = $1 AND node_id = 'node-a' AND event_type = 'attempt_status' \
           AND payload->>'status' = 'running'",
        run_id
    )
    .fetch_one(&pool)
    .await
    .expect("count action-start events");
    assert_eq!(started_events, 1);
}

#[tokio::test]
async fn action_task_handoff_rejects_tombstoned_and_external_data_inputs_before_start() {
    use athena_core_control_service::store::{action_tasks, ActionTaskClaim};

    let Some(store) = connect_store().await else {
        return;
    };
    let pool = store.pool().clone();
    let seed = seed(&pool).await;
    let tombstoned_output_id = Uuid::new_v4();
    let tombstoned_hash = "a".repeat(64);
    let (tombstoned_run_id, tombstoned_attempt_id) = placed_attempt(&store, &seed).await;
    sqlx::query!(
        "INSERT INTO execution_outputs (id, owner_kind, execution_attempt_id, lab_id, run_id,
            node_id, output_name, resolution_origin, output_generation_id, value, tags, output_metadata,
            deleted_at, deleted_reason)
         VALUES ($1, 'attempt', $2, $3, $4, 'source', 'value', 'executed', $1, $5, '[]', '{}', now(), 'artifact_deleted')",
        tombstoned_output_id, tombstoned_attempt_id, seed.lab_id, tombstoned_run_id,
        sqlx::types::Json(LogicalValue::BlobRef(BlobRef { blob_id: format!("sha256:{}", tombstoned_hash), content_digest: tombstoned_hash.to_string(), size_bytes: 0, media_type: Some("application/json".into()), codec: Some("json".into()) })) as _,
    ).execute(&pool).await.expect("seed tombstoned output");
    let mut tombstoned_claim = dispatch_claim("task-tombstoned", &seed);
    tombstoned_claim.node_inputs = Some(serde_json::json!({
        "value": RuntimeInput::ExistingExecutionOutput(tombstoned_output_id)
    }));
    store
        .claim_attempt_dispatch(
            &request_id("task-tombstoned-claim"),
            tombstoned_attempt_id,
            tombstoned_claim,
        )
        .await
        .expect("claim tombstoned task fixture");
    let tombstoned = action_tasks::claim_action_task(
        &pool,
        None,
        ActionTaskClaim {
            identity: ActionAttemptIdentity {
                execution_attempt_id: tombstoned_attempt_id,
                compute_endpoint_id: seed.compute_endpoint_id,
                compute_endpoint_backend_id: seed.compute_endpoint_backend_id,

                dispatch_id: "dispatch-task-tombstoned".to_string(),
                capability: ActionAttemptCapability::new("token-task-tombstoned")
                    .expect("capability"),
            },
            lease_ttl_seconds: 60,
        },
    )
    .await;
    assert!(matches!(tombstoned, Err(StoreError::Conflict(_))));
    assert_eq!(
        db_attempt_status(&pool, tombstoned_attempt_id).await,
        "dispatched"
    );

    let external_artifact_id = Uuid::new_v4();
    let external_hash = "b".repeat(64);
    sqlx::query!(
        "INSERT INTO artifacts \
             (id, content_hash, lab_id, created_by, name, tags, metadata, source_kind, \
              external_uri) \
         VALUES ($1, $2, $3, $4, 'external-input', ARRAY[]::varchar[], '{}'::jsonb, \
                 'external_file', 'file:///outside.bin')",
        external_artifact_id,
        &external_hash,
        seed.lab_id,
        seed.user_id
    )
    .execute(&pool)
    .await
    .expect("seed external artifact");
    let (_external_run_id, external_attempt_id) = placed_attempt(&store, &seed).await;
    let mut external_claim = dispatch_claim("task-external", &seed);
    external_claim.node_inputs = Some(serde_json::json!({
        "checkpoint": RuntimeInput::NewValue(LogicalValue::BlobRef(BlobRef {
            blob_id: format!("sha256:{external_hash}"), content_digest: external_hash,
            size_bytes: 0, codec: Some("bytes".into()), media_type: None,
        }))
    }));
    store
        .claim_attempt_dispatch(
            &request_id("task-external-claim"),
            external_attempt_id,
            external_claim,
        )
        .await
        .expect("claim external task fixture");
    let external = action_tasks::claim_action_task(
        &pool,
        None,
        ActionTaskClaim {
            identity: ActionAttemptIdentity {
                execution_attempt_id: external_attempt_id,
                compute_endpoint_id: seed.compute_endpoint_id,
                compute_endpoint_backend_id: seed.compute_endpoint_backend_id,

                dispatch_id: "dispatch-task-external".to_string(),
                capability: ActionAttemptCapability::new("token-task-external")
                    .expect("capability"),
            },
            lease_ttl_seconds: 60,
        },
    )
    .await;
    assert!(matches!(external, Err(StoreError::Conflict(_))));
    assert_eq!(
        db_attempt_status(&pool, external_attempt_id).await,
        "dispatched"
    );
}

// (a) Attempt creation persists a durable row with the expected status/number.
#[tokio::test]
async fn attempt_creation_persists_pending_row() {
    let Some(store) = connect_store().await else {
        return;
    };
    let pool = store.pool().clone();
    let seed = seed(&pool).await;
    let run = create_run(&store, &seed, default_plan()).await;
    let run_id = run.run_id;

    let attempt = create_attempt(&store, run_id, "node-a").await;
    assert_eq!(attempt.status, AttemptStatus::Pending);
    assert_eq!(attempt.attempt_number, 1);
    assert_eq!(attempt.node_id, "node-a");

    let row = sqlx::query!(
        "SELECT node_id, attempt_number, status, resolution \
         FROM execution_attempts WHERE id = $1",
        attempt.execution_attempt_id
    )
    .fetch_one(&pool)
    .await
    .expect("attempt row");
    assert_eq!(row.node_id, "node-a");
    assert_eq!(row.attempt_number, 1);
    assert_eq!(row.status, "pending");
    assert_eq!(row.resolution, "executed");
}

#[tokio::test]
async fn adaptive_expansion_apply_is_atomic_and_idempotent() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let run = create_run(&store, &seed, plan_for("graph")).await;
    let run_id = run.run_id;
    let parent = create_attempt(&store, run_id, "graph").await;
    store
        .mark_attempt_context_pending(
            &request_id("graph-context"),
            parent.execution_attempt_id,
            "Runtime graph execution completed; applying generated children.".to_string(),
        )
        .await
        .expect("parent context pending");

    let authored_config = serde_json::json!({
        "_athena_expansion": {"user_owned": true}, "threshold": 7
    });
    sqlx::query!(
        "UPDATE execution_attempts SET node_config = $2 WHERE id = $1",
        parent.execution_attempt_id,
        &authored_config
    )
    .execute(store.pool())
    .await
    .expect("authored marker-shaped config");

    let mut child = initial_attempt_spec("graph.child");
    child.parent_node_id = Some("graph".to_string());
    child.parent_attempt_id = Some(parent.execution_attempt_id);
    child.materialized_node = {
        let mut node = xt::leaf("graph.child");
        node.code_ref = serde_json::from_value(serde_json::json!({
            "repo_url": "github.com/acme/hydrated",
            "commit_sha": "exact-hydrated-commit",
        }))
        .unwrap();
        if let ExecutableNodeKind::Leaf(leaf) = &mut node.kind {
            leaf.block_key = "blocks/hydrated.py:child".to_string();
            leaf.language = "python".to_string();
            leaf.output_names = serde_json::from_value(serde_json::json!([])).unwrap();
        }
        for ancestor in &mut node.expansion_ancestry {
            ancestor.repo_url = node.code_ref.repo_url.clone();
            ancestor.commit_sha = node.code_ref.commit_sha.clone();
        }
        node.expansion_ancestry.last_mut().unwrap().resource_key =
            node.leaf().unwrap().block_key.clone();
        node.expansion_ancestry = serde_json::from_value(serde_json::json!([{
            "kind": "block",
            "repo_url": "github.com/acme/hydrated",
            "commit_sha": "exact-hydrated-commit",
            "resource_key": "blocks/hydrated.py:child",
        }]))
        .unwrap();
        node
    };
    child.status = AttemptStatus::Running;
    let failed = store
        .apply_attempt_expansion(
            &request_id("invalid-expansion"),
            AttemptExpansionApply {
                run_id,
                execution_attempt_id: parent.execution_attempt_id,
                child_attempts: vec![child.clone()],
                expansion_state: AttemptExpansionState::Call {
                    child_node_ids: vec!["graph.child".to_string()],
                    output_exprs: Default::default(),
                },
                effective_cache_key: Some("graph-cache".to_string()),
                running_message: "Waiting for generated children.".to_string(),
                admission: athena_core_control_service::store::ExpansionAdmission {
                    max_state_bytes: 1_000_000,
                },
            },
        )
        .await
        .expect_err("non-pre-execution child must roll back the expansion");
    assert!(matches!(failed, StoreError::Conflict(_)));
    assert_eq!(
        db_attempt_status(store.pool(), parent.execution_attempt_id).await,
        "context_pending"
    );
    let child_count = sqlx::query_scalar!(
        "SELECT COUNT(*)::bigint AS \"count!\" FROM execution_attempts \
         WHERE run_id = $1 AND node_id = 'graph.child'",
        run_id
    )
    .fetch_one(store.pool())
    .await
    .expect("child count after rollback");
    assert_eq!(child_count, 0);

    child.status = AttemptStatus::Pending;
    let request = request_id("valid-expansion");
    let expansion = AttemptExpansionApply {
        run_id,
        execution_attempt_id: parent.execution_attempt_id,
        child_attempts: vec![child],
        expansion_state: AttemptExpansionState::Call {
            child_node_ids: vec!["graph.child".to_string()],
            output_exprs: Default::default(),
        },
        effective_cache_key: Some("graph-cache".to_string()),
        running_message: "Waiting for generated children.".to_string(),
        admission: athena_core_control_service::store::ExpansionAdmission {
            max_state_bytes: 1_000_000,
        },
    };
    let applied = store
        .apply_attempt_expansion(&request, expansion.clone())
        .await
        .expect("apply expansion");
    assert!(!applied.idempotent_replay);
    assert_eq!(applied.attempt.status, AttemptStatus::Running);
    assert_eq!(
        applied.attempt.effective_cache_key.as_deref(),
        Some("graph-cache")
    );
    assert_eq!(applied.child_attempts.len(), 1);
    assert_eq!(
        applied.child_attempts[0].parent_attempt_id,
        Some(parent.execution_attempt_id)
    );
    assert_eq!(
        applied.child_attempts[0]
            .materialized_node
            .as_ref()
            .map(|node| node.code_ref.commit_sha.as_str()),
        Some("exact-hydrated-commit")
    );
    let expected_expansion_state = expansion.expansion_state.clone();
    assert_eq!(
        applied.attempt.expansion_state.as_ref(),
        Some(&expected_expansion_state)
    );

    assert_eq!(applied.attempt.node_config.as_ref(), Some(&authored_config));
    let restarted_store = PgCoreControlStore::new(store.pool().clone());
    let recovered = restarted_store
        .get_attempt(parent.execution_attempt_id)
        .await
        .unwrap();
    assert_eq!(recovered.expansion_state, applied.attempt.expansion_state);
    assert_eq!(recovered.node_config.as_ref(), Some(&authored_config));
    assert!(restarted_store
        .list_run_tick_attempts(run_id, None, 64)
        .await
        .unwrap()
        .attempts
        .iter()
        .any(
            |attempt| attempt.execution_attempt_id == parent.execution_attempt_id
                && athena_core_control::classify_materialized_run_attempt_tick(
                    attempt.materialized_node.as_ref(),
                    attempt.status,
                    attempt.pending_expansion.as_ref(),
                    attempt.expansion_state.as_ref(),
                ) == athena_core_control::RunAttemptTickAction::TickExpander
        ));

    let replay = store
        .apply_attempt_expansion(&request, expansion.clone())
        .await
        .expect("idempotent expansion replay");
    assert!(replay.idempotent_replay);
    assert_eq!(replay.child_attempts.len(), 1);
    assert_eq!(
        replay.child_attempts[0]
            .materialized_node
            .as_ref()
            .map(|node| node.code_ref.commit_sha.as_str()),
        Some("exact-hydrated-commit")
    );

    let mut competing = expansion;
    competing.child_attempts[0].materialized_node = {
        let mut node = xt::leaf("graph.child");
        node.code_ref = serde_json::from_value(serde_json::json!({
            "repo_url": "github.com/acme/competing",
            "commit_sha": "competing-commit",
        }))
        .unwrap();
        if let ExecutableNodeKind::Leaf(leaf) = &mut node.kind {
            leaf.block_key = "blocks/competing.py:child".to_string();
            leaf.language = "python".to_string();
            leaf.output_names = serde_json::from_value(serde_json::json!([])).unwrap();
        }
        for ancestor in &mut node.expansion_ancestry {
            ancestor.repo_url = node.code_ref.repo_url.clone();
            ancestor.commit_sha = node.code_ref.commit_sha.clone();
        }
        node.expansion_ancestry.last_mut().unwrap().resource_key =
            node.leaf().unwrap().block_key.clone();
        node.expansion_ancestry = serde_json::from_value(serde_json::json!([{
            "kind": "block",
            "repo_url": "github.com/acme/competing",
            "commit_sha": "competing-commit",
            "resource_key": "blocks/competing.py:child",
        }]))
        .unwrap();
        node
    };
    competing.expansion_state = AttemptExpansionState::Call {
        child_node_ids: vec!["graph.child".to_string()],
        output_exprs: std::collections::BTreeMap::from_iter([(
            "changed".to_string(),
            ValueExpression::Literal(LogicalValue::Bool(true)),
        )]),
    };
    competing.effective_cache_key = Some("competing-cache".to_string());
    competing.running_message = "Competing expansion must not win.".to_string();
    let conflict = store
        .apply_attempt_expansion(&request_id("competing-expansion"), competing)
        .await
        .expect_err("a different request cannot replace committed expansion state or children");
    assert!(matches!(conflict, StoreError::Conflict(_)));
    assert!(conflict
        .to_string()
        .contains("already has a committed expansion"));

    let parent_after_conflict = store
        .get_attempt(parent.execution_attempt_id)
        .await
        .expect("parent after competing expansion");
    assert_eq!(
        parent_after_conflict.effective_cache_key.as_deref(),
        Some("graph-cache")
    );
    assert_eq!(
        parent_after_conflict.expansion_state.as_ref(),
        Some(&expected_expansion_state)
    );
    let child_after_conflict = store
        .list_run_attempts(run_id)
        .await
        .expect("children after competing expansion")
        .into_iter()
        .find(|attempt| attempt.node_id == "graph.child")
        .expect("committed child still exists");
    assert_eq!(
        child_after_conflict
            .materialized_node
            .as_ref()
            .map(|node| node.code_ref.commit_sha.as_str()),
        Some("exact-hydrated-commit")
    );
}

#[tokio::test]
async fn attempt_insert_boundary_enforces_expander_ancestry() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let run = create_run(&store, &seed, plan_for("graph")).await;
    let run_id = run.run_id;
    let parent = create_attempt(&store, run_id, "graph").await;
    store
        .mark_attempt_context_pending(
            &request_id("ancestry-context"),
            parent.execution_attempt_id,
            "Runtime graph context is ready.".to_string(),
        )
        .await
        .expect("parent context pending");

    let mut child = initial_attempt_spec("graph.child");
    child.parent_node_id = Some("graph".to_string());
    child.parent_attempt_id = Some(parent.execution_attempt_id);
    child.materialized_node = {
        let mut node = xt::expander(
            "graph.child",
            ExecutableExpander::Branch {
                condition: athena_core_control::workflow_model::ValueExpression::Literal(
                    LogicalValue::Bool(true),
                ),
                then_ir: xt::empty_ir(),
                else_ir: None,
            },
        );
        node.code_ref = serde_json::from_value(serde_json::json!({
            "repo_url": "github.com/acme/child",
            "commit_sha": "child-commit",
        }))
        .unwrap();
        for ancestor in &mut node.expansion_ancestry {
            ancestor.repo_url = node.code_ref.repo_url.clone();
            ancestor.commit_sha = node.code_ref.commit_sha.clone();
        }
        node.expansion_ancestry = serde_json::from_value(serde_json::json!([{
            "kind": "workflow",
            "repo_url": "github.com/acme/root",
            "commit_sha": "root-commit",
            "resource_key": "workflows/root.py:root",
        }, {
            "kind": "workflow",
            "repo_url": "github.com/acme/child",
            "commit_sha": "child-commit",
            "resource_key": "workflows/child.py:child",
        }]))
        .unwrap();
        node
    };

    child.materialized_node.expansion_ancestry = (0..512)
        .map(|index| {
            athena_core_control::ExpansionIdentity::workflow(
                &child.materialized_node.code_ref,
                &format!("workflows/ancestor_{index}.py:run"),
            )
            .unwrap()
        })
        .collect();
    let mut cyclic = child.clone();
    cyclic
        .materialized_node
        .expansion_ancestry
        .push(cyclic.materialized_node.expansion_ancestry[0].clone());

    let error = store
        .apply_attempt_expansion(
            &request_id("ancestry-boundary"),
            AttemptExpansionApply {
                run_id,
                execution_attempt_id: parent.execution_attempt_id,
                child_attempts: vec![cyclic],
                expansion_state: AttemptExpansionState::Call {
                    child_node_ids: vec!["graph.child".to_string()],
                    output_exprs: Default::default(),
                },
                effective_cache_key: None,
                running_message: "Waiting for generated children.".to_string(),
                admission: athena_core_control_service::store::ExpansionAdmission {
                    max_state_bytes: 1_000_000,
                },
            },
        )
        .await
        .expect_err("the write boundary rejects an exact cycle");
    assert!(matches!(error, StoreError::Validation(_)));
    assert!(
        error
            .to_string()
            .contains("duplicate expansion_ancestry identity"),
        "{error}"
    );

    let parent = store
        .get_attempt(parent.execution_attempt_id)
        .await
        .expect("parent after rejected child insert");
    assert_eq!(parent.status, AttemptStatus::ContextPending);
    assert!(parent.expansion_state.as_ref().is_none());
    assert!(store
        .list_run_attempts(run_id)
        .await
        .expect("attempts after rejected child insert")
        .into_iter()
        .all(|attempt| attempt.node_id != "graph.child"));
    let accepted = store
        .apply_attempt_expansion(
            &request_id("deep-ancestry"),
            AttemptExpansionApply {
                run_id,
                execution_attempt_id: parent.execution_attempt_id,
                child_attempts: vec![child],
                expansion_state: AttemptExpansionState::Call {
                    child_node_ids: vec!["graph.child".into()],
                    output_exprs: Default::default(),
                },
                effective_cache_key: None,
                running_message: "Deep expansion".into(),
                admission: athena_core_control_service::store::ExpansionAdmission {
                    max_state_bytes: 1_000_000,
                },
            },
        )
        .await
        .expect("distinct ancestry has no platform depth ceiling");
    assert_eq!(
        accepted.child_attempts[0]
            .materialized_node
            .as_ref()
            .unwrap()
            .expansion_ancestry
            .len(),
        512
    );
}

#[tokio::test]
async fn adaptive_expansion_rejects_fresh_child_node_id_collisions() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let run = create_run(
        &store,
        &seed,
        xt::workflow(std::collections::BTreeMap::from([
            ("graph".into(), xt::leaf("graph")),
            ("graph.child".into(), xt::leaf("graph.child")),
        ])),
    )
    .await;
    let run_id = run.run_id;
    let parent = create_attempt(&store, run_id, "graph").await;
    let existing_child = create_attempt(&store, run_id, "graph.child").await;
    store
        .mark_attempt_context_pending(
            &request_id("collision-context"),
            parent.execution_attempt_id,
            "Runtime graph execution completed; applying generated children.".to_string(),
        )
        .await
        .expect("parent context pending");

    let mut child = initial_attempt_spec("graph.child");
    child.parent_node_id = Some("graph".to_string());
    child.parent_attempt_id = Some(parent.execution_attempt_id);
    let conflict = store
        .apply_attempt_expansion(
            &request_id("child-collision"),
            AttemptExpansionApply {
                run_id,
                execution_attempt_id: parent.execution_attempt_id,
                child_attempts: vec![child],
                expansion_state: AttemptExpansionState::Call {
                    child_node_ids: vec!["graph.child".to_string()],
                    output_exprs: Default::default(),
                },
                effective_cache_key: None,
                running_message: "Waiting for generated children.".to_string(),
                admission: athena_core_control_service::store::ExpansionAdmission {
                    max_state_bytes: 1_000_000,
                },
            },
        )
        .await
        .expect_err("a fresh expansion cannot reuse an existing run node id");
    assert!(matches!(conflict, StoreError::Conflict(_)));
    assert!(conflict
        .to_string()
        .contains("child node ids already exist"));

    let parent_after_conflict = store
        .get_attempt(parent.execution_attempt_id)
        .await
        .expect("parent after child collision");
    assert_eq!(parent_after_conflict.status, AttemptStatus::ContextPending);
    assert!(parent_after_conflict.expansion_state.as_ref().is_none());
    let child_after_conflict = store
        .get_attempt(existing_child.execution_attempt_id)
        .await
        .expect("existing child after collision");
    assert_eq!(child_after_conflict.parent_attempt_id, None);
}

#[tokio::test]
async fn loop_expansion_advances_one_iteration_and_fences_competing_writers() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let run = create_run(&store, &seed, plan_for("loop")).await;
    let run_id = run.run_id;
    let parent = create_attempt(&store, run_id, "loop").await;
    store
        .mark_attempt_context_pending(
            &request_id("loop-context"),
            parent.execution_attempt_id,
            "Loop context is ready.".to_string(),
        )
        .await
        .expect("parent context pending");

    let expansion_for = |iteration: u64, child_node_id: &str, candidate: &str| {
        let mut child = initial_attempt_spec(child_node_id);
        child.parent_node_id = Some("loop".to_string());
        child.parent_attempt_id = Some(parent.execution_attempt_id);
        if let ExecutableNodeKind::Leaf(leaf) = &mut child.materialized_node.kind {
            leaf.config
                .insert("candidate".into(), serde_json::json!(candidate));
        }
        AttemptExpansionApply {
            run_id,
            execution_attempt_id: parent.execution_attempt_id,
            child_attempts: vec![child],
            expansion_state: AttemptExpansionState::Loop {
                iteration,
                child_node_ids: vec![child_node_id.to_string()],
                output_exprs: Default::default(),
                next_state: std::collections::BTreeMap::from_iter([(
                    "next_iteration".to_string(),
                    ValueExpression::Literal(LogicalValue::Integer((iteration + 1).to_string())),
                )]),
            },
            effective_cache_key: Some(format!("loop-{candidate}")),
            running_message: format!("Expanded loop iteration {iteration} for {candidate}."),
            admission: athena_core_control_service::store::ExpansionAdmission {
                max_state_bytes: 1_000_000,
            },
        }
    };

    let invalid_initial = expansion_for(1, "loop/iter_1/too_early", "too-early");
    let invalid_initial_error = store
        .apply_attempt_expansion(
            &request_id("loop-invalid-initial-iteration"),
            invalid_initial,
        )
        .await
        .expect_err("a loop must commit iteration zero first");
    assert!(matches!(invalid_initial_error, StoreError::Conflict(_)));
    assert!(invalid_initial_error
        .to_string()
        .contains("must begin at iteration 0"));

    let iteration_zero_request = request_id("loop-iteration-zero");
    let iteration_zero = expansion_for(0, "loop/iter_0/child", "iteration-zero");
    let applied_zero = store
        .apply_attempt_expansion(&iteration_zero_request, iteration_zero.clone())
        .await
        .expect("commit loop iteration zero");
    assert!(!applied_zero.idempotent_replay);
    assert_eq!(applied_zero.child_attempts.len(), 1);
    assert_eq!(applied_zero.child_attempts[0].node_id, "loop/iter_0/child");

    let candidate_a_request = request_id("loop-iteration-one-a");
    let candidate_b_request = request_id("loop-iteration-one-b");
    let candidate_a = expansion_for(1, "loop/iter_1/child_a", "iteration-one-a");
    let candidate_b = expansion_for(1, "loop/iter_1/child_b", "iteration-one-b");
    let candidate_a_future =
        store.apply_attempt_expansion(&candidate_a_request, candidate_a.clone());
    let candidate_b_future =
        store.apply_attempt_expansion(&candidate_b_request, candidate_b.clone());
    let (candidate_a_result, candidate_b_result) =
        tokio::join!(candidate_a_future, candidate_b_future);

    assert_ne!(
        candidate_a_result.is_ok(),
        candidate_b_result.is_ok(),
        "exactly one same-generation writer must commit"
    );
    let (
        winner_request,
        winner_expansion,
        winner_outcome,
        losing_result,
        winning_child_id,
        losing_child_id,
    ) = if let Ok(outcome) = &candidate_a_result {
        (
            &candidate_a_request,
            &candidate_a,
            outcome,
            &candidate_b_result,
            "loop/iter_1/child_a",
            "loop/iter_1/child_b",
        )
    } else {
        (
            &candidate_b_request,
            &candidate_b,
            candidate_b_result
                .as_ref()
                .expect("candidate B wins when candidate A conflicts"),
            &candidate_a_result,
            "loop/iter_1/child_b",
            "loop/iter_1/child_a",
        )
    };
    assert!(!winner_outcome.idempotent_replay);
    assert_eq!(winner_outcome.child_attempts.len(), 1);
    assert_eq!(winner_outcome.child_attempts[0].node_id, winning_child_id);
    assert!(matches!(losing_result, Err(StoreError::Conflict(_))));
    assert!(losing_result
        .as_ref()
        .expect_err("same-generation competitor must conflict")
        .to_string()
        .contains("already has a committed expansion"));

    let replay = store
        .apply_attempt_expansion(winner_request, winner_expansion.clone())
        .await
        .expect("exact iteration-one request replays");
    assert!(replay.idempotent_replay);
    assert_eq!(replay.child_attempts.len(), 1);
    assert_eq!(replay.child_attempts[0].node_id, winning_child_id);

    let skipped_iteration = expansion_for(3, "loop/iter_3/child", "skipped");
    let skipped = store
        .apply_attempt_expansion(&request_id("loop-skipped-iteration"), skipped_iteration)
        .await
        .expect_err("a loop cannot skip from iteration one to iteration three");
    assert!(matches!(skipped, StoreError::Conflict(_)));
    assert!(skipped
        .to_string()
        .contains("already has a committed expansion"));

    let parent_after_conflicts = store
        .get_attempt(parent.execution_attempt_id)
        .await
        .expect("parent after loop competitors");
    assert_eq!(parent_after_conflicts.status, AttemptStatus::Running);
    assert_eq!(
        parent_after_conflicts.effective_cache_key,
        winner_expansion.effective_cache_key
    );
    assert_eq!(
        parent_after_conflicts.expansion_state.as_ref(),
        Some(&winner_expansion.expansion_state)
    );

    let mut committed_child_ids = store
        .list_run_attempts(run_id)
        .await
        .expect("loop attempts after competing writers")
        .into_iter()
        .filter(|attempt| attempt.parent_attempt_id == Some(parent.execution_attempt_id))
        .map(|attempt| attempt.node_id)
        .collect::<Vec<_>>();
    committed_child_ids.sort();
    let mut expected_child_ids = vec![
        "loop/iter_0/child".to_string(),
        winning_child_id.to_string(),
    ];
    expected_child_ids.sort();
    assert_eq!(committed_child_ids, expected_child_ids);
    assert!(!committed_child_ids
        .iter()
        .any(|node_id| node_id == losing_child_id || node_id == "loop/iter_3/child"));
}

// (b) Happy-path transition chain, asserting the DB status string after each step.
#[tokio::test]
async fn attempt_transition_happy_path() {
    let Some(store) = connect_store().await else {
        return;
    };
    let pool = store.pool().clone();
    let seed = seed(&pool).await;
    let (run_id, attempt_id) = placed_attempt(&store, &seed).await;
    assert_eq!(
        db_attempt_status(&pool, attempt_id).await,
        "pending_placement"
    );
    sqlx::query!(
        "UPDATE execution_attempts SET error_message = 'Waiting for runner capacity' WHERE id = $1",
        attempt_id,
    )
    .execute(&pool)
    .await
    .expect("seed placement status message");

    let dispatched = store
        .claim_attempt_dispatch(
            &request_id("dispatch"),
            attempt_id,
            dispatch_claim("happy", &seed),
        )
        .await
        .expect("claim dispatch");
    let AttemptDispatchOutcome::Claimed {
        attempt: dispatched_attempt,
        resource_allocation: dispatched_allocation,
    } = dispatched
    else {
        panic!("expected claimed dispatch, got {dispatched:?}")
    };
    assert_eq!(dispatched_attempt.status, AttemptStatus::Dispatched);
    assert_eq!(dispatched_allocation, None);
    assert_eq!(
        store
            .get_attempt(attempt_id)
            .await
            .expect("read resource-free attempt")
            .resource_allocation,
        None
    );
    assert_eq!(db_attempt_status(&pool, attempt_id).await, "dispatched");
    assert_eq!(
        store
            .get_attempt(attempt_id)
            .await
            .expect("read dispatched attempt message")
            .error_message,
        None,
        "dispatch without a message clears the placement explanation"
    );
    sqlx::query!(
        "UPDATE execution_attempts SET error_message = 'Runner accepted dispatch' WHERE id = $1",
        attempt_id,
    )
    .execute(&pool)
    .await
    .expect("seed dispatch status message");

    let running = store
        .transition_attempt_status(
            &request_id("running"),
            run_id,
            "node-a",
            1,
            AttemptStatus::Dispatched,
            AttemptStatus::Running,
            empty_status_update(),
        )
        .await
        .expect("transition to running");
    assert_eq!(running.status, AttemptStatus::Running);
    assert_eq!(db_attempt_status(&pool, attempt_id).await, "running");
    assert_eq!(
        store
            .get_attempt(attempt_id)
            .await
            .expect("read running attempt message")
            .error_message,
        None,
        "running without a message clears the dispatch explanation"
    );

    let succeeded = store
        .transition_attempt_status(
            &request_id("succeeded"),
            run_id,
            "node-a",
            1,
            AttemptStatus::Running,
            AttemptStatus::Succeeded,
            empty_status_update(),
        )
        .await
        .expect("transition to succeeded");
    assert_eq!(succeeded.status, AttemptStatus::Succeeded);
    assert_eq!(db_attempt_status(&pool, attempt_id).await, "succeeded");

    let persisted = sqlx::query!(
        r#"
        SELECT execution_attempt_id
        FROM events
        WHERE run_id = $1
          AND event_type = 'attempt_status'
          AND node_id = 'node-a'
          AND payload->>'status' = 'succeeded'
        ORDER BY run_sequence DESC
        LIMIT 1
        "#,
        run_id,
    )
    .fetch_one(&pool)
    .await
    .expect("read persisted successful step event");
    assert_eq!(persisted.execution_attempt_id, Some(attempt_id));
}

#[tokio::test]
async fn terminal_paths_preserve_placement_history_and_release_live_capacity() {
    let Some(store) = connect_store().await else {
        return;
    };
    for trigger in ["callback", "release", "startup", "reconnect", "unconfirmed"] {
        let seed = seed(store.pool()).await;
        sqlx::query!(
            "UPDATE compute_endpoint_backends SET backend = 'docker' WHERE id = $1",
            seed.compute_endpoint_backend_id
        )
        .execute(store.pool())
        .await
        .unwrap();
        let (run_id, attempt_id) = placed_attempt(&store, &seed).await;
        let mut claim = dispatch_claim(trigger, &seed);
        claim.execution_backend = athena_core_control::discovery_model::ExecutionBackend::Docker;
        claim.workspace_id = Some(seed.workspace_id);
        claim.node_environment =
            Some(serde_json::json!({"resources": {"cpu": "1", "memory": "1Gi"}}));
        claim.runner_capabilities = RunnerCapabilities::Docker {
            cpu_millicores: 1_000,
            memory_bytes: 1024 * 1024 * 1024,
            gpus: vec![],
        };
        claim.lease_expires_at = Some(chrono::Utc::now() + chrono::Duration::seconds(60));
        store
            .claim_attempt_dispatch(&request_id(trigger), attempt_id, claim)
            .await
            .unwrap();
        let observed_at = chrono::Utc::now();
        sqlx::query!(
            "UPDATE execution_attempts SET backend_handle = $2, system_retry_count = system_retry_limit, \
             claimed_at = $3 WHERE id = $1",
            attempt_id, serde_json::json!({"container_id": "retained-container"}),
            observed_at - chrono::Duration::seconds(120),
        ).execute(store.pool()).await.unwrap();
        if trigger != "startup" {
            store
                .transition_attempt_status(
                    &request_id("history-running"),
                    run_id,
                    "node-a",
                    1,
                    AttemptStatus::Dispatched,
                    AttemptStatus::Running,
                    empty_status_update(),
                )
                .await
                .unwrap();
        }
        let before = store.get_attempt(attempt_id).await.unwrap();
        assert!(before.resource_allocation.is_some());
        let callback = AttemptCallbackCommit {
            identity: action_callback_identity(
                trigger,
                attempt_id,
                seed.compute_endpoint_id,
                seed.compute_endpoint_backend_id,
                seed.connection_generation,
            ),
            kind: RuntimeCallbackKind::BlockFailed,
            completion: None,
            failure: Some(athena_core_control_service::store::AttemptCallbackFailure {
                failure: athena_core_control::Failure::known(
                    athena_core_control::FailureKind::Internal,
                    "block_failed",
                    "terminal history fixture".to_string(),
                ),
                traceback: String::new(),
            }),
        };
        match trigger {
            "callback" => {
                let id = request_id("history-callback");
                store
                    .commit_attempt_callback(
                        |output| output.value.validate("output"),
                        &id,
                        callback.clone(),
                    )
                    .await
                    .unwrap();
                assert!(
                    store
                        .commit_attempt_callback(
                            |output| output.value.validate("output"),
                            &id,
                            callback.clone()
                        )
                        .await
                        .unwrap()
                        .idempotent_replay
                );
            }
            "release" => {
                let id = request_id("history-release");
                let release = AttemptClaimRelease {
                    identity: ActionAttemptIdentity {
                        execution_attempt_id: attempt_id,
                        compute_endpoint_id: seed.compute_endpoint_id,
                        compute_endpoint_backend_id: seed.compute_endpoint_backend_id,

                        dispatch_id: format!("dispatch-{trigger}"),
                        capability: ActionAttemptCapability::new(format!("token-{trigger}"))
                            .unwrap(),
                    },
                    reason: "system retry exhausted".to_string(),
                    retryable: true,
                    details: None,
                    observed_at,
                };
                store
                    .release_attempt_claim(&id, attempt_id, release.clone())
                    .await
                    .unwrap();
                assert!(
                    store
                        .release_attempt_claim(&id, attempt_id, release)
                        .await
                        .unwrap()
                        .idempotent_replay
                );
            }
            "startup" | "reconnect" | "unconfirmed" => {
                if trigger == "unconfirmed" {
                    store
                        .request_run_kill(&request_id("history-kill"), run_id)
                        .await
                        .unwrap();
                }
                if trigger != "startup" {
                    expire_attempt_ownership(store.pool(), attempt_id, observed_at).await;
                }
                let outcome = store
                    .sweep_attempt_deadlines(
                        &request_id("history-sweep"),
                        seed.lab_id,
                        observed_at,
                        30,
                    )
                    .await
                    .unwrap();
                assert_eq!(outcome.progress_count, 1, "{trigger}");
                assert_eq!(
                    store
                        .sweep_attempt_deadlines(
                            &request_id("history-sweep-replay"),
                            seed.lab_id,
                            observed_at,
                            30
                        )
                        .await
                        .unwrap()
                        .progress_count,
                    0
                );
            }
            _ => unreachable!(),
        }
        let after = store.get_attempt(attempt_id).await.unwrap();
        assert_eq!(after.status, AttemptStatus::Failed, "{trigger}");
        assert!(after.completed_at.is_some());
        assert!(after.dispatch_id.is_none());
        assert!(after.lease_expires_at.is_none());
        assert!(after.pending_expansion.is_none());
        assert_eq!(after.workspace_id, before.workspace_id, "{trigger}");
        assert_eq!(after.compute_pool_id, before.compute_pool_id, "{trigger}");
        assert_eq!(
            after.compute_endpoint_id, before.compute_endpoint_id,
            "{trigger}"
        );
        assert_eq!(
            after.compute_endpoint_backend_id, before.compute_endpoint_backend_id,
            "{trigger}"
        );
        assert_eq!(
            after.execution_backend, before.execution_backend,
            "{trigger}"
        );
        assert_eq!(
            after.claimed_connection_generation, before.claimed_connection_generation,
            "{trigger}"
        );
        assert_eq!(after.claimed_at, before.claimed_at, "{trigger}");
        assert_eq!(after.backend_handle, before.backend_handle, "{trigger}");
        assert_eq!(
            after.resource_allocation, before.resource_allocation,
            "{trigger}"
        );
        assert_eq!(
            db_dispatch_identity(store.pool(), attempt_id).await,
            (None, None, before.claimed_connection_generation)
        );
        let terminal_events = sqlx::query_scalar!(
            "SELECT COUNT(*) AS \"count!\" FROM events WHERE execution_attempt_id = $1 \
             AND event_type = 'attempt_status' AND payload->>'status' = 'failed'",
            attempt_id
        )
        .fetch_one(store.pool())
        .await
        .unwrap();
        assert_eq!(terminal_events, 1, "{trigger}");
        let stale = store
            .commit_attempt_callback(
                |output| output.value.validate("output"),
                &request_id("history-stale"),
                callback,
            )
            .await
            .unwrap();
        assert!(!stale.changed);
        assert_eq!(
            store
                .count_active_attempts(
                    athena_core_control_service::store::ActiveAttemptCountFilter {
                        compute_endpoint_id: Some(seed.compute_endpoint_id),
                        connection_generation: Some(seed.connection_generation),
                        compute_endpoint_backend_id: Some(seed.compute_endpoint_backend_id),
                        compute_pool_id: None,
                    }
                )
                .await
                .unwrap(),
            0
        );
        // Reclaim the entire CPU/memory budget. Retained allocation is history,
        // so the authoritative allocation query must exclude the terminal row.
        let (_, next_attempt_id) = placed_attempt(&store, &seed).await;
        let mut next_claim = dispatch_claim("history-next", &seed);
        next_claim.execution_backend =
            athena_core_control::discovery_model::ExecutionBackend::Docker;
        next_claim.node_environment = before.node_environment;
        next_claim.runner_capabilities = RunnerCapabilities::Docker {
            cpu_millicores: 1_000,
            memory_bytes: 1024 * 1024 * 1024,
            gpus: vec![],
        };
        store
            .claim_attempt_dispatch(&request_id("history-next"), next_attempt_id, next_claim)
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn docker_resource_claim_persists_selected_gpu_uuid_lease() {
    let Some(store) = connect_store().await else {
        return;
    };
    let pool = store.pool().clone();
    let seed = seed(&pool).await;
    sqlx::query!(
        "UPDATE compute_endpoint_backends SET backend = 'docker' WHERE id = $1",
        seed.compute_endpoint_backend_id
    )
    .execute(&pool)
    .await
    .expect("configure Docker endpoint backend");
    let (_, attempt_id) = placed_attempt(&store, &seed).await;
    let environment = serde_json::json!({
        "resources": {
            "cpu": "1",
            "memory": "2Gi",
            "shared_memory": "8Gi",
            "gpu": 1,
            "gpu_memory": "16Gi",
            "accelerator_class": "nvidia-l4"
        }
    });
    let capabilities = RunnerCapabilities::Docker {
        cpu_millicores: 1_000,
        memory_bytes: 2 * 1024 * 1024 * 1024,
        gpus: vec![
            DockerGpuCapability {
                id: "GPU-b".to_string(),
                accelerator_class: "nvidia-l4".to_string(),
                memory_bytes: 24 * 1024 * 1024 * 1024,
            },
            DockerGpuCapability {
                id: "GPU-a".to_string(),
                accelerator_class: "nvidia-l4".to_string(),
                memory_bytes: 24 * 1024 * 1024 * 1024,
            },
        ],
    };
    let mut claim = dispatch_claim("docker-resources", &seed);
    claim.execution_backend = athena_core_control::discovery_model::ExecutionBackend::Docker;
    claim.node_environment = Some(environment.clone());
    claim.runner_capabilities = capabilities.clone();

    let claim_request_id = request_id("docker-resource-claim");
    let dispatched = store
        .claim_attempt_dispatch(&claim_request_id, attempt_id, claim.clone())
        .await
        .expect("claim Docker resource lease");
    let AttemptDispatchOutcome::Claimed {
        attempt: dispatched_attempt,
        resource_allocation: dispatched_allocation,
    } = dispatched
    else {
        panic!("expected claimed dispatch, got {dispatched:?}")
    };
    assert_eq!(dispatched_attempt.status, AttemptStatus::Dispatched);
    let expected = resource_allocation(serde_json::json!({
        "version": 1,
        "backend": "docker",
        "cpu_millicores": 1_000,
        "memory_bytes": 2 * 1024 * 1024 * 1024_u64,
        "shared_memory_bytes": 8 * 1024 * 1024 * 1024_u64,
        "gpu": 1,
        "docker_gpu_ids": ["GPU-a"]
    }));
    assert_eq!(dispatched_allocation, Some(expected.clone()));
    let replay = store
        .claim_attempt_dispatch(&claim_request_id, attempt_id, claim)
        .await
        .expect("replay Docker resource lease");
    let AttemptDispatchOutcome::Claimed {
        attempt: replay_attempt,
        resource_allocation: replay_allocation,
    } = replay
    else {
        panic!("expected claimed dispatch, got {replay:?}")
    };
    assert!(replay_attempt.idempotent_replay);
    assert_eq!(replay_allocation, Some(expected.clone()));
    assert_eq!(
        store
            .get_attempt(attempt_id)
            .await
            .expect("read claimed attempt")
            .resource_allocation,
        Some(expected)
    );

    let (_, competing_attempt_id) = placed_attempt(&store, &seed).await;
    let mut competing_claim = dispatch_claim("docker-resources-competing", &seed);
    competing_claim.execution_backend =
        athena_core_control::discovery_model::ExecutionBackend::Docker;
    competing_claim.node_environment = Some(environment);
    competing_claim.runner_capabilities = capabilities;
    let error = store
        .claim_attempt_dispatch(
            &request_id("docker-resource-competing-claim"),
            competing_attempt_id,
            competing_claim,
        )
        .await
        .expect("resource deferral");
    assert!(matches!(
        error,
        AttemptDispatchOutcome::Deferred(AttemptDispatchDeferral::ResourceIneligible { reason })
            if reason == "docker_cpu_capacity_exhausted"
    ));
    let competing_attempt = store
        .get_attempt(competing_attempt_id)
        .await
        .expect("read competing attempt");
    assert_eq!(competing_attempt.status, AttemptStatus::PendingPlacement);
    assert_eq!(competing_attempt.resource_allocation, None);
}

#[tokio::test]
async fn ineligible_resource_claims_leave_attempts_pending_without_allocations() {
    let Some(store) = connect_store().await else {
        return;
    };
    let pool = store.pool().clone();
    let seed = seed(&pool).await;
    let l4_profile = KubernetesAcceleratorProfile {
        name: "l4".to_string(),
        accelerator_class: "nvidia-l4".to_string(),
        gpu_memory_bytes: 20 * 1024 * 1024 * 1024,
        default: true,
    };
    let cases = vec![
        (
            "docker",
            serde_json::json!({"resources": {"ephemeral_storage": "16Gi"}}),
            RunnerCapabilities::Docker {
                cpu_millicores: 4_000,
                memory_bytes: 16 * 1024 * 1024 * 1024,
                gpus: Vec::new(),
            },
            "docker_ephemeral_storage_unsupported",
        ),
        (
            "kubernetes",
            serde_json::json!({
                "resources": {
                    "gpu": 1,
                    "gpu_memory": "16Gi",
                    "accelerator_class": "nvidia-a100"
                }
            }),
            RunnerCapabilities::Kubernetes {
                accelerator_profiles: vec![l4_profile.clone()],
            },
            "kubernetes_accelerator_profile_unsupported",
        ),
        (
            "kubernetes",
            serde_json::json!({
                "resources": {
                    "gpu": 1,
                    "gpu_memory": "24Gi",
                    "accelerator_class": "nvidia-l4"
                }
            }),
            RunnerCapabilities::Kubernetes {
                accelerator_profiles: vec![l4_profile],
            },
            "kubernetes_gpu_memory_unsupported",
        ),
    ];

    for (index, (backend, environment, capabilities, reason)) in cases.into_iter().enumerate() {
        match backend {
            "docker" => {
                sqlx::query!(
                    "UPDATE compute_endpoint_backends SET backend = 'docker' WHERE id = $1",
                    seed.compute_endpoint_backend_id
                )
                .execute(&pool)
                .await
                .expect("configure Docker endpoint backend");
            }
            "kubernetes" => {
                sqlx::query!(
                    "UPDATE compute_endpoint_backends SET backend = 'kubernetes' WHERE id = $1",
                    seed.compute_endpoint_backend_id
                )
                .execute(&pool)
                .await
                .expect("configure Kubernetes endpoint backend");
            }
            _ => unreachable!("test owns its backend cases"),
        }
        let (_, attempt_id) = placed_attempt(&store, &seed).await;
        let tag = format!("ineligible-resources-{index}");
        let mut claim = dispatch_claim(&tag, &seed);
        claim.execution_backend =
            athena_core_control::discovery_model::ExecutionBackend::parse(backend)
                .expect("test backend");
        claim.node_environment = Some(environment);
        claim.runner_capabilities = capabilities;

        let error = store
            .claim_attempt_dispatch(&request_id(&tag), attempt_id, claim)
            .await
            .expect("resource deferral");
        assert!(matches!(
            error,
            AttemptDispatchOutcome::Deferred(AttemptDispatchDeferral::ResourceIneligible { reason: actual })
                if actual == reason
        ));
        let attempt = store
            .get_attempt(attempt_id)
            .await
            .expect("read rejected attempt");
        assert_eq!(attempt.status, AttemptStatus::PendingPlacement);
        assert_eq!(attempt.resource_allocation, None);
    }
}

#[tokio::test]
async fn kubernetes_resource_claim_persists_selected_profile() {
    let Some(store) = connect_store().await else {
        return;
    };
    let pool = store.pool().clone();
    let seed = seed(&pool).await;
    sqlx::query!(
        "UPDATE compute_endpoints SET kind = 'runner', kubernetes_config = $2 WHERE id = $1",
        seed.compute_endpoint_id,
        serde_json::json!({"cluster": "https://cluster.example", "namespace": "compute", "namespace_uid":"00000000-0000-4000-8000-000000000001", "accelerator_placements": {"l4":{"resource_name":"nvidia.com/gpu"}}}),
    ).execute(&pool).await.unwrap();
    sqlx::query!(
        "UPDATE compute_endpoint_backends SET backend = 'kubernetes' WHERE id = $1",
        seed.compute_endpoint_backend_id
    )
    .execute(&pool)
    .await
    .expect("configure Kubernetes endpoint backend");
    let (_, attempt_id) = placed_attempt(&store, &seed).await;
    let mut claim = dispatch_claim(&format!("kubernetes-resources-{}", Uuid::new_v4()), &seed);
    claim.execution_backend = athena_core_control::discovery_model::ExecutionBackend::Kubernetes;
    claim.node_environment = Some(serde_json::json!({
        "resources": {
            "cpu": "1500m",
            "memory": "4Gi",
            "shared_memory": "8Gi",
            "ephemeral_storage": "16Gi",
            "gpu": 2,
            "gpu_memory": "16Gi",
            "accelerator_class": "nvidia-l4"
        }
    }));
    claim.runner_capabilities = RunnerCapabilities::Kubernetes {
        accelerator_profiles: vec![KubernetesAcceleratorProfile {
            name: "l4".to_string(),
            accelerator_class: "nvidia-l4".to_string(),
            gpu_memory_bytes: 24 * 1024 * 1024 * 1024,
            default: true,
        }],
    };

    let dispatched = store
        .claim_attempt_dispatch(&request_id("kubernetes-resource-claim"), attempt_id, claim)
        .await
        .expect("claim Kubernetes resource profile");
    let AttemptDispatchOutcome::Claimed {
        attempt: dispatched_attempt,
        resource_allocation: _,
    } = dispatched
    else {
        panic!("expected claimed dispatch, got {dispatched:?}")
    };
    assert_eq!(dispatched_attempt.status, AttemptStatus::Dispatched);
    assert_eq!(
        store
            .get_attempt(attempt_id)
            .await
            .expect("read claimed attempt")
            .resource_allocation,
        Some(resource_allocation(serde_json::json!({
            "version": 1,
            "backend": "kubernetes",
            "cpu_millicores": 1_500,
            "memory_bytes": 4 * 1024 * 1024 * 1024_u64,
            "shared_memory_bytes": 8 * 1024 * 1024 * 1024_u64,
            "ephemeral_storage_bytes": 16 * 1024 * 1024 * 1024_u64,
            "gpu": 2,
            "kubernetes_profile": "l4"
        })))
    );
}

#[tokio::test]
async fn attempt_command_lock_order_prevents_run_attempt_idempotency_deadlock() {
    let Some(store) = connect_store().await else {
        return;
    };
    let observer = store.pool().clone();
    let seed = seed(&observer).await;
    let (run_id, attempt_id) = placed_attempt(&store, &seed).await;
    store
        .claim_attempt_dispatch(
            &request_id("deadlock-dispatch"),
            attempt_id,
            dispatch_claim("deadlock", &seed),
        )
        .await
        .expect("claim deadlock fixture");

    let blocker_pool = connect_named_pool("athena-lock-blocker").await;
    let mut blocker = blocker_pool.begin().await.expect("begin attempt blocker");
    sqlx::query_scalar!(
        "SELECT id FROM execution_attempts WHERE id = $1 FOR UPDATE",
        attempt_id,
    )
    .fetch_one(&mut *blocker)
    .await
    .expect("lock attempt fixture");

    let transition_pool = connect_named_pool("athena-lock-transition").await;
    let transition_store = PgCoreControlStore::new(transition_pool);
    let transition_request_id = request_id("deadlock-transition");
    let transition = tokio::spawn(async move {
        transition_store
            .transition_attempt_status(
                &transition_request_id,
                run_id,
                "node-a",
                1,
                AttemptStatus::Dispatched,
                AttemptStatus::Running,
                empty_status_update(),
            )
            .await
    });
    wait_for_database_lock(&observer, "athena-lock-transition").await;

    let competing_pool = connect_named_pool("athena-lock-competitor").await;
    let competing = tokio::spawn(async move {
        let mut tx = competing_pool.begin().await?;
        sqlx::query_scalar!("SELECT id FROM runs WHERE id = $1 FOR UPDATE", run_id)
            .fetch_one(&mut *tx)
            .await?;
        sqlx::query_scalar!(
            "SELECT id FROM execution_attempts WHERE id = $1 FOR UPDATE",
            attempt_id,
        )
        .fetch_one(&mut *tx)
        .await?;
        tx.commit().await
    });
    wait_for_database_lock(&observer, "athena-lock-competitor").await;

    blocker.commit().await.expect("release attempt blocker");
    let transitioned = timeout(Duration::from_secs(5), transition)
        .await
        .expect("transition completed")
        .expect("transition task joined")
        .expect("transition avoided deadlock");
    timeout(Duration::from_secs(5), competing)
        .await
        .expect("competing transaction completed")
        .expect("competing task joined")
        .expect("competing transaction avoided deadlock");

    assert_eq!(transitioned.status, AttemptStatus::Running);
    assert_eq!(db_attempt_status(&observer, attempt_id).await, "running");
}

// (c) An invalid transition (succeeded -> running) is a Conflict and leaves the row alone.
#[tokio::test]
async fn invalid_transition_rejected_and_row_unchanged() {
    let Some(store) = connect_store().await else {
        return;
    };
    let pool = store.pool().clone();
    let seed = seed(&pool).await;
    let (run_id, attempt_id) = placed_attempt(&store, &seed).await;
    store
        .claim_attempt_dispatch(
            &request_id("dispatch"),
            attempt_id,
            dispatch_claim("bad", &seed),
        )
        .await
        .expect("claim dispatch");
    store
        .transition_attempt_status(
            &request_id("running"),
            run_id,
            "node-a",
            1,
            AttemptStatus::Dispatched,
            AttemptStatus::Running,
            empty_status_update(),
        )
        .await
        .expect("transition to running");
    store
        .transition_attempt_status(
            &request_id("succeeded"),
            run_id,
            "node-a",
            1,
            AttemptStatus::Running,
            AttemptStatus::Succeeded,
            empty_status_update(),
        )
        .await
        .expect("transition to succeeded");
    assert_eq!(db_attempt_status(&pool, attempt_id).await, "succeeded");

    let err = store
        .transition_attempt_status(
            &request_id("illegal"),
            run_id,
            "node-a",
            1,
            AttemptStatus::Succeeded,
            AttemptStatus::Running,
            empty_status_update(),
        )
        .await
        .expect_err("succeeded -> running must be rejected");
    assert!(
        matches!(err, StoreError::Conflict(_)),
        "expected Conflict, got {err:?}"
    );
    assert_eq!(db_attempt_status(&pool, attempt_id).await, "succeeded");
}

// (d) Double-claim: a second request loses, the first replays idempotently, and the
// durable dispatch identity always reflects the original winner.
#[tokio::test]
async fn double_claim_rejects_second_request_and_replays_first() {
    let Some(store) = connect_store().await else {
        return;
    };
    let pool = store.pool().clone();
    let seed = seed(&pool).await;
    let (_run_id, attempt_id) = placed_attempt(&store, &seed).await;

    let first = store
        .claim_attempt_dispatch("store-pg-claim-A", attempt_id, dispatch_claim("A", &seed))
        .await
        .expect("first claim wins");
    let AttemptDispatchOutcome::Claimed {
        attempt: first_attempt,
        resource_allocation: first_allocation,
    } = first
    else {
        panic!("expected claimed dispatch, got {first:?}")
    };
    assert_eq!(first_attempt.status, AttemptStatus::Dispatched);
    assert!(!first_attempt.idempotent_replay);
    assert_eq!(first_allocation, None);
    assert_eq!(
        db_dispatch_identity(&pool, attempt_id).await,
        (
            Some("dispatch-A".to_string()),
            Some("token-A".to_string()),
            Some(seed.connection_generation.clone())
        )
    );

    // A different request_id claiming the now-dispatched attempt must defer and
    // must NOT overwrite the winner's dispatch identity.
    let err = store
        .claim_attempt_dispatch("store-pg-claim-B", attempt_id, dispatch_claim("B", &seed))
        .await
        .expect("contended claim");
    assert!(
        matches!(
            err,
            AttemptDispatchOutcome::Deferred(AttemptDispatchDeferral::AttemptNotPending)
        ),
        "expected contended claim, got {err:?}"
    );
    assert_eq!(
        db_dispatch_identity(&pool, attempt_id).await,
        (
            Some("dispatch-A".to_string()),
            Some("token-A".to_string()),
            Some(seed.connection_generation.clone())
        )
    );

    // Replaying request A is absorbed by the request-id idempotency layer: it
    // succeeds, reports the replay, and leaves the identity untouched.
    let replay = store
        .claim_attempt_dispatch("store-pg-claim-A", attempt_id, dispatch_claim("A", &seed))
        .await
        .expect("request A replay succeeds");
    let AttemptDispatchOutcome::Claimed {
        attempt: replay_attempt,
        resource_allocation: replay_allocation,
    } = replay
    else {
        panic!("expected claimed dispatch, got {replay:?}")
    };
    assert!(replay_attempt.idempotent_replay);
    assert_eq!(replay_attempt.status, AttemptStatus::Dispatched);
    assert_eq!(replay_allocation, None);
    assert_eq!(
        db_dispatch_identity(&pool, attempt_id).await,
        (
            Some("dispatch-A".to_string()),
            Some("token-A".to_string()),
            Some(seed.connection_generation.clone())
        )
    );
}

// (d) Genuinely concurrent variant: two tasks race to claim the same attempt with
// different request_ids; exactly one wins and the row reflects that winner.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_claims_yield_exactly_one_winner() {
    let Some(store) = connect_store().await else {
        return;
    };
    let pool = store.pool().clone();
    let seed = seed(&pool).await;
    let (_run_id, attempt_id) = placed_attempt(&store, &seed).await;

    let store_c = store.clone();
    let store_d = store.clone();
    let claim_c_value = dispatch_claim("C", &seed);
    let claim_d_value = dispatch_claim("D", &seed);
    let claim_c = tokio::spawn(async move {
        store_c
            .claim_attempt_dispatch("store-pg-claim-C", attempt_id, claim_c_value)
            .await
    });
    let claim_d = tokio::spawn(async move {
        store_d
            .claim_attempt_dispatch("store-pg-claim-D", attempt_id, claim_d_value)
            .await
    });
    let result_c = claim_c.await.expect("task C joins");
    let result_d = claim_d.await.expect("task D joins");

    let results = [&result_c, &result_d];
    let ok_count = results
        .iter()
        .filter(|r| matches!(r, Ok(AttemptDispatchOutcome::Claimed { .. })))
        .count();
    let conflict_count = results
        .iter()
        .filter(|r| matches!(r, Ok(AttemptDispatchOutcome::Deferred(_))))
        .count();
    assert_eq!(
        ok_count, 1,
        "exactly one claim should win: C={result_c:?} D={result_d:?}"
    );
    assert_eq!(
        conflict_count, 1,
        "exactly one claim should defer: C={result_c:?} D={result_d:?}"
    );

    let winner = if matches!(result_c, Ok(AttemptDispatchOutcome::Claimed { .. })) {
        "C"
    } else {
        "D"
    };
    assert_eq!(
        db_dispatch_identity(&pool, attempt_id).await,
        (
            Some(format!("dispatch-{winner}")),
            Some(format!("token-{winner}")),
            Some(seed.connection_generation.clone())
        )
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_claims_share_one_authoritative_worker_capacity_slot() {
    let Some(store) = connect_store().await else {
        return;
    };
    let pool = store.pool().clone();
    let seed = seed(&pool).await;
    sqlx::query!(
        "UPDATE compute_endpoints SET worker_limit = 1 WHERE id = $1",
        seed.compute_endpoint_id
    )
    .execute(&pool)
    .await
    .expect("limit dispatch endpoint");
    sqlx::query!(
        "UPDATE compute_endpoint_backends SET lane_limit = 1 WHERE id = $1",
        seed.compute_endpoint_backend_id
    )
    .execute(&pool)
    .await
    .expect("limit dispatch backend lane");

    let run = create_run(
        &store,
        &seed,
        xt::workflow(std::collections::BTreeMap::from([
            ("node-a".into(), xt::leaf("node-a")),
            ("node-b".into(), xt::leaf("node-b")),
        ])),
    )
    .await;
    store
        .transition_run_status(
            &request_id("capacity-start-run"),
            run.run_id,
            RunStatus::Created,
            RunStatus::Running,
            None,
        )
        .await
        .expect("start capacity fixture run");
    let mut attempt_ids = Vec::new();
    for node_id in ["node-a", "node-b"] {
        let attempt_id = create_attempt(&store, run.run_id, node_id)
            .await
            .execution_attempt_id;
        store
            .mark_attempt_pending_placement(
                &request_id("capacity-placement"),
                attempt_id,
                seed.compute_pool_id,
                placement_update(),
            )
            .await
            .expect("place capacity fixture");
        attempt_ids.push(attempt_id);
    }
    drain_run_policy(&store, run.run_id).await;

    let store_a = PgCoreControlStore::new(connect_named_pool("capacity-claim-a").await);
    let store_b = PgCoreControlStore::new(connect_named_pool("capacity-claim-b").await);
    let claim_a_value = dispatch_claim("capacity-a", &seed);
    let claim_b_value = dispatch_claim("capacity-b", &seed);
    let attempt_a = attempt_ids[0];
    let attempt_b = attempt_ids[1];
    let claim_a = tokio::spawn(async move {
        store_a
            .claim_attempt_dispatch("capacity-claim-a", attempt_a, claim_a_value)
            .await
    });
    let claim_b = tokio::spawn(async move {
        store_b
            .claim_attempt_dispatch("capacity-claim-b", attempt_b, claim_b_value)
            .await
    });
    let result_a = claim_a.await.expect("capacity claim A joins");
    let result_b = claim_b.await.expect("capacity claim B joins");

    assert_eq!(
        [&result_a, &result_b]
            .into_iter()
            .filter(|result| matches!(result, Ok(AttemptDispatchOutcome::Claimed { .. })))
            .count(),
        1,
        "one worker slot must admit exactly one claim: A={result_a:?} B={result_b:?}"
    );
    assert_eq!(
        [&result_a, &result_b]
            .into_iter()
            .filter(|result| matches!(result, Ok(AttemptDispatchOutcome::Deferred(_))))
            .count(),
        1,
        "the competing claim must fail closed: A={result_a:?} B={result_b:?}"
    );
    let active: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*)::bigint AS \"value!\" FROM execution_attempts \
         WHERE id = ANY($1) AND status IN ('dispatched', 'running', 'killing')",
        &attempt_ids
    )
    .fetch_one(&pool)
    .await
    .expect("count capacity claims");
    assert_eq!(active, 1);
}

#[tokio::test]
async fn adaptive_completion_is_durable_and_apply_consumes_it_atomically() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let (run_id, attempt_id) =
        placed_attempt_with_output_names(&store, &seed, vec!["result"]).await;
    store
        .claim_attempt_dispatch(
            &request_id("adaptive-completion-claim"),
            attempt_id,
            dispatch_claim("adaptive-completion", &seed),
        )
        .await
        .expect("claim adaptive block");
    let completion = BlockCompletion::Expansion {
        ir: adaptive_ir(
            Vec::new(),
            vec![adaptive_named(
                "result",
                adaptive_literal(LogicalValue::Integer("7".to_string())),
            )],
        ),
    };
    let committed = store
        .commit_attempt_callback(
            |output| output.value.validate("output"),
            &request_id("adaptive-completion"),
            AttemptCallbackCommit {
                identity: compute_endpoint_callback_identity(
                    "adaptive-completion",
                    attempt_id,
                    run_id,
                    seed.compute_endpoint_id,
                    seed.compute_endpoint_backend_id,
                    seed.connection_generation,
                ),
                kind: RuntimeCallbackKind::BlockComplete,
                completion: Some(completion.clone()),
                failure: None,
            },
        )
        .await
        .expect("commit adaptive completion");
    let committed_attempt = committed.attempt.expect("committed attempt");
    assert_eq!(committed_attempt.status, AttemptStatus::Running);
    assert_eq!(
        committed_attempt.pending_expansion,
        Some(completion.clone().into_value())
    );
    assert!(committed_attempt.dispatch_id.is_none());
    assert_eq!(committed_attempt.node_config, Some(serde_json::json!({})));
    assert_eq!(
        store
            .count_active_attempts(
                athena_core_control_service::store::ActiveAttemptCountFilter {
                    compute_endpoint_id: Some(seed.compute_endpoint_id),
                    connection_generation: Some(seed.connection_generation),
                    compute_endpoint_backend_id: None,
                    compute_pool_id: None,
                },
            )
            .await
            .expect("count live attempts"),
        0
    );

    let expansion_state = AttemptExpansionState::Call {
        child_node_ids: Vec::new(),
        output_exprs: std::collections::BTreeMap::from_iter([(
            "result".to_string(),
            ValueExpression::Literal(LogicalValue::Integer("7".into())),
        )]),
    };
    let applied = store
        .apply_attempt_expansion(
            &request_id("adaptive-completion-apply"),
            AttemptExpansionApply {
                run_id,
                execution_attempt_id: attempt_id,
                child_attempts: Vec::new(),
                expansion_state: expansion_state.clone(),
                effective_cache_key: None,
                running_message: "Adaptive expansion materialized.".to_string(),
                admission: athena_core_control_service::store::ExpansionAdmission {
                    max_state_bytes: 1_000_000,
                },
            },
        )
        .await
        .expect("apply adaptive expansion");
    assert!(applied.attempt.pending_expansion.is_none());
    assert_eq!(
        applied.attempt.expansion_state.as_ref(),
        Some(&expansion_state)
    );
}

#[tokio::test]
async fn adaptive_driver_releases_a_single_lane_before_child_dispatch() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    sqlx::query!(
        "UPDATE compute_endpoints SET worker_limit = 1 WHERE id = $1",
        seed.compute_endpoint_id,
    )
    .execute(store.pool())
    .await
    .expect("limit endpoint to one worker");
    sqlx::query!(
        "UPDATE compute_endpoint_backends SET lane_limit = 1 WHERE id = $1",
        seed.compute_endpoint_backend_id,
    )
    .execute(store.pool())
    .await
    .expect("limit backend to one lane");

    let (run_id, attempt_id) = placed_attempt(&store, &seed).await;
    store
        .claim_attempt_dispatch(
            &request_id("adaptive-lane-parent-claim"),
            attempt_id,
            AttemptDispatchClaim {
                max_concurrent_attempts_per_run: 1,
                ..dispatch_claim("adaptive-lane-parent", &seed)
            },
        )
        .await
        .expect("claim single lane for adaptive parent");
    let completion = BlockCompletion::Expansion {
        ir: adaptive_ir(vec![adaptive_call_node("child", Vec::new())], Vec::new()),
    };
    store
        .commit_attempt_callback(
            |output| output.value.validate("output"),
            &request_id("adaptive-lane-parent-complete"),
            AttemptCallbackCommit {
                identity: compute_endpoint_callback_identity(
                    "adaptive-lane-parent",
                    attempt_id,
                    run_id,
                    seed.compute_endpoint_id,
                    seed.compute_endpoint_backend_id,
                    seed.connection_generation,
                ),
                kind: RuntimeCallbackKind::BlockComplete,
                completion: Some(completion),
                failure: None,
            },
        )
        .await
        .expect("release adaptive parent dispatch claim");

    let child_node_id = "node-a/child";
    let mut child = initial_attempt_spec(child_node_id);
    child.parent_node_id = Some("node-a".to_string());
    child.parent_attempt_id = Some(attempt_id);
    store
        .apply_attempt_expansion(
            &request_id("adaptive-lane-apply"),
            AttemptExpansionApply {
                run_id,
                execution_attempt_id: attempt_id,
                child_attempts: vec![child],
                expansion_state: AttemptExpansionState::Call {
                    child_node_ids: vec![child_node_id.to_string()],
                    output_exprs: Default::default(),
                },
                effective_cache_key: None,
                running_message: "Waiting for adaptive child.".to_string(),
                admission: athena_core_control_service::store::ExpansionAdmission {
                    max_state_bytes: 1_000_000,
                },
            },
        )
        .await
        .expect("materialize adaptive child");
    let child_attempt = create_attempt(&store, run_id, child_node_id).await;
    store
        .mark_attempt_pending_placement(
            &request_id("adaptive-lane-child-place"),
            child_attempt.execution_attempt_id,
            seed.compute_pool_id,
            placement_update(),
        )
        .await
        .expect("place adaptive child");
    drain_run_policy(&store, run_id).await;
    let claimed = store
        .claim_attempt_dispatch(
            &request_id("adaptive-lane-child-claim"),
            child_attempt.execution_attempt_id,
            AttemptDispatchClaim {
                max_concurrent_attempts_per_run: 1,
                ..dispatch_claim("adaptive-lane-child", &seed)
            },
        )
        .await
        .expect("released parent lane admits adaptive child");
    let AttemptDispatchOutcome::Claimed {
        attempt: claimed_attempt,
        resource_allocation: _,
    } = claimed
    else {
        panic!("expected claimed dispatch, got {claimed:?}")
    };
    assert_eq!(claimed_attempt.status, AttemptStatus::Dispatched);
}

#[tokio::test]
async fn adaptive_completion_atomically_adopts_upload_backed_literals() {
    use athena_core_control_service::store::artifacts_write::{
        artifact_upload_cleanup_candidate_ids, claim_artifact_upload_cleanup,
        claim_managed_blob_gc, claim_upload_promotion, complete_artifact_upload_cleanup,
        complete_managed_blob_gc, complete_upload_promotion, ArtifactUploadCleanupKind,
        ArtifactUploadOwner,
    };

    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let (run_id, attempt_id) =
        placed_attempt_with_output_names(&store, &seed, vec!["result"]).await;
    let dispatch_tag = "adaptive-upload-adoption";
    store
        .claim_attempt_dispatch(
            &request_id("adaptive-upload-adoption-claim"),
            attempt_id,
            dispatch_claim(dispatch_tag, &seed),
        )
        .await
        .expect("claim adaptive upload-adoption block");

    let upload_id = Uuid::new_v4();
    let content_hash = "6".repeat(64);
    let upload_owner = ArtifactUploadOwner::Attempt(attempt_id);
    reserve_output_preparation(
        store.pool(),
        &athena_core_control_service::store::execution_output_preparations::ExecutionOutputPreparationCreate {
            id: upload_id, execution_attempt_id: attempt_id, dispatch_id: format!("dispatch-{dispatch_tag}"), lab_id: seed.lab_id,
            output_name: "adaptive".into(),
            kind: athena_core_control_service::store::execution_output_preparations::ExecutionOutputPreparationKind::Value,
            content_hash: content_hash.clone(), size_bytes: 321, mime_type: Some("application/x-python-pickle".into()), codec: Some("pickle".into()),
            source_artifact_id: None,
        },
    ).await.expect("reserve adaptive literal upload");
    let promotion =
        claim_upload_promotion(store.pool(), Some(authorization()), upload_id, upload_owner)
            .await
            .expect("claim adaptive literal promotion");
    complete_upload_promotion(
        store.pool(),
        Some(authorization()),
        upload_id,
        upload_owner,
        promotion.claim_id.expect("pending upload promotion claim"),
    )
    .await
    .expect("complete adaptive literal upload");

    let local_reference = adaptive_blob(
        upload_id,
        &content_hash,
        321,
        Some("application/x-python-pickle"),
        Some("pickle"),
    );
    let completion = BlockCompletion::Expansion {
        ir: adaptive_ir(
            vec![adaptive_call_node(
                "child",
                vec![adaptive_named(
                    "source",
                    ValueExpression::Object(vec![
                        adaptive_named("direct", adaptive_literal(local_reference.clone())),
                        adaptive_named(
                            "nested",
                            ValueExpression::List(vec![adaptive_literal(local_reference.clone())]),
                        ),
                    ]),
                )],
            )],
            vec![adaptive_named("result", adaptive_literal(local_reference))],
        ),
    };
    let callback_request_id = request_id("adaptive-upload-adoption-complete");
    let callback = AttemptCallbackCommit {
        identity: compute_endpoint_callback_identity(
            dispatch_tag,
            attempt_id,
            run_id,
            seed.compute_endpoint_id,
            seed.compute_endpoint_backend_id,
            seed.connection_generation,
        ),
        kind: RuntimeCallbackKind::BlockComplete,
        completion: Some(completion),
        failure: None,
    };
    let mut storage_fence = store.pool().begin().await.expect("begin storage fence");
    athena_core_control_service::store::storage_usage::lock_team_storage_usage_tx(
        &mut storage_fence,
        seed.team_id,
    )
    .await
    .expect("lock adaptive adoption storage fence");
    let application_name = format!("adaptive-adoption-team-{}", Uuid::new_v4().simple());
    let callback_store = PgCoreControlStore::new(connect_named_pool(&application_name).await);
    let callback_request = callback_request_id.clone();
    let callback_for_task = callback.clone();
    let adoption = tokio::spawn(async move {
        callback_store
            .commit_attempt_callback(
                |output| output.value.validate("output"),
                &callback_request,
                callback_for_task,
            )
            .await
    });
    wait_for_database_lock(store.pool(), &application_name).await;
    let mut upload_probe = store.pool().begin().await.expect("begin upload probe");
    timeout(
        Duration::from_secs(1),
        sqlx::query_scalar!(
            "SELECT id AS \"id!\" FROM artifact_uploads WHERE id = $1 FOR UPDATE",
            upload_id,
        )
        .fetch_one(&mut *upload_probe),
    )
    .await
    .expect("adoption waiting on team storage must not hold the upload")
    .expect("lock adaptive upload probe");
    upload_probe.rollback().await.expect("release upload probe");
    storage_fence
        .rollback()
        .await
        .expect("release adaptive adoption storage fence");
    let committed = timeout(Duration::from_secs(5), adoption)
        .await
        .expect("adaptive adoption resumes after storage fence")
        .expect("adaptive adoption task")
        .expect("commit adaptive upload adoption");
    assert!(
        committed.outputs.is_empty(),
        "adoption ledger output is not a declared callback result"
    );
    let attempt = committed.attempt.expect("adopted adaptive attempt");
    assert_eq!(attempt.status, AttemptStatus::Running);
    let pending = attempt.pending_expansion.expect("canonical expansion");
    let canonical = pending
        .pointer("/ir/outputs/0/value")
        .and_then(serde_json::Value::as_object)
        .expect("canonical adaptive execution-output reference");
    assert_eq!(
        canonical.get("kind").and_then(serde_json::Value::as_str),
        Some("execution_output_reference")
    );
    let execution_output_id = canonical
        .get("value")
        .and_then(serde_json::Value::as_str)
        .and_then(|value| Uuid::parse_str(value).ok())
        .expect("canonical adoption execution output id");

    let upload: (String, Option<Uuid>, Option<Uuid>) =
        athena_core_control_service::query_as_checked!(
            "SELECT status, execution_output_id, artifact_id \
             FROM artifact_uploads WHERE id = $1",
            upload_id
        )
        .fetch_one(store.pool())
        .await
        .expect("adopted upload state");
    assert_eq!(
        upload,
        ("finalized".to_string(), Some(execution_output_id), None)
    );
    let output = store
        .get_execution_output(execution_output_id)
        .await
        .expect("adoption ledger output");
    assert_eq!(output.owner, ExecutionOutputOwner::Attempt(attempt_id));
    let LogicalValue::BlobRef(blob) = &output.value else {
        panic!("expected blob output")
    };
    assert_eq!(blob.content_digest, content_hash);
    assert_eq!(blob.codec.as_deref(), Some("pickle"));
    assert_eq!(
        blob.media_type.as_deref(),
        Some("application/x-python-pickle")
    );
    assert!(output.name.is_none());
    assert_eq!(output.tags, serde_json::json!([]));
    assert_eq!(
        pending.pointer("/ir/outputs/0/value/value"),
        Some(&serde_json::Value::String(execution_output_id.to_string()))
    );
    let canonical_completion = BlockCompletion::from_value(&pending)
        .expect("persisted expansion remains a canonical completion");
    let BlockCompletion::Expansion { ir } = canonical_completion else {
        panic!("persisted adaptive completion must remain an expansion")
    };
    let ValueExpression::Object(fields) = &ir.nodes[0].inputs[0].value else {
        panic!("adaptive child source must remain an ordered expression object")
    };
    assert!(matches!(
        &fields[0].value,
        ValueExpression::ExecutionOutputReference(id) if *id == execution_output_id
    ));
    let ValueExpression::List(items) = &fields[1].value else {
        panic!("adaptive nested source must remain an expression list")
    };
    assert!(matches!(
        &items[0],
        ValueExpression::ExecutionOutputReference(id) if *id == execution_output_id
    ));
    let lowered = athena_core_control::workflow_model::executable::stored_expression::to_value(
        &ir.nodes[0].inputs[0].value,
    );
    assert_eq!(
        lowered.pointer("/items/direct"),
        Some(&serde_json::json!({
            "type": "execution_output_ref",
            "execution_output_id": execution_output_id,
        }))
    );
    assert_eq!(
        lowered.pointer("/items/nested/items/0"),
        Some(&serde_json::json!({
            "type": "execution_output_ref",
            "execution_output_id": execution_output_id,
        }))
    );
    assert!(output.effective_cache_key.is_none());
    assert!(output.deleted_at.is_none());
    assert_eq!(
        managed_blob_state(store.pool(), seed.lab_id, &content_hash).await,
        Some((1, false))
    );

    let replay = store
        .commit_attempt_callback(
            |output| output.value.validate("output"),
            &callback_request_id,
            callback,
        )
        .await
        .expect("replay adaptive upload adoption");
    assert!(replay.idempotent_replay);
    assert!(replay.outputs.is_empty());
    assert_eq!(
        replay
            .attempt
            .expect("replayed adaptive attempt")
            .pending_expansion,
        Some(pending)
    );
    assert_eq!(
        sqlx::query_scalar!(
            "SELECT COUNT(*)::bigint AS \"count!\" FROM execution_outputs eo JOIN execution_output_references refs ON refs.execution_output_id = eo.id \
             WHERE eo.execution_attempt_id = $1 AND refs.content_hash = $2",
            attempt_id,
            &content_hash,
        )
        .fetch_one(store.pool())
        .await
        .expect("count replay-safe adoption outputs"),
        1
    );

    let cutoff = chrono::Utc::now() - chrono::Duration::hours(1);
    assert!(
        artifact_upload_cleanup_candidate_ids(store.pool(), cutoff, None, 32)
            .await
            .expect("list upload maintenance candidates")
            .contains(&upload_id)
    );
    let cleanup = claim_artifact_upload_cleanup(
        store.pool(),
        upload_id,
        cutoff,
        chrono::Utc::now() + chrono::Duration::minutes(5),
    )
    .await
    .expect("claim adopted-upload cleanup")
    .expect("finalized staging cleanup candidate");
    assert_eq!(cleanup.kind, ArtifactUploadCleanupKind::FinalizedStaging);
    assert!(cleanup.final_blob_key.is_none());
    complete_artifact_upload_cleanup(store.pool(), &cleanup)
        .await
        .expect("remove only adopted upload staging evidence");
    let upload_after_cleanup: (String, Option<String>, Option<Uuid>) =
        athena_core_control_service::query_as_checked!(
            "SELECT status, staging_key, execution_output_id \
             FROM artifact_uploads WHERE id = $1",
            upload_id
        )
        .fetch_one(store.pool())
        .await
        .expect("upload after staging cleanup");
    assert_eq!(
        upload_after_cleanup,
        ("finalized".to_string(), None, Some(execution_output_id))
    );

    sqlx::query!(
        "UPDATE managed_artifact_blobs \
         SET ref_count = 0, gc_pending_at = now() \
         WHERE lab_id = $1 AND content_hash = $2",
        seed.lab_id,
        &content_hash,
    )
    .execute(store.pool())
    .await
    .expect("seed stale GC cache while adoption output is live");
    assert!(
        claim_managed_blob_gc(store.pool(), seed.lab_id, &content_hash)
            .await
            .expect("recheck adopted content before GC")
            .is_none(),
        "the live adoption output repairs and blocks a stale GC candidate"
    );
    assert_eq!(
        managed_blob_state(store.pool(), seed.lab_id, &content_hash).await,
        Some((1, false))
    );

    let live_tombstone = store
        .tombstone_execution_outputs(
            &request_id("adaptive-upload-live-tombstone"),
            vec![execution_output_id],
            "adaptive_upload_test".to_string(),
        )
        .await
        .expect_err("a live expander attempt pins its adoption output");
    assert!(matches!(
        live_tombstone,
        StoreError::Conflict(message) if message.contains("pinned by its live owner attempt")
    ));

    store
        .transition_attempt_status(
            &request_id("adaptive-upload-owner-terminal"),
            run_id,
            "node-a",
            1,
            AttemptStatus::Running,
            AttemptStatus::Succeeded,
            empty_status_update(),
        )
        .await
        .expect("terminalize adaptive upload owner");
    let tombstoned = store
        .tombstone_execution_outputs(
            &request_id("adaptive-upload-terminal-tombstone"),
            vec![execution_output_id],
            "adaptive_upload_test".to_string(),
        )
        .await
        .expect("terminal owner releases adoption output pin");
    assert_eq!(tombstoned.tombstoned_count, 1);
    let gc = claim_managed_blob_gc(store.pool(), seed.lab_id, &content_hash)
        .await
        .expect("claim released adaptive content")
        .expect("released adaptive content GC candidate");
    assert!(complete_managed_blob_gc(store.pool(), &gc)
        .await
        .expect("complete adaptive content GC"));
    assert_eq!(
        managed_blob_state(store.pool(), seed.lab_id, &content_hash).await,
        None
    );
}

#[tokio::test]
async fn adaptive_completion_rejects_conflicting_metadata_for_one_upload() {
    use athena_core_control_service::store::artifacts_write::{
        claim_upload_promotion, complete_upload_promotion, ArtifactUploadOwner,
    };

    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let (run_id, attempt_id) =
        placed_attempt_with_output_names(&store, &seed, vec!["result"]).await;
    let dispatch_tag = "adaptive-upload-metadata-conflict";
    store
        .claim_attempt_dispatch(
            &request_id("adaptive-upload-metadata-conflict-claim"),
            attempt_id,
            dispatch_claim(dispatch_tag, &seed),
        )
        .await
        .expect("claim conflicting adaptive-upload block");

    let upload_id = Uuid::new_v4();
    let content_hash = "3".repeat(64);
    let owner = ArtifactUploadOwner::Attempt(attempt_id);
    reserve_output_preparation(
        store.pool(),
        &athena_core_control_service::store::execution_output_preparations::ExecutionOutputPreparationCreate {
            id: upload_id, execution_attempt_id: attempt_id, dispatch_id: format!("dispatch-{dispatch_tag}"), lab_id: seed.lab_id,
            output_name: "adaptive".into(),
            kind: athena_core_control_service::store::execution_output_preparations::ExecutionOutputPreparationKind::Value,
            content_hash: content_hash.clone(), size_bytes: 42, mime_type: None, codec: Some("pickle".into()),
            source_artifact_id: None,
        },
    ).await.expect("reserve conflicting adaptive upload");
    let promotion = claim_upload_promotion(store.pool(), Some(authorization()), upload_id, owner)
        .await
        .expect("claim conflicting adaptive upload promotion");
    complete_upload_promotion(
        store.pool(),
        Some(authorization()),
        upload_id,
        owner,
        promotion.claim_id.expect("promotion claim"),
    )
    .await
    .expect("complete conflicting adaptive upload");

    let pickle = adaptive_blob(upload_id, &content_hash, 42, None, Some("pickle"));
    let json = adaptive_blob(upload_id, &content_hash, 42, None, Some("json"));
    let committed = store
        .commit_attempt_callback(
            |output| output.value.validate("output"),
            &request_id("adaptive-upload-metadata-conflict-complete"),
            AttemptCallbackCommit {
                identity: compute_endpoint_callback_identity(
                    dispatch_tag,
                    attempt_id,
                    run_id,
                    seed.compute_endpoint_id,
                    seed.compute_endpoint_backend_id,
                    seed.connection_generation,
                ),
                kind: RuntimeCallbackKind::BlockComplete,
                completion: Some(BlockCompletion::Expansion {
                    ir: adaptive_ir(
                        vec![adaptive_call_node(
                            "child",
                            vec![adaptive_named("source", adaptive_literal(pickle))],
                        )],
                        vec![adaptive_named("result", adaptive_literal(json))],
                    ),
                }),
                failure: None,
            },
        )
        .await
        .expect("terminalize conflicting adaptive upload metadata");
    let attempt = committed.attempt.expect("conflicting upload attempt");
    assert_eq!(attempt.status, AttemptStatus::Failed);
    assert!(attempt.pending_expansion.is_none());
    assert!(attempt
        .error_message
        .as_deref()
        .is_some_and(|message| message.contains("conflicting metadata")));
    let upload: (String, Option<Uuid>) = athena_core_control_service::query_as_checked!(
        "SELECT status, execution_output_id FROM artifact_uploads WHERE id = $1",
        upload_id
    )
    .fetch_one(store.pool())
    .await
    .expect("unadopted conflicting upload");
    assert_eq!(upload, ("uploaded".to_string(), None));
    assert_eq!(
        managed_blob_state(store.pool(), seed.lab_id, &content_hash).await,
        None,
        "validation failure does not partially establish a managed blob pin"
    );
}

#[tokio::test]
async fn adaptive_completion_rechecks_availability_of_declared_input_references() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let (run_id, attempt_id) =
        placed_attempt_with_output_names(&store, &seed, vec!["result"]).await;
    let input_execution_output_id = Uuid::new_v4();
    let input_reference = RuntimeInput::ExistingExecutionOutput(input_execution_output_id);
    let mut claim = dispatch_claim("adaptive-immutable-input", &seed);
    claim.node_inputs = Some(serde_json::json!({
        "source": input_reference.clone(),
    }));
    store
        .claim_attempt_dispatch(
            &request_id("adaptive-immutable-input-claim"),
            attempt_id,
            claim,
        )
        .await
        .expect("claim adaptive immutable-input block");

    let completion = BlockCompletion::Expansion {
        ir: adaptive_ir(
            vec![adaptive_call_node(
                "child",
                vec![adaptive_named(
                    "source",
                    ValueExpression::ExecutionOutputReference(input_execution_output_id),
                )],
            )],
            vec![adaptive_named(
                "result",
                ValueExpression::ExecutionOutputReference(input_execution_output_id),
            )],
        ),
    };
    let committed = store
        .commit_attempt_callback(
            |output| output.value.validate("output"),
            &request_id("adaptive-immutable-input-complete"),
            AttemptCallbackCommit {
                identity: compute_endpoint_callback_identity(
                    "adaptive-immutable-input",
                    attempt_id,
                    run_id,
                    seed.compute_endpoint_id,
                    seed.compute_endpoint_backend_id,
                    seed.connection_generation,
                ),
                kind: RuntimeCallbackKind::BlockComplete,
                completion: Some(completion.clone()),
                failure: None,
            },
        )
        .await
        .expect("record unavailable declared input failure");
    let attempt = committed.attempt.expect("adaptive input attempt");
    assert_eq!(attempt.status, AttemptStatus::Failed);
    assert!(attempt.pending_expansion.is_none());
    assert!(attempt
        .error_message
        .as_deref()
        .is_some_and(|error| error.contains("ExecutionOutput")));
}

#[tokio::test]
async fn adaptive_completion_rejects_artifact_ref_with_attached_blob_content() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let (run_id, attempt_id) =
        placed_attempt_with_output_names(&store, &seed, vec!["result"]).await;
    let artifact_id = Uuid::new_v4();
    let content_hash = "8".repeat(64);
    sqlx::query!(
        r#"
        INSERT INTO artifacts (
            id,
            content_hash,
            lab_id,
            run_id,
            node_id,
            created_by,
            name,
            tags,
            metadata,
            source_kind
        )
        VALUES (
            $1, $2, $3, $4, 'source-node', $5, 'adaptive-data-input',
            ARRAY[]::varchar[], '{}'::jsonb, 'execution'
        )
        "#,
        artifact_id,
        content_hash,
        seed.lab_id,
        run_id,
        seed.user_id,
    )
    .execute(store.pool())
    .await
    .expect("seed authorized artifact-backed data");
    let claim = dispatch_claim("adaptive-artifact-data", &seed);
    seed_attempt_artifact_inputs(store.pool(), attempt_id, vec![artifact_id.to_string()]).await;
    store
        .claim_attempt_dispatch(
            &request_id("adaptive-artifact-data-claim"),
            attempt_id,
            claim,
        )
        .await
        .expect("claim artifact-backed adaptive block");

    let deferred_artifact = LogicalValue::ArtifactRef(ArtifactRef {
        artifact_id: artifact_id.to_string(),
        name: Some("adaptive-data-input".to_string()),
        external_uri: None,
        content: Some(BlobRef {
            blob_id: content_hash.clone(),
            content_digest: content_hash.clone(),
            size_bytes: 0,
            media_type: Some("application/octet-stream".to_string()),
            codec: None,
        }),
    });
    let completion = BlockCompletion::Expansion {
        ir: adaptive_ir(
            vec![adaptive_call_node(
                "child",
                vec![adaptive_named(
                    "source",
                    adaptive_literal(deferred_artifact.clone()),
                )],
            )],
            vec![adaptive_named(
                "result",
                adaptive_literal(deferred_artifact),
            )],
        ),
    };
    let error = store
        .commit_attempt_callback(
            |output| output.value.validate("output"),
            &request_id("adaptive-artifact-data-complete"),
            AttemptCallbackCommit {
                identity: compute_endpoint_callback_identity(
                    "adaptive-artifact-data",
                    attempt_id,
                    run_id,
                    seed.compute_endpoint_id,
                    seed.compute_endpoint_backend_id,
                    seed.connection_generation,
                ),
                kind: RuntimeCallbackKind::BlockComplete,
                completion: Some(completion.clone()),
                failure: None,
            },
        )
        .await
        .expect_err("ArtifactRef content must not bypass canonical output authority");
    assert!(
        matches!(error, StoreError::Validation(message) if message.contains("ArtifactRef.content is not supported"))
    );
    let attempt = store
        .get_attempt(attempt_id)
        .await
        .expect("read attempt after rejected attached content");
    assert_eq!(attempt.status, AttemptStatus::Dispatched);
    assert!(attempt.pending_expansion.is_none());
}

#[tokio::test]
async fn adaptive_completion_accepts_an_unrelated_same_lab_artifact_in_nested_branch_ir() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let (run_id, attempt_id) =
        placed_attempt_with_output_names(&store, &seed, vec!["result"]).await;
    let artifact_id = Uuid::new_v4();
    sqlx::query!(
        r#"
        INSERT INTO artifacts (
            id,
            content_hash,
            lab_id,
            run_id,
            node_id,
            created_by,
            name,
            tags,
            metadata,
            source_kind
        )
        VALUES (
            $1, $2, $3, $4, 'unrelated-node', $5, 'nested-unrelated',
            ARRAY[]::varchar[], '{}'::jsonb, 'execution'
        )
        "#,
        artifact_id,
        "7".repeat(64),
        seed.lab_id,
        run_id,
        seed.user_id,
    )
    .execute(store.pool())
    .await
    .expect("seed unrelated nested artifact");
    let claim = dispatch_claim("adaptive-nested-artifact", &seed);
    store
        .claim_attempt_dispatch(
            &request_id("adaptive-nested-artifact-claim"),
            attempt_id,
            claim,
        )
        .await
        .expect("claim nested-artifact adaptive block");

    let completion = BlockCompletion::Expansion {
        ir: adaptive_ir(
            vec![WorkflowNode {
                id: "chooser".to_string(),
                label: "chooser".to_string(),
                kind: WorkflowNodeKind::Branch(BranchNode {
                    condition: adaptive_literal(LogicalValue::Bool(true)),
                    then_ir: adaptive_ir(
                        vec![adaptive_call_node(
                            "nested",
                            vec![adaptive_named(
                                "source",
                                adaptive_literal(LogicalValue::ArtifactRef(ArtifactRef {
                                    artifact_id: artifact_id.to_string(),
                                    name: None,
                                    external_uri: None,
                                    content: None,
                                })),
                            )],
                        )],
                        Vec::new(),
                    ),
                    else_ir: Some(adaptive_ir(Vec::new(), Vec::new())),
                }),
                inputs: Vec::new(),
            }],
            vec![adaptive_named(
                "result",
                adaptive_literal(LogicalValue::Integer("1".to_string())),
            )],
        ),
    };
    let committed = store
        .commit_attempt_callback(
            |output| output.value.validate("output"),
            &request_id("adaptive-nested-artifact-complete"),
            AttemptCallbackCommit {
                identity: compute_endpoint_callback_identity(
                    "adaptive-nested-artifact",
                    attempt_id,
                    run_id,
                    seed.compute_endpoint_id,
                    seed.compute_endpoint_backend_id,
                    seed.connection_generation,
                ),
                kind: RuntimeCallbackKind::BlockComplete,
                completion: Some(completion),
                failure: None,
            },
        )
        .await
        .expect("admit same-lab nested artifact reference");
    let attempt = committed.attempt.expect("nested-artifact attempt");
    assert_eq!(attempt.status, AttemptStatus::Running);
    assert!(attempt.pending_expansion.is_some());
    assert!(attempt.error_message.is_none());
}

#[tokio::test]
async fn block_and_independent_run_outputs_forward_both_ways_with_lab_read_authority() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let tag = "output-parity";
    let (parent_run_id, attempt_id) =
        running_claimed_attempt_with_output_names(&store, &seed, tag, vec!["result"]).await;
    let action = ActionAttemptMatch {
        identity: ActionAttemptIdentity {
            execution_attempt_id: attempt_id,
            compute_endpoint_id: seed.compute_endpoint_id,
            compute_endpoint_backend_id: seed.compute_endpoint_backend_id,

            dispatch_id: format!("dispatch-{tag}"),
            capability: ActionAttemptCapability::new(format!("token-{tag}")).unwrap(),
        },
        accepted_statuses: vec![AttemptStatus::Running],
    };
    let block_output = consumed_runtime_data_output(
        &store,
        &seed,
        attempt_id,
        tag,
        "producer:0",
        &"8".repeat(64),
    )
    .await;
    let child = store
        .create_prepared_run(
            &request_id("parity-child"),
            prepared_public_launch(
                &seed,
                &format!("parity-{}", Uuid::new_v4()),
                &"a".repeat(64),
                Some(action.clone()),
                vec![data_launch_input(
                    "/batch/0",
                    block_output.execution_output_id,
                )],
            ),
        )
        .await
        .expect("internal block output is a valid independent Run input");
    let child_id = child.run_id;
    let child_output = store
        .create_execution_output(
            &request_id("parity-run-output"),
            ExecutionOutputCreate {
                owner: ExecutionOutputOwner::Run,
                lab_id: seed.lab_id,
                run_id: child_id,
                node_id: "__workflow__".into(),
                output_name: "score".into(),
                resolution_origin: "executed".into(),
                effective_cache_key: None,
                output_generation_id: Uuid::new_v4(),
                value: LogicalValue::Integer("7".into()),
                name: None,
                tags: vec![],
                metadata: serde_json::json!({}),
                source_execution_output_id: None,
                code_sha: None,
                blob_sources: BTreeMap::new(),
            },
        )
        .await
        .unwrap()
        .output;
    let consumer = |action_match: ActionAttemptMatch, key: &str| RuntimeCallCreate {
        action_match,
        call_key: key.into(),
        request_hash: "b".repeat(64),
        source: serde_json::json!({"kind": "block", "block_key": "blocks/consumer.py:consumer"}),
        exact_code_ref: serde_json::json!({"repo_url": "example.test/store-fixture", "commit_sha": TEST_COMMIT_SHA}),
        expected_output_names: vec![],
        inputs: vec![RuntimeCallInputCreate {
            input_name: "batch".into(),
            value: RuntimeInput::List(vec![RuntimeInput::ExistingExecutionOutput(
                child_output.execution_output_id,
            )]),
        }],
    };
    assert!(store
        .create_runtime_call(consumer(action.clone(), "too-early"))
        .await
        .is_err());
    start_run(&store, child_id, "parity-child-start").await;
    store
        .transition_run_status(
            &request_id("parity-child-finish"),
            child_id,
            RunStatus::Running,
            RunStatus::Succeeded,
            None,
        )
        .await
        .unwrap();
    let call = store
        .create_runtime_call(consumer(action.clone(), "run-output-consumer"))
        .await
        .expect("completed independent Run output is a dynamic block input");
    assert_eq!(
        call.call.inputs[0].value,
        RuntimeInput::List(vec![RuntimeInput::ExistingExecutionOutput(
            child_output.execution_output_id
        )])
    );
    store
        .reconcile_runtime_call(RuntimeCallReconcile {
            runtime_call_id: call.call.runtime_call_id,
            expected_version: call.call.version,
            new_state: RuntimeCallState::Failed,
            child_root_node_id: None,
            outputs: BTreeMap::new(),
            error_kind: Some("test_complete".into()),
            error_message: Some("input admission verified".into()),
        })
        .await
        .unwrap();
    store
        .consume_runtime_call(RuntimeCallActionRequest {
            action_match: action.clone(),
            call_key: "run-output-consumer".into(),
        })
        .await
        .unwrap();
    let foreign_tag = "parity-foreign";
    let (_, foreign_attempt) =
        running_claimed_attempt_with_output_names(&store, &seed, foreign_tag, vec![]).await;
    let foreign = ActionAttemptMatch {
        identity: ActionAttemptIdentity {
            execution_attempt_id: foreign_attempt,
            dispatch_id: format!("dispatch-{foreign_tag}"),
            capability: ActionAttemptCapability::new(format!("token-{foreign_tag}")).unwrap(),
            ..action.identity.clone()
        },
        ..action.clone()
    };
    store
        .create_runtime_call(consumer(foreign.clone(), "foreign-consumer"))
        .await
        .expect("unrelated same-lab controller forwards run output");
    store
        .create_prepared_run(
            &request_id("parity-foreign-run"),
            prepared_public_launch(
                &seed,
                &format!("foreign-{}", Uuid::new_v4()),
                &"c".repeat(64),
                Some(foreign),
                vec![data_launch_input("/data", block_output.execution_output_id)],
            ),
        )
        .await
        .expect("unrelated same-lab controller forwards block output");
    let expression = ValueExpression::ExecutionOutputReference(child_output.execution_output_id);
    let completed = store
        .commit_attempt_callback(
            |output| output.value.validate("output"),
            &request_id("parity-expand"),
            AttemptCallbackCommit {
                identity: compute_endpoint_callback_identity(
                    tag,
                    attempt_id,
                    parent_run_id,
                    seed.compute_endpoint_id,
                    seed.compute_endpoint_backend_id,
                    seed.connection_generation,
                ),
                kind: RuntimeCallbackKind::BlockComplete,
                completion: Some(BlockCompletion::Expansion {
                    ir: adaptive_ir(
                        vec![adaptive_call_node(
                            "report",
                            vec![adaptive_named("value", expression.clone())],
                        )],
                        vec![adaptive_named("result", expression)],
                    ),
                }),
                failure: None,
            },
        )
        .await
        .unwrap();
    let completed = completed.attempt.unwrap();
    assert!(
        completed.pending_expansion.is_some(),
        "{:?}",
        completed.error_message
    );
}

#[tokio::test]
async fn adaptive_completion_accepts_available_same_lab_output_lineage() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;

    let parent_tag = "adaptive-lineage";
    let (run_id, attempt_id) =
        running_claimed_attempt_with_output_names(&store, &seed, parent_tag, vec!["result"]).await;
    let output = consumed_runtime_data_output(
        &store,
        &seed,
        attempt_id,
        parent_tag,
        "source:0",
        &"b".repeat(64),
    )
    .await;
    let runtime_value = ValueExpression::ExecutionOutputReference(output.execution_output_id);
    let completion = BlockCompletion::Expansion {
        ir: adaptive_ir(
            vec![adaptive_call_node(
                "child",
                vec![adaptive_named("source", runtime_value.clone())],
            )],
            vec![adaptive_named("result", runtime_value)],
        ),
    };
    let accepted = store
        .commit_attempt_callback(
            |output| output.value.validate("output"),
            &request_id("adaptive-lineage-complete"),
            AttemptCallbackCommit {
                identity: compute_endpoint_callback_identity(
                    parent_tag,
                    attempt_id,
                    run_id,
                    seed.compute_endpoint_id,
                    seed.compute_endpoint_backend_id,
                    seed.connection_generation,
                ),
                kind: RuntimeCallbackKind::BlockComplete,
                completion: Some(completion.clone()),
                failure: None,
            },
        )
        .await
        .expect("accept owned consumed runtime output");
    assert_eq!(
        accepted
            .attempt
            .expect("accepted adaptive attempt")
            .pending_expansion,
        Some(completion.clone().into_value())
    );

    let unauthorized_tag = "adaptive-unauthorized-lineage";
    let (unauthorized_run_id, unauthorized_attempt_id) =
        running_claimed_attempt_with_output_names(&store, &seed, unauthorized_tag, vec!["result"])
            .await;
    let unauthorized_output_id = Uuid::new_v4();
    let unauthorized = store
        .commit_attempt_callback(
            |output| output.value.validate("output"),
            &request_id("adaptive-unauthorized-lineage-complete"),
            AttemptCallbackCommit {
                identity: compute_endpoint_callback_identity(
                    unauthorized_tag,
                    unauthorized_attempt_id,
                    unauthorized_run_id,
                    seed.compute_endpoint_id,
                    seed.compute_endpoint_backend_id,
                    seed.connection_generation,
                ),
                kind: RuntimeCallbackKind::BlockComplete,
                completion: Some(BlockCompletion::Expansion {
                    ir: adaptive_ir(
                        vec![adaptive_call_node(
                            "child",
                            vec![adaptive_named(
                                "source",
                                ValueExpression::ExecutionOutputReference(unauthorized_output_id),
                            )],
                        )],
                        vec![adaptive_named(
                            "result",
                            ValueExpression::ExecutionOutputReference(unauthorized_output_id),
                        )],
                    ),
                }),
                failure: None,
            },
        )
        .await
        .expect("terminalize unauthorized runtime-output identity");
    let unauthorized_attempt = unauthorized.attempt.expect("unauthorized attempt");
    assert_eq!(unauthorized_attempt.status, AttemptStatus::Failed);
    assert!(unauthorized_attempt.pending_expansion.is_none());
    assert!(unauthorized_attempt
        .error_message
        .as_deref()
        .is_some_and(|message| message.contains("ExecutionOutput")));

    let foreign_tag = "adaptive-foreign-lineage";
    let (foreign_run_id, foreign_attempt_id) =
        running_claimed_attempt_with_output_names(&store, &seed, foreign_tag, vec!["result"]).await;
    let rejected = store
        .commit_attempt_callback(
            |output| output.value.validate("output"),
            &request_id("adaptive-foreign-lineage-complete"),
            AttemptCallbackCommit {
                identity: compute_endpoint_callback_identity(
                    foreign_tag,
                    foreign_attempt_id,
                    foreign_run_id,
                    seed.compute_endpoint_id,
                    seed.compute_endpoint_backend_id,
                    seed.connection_generation,
                ),
                kind: RuntimeCallbackKind::BlockComplete,
                completion: Some(completion),
                failure: None,
            },
        )
        .await
        .expect("admit unrelated same-lab output lineage");
    let accepted_attempt = rejected.attempt.expect("accepted attempt");
    assert_eq!(accepted_attempt.status, AttemptStatus::Running);
    assert!(accepted_attempt.pending_expansion.is_some());
    assert!(accepted_attempt.error_message.is_none());
}

#[tokio::test]
async fn terminal_callback_racing_durable_kill_confirms_cancellation_once() {
    let Some(store) = connect_store().await else {
        return;
    };
    let pool = store.pool().clone();
    let seed = seed(&pool).await;
    for (tag, kind, completion, error_message) in [
        (
            "callback-complete-after-kill",
            RuntimeCallbackKind::BlockComplete,
            Some(BlockCompletion::Outputs {
                outputs: BTreeMap::from([(
                    "result".to_string(),
                    LogicalValue::Integer("42".into()),
                )]),
            }),
            None,
        ),
        (
            "callback-failed-after-kill",
            RuntimeCallbackKind::BlockFailed,
            None,
            Some("worker exited while cancellation crossed the wire".to_string()),
        ),
    ] {
        let (run_id, attempt_id) =
            running_claimed_attempt_with_output_names(&store, &seed, tag, vec!["result"]).await;
        store
            .request_run_kill(&request_id(&format!("{tag}-request")), run_id)
            .await
            .expect("request callback kill");
        let identity = compute_endpoint_callback_identity(
            tag,
            attempt_id,
            run_id,
            seed.compute_endpoint_id,
            seed.compute_endpoint_backend_id,
            seed.connection_generation,
        );
        let callback_request_id = request_id(tag);
        let callback = store
            .commit_attempt_callback(
                |output| output.value.validate("output"),
                &callback_request_id,
                AttemptCallbackCommit {
                    identity: identity.clone(),
                    kind,
                    completion: completion.clone(),
                    failure: error_message.clone().map(|message| {
                        athena_core_control_service::store::AttemptCallbackFailure {
                            failure: athena_core_control::Failure::known(
                                athena_core_control::FailureKind::Internal,
                                "block_failed",
                                message,
                            ),
                            traceback: String::new(),
                        }
                    }),
                },
            )
            .await
            .expect("raced terminal callback confirms durable cancellation");
        assert!(callback.changed);
        assert_eq!(
            callback.attempt.expect("killed attempt").status,
            AttemptStatus::Killed
        );
        assert!(callback.outputs.is_empty());
        assert!(matches!(
            callback.notification,
            Some(RunLiveNotification::Status { ref run })
                if run.run_id == run_id && run.status == RunStatus::Killed
        ));
        assert_eq!(
            store.get_run_status(run_id).await.expect("read killed run"),
            RunStatus::Killed
        );
        let output_count: i64 = sqlx::query_scalar!(
            "SELECT COUNT(*)::bigint AS \"value!\" FROM execution_outputs \
             WHERE execution_attempt_id = $1",
            attempt_id,
        )
        .fetch_one(&pool)
        .await
        .expect("count raced callback outputs");
        assert_eq!(output_count, 0);

        let replay = store
            .commit_attempt_callback(
                |output| output.value.validate("output"),
                &callback_request_id,
                AttemptCallbackCommit {
                    identity,
                    kind,
                    completion,
                    failure: error_message.map(|message| {
                        athena_core_control_service::store::AttemptCallbackFailure {
                            failure: athena_core_control::Failure::known(
                                athena_core_control::FailureKind::Internal,
                                "block_failed",
                                message,
                            ),
                            traceback: String::new(),
                        }
                    }),
                },
            )
            .await
            .expect("raced terminal callback replay");
        assert!(replay.idempotent_replay);
        assert_eq!(
            replay.attempt.expect("replayed killed attempt").status,
            AttemptStatus::Killed
        );
    }
}

#[tokio::test]
async fn public_node_kill_replays_the_snapshot_captured_by_its_mutation() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let created = create_run(
        &store,
        &seed,
        xt::workflow(std::collections::BTreeMap::from([(
            "target".into(),
            xt::leaf("target"),
        )])),
    )
    .await;
    let run_id = created.run_id;
    start_run(&store, run_id, "snapshot-node-start").await;
    let principal = SessionApiPrincipal::Human {
        user_id: seed.user_id,
    };
    let first = store
        .request_authorized_node_kill(&principal, "kill", run_id, vec!["target".into()])
        .await
        .unwrap();
    let (_, paused) = store
        .pause_authorized_run(&principal, "pause", run_id, None)
        .await
        .unwrap();
    assert!(paused.resource_version > first.resource_version);
    let replay = store
        .request_authorized_node_kill(&principal, "kill", run_id, vec!["target".into()])
        .await
        .unwrap();
    assert_eq!(replay, first);
}

#[tokio::test]
async fn node_kill_replay_rejects_delimiter_colliding_node_sets() {
    let Some(store) = connect_store().await else {
        return;
    };
    let pool = store.pool().clone();
    let seed = seed(&pool).await;
    let run = create_run(
        &store,
        &seed,
        xt::workflow(std::collections::BTreeMap::from([
            ("a".into(), xt::leaf("a")),
            ("b,c".into(), xt::leaf("b,c")),
            ("a,b".into(), xt::leaf("a,b")),
            ("c".into(), xt::leaf("c")),
        ])),
    )
    .await;
    let run_id = run.run_id;
    start_run(&store, run_id, "node-kill-delimiter-collision-start").await;
    let second_set_attempt_ids = [
        create_attempt(&store, run_id, "a,b")
            .await
            .execution_attempt_id,
        create_attempt(&store, run_id, "c")
            .await
            .execution_attempt_id,
    ];
    let first_set = vec!["a".to_string(), "b,c".to_string()];
    let second_set = vec!["a,b".to_string(), "c".to_string()];
    assert_eq!(
        first_set.join(","),
        second_set.join(","),
        "the regression fixture must collide under the retired delimiter encoding"
    );

    let kill_request_id = request_id("node-kill-delimiter-collision");
    let first = store
        .request_node_kill(&kill_request_id, run_id, first_set.clone())
        .await
        .expect("commit first node-kill command");
    assert!(!first.idempotent_replay);
    let replay = store
        .request_node_kill(
            &kill_request_id,
            run_id,
            vec![first_set[1].clone(), first_set[0].clone()],
        )
        .await
        .expect("replay semantically identical normalized node set");
    assert!(replay.idempotent_replay);
    let second_statuses_before = [
        db_attempt_status(&pool, second_set_attempt_ids[0]).await,
        db_attempt_status(&pool, second_set_attempt_ids[1]).await,
    ];

    let conflict = store
        .request_node_kill(&kill_request_id, run_id, second_set)
        .await
        .expect_err("same key with a different normalized node set must conflict");
    assert!(
        matches!(
            conflict,
            StoreError::Conflict(ref message)
                if message.contains("different normalized node set")
        ),
        "unexpected delimiter-collision result: {conflict}"
    );
    assert_eq!(
        [
            db_attempt_status(&pool, second_set_attempt_ids[0]).await,
            db_attempt_status(&pool, second_set_attempt_ids[1]).await,
        ],
        second_statuses_before,
        "the conflicting command must not mutate its alternate node set"
    );
    let ledger = sqlx::query!(
        "SELECT command_scope, request_digest \
         FROM core_control_idempotency_keys \
         WHERE request_id = $1 \
           AND command_kind = 'request_node_kill' \
           AND run_id = $2",
        kill_request_id,
        run_id,
    )
    .fetch_one(&pool)
    .await
    .expect("read canonical node-kill ledger");
    let canonical_first =
        athena_core_control_service::store::canonical_normalized_node_ids(&first_set)
            .expect("serialize first delimiter-collision set");
    assert_eq!(ledger.command_scope, run_id.to_string());
    assert_eq!(
        ledger.request_digest.as_deref(),
        Some(canonical_first.digest.as_str())
    );
}

#[tokio::test]
async fn run_kill_callback_atomically_closes_the_run_and_notifies_once() {
    let Some(store) = connect_store().await else {
        return;
    };
    let pool = store.pool().clone();
    let seed = seed(&pool).await;
    let (run_id, attempt_id) = placed_attempt(&store, &seed).await;
    let tag = "run-kill-confirmed";
    store
        .claim_attempt_dispatch(
            &request_id("run-kill-confirmed-claim"),
            attempt_id,
            dispatch_claim(tag, &seed),
        )
        .await
        .expect("claim confirmed run-kill attempt");
    let requested = store
        .request_run_kill(&request_id("run-kill-confirmed-request"), run_id)
        .await
        .expect("request confirmed run kill");
    assert_eq!(requested.status, RunStatus::Killing);
    assert!(store
        .mark_attempt_pending_placement(
            &request_id("run-kill-stale-placement"),
            attempt_id,
            seed.compute_pool_id,
            placement_update(),
        )
        .await
        .is_err());
    assert!(store
        .transition_run_status(
            &request_id("run-kill-bypass-closeout"),
            run_id,
            RunStatus::Killing,
            RunStatus::Killed,
            None,
        )
        .await
        .is_err());

    let callback_request_id = request_id("run-kill-confirmed-callback");
    let callback = store
        .commit_attempt_callback(
            |output| output.value.validate("output"),
            &callback_request_id,
            AttemptCallbackCommit {
                identity: action_callback_identity(
                    tag,
                    attempt_id,
                    seed.compute_endpoint_id,
                    seed.compute_endpoint_backend_id,
                    seed.connection_generation,
                ),
                kind: RuntimeCallbackKind::BlockKilled,
                completion: None,
                failure: None,
            },
        )
        .await
        .expect("commit confirmed kill callback");
    assert!(callback.changed);
    assert_eq!(
        callback.attempt.expect("confirmed attempt").status,
        AttemptStatus::Killed
    );
    assert!(matches!(
        callback.notification,
        Some(RunLiveNotification::Status { ref run })
            if run.run_id == run_id && run.status == RunStatus::Killed
    ));
    assert_eq!(
        store.get_run_status(run_id).await.expect("read killed run"),
        RunStatus::Killed
    );

    let replay = store
        .commit_attempt_callback(
            |output| output.value.validate("output"),
            &callback_request_id,
            AttemptCallbackCommit {
                identity: action_callback_identity(
                    tag,
                    attempt_id,
                    seed.compute_endpoint_id,
                    seed.compute_endpoint_backend_id,
                    seed.connection_generation,
                ),
                kind: RuntimeCallbackKind::BlockKilled,
                completion: None,
                failure: None,
            },
        )
        .await
        .expect("replay confirmed kill callback");
    assert!(replay.idempotent_replay);
    assert!(replay.notification.is_none());
    let killed_event_count: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*)::bigint AS \"value!\" FROM events \
         WHERE run_id = $1 AND event_type = 'run_status' AND payload->>'status' = 'killed'",
        run_id
    )
    .fetch_one(&pool)
    .await
    .expect("count killed run events");
    assert_eq!(killed_event_count, 1);
}

#[tokio::test]
async fn expired_run_cancellation_fails_once_releases_quota_and_fences_late_callbacks() {
    let Some(store) = connect_store().await else {
        return;
    };
    let pool = store.pool().clone();
    let seed = seed(&pool).await;
    let (run_id, attempt_id) = placed_attempt(&store, &seed).await;
    let tag = "run-kill-unconfirmed";
    store
        .claim_attempt_dispatch(
            &request_id("run-kill-unconfirmed-claim"),
            attempt_id,
            dispatch_claim(tag, &seed),
        )
        .await
        .expect("claim unconfirmed run-kill attempt");
    store
        .request_run_kill(&request_id("run-kill-unconfirmed-request"), run_id)
        .await
        .expect("request unconfirmed run kill");
    let observed_at = chrono::Utc::now();
    expire_attempt_ownership(&pool, attempt_id, observed_at).await;
    sqlx::query!(
        "UPDATE execution_attempts SET kill_requested_at = NULL WHERE id = $1",
        attempt_id
    )
    .execute(&pool)
    .await
    .expect("remove timestamp to prove durable marker ownership");

    let swept = store
        .sweep_attempt_deadlines(
            &request_id("run-kill-unconfirmed-sweep"),
            seed.lab_id,
            observed_at,
            30,
        )
        .await
        .expect("sweep unconfirmed cancellation");
    assert_eq!(swept.progress_count, 1);
    assert_eq!(swept.unconfirmed_cancellation_count, 1);
    assert!(matches!(
        swept.notifications.as_slice(),
        [RunLiveNotification::Status { run }]
            if run.run_id == run_id && run.status == RunStatus::Failed
    ));
    assert_eq!(db_attempt_status(&pool, attempt_id).await, "failed");
    let cancellation_marker: Option<String> = sqlx::query_scalar!(
        "SELECT kill_error FROM execution_attempts WHERE id = $1",
        attempt_id
    )
    .fetch_one(&pool)
    .await
    .expect("read unconfirmed cancellation marker");
    assert_eq!(
        cancellation_marker.as_deref(),
        Some("unconfirmed_cancellation")
    );
    assert_eq!(
        store.get_run_status(run_id).await.expect("read failed run"),
        RunStatus::Failed
    );
    let durable_failure: Option<serde_json::Value> =
        sqlx::query_scalar!("SELECT failure FROM runs WHERE id = $1", run_id)
            .fetch_one(&pool)
            .await
            .expect("read unconfirmed cancellation failure");
    assert_eq!(
        durable_failure,
        Some(serde_json::json!({
            "kind": "internal",
            "code": "run_failed",
            "message": "Cancellation could not be confirmed after runtime ownership expired",
            "retryable": false,
            "certainty": "unknown",
        }))
    );
    assert_eq!(
        db_dispatch_identity(&pool, attempt_id).await,
        // Dispatch authority is released, while the accepted connection
        // generation remains immutable placement provenance for the terminal
        // run projection.
        (None, None, Some(1))
    );
    assert_eq!(
        store
            .count_active_runs_for_quota(seed.team_id)
            .await
            .expect("count active runs after unconfirmed cancellation"),
        0
    );

    let repeated = store
        .sweep_attempt_deadlines(
            &request_id("run-kill-unconfirmed-repeat"),
            seed.lab_id,
            observed_at + chrono::Duration::seconds(1),
            30,
        )
        .await
        .expect("repeat unconfirmed cancellation sweep");
    assert_eq!(repeated.progress_count, 0);
    assert_eq!(repeated.unconfirmed_cancellation_count, 0);
    assert!(repeated.notifications.is_empty());

    let late = store
        .commit_attempt_callback(
            |output| output.value.validate("output"),
            &request_id("run-kill-unconfirmed-late-callback"),
            AttemptCallbackCommit {
                identity: action_callback_identity(
                    tag,
                    attempt_id,
                    seed.compute_endpoint_id,
                    seed.compute_endpoint_backend_id,
                    seed.connection_generation,
                ),
                kind: RuntimeCallbackKind::BlockKilled,
                completion: None,
                failure: None,
            },
        )
        .await
        .expect("late callback is fenced as an ownership miss");
    assert!(late.attempt.is_none());
    assert!(!late.changed);
    assert_eq!(db_attempt_status(&pool, attempt_id).await, "failed");

    let failed_event_count: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*)::bigint AS \"value!\" FROM events \
         WHERE run_id = $1 AND event_type = 'run_status' AND payload->>'status' = 'failed'",
        run_id
    )
    .fetch_one(&pool)
    .await
    .expect("count failed run events");
    assert_eq!(failed_event_count, 1);
}

#[tokio::test]
async fn mixed_run_cancellation_outcomes_fail_independently_of_completion_order() {
    let Some(store) = connect_store().await else {
        return;
    };
    let pool = store.pool().clone();
    let seed = seed(&pool).await;

    for unconfirmed_finishes_first in [true, false] {
        let plan = xt::workflow(std::collections::BTreeMap::from([
            ("node-a".into(), xt::leaf("node-a")),
            ("node-b".into(), xt::leaf("node-b")),
        ]));
        let run = create_run(&store, &seed, plan).await;
        let run_id = run.run_id;
        store
            .transition_run_status(
                &request_id("mixed-kill-start"),
                run_id,
                RunStatus::Created,
                RunStatus::Running,
                None,
            )
            .await
            .expect("start mixed cancellation run");
        let mut attempts = BTreeMap::new();
        for node_id in ["node-a", "node-b"] {
            let attempt_id = create_attempt(&store, run_id, node_id)
                .await
                .execution_attempt_id;
            store
                .mark_attempt_pending_placement(
                    &request_id("mixed-kill-placement"),
                    attempt_id,
                    seed.compute_pool_id,
                    placement_update(),
                )
                .await
                .expect("place mixed cancellation attempt");
            drain_run_policy(&store, run_id).await;
            let tag = format!(
                "mixed-{}-{node_id}",
                if unconfirmed_finishes_first {
                    "timeout-first"
                } else {
                    "callback-first"
                }
            );
            store
                .claim_attempt_dispatch(
                    &request_id("mixed-kill-claim"),
                    attempt_id,
                    dispatch_claim(&tag, &seed),
                )
                .await
                .expect("claim mixed cancellation attempt");
            attempts.insert(node_id, (attempt_id, tag));
        }
        store
            .request_run_kill(&request_id("mixed-kill-request"), run_id)
            .await
            .expect("request mixed run kill");

        let (unconfirmed_attempt_id, _) = attempts["node-a"].clone();
        let (confirmed_attempt_id, confirmed_tag) = attempts["node-b"].clone();
        let observed_at = chrono::Utc::now();
        expire_attempt_ownership(&pool, unconfirmed_attempt_id, observed_at).await;

        if unconfirmed_finishes_first {
            let first = store
                .sweep_attempt_deadlines(
                    &request_id("mixed-timeout-first-sweep"),
                    seed.lab_id,
                    observed_at,
                    30,
                )
                .await
                .expect("sweep first mixed cancellation");
            assert!(first.notifications.is_empty());
            assert_eq!(
                store
                    .get_run_status(run_id)
                    .await
                    .expect("read killing run"),
                RunStatus::Killing
            );
        } else {
            let first = store
                .commit_attempt_callback(
                    |output| output.value.validate("output"),
                    &request_id("mixed-callback-first"),
                    AttemptCallbackCommit {
                        identity: action_callback_identity(
                            &confirmed_tag,
                            confirmed_attempt_id,
                            seed.compute_endpoint_id,
                            seed.compute_endpoint_backend_id,
                            seed.connection_generation,
                        ),
                        kind: RuntimeCallbackKind::BlockKilled,
                        completion: None,
                        failure: None,
                    },
                )
                .await
                .expect("commit first mixed callback");
            assert!(first.notification.is_none());
        }

        let final_notification = if unconfirmed_finishes_first {
            store
                .commit_attempt_callback(
                    |output| output.value.validate("output"),
                    &request_id("mixed-callback-last"),
                    AttemptCallbackCommit {
                        identity: action_callback_identity(
                            &confirmed_tag,
                            confirmed_attempt_id,
                            seed.compute_endpoint_id,
                            seed.compute_endpoint_backend_id,
                            seed.connection_generation,
                        ),
                        kind: RuntimeCallbackKind::BlockKilled,
                        completion: None,
                        failure: None,
                    },
                )
                .await
                .expect("commit final mixed callback")
                .notification
        } else {
            let final_sweep = store
                .sweep_attempt_deadlines(
                    &request_id("mixed-timeout-last-sweep"),
                    seed.lab_id,
                    observed_at,
                    30,
                )
                .await
                .expect("sweep final mixed cancellation");
            final_sweep.notifications.into_iter().next()
        };
        assert!(matches!(
            final_notification,
            Some(RunLiveNotification::Status { ref run })
                if run.run_id == run_id && run.status == RunStatus::Failed
        ));
        assert_eq!(
            store.get_run_status(run_id).await.expect("read mixed run"),
            RunStatus::Failed
        );
    }
}

#[tokio::test]
async fn node_only_unconfirmed_cancellation_leaves_run_resolution_to_the_engine() {
    let Some(store) = connect_store().await else {
        return;
    };
    let pool = store.pool().clone();
    let seed = seed(&pool).await;
    let (run_id, attempt_id) = placed_attempt(&store, &seed).await;
    store
        .claim_attempt_dispatch(
            &request_id("node-kill-unconfirmed-claim"),
            attempt_id,
            dispatch_claim("node-kill-unconfirmed", &seed),
        )
        .await
        .expect("claim node-kill attempt");
    let requested = store
        .request_node_kill(
            &request_id("node-kill-unconfirmed-request"),
            run_id,
            vec!["node-a".to_string()],
        )
        .await
        .expect("request node kill");
    assert_eq!(requested.status, RunStatus::Running);
    let observed_at = chrono::Utc::now();
    expire_attempt_ownership(&pool, attempt_id, observed_at).await;

    let swept = store
        .sweep_attempt_deadlines(
            &request_id("node-kill-unconfirmed-sweep"),
            seed.lab_id,
            observed_at,
            30,
        )
        .await
        .expect("sweep node-only unconfirmed cancellation");
    assert_eq!(swept.unconfirmed_cancellation_count, 1);
    assert!(swept.notifications.is_empty());
    assert_eq!(db_attempt_status(&pool, attempt_id).await, "failed");
    assert_eq!(
        store.get_run_status(run_id).await.expect("read active run"),
        RunStatus::Running
    );
}

#[tokio::test]
async fn connection_generation_expiry_uses_the_same_unconfirmed_cancellation_closeout() {
    let Some(store) = connect_store().await else {
        return;
    };
    let pool = store.pool().clone();
    let seed = seed(&pool).await;
    let connection_generation = 2;
    let (compute_endpoint_id, compute_endpoint_backend_id) =
        seed_connected_runner_endpoint(&pool, &seed, connection_generation).await;

    let (run_id, attempt_id) = placed_attempt(&store, &seed).await;
    let mut claim = dispatch_claim("endpoint-generation-kill-expiry", &seed);
    claim.compute_endpoint_id = Some(compute_endpoint_id);
    claim.compute_endpoint_backend_id = compute_endpoint_backend_id;
    claim.claimed_connection_generation = connection_generation;
    claim.lease_expires_at = Some(chrono::Utc::now() + chrono::Duration::seconds(60));
    store
        .claim_attempt_dispatch(
            &request_id("endpoint-generation-kill-expiry-claim"),
            attempt_id,
            claim,
        )
        .await
        .expect("claim endpoint generation kill fixture");
    store
        .request_run_kill(
            &request_id("endpoint-generation-kill-expiry-request"),
            run_id,
        )
        .await
        .expect("request endpoint generation run kill");

    let replacement_connection_generation = connection_generation + 1;
    let replacement_connection_owner_id = Uuid::new_v4();
    sqlx::query!(
        "UPDATE compute_endpoints \
         SET connection_generation = $2, connection_owner_id = $3, \
             connection_lease_expires_at = now() + interval '5 minutes' \
         WHERE id = $1",
        compute_endpoint_id,
        replacement_connection_generation,
        replacement_connection_owner_id,
    )
    .execute(&pool)
    .await
    .expect("replace endpoint generation before reconciliation");
    let observed_at = chrono::Utc::now();
    let grace = store
        .get_attempt(attempt_id)
        .await
        .unwrap()
        .runner_reconnect_grace_seconds
        .expect("configured reconnect grace");

    let outcome = store
        .reconcile_connection_generation_attempts(
            &request_id("endpoint-generation-kill-expiry-reconcile"),
            compute_endpoint_id,
            connection_generation,
            replacement_connection_generation,
            replacement_connection_owner_id,
            "compute endpoint disconnected",
            observed_at - chrono::Duration::seconds(i64::from(grace) + 1),
            observed_at,
        )
        .await
        .expect("reconcile expired endpoint generation cancellation");
    assert_eq!(outcome.unconfirmed_cancellation_count, 1);
    assert!(matches!(
        outcome.notifications.as_slice(),
        [RunLiveNotification::Status { run }]
            if run.run_id == run_id && run.status == RunStatus::Failed
    ));
    assert_eq!(db_attempt_status(&pool, attempt_id).await, "failed");
    assert_eq!(
        store
            .get_run_status(run_id)
            .await
            .expect("read endpoint-generation failed run"),
        RunStatus::Failed
    );
}

#[tokio::test]
async fn stale_replacement_generation_cannot_sweep_an_older_attempt_cohort() {
    let Some(store) = connect_store().await else {
        return;
    };
    let pool = store.pool().clone();
    let seed = seed(&pool).await;
    let (_run_id, attempt_id) = placed_attempt(&store, &seed).await;
    let mut claim = dispatch_claim("stale-replacement-sweep", &seed);
    claim.lease_expires_at = Some(chrono::Utc::now() + chrono::Duration::minutes(5));
    store
        .claim_attempt_dispatch(
            &request_id("stale-replacement-sweep-claim"),
            attempt_id,
            claim,
        )
        .await
        .expect("claim stale replacement fixture");
    let before = store
        .get_attempt(attempt_id)
        .await
        .expect("attempt before sweep");

    let current_owner_id = Uuid::new_v4();
    sqlx::query!(
        "UPDATE compute_endpoints \
         SET connection_generation = 3, connection_owner_id = $2, \
             connection_lease_expires_at = now() + interval '5 minutes' \
         WHERE id = $1",
        seed.compute_endpoint_id,
        current_owner_id,
    )
    .execute(&pool)
    .await
    .expect("advance endpoint past the stale replacement");

    let observed_at = chrono::Utc::now();
    let error = store
        .reconcile_connection_generation_attempts(
            &request_id("stale-replacement-sweep"),
            seed.compute_endpoint_id,
            1,
            2,
            current_owner_id,
            "replacement snapshot omitted attempt",
            observed_at,
            observed_at,
        )
        .await
        .expect_err("generation two cannot sweep after generation three wins");
    assert!(error
        .to_string()
        .contains("replacement endpoint generation is no longer current"));
    let after = store
        .get_attempt(attempt_id)
        .await
        .expect("attempt after sweep");
    assert_eq!(after.status, before.status);
    assert_eq!(after.lease_expires_at, before.lease_expires_at);
}

#[tokio::test]
async fn terminal_callback_survives_transport_outage_but_not_generation_advance() {
    let Some(store) = connect_store().await else {
        return;
    };
    let pool = store.pool().clone();
    let seed = seed(&pool).await;
    let (outage_run_id, outage_attempt_id) = placed_attempt(&store, &seed).await;
    let (stale_run_id, stale_attempt_id) = placed_attempt(&store, &seed).await;
    for (tag, attempt_id) in [
        ("outage-terminal", outage_attempt_id),
        ("advanced-terminal", stale_attempt_id),
    ] {
        store
            .claim_attempt_dispatch(
                &request_id(&format!("{tag}-claim")),
                attempt_id,
                dispatch_claim(tag, &seed),
            )
            .await
            .expect("claim terminal callback fixture");
    }

    sqlx::query!(
        "UPDATE compute_endpoints \
         SET status = 'disconnected', connection_lease_expires_at = now() - interval '1 minute' \
         WHERE id = $1",
        seed.compute_endpoint_id,
    )
    .execute(&pool)
    .await
    .expect("simulate same-generation transport outage");
    let outage = store
        .commit_attempt_callback(
            |output| output.value.validate("output"),
            &request_id("outage-terminal-callback"),
            AttemptCallbackCommit {
                identity: compute_endpoint_callback_identity(
                    "outage-terminal",
                    outage_attempt_id,
                    outage_run_id,
                    seed.compute_endpoint_id,
                    seed.compute_endpoint_backend_id,
                    seed.connection_generation,
                ),
                kind: RuntimeCallbackKind::BlockComplete,
                completion: Some(BlockCompletion::Outputs {
                    outputs: BTreeMap::new(),
                }),
                failure: None,
            },
        )
        .await
        .expect("same-generation terminal callback");
    assert!(outage.changed);
    assert_eq!(
        outage.attempt.expect("outage callback attempt").status,
        AttemptStatus::Succeeded
    );

    let event_count_before: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*)::bigint AS \"value!\" FROM events WHERE run_id = $1",
        stale_run_id,
    )
    .fetch_one(&pool)
    .await
    .expect("events before stale callback");
    sqlx::query!(
        "UPDATE compute_endpoints \
         SET status = 'connected', connection_generation = 2, connection_owner_id = $2, \
             connection_lease_expires_at = now() + interval '5 minutes' \
         WHERE id = $1",
        seed.compute_endpoint_id,
        Uuid::new_v4(),
    )
    .execute(&pool)
    .await
    .expect("advance endpoint generation");
    let stale_action = store
        .match_action_attempt(ActionAttemptMatch {
            identity: ActionAttemptIdentity {
                execution_attempt_id: stale_attempt_id,
                compute_endpoint_id: seed.compute_endpoint_id,
                compute_endpoint_backend_id: seed.compute_endpoint_backend_id,

                dispatch_id: "dispatch-advanced-terminal".to_string(),
                capability: ActionAttemptCapability::new("token-advanced-terminal".to_string())
                    .expect("stale action capability"),
            },
            accepted_statuses: vec![AttemptStatus::Dispatched],
        })
        .await
        .expect("stale action match is an ownership miss");
    assert!(stale_action.attempt.is_none());
    let stale = store
        .commit_attempt_callback(
            |output| output.value.validate("output"),
            &request_id("advanced-terminal-callback"),
            AttemptCallbackCommit {
                identity: compute_endpoint_callback_identity(
                    "advanced-terminal",
                    stale_attempt_id,
                    stale_run_id,
                    seed.compute_endpoint_id,
                    seed.compute_endpoint_backend_id,
                    seed.connection_generation,
                ),
                kind: RuntimeCallbackKind::BlockComplete,
                completion: Some(BlockCompletion::Outputs {
                    outputs: BTreeMap::new(),
                }),
                failure: None,
            },
        )
        .await
        .expect("stale terminal callback is an ownership miss");
    assert!(stale.attempt.is_none());
    assert!(!stale.changed);
    assert_eq!(
        db_attempt_status(&pool, stale_attempt_id).await,
        "dispatched"
    );
    let output_count: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*)::bigint AS \"value!\" FROM execution_outputs \
         WHERE execution_attempt_id = $1",
        stale_attempt_id,
    )
    .fetch_one(&pool)
    .await
    .expect("outputs after stale callback");
    assert_eq!(output_count, 0);
    let event_count_after: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*)::bigint AS \"value!\" FROM events WHERE run_id = $1",
        stale_run_id,
    )
    .fetch_one(&pool)
    .await
    .expect("events after stale callback");
    assert_eq!(event_count_after, event_count_before);
}

#[tokio::test]
async fn same_generation_owner_replacement_fences_session_lease_renewal_only() {
    let Some(store) = connect_store().await else {
        return;
    };
    let pool = store.pool().clone();
    let seed = seed(&pool).await;
    let original_owner_id = Uuid::new_v4();
    sqlx::query!(
        "UPDATE compute_endpoints \
         SET connection_owner_id = $2, connection_lease_expires_at = now() + interval '5 minutes' \
         WHERE id = $1",
        seed.compute_endpoint_id,
        original_owner_id,
    )
    .execute(&pool)
    .await
    .expect("bind original endpoint session owner");
    let (run_id, attempt_id) = placed_attempt(&store, &seed).await;
    let mut claim = dispatch_claim("owner-replacement-renewal", &seed);
    claim.connection_owner_id = Some(original_owner_id);
    claim.lease_expires_at = Some(chrono::Utc::now() + chrono::Duration::seconds(30));
    store
        .claim_attempt_dispatch(
            &request_id("owner-replacement-renewal-claim"),
            attempt_id,
            claim,
        )
        .await
        .expect("claim under original endpoint owner");
    let before = store
        .get_attempt(attempt_id)
        .await
        .expect("attempt before stale renewal");

    sqlx::query!(
        "UPDATE compute_endpoints SET connection_owner_id = $2 WHERE id = $1",
        seed.compute_endpoint_id,
        Uuid::new_v4(),
    )
    .execute(&pool)
    .await
    .expect("replace same-generation stream owner");
    let (_new_run_id, new_attempt_id) = placed_attempt(&store, &seed).await;
    let mut stale_claim = dispatch_claim("stale-owner-new-claim", &seed);
    stale_claim.connection_owner_id = Some(original_owner_id);
    let stale_claim_error = store
        .claim_attempt_dispatch(
            &request_id("stale-owner-new-claim"),
            new_attempt_id,
            stale_claim,
        )
        .await
        .expect("stale endpoint deferral");
    assert_eq!(
        stale_claim_error,
        AttemptDispatchOutcome::Deferred(AttemptDispatchDeferral::EndpointChanged)
    );
    assert_eq!(
        store
            .get_attempt(new_attempt_id)
            .await
            .expect("new attempt after stale claim")
            .status,
        AttemptStatus::PendingPlacement,
    );
    let renewed = store
        .renew_attempt_leases(
            &request_id("owner-replacement-renewal"),
            AttemptLeaseRenewal {
                execution_attempt_ids: vec![attempt_id],
                compute_endpoint_id: Some(seed.compute_endpoint_id),
                connection_generation: seed.connection_generation,
                connection_owner_id: Some(original_owner_id),
                accepted_statuses: vec![AttemptStatus::Dispatched],
                lease_ttl_seconds: 120,
            },
        )
        .await
        .expect("stale session renewal is an empty ownership miss");
    assert!(renewed.is_empty());
    assert_eq!(
        store
            .get_attempt(attempt_id)
            .await
            .expect("attempt after stale renewal")
            .lease_expires_at,
        before.lease_expires_at,
    );
    let stale_event = store
        .commit_endpoint_attempt_callback(
            |output| output.value.validate("output"),
            &request_id("owner-replacement-attempt-event"),
            original_owner_id,
            AttemptCallbackCommit {
                identity: compute_endpoint_callback_identity(
                    "owner-replacement-renewal",
                    attempt_id,
                    run_id,
                    seed.compute_endpoint_id,
                    seed.compute_endpoint_backend_id,
                    seed.connection_generation,
                ),
                kind: RuntimeCallbackKind::BlockComplete,
                completion: Some(BlockCompletion::Outputs {
                    outputs: BTreeMap::new(),
                }),
                failure: None,
            },
        )
        .await
        .expect("stale endpoint-session event is an ownership miss");
    assert!(stale_event.attempt.is_none());
    assert!(!stale_event.changed);
    assert_eq!(db_attempt_status(&pool, attempt_id).await, "dispatched");

    let direct = store
        .match_action_attempt(ActionAttemptMatch {
            identity: ActionAttemptIdentity {
                execution_attempt_id: attempt_id,
                compute_endpoint_id: seed.compute_endpoint_id,
                compute_endpoint_backend_id: seed.compute_endpoint_backend_id,

                dispatch_id: "dispatch-owner-replacement-renewal".to_string(),
                capability: ActionAttemptCapability::new(
                    "token-owner-replacement-renewal".to_string(),
                )
                .expect("action capability"),
            },
            accepted_statuses: vec![AttemptStatus::Dispatched],
        })
        .await
        .expect("direct action authority is generation-scoped");
    assert!(direct.attempt.is_some());
}

#[tokio::test]
async fn retryable_endpoint_failure_is_owner_fenced_replayable_and_policy_bounded() {
    let Some(store) = connect_store().await else {
        return;
    };
    let pool = store.pool().clone();
    let seed = seed(&pool).await;
    let connection_owner_id = Uuid::new_v4();
    sqlx::query!(
        "UPDATE compute_endpoints \
         SET connection_owner_id = $2, connection_lease_expires_at = now() + interval '5 minutes' \
         WHERE id = $1",
        seed.compute_endpoint_id,
        connection_owner_id,
    )
    .execute(&pool)
    .await
    .expect("bind retryable failure endpoint owner");

    let (run_id, attempt_id) = placed_attempt(&store, &seed).await;
    let retry_tag = "endpoint-retryable-failure";
    let mut claim = dispatch_claim(retry_tag, &seed);
    claim.connection_owner_id = Some(connection_owner_id);
    store
        .claim_attempt_dispatch(
            &request_id("endpoint-retryable-failure-claim"),
            attempt_id,
            claim,
        )
        .await
        .expect("claim retryable endpoint attempt");
    store
        .transition_attempt_status(
            &request_id("endpoint-retryable-failure-running"),
            run_id,
            "node-a",
            1,
            AttemptStatus::Dispatched,
            AttemptStatus::Running,
            empty_status_update(),
        )
        .await
        .expect("start retryable endpoint attempt");

    let retry_request_id = request_id("endpoint-retryable-failure-release");
    let retry_release = AttemptClaimRelease {
        identity: ActionAttemptIdentity {
            execution_attempt_id: attempt_id,
            compute_endpoint_id: seed.compute_endpoint_id,
            compute_endpoint_backend_id: seed.compute_endpoint_backend_id,

            dispatch_id: format!("dispatch-{retry_tag}"),
            capability: ActionAttemptCapability::new(format!("token-{retry_tag}"))
                .expect("retryable endpoint capability"),
        },
        reason: "endpoint process exited unexpectedly".to_string(),
        retryable: true,
        details: Some(serde_json::json!({"exit_code": 137})),
        observed_at: chrono::Utc::now(),
    };
    let mut wrong_capability_release = retry_release.clone();
    wrong_capability_release.identity.capability =
        ActionAttemptCapability::new("wrong-endpoint-retry-capability".to_string())
            .expect("wrong retry capability");
    let wrong_capability = store
        .release_endpoint_attempt_claim(
            &request_id("endpoint-retryable-wrong-capability"),
            athena_core_control_service::store::SupervisorFence {
                compute_endpoint_id: seed.compute_endpoint_id,
                connection_generation: seed.connection_generation,
                connection_owner_id: connection_owner_id,
            },
            attempt_id,
            wrong_capability_release,
        )
        .await;
    assert!(matches!(
        wrong_capability,
        Err(StoreError::NotFound {
            entity: "ExecutionAttempt",
            id,
        }) if id == attempt_id
    ));
    let stale_owner_release = store
        .release_endpoint_attempt_claim(
            &retry_request_id,
            athena_core_control_service::store::SupervisorFence {
                compute_endpoint_id: seed.compute_endpoint_id,
                connection_generation: seed.connection_generation,
                connection_owner_id: Uuid::new_v4(),
            },
            attempt_id,
            retry_release.clone(),
        )
        .await;
    assert!(matches!(
        stale_owner_release,
        Err(StoreError::NotFound {
            entity: "ExecutionAttempt",
            id,
        }) if id == attempt_id
    ));
    let before_release = store
        .get_attempt(attempt_id)
        .await
        .expect("attempt after stale endpoint owner");
    assert_eq!(before_release.status, AttemptStatus::Running);
    assert_eq!(before_release.system_retry_count.unwrap_or(0), 0);

    let released = store
        .release_endpoint_attempt_claim(
            &retry_request_id,
            athena_core_control_service::store::SupervisorFence {
                compute_endpoint_id: seed.compute_endpoint_id,
                connection_generation: seed.connection_generation,
                connection_owner_id: connection_owner_id,
            },
            attempt_id,
            retry_release.clone(),
        )
        .await
        .expect("release retryable endpoint attempt");
    assert_eq!(released.action, "requeued");
    assert_eq!(released.attempt.status, AttemptStatus::PendingPlacement);
    assert_eq!(released.attempt.system_retry_count, Some(1));
    assert!(!released.idempotent_replay);
    assert_eq!(
        released.attempt.materialized_node, before_release.materialized_node,
        "retry must retain the selected execution policy and immutable block environment"
    );

    let replacement_owner_id = Uuid::new_v4();
    sqlx::query!(
        "UPDATE compute_endpoints SET connection_owner_id = $2 WHERE id = $1",
        seed.compute_endpoint_id,
        replacement_owner_id,
    )
    .execute(&pool)
    .await
    .expect("replace endpoint stream after committed release");
    let replay = store
        .release_endpoint_attempt_claim(
            &retry_request_id,
            athena_core_control_service::store::SupervisorFence {
                compute_endpoint_id: seed.compute_endpoint_id,
                connection_generation: seed.connection_generation,
                connection_owner_id: connection_owner_id,
            },
            attempt_id,
            retry_release,
        )
        .await
        .expect("recover committed endpoint release response");
    assert!(replay.idempotent_replay);
    assert_eq!(replay.action, "requeued");
    assert_eq!(replay.attempt.status, AttemptStatus::PendingPlacement);
    assert_eq!(replay.attempt.system_retry_count, Some(1));
    assert_eq!(
        replay.attempt.materialized_node,
        before_release.materialized_node
    );
    let placement_failure_count: i64 = sqlx::query_scalar!(
        "SELECT jsonb_array_length(COALESCE(placement_failures, '[]'::jsonb))::bigint AS \"value!\" \
         FROM execution_attempts WHERE id = $1",
        attempt_id,
    )
    .fetch_one(&pool)
    .await
    .expect("count replay-safe retry placement failures");
    assert_eq!(placement_failure_count, 1);

    let (exhausted_run_id, exhausted_attempt_id) = placed_attempt(&store, &seed).await;
    let exhausted_tag = "endpoint-retry-exhausted";
    let mut exhausted_claim = dispatch_claim(exhausted_tag, &seed);
    exhausted_claim.connection_owner_id = Some(replacement_owner_id);
    store
        .claim_attempt_dispatch(
            &request_id("endpoint-retry-exhausted-claim"),
            exhausted_attempt_id,
            exhausted_claim,
        )
        .await
        .expect("claim exhausted endpoint attempt");
    store
        .transition_attempt_status(
            &request_id("endpoint-retry-exhausted-running"),
            exhausted_run_id,
            "node-a",
            1,
            AttemptStatus::Dispatched,
            AttemptStatus::Running,
            empty_status_update(),
        )
        .await
        .expect("start exhausted endpoint attempt");
    sqlx::query!(
        "UPDATE execution_attempts SET system_retry_count = system_retry_limit \
         WHERE id = $1",
        exhausted_attempt_id,
    )
    .execute(&pool)
    .await
    .expect("exhaust endpoint retry policy");

    let exhausted = store
        .release_endpoint_attempt_claim(
            &request_id("endpoint-retry-exhausted-release"),
            athena_core_control_service::store::SupervisorFence {
                compute_endpoint_id: seed.compute_endpoint_id,
                connection_generation: seed.connection_generation,
                connection_owner_id: replacement_owner_id,
            },
            exhausted_attempt_id,
            AttemptClaimRelease {
                identity: ActionAttemptIdentity {
                    execution_attempt_id: exhausted_attempt_id,
                    compute_endpoint_id: seed.compute_endpoint_id,
                    compute_endpoint_backend_id: seed.compute_endpoint_backend_id,

                    dispatch_id: format!("dispatch-{exhausted_tag}"),
                    capability: ActionAttemptCapability::new(format!("token-{exhausted_tag}"))
                        .expect("exhausted endpoint capability"),
                },
                reason: "endpoint process exited unexpectedly".to_string(),
                retryable: true,
                details: None,
                observed_at: chrono::Utc::now(),
            },
        )
        .await
        .expect("fail endpoint attempt after retry exhaustion");
    assert_eq!(exhausted.action, "failed");
    assert_eq!(exhausted.attempt.status, AttemptStatus::Failed);
    assert_eq!(
        exhausted.attempt.system_retry_count,
        exhausted.attempt.system_retry_limit
    );
}

#[tokio::test]
async fn action_callback_requires_the_current_endpoint_backend_generation() {
    let Some(store) = connect_store().await else {
        return;
    };
    let pool = store.pool().clone();
    let seed = seed(&pool).await;
    let (_run_id, attempt_id) = placed_attempt(&store, &seed).await;
    let initial_generation = 1;
    let current_generation = 2;
    let (compute_endpoint_id, compute_endpoint_backend_id) =
        seed_connected_runner_endpoint(&pool, &seed, initial_generation).await;
    let mut claim = dispatch_claim("endpoint-owner", &seed);
    claim.compute_endpoint_id = Some(compute_endpoint_id);
    claim.compute_endpoint_backend_id = compute_endpoint_backend_id;
    claim.claimed_connection_generation = initial_generation;
    claim.lease_expires_at = Some(chrono::Utc::now() + chrono::Duration::seconds(60));
    store
        .claim_attempt_dispatch(&request_id("endpoint-owner-claim"), attempt_id, claim)
        .await
        .expect("claim endpoint callback fixture");

    sqlx::query!(
        "UPDATE compute_endpoints SET connection_generation = $2 WHERE id = $1",
        compute_endpoint_id,
        current_generation
    )
    .execute(&pool)
    .await
    .expect("simulate endpoint reconnect");
    sqlx::query!(
        "UPDATE execution_attempts SET claimed_connection_generation = $2 WHERE id = $1",
        attempt_id,
        current_generation
    )
    .execute(&pool)
    .await
    .expect("move attempt to the current endpoint generation");

    let wrong_capability = store
        .commit_attempt_callback(
            |output| output.value.validate("output"),
            &request_id("action-wrong-capability"),
            AttemptCallbackCommit {
                identity: action_callback_identity(
                    "wrong-capability",
                    attempt_id,
                    compute_endpoint_id,
                    compute_endpoint_backend_id,
                    current_generation,
                ),
                kind: RuntimeCallbackKind::BlockComplete,
                completion: Some(BlockCompletion::Outputs {
                    outputs: BTreeMap::new(),
                }),
                failure: None,
            },
        )
        .await
        .expect("wrong action capability is an ordinary ownership miss");
    assert!(wrong_capability.attempt.is_none());
    assert!(!wrong_capability.changed);
    assert_eq!(db_attempt_status(&pool, attempt_id).await, "dispatched");
    sqlx::query!(
        "UPDATE execution_attempts SET error_message = 'Runner accepted dispatch' WHERE id = $1",
        attempt_id,
    )
    .execute(&pool)
    .await
    .expect("seed callback status message");

    let stable_identity = action_callback_identity(
        "endpoint-owner",
        attempt_id,
        compute_endpoint_id,
        compute_endpoint_backend_id,
        current_generation,
    );
    let current = athena_core_control_service::store::action_tasks::claim_action_task(
        &pool,
        None,
        athena_core_control_service::store::ActionTaskClaim {
            identity: ActionAttemptIdentity {
                execution_attempt_id: attempt_id,
                compute_endpoint_id,
                compute_endpoint_backend_id,

                dispatch_id: stable_identity.dispatch_id.clone(),
                capability: stable_identity.capability.clone(),
            },
            lease_ttl_seconds: 120,
        },
    )
    .await
    .expect("stable task handoff after reconnect");
    assert!(current.started);
    let current_attempt = current.attempt.expect("current attempt");
    assert_eq!(current_attempt.status, AttemptStatus::Running);
    assert_eq!(
        current_attempt.error_message, None,
        "task handoff clears the dispatch explanation"
    );

    let complete_request_id = request_id("action-complete-after-reconnect");
    let completed = store
        .commit_attempt_callback(
            |output| output.value.validate("output"),
            &complete_request_id,
            AttemptCallbackCommit {
                identity: stable_identity.clone(),
                kind: RuntimeCallbackKind::BlockComplete,
                completion: Some(BlockCompletion::Outputs {
                    outputs: BTreeMap::new(),
                }),
                failure: None,
            },
        )
        .await
        .expect("complete action with stable capability");
    assert!(completed.changed);
    assert_eq!(
        completed.attempt.expect("completed attempt").status,
        AttemptStatus::Succeeded
    );

    let committed_replay = store
        .commit_attempt_callback(
            |output| output.value.validate("output"),
            &complete_request_id,
            AttemptCallbackCommit {
                identity: stable_identity.clone(),
                kind: RuntimeCallbackKind::BlockComplete,
                completion: Some(BlockCompletion::Outputs {
                    outputs: BTreeMap::new(),
                }),
                failure: None,
            },
        )
        .await
        .expect("identical committed callback recovers its response");
    assert!(committed_replay.idempotent_replay);
    assert!(!committed_replay.changed);

    let terminal_new_request = store
        .commit_attempt_callback(
            |output| output.value.validate("output"),
            &request_id("action-new-request-after-terminal"),
            AttemptCallbackCommit {
                identity: stable_identity,
                kind: RuntimeCallbackKind::BlockComplete,
                completion: Some(BlockCompletion::Outputs {
                    outputs: BTreeMap::new(),
                }),
                failure: None,
            },
        )
        .await
        .expect("terminal action callback is an ordinary ownership miss");
    assert!(terminal_new_request.attempt.is_none());
    assert!(!terminal_new_request.changed);
}

#[tokio::test]
async fn failed_callback_records_one_replayable_run_event_without_an_implicit_wake() {
    let Some(store) = connect_store().await else {
        return;
    };
    let pool = store.pool().clone();
    let seed = seed(&pool).await;
    let (run_id, attempt_id) = placed_attempt(&store, &seed).await;
    let tag = "callback-failed-event";
    store
        .claim_attempt_dispatch(
            &request_id("callback-failed-event-claim"),
            attempt_id,
            dispatch_claim(tag, &seed),
        )
        .await
        .expect("claim failed callback fixture");
    let identity = compute_endpoint_callback_identity(
        tag,
        attempt_id,
        run_id,
        seed.compute_endpoint_id,
        seed.compute_endpoint_backend_id,
        seed.connection_generation,
    );
    let callback_request_id = request_id("callback-failed-event");
    let request = AttemptCallbackCommit {
        identity,
        kind: RuntimeCallbackKind::BlockFailed,
        completion: None,
        failure: Some(athena_core_control_service::store::AttemptCallbackFailure {
            failure: athena_core_control::Failure::known(
                athena_core_control::FailureKind::Internal,
                "block_failed",
                "callback failed".to_string(),
            ),
            traceback: String::new(),
        }),
    };

    let failed = store
        .commit_attempt_callback(
            |output| output.value.validate("output"),
            &callback_request_id,
            request.clone(),
        )
        .await
        .expect("commit failed callback");
    assert!(failed.changed);
    assert_eq!(
        failed.attempt.expect("failed attempt").status,
        AttemptStatus::Failed
    );

    let replay = store
        .commit_attempt_callback(
            |output| output.value.validate("output"),
            &callback_request_id,
            request,
        )
        .await
        .expect("replay failed callback");
    assert!(replay.idempotent_replay);
    assert!(!replay.changed);

    let failure_event_count: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*)::bigint AS \"value!\" \
         FROM events \
         WHERE run_id = $1 AND event_type = 'attempt_status' AND node_id = 'node-a' \
           AND payload ->> 'status' = 'failed' \
           AND payload ->> 'message' = 'block_failed: callback failed'",
        run_id,
    )
    .fetch_one(&pool)
    .await
    .expect("count callback failure events");
    assert_eq!(failure_event_count, 1);

    let implicit_wake_count: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*)::bigint AS \"value!\" \
         FROM session_directives \
         WHERE transcript_id = $1 AND source_run_id = $2",
        seed.transcript_id,
        run_id,
    )
    .fetch_one(&pool)
    .await
    .expect("count implicit callback wakes");
    assert_eq!(implicit_wake_count, 0);
}

#[tokio::test]
async fn terminal_run_failure_preserves_normalized_attempt_tracebacks_and_replay() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    for (code, message, traceback, expected) in [
        (
            "ValueError",
            "boom",
            "Traceback (most recent call last):\n  frame\nValueError: boom\n",
            "ValueError: boom\nTraceback (most recent call last):\n  frame\nValueError: boom",
        ),
        (
            "RuntimeError",
            "block failed",
            "",
            "RuntimeError: block failed",
        ),
    ] {
        let (run_id, attempt_id) = placed_attempt(&store, &seed).await;
        let tag = format!("terminal-traceback-{attempt_id}");
        store
            .claim_attempt_dispatch(
                &request_id("terminal-traceback-claim"),
                attempt_id,
                dispatch_claim(&tag, &seed),
            )
            .await
            .expect("claim traceback attempt");
        store
            .commit_attempt_callback(
                |output| output.value.validate("output"),
                &request_id("terminal-traceback-callback"),
                AttemptCallbackCommit {
                    identity: compute_endpoint_callback_identity(
                        &tag,
                        attempt_id,
                        run_id,
                        seed.compute_endpoint_id,
                        seed.compute_endpoint_backend_id,
                        seed.connection_generation,
                    ),
                    kind: RuntimeCallbackKind::BlockFailed,
                    completion: None,
                    failure: Some(athena_core_control_service::store::AttemptCallbackFailure {
                        failure: athena_core_control::Failure::known(
                            athena_core_control::FailureKind::Internal,
                            code,
                            message,
                        ),
                        traceback: traceback.to_owned(),
                    }),
                },
            )
            .await
            .expect("persist failed attempt diagnostic");
        let request_id = request_id("terminal-traceback-finalize");
        let outcome = store
            .finalize_terminal_payload_run(&request_id, run_id, false, &Default::default())
            .await
            .expect("terminalize using normalized diagnostic");
        assert_eq!(outcome.status, RunStatus::Failed);
        assert_eq!(outcome.error_message.as_deref(), Some(expected));
        let browser = store.get_run_browser_inspection(run_id).await.unwrap();
        let api = store.get_run_api_snapshot(run_id).await.unwrap();
        let failure = browser.overview.summary.failure.expect("terminal failure");
        failure.validate().expect("canonical failure");
        assert_eq!(failure.message, expected);
        assert_eq!(api.failure.as_ref(), Some(&failure));
        let replay = store
            .finalize_terminal_payload_run(&request_id, run_id, false, &Default::default())
            .await
            .expect("replay terminalization");
        assert!(replay.idempotent_replay);
        assert_eq!(replay.status, RunStatus::Failed);
        assert_eq!(replay.error_message, outcome.error_message);
    }
}

#[tokio::test]
async fn callback_final_output_validation_rolls_back_the_entire_output_set() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let artifact_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO artifacts \
         (id, content_hash, lab_id, created_by, name, tags, metadata, source_kind) \
         VALUES ($1, $2, $3, $4, 'callback-result', ARRAY[]::varchar[], '{}'::jsonb, \
                 'execution')",
        artifact_id,
        "a".repeat(64),
        seed.lab_id,
        seed.user_id
    )
    .execute(store.pool())
    .await
    .unwrap();
    let (run_id, attempt_id) =
        placed_attempt_with_output_names(&store, &seed, vec!["a_valid", "z_rejected"]).await;
    let tag = "callback-final-validation";
    let claim = dispatch_claim(tag, &seed);
    seed_attempt_artifact_inputs(store.pool(), attempt_id, vec![artifact_id.to_string()]).await;
    store
        .claim_attempt_dispatch(&request_id(tag), attempt_id, claim)
        .await
        .unwrap();
    let reference = LogicalValue::ArtifactRef(ArtifactRef {
        artifact_id: artifact_id.to_string(),
        name: None,
        external_uri: None,
        content: None,
    });
    let request = AttemptCallbackCommit {
        identity: compute_endpoint_callback_identity(
            tag,
            attempt_id,
            run_id,
            seed.compute_endpoint_id,
            seed.compute_endpoint_backend_id,
            seed.connection_generation,
        ),
        kind: RuntimeCallbackKind::BlockComplete,
        completion: Some(BlockCompletion::Outputs {
            outputs: BTreeMap::from([
                ("a_valid".into(), reference.clone()),
                ("z_rejected".into(), reference),
            ]),
        }),
        failure: None,
    };
    let request_id = request_id("callback-final-validation-result");
    let validate: athena_core_control_service::store::ExecutionOutputValidator = |output| {
        let LogicalValue::ArtifactRef(reference) = &output.value else {
            panic!("expected a canonical artifact reference")
        };
        assert_eq!(reference.name.as_deref(), Some("callback-result"));
        if output.output_name == "z_rejected" {
            Err("final output descriptor exceeds delivery limit".into())
        } else {
            Ok(())
        }
    };
    let outcome = store
        .commit_attempt_callback(validate, &request_id, request.clone())
        .await
        .unwrap();
    let attempt = outcome.attempt.unwrap();
    assert_eq!(attempt.status, AttemptStatus::Failed);
    assert_eq!(
        attempt.error_message.as_deref(),
        Some("final output descriptor exceeds delivery limit")
    );
    assert!(outcome.outputs.is_empty());
    let counts = sqlx::query!(
        r#"SELECT
            (SELECT COUNT(*) FROM execution_outputs WHERE execution_attempt_id = $1) AS "outputs!",
            (SELECT COUNT(*) FROM artifacts WHERE lab_id = $2) AS "artifacts!""#,
        attempt_id,
        seed.lab_id
    )
    .fetch_one(store.pool())
    .await
    .unwrap();
    assert_eq!(counts.outputs, 0);
    assert_eq!(
        counts.artifacts, 1,
        "all new artifact occurrences roll back"
    );
    let replay = store
        .commit_attempt_callback(validate, &request_id, request)
        .await
        .unwrap();
    assert!(replay.idempotent_replay);
    assert!(!replay.changed);
    assert!(replay.outputs.is_empty());
}

#[tokio::test]
async fn callback_result_publication_is_attempt_owned_atomic_and_replayable() {
    let Some(store) = connect_store().await else {
        return;
    };
    let pool = store.pool().clone();
    let seed = seed(&pool).await;
    let compute_endpoint_id = seed.compute_endpoint_id;
    let artifact_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO artifacts \
         (id, content_hash, lab_id, created_by, name, tags, metadata, source_kind) \
         VALUES ($1, $2, $3, $4, 'callback-result', ARRAY[]::varchar[], '{}'::jsonb, \
                 'execution')",
        artifact_id,
        "a".repeat(64),
        seed.lab_id,
        seed.user_id
    )
    .execute(&pool)
    .await
    .expect("seed callback artifact");

    let (failed_run_id, failed_attempt_id) =
        placed_attempt_with_output_names(&store, &seed, vec!["a_valid", "z_missing"]).await;
    let failed_claim = dispatch_claim("callback-atomic", &seed);
    seed_attempt_artifact_inputs(
        store.pool(),
        failed_attempt_id,
        vec![artifact_id.to_string()],
    )
    .await;
    store
        .claim_attempt_dispatch(
            &request_id("callback-atomic-claim"),
            failed_attempt_id,
            failed_claim,
        )
        .await
        .expect("claim atomic callback fixture");
    let failed_identity = compute_endpoint_callback_identity(
        "callback-atomic",
        failed_attempt_id,
        failed_run_id,
        compute_endpoint_id,
        seed.compute_endpoint_backend_id,
        seed.connection_generation,
    );
    let failed_outputs = BTreeMap::from([
        (
            "a_valid".to_string(),
            LogicalValue::ArtifactRef(ArtifactRef {
                artifact_id: artifact_id.to_string(),
                name: None,
                external_uri: None,
                content: None,
            }),
        ),
        (
            "z_missing".to_string(),
            LogicalValue::ArtifactRef(ArtifactRef {
                artifact_id: Uuid::new_v4().to_string(),
                name: None,
                external_uri: None,
                content: None,
            }),
        ),
    ]);
    let failed_request_id = request_id("callback-atomic-result");
    let failed_request = AttemptCallbackCommit {
        identity: failed_identity,
        kind: RuntimeCallbackKind::BlockComplete,
        completion: Some(BlockCompletion::Outputs {
            outputs: failed_outputs,
        }),
        failure: None,
    };
    let failed = store
        .commit_attempt_callback(
            |output| output.value.validate("output"),
            &failed_request_id,
            failed_request.clone(),
        )
        .await
        .expect("invalid result commits one failed projection");
    assert!(failed.changed);
    assert_eq!(
        failed.attempt.expect("failed attempt").status,
        AttemptStatus::Failed
    );
    assert!(failed.outputs.is_empty(), "partial outputs cannot escape");
    let failed_output_count: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*)::bigint AS \"value!\" FROM execution_outputs WHERE execution_attempt_id = $1",
        failed_attempt_id
    )
    .fetch_one(&pool)
    .await
    .expect("count failed callback outputs");
    assert_eq!(failed_output_count, 0);
    let failed_replay = store
        .commit_attempt_callback(
            |output| output.value.validate("output"),
            &failed_request_id,
            failed_request,
        )
        .await
        .expect("replay invalid callback result");
    assert!(failed_replay.idempotent_replay);
    assert!(!failed_replay.changed);
    let failure_event_count: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*)::bigint AS \"value!\" \
         FROM events \
         WHERE run_id = $1 AND event_type = 'attempt_status' AND node_id = 'node-a' \
           AND payload ->> 'status' = 'failed'",
        failed_run_id,
    )
    .fetch_one(&pool)
    .await
    .expect("count output-validation failure events");
    assert_eq!(failure_event_count, 1);
    let implicit_wake_count: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*)::bigint AS \"value!\" \
         FROM session_directives \
         WHERE transcript_id = $1 AND source_run_id = $2",
        seed.transcript_id,
        failed_run_id,
    )
    .fetch_one(&pool)
    .await
    .expect("count implicit output-validation wakes");
    assert_eq!(implicit_wake_count, 0);

    let (success_run_id, success_attempt_id) =
        placed_attempt_with_output_names(&store, &seed, vec!["result"]).await;
    let success_claim = dispatch_claim("callback-success", &seed);
    seed_attempt_artifact_inputs(
        store.pool(),
        success_attempt_id,
        vec![artifact_id.to_string()],
    )
    .await;
    store
        .claim_attempt_dispatch(
            &request_id("callback-success-claim"),
            success_attempt_id,
            success_claim,
        )
        .await
        .expect("claim successful callback fixture");
    let success_identity = compute_endpoint_callback_identity(
        "callback-success",
        success_attempt_id,
        success_run_id,
        compute_endpoint_id,
        seed.compute_endpoint_backend_id,
        seed.connection_generation,
    );
    let success_outputs = BTreeMap::from([(
        "result".to_string(),
        LogicalValue::ArtifactRef(ArtifactRef {
            artifact_id: artifact_id.to_string(),
            name: None,
            external_uri: None,
            content: None,
        }),
    )]);
    let success_request_id = request_id("callback-success-result");
    let success = store
        .commit_attempt_callback(
            |output| output.value.validate("output"),
            &success_request_id,
            AttemptCallbackCommit {
                identity: success_identity.clone(),
                kind: RuntimeCallbackKind::BlockComplete,
                completion: Some(BlockCompletion::Outputs {
                    outputs: success_outputs.clone(),
                }),
                failure: None,
            },
        )
        .await
        .expect("publish callback result");
    assert!(success.changed);
    assert_eq!(
        success.attempt.expect("successful attempt").status,
        AttemptStatus::Succeeded
    );
    assert_eq!(success.outputs.len(), 1);
    assert_eq!(
        success.outputs[0].owner,
        ExecutionOutputOwner::Attempt(success_attempt_id)
    );
    let output_id = success.outputs[0].execution_output_id;

    let replay = store
        .commit_attempt_callback(
            |output| output.value.validate("output"),
            &success_request_id,
            AttemptCallbackCommit {
                identity: success_identity,
                kind: RuntimeCallbackKind::BlockComplete,
                completion: Some(BlockCompletion::Outputs {
                    outputs: success_outputs,
                }),
                failure: None,
            },
        )
        .await
        .expect("replay committed callback result");
    assert!(replay.idempotent_replay);
    assert_eq!(replay.outputs.len(), 1);
    assert_eq!(replay.outputs[0].execution_output_id, output_id);

    let reusable = store
        .list_reusable_execution_outputs(seed.lab_id, "cache-node-a")
        .await
        .expect("list successful callback outputs");
    assert_eq!(reusable.len(), 1);
    assert_eq!(
        reusable[0].owner,
        ExecutionOutputOwner::Attempt(success_attempt_id)
    );
}

#[tokio::test]
async fn callback_artifact_output_obeys_current_lab_authority_and_preserves_source() {
    let Some(store) = connect_store().await else {
        return;
    };
    for scenario in ["authorized", "cross-lab", "revoked", "stale"] {
        let other_lab = seed(store.pool()).await;
        let seed = seed(store.pool()).await;
        require_explicit_lab_membership(&store, &seed).await;
        let source_seed = if scenario == "cross-lab" {
            &other_lab
        } else {
            &seed
        };
        let source_run_id = create_run(&store, source_seed, default_plan()).await.run_id;
        let (run_id, attempt_id) =
            placed_attempt_with_output_names(&store, &seed, vec!["result"]).await;
        let artifact_id = Uuid::new_v4();
        sqlx::query!(
            r#"
        INSERT INTO artifacts (
            id,
            content_hash,
            lab_id,
            run_id,
            node_id,
            created_by,
            name,
            tags,
            metadata,
            source_kind
        )
        VALUES (
            $1, $2, $3, $4, 'unrelated-node', $5, 'unrelated-output',
            ARRAY[]::varchar[], '{}'::jsonb, 'execution'
        )
        "#,
            artifact_id,
            "e".repeat(64),
            source_seed.lab_id,
            source_run_id,
            source_seed.user_id,
        )
        .execute(store.pool())
        .await
        .expect("seed unrelated same-lab artifact");
        let dispatch_tag = "callback-unrelated-artifact";
        store
            .claim_attempt_dispatch(
                &request_id(&format!("callback-unrelated-artifact-claim-{scenario}")),
                attempt_id,
                dispatch_claim(dispatch_tag, &seed),
            )
            .await
            .expect("claim unrelated artifact callback fixture");

        if scenario == "revoked" {
            sqlx::query!(
                "DELETE FROM lab_members WHERE lab_id = $1 AND user_id = $2",
                seed.lab_id,
                seed.user_id
            )
            .execute(store.pool())
            .await
            .expect("revoke source data permission");
        }
        let mut identity = compute_endpoint_callback_identity(
            dispatch_tag,
            attempt_id,
            run_id,
            seed.compute_endpoint_id,
            seed.compute_endpoint_backend_id,
            seed.connection_generation,
        );
        if scenario == "stale" {
            identity.capability =
                ActionAttemptCapability::new("stale-callback-capability").unwrap();
        }
        let result = store
            .commit_attempt_callback(
                |output| output.value.validate("output"),
                &request_id(&format!("callback-unrelated-artifact-complete-{scenario}")),
                AttemptCallbackCommit {
                    identity,
                    kind: RuntimeCallbackKind::BlockComplete,
                    completion: Some(BlockCompletion::Outputs {
                        outputs: BTreeMap::from([(
                            "result".to_string(),
                            LogicalValue::ArtifactRef(ArtifactRef {
                                artifact_id: artifact_id.to_string(),
                                name: None,
                                external_uri: None,
                                content: None,
                            }),
                        )]),
                    }),
                    failure: None,
                },
            )
            .await;
        let committed = result.expect("callback result");
        if scenario == "revoked" {
            assert!(committed.changed);
            assert!(committed.outputs.is_empty());
            let terminal = committed.attempt.expect("terminal permission denial");
            assert_eq!(terminal.status, AttemptStatus::Failed);
            assert!(terminal
                .error_message
                .as_deref()
                .is_some_and(|message| message.contains("You do not have access to this lab")));
            let persisted = store
                .get_attempt(attempt_id)
                .await
                .expect("durable terminal outcome");
            assert_eq!(persisted.status, AttemptStatus::Failed);
            assert_eq!(persisted.error_message, terminal.error_message);
            assert!(persisted.completed_at.is_some());
            continue;
        }
        if scenario == "cross-lab" {
            assert_eq!(committed.attempt.unwrap().status, AttemptStatus::Failed);
            assert!(committed.outputs.is_empty());
            continue;
        }
        if scenario == "stale" {
            assert!(!committed.changed);
            assert!(committed.outputs.is_empty());
            continue;
        }
        let attempt = committed.attempt.expect("terminal callback projection");
        assert_eq!(attempt.status, AttemptStatus::Succeeded);
        assert!(attempt.error_message.is_none());
        assert_eq!(committed.outputs.len(), 1);
        let source = sqlx::query!(
            "SELECT run_id, node_id FROM artifacts WHERE id = $1",
            artifact_id
        )
        .fetch_one(store.pool())
        .await
        .expect("source ownership");
        assert_eq!(source.run_id, Some(source_run_id));
        assert_eq!(source.node_id.as_deref(), Some("unrelated-node"));
        let references = sqlx::query_scalar!(
            "SELECT artifact_id FROM execution_output_references WHERE execution_output_id = $1",
            committed.outputs[0].execution_output_id,
        )
        .fetch_all(store.pool())
        .await
        .expect("returned artifact lineage");
        assert_eq!(references.len(), 1);
        let occurrence_id = references[0].expect("returned artifact occurrence");
        assert_eq!(
            occurrence_id, artifact_id,
            "forwarding retains the producer artifact"
        );
    }
}

#[tokio::test]
async fn cached_output_reuse_persists_inputs_and_preserves_artifact_identity() {
    let Some(store) = connect_store().await else {
        return;
    };
    let pool = store.pool().clone();
    let seed = seed(&pool).await;
    let declared_input_artifact_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO artifacts \
         (id, content_hash, lab_id, created_by, name, tags, metadata, source_kind) \
         VALUES ($1, $2, $3, $4, 'callback-input', ARRAY[]::varchar[], '{}'::jsonb, \
                 'execution')",
        declared_input_artifact_id,
        "a".repeat(64),
        seed.lab_id,
        seed.user_id
    )
    .execute(&pool)
    .await
    .expect("seed declared input artifact");
    let artifact_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO artifacts \
         (id, content_hash, lab_id, created_by, name, tags, metadata, source_kind) \
         VALUES ($1, $2, $3, $4, 'callback-result', ARRAY[]::varchar[], '{}'::jsonb, \
                 'execution')",
        artifact_id,
        "b".repeat(64),
        seed.lab_id,
        seed.user_id
    )
    .execute(&pool)
    .await
    .expect("seed cached output artifact");

    let (source_run_id, source_attempt_id) =
        placed_attempt_with_output_names(&store, &seed, vec!["result"]).await;
    sqlx::query!(
        "UPDATE artifacts SET run_id = $2, node_id = 'node-a', producer_attempt_id = $3 WHERE id = $1",
        artifact_id,
        source_run_id,
        source_attempt_id,
    )
    .execute(&pool)
    .await
    .expect("assign cached artifact to its source node");
    let source_tag = "cached-output-source";
    let source_claim = dispatch_claim(source_tag, &seed);
    seed_attempt_artifact_inputs(
        store.pool(),
        source_attempt_id,
        vec![declared_input_artifact_id.to_string()],
    )
    .await;
    store
        .claim_attempt_dispatch(
            &request_id("cached-output-source-claim"),
            source_attempt_id,
            source_claim,
        )
        .await
        .expect("claim cached output source");
    let source_outputs = BTreeMap::from([(
        "result".to_string(),
        LogicalValue::ArtifactRef(ArtifactRef {
            artifact_id: artifact_id.to_string(),
            name: None,
            external_uri: None,
            content: None,
        }),
    )]);
    let published = store
        .commit_attempt_callback(
            |output| output.value.validate("output"),
            &request_id("cached-output-source-complete"),
            AttemptCallbackCommit {
                identity: compute_endpoint_callback_identity(
                    source_tag,
                    source_attempt_id,
                    source_run_id,
                    seed.compute_endpoint_id,
                    seed.compute_endpoint_backend_id,
                    seed.connection_generation,
                ),
                kind: RuntimeCallbackKind::BlockComplete,
                completion: Some(BlockCompletion::Outputs {
                    outputs: source_outputs,
                }),
                failure: None,
            },
        )
        .await
        .expect("publish cached output source");
    assert_eq!(published.outputs.len(), 1);

    let target = create_run(&store, &seed, default_plan()).await;
    start_run(&store, target.run_id, "start-reuse-target").await;
    let target_attempt = create_attempt(&store, target.run_id, "node-a").await;
    let required_output_names = vec![" result ".to_string(), "result".to_string()];
    for (key, required, missing) in [
        (
            "absent-cache-key",
            vec!["result".to_string()],
            vec!["result"],
        ),
        (
            "cache-node-a",
            vec!["result".to_string(), "metrics".to_string()],
            vec!["metrics"],
        ),
    ] {
        let unavailable = store
            .apply_cached_output_reuse(
                |output| output.value.validate("output"),
                &request_id("unavailable-cache-apply"),
                target_attempt.execution_attempt_id,
                Some(key),
                &required,
                &serde_json::json!({}),
                Some(TEST_COMMIT_SHA),
                Some(seed.compute_pool_id),
            )
            .await
            .expect("an incomplete cache leaves the attempt available for execution");
        assert!(!unavailable.plan.is_reusable);
        assert_eq!(unavailable.plan.missing_required_output_names, missing);
        assert!(unavailable.plan.source_outputs.is_empty());
        assert!(unavailable.attempt.is_none());
        assert!(store
            .list_execution_outputs(target.run_id, Some("node-a"), false)
            .await
            .unwrap()
            .is_empty());
    }
    let plan = store
        .cached_output_reuse_plan(
            target_attempt.execution_attempt_id,
            Some("cache-node-a"),
            &required_output_names,
        )
        .await
        .expect("plan required cached output reuse");
    assert!(plan.is_reusable);
    assert!(plan
        .source_outputs
        .iter()
        .all(|output| output.run_id == source_run_id));
    assert_eq!(
        plan.source_outputs
            .iter()
            .map(|output| output.output_name.as_str())
            .collect::<Vec<_>>(),
        vec!["result"]
    );

    let reuse_all_target = create_run(&store, &seed, default_plan()).await;
    start_run(&store, reuse_all_target.run_id, "start-reuse-target").await;
    let reuse_all_attempt = create_attempt(&store, reuse_all_target.run_id, "node-a").await;
    let reuse_all_plan = store
        .cached_output_reuse_plan(
            reuse_all_attempt.execution_attempt_id,
            Some("cache-node-a"),
            &[],
        )
        .await
        .expect("plan empty-requirement reuse-all behavior");
    assert!(reuse_all_plan.is_reusable);
    let mut reuse_all_output_names = reuse_all_plan
        .source_outputs
        .iter()
        .map(|output| output.output_name.as_str())
        .collect::<Vec<_>>();
    reuse_all_output_names.sort_unstable();
    assert_eq!(reuse_all_output_names, vec!["result"]);
    let normalized_empty_plan = store
        .cached_output_reuse_plan(
            reuse_all_attempt.execution_attempt_id,
            Some("cache-node-a"),
            &[" ".to_string()],
        )
        .await
        .expect("plan normalized-empty reuse-all behavior");
    let mut normalized_empty_output_names = normalized_empty_plan
        .source_outputs
        .iter()
        .map(|output| output.output_name.as_str())
        .collect::<Vec<_>>();
    normalized_empty_output_names.sort_unstable();
    assert_eq!(normalized_empty_output_names, vec!["result"]);

    let target_inputs = serde_json::json!({
        "problem_profile": "smoke",
        "survey_design": "baseline",
    });
    let target_apply_request_id = request_id("cached-output-target-apply");
    let rejected = store
        .apply_cached_output_reuse(
            |output| {
                assert_eq!(output.resolution_origin, "cached");
                Err("descriptor exceeds delivery limit".into())
            },
            &target_apply_request_id,
            target_attempt.execution_attempt_id,
            Some("cache-node-a"),
            &required_output_names,
            &target_inputs,
            Some(TEST_COMMIT_SHA),
            Some(seed.compute_pool_id),
        )
        .await;
    assert!(matches!(rejected, Err(StoreError::Validation(_))));
    assert!(store
        .list_execution_outputs(target.run_id, Some("node-a"), false)
        .await
        .unwrap()
        .is_empty());
    let applied = store
        .apply_cached_output_reuse(
            |output| output.value.validate("output"),
            &target_apply_request_id,
            target_attempt.execution_attempt_id,
            Some("cache-node-a"),
            &required_output_names,
            &target_inputs,
            Some(TEST_COMMIT_SHA),
            Some(seed.compute_pool_id),
        )
        .await
        .expect("apply required cached output reuse");
    assert!(applied.plan.is_reusable);
    assert!(applied
        .plan
        .source_outputs
        .iter()
        .all(|output| output.run_id == source_run_id));
    assert_eq!(
        applied.attempt.expect("cached target transition").status,
        AttemptStatus::Succeeded
    );

    let target_outputs = store
        .list_execution_outputs(target.run_id, Some("node-a"), false)
        .await
        .expect("list cached target outputs");
    assert_eq!(target_outputs.len(), 1);
    assert_eq!(target_outputs[0].output_name, "result");
    assert_eq!(target_outputs[0].resolution_origin, "cached");
    assert_eq!(
        target_outputs[0].output_generation_id, plan.source_outputs[0].output_generation_id,
        "cache reuse preserves the genuine source output generation"
    );
    assert_eq!(
        target_outputs[0].source_execution_output_id,
        plan.source_outputs
            .first()
            .map(|output| output.execution_output_id)
    );

    let target_attempt = create_attempt(&store, target.run_id, "node-a").await;
    assert_eq!(target_attempt.status, AttemptStatus::Succeeded);
    assert_eq!(target_attempt.resolution.as_deref(), Some("cached"));
    assert_eq!(target_attempt.source_run_id, Some(source_run_id));
    assert_eq!(target_attempt.node_inputs, Some(target_inputs.clone()));

    let target_artifact_id = target_outputs[0]
        .references
        .iter()
        .find_map(|reference| reference.artifact_id)
        .expect("cached artifact output has a target occurrence");
    assert_eq!(target_artifact_id, artifact_id);
    let target_artifact = sqlx::query!(
        "SELECT run_id, content_hash FROM artifacts WHERE id = $1",
        target_artifact_id,
    )
    .fetch_one(&pool)
    .await
    .expect("load target artifact occurrence");
    assert_eq!(target_artifact.run_id, Some(source_run_id));
    assert_eq!(target_artifact.content_hash, Some("b".repeat(64)));
    let lineage = athena_core_control_service::store::artifact_lineage::get_artifact_lineage(
        &pool,
        target_artifact_id,
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        lineage
            .inputs
            .iter()
            .map(|input| input.id)
            .collect::<Vec<_>>(),
        vec![declared_input_artifact_id]
    );

    let target_occurrence_count_before_replay = sqlx::query_scalar!(
        "SELECT COUNT(*) AS \"count!\" FROM artifacts WHERE run_id = $1 AND node_id = 'node-a'",
        target.run_id,
    )
    .fetch_one(&pool)
    .await
    .expect("count target artifact occurrences before replay");
    let replayed = store
        .apply_cached_output_reuse(
            |output| output.value.validate("output"),
            &target_apply_request_id,
            target_attempt.execution_attempt_id,
            Some("cache-node-a"),
            &required_output_names,
            &target_inputs,
            Some(TEST_COMMIT_SHA),
            Some(seed.compute_pool_id),
        )
        .await
        .expect("replay cached output reuse");
    assert!(replayed.idempotent_replay);
    let target_occurrence_count_after_replay = sqlx::query_scalar!(
        "SELECT COUNT(*) AS \"count!\" FROM artifacts WHERE run_id = $1 AND node_id = 'node-a'",
        target.run_id,
    )
    .fetch_one(&pool)
    .await
    .expect("count target artifact occurrences after replay");
    assert_eq!(
        target_occurrence_count_after_replay,
        target_occurrence_count_before_replay
    );

    store
        .transition_run_status(
            &request_id("cached-output-source-terminal"),
            source_run_id,
            RunStatus::Running,
            RunStatus::Succeeded,
            None,
        )
        .await
        .expect("terminalize source run");
    drain_run_policy(&store, source_run_id).await;
    store
        .delete_run(&request_id("cached-output-source-delete"), source_run_id)
        .await
        .expect("delete producer while retaining the shared artifact");

    let surviving_outputs = store
        .list_execution_outputs(target.run_id, Some("node-a"), false)
        .await
        .expect("load surviving cached output");
    assert_eq!(surviving_outputs.len(), 1);
    assert_eq!(surviving_outputs[0].resolution_origin, "cached");
    assert_eq!(
        surviving_outputs[0].output_generation_id,
        target_outputs[0].output_generation_id
    );
    assert_eq!(
        surviving_outputs[0].source_execution_output_id,
        target_outputs[0].source_execution_output_id
    );
    assert_eq!(
        surviving_outputs[0]
            .references
            .iter()
            .find_map(|reference| reference.artifact_id),
        Some(target_artifact_id)
    );
    assert!(sqlx::query_scalar!(
        "SELECT EXISTS(SELECT 1 FROM artifacts WHERE id = $1) AS \"exists!\"",
        target_artifact_id,
    )
    .fetch_one(&pool)
    .await
    .expect("check target artifact occurrence"));
    let target_attempt = create_attempt(&store, target.run_id, "node-a").await;
    assert_eq!(
        target_attempt.source_run_id, None,
        "deleted source runs are not navigation targets"
    );

    let next = create_run(&store, &seed, default_plan()).await;
    start_run(&store, next.run_id, "start-reuse-target").await;
    let next_attempt = create_attempt(&store, next.run_id, "node-a").await;
    let next_plan = store
        .cached_output_reuse_plan(
            next_attempt.execution_attempt_id,
            Some("cache-node-a"),
            &["result".to_string()],
        )
        .await
        .expect("plan reuse from surviving target");
    assert!(next_plan.is_reusable);
    assert!(next_plan
        .source_outputs
        .iter()
        .all(|output| output.run_id == target.run_id));
    assert_eq!(
        next_plan.source_outputs[0].execution_output_id,
        surviving_outputs[0].execution_output_id
    );
    assert_eq!(
        next_plan.source_outputs[0].output_generation_id, target_outputs[0].output_generation_id,
        "generation identity survives source deletion and provenance detachment"
    );

    store
        .apply_cached_output_reuse(
            |output| output.value.validate("output"),
            &request_id("cached-output-next-generation-apply"),
            next_attempt.execution_attempt_id,
            Some("cache-node-a"),
            &["result".to_string()],
            &target_inputs,
            Some(TEST_COMMIT_SHA),
            Some(seed.compute_pool_id),
        )
        .await
        .expect("apply reuse from surviving cached output");
    let next_outputs = store
        .list_execution_outputs(next.run_id, Some("node-a"), false)
        .await
        .expect("load second-generation cached output");
    assert_eq!(next_outputs.len(), 1);
    assert_eq!(
        next_outputs[0].output_generation_id, target_outputs[0].output_generation_id,
        "multi-hop cache replay preserves one output generation"
    );
    assert_ne!(
        next_outputs[0].execution_output_id,
        target_outputs[0].execution_output_id
    );
    assert_eq!(
        next_outputs[0]
            .references
            .iter()
            .find_map(|reference| reference.artifact_id),
        target_outputs[0]
            .references
            .iter()
            .find_map(|reference| reference.artifact_id),
        "each cached Run retains the original artifact identity"
    );
    athena_core_control_service::store::artifacts_write::delete_artifact(
        &pool,
        artifact_id,
        "artifact_deleted",
    )
    .await
    .expect("delete the canonical shared artifact");
    assert!(store
        .get_execution_output(plan.source_outputs[0].execution_output_id)
        .await
        .is_err());
    for output_id in [
        target_outputs[0].execution_output_id,
        next_outputs[0].execution_output_id,
    ] {
        assert!(store
            .get_execution_output(output_id)
            .await
            .unwrap()
            .deleted_at
            .is_some());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn multi_output_reuse_and_source_run_deletion_share_one_lock_order() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let (source_run_id, source_attempt_id) =
        placed_attempt_with_output_names(&store, &seed, vec!["left", "right"]).await;
    let uuid_suffix = Uuid::new_v4().as_u128() & ((1_u128 << 120) - 1);
    let low_artifact_id = Uuid::from_u128((1_u128 << 120) | uuid_suffix);
    let high_artifact_id = Uuid::from_u128((254_u128 << 120) | uuid_suffix);
    sqlx::query!(
        "INSERT INTO artifacts \
         (id, content_hash, lab_id, run_id, node_id, created_by, name, tags, metadata, \
          source_kind) \
         VALUES ($1, $3, $5, $6, 'node-a', $7, 'right.bin', ARRAY[]::varchar[], \
                 '{}'::jsonb, 'execution'), \
                ($2, $4, $5, $6, 'node-a', $7, 'left.bin', ARRAY[]::varchar[], \
                 '{}'::jsonb, 'execution')",
        low_artifact_id,
        high_artifact_id,
        "1".repeat(64),
        "2".repeat(64),
        seed.lab_id,
        source_run_id,
        seed.user_id,
    )
    .execute(store.pool())
    .await
    .expect("seed adversarial artifact UUID order");
    let source_tag = "reuse-delete-lock-order-source";
    store
        .claim_attempt_dispatch(
            &request_id("reuse-delete-lock-order-source-claim"),
            source_attempt_id,
            dispatch_claim(source_tag, &seed),
        )
        .await
        .expect("claim source attempt");
    store
        .commit_attempt_callback(
            |output| output.value.validate("output"),
            &request_id("reuse-delete-lock-order-source-complete"),
            AttemptCallbackCommit {
                identity: compute_endpoint_callback_identity(
                    source_tag,
                    source_attempt_id,
                    source_run_id,
                    seed.compute_endpoint_id,
                    seed.compute_endpoint_backend_id,
                    seed.connection_generation,
                ),
                kind: RuntimeCallbackKind::BlockComplete,
                completion: Some(BlockCompletion::Outputs {
                    outputs: BTreeMap::from([
                        (
                            "left".to_string(),
                            LogicalValue::ArtifactRef(ArtifactRef {
                                artifact_id: high_artifact_id.to_string(),
                                name: None,
                                external_uri: None,
                                content: None,
                            }),
                        ),
                        (
                            "right".to_string(),
                            LogicalValue::ArtifactRef(ArtifactRef {
                                artifact_id: low_artifact_id.to_string(),
                                name: None,
                                external_uri: None,
                                content: None,
                            }),
                        ),
                    ]),
                }),
                failure: None,
            },
        )
        .await
        .expect("publish two reusable source outputs");

    let target = create_run(&store, &seed, default_plan()).await;
    let target_attempt = create_attempt(&store, target.run_id, "node-a").await;
    let required_outputs = vec!["left".to_string(), "right".to_string()];
    store
        .transition_run_status(
            &request_id("reuse-delete-lock-order-target-start"),
            target.run_id,
            RunStatus::Created,
            RunStatus::Running,
            None,
        )
        .await
        .unwrap();
    drain_run_policy(&store, target.run_id).await;
    assert!(
        store
            .cached_output_reuse_plan(
                target_attempt.execution_attempt_id,
                Some("cache-node-a"),
                &required_outputs,
            )
            .await
            .expect("plan adversarial cache reuse")
            .is_reusable
    );
    store
        .transition_run_status(
            &request_id("reuse-delete-lock-order-source-terminal"),
            source_run_id,
            RunStatus::Running,
            RunStatus::Succeeded,
            None,
        )
        .await
        .expect("terminalize source run");
    drain_run_policy(&store, source_run_id).await;

    let mut blocker = store.pool().begin().await.expect("begin artifact blocker");
    sqlx::query_scalar!(
        "SELECT id AS \"id!\" FROM artifacts WHERE id = $1 FOR UPDATE",
        low_artifact_id,
    )
    .fetch_one(&mut *blocker)
    .await
    .expect("lock lowest source artifact");

    let delete_application = format!("athena-reuse-delete-{}", Uuid::new_v4().simple());
    let delete_store = PgCoreControlStore::new(connect_named_pool(&delete_application).await);
    let deletion = tokio::spawn(async move {
        delete_store
            .delete_run(&request_id("reuse-delete-lock-order-delete"), source_run_id)
            .await
    });
    wait_for_database_lock(store.pool(), &delete_application).await;

    let reuse_application = format!("athena-reuse-apply-{}", Uuid::new_v4().simple());
    let reuse_store = PgCoreControlStore::new(connect_named_pool(&reuse_application).await);
    let reuse_attempt_id = target_attempt.execution_attempt_id;
    let compute_pool_id = seed.compute_pool_id;
    let reuse = tokio::spawn(async move {
        reuse_store
            .apply_cached_output_reuse(
                |output| output.value.validate("output"),
                &request_id("reuse-delete-lock-order-apply"),
                reuse_attempt_id,
                Some("cache-node-a"),
                &required_outputs,
                &serde_json::json!({}),
                Some(TEST_COMMIT_SHA),
                Some(compute_pool_id),
            )
            .await
    });
    wait_for_database_lock(store.pool(), &reuse_application).await;
    blocker
        .commit()
        .await
        .expect("release source artifact blocker");

    timeout(Duration::from_secs(5), deletion)
        .await
        .expect("source deletion completes without deadlock")
        .expect("source deletion task")
        .expect("source deletion succeeds");
    let missed = timeout(Duration::from_secs(5), reuse)
        .await
        .expect("reuse completes without deadlock")
        .expect("reuse task")
        .expect("deleted optional cache becomes a miss");
    assert!(missed.attempt.is_none());
    assert!(!missed.idempotent_replay);
    assert!(!missed.plan.is_reusable);
    assert!(missed.plan.source_outputs.is_empty());
    assert_eq!(missed.plan.missing_required_output_names, ["left", "right"]);
    assert_eq!(
        store.get_run_status(target.run_id).await.unwrap(),
        RunStatus::Running
    );
    assert_eq!(
        store.get_attempt(reuse_attempt_id).await.unwrap().status,
        AttemptStatus::Pending
    );
    let output_count = sqlx::query_scalar!(
        "SELECT COUNT(*) AS \"count!\" FROM execution_outputs WHERE execution_attempt_id = $1",
        reuse_attempt_id
    )
    .fetch_one(store.pool())
    .await
    .unwrap();
    assert_eq!(output_count, 0);
    let replay = store
        .apply_cached_output_reuse(
            |output| output.value.validate("output"),
            &request_id("reuse-deleted-source-again"),
            reuse_attempt_id,
            Some("cache-node-a"),
            &["left".to_string(), "right".to_string()],
            &serde_json::json!({}),
            Some(TEST_COMMIT_SHA),
            Some(seed.compute_pool_id),
        )
        .await
        .expect("a fresh pass still observes a miss");
    assert!(replay.attempt.is_none());
    assert!(!replay.plan.is_reusable);
}

#[tokio::test]
async fn cache_source_ownership_change_remains_an_integrity_error() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let (_, source_output_id) = publish_artifact_ref_output(
        &store,
        &seed,
        "result",
        &"b".repeat(64),
        "ownership-race-source",
    )
    .await;
    let source = store.get_execution_output(source_output_id).await.unwrap();
    let replacement_artifact_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO artifacts (id, content_hash, lab_id, created_by, name, tags, metadata, source_kind) \
         VALUES ($1, $2, $3, $4, 'replacement', ARRAY[]::varchar[], '{}', 'execution')",
        replacement_artifact_id,
        "c".repeat(64),
        seed.lab_id,
        seed.user_id,
    )
    .execute(store.pool())
    .await
    .unwrap();
    let target = create_run(&store, &seed, default_plan()).await;
    start_run(&store, target.run_id, "start-reuse-target").await;
    let target_attempt = create_attempt(&store, target.run_id, "node-a").await;
    let target_id = target_attempt.execution_attempt_id;
    let mut blocker = store.pool().begin().await.unwrap();
    sqlx::query_scalar!(
        "SELECT id FROM execution_attempts WHERE id = $1 FOR UPDATE",
        target_id
    )
    .fetch_one(&mut *blocker)
    .await
    .unwrap();
    let application = format!("athena-reuse-ownership-{}", Uuid::new_v4().simple());
    let reuse_store = PgCoreControlStore::new(connect_named_pool(&application).await);
    let reuse = tokio::spawn(async move {
        reuse_store
            .apply_cached_output_reuse(
                |output| output.value.validate("output"),
                &request_id("reuse-ownership-change"),
                target_id,
                source.effective_cache_key.as_deref(),
                &["result".to_string()],
                &serde_json::json!({}),
                Some(TEST_COMMIT_SHA),
                None,
            )
            .await
    });
    wait_for_database_lock(store.pool(), &application).await;
    // Simulate corruption after selection. A live source whose ownership
    // changed must never be treated as an optional disappearance.
    sqlx::query!(
        "UPDATE execution_output_references SET artifact_id = $2 WHERE execution_output_id = $1 AND path = ''",
        source_output_id,
        replacement_artifact_id,
    )
    .execute(store.pool())
    .await
    .unwrap();
    blocker.commit().await.unwrap();
    let error = timeout(Duration::from_secs(5), reuse)
        .await
        .unwrap()
        .unwrap()
        .expect_err("changed source ownership remains an error");
    assert!(matches!(error, StoreError::Conflict(_)));
    assert_eq!(
        store.get_attempt(target_id).await.unwrap().status,
        AttemptStatus::Pending
    );
    assert!(store
        .list_execution_outputs(target.run_id, None, false)
        .await
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn mixed_source_cache_reuse_keeps_exact_output_provenance_without_a_node_source_run() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let shared_hash = "c".repeat(64);
    let (source_run_a, source_output_a) =
        publish_artifact_ref_output(&store, &seed, "left", &shared_hash, "mixed-source-left").await;
    let (source_run_b, source_output_b) =
        publish_artifact_ref_output(&store, &seed, "right", &shared_hash, "mixed-source-right")
            .await;
    let source_artifact_a = store
        .get_execution_output(source_output_a)
        .await
        .expect("load left source output")
        .references
        .iter()
        .find_map(|reference| reference.artifact_id)
        .expect("left source artifact");
    let source_artifact_b = store
        .get_execution_output(source_output_b)
        .await
        .expect("load right source output")
        .references
        .iter()
        .find_map(|reference| reference.artifact_id)
        .expect("right source artifact");
    let input_a = Uuid::new_v4();
    let input_b = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO artifacts \
         (id, lab_id, created_by, name, tags, metadata, source_kind) \
         VALUES ($1, $3, $4, 'left-input', ARRAY[]::varchar[], '{}'::jsonb, \
                 'external'), \
                ($2, $3, $4, 'right-input', ARRAY[]::varchar[], '{}'::jsonb, \
                 'external')",
        input_a,
        input_b,
        seed.lab_id,
        seed.user_id,
    )
    .execute(store.pool())
    .await
    .expect("seed distinct declared inputs for same-byte artifacts");
    sqlx::query!(
        "UPDATE artifacts \
         SET source_kind = 'external', external_uri = CASE id \
             WHEN $1 THEN 's3://mixed/left.bin' ELSE 's3://mixed/right.bin' END \
         WHERE id = ANY($2)",
        source_artifact_a,
        &[source_artifact_a, source_artifact_b],
    )
    .execute(store.pool())
    .await
    .expect("assign distinct external locations to same-byte artifacts");

    let target = create_run(&store, &seed, default_plan()).await;
    start_run(&store, target.run_id, "start-reuse-target").await;
    let target_attempt = create_attempt(&store, target.run_id, "node-a").await;
    let required_outputs = vec!["left".to_string(), "right".to_string()];
    let plan = store
        .cached_output_reuse_plan(
            target_attempt.execution_attempt_id,
            Some("cache-node-a"),
            &required_outputs,
        )
        .await
        .expect("plan mixed-source cache reuse");
    assert!(plan.is_reusable);
    assert_eq!(
        plan.source_outputs
            .iter()
            .map(|output| output.run_id)
            .collect::<std::collections::BTreeSet<_>>(),
        std::collections::BTreeSet::from([source_run_a, source_run_b])
    );
    let planned_sources = plan
        .source_outputs
        .iter()
        .map(|output| (output.output_name.as_str(), output.execution_output_id))
        .collect::<BTreeMap<_, _>>();
    assert_eq!(planned_sources.get("left"), Some(&source_output_a));
    assert_eq!(planned_sources.get("right"), Some(&source_output_b));

    store
        .apply_cached_output_reuse(
            |output| output.value.validate("output"),
            &request_id("mixed-source-target-apply"),
            target_attempt.execution_attempt_id,
            Some("cache-node-a"),
            &required_outputs,
            &serde_json::json!({}),
            Some(TEST_COMMIT_SHA),
            Some(seed.compute_pool_id),
        )
        .await
        .expect("apply mixed-source cache reuse");
    let target_outputs = store
        .list_execution_outputs(target.run_id, Some("node-a"), false)
        .await
        .expect("load mixed-source target outputs");
    let target_sources = target_outputs
        .iter()
        .map(|output| {
            (
                output.output_name.as_str(),
                output.source_execution_output_id,
            )
        })
        .collect::<BTreeMap<_, _>>();
    assert_eq!(target_sources.get("left"), Some(&Some(source_output_a)));
    assert_eq!(target_sources.get("right"), Some(&Some(source_output_b)));
    let target_artifacts = sqlx::query!(
        "SELECT eo.output_name, a.id, a.content_hash, a.external_uri \
         FROM execution_outputs eo \
         JOIN execution_output_references refs ON refs.execution_output_id = eo.id AND refs.path = '' JOIN artifacts a ON a.id = refs.artifact_id \
         WHERE eo.run_id = $1 AND eo.node_id = 'node-a' \
         ORDER BY eo.output_name",
        target.run_id,
    )
    .fetch_all(store.pool())
    .await
    .expect("load distinct target artifact occurrences");
    assert_eq!(target_artifacts.len(), 2);
    assert_ne!(target_artifacts[0].id, target_artifacts[1].id);
    assert!(target_artifacts
        .iter()
        .all(|artifact| artifact.content_hash.as_deref() == Some(shared_hash.as_str())));
    assert_eq!(
        target_artifacts
            .iter()
            .map(|artifact| (
                artifact.output_name.as_str(),
                artifact.external_uri.as_deref()
            ))
            .collect::<BTreeMap<_, _>>(),
        BTreeMap::from([
            ("left", Some("s3://mixed/left.bin")),
            ("right", Some("s3://mixed/right.bin")),
        ])
    );
    assert_eq!(
        create_attempt(&store, target.run_id, "node-a")
            .await
            .source_run_id,
        None
    );

    store
        .transition_run_status(
            &request_id("mixed-source-left-terminal"),
            source_run_a,
            RunStatus::Running,
            RunStatus::Succeeded,
            None,
        )
        .await
        .expect("terminalize one mixed source run");
    drain_run_policy(&store, source_run_a).await;
    store
        .delete_run(&request_id("mixed-source-left-delete"), source_run_a)
        .await
        .expect("delete source while preserving mixed-source outputs");

    let surviving_outputs = store
        .list_execution_outputs(target.run_id, Some("node-a"), false)
        .await
        .expect("load target outputs after one source deletion");
    let surviving_sources = surviving_outputs
        .iter()
        .map(|output| {
            (
                output.output_name.as_str(),
                output.source_execution_output_id,
            )
        })
        .collect::<BTreeMap<_, _>>();
    assert_eq!(surviving_sources.get("left"), Some(&Some(source_output_a)));
    assert_eq!(surviving_sources.get("right"), Some(&Some(source_output_b)));
    assert_eq!(
        create_attempt(&store, target.run_id, "node-a")
            .await
            .source_run_id,
        None,
        "one surviving source must not become a misleading node-level source run"
    );
    assert!(sqlx::query_scalar!(
        "SELECT EXISTS(SELECT 1 FROM runs WHERE id = $1) AS \"exists!\"",
        source_run_b,
    )
    .fetch_one(store.pool())
    .await
    .expect("check untouched mixed source run"));

    let target_left_output = surviving_outputs
        .iter()
        .find(|output| output.output_name == "left")
        .expect("find target output whose exact source was deleted");
    let target_left_output_id = target_left_output.execution_output_id;
    let target_left_artifact_id = target_left_output
        .references
        .iter()
        .find_map(|reference| reference.artifact_id)
        .expect("mixed-source target output has its own artifact occurrence");
    athena_core_control_service::store::artifacts_write::delete_artifact(
        store.pool(),
        target_left_artifact_id,
        "mixed_source_target_artifact_deleted",
    )
    .await
    .expect("delete one mixed-source target artifact occurrence");
    assert!(store
        .get_execution_output(target_left_output_id)
        .await
        .expect("load tombstoned mixed-source target output")
        .deleted_at
        .is_some());
    let remaining_live_outputs = store
        .list_execution_outputs(target.run_id, Some("node-a"), false)
        .await
        .expect("load remaining live mixed-source target output");
    assert_eq!(remaining_live_outputs.len(), 1);
    assert_eq!(remaining_live_outputs[0].output_name, "right");
    assert_eq!(
        remaining_live_outputs[0].source_execution_output_id,
        Some(source_output_b)
    );
    assert_eq!(
        create_attempt(&store, target.run_id, "node-a")
            .await
            .source_run_id,
        None,
        "a tombstoned reused target output still prevents a misleading singular source Run"
    );
}

#[tokio::test]
async fn seeded_reuse_distinguishes_exact_output_sources_from_explicit_artifact_inputs() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let (source_run_id, source_output_id) =
        publish_artifact_ref_output(&store, &seed, "result", &"f".repeat(64), "seeded-source")
            .await;
    let source_output = store
        .get_execution_output(source_output_id)
        .await
        .expect("load seeded source output");
    let source_artifact_id = source_output
        .references
        .iter()
        .find_map(|reference| reference.artifact_id)
        .expect("seeded source has an artifact");

    let from_run_target = create_run(&store, &seed, default_plan()).await;
    start_run(&store, from_run_target.run_id, "start-reuse-target").await;
    let from_run_attempt = create_attempt(&store, from_run_target.run_id, "node-a").await;
    store
        .apply_seeded_output_reuse(
            |output| output.value.validate("output"),
            &request_id("seeded-from-run-apply"),
            from_run_attempt.execution_attempt_id,
            Some("seeded-from-run"),
            vec![
                athena_core_control_service::store::SeededOutputReuseSource::ExecutionOutput {
                    output_name: "result".to_string(),
                    execution_output_id: source_output_id,
                },
            ],
            Some(TEST_COMMIT_SHA),
            Some(seed.compute_pool_id),
        )
        .await
        .expect("apply exact-output seeded reuse");
    let from_run_output = store
        .list_execution_outputs(from_run_target.run_id, Some("node-a"), false)
        .await
        .expect("load exact-output seeded target")
        .into_iter()
        .next()
        .expect("exact-output seeded target exists");
    assert_eq!(from_run_output.resolution_origin, "seeded");
    assert_eq!(
        from_run_output.output_generation_id,
        source_output.output_generation_id
    );
    assert_eq!(
        from_run_output.source_execution_output_id,
        Some(source_output_id)
    );
    assert_eq!(
        from_run_output
            .references
            .iter()
            .find_map(|reference| reference.artifact_id),
        Some(source_artifact_id)
    );
    assert_eq!(
        create_attempt(&store, from_run_target.run_id, "node-a")
            .await
            .source_run_id,
        Some(source_run_id)
    );

    let artifact_target = create_run(&store, &seed, default_plan()).await;
    start_run(&store, artifact_target.run_id, "start-reuse-target").await;
    let artifact_attempt = create_attempt(&store, artifact_target.run_id, "node-a").await;
    let rejected = store
        .apply_seeded_output_reuse(
            |output| {
                assert_eq!(output.resolution_origin, "seeded");
                Err("descriptor exceeds delivery limit".into())
            },
            &request_id("seeded-explicit-artifact-rejected"),
            artifact_attempt.execution_attempt_id,
            Some("seeded-explicit-artifact"),
            vec![
                athena_core_control_service::store::SeededOutputReuseSource::Artifact {
                    output_name: "result".into(),
                    artifact_id: source_artifact_id,
                },
            ],
            Some(TEST_COMMIT_SHA),
            Some(seed.compute_pool_id),
        )
        .await;
    assert!(matches!(rejected, Err(StoreError::Validation(_))));
    assert!(store
        .list_execution_outputs(artifact_target.run_id, Some("node-a"), false)
        .await
        .unwrap()
        .is_empty());
    store
        .apply_seeded_output_reuse(
            |output| output.value.validate("output"),
            &request_id("seeded-explicit-artifact-apply"),
            artifact_attempt.execution_attempt_id,
            Some("seeded-explicit-artifact"),
            vec![
                athena_core_control_service::store::SeededOutputReuseSource::Artifact {
                    output_name: "result".to_string(),
                    artifact_id: source_artifact_id,
                },
            ],
            Some(TEST_COMMIT_SHA),
            Some(seed.compute_pool_id),
        )
        .await
        .expect("apply explicit-artifact seeded reuse");
    let artifact_output = store
        .list_execution_outputs(artifact_target.run_id, Some("node-a"), false)
        .await
        .expect("load explicit-artifact seeded target")
        .into_iter()
        .next()
        .expect("explicit-artifact seeded target exists");
    assert_eq!(artifact_output.resolution_origin, "seeded");
    assert_eq!(artifact_output.output_generation_id, source_artifact_id);
    assert_eq!(artifact_output.source_execution_output_id, None);
    assert_eq!(
        artifact_output
            .references
            .iter()
            .find_map(|reference| reference.artifact_id),
        Some(source_artifact_id)
    );
    assert_eq!(
        create_attempt(&store, artifact_target.run_id, "node-a")
            .await
            .source_run_id,
        None
    );

    store
        .transition_run_status(
            &request_id("seeded-source-terminal"),
            source_run_id,
            RunStatus::Running,
            RunStatus::Succeeded,
            None,
        )
        .await
        .expect("terminalize seeded source run");
    drain_run_policy(&store, source_run_id).await;
    store
        .delete_run(&request_id("seeded-source-delete"), source_run_id)
        .await
        .expect("delete producer while preserving seeded outputs");
    let from_run_output_after_delete = store
        .get_execution_output(from_run_output.execution_output_id)
        .await
        .expect("from-run seeded output survives source deletion");
    assert_eq!(
        from_run_output_after_delete.source_execution_output_id,
        Some(source_output_id)
    );
    assert!(from_run_output_after_delete
        .references
        .iter()
        .find_map(|reference| reference.artifact_id)
        .is_some());
    assert!(store
        .get_execution_output(artifact_output.execution_output_id)
        .await
        .expect("explicit-artifact seeded output survives source deletion")
        .references
        .iter()
        .find_map(|reference| reference.artifact_id)
        .is_some());

    athena_core_control_service::store::artifacts_write::delete_artifact(
        store.pool(),
        source_artifact_id,
        "test_deleted",
    )
    .await
    .expect("delete shared artifact before checking explicit missing sources");
    let missing_target = create_run(&store, &seed, default_plan()).await;
    start_run(&store, missing_target.run_id, "start-reuse-target").await;
    let missing_attempt = create_attempt(&store, missing_target.run_id, "node-a").await;
    for source in [
        athena_core_control_service::store::SeededOutputReuseSource::ExecutionOutput {
            output_name: "result".to_string(),
            execution_output_id: source_output_id,
        },
        athena_core_control_service::store::SeededOutputReuseSource::Artifact {
            output_name: "result".to_string(),
            artifact_id: source_artifact_id,
        },
    ] {
        let outcome = store
            .apply_seeded_output_reuse(
                |output| output.value.validate("output"),
                &request_id("seeded-deleted-source"),
                missing_attempt.execution_attempt_id,
                Some("seeded-deleted-source"),
                vec![source],
                Some(TEST_COMMIT_SHA),
                Some(seed.compute_pool_id),
            )
            .await
            .expect("resolve required seed availability");
        assert_eq!(
            outcome,
            athena_core_control_service::store::SeededOutputReuseApplyOutcome::SourceUnavailable
        );
        assert_eq!(
            store
                .get_attempt(missing_attempt.execution_attempt_id)
                .await
                .unwrap()
                .status,
            AttemptStatus::Pending
        );
        assert!(store
            .list_execution_outputs(missing_target.run_id, None, false)
            .await
            .unwrap()
            .is_empty());
    }
}

// (e) Execution output create + read round-trip through the store's projection API.
#[tokio::test]
async fn execution_output_round_trip() {
    use athena_core_control_service::store::artifacts_write::{
        claim_upload_promotion, complete_upload_promotion, reserve_upload_session,
        ArtifactUploadOwner, UploadSessionCreate,
    };

    let Some(store) = connect_store().await else {
        return;
    };
    let pool = store.pool().clone();
    let seed = seed(&pool).await;
    let run = create_run(
        &store,
        &seed,
        xt::workflow(std::collections::BTreeMap::from([
            ("node-a".into(), xt::leaf("node-a")),
            ("node-b".into(), xt::leaf("node-b")),
        ])),
    )
    .await;
    let run_id = run.run_id;
    let execution_attempt_id = create_attempt(&store, run_id, "node-a")
        .await
        .execution_attempt_id;
    let target_attempt_id = create_attempt(&store, run_id, "node-b")
        .await
        .execution_attempt_id;
    let content_hash = "a".repeat(64);
    let upload_id = Uuid::new_v4();
    let upload_owner = ArtifactUploadOwner::Attempt(execution_attempt_id);
    reserve_upload_session(
        &pool,
        Some(authorization()),
        &UploadSessionCreate {
            upload_id,
            lab_id: seed.lab_id,
            content_hash: content_hash.clone(),
            size_bytes: 17,
            mime_type: Some("application/json".to_string()),
            owner: upload_owner,
        },
        StorageAdmissionPolicy::hard_cap(i64::MAX).unwrap(),
    )
    .await
    .expect("reserve execution output upload");
    let promotion = claim_upload_promotion(&pool, Some(authorization()), upload_id, upload_owner)
        .await
        .expect("claim execution output upload promotion");
    complete_upload_promotion(
        &pool,
        Some(authorization()),
        upload_id,
        upload_owner,
        promotion.claim_id.expect("promotion claim"),
    )
    .await
    .expect("complete execution output upload promotion");

    let created = store
        .create_execution_output(
            &request_id("output"),
            ExecutionOutputCreate {
                owner: ExecutionOutputOwner::Attempt(execution_attempt_id),
                lab_id: seed.lab_id,
                run_id,
                node_id: "node-a".to_string(),
                output_name: "result".to_string(),
                resolution_origin: "executed".to_string(),
                effective_cache_key: Some("cache-node-a".to_string()),
                output_generation_id: Uuid::new_v4(),

                name: Some("result.json".to_string()),
                tags: vec!["store-pg".to_string()],
                metadata: serde_json::json!({"shape": "scalar"}),

                source_execution_output_id: None,
                code_sha: Some("code-sha-store-pg".to_string()),
                value: LogicalValue::BlobRef(BlobRef {
                    blob_id: format!("sha256:{}", content_hash.clone()),
                    content_digest: content_hash.clone(),
                    size_bytes: 17,
                    media_type: Some("application/json".to_string()),
                    codec: Some("json".to_string()),
                }),
                blob_sources: BTreeMap::from([(
                    "".into(),
                    ManagedExecutionOutputSource::Upload { upload_id },
                )]),
            },
        )
        .await
        .expect("create execution output");
    assert!(!created.idempotent_replay);
    let output_id = created.output.execution_output_id;

    let fetched = store
        .get_execution_output(output_id)
        .await
        .expect("get execution output");
    assert_eq!(fetched.execution_output_id, output_id);
    assert_eq!(
        fetched.owner,
        ExecutionOutputOwner::Attempt(execution_attempt_id)
    );
    assert_eq!(fetched.run_id, run_id);
    assert_eq!(fetched.node_id, "node-a");
    assert_eq!(fetched.output_name, "result");
    let LogicalValue::BlobRef(blob) = &fetched.value else {
        panic!("expected blob output")
    };
    assert_eq!(blob.content_digest, content_hash);
    assert_eq!(blob.size_bytes, 17);

    let mismatched_owner = store
        .clone_execution_output(
            &request_id("output-mismatched-owner"),
            output_id,
            ExecutionOutputTarget {
                owner: ExecutionOutputOwner::Attempt(execution_attempt_id),
                lab_id: seed.lab_id,
                run_id,
                node_id: "node-b".to_string(),
                output_name: "renamed-result".to_string(),
                resolution_origin: "executed".to_string(),
                effective_cache_key: Some("cache-node-b".to_string()),
                code_sha: Some("code-sha-store-pg".to_string()),
            },
        )
        .await;
    assert!(matches!(mismatched_owner, Err(StoreError::Validation(_))));

    let cloned = store
        .clone_execution_output(
            &request_id("output-alias"),
            output_id,
            ExecutionOutputTarget {
                owner: ExecutionOutputOwner::Attempt(target_attempt_id),
                lab_id: seed.lab_id,
                run_id,
                node_id: "node-b".to_string(),
                output_name: "renamed-result".to_string(),
                resolution_origin: "executed".to_string(),
                effective_cache_key: Some("cache-node-b".to_string()),
                code_sha: Some("code-sha-store-pg".to_string()),
            },
        )
        .await
        .expect("clone execution output with alias");
    assert_eq!(cloned.output.output_name, "renamed-result");
    assert_eq!(cloned.output.source_execution_output_id, Some(output_id));

    let run_output = store
        .clone_execution_output(
            &request_id("run-output"),
            output_id,
            ExecutionOutputTarget {
                owner: ExecutionOutputOwner::Run,
                lab_id: seed.lab_id,
                run_id,
                node_id: RUN_OUTPUT_NODE_ID.to_string(),
                output_name: "workflow-result".to_string(),
                resolution_origin: "executed".to_string(),
                effective_cache_key: None,
                code_sha: None,
            },
        )
        .await
        .expect("clone run-owned workflow output");
    assert_eq!(run_output.output.owner, ExecutionOutputOwner::Run);
    assert_eq!(run_output.output.node_id, RUN_OUTPUT_NODE_ID);
    assert_eq!(
        run_output.output.source_execution_output_id,
        Some(output_id)
    );

    let listed = store
        .list_execution_outputs(run_id, Some("node-a"), false)
        .await
        .expect("list execution outputs");
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].execution_output_id, output_id);
}

// (f) Compiled plan payload survives the create -> projection round-trip verbatim.
#[tokio::test]
async fn compiled_plan_survives_round_trip() {
    let Some(store) = connect_store().await else {
        return;
    };
    let pool = store.pool().clone();
    let seed = seed(&pool).await;
    let plan = xt::workflow(std::collections::BTreeMap::from([
        ("node-a".into(), xt::leaf("node-a")),
        ("node-b".into(), xt::leaf("node-b")),
    ]));

    let expected_plan =
        canonical_test_plan(plan.clone(), &published_attachment_launch_source(&seed));
    let run = create_run(&store, &seed, plan).await;
    let run_id = run.run_id;
    let plan_id = run.execution_plan_id;

    let projection = store
        .get_run_execution_read(run_id)
        .await
        .expect("engine projection");
    assert_eq!(projection.compiled_plan, expected_plan);
    assert_eq!(
        store
            .get_run_inspection_plan(run_id)
            .await
            .unwrap()
            .execution_plan_id,
        Some(plan_id)
    );

    let payload: serde_json::Value = sqlx::query_scalar!(
        "SELECT payload FROM compiled_execution_plans WHERE id = $1",
        plan_id
    )
    .fetch_one(&pool)
    .await
    .expect("compiled plan payload");
    assert_eq!(payload, expected_plan.to_storage_json());
}

#[tokio::test]
async fn malformed_persisted_executables_are_rejected_by_store_projections() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let created = create_run(&store, &seed, default_plan()).await;
    let run_id = created.run_id;
    let valid_plan = store
        .get_run_provenance(created.run_id)
        .await
        .unwrap()
        .compiled_plan
        .to_storage_json();
    let mut malformed_plan = valid_plan.clone();
    malformed_plan["execution"]["node-a"]
        .as_object_mut()
        .unwrap()
        .remove("kind");
    sqlx::query!(
        "UPDATE compiled_execution_plans SET payload = $2 WHERE id = $1",
        created.execution_plan_id,
        malformed_plan
    )
    .execute(store.pool())
    .await
    .unwrap();
    assert!(matches!(
        store.get_run_execution_read(run_id).await,
        Err(StoreError::Internal(_))
    ));
    sqlx::query!(
        "UPDATE compiled_execution_plans SET payload = $2 WHERE id = $1",
        created.execution_plan_id,
        valid_plan
    )
    .execute(store.pool())
    .await
    .unwrap();
    let attempt = store.list_run_attempts(run_id).await.unwrap().remove(0);
    let mut malformed_node = attempt.materialized_node.unwrap().to_storage_json();
    malformed_node.as_object_mut().unwrap().remove("code_ref");
    sqlx::query!(
        "UPDATE execution_attempts SET materialized_node = $2 WHERE id = $1",
        attempt.execution_attempt_id,
        malformed_node
    )
    .execute(store.pool())
    .await
    .unwrap();
    assert!(matches!(
        store.get_attempt(attempt.execution_attempt_id).await,
        Err(StoreError::Internal(_))
    ));
    assert!(matches!(
        store.list_run_attempts(run_id).await,
        Err(StoreError::Internal(_))
    ));
}

#[tokio::test]
async fn run_engine_principal_is_durable_without_the_launch_transcript() {
    let Some(store) = connect_store().await else {
        return;
    };
    let pool = store.pool().clone();
    let seed = seed(&pool).await;
    let run = create_run(&store, &seed, default_plan()).await;
    let start_fenced_run = create_run(&store, &seed, default_plan()).await;

    let projection = store
        .get_run_execution_read(run.run_id)
        .await
        .expect("project durable runtime principal");
    assert_eq!(projection.principal_user_id, seed.user_id);

    sqlx::query!(
        "DELETE FROM session_transcripts WHERE id = $1",
        seed.transcript_id
    )
    .execute(&pool)
    .await
    .expect("remove optional wake target");
    let transcriptless = store
        .get_run_execution_read(run.run_id)
        .await
        .expect("run remains inspectable after its wake target disappears");
    assert_eq!(transcriptless.principal_user_id, seed.user_id);
    assert_eq!(transcriptless.status, RunStatus::Created);

    store
        .transition_run_status(
            &request_id("durable-principal-start"),
            start_fenced_run.run_id,
            RunStatus::Created,
            RunStatus::Running,
            None,
        )
        .await
        .expect("a run can start without a conversational wake target");
}

#[tokio::test]
async fn execution_read_rejects_terminal_history_without_a_live_principal() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let run = create_run(&store, &seed, default_plan()).await;
    sqlx::query!(
        "UPDATE runs \
         SET status = 'succeeded', principal_user_id = NULL, completed_at = now() \
         WHERE id = $1",
        run.run_id
    )
    .execute(store.pool())
    .await
    .expect("seed terminal historical run");

    let browser = store
        .get_run_browser_inspection(run.run_id)
        .await
        .expect("browser history accepts a deleted terminal principal");
    assert_eq!(browser.overview.summary.status, RunStatus::Succeeded);
    assert_eq!(browser.overview.summary.principal_user_id, None);
    assert!(browser.plan.execution_plan_id.is_some());

    let strict = store
        .get_run_execution_read(run.run_id)
        .await
        .expect_err("execution projection requires a live principal");
    assert!(matches!(
        strict,
        StoreError::Conflict(message)
            if message
                == format!(
                    "run {} has no live runtime principal",
                    run.run_id
                )
    ));
}

/// Insert an interactive compute endpoint in the seeded lab pool.
async fn seed_compute_endpoint(pool: &PgPool, seed: &Seed, status: &str) -> Uuid {
    let compute_endpoint_id = Uuid::new_v4();
    let unique = Uuid::new_v4().simple().to_string();
    sqlx::query!("INSERT INTO compute_endpoints \
         (id, compute_pool_id, enrolled_by_user_id, kind, machine_id, endpoint_instance_id, launch_id, name, \
          status, telemetry_json, connection_owner_id, connection_generation, \
          connection_lease_expires_at) \
         VALUES ($1, $2, $3, 'daemon', $4, $5, $6, $7, $8, '{}'::jsonb, \
                 CASE WHEN $8::varchar = 'connected' THEN $9::uuid ELSE NULL END, \
                 CASE WHEN $8::varchar = 'connected' THEN 1 ELSE NULL END, \
                 CASE WHEN $8::varchar = 'connected' THEN now() + interval '5 minutes' ELSE NULL END)", compute_endpoint_id, seed.compute_pool_id, seed.user_id, format!("machine-{unique}"), Uuid::new_v4(), Uuid::new_v4(), format!("compute_endpoint-{unique}"), status, Uuid::new_v4())
    .execute(pool)
    .await
    .expect("seed compute_endpoints");
    compute_endpoint_id
}

/// Insert a live access credential bound to the compute endpoint.
async fn seed_compute_endpoint_token(
    pool: &PgPool,
    _seed: &Seed,
    compute_endpoint_id: Uuid,
) -> Uuid {
    let token_id = Uuid::new_v4();
    let unique = Uuid::new_v4().simple().to_string();
    sqlx::query!(
        "INSERT INTO compute_endpoint_credentials \
         (id, compute_endpoint_id, kind, token_hash, expires_at) \
         VALUES ($1, $2, 'access', $3, now() + interval '1 day')",
        token_id,
        compute_endpoint_id,
        format!("hash-{unique}")
    )
    .execute(pool)
    .await
    .expect("seed compute endpoint credential");
    token_id
}

#[tokio::test]
async fn compute_endpoint_active_attempt_restore_preserves_phase_and_lease_ownership() {
    let Some(store) = connect_store().await else {
        return;
    };
    let pool = store.pool().clone();
    let seed = seed(&pool).await;
    let compute_endpoint_id = seed.compute_endpoint_id;
    let workspace_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO workspaces (id, lab_id, name) VALUES ($1, $2, $3)",
        workspace_id,
        seed.lab_id,
        "restore active attempts"
    )
    .execute(&pool)
    .await
    .expect("seed restore workspace");

    let mut fixtures = Vec::new();
    for (tag, status) in [
        ("restore-dispatched", AttemptStatus::Dispatched),
        ("restore-running", AttemptStatus::Running),
        ("restore-killing", AttemptStatus::Killing),
    ] {
        let (run_id, attempt_id) = placed_attempt(&store, &seed).await;
        let mut claim = dispatch_claim(tag, &seed);
        claim.workspace_id = Some(workspace_id);
        claim.lease_expires_at = Some(chrono::Utc::now() - chrono::Duration::seconds(30));
        store
            .claim_attempt_dispatch(&request_id(tag), attempt_id, claim)
            .await
            .expect("claim compute_endpoint restore fixture");
        match status {
            AttemptStatus::Running => {
                store
                    .transition_attempt_status(
                        &request_id("restore-running"),
                        run_id,
                        "node-a",
                        1,
                        AttemptStatus::Dispatched,
                        AttemptStatus::Running,
                        empty_status_update(),
                    )
                    .await
                    .expect("start restore fixture");
            }
            AttemptStatus::Killing => {
                store
                    .request_run_kill(&request_id("restore-killing"), run_id)
                    .await
                    .expect("kill restore fixture");
            }
            AttemptStatus::Dispatched => {}
            _ => unreachable!("restore fixture status"),
        }
        fixtures.push((tag, attempt_id, status));
    }

    let pending_run = create_run(&store, &seed, default_plan()).await;
    let pending_attempt = create_attempt(&store, pending_run.run_id, "node-a").await;
    let mut reports = fixtures
        .iter()
        .map(|(tag, attempt_id, _)| ActiveAttemptRestore {
            execution_attempt_id: *attempt_id,
            dispatch_id: format!("dispatch-{tag}"),
            dispatch_token: format!("token-{tag}"),
            expected_connection_generation: 1,
        })
        .collect::<Vec<_>>();
    reports.push(ActiveAttemptRestore {
        execution_attempt_id: pending_attempt.execution_attempt_id,
        dispatch_id: "not-dispatched".to_string(),
        dispatch_token: "not-dispatched".to_string(),
        expected_connection_generation: 1,
    });

    let connection_owner_id = Uuid::new_v4();
    sqlx::query!(
        "UPDATE compute_endpoints \
         SET connection_generation = 2, connection_owner_id = $2, \
             connection_lease_expires_at = now() + interval '5 minutes' \
         WHERE id = $1",
        compute_endpoint_id,
        connection_owner_id,
    )
    .execute(&pool)
    .await
    .expect("advance compute endpoint generation for restore");

    let mut before_restore = std::collections::HashMap::new();
    for (_, id, _) in &fixtures {
        before_restore.insert(*id, store.get_attempt(*id).await.unwrap());
    }
    let restore_started_at = chrono::Utc::now();
    let restore_request_id = request_id("restore-active");
    let restored = store
        .restore_active_attempts(
            &restore_request_id,
            compute_endpoint_id,
            connection_owner_id,
            2,
            120,
            reports.clone(),
        )
        .await
        .expect("restore compute_endpoint attempts");
    assert_eq!(
        restored.len(),
        3,
        "pending work is not active restore state"
    );

    let mut first_leases = std::collections::HashMap::new();
    for (tag, attempt_id, original_status) in &fixtures {
        let outcome = restored
            .iter()
            .find(|outcome| outcome.attempt.execution_attempt_id == *attempt_id)
            .unwrap_or_else(|| panic!("missing restore outcome for {tag}"));
        assert_eq!(outcome.attempt.status, *original_status);
        assert_eq!(
            outcome.attempt.started_at,
            before_restore[attempt_id].started_at
        );
        assert_eq!(
            outcome.needs_cancellation,
            *original_status == AttemptStatus::Killing
        );
        assert!(!outcome.idempotent_replay);
        assert_eq!(
            outcome.attempt.compute_endpoint_id,
            Some(compute_endpoint_id)
        );
        assert_eq!(outcome.attempt.workspace_id, Some(workspace_id));
        assert_eq!(outcome.attempt.claimed_connection_generation, Some(2));
        let lease = outcome.attempt.lease_expires_at.expect("renewed lease");
        if *original_status == AttemptStatus::Dispatched {
            assert!(lease > restore_started_at + chrono::Duration::seconds(110));
        } else {
            assert_eq!(Some(lease), before_restore[attempt_id].lease_expires_at);
            assert_eq!(
                outcome.attempt.last_observed_at,
                before_restore[attempt_id].last_observed_at
            );
        }
        first_leases.insert(*attempt_id, lease);
    }
    assert_eq!(
        db_attempt_status(&pool, fixtures[2].1).await,
        "killing",
        "restore cannot undo a durable kill"
    );

    let replay = store
        .restore_active_attempts(
            &restore_request_id,
            compute_endpoint_id,
            connection_owner_id,
            2,
            120,
            reports,
        )
        .await
        .expect("replay restore compute_endpoint attempts");
    assert_eq!(replay.len(), 3);
    for outcome in replay {
        assert!(outcome.idempotent_replay);
        assert_eq!(
            outcome.attempt.lease_expires_at,
            first_leases
                .get(&outcome.attempt.execution_attempt_id)
                .copied(),
            "same-request replay must not extend the lease"
        );
        if outcome.needs_cancellation {
            assert_eq!(outcome.attempt.status, AttemptStatus::Killing);
        }
    }

    let adopted_attempt_id = fixtures[1].1;
    let adopted_token = store
        .recover_action_attempt_capability(
            athena_core_control_service::store::ActionAttemptRecoveryMatch {
                execution_attempt_id: adopted_attempt_id,
                compute_endpoint_id,
                compute_endpoint_backend_id: seed.compute_endpoint_backend_id,
                connection_generation: 2,
                dispatch_id: "dispatch-restore-running".into(),
                accepted_statuses: vec![AttemptStatus::Running],
            },
        )
        .await
        .expect("read adopted dispatch capability")
        .expect("adopted dispatch");
    assert_ne!(adopted_token.expose(), "token-restore-running");
    sqlx::query!(
        "UPDATE compute_endpoints \
         SET connection_generation = 3, connection_lease_expires_at = now() + interval '5 minutes' \
         WHERE id = $1",
        compute_endpoint_id
    )
    .execute(&pool)
    .await
    .expect("advance compute endpoint to a newer generation");
    let generation_three = store
        .restore_active_attempts(
            &request_id("restore-active-generation-three"),
            compute_endpoint_id,
            connection_owner_id,
            3,
            120,
            vec![ActiveAttemptRestore {
                execution_attempt_id: adopted_attempt_id,
                dispatch_id: "dispatch-restore-running".to_string(),
                dispatch_token: adopted_token.expose().to_owned(),
                expected_connection_generation: 2,
            }],
        )
        .await
        .expect("newest endpoint generation adopts active attempt");
    assert_eq!(
        generation_three[0].attempt.claimed_connection_generation,
        Some(3)
    );

    let stale_error = store
        .restore_active_attempts(
            &request_id("restore-active-stale-generation-two"),
            compute_endpoint_id,
            connection_owner_id,
            2,
            120,
            vec![ActiveAttemptRestore {
                execution_attempt_id: adopted_attempt_id,
                dispatch_id: "dispatch-restore-running".to_string(),
                dispatch_token: "token-restore-running".to_string(),
                expected_connection_generation: 1,
            }],
        )
        .await
        .expect_err("older reconciliation cannot move ownership backward");
    assert!(stale_error
        .to_string()
        .contains("endpoint generation is no longer current"));
    assert_eq!(
        store
            .get_attempt(adopted_attempt_id)
            .await
            .expect("read generation-fenced attempt")
            .claimed_connection_generation,
        Some(3),
        "stale adoption must not overwrite newer ownership"
    );
}

async fn token_revoked(pool: &PgPool, token_id: Uuid) -> bool {
    let revoked_at: Option<chrono::DateTime<chrono::Utc>> = sqlx::query_scalar!(
        "SELECT revoked_at FROM compute_endpoint_credentials WHERE id = $1",
        token_id
    )
    .fetch_one(pool)
    .await
    .expect("read compute_endpoint token revoked_at");
    revoked_at.is_some()
}

#[tokio::test]
async fn revoke_compute_endpoint_runtime_credentials_preserves_selected_token() {
    let Some(store) = connect_store().await else {
        return;
    };
    let pool = store.pool().clone();
    let seed = seed(&pool).await;
    let compute_endpoint_id = seed_compute_endpoint(&pool, &seed, "connected").await;
    let preserved = seed_compute_endpoint_token(&pool, &seed, compute_endpoint_id).await;
    let revoked = seed_compute_endpoint_token(&pool, &seed, compute_endpoint_id).await;

    let returned = store
        .revoke_compute_endpoint_runtime_credentials(
            compute_endpoint_id,
            vec![preserved],
            Vec::new(),
            true,
        )
        .await
        .expect("revoke runtime credentials");

    assert_eq!(returned, vec![revoked]);
    assert!(token_revoked(&pool, revoked).await);
    assert!(!token_revoked(&pool, preserved).await);
}

#[tokio::test]
async fn revoke_compute_endpoint_credential_set_revokes_by_id() {
    let Some(store) = connect_store().await else {
        return;
    };
    let pool = store.pool().clone();
    let seed = seed(&pool).await;
    let compute_endpoint_id = seed_compute_endpoint(&pool, &seed, "connected").await;
    let target = seed_compute_endpoint_token(&pool, &seed, compute_endpoint_id).await;
    let untouched = seed_compute_endpoint_token(&pool, &seed, compute_endpoint_id).await;

    let returned = store
        .revoke_compute_endpoint_credential_set(vec![target], Vec::new())
        .await
        .expect("revoke credential set");

    assert_eq!(returned, vec![target]);
    assert!(token_revoked(&pool, target).await);
    assert!(!token_revoked(&pool, untouched).await);
}

/// Secrets slice of the credentials domain: create (audited, conflict on
/// dup), list, resolve (decrypt + last_accessed stamp, null for unknown),
/// delete (audited).
#[tokio::test]
async fn credentials_secret_lifecycle() {
    use athena_core_control_service::crypto::CredentialCipher;
    use athena_core_control_service::store::credentials as creds;

    let Some(store) = connect_store().await else {
        return;
    };
    let pool = store.pool().clone();
    let seed = seed(&pool).await;
    let cipher = CredentialCipher::from_keys(TEST_CREDENTIAL_KEY, None).expect("test cipher");

    let row = creds::create_secret_credential(
        &pool,
        authorization(),
        &cipher,
        seed.lab_id,
        "WANDB_API_KEY",
        "wandb-secret-value",
        Some("tracking key"),
        seed.user_id,
    )
    .await
    .expect("create secret");
    assert!(row.is_active);
    assert_eq!(row.name, "WANDB_API_KEY");

    // Duplicate name conflicts.
    let dup = creds::create_secret_credential(
        &pool,
        authorization(),
        &cipher,
        seed.lab_id,
        "WANDB_API_KEY",
        "other",
        None,
        seed.user_id,
    )
    .await;
    assert!(matches!(
        dup,
        Err(athena_core_control_service::store::StoreError::Conflict(_))
    ));

    // Audit row written with the mutation.
    let audit_count: i64 = sqlx::query_scalar!(
        "SELECT count(*) AS \"value!\" FROM audit_logs WHERE action = 'credential.create' AND lab_id = $1",
        seed.lab_id
    )
    .fetch_one(&pool)
    .await
    .expect("audit count");
    assert_eq!(audit_count, 1);

    let listed = creds::list_secret_credentials(&pool, seed.lab_id, false)
        .await
        .expect("list");
    assert_eq!(listed.len(), 1);

    // Resolve decrypts and stamps last_accessed_at; unknown names are null.
    let resolved = creds::resolve_secret_values(
        &pool,
        &cipher,
        seed.lab_id,
        &["WANDB_API_KEY".to_string(), "MISSING".to_string()],
    )
    .await
    .expect("resolve");
    assert_eq!(
        resolved,
        vec![
            (
                "WANDB_API_KEY".to_string(),
                Some("wandb-secret-value".to_string())
            ),
            ("MISSING".to_string(), None),
        ]
    );
    let stamped: Option<chrono::DateTime<chrono::Utc>> = sqlx::query_scalar!(
        "SELECT last_accessed_at FROM credentials WHERE id = $1",
        row.id
    )
    .fetch_one(&pool)
    .await
    .expect("stamp");
    assert!(stamped.is_some());

    // Python-written ciphertext resolves too (cross-writer parity).
    sqlx::query!("UPDATE credentials SET encrypted_value = $2 WHERE id = $1", row.id, "gAAAAABqm1z7sFUATNFuXe-qprpAiNWjc3NWAEsneJTyQaAji2mownXTFYj2I9bVswiUCd0_Jlm0dXmUfZ2pja1tsXH2GKmXjKgswfziebdBHWVkB3Mi68g=")
    .execute(&pool)
    .await
    .expect("swap in python ciphertext");
    let resolved =
        creds::resolve_secret_values(&pool, &cipher, seed.lab_id, &["WANDB_API_KEY".to_string()])
            .await
            .expect("resolve python ciphertext");
    assert_eq!(resolved[0].1.as_deref(), Some("parity-secret-042"));

    assert!(creds::delete_secret_credential(
        &pool,
        authorization(),
        seed.lab_id,
        row.id,
        seed.user_id
    )
    .await
    .expect("delete"));
    assert!(!creds::delete_secret_credential(
        &pool,
        authorization(),
        seed.lab_id,
        row.id,
        seed.user_id
    )
    .await
    .expect("second delete is a no-match"));
}

/// Provider-connection slice: create with version + audit, list filters,
/// value rotation semantics via resolve, config validation errors.
#[tokio::test]
async fn credentials_provider_connection_lifecycle() {
    use athena_core_control_service::crypto::CredentialCipher;
    use athena_core_control_service::store::credentials as creds;

    let Some(store) = connect_store().await else {
        return;
    };
    let pool = store.pool().clone();
    let seed = seed(&pool).await;
    let cipher = CredentialCipher::from_keys(TEST_CREDENTIAL_KEY, None).expect("test cipher");

    // gcs/s3 require a value.
    let missing = creds::create_provider_connection(
        &pool,
        authorization(),
        &cipher,
        seed.lab_id,
        "bucket",
        "s3",
        None,
        None,
        None,
        seed.user_id,
    )
    .await;
    assert!(matches!(
        missing,
        Err(athena_core_control_service::store::StoreError::Validation(
            _
        ))
    ));

    // shared_fs requires allowed_prefixes; prefixes normalize + must be absolute.
    let bad_fs = creds::create_provider_connection(
        &pool,
        authorization(),
        &cipher,
        seed.lab_id,
        "fs",
        "shared_fs",
        None,
        Some(serde_json::json!({"allowed_prefixes": ["relative/path"]})),
        None,
        seed.user_id,
    )
    .await;
    assert!(bad_fs.is_err());

    let created = creds::create_provider_connection(
        &pool,
        authorization(),
        &cipher,
        seed.lab_id,
        "artifacts-bucket",
        "s3",
        Some("{\"access_key\":\"AK\",\"secret_key\":\"SK\"}"),
        Some(serde_json::json!({"bucket": "athena-artifacts"})),
        Some("primary store"),
        seed.user_id,
    )
    .await
    .expect("create provider");
    assert_eq!(created.provider_type, "s3");
    assert!(created.is_active);

    // Duplicate name conflicts.
    let dup = creds::create_provider_connection(
        &pool,
        authorization(),
        &cipher,
        seed.lab_id,
        "artifacts-bucket",
        "s3",
        Some("x"),
        None,
        None,
        seed.user_id,
    )
    .await;
    assert!(matches!(
        dup,
        Err(athena_core_control_service::store::StoreError::Conflict(_))
    ));

    // Listing with filters.
    let all = creds::list_provider_connections(&pool, seed.lab_id, None, false)
        .await
        .expect("list");
    assert_eq!(all.len(), 1);
    let gcs_only = creds::list_provider_connections(&pool, seed.lab_id, Some("gcs"), false)
        .await
        .expect("list gcs");
    assert!(gcs_only.is_empty());

    // The active payload decrypts through the active version join.
    let resolved =
        creds::resolve_lab_provider_active_payload(&pool, &cipher, seed.lab_id, created.id)
            .await
            .expect("resolve")
            .expect("connection present");
    assert_eq!(
        resolved.1.as_deref(),
        Some("{\"access_key\":\"AK\",\"secret_key\":\"SK\"}")
    );

    // Audit row written.
    let audit_count: i64 = sqlx::query_scalar!(
        "SELECT count(*) AS \"value!\" FROM audit_logs \
         WHERE action = 'provider_connection.create' AND lab_id = $1",
        seed.lab_id
    )
    .fetch_one(&pool)
    .await
    .expect("audit count");
    assert_eq!(audit_count, 1);
}

/// Update semantics: secret re-encrypt + rename conflict; provider value
/// rotation revokes the old version and repoints the active pointer.
#[tokio::test]
async fn credentials_update_and_rotation() {
    use athena_core_control_service::crypto::CredentialCipher;
    use athena_core_control_service::store::credentials as creds;

    let Some(store) = connect_store().await else {
        return;
    };
    let pool = store.pool().clone();
    let seed = seed(&pool).await;
    let cipher = CredentialCipher::from_keys(TEST_CREDENTIAL_KEY, None).expect("test cipher");

    let secret = creds::create_secret_credential(
        &pool,
        authorization(),
        &cipher,
        seed.lab_id,
        "A",
        "v1",
        None,
        seed.user_id,
    )
    .await
    .expect("secret A");
    creds::create_secret_credential(
        &pool,
        authorization(),
        &cipher,
        seed.lab_id,
        "B",
        "v1",
        None,
        seed.user_id,
    )
    .await
    .expect("secret B");

    // Rename onto an existing name conflicts.
    let clash = creds::update_secret_credential(
        &pool,
        authorization(),
        &cipher,
        seed.lab_id,
        secret.id,
        Some("B"),
        None,
        None,
        None,
        seed.user_id,
    )
    .await;
    assert!(matches!(
        clash,
        Err(athena_core_control_service::store::StoreError::Conflict(_))
    ));

    // Value update re-encrypts.
    creds::update_secret_credential(
        &pool,
        authorization(),
        &cipher,
        seed.lab_id,
        secret.id,
        None,
        Some(Some("rotated")),
        Some("v2"),
        None,
        seed.user_id,
    )
    .await
    .expect("update")
    .expect("row present");
    let resolved = creds::resolve_secret_values(&pool, &cipher, seed.lab_id, &["A".to_string()])
        .await
        .expect("resolve");
    assert_eq!(resolved[0].1.as_deref(), Some("v2"));

    // Provider rotation.
    let provider = creds::create_provider_connection(
        &pool,
        authorization(),
        &cipher,
        seed.lab_id,
        "store",
        "s3",
        Some("k1"),
        None,
        None,
        seed.user_id,
    )
    .await
    .expect("provider");
    creds::update_provider_connection(
        &pool,
        authorization(),
        &cipher,
        seed.lab_id,
        provider.id,
        None,
        None,
        Some("k2"),
        None,
        None,
        seed.user_id,
    )
    .await
    .expect("rotate")
    .expect("present");
    let resolved =
        creds::resolve_lab_provider_active_payload(&pool, &cipher, seed.lab_id, provider.id)
            .await
            .expect("resolve")
            .expect("present");
    assert_eq!(resolved.1.as_deref(), Some("k2"));
    let versions: i64 = sqlx::query_scalar!(
        "SELECT count(*) AS \"value!\" FROM provider_connection_secret_versions \
         WHERE provider_connection_id = $1",
        provider.id
    )
    .fetch_one(&pool)
    .await
    .expect("versions");
    assert_eq!(versions, 2, "old version retained, revoked");
    let revoked: i64 = sqlx::query_scalar!(
        "SELECT count(*) AS \"value!\" FROM provider_connection_secret_versions \
         WHERE provider_connection_id = $1 AND is_active = false AND revoked_at IS NOT NULL",
        provider.id
    )
    .fetch_one(&pool)
    .await
    .expect("revoked");
    assert_eq!(revoked, 1);

    // Provider delete audits without details and cascades versions.
    assert!(creds::delete_provider_connection(
        &pool,
        authorization(),
        seed.lab_id,
        provider.id,
        seed.user_id
    )
    .await
    .expect("delete"));
}

/// The session-ingress command: one transaction produces the event, the
/// transcript item, and the pending directive with correct sequencing,
/// routing envelope, starter preview, and status semantics.
#[tokio::test]
async fn session_ingress_user_message() {
    use athena_core_control_service::store::session_ingress::{
        ingest_user_message, IngestUserMessage,
    };

    let Some(store) = connect_store().await else {
        return;
    };
    let pool = store.pool().clone();
    let seed = seed(&pool).await;
    let session_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO athena_sessions \
             (id, lab_id, created_by_user_id, title, \
              input_tokens, \
              output_tokens, total_turns, total_cost_microusd, created_at, \
              last_activity) \
         VALUES ($1, $2, $3, 'New Session', \
                 0, 0, 0, 0, now(), now())",
        session_id,
        seed.lab_id,
        seed.user_id
    )
    .execute(&pool)
    .await
    .expect("session row");
    sqlx::query!(
        "INSERT INTO session_user_states \
             (id, session_id, user_id) \
         VALUES ($1, $2, $3)",
        Uuid::new_v4(),
        session_id,
        seed.user_id
    )
    .execute(&pool)
    .await
    .expect("session user state");
    let transcript_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO session_transcripts \
             (id, session_id, user_id, ordinal, status, starter_preview, \
              pending_directive_count, model_route_id, created_at) \
         VALUES ($1, $2, $3, 1, 'idle', 'Empty agent', 0, \
                 $4, now())",
        transcript_id,
        session_id,
        seed.user_id,
        seed.model_route_id,
    )
    .execute(&pool)
    .await
    .expect("transcript row");
    let ingress_claim = TranscriptDriverClaim {
        transcript_id,
        team_id: seed.team_id,
        lifecycle_generation: 1,
        claim_token: Uuid::new_v4(),
        owner_process_id: Uuid::new_v4(),
    };
    sqlx::query!(
        "INSERT INTO session_transcript_runtime_claims \
             (transcript_id, team_id, lifecycle_generation, claim_token, owner_process_id, \
              lease_expires_at, claimed_at, updated_at) \
         VALUES ($1, $2, $3, $4, $5, now() + interval '90 seconds', now(), now())",
        ingress_claim.transcript_id,
        ingress_claim.team_id,
        ingress_claim.lifecycle_generation,
        ingress_claim.claim_token,
        ingress_claim.owner_process_id
    )
    .execute(&pool)
    .await
    .expect("ingress transcript driver claim");

    let first_idempotency_key = request_id("first-user-message");
    let outcome = ingest_user_message(
        &pool,
        authorization(),
        IngestUserMessage {
            session_id,
            transcript_id,
            principal: SessionApiPrincipal::Human {
                user_id: seed.user_id,
            },
            idempotency_key: first_idempotency_key.clone(),
            request_digest: "1".repeat(64),
            content: "  train the vae   on cifar  ".to_string(),
            attachments: vec![],
        },
    )
    .await
    .expect("ingress succeeds");
    assert_eq!(outcome.event_seq, 1);
    assert_eq!(outcome.transcript_item_seq, 1);
    assert_eq!(
        outcome.starter_preview_set.as_deref(),
        Some("train the vae on cifar")
    );
    assert_eq!(outcome.next_transcript_status.as_deref(), Some("idle"));

    // Durable rows verify: event payload, item flags, directive envelope.
    let (kind, payload, event_directive_id): (String, serde_json::Value, Option<Uuid>) =
        athena_core_control_service::query_as_checked!(
            "SELECT kind, payload, directive_id FROM session_events WHERE id = $1",
            outcome.event_id
        )
        .fetch_one(&pool)
        .await
        .expect("event row");
    assert_eq!(kind, "user_message");
    assert_eq!(
        payload.get("content").and_then(|v| v.as_str()),
        Some("  train the vae   on cifar  ")
    );
    assert_eq!(
        payload.get("idempotency_key").and_then(|v| v.as_str()),
        Some(first_idempotency_key.as_str())
    );
    assert_eq!(
        event_directive_id,
        Some(outcome.directive_id),
        "the user occurrence must carry its exact durable receipt identity"
    );
    let (role, visible_ui, visible_model, source_event): (String, bool, bool, Option<Uuid>) =
        athena_core_control_service::query_as_checked!(
            "SELECT role, visible_to_ui, visible_to_model, source_event_id \
             FROM session_transcript_items WHERE id = $1",
            outcome.transcript_item_id
        )
        .fetch_one(&pool)
        .await
        .expect("item row");
    assert_eq!(role, "user");
    assert!(visible_ui && !visible_model);
    assert_eq!(source_event, Some(outcome.event_id));
    let (
        d_kind,
        d_status,
        d_payload,
        origin_kind,
        principal_user_id,
        origin_run_id,
        origin_node_id,
        origin_attempt_id,
    ): (
        String,
        String,
        serde_json::Value,
        Option<String>,
        Option<Uuid>,
        Option<Uuid>,
        Option<String>,
        Option<Uuid>,
    ) = athena_core_control_service::query_as_checked!(
        "SELECT kind, status, payload, submission_origin_kind, \
                    effective_principal_user_id, submission_run_id, \
                    submission_node_id, submission_execution_attempt_id \
             FROM session_directives WHERE id = $1",
        outcome.directive_id
    )
    .fetch_one(&pool)
    .await
    .expect("directive row");
    assert_eq!(d_kind, "user_message");
    assert_eq!(d_status, "pending");
    assert_eq!(origin_kind.as_deref(), Some("human"));
    assert_eq!(principal_user_id, Some(seed.user_id));
    assert_eq!(origin_run_id, None);
    assert_eq!(origin_node_id, None);
    assert_eq!(origin_attempt_id, None);
    assert_eq!(
        d_payload["_routing"]["cause_event_ids"][0].as_str(),
        Some(outcome.event_id.to_string().as_str())
    );
    let pending_count: i32 = sqlx::query_scalar!(
        "SELECT pending_directive_count FROM session_transcripts WHERE id = $1",
        transcript_id
    )
    .fetch_one(&pool)
    .await
    .expect("projected pending count");
    assert_eq!(pending_count, 1);

    // Second message: sequences advance; preview is NOT overwritten.
    let second = ingest_user_message(
        &pool,
        authorization(),
        IngestUserMessage {
            session_id,
            transcript_id,
            principal: SessionApiPrincipal::Human {
                user_id: seed.user_id,
            },
            idempotency_key: request_id("second-user-message"),
            request_digest: "2".repeat(64),
            content: "second".to_string(),
            attachments: vec![],
        },
    )
    .await
    .expect("second ingress");
    assert_eq!(second.event_seq, 2);
    assert!(second.starter_preview_set.is_none());
    let pending_count: i32 = sqlx::query_scalar!(
        "SELECT pending_directive_count FROM session_transcripts WHERE id = $1",
        transcript_id
    )
    .fetch_one(&pool)
    .await
    .expect("second projected pending count");
    assert_eq!(pending_count, 2);

    // Processing transcripts keep their status.
    sqlx::query!(
        "UPDATE session_transcripts SET status = 'processing' WHERE id = $1",
        transcript_id
    )
    .execute(&pool)
    .await
    .expect("set processing");
    let third_idempotency_key = request_id("third-user-message");
    let third = ingest_user_message(
        &pool,
        authorization(),
        IngestUserMessage {
            session_id,
            transcript_id,
            principal: SessionApiPrincipal::Human {
                user_id: seed.user_id,
            },
            idempotency_key: third_idempotency_key.clone(),
            request_digest: "3".repeat(64),
            content: "third".to_string(),
            attachments: vec![],
        },
    )
    .await
    .expect("third ingress");
    assert!(third.next_transcript_status.is_none());
    let pending_count: i32 = sqlx::query_scalar!(
        "SELECT pending_directive_count FROM session_transcripts WHERE id = $1",
        transcript_id
    )
    .fetch_one(&pool)
    .await
    .expect("third projected pending count");
    assert_eq!(pending_count, 3);

    let claimed = athena_core_control_service::store::session_directives::claim_directive(
        &pool,
        &ingress_claim,
        third.directive_id,
    )
    .await
    .expect("claim third directive");
    assert!(claimed);
    let causal_delivery: (bool, bool, serde_json::Value) =
        athena_core_control_service::query_as_checked!(
            "SELECT visible_to_ui, visible_to_model, payload \
         FROM session_transcript_items \
         WHERE transcript_id = $1 AND source_event_id = $2 AND visible_to_model = true",
            transcript_id,
            third.event_id
        )
        .fetch_one(&pool)
        .await
        .expect("claim-time model delivery");
    assert_eq!(
        causal_delivery,
        (
            false,
            true,
            serde_json::json!({
                "content": "third",
                "idempotency_key": third_idempotency_key,
            }),
        )
    );
    let pending_count: i32 = sqlx::query_scalar!(
        "SELECT pending_directive_count FROM session_transcripts WHERE id = $1",
        transcript_id
    )
    .fetch_one(&pool)
    .await
    .expect("projected pending count after claim");
    assert_eq!(pending_count, 2);
}

/// Manual-response ingress: the pending-request transition, the linked
/// event/item, the lineage-routed directive, and the already-answered
/// conflict.
#[tokio::test]
async fn session_ingress_manual_response() {
    use athena_core_control_service::store::session_ingress::{
        ingest_manual_response, ingest_user_message, IngestManualResponse, IngestUserMessage,
        SessionManualResponse,
    };

    let Some(store) = connect_store().await else {
        return;
    };
    let pool = store.pool().clone();
    let seed = seed(&pool).await;
    let session_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO athena_sessions \
             (id, lab_id, created_by_user_id, title, \
              input_tokens, \
              output_tokens, total_turns, total_cost_microusd, created_at, \
              last_activity) \
         VALUES ($1, $2, $3, 'New Session', \
                 0, 0, 0, 0, now(), now())",
        session_id,
        seed.lab_id,
        seed.user_id
    )
    .execute(&pool)
    .await
    .expect("session row");
    sqlx::query!(
        "INSERT INTO session_user_states \
             (id, session_id, user_id) \
         VALUES ($1, $2, $3)",
        Uuid::new_v4(),
        session_id,
        seed.user_id
    )
    .execute(&pool)
    .await
    .expect("session user state");
    let transcript_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO session_transcripts \
             (id, session_id, user_id, ordinal, status, starter_preview, \
              pending_directive_count, model_route_id, created_at) \
         VALUES ($1, $2, $3, 1, 'waiting', 'Empty agent', 0, \
                 $4, now())",
        transcript_id,
        session_id,
        seed.user_id,
        seed.model_route_id,
    )
    .execute(&pool)
    .await
    .expect("transcript row");

    // A causal directive (as if a user message started the chain).
    let cause = ingest_user_message(
        &pool,
        authorization(),
        IngestUserMessage {
            session_id,
            transcript_id,
            principal: SessionApiPrincipal::Human {
                user_id: seed.user_id,
            },
            idempotency_key: request_id("question-cause-message"),
            request_digest: "4".repeat(64),
            content: "ask me things".to_string(),
            attachments: vec![],
        },
    )
    .await
    .expect("cause message");
    sqlx::query!(
        "UPDATE session_directives SET status = 'processing' WHERE id = $1",
        cause.directive_id
    )
    .execute(&pool)
    .await
    .expect("claim causal directive");

    // A turn + pending question the response answers.
    let turn_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO session_turns \
             (id, session_id, transcript_id, source_directive_id, turn_index, \
              model_id, model_route_id, inference_connection_id, phase, created_at) \
         SELECT $1, $2, $3, $4, 1, route.model_id, route.id, \
                route.inference_connection_id, \
                'waiting_session_question', now() \
         FROM model_routes route WHERE route.id = $5",
        turn_id,
        session_id,
        transcript_id,
        cause.directive_id,
        seed.model_route_id,
    )
    .execute(&pool)
    .await
    .expect("turn row");
    let pending_id = Uuid::new_v4();
    let question_request_id = request_id("question");
    let question_payload = serde_json::json!({
        "request_id": question_request_id.clone(),
        "questions": [{
            "id": "q",
            "question": "Answer the question",
            "header": "Question",
            "options": [],
            "multi_select": false,
            "allow_other": false,
            "secret": false,
        }],
    });
    sqlx::query!(
        "INSERT INTO session_pending_requests \
             (id, turn_id, kind, request_id, state, payload, created_at) \
         VALUES ($1, $2, 'session_question', $3, 'pending', $4, now())",
        pending_id,
        turn_id,
        &question_request_id,
        &question_payload
    )
    .execute(&pool)
    .await
    .expect("pending row");

    let outcome = ingest_manual_response(
        &pool,
        authorization(),
        IngestManualResponse {
            session_id,
            transcript_id,
            principal: SessionApiPrincipal::Human {
                user_id: seed.user_id,
            },
            idempotency_key: request_id("first-manual-response"),
            request_digest: "5".repeat(64),
            response: SessionManualResponse::SessionQuestion {
                request_id: question_request_id.clone(),
                answers: serde_json::from_value(serde_json::json!({"q": "a"}))
                    .expect("typed answers"),
            },
        },
    )
    .await
    .expect("manual response");
    assert_eq!(outcome.pending_request_id, pending_id);
    // Resolving a session question releases the parked turn and makes the
    // queued response directive claimable immediately.
    assert_eq!(outcome.next_transcript_status.as_deref(), Some("idle"));
    let (event_turn_id, item_turn_id, event_pending_id, item_pending_id): (
        Option<Uuid>,
        Option<Uuid>,
        Option<Uuid>,
        Option<Uuid>,
    ) = athena_core_control_service::query_as_checked!(
        "SELECT event.turn_id, item.turn_id, \
                event.pending_request_id, item.pending_request_id \
         FROM session_events event \
         JOIN session_transcript_items item ON item.source_event_id = event.id \
         WHERE event.id = $1 AND item.id = $2",
        outcome.event_id,
        outcome.transcript_item_id,
    )
    .fetch_one(&pool)
    .await
    .expect("manual response causal links");
    assert_eq!(event_turn_id, Some(turn_id));
    assert_eq!(item_turn_id, Some(turn_id));
    assert_eq!(event_pending_id, Some(pending_id));
    assert_eq!(item_pending_id, Some(pending_id));

    let (state, response): (String, Option<serde_json::Value>) =
        athena_core_control_service::query_as_checked!(
            "SELECT state, response_payload FROM session_pending_requests WHERE id = $1",
            pending_id
        )
        .fetch_one(&pool)
        .await
        .expect("pending state");
    assert_eq!(state, "resolved");
    assert!(response.is_some());
    let turn_phase: String =
        sqlx::query_scalar!("SELECT phase FROM session_turns WHERE id = $1", turn_id)
            .fetch_one(&pool)
            .await
            .expect("turn phase");
    assert_eq!(turn_phase, "complete");
    let source_status: String = sqlx::query_scalar!(
        "SELECT status FROM session_directives WHERE id = $1",
        cause.directive_id
    )
    .fetch_one(&pool)
    .await
    .expect("source directive status");
    assert_eq!(source_status, "completed");
    let transcript_status: String = sqlx::query_scalar!(
        "SELECT status FROM session_transcripts WHERE id = $1",
        transcript_id
    )
    .fetch_one(&pool)
    .await
    .expect("transcript status");
    assert_eq!(transcript_status, "idle");

    let (kind, payload): (String, serde_json::Value) =
        athena_core_control_service::query_as_checked!(
            "SELECT kind, payload FROM session_directives WHERE id = $1",
            outcome.directive_id
        )
        .fetch_one(&pool)
        .await
        .expect("directive");
    assert_eq!(kind, "session_response");
    assert_eq!(
        payload["_routing"]["parent_directive_id"].as_str(),
        Some(cause.directive_id.to_string().as_str())
    );
    assert_eq!(
        payload["_routing"]["root_directive_id"].as_str(),
        Some(cause.directive_id.to_string().as_str()),
        "root falls back to the cause when it has no root"
    );

    // A second answer conflicts.
    let conflict = ingest_manual_response(
        &pool,
        authorization(),
        IngestManualResponse {
            session_id,
            transcript_id,
            principal: SessionApiPrincipal::Human {
                user_id: seed.user_id,
            },
            idempotency_key: request_id("conflicting-manual-response"),
            request_digest: "5".repeat(64),
            response: SessionManualResponse::SessionQuestion {
                request_id: question_request_id.clone(),
                answers: serde_json::from_value(serde_json::json!({"q": "a"}))
                    .expect("typed answers"),
            },
        },
    )
    .await;
    assert!(matches!(
        conflict,
        Err(athena_core_control_service::store::StoreError::Validation(message))
            if message.contains("already been answered")
    ));
}

/// Once Stop is durable, an execution result from the stopped graph cannot
/// cross the canonical tool checkpoint.
#[tokio::test]
async fn committed_stop_fences_a_late_tool_result_checkpoint() {
    use athena_core_control_service::store::session_turns::{
        complete_call_result, CompleteCallResult,
    };

    let Some(store) = connect_store().await else {
        return;
    };
    let pool = store.pool().clone();
    let seed = seed(&pool).await;
    let fixture = seed_running_turn_call(&pool, &seed).await;
    sqlx::query!(
        "INSERT INTO session_directives \
             (id, transcript_id, kind, status, payload, created_at) \
         VALUES ($1, $2, 'interrupt', 'pending', '{}'::jsonb, now())",
        Uuid::new_v4(),
        seed.transcript_id
    )
    .execute(&pool)
    .await
    .expect("committed Stop");
    let result_block = serde_json::json!({
        "type": "tool_result", "tool_use_id": "late", "content": "late", "is_error": false
    });
    let item_payload = serde_json::json!({
        "tool_use_id": "late", "name": "session_test", "content": "late", "is_error": false
    });

    let result = complete_call_result(
        &pool,
        &seed.driver_claim(),
        CompleteCallResult {
            session_id: seed.session_id,
            transcript_id: seed.transcript_id,
            directive_id: fixture.directive_id,
            turn_id: fixture.turn_id,
            turn_call_id: fixture.call_id,
            tool_index: 0,
            state: "succeeded",
            result_block: &result_block,
            item_payload: &item_payload,
            deferred_question: None,
        },
    )
    .await;
    assert!(matches!(result, Err(StoreError::InterruptPending)));
    let stored: (String, Option<serde_json::Value>) =
        athena_core_control_service::query_as_checked!(
            "SELECT state, result_block FROM session_turn_calls WHERE id = $1",
            fixture.call_id
        )
        .fetch_one(&pool)
        .await
        .expect("unchanged call");
    assert_eq!(stored, ("running".to_string(), None));
}

/// Stop also owns the final source-directive transition. A checkpoint may have
/// completed before Stop commits, but no late success/failure or error notice
/// may make the source terminal before Stop applies its interruption.
#[tokio::test]
async fn committed_stop_fences_late_source_terminalization() {
    use athena_core_control_service::store::session_directives::{
        complete_directive, interrupt_transcript, terminalize_with_notice,
    };

    let Some(store) = connect_store().await else {
        return;
    };
    let pool = store.pool().clone();
    let seed = seed(&pool).await;
    let fixture = seed_running_turn_call(&pool, &seed).await;
    let interrupt_directive_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO session_directives \
             (id, transcript_id, kind, status, payload, created_at) \
         VALUES ($1, $2, 'interrupt', 'pending', '{}'::jsonb, now())",
        interrupt_directive_id,
        seed.transcript_id
    )
    .execute(&pool)
    .await
    .expect("committed Stop");

    let completion = complete_directive(
        &pool,
        &seed.driver_claim(),
        fixture.directive_id,
        "completed",
    )
    .await;
    assert!(matches!(completion, Err(StoreError::InterruptPending)));
    let terminalization = terminalize_with_notice(
        &pool,
        &seed.driver_claim(),
        fixture.directive_id,
        "dropped",
        "error",
        athena_core_control_service::store::session_directives::DirectiveNotice::Message(
            "must be fenced by Stop",
        ),
    )
    .await;
    assert!(matches!(terminalization, Err(StoreError::InterruptPending)));

    let source_status: String = sqlx::query_scalar!(
        "SELECT status FROM session_directives WHERE id = $1",
        fixture.directive_id
    )
    .fetch_one(&pool)
    .await
    .expect("source directive status");
    assert_eq!(source_status, "processing");
    let notices: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*) AS \"value!\" FROM session_transcript_items \
         WHERE transcript_id = $1 AND kind = 'system_notice'",
        seed.transcript_id
    )
    .fetch_one(&pool)
    .await
    .expect("no failure notice");
    assert_eq!(notices, 0);

    sqlx::query!(
        "UPDATE session_directives SET status = 'processing' WHERE id = $1",
        interrupt_directive_id
    )
    .execute(&pool)
    .await
    .expect("claim Stop");
    interrupt_transcript(
        &pool,
        &seed.driver_claim(),
        seed.transcript_id,
        interrupt_directive_id,
    )
    .await
    .expect("Stop applies its terminal transition");
    let statuses: (String, String) = athena_core_control_service::query_as_checked!(
        "SELECT \
             (SELECT status FROM session_directives WHERE id = $1), \
             (SELECT status FROM session_directives WHERE id = $2)",
        fixture.directive_id,
        interrupt_directive_id
    )
    .fetch_one(&pool)
    .await
    .expect("interrupted source and processed Stop");
    assert_eq!(
        statuses,
        ("interrupted".to_string(), "processed".to_string())
    );
}

/// Stop cancels the active graph but does not discard an independent user
/// message already waiting for its own fresh causal turn.
#[tokio::test]
async fn stop_preserves_pending_user_message_for_the_next_claim() {
    use athena_core_control_service::store::session_directives::{
        claim_directive, interrupt_transcript, pending_directive_candidates,
    };
    use athena_core_control_service::store::session_ingress::{
        ingest_user_message, IngestUserMessage,
    };

    let Some(store) = connect_store().await else {
        return;
    };
    let pool = store.pool().clone();
    let seed = seed(&pool).await;
    let active = seed_running_turn_call(&pool, &seed).await;
    sqlx::query!(
        "UPDATE session_transcripts SET status = 'processing' WHERE id = $1",
        seed.transcript_id
    )
    .execute(&pool)
    .await
    .expect("mark active transcript processing");

    let queued_idempotency_key = request_id("queued-after-stop");
    let queued = ingest_user_message(
        &pool,
        authorization(),
        IngestUserMessage {
            session_id: seed.session_id,
            transcript_id: seed.transcript_id,
            principal: SessionApiPrincipal::Human {
                user_id: seed.user_id,
            },
            idempotency_key: queued_idempotency_key.clone(),
            request_digest: "6".repeat(64),
            content: "run this after stopping the current work".to_string(),
            attachments: Vec::new(),
        },
    )
    .await
    .expect("queue independent user message");
    // Make the causal ordering explicit so this fails under the old policy,
    // which interrupted every pending directive that predated Stop.
    sqlx::query!(
        "UPDATE session_directives \
         SET created_at = now() - interval '1 second' WHERE id = $1",
        queued.directive_id
    )
    .execute(&pool)
    .await
    .expect("order queued user message before Stop");
    let interrupt_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO session_directives \
             (id, transcript_id, kind, status, payload, created_at, started_at) \
         VALUES ($1, $2, 'interrupt', 'processing', '{}'::jsonb, now(), now())",
        interrupt_id,
        seed.transcript_id
    )
    .execute(&pool)
    .await
    .expect("claim Stop");

    interrupt_transcript(
        &pool,
        &seed.driver_claim(),
        seed.transcript_id,
        interrupt_id,
    )
    .await
    .expect("Stop interrupts only the active graph");

    let states: (String, String, String, String) = athena_core_control_service::query_as_checked!(
        "SELECT \
             (SELECT status FROM session_directives WHERE id = $1), \
             (SELECT status FROM session_directives WHERE id = $2), \
             (SELECT status FROM session_directives WHERE id = $3), \
             (SELECT status FROM session_transcripts WHERE id = $4)",
        active.directive_id,
        queued.directive_id,
        interrupt_id,
        seed.transcript_id
    )
    .fetch_one(&pool)
    .await
    .expect("source, queued input, Stop, and transcript state");
    assert_eq!(
        states,
        (
            "interrupted".to_string(),
            "pending".to_string(),
            "processed".to_string(),
            "idle".to_string(),
        )
    );
    let pending_count: i32 = sqlx::query_scalar!(
        "SELECT pending_directive_count FROM session_transcripts WHERE id = $1",
        seed.transcript_id
    )
    .fetch_one(&pool)
    .await
    .expect("queued message remains reflected in transcript state");
    assert_eq!(pending_count, 1);

    let pending = pending_directive_candidates(&pool, seed.transcript_id)
        .await
        .expect("pending work after Stop");
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].id, queued.directive_id);
    assert_eq!(pending[0].kind, "user_message");

    assert!(
        claim_directive(&pool, &seed.driver_claim(), queued.directive_id)
            .await
            .expect("claim queued message after Stop")
    );
    let claimed_state: (String, String) = athena_core_control_service::query_as_checked!(
        "SELECT \
             (SELECT status FROM session_directives WHERE id = $1), \
             (SELECT status FROM session_transcripts WHERE id = $2)",
        queued.directive_id,
        seed.transcript_id
    )
    .fetch_one(&pool)
    .await
    .expect("claimed message and transcript state");
    assert_eq!(
        claimed_state,
        ("processing".to_string(), "processing".to_string())
    );
    let model_delivery: (bool, bool, serde_json::Value) =
        athena_core_control_service::query_as_checked!(
            "SELECT visible_to_ui, visible_to_model, payload \
         FROM session_transcript_items \
         WHERE transcript_id = $1 AND source_event_id = $2 AND visible_to_model = true",
            seed.transcript_id,
            queued.event_id
        )
        .fetch_one(&pool)
        .await
        .expect("claim-time model delivery for queued message");
    assert_eq!(
        model_delivery,
        (
            false,
            true,
            serde_json::json!({
                "content": "run this after stopping the current work",
                "idempotency_key": queued_idempotency_key,
            }),
        )
    );
}

async fn park_human_request(
    pool: &PgPool,
    seed: &Seed,
    phase: &str,
    request_kind: &str,
) -> (Uuid, Uuid, Uuid, String) {
    let source_id = Uuid::new_v4();
    let turn_id = Uuid::new_v4();
    let pending_request_id = Uuid::new_v4();
    let request_key = request_id(request_kind);
    sqlx::query!(
        "INSERT INTO session_directives \
                 (id, transcript_id, kind, status, payload, created_at, started_at) \
             VALUES ($1, $2, 'user_message', 'processing', '{}'::jsonb, \
                     now() - interval '1 second', now() - interval '1 second')",
        source_id,
        seed.transcript_id
    )
    .execute(pool)
    .await
    .expect("parked source directive");
    sqlx::query!(
        "INSERT INTO session_turns \
                 (id, session_id, transcript_id, source_directive_id, turn_index, \
                  model_id, model_route_id, inference_connection_id, phase, \
                  provider_state_after, context_generation, created_at) \
             SELECT $1, $2, $3, $4, 0, route.model_id, route.id, \
                    route.inference_connection_id, $5, \
                    '{\"previous_response_id\":\"stale\",\"context_generation\":1}'::jsonb, \
                    1, now() \
             FROM model_routes route WHERE route.id = $6",
        turn_id,
        seed.session_id,
        seed.transcript_id,
        source_id,
        phase,
        seed.model_route_id,
    )
    .execute(pool)
    .await
    .expect("parked turn");
    sqlx::query!(
        "INSERT INTO session_pending_requests \
                 (id, request_id, turn_id, kind, state, payload, created_at) \
             VALUES ($1, $2, $3, $4, 'pending', '{}'::jsonb, now())",
        pending_request_id,
        &request_key,
        turn_id,
        request_kind
    )
    .execute(pool)
    .await
    .expect("parked request");
    sqlx::query!(
        "UPDATE session_transcripts SET status = 'waiting' WHERE id = $1",
        seed.transcript_id
    )
    .execute(pool)
    .await
    .expect("park transcript");

    (source_id, turn_id, pending_request_id, request_key)
}

#[tokio::test]
async fn only_the_human_owner_can_approve_even_on_replay() {
    use athena_core_control_service::store::session_ingress::{
        ingest_manual_response, IngestManualResponse, SessionManualResponse,
    };
    let Some(store) = connect_store().await else {
        return;
    };
    let pool = store.pool();
    let seed = seed(pool).await;
    let (_, _, pending, key) =
        park_human_request(pool, &seed, "waiting_approval", "permission_request").await;
    let decision = IngestManualResponse {
        session_id: seed.session_id,
        transcript_id: seed.transcript_id,
        principal: SessionApiPrincipal::Human {
            user_id: seed.user_id,
        },
        idempotency_key: request_id("human-approval"),
        request_digest: "c".repeat(64),
        response: SessionManualResponse::PermissionRequest {
            request_id: key,
            approved: true,
        },
    };
    let mut managed = decision.clone();
    managed.principal = SessionApiPrincipal::ManagedAgent {
        lab_id: seed.lab_id,
        session_id: seed.session_id,
        agent_id: seed.transcript_id,
        owner_user_id: seed.user_id,
    };
    for replay in [false, true] {
        assert!(matches!(
            ingest_manual_response(pool, authorization(), managed.clone()).await,
            Err(StoreError::Forbidden(_))
        ));
        let accepted = ingest_manual_response(pool, authorization(), decision.clone())
            .await
            .unwrap();
        assert_eq!(accepted.pending_request_id, pending);
        assert_eq!(accepted.idempotent_replay, replay);
    }
}

/// Stop owns the complete parked runtime graph, not only a synthetic
/// continuation directive. Both user-interaction barriers become terminal in
/// the same transaction as their source directive and provider continuation.
#[tokio::test]
async fn stop_terminalizes_parked_question_and_approval_graphs() {
    use athena_core_control_service::store::session_directives::interrupt_transcript;

    let Some(store) = connect_store().await else {
        return;
    };
    let pool = store.pool().clone();

    for (phase, request_kind) in [
        ("waiting_session_question", "session_question"),
        ("waiting_approval", "permission_request"),
    ] {
        let seed = seed(&pool).await;
        let (source_id, turn_id, pending_request_id, _) =
            park_human_request(&pool, &seed, phase, request_kind).await;
        let interrupt_id = Uuid::new_v4();
        sqlx::query!(
            "INSERT INTO session_directives \
                 (id, transcript_id, kind, status, payload, created_at, started_at) \
             VALUES ($1, $2, 'interrupt', 'processing', '{}'::jsonb, now(), now())",
            interrupt_id,
            seed.transcript_id
        )
        .execute(&pool)
        .await
        .expect("claimed Stop");
        interrupt_transcript(
            &pool,
            &seed.driver_claim(),
            seed.transcript_id,
            interrupt_id,
        )
        .await
        .expect("process Stop");

        let state: (
            String,
            String,
            String,
            bool,
            bool,
            String,
            bool,
            String,
            i64,
        ) = athena_core_control_service::query_as_checked!(
            "SELECT source.status, stop.status, turn.phase, \
                        turn.completed_at IS NOT NULL, turn.provider_state_after IS NULL, \
                        request.state, request.resolved_at IS NOT NULL, \
                        transcript.status, transcript.context_generation \
                 FROM session_directives source \
                 JOIN session_directives stop ON stop.id = $2 \
                 JOIN session_turns turn ON turn.id = $3 \
                 JOIN session_pending_requests request ON request.id = $4 \
                 JOIN session_transcripts transcript ON transcript.id = $5 \
                 WHERE source.id = $1",
            source_id,
            interrupt_id,
            turn_id,
            pending_request_id,
            seed.transcript_id
        )
        .fetch_one(&pool)
        .await
        .expect("terminal parked graph");
        assert_eq!(
            state,
            (
                "interrupted".to_string(),
                "processed".to_string(),
                "complete".to_string(),
                true,
                true,
                "cancelled".to_string(),
                true,
                "idle".to_string(),
                2,
            )
        );
    }
}

/// Stop targets one exact Agent, records active work once, and persists even an
/// idle no-op so transport retries cannot interrupt a later turn.
#[tokio::test]
async fn interrupt_materializes_unknown_mutation_and_hides_unrealized_read() {
    use athena_core_control_service::store::{
        session_directives::interrupt_transcript,
        session_turns::{
            create_turn_with_outputs, list_turn_calls, mark_calls_running, NewProviderReplayOutput,
            NewTurn, NewTurnCall, NewTurnCallOutput, NewTurnOutput,
        },
    };
    let Some(store) = connect_store().await else {
        return;
    };
    let pool = store.pool().clone();
    for tool_name in ["exec_command", "write_stdin"] {
        let seed = seed(&pool).await;
        use athena_core_control_service::store::session_agent_config::{
            set_public_agent_approval_mode, SetPublicAgentApprovalMode,
        };
        set_public_agent_approval_mode(
            &pool,
            authorization(),
            SetPublicAgentApprovalMode {
                principal: SessionApiPrincipal::Human {
                    user_id: seed.user_id,
                },
                agent_id: seed.transcript_id,
                approval_mode: "skip".into(),
                idempotency_key: request_id("interrupt-approved-call"),
                request_digest: "3".repeat(64),
            },
        )
        .await
        .unwrap();
        let interrupt_id = Uuid::new_v4();
        let empty = serde_json::json!({});
        let routing = serde_json::json!({
            "actor": {
                "session_id": seed.session_id,
                "transcript_id": seed.transcript_id,
                "user_id": seed.user_id,
            },
            "target_attachment_id": null,
            "attachment_snapshot": [],
            "routing_error": null,
            "input_error": null,
            "model_tool_format": "function",
        });
        let mutation_tier = if tool_name == "exec_command" {
            "mutating"
        } else {
            "read_only"
        };
        let meta = serde_json::json!({"mutation_tier": mutation_tier, "concurrency": "serial"});
        let allow = PermissionDecision {
            action: PermissionAction::Allow,
            mode: "skip".into(),
            reason: None,
            chain: vec![],
        };
        let call =
            serde_json::json!({"tool_use_id": "interrupted", "name": tool_name, "input": {}});
        let replay = serde_json::json!({
            "adapter": "openai_chat_completions",
            "provider_payload": {"type": "tool_call_extra_content", "tool_call_id": "interrupted",
                "extra_content": {"google": {"thought_signature": "signature"}}}
        });
        let turn_id = create_turn_with_outputs(
            &pool,
            &seed.driver_claim(),
            NewTurn {
                thinking: None,
                session_id: seed.session_id,
                transcript_id: seed.transcript_id,
                source_directive_id: None,
                turn_index: 0,
                model_route_id: seed.model_route_id,
                context_generation: 1,
                provider_state_before: None,
                provider_state_after: None,
                diagnostics: None,
                provider_disposition: "complete",
                truncation_reason: "none",
                active_context_tokens: 0,
                usage: None,
            },
            &[
                NewTurnOutput::ToolCall(NewTurnCallOutput {
                    call: NewTurnCall {
                        tool_index: 0,
                        tool_use_id: Some("interrupted"),
                        tool_name,
                        tool_input: &empty,
                        routing_facts: &routing,
                        invocation_meta: &meta,
                        permission_decision: &allow,
                    },
                    item_payload: &call,
                }),
                NewTurnOutput::ProviderReplay(NewProviderReplayOutput {
                    item_payload: replay.clone(),
                }),
            ],
        )
        .await
        .unwrap();
        let calls = list_turn_calls(&pool, turn_id).await.unwrap();
        mark_calls_running(&pool, &seed.driver_claim(), &[calls[0].id])
            .await
            .unwrap();
        sqlx::query!(
            "INSERT INTO session_directives (id, transcript_id, kind, status, payload, created_at) \
             VALUES ($1, $2, 'interrupt', 'processing', '{}'::jsonb, now())",
            interrupt_id, seed.transcript_id,
        )
        .execute(&pool)
        .await
        .unwrap();
        interrupt_transcript(
            &pool,
            &seed.driver_claim(),
            seed.transcript_id,
            interrupt_id,
        )
        .await
        .unwrap();
        let items = sqlx::query!(
            "SELECT kind, payload, visible_to_model FROM session_transcript_items \
             WHERE turn_id = $1 ORDER BY seq",
            turn_id,
        )
        .fetch_all(&pool)
        .await
        .unwrap();
        if tool_name == "exec_command" {
            assert_eq!(
                items
                    .iter()
                    .map(|item| item.kind.as_str())
                    .collect::<Vec<_>>(),
                vec!["tool_call", "model_provider_replay", "tool_result"],
            );
            assert!(items.iter().all(|item| item.visible_to_model));
            assert_eq!(
                items[1].payload, replay,
                "provider metadata remains paired with the durable result"
            );
            assert_eq!(items[2].payload["status"], "outcome_unknown");
            assert_eq!(
                items[2].payload["response_payload"]["failure"]["certainty"],
                "unknown"
            );
        } else {
            assert_eq!(items.len(), 2, "unrealized read audit records retained");
            assert!(items.iter().all(|item| !item.visible_to_model));
            assert_eq!(
                items[1].payload, replay,
                "provider metadata retained unchanged for audit"
            );
        }
        let calls = list_turn_calls(&pool, turn_id).await.unwrap();
        assert_eq!(
            calls[0].state,
            if tool_name == "exec_command" {
                "failed"
            } else {
                "abandoned"
            }
        );
        if tool_name == "exec_command" {
            let result = calls[0]
                .result_block
                .as_ref()
                .expect("interrupted mutation has a durable result block");
            assert_eq!(result["status"], "outcome_unknown");
            assert!(result["is_error"].as_bool().unwrap());
        }
    }
}

#[tokio::test]
async fn session_interrupt_is_exact_idempotent_and_idle_safe() {
    use athena_core_control_service::store::{
        session_idempotency::IDEMPOTENCY_CONFLICT,
        session_ingress::{
            ingest_interrupt, ingest_user_message, IngestInterrupt, IngestUserMessage,
        },
    };

    let Some(store) = connect_store().await else {
        return;
    };
    let pool = store.pool().clone();
    let seed = seed(&pool).await;
    sqlx::query!(
        "UPDATE session_transcripts SET status = 'processing' WHERE id = $1",
        seed.transcript_id
    )
    .execute(&pool)
    .await
    .expect("mark Agent processing");

    let command = IngestInterrupt {
        transcript_id: seed.transcript_id,
        principal: SessionApiPrincipal::Human {
            user_id: seed.user_id,
        },
        idempotency_key: request_id("interrupt-processing-agent"),
        request_digest: "d".repeat(64),
        reason: Some("Stop this turn".to_string()),
    };
    let accepted = ingest_interrupt(&pool, authorization(), command.clone())
        .await
        .expect("accept exact Agent interrupt");
    assert!(accepted.had_active_work);
    assert!(!accepted.idempotent_replay);
    assert!(accepted.directive_id.is_some());
    assert!(accepted.event_id.is_some());
    assert_eq!(
        accepted.accepted_at.timestamp_subsec_nanos() % 1_000,
        0,
        "durable command timestamps are microsecond-precision"
    );

    let replay = ingest_interrupt(&pool, authorization(), command.clone())
        .await
        .expect("replay exact Agent interrupt");
    assert!(replay.idempotent_replay);
    assert_eq!(replay.directive_id, accepted.directive_id);
    assert_eq!(replay.event_id, accepted.event_id);
    assert_eq!(replay.transcript_item_id, accepted.transcript_item_id);
    assert_eq!(replay.accepted_at, accepted.accepted_at);

    let mut changed = command.clone();
    changed.request_digest = "e".repeat(64);
    changed.reason = Some("A different stop".to_string());
    let conflict = ingest_interrupt(&pool, authorization(), changed)
        .await
        .expect_err("changed interrupt must conflict");
    assert!(
        matches!(&conflict, StoreError::Conflict(message) if message == IDEMPOTENCY_CONFLICT),
        "changed interrupt returned {conflict}"
    );

    sqlx::query!(
        "UPDATE athena_sessions \
         SET archived_at = now(), archive_operation_id = $2, lifecycle_generation = 2 \
         WHERE id = $1",
        seed.session_id,
        Uuid::new_v4(),
    )
    .execute(&pool)
    .await
    .expect("archive Session after interrupt");
    sqlx::query!(
        "UPDATE session_transcripts SET ended_at = now() WHERE id = $1",
        seed.transcript_id
    )
    .execute(&pool)
    .await
    .expect("close Agent after interrupt");

    let archived_replay = ingest_interrupt(&pool, authorization(), command)
        .await
        .expect("exact accepted interrupt replays after archive");
    assert!(archived_replay.idempotent_replay);
    assert_eq!(archived_replay.directive_id, accepted.directive_id);

    let pending = crate::seed(&pool).await;
    ingest_user_message(
        &pool,
        authorization(),
        IngestUserMessage {
            session_id: pending.session_id,
            transcript_id: pending.transcript_id,
            principal: SessionApiPrincipal::Human {
                user_id: pending.user_id,
            },
            idempotency_key: request_id("message-immediately-before-interrupt"),
            request_digest: "1".repeat(64),
            content: "Start work".to_string(),
            attachments: vec![],
        },
    )
    .await
    .expect("durably accept a pending message");
    let pending_interrupt = ingest_interrupt(
        &pool,
        authorization(),
        IngestInterrupt {
            transcript_id: pending.transcript_id,
            principal: SessionApiPrincipal::Human {
                user_id: pending.user_id,
            },
            idempotency_key: request_id("interrupt-pending-agent"),
            request_digest: "2".repeat(64),
            reason: Some("Stop before claim".to_string()),
        },
    )
    .await
    .expect("pending user message is not interruptible runtime work");
    assert!(!pending_interrupt.had_active_work);
    assert!(
        pending_interrupt.directive_id.is_none(),
        "send followed immediately by stop must preserve the queued turn"
    );
    let pending_state: String = sqlx::query_scalar!(
        "SELECT status FROM session_directives \
         WHERE transcript_id = $1 AND kind = 'user_message'",
        pending.transcript_id
    )
    .fetch_one(&pool)
    .await
    .expect("queued user message remains");
    assert_eq!(pending_state, "pending");

    let idle = crate::seed(&pool).await;
    let idle_command = IngestInterrupt {
        transcript_id: idle.transcript_id,
        principal: SessionApiPrincipal::Human {
            user_id: idle.user_id,
        },
        idempotency_key: request_id("interrupt-idle-agent"),
        request_digest: "f".repeat(64),
        reason: None,
    };
    let idle_outcome = ingest_interrupt(&pool, authorization(), idle_command.clone())
        .await
        .expect("idle stop is a durable no-op");
    assert!(!idle_outcome.had_active_work);
    assert!(idle_outcome.directive_id.is_none());
    assert!(idle_outcome.event_id.is_none());
    let child_rows: (i64, i64, i64) = athena_core_control_service::query_as_checked!(
        "SELECT \
             (SELECT count(*) FROM session_events WHERE transcript_id = $1), \
             (SELECT count(*) FROM session_transcript_items WHERE transcript_id = $1), \
             (SELECT count(*) FROM session_directives WHERE transcript_id = $1)",
        idle.transcript_id
    )
    .fetch_one(&pool)
    .await
    .expect("count idle Agent children");
    assert_eq!(child_rows, (0, 0, 0));
    let idle_replay = ingest_interrupt(&pool, authorization(), idle_command)
        .await
        .expect("idle no-op replay");
    assert!(idle_replay.idempotent_replay);
    assert!(!idle_replay.had_active_work);
    assert_eq!(idle_replay.accepted_at, idle_outcome.accepted_at);
}

/// An accepted message is replayed from its durable ledger before current
/// lifecycle admission, while a changed request still conflicts at that same
/// ledger boundary.
#[tokio::test]
async fn session_message_idempotency_precedes_archived_lifecycle_admission() {
    use athena_core_control_service::store::{
        session_idempotency::IDEMPOTENCY_CONFLICT,
        session_ingress::{ingest_user_message, IngestUserMessage},
    };

    let Some(store) = connect_store().await else {
        return;
    };
    let pool = store.pool().clone();
    let seed = seed(&pool).await;
    let idempotency_key = request_id("message-before-archive");
    let request_digest = "9".repeat(64);
    let command = IngestUserMessage {
        session_id: seed.session_id,
        transcript_id: seed.transcript_id,
        principal: SessionApiPrincipal::Human {
            user_id: seed.user_id,
        },
        idempotency_key: idempotency_key.clone(),
        request_digest,
        content: "accepted before archival".to_string(),
        attachments: vec![],
    };

    let accepted = ingest_user_message(&pool, authorization(), command.clone())
        .await
        .expect("accept message before archival");
    assert!(!accepted.idempotent_replay);
    let rows_after_acceptance: (i64, i64, i64) = athena_core_control_service::query_as_checked!(
        "SELECT \
                 (SELECT count(*) FROM session_events WHERE transcript_id = $1), \
                 (SELECT count(*) FROM session_transcript_items WHERE transcript_id = $1), \
                 (SELECT count(*) FROM session_directives WHERE transcript_id = $1)",
        seed.transcript_id
    )
    .fetch_one(&pool)
    .await
    .expect("count accepted message rows");
    assert_eq!(rows_after_acceptance, (1, 1, 1));

    sqlx::query!(
        "UPDATE athena_sessions \
         SET archived_at = now(), archive_operation_id = $2, lifecycle_generation = 2 \
         WHERE id = $1",
        seed.session_id,
        Uuid::new_v4(),
    )
    .execute(&pool)
    .await
    .expect("archive session after accepted message");
    sqlx::query!(
        "UPDATE session_transcripts SET ended_at = now() WHERE id = $1",
        seed.transcript_id
    )
    .execute(&pool)
    .await
    .expect("close transcript after accepted message");

    let replay = ingest_user_message(&pool, authorization(), command.clone())
        .await
        .expect("replay accepted message after archival");
    assert!(replay.idempotent_replay);
    assert_eq!(replay.event_id, accepted.event_id);
    assert_eq!(replay.event_seq, accepted.event_seq);
    assert_eq!(replay.transcript_item_id, accepted.transcript_item_id);
    assert_eq!(replay.transcript_item_seq, accepted.transcript_item_seq);
    assert_eq!(replay.directive_id, accepted.directive_id);
    assert_eq!(replay.accepted_at, accepted.accepted_at);
    assert_eq!(replay.submission_origin, accepted.submission_origin);

    let mut changed = command;
    changed.request_digest = "a".repeat(64);
    changed.content = "different request after archival".to_string();
    let conflict = ingest_user_message(&pool, authorization(), changed)
        .await
        .expect_err("changed request must conflict before lifecycle admission");
    assert!(
        matches!(&conflict, StoreError::Conflict(message) if message == IDEMPOTENCY_CONFLICT),
        "changed request returned {conflict}"
    );

    let rows_after_retries: (i64, i64, i64) = athena_core_control_service::query_as_checked!(
        "SELECT \
                 (SELECT count(*) FROM session_events WHERE transcript_id = $1), \
                 (SELECT count(*) FROM session_transcript_items WHERE transcript_id = $1), \
                 (SELECT count(*) FROM session_directives WHERE transcript_id = $1)",
        seed.transcript_id
    )
    .fetch_one(&pool)
    .await
    .expect("count message rows after replay and conflict");
    assert_eq!(rows_after_retries, rows_after_acceptance);
}

/// An accepted manual response has the same replay-before-lifecycle ordering
/// as a message and never re-applies its pending-request transition.
#[tokio::test]
async fn session_response_idempotency_precedes_archived_lifecycle_admission() {
    use athena_core_control_service::store::{
        session_idempotency::IDEMPOTENCY_CONFLICT,
        session_ingress::{ingest_manual_response, IngestManualResponse, SessionManualResponse},
    };

    let Some(store) = connect_store().await else {
        return;
    };
    let pool = store.pool().clone();
    let seed = seed(&pool).await;
    sqlx::query!(
        "UPDATE session_transcripts SET status = 'waiting' WHERE id = $1",
        seed.transcript_id
    )
    .execute(&pool)
    .await
    .expect("park transcript for manual response");
    let cause_directive_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO session_directives \
             (id, transcript_id, kind, status, payload, created_at) \
         VALUES ($1, $2, 'user_message', 'processing', '{}'::jsonb, now())",
        cause_directive_id,
        seed.transcript_id
    )
    .execute(&pool)
    .await
    .expect("seed causal directive");
    let turn_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO session_turns \
             (id, session_id, transcript_id, source_directive_id, turn_index, \
              model_id, model_route_id, inference_connection_id, phase, created_at) \
         SELECT $1, $2, $3, $4, 1, route.model_id, route.id, \
                route.inference_connection_id, \
                'waiting_session_question', now() \
         FROM model_routes route WHERE route.id = $5",
        turn_id,
        seed.session_id,
        seed.transcript_id,
        cause_directive_id,
        seed.model_route_id,
    )
    .execute(&pool)
    .await
    .expect("seed waiting turn");
    let pending_request_id = Uuid::new_v4();
    let pending_request_key = request_id("response-before-archive-question");
    let pending_payload = serde_json::json!({
        "request_id": pending_request_key,
        "questions": [{
            "id": "question",
            "question": "Answer the question",
            "header": "Question",
            "options": [],
            "multi_select": false,
            "allow_other": false,
            "secret": false,
        }],
    });
    sqlx::query!(
        "INSERT INTO session_pending_requests \
             (id, turn_id, kind, request_id, state, payload, created_at) \
         VALUES ($1, $2, 'session_question', $3, 'pending', $4, now())",
        pending_request_id,
        turn_id,
        &pending_request_key,
        &pending_payload
    )
    .execute(&pool)
    .await
    .expect("seed pending request");

    let idempotency_key = request_id("response-before-archive");
    let command = IngestManualResponse {
        session_id: seed.session_id,
        transcript_id: seed.transcript_id,
        principal: SessionApiPrincipal::Human {
            user_id: seed.user_id,
        },
        idempotency_key: idempotency_key.clone(),
        request_digest: "b".repeat(64),
        response: SessionManualResponse::SessionQuestion {
            request_id: pending_request_key,
            answers: serde_json::from_value(serde_json::json!({"question": "answer"}))
                .expect("typed answers"),
        },
    };
    let accepted = ingest_manual_response(&pool, authorization(), command.clone())
        .await
        .expect("accept response before archival");
    assert!(!accepted.idempotent_replay);
    let rows_after_acceptance: (i64, i64, i64) = athena_core_control_service::query_as_checked!(
        "SELECT \
                 (SELECT count(*) FROM session_events WHERE transcript_id = $1), \
                 (SELECT count(*) FROM session_transcript_items WHERE transcript_id = $1), \
                 (SELECT count(*) FROM session_directives WHERE transcript_id = $1)",
        seed.transcript_id
    )
    .fetch_one(&pool)
    .await
    .expect("count accepted response rows");
    assert_eq!(rows_after_acceptance, (1, 1, 2));

    sqlx::query!(
        "UPDATE athena_sessions \
         SET archived_at = now(), archive_operation_id = $2, lifecycle_generation = 2 \
         WHERE id = $1",
        seed.session_id,
        Uuid::new_v4(),
    )
    .execute(&pool)
    .await
    .expect("archive session after accepted response");
    sqlx::query!(
        "UPDATE session_transcripts SET ended_at = now() WHERE id = $1",
        seed.transcript_id
    )
    .execute(&pool)
    .await
    .expect("close transcript after accepted response");

    let replay = ingest_manual_response(&pool, authorization(), command.clone())
        .await
        .expect("replay accepted response after archival");
    assert!(replay.idempotent_replay);
    assert_eq!(replay.pending_request_id, accepted.pending_request_id);
    assert_eq!(replay.event_id, accepted.event_id);
    assert_eq!(replay.transcript_item_id, accepted.transcript_item_id);
    assert_eq!(replay.directive_id, accepted.directive_id);
    assert_eq!(replay.accepted_at, accepted.accepted_at);

    let mut changed = command;
    changed.request_digest = "c".repeat(64);
    let conflict = ingest_manual_response(&pool, authorization(), changed)
        .await
        .expect_err("changed response must conflict before lifecycle admission");
    assert!(
        matches!(&conflict, StoreError::Conflict(message) if message == IDEMPOTENCY_CONFLICT),
        "changed response returned {conflict}"
    );

    let rows_after_retries: (i64, i64, i64) = athena_core_control_service::query_as_checked!(
        "SELECT \
                 (SELECT count(*) FROM session_events WHERE transcript_id = $1), \
                 (SELECT count(*) FROM session_transcript_items WHERE transcript_id = $1), \
                 (SELECT count(*) FROM session_directives WHERE transcript_id = $1)",
        seed.transcript_id
    )
    .fetch_one(&pool)
    .await
    .expect("count response rows after replay and conflict");
    assert_eq!(rows_after_retries, rows_after_acceptance);
    let pending_state: String = sqlx::query_scalar!(
        "SELECT state FROM session_pending_requests WHERE id = $1",
        pending_request_id
    )
    .fetch_one(&pool)
    .await
    .expect("inspect resolved pending request");
    assert_eq!(pending_state, "resolved");
}

/// An exactly authorized ended Agent has one stable application conflict. This
/// is distinct from an archived-but-open Session, which remains concealed as
/// not found, and it applies uniformly to every new Agent mutation.
#[tokio::test]
async fn session_ingress_reports_exact_closed_agent_conflict() {
    use athena_core_control_service::store::{
        session_agent_config::{set_public_agent_approval_mode, SetPublicAgentApprovalMode},
        session_ingress::{
            ingest_interrupt, ingest_user_message, IngestInterrupt, IngestUserMessage,
        },
    };

    let Some(store) = connect_store().await else {
        return;
    };
    let pool = store.pool().clone();
    let seed = seed(&pool).await;
    sqlx::query!(
        "UPDATE session_transcripts SET ended_at = now() WHERE id = $1",
        seed.transcript_id
    )
    .execute(&pool)
    .await
    .expect("close Agent");

    assert_agent_closed(
        ingest_user_message(
            &pool,
            authorization(),
            IngestUserMessage {
                session_id: seed.session_id,
                transcript_id: seed.transcript_id,
                principal: SessionApiPrincipal::Human {
                    user_id: seed.user_id,
                },
                idempotency_key: request_id("closed-agent-message"),
                request_digest: "1".repeat(64),
                content: "must not be queued".to_string(),
                attachments: vec![],
            },
        )
        .await,
    );
    assert_agent_closed(
        ingest_interrupt(
            &pool,
            authorization(),
            IngestInterrupt {
                transcript_id: seed.transcript_id,
                principal: SessionApiPrincipal::Human {
                    user_id: seed.user_id,
                },
                idempotency_key: request_id("closed-agent-interrupt"),
                request_digest: "2".repeat(64),
                reason: Some("must not be queued".to_string()),
            },
        )
        .await,
    );
    assert_agent_closed(
        set_public_agent_approval_mode(
            &pool,
            authorization(),
            SetPublicAgentApprovalMode {
                principal: SessionApiPrincipal::Human {
                    user_id: seed.user_id,
                },
                agent_id: seed.transcript_id,
                approval_mode: "skip".to_string(),
                idempotency_key: request_id("closed-agent-approval"),
                request_digest: "3".repeat(64),
            },
        )
        .await,
    );

    let children: (i64, i64, i64) = athena_core_control_service::query_as_checked!(
        "SELECT \
             (SELECT count(*) FROM session_events WHERE transcript_id = $1), \
             (SELECT count(*) FROM session_transcript_items WHERE transcript_id = $1), \
             (SELECT count(*) FROM session_directives WHERE transcript_id = $1)",
        seed.transcript_id
    )
    .fetch_one(&pool)
    .await
    .expect("count closed Agent children");
    assert_eq!(children, (0, 0, 0));
}

/// Archival is authoritative even if a corrupt or interrupted lifecycle left
/// the session's transcript open. Every durable ingress path rejects before
/// changing transcript children.
#[tokio::test]
async fn session_ingress_rejects_archived_session_with_open_transcript() {
    use athena_core_control_service::store::session_ingress::{
        ingest_interrupt, ingest_manual_response, ingest_user_message, IngestInterrupt,
        IngestManualResponse, IngestUserMessage, SessionManualResponse,
    };

    let Some(store) = connect_store().await else {
        return;
    };
    let pool = store.pool().clone();
    let seed = seed(&pool).await;

    sqlx::query!(
        "UPDATE session_transcripts SET status = 'waiting' \
         WHERE id = $1 AND ended_at IS NULL",
        seed.transcript_id
    )
    .execute(&pool)
    .await
    .expect("leave archived transcript open");

    let cause_directive_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO session_directives \
             (id, transcript_id, kind, status, payload, created_at) \
         VALUES ($1, $2, 'user_message', 'processing', '{}'::jsonb, now())",
        cause_directive_id,
        seed.transcript_id
    )
    .execute(&pool)
    .await
    .expect("seed causal directive");
    let turn_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO session_turns \
             (id, session_id, transcript_id, source_directive_id, turn_index, \
              model_id, model_route_id, inference_connection_id, phase, created_at) \
         SELECT $1, $2, $3, $4, 1, route.model_id, route.id, \
                route.inference_connection_id, \
                'waiting_session_question', now() \
         FROM model_routes route WHERE route.id = $5",
        turn_id,
        seed.session_id,
        seed.transcript_id,
        cause_directive_id,
        seed.model_route_id,
    )
    .execute(&pool)
    .await
    .expect("seed waiting turn");
    let pending_request_id = Uuid::new_v4();
    let pending_request_key = request_id("archived-question");
    let pending_payload = serde_json::json!({
        "request_id": pending_request_key,
        "questions": [{
            "id": "question",
            "question": "Answer the question",
            "header": "Question",
            "options": [],
            "multi_select": false,
            "allow_other": false,
            "secret": false,
        }],
    });
    sqlx::query!(
        "INSERT INTO session_pending_requests \
             (id, turn_id, kind, request_id, state, payload, created_at) \
         VALUES ($1, $2, 'session_question', $3, 'pending', $4, now())",
        pending_request_id,
        turn_id,
        &pending_request_key,
        &pending_payload
    )
    .execute(&pool)
    .await
    .expect("seed pending request");

    sqlx::query!(
        "UPDATE athena_sessions SET archived_at = now() WHERE id = $1",
        seed.session_id
    )
    .execute(&pool)
    .await
    .expect("archive session without closing transcript");

    let before: (i64, i64, i64) = athena_core_control_service::query_as_checked!(
        "SELECT \
             (SELECT count(*) FROM session_events WHERE transcript_id = $1), \
             (SELECT count(*) FROM session_transcript_items WHERE transcript_id = $1), \
             (SELECT count(*) FROM session_directives WHERE transcript_id = $1)",
        seed.transcript_id
    )
    .fetch_one(&pool)
    .await
    .expect("count durable transcript rows before rejected ingress");

    let message = ingest_user_message(
        &pool,
        authorization(),
        IngestUserMessage {
            session_id: seed.session_id,
            transcript_id: seed.transcript_id,
            principal: SessionApiPrincipal::Human {
                user_id: seed.user_id,
            },
            idempotency_key: request_id("archived-session-message"),
            request_digest: "7".repeat(64),
            content: "must not be queued".to_string(),
            attachments: vec![],
        },
    )
    .await;
    assert_agent_not_found(message, seed.transcript_id);

    let response = ingest_manual_response(
        &pool,
        authorization(),
        IngestManualResponse {
            session_id: seed.session_id,
            transcript_id: seed.transcript_id,
            principal: SessionApiPrincipal::Human {
                user_id: seed.user_id,
            },
            idempotency_key: request_id("archived-session-response"),
            request_digest: "8".repeat(64),
            response: SessionManualResponse::SessionQuestion {
                request_id: pending_request_key,
                answers: serde_json::from_value(serde_json::json!({"question": "answer"}))
                    .expect("typed answers"),
            },
        },
    )
    .await;
    assert_agent_not_found(response, seed.transcript_id);

    let interrupt = ingest_interrupt(
        &pool,
        authorization(),
        IngestInterrupt {
            transcript_id: seed.transcript_id,
            principal: SessionApiPrincipal::Human {
                user_id: seed.user_id,
            },
            idempotency_key: request_id("archived-session-interrupt"),
            request_digest: "9".repeat(64),
            reason: Some("must not be queued".to_string()),
        },
    )
    .await;
    assert_agent_not_found(interrupt, seed.transcript_id);

    let after: (i64, i64, i64) = athena_core_control_service::query_as_checked!(
        "SELECT \
             (SELECT count(*) FROM session_events WHERE transcript_id = $1), \
             (SELECT count(*) FROM session_transcript_items WHERE transcript_id = $1), \
             (SELECT count(*) FROM session_directives WHERE transcript_id = $1)",
        seed.transcript_id
    )
    .fetch_one(&pool)
    .await
    .expect("count durable transcript rows after rejected ingress");
    assert_eq!(after, before, "rejected ingress must not write child rows");

    let pending_state: String = sqlx::query_scalar!(
        "SELECT state FROM session_pending_requests WHERE id = $1",
        pending_request_id
    )
    .fetch_one(&pool)
    .await
    .expect("pending request remains available for inspection");
    assert_eq!(pending_state, "pending");
    let transcript_is_open: bool = sqlx::query_scalar!(
        "SELECT ended_at IS NULL AS \"value!\" FROM session_transcripts WHERE id = $1",
        seed.transcript_id
    )
    .fetch_one(&pool)
    .await
    .expect("inspect deliberately open transcript");
    assert!(transcript_is_open);

    sqlx::query!(
        "UPDATE session_transcripts SET ended_at = now() WHERE id = $1",
        seed.transcript_id
    )
    .execute(&pool)
    .await
    .expect("end archived Agent");
    let archived_and_ended = ingest_user_message(
        &pool,
        authorization(),
        IngestUserMessage {
            session_id: seed.session_id,
            transcript_id: seed.transcript_id,
            principal: SessionApiPrincipal::Human {
                user_id: seed.user_id,
            },
            idempotency_key: request_id("archived-ended-agent-message"),
            request_digest: "a".repeat(64),
            content: "must remain concealed".to_string(),
            attachments: vec![],
        },
    )
    .await;
    assert_agent_not_found(archived_and_ended, seed.transcript_id);

    sqlx::query!(
        "WITH active_session AS ( \
             UPDATE athena_sessions \
             SET archived_at = NULL \
             WHERE id = $1 \
             RETURNING id, lifecycle_generation \
         ) \
         UPDATE session_transcripts transcript \
         SET lifecycle_generation = active_session.lifecycle_generation + 1 \
         FROM active_session \
         WHERE transcript.id = $2 \
           AND transcript.session_id = active_session.id",
        seed.session_id,
        seed.transcript_id,
    )
    .execute(&pool)
    .await
    .expect("seed ended Agent with mismatched lifecycle generation");
    let mismatched_and_ended = ingest_user_message(
        &pool,
        authorization(),
        IngestUserMessage {
            session_id: seed.session_id,
            transcript_id: seed.transcript_id,
            principal: SessionApiPrincipal::Human {
                user_id: seed.user_id,
            },
            idempotency_key: request_id("stale-ended-agent-message"),
            request_digest: "b".repeat(64),
            content: "must remain concealed".to_string(),
            attachments: vec![],
        },
    )
    .await;
    assert_agent_not_found(mismatched_and_ended, seed.transcript_id);
}

/// A mutation that is already admitted holds the session row until its
/// transaction completes, making archival wait at the lifecycle boundary.
#[tokio::test]
async fn session_lifecycle_lock_serializes_archive_after_admitted_mutation() {
    use athena_core_control_service::store::session_lifecycle::lock_visible_active_session;

    let Some(store) = connect_store().await else {
        return;
    };
    let observer = store.pool().clone();
    let seed = seed(&observer).await;

    let mut mutation_tx = observer.begin().await.expect("begin mutation transaction");
    let locked = lock_visible_active_session(&mut mutation_tx, seed.lab_id, seed.session_id)
        .await
        .expect("admit active session mutation");
    assert_eq!(locked, seed.session_id);

    let archive_application = format!("athena-session-archive-{}", Uuid::new_v4().simple());
    let archive_pool = connect_named_pool(&archive_application).await;
    let archive = tokio::spawn(async move {
        sqlx::query!(
            "UPDATE athena_sessions SET archived_at = now() WHERE id = $1",
            seed.session_id
        )
        .execute(&archive_pool)
        .await
    });
    wait_for_database_lock(&observer, &archive_application).await;

    let archived_while_locked: bool = sqlx::query_scalar!(
        "SELECT archived_at IS NOT NULL AS \"value!\" FROM athena_sessions WHERE id = $1",
        seed.session_id
    )
    .fetch_one(&observer)
    .await
    .expect("inspect session while mutation lock is held");
    assert!(!archived_while_locked);

    mutation_tx
        .commit()
        .await
        .expect("release admitted mutation lock");
    timeout(Duration::from_secs(5), archive)
        .await
        .expect("archive completed after mutation")
        .expect("archive task joined")
        .expect("archive update succeeded");

    let archived: bool = sqlx::query_scalar!(
        "SELECT archived_at IS NOT NULL AS \"value!\" FROM athena_sessions WHERE id = $1",
        seed.session_id
    )
    .fetch_one(&observer)
    .await
    .expect("inspect archived session");
    assert!(archived);
}

/// When archival owns the session lock first, ingress waits and then
/// re-evaluates the active predicate instead of mutating an archived session.
#[tokio::test]
async fn session_ingress_rechecks_active_state_after_waiting_for_archive() {
    use athena_core_control_service::store::session_ingress::{
        IngestInterrupt, IngestInterruptOutcome,
    };

    let Some(store) = connect_store().await else {
        return;
    };
    let observer = store.pool().clone();
    let seed = seed(&observer).await;
    sqlx::query!(
        "UPDATE session_transcripts SET status = 'processing' WHERE id = $1",
        seed.transcript_id
    )
    .execute(&observer)
    .await
    .expect("mark transcript processing");

    let blocker_pool = connect_named_pool(&format!(
        "athena-session-blocker-{}",
        Uuid::new_v4().simple()
    ))
    .await;
    let mut archive_tx = blocker_pool
        .begin()
        .await
        .expect("begin archive transaction");
    sqlx::query_scalar!(
        "SELECT id FROM athena_sessions WHERE id = $1 FOR UPDATE",
        seed.session_id
    )
    .fetch_one(&mut *archive_tx)
    .await
    .expect("lock session for archive");

    let ingress_application = format!("athena-session-ingress-{}", Uuid::new_v4().simple());
    let ingress_pool = connect_named_pool(&ingress_application).await;
    let ingress_store = PgCoreControlStore::new(ingress_pool);
    let ingress = tokio::spawn(async move {
        ingress_store
            .ingest_interrupt(IngestInterrupt {
                transcript_id: seed.transcript_id,
                principal: SessionApiPrincipal::Human {
                    user_id: seed.user_id,
                },
                idempotency_key: request_id("archive-race-interrupt"),
                request_digest: "a".repeat(64),
                reason: Some("archive won".to_string()),
            })
            .await
    });
    wait_for_database_lock(&observer, &ingress_application).await;

    sqlx::query!(
        "UPDATE athena_sessions SET archived_at = now() WHERE id = $1",
        seed.session_id
    )
    .execute(&mut *archive_tx)
    .await
    .expect("archive locked session");
    archive_tx.commit().await.expect("commit archive");

    let result: Result<IngestInterruptOutcome, StoreError> =
        timeout(Duration::from_secs(5), ingress)
            .await
            .expect("ingress completed after archive")
            .expect("ingress task joined");
    assert_agent_not_found(result, seed.transcript_id);

    let child_rows: (i64, i64, i64) = athena_core_control_service::query_as_checked!(
        "SELECT \
             (SELECT count(*) FROM session_events WHERE transcript_id = $1), \
             (SELECT count(*) FROM session_transcript_items WHERE transcript_id = $1), \
             (SELECT count(*) FROM session_directives WHERE transcript_id = $1)",
        seed.transcript_id
    )
    .fetch_one(&observer)
    .await
    .expect("count child rows after archive wins");
    assert_eq!(child_rows, (0, 0, 0));
}

#[tokio::test]
async fn compaction_checkpoint_generation_fences_prior_provider_continuation() {
    use athena_core_control_service::store::session_turns::{
        create_turn_with_outputs, next_turn_context, persist_compaction_checkpoint,
        NewAssistantTextOutput, NewTurn, NewTurnOutput, PersistCompactionCheckpoint,
    };

    let Some(store) = connect_store().await else {
        return;
    };
    let pool = store.pool().clone();
    let seed = seed(&pool).await;
    let text_payload = serde_json::json!({"type": "text", "text": "old context"});
    let provider_state = serde_json::json!({
        "previous_response_id": "resp-before-compaction",
        "context_generation": 1,
    });
    create_turn_with_outputs(
        &pool,
        &seed.driver_claim(),
        NewTurn {
            thinking: None,
            session_id: seed.session_id,
            transcript_id: seed.transcript_id,
            source_directive_id: None,
            turn_index: 0,
            model_route_id: seed.model_route_id,
            context_generation: 1,
            provider_state_before: None,
            provider_state_after: Some(&provider_state),
            diagnostics: None,
            provider_disposition: "complete",
            truncation_reason: "none",
            active_context_tokens: 12,
            usage: None,
        },
        &[NewTurnOutput::AssistantText(NewAssistantTextOutput {
            item_payload: &text_payload,
        })],
    )
    .await
    .expect("pre-compaction turn");
    assert_eq!(
        next_turn_context(&pool, seed.transcript_id)
            .await
            .expect("pre-compaction context"),
        (1, 1, Some(provider_state.clone()))
    );

    let empty = serde_json::json!([]);
    assert!(persist_compaction_checkpoint(
        &pool,
        &seed.driver_claim(),
        PersistCompactionCheckpoint {
            session_id: seed.session_id,
            transcript_id: seed.transcript_id,
            model_route_id: seed.model_route_id,
            directive_id: None,
            summary_text: "canonical compacted context",
            loaded_skills: &empty,
            active_tools: &empty,
            covers_through_seq: 1,
            source_message_count: 1,
            tail_message_count: 0,
            preserved_recent_message_count: 0,
            strategy: "checkpoint_replay",
            usage: None,
        },
    )
    .await
    .expect("install compaction"));
    assert_eq!(
        next_turn_context(&pool, seed.transcript_id)
            .await
            .expect("post-compaction context"),
        (1, 2, None)
    );
}

#[tokio::test]
async fn provider_replay_items_are_model_visible_but_hidden_from_the_ui() {
    use athena_core_control_service::store::session_turns::{
        create_turn_with_outputs, NewProviderReplayOutput, NewTurn, NewTurnOutput,
    };

    let Some(store) = connect_store().await else {
        return;
    };
    let pool = store.pool().clone();
    let seed = seed(&pool).await;
    let payload = serde_json::json!({
        "provider": "anthropic",
        "provider_payload": {
            "type": "redacted_thinking",
            "data": "opaque-ciphertext",
        },
    });

    create_turn_with_outputs(
        &pool,
        &seed.driver_claim(),
        NewTurn {
            thinking: None,
            session_id: seed.session_id,
            transcript_id: seed.transcript_id,
            source_directive_id: None,
            turn_index: 0,
            model_route_id: seed.model_route_id,
            context_generation: 1,
            provider_state_before: None,
            provider_state_after: None,
            diagnostics: None,
            provider_disposition: "complete",
            truncation_reason: "none",
            active_context_tokens: 4,
            usage: None,
        },
        &[NewTurnOutput::ProviderReplay(NewProviderReplayOutput {
            item_payload: payload.clone(),
        })],
    )
    .await
    .expect("provider replay turn");

    let durable: (String, String, bool, bool, serde_json::Value) =
        athena_core_control_service::query_as_checked!(
            "SELECT role, kind, visible_to_ui, visible_to_model, payload \
             FROM session_transcript_items WHERE transcript_id = $1",
            seed.transcript_id
        )
        .fetch_one(&pool)
        .await
        .expect("provider replay item");
    assert_eq!(durable.0, "assistant");
    assert_eq!(durable.1, "model_provider_replay");
    assert!(!durable.2);
    assert!(durable.3);
    assert_eq!(durable.4, payload);
}

#[tokio::test]
async fn turn_outputs_preserve_provider_interleaving_in_durable_sequence() {
    use athena_core_control_service::store::session_turns::{
        create_turn_with_outputs, NewAssistantTextOutput, NewTurn, NewTurnCall, NewTurnCallOutput,
        NewTurnOutput,
    };

    let Some(store) = connect_store().await else {
        return;
    };
    let pool = store.pool().clone();
    let seed = seed(&pool).await;
    let empty = serde_json::json!({});
    let allow = PermissionDecision {
        action: PermissionAction::Allow,
        mode: "skip".into(),
        reason: None,
        chain: vec![],
    };
    let call_a_payload = serde_json::json!({
        "type": "tool_use", "tool_use_id": "call-a", "name": "tool_a", "input": {}
    });
    let text_payload = serde_json::json!({"type": "text", "text": "between calls"});
    let call_b_payload = serde_json::json!({
        "type": "tool_use", "tool_use_id": "call-b", "name": "tool_b", "input": {}
    });
    let outputs = [
        NewTurnOutput::ToolCall(NewTurnCallOutput {
            call: NewTurnCall {
                tool_index: 0,
                tool_use_id: Some("call-a"),
                tool_name: "tool_a",
                tool_input: &empty,
                routing_facts: &empty,
                invocation_meta: &empty,
                permission_decision: &allow,
            },
            item_payload: &call_a_payload,
        }),
        NewTurnOutput::AssistantText(NewAssistantTextOutput {
            item_payload: &text_payload,
        }),
        NewTurnOutput::ToolCall(NewTurnCallOutput {
            call: NewTurnCall {
                tool_index: 1,
                tool_use_id: Some("call-b"),
                tool_name: "tool_b",
                tool_input: &empty,
                routing_facts: &empty,
                invocation_meta: &empty,
                permission_decision: &allow,
            },
            item_payload: &call_b_payload,
        }),
    ];
    create_turn_with_outputs(
        &pool,
        &seed.driver_claim(),
        NewTurn {
            thinking: None,
            session_id: seed.session_id,
            transcript_id: seed.transcript_id,
            source_directive_id: None,
            turn_index: 0,
            model_route_id: seed.model_route_id,
            context_generation: 1,
            provider_state_before: None,
            provider_state_after: None,
            diagnostics: None,
            provider_disposition: "complete",
            truncation_reason: "none",
            active_context_tokens: 0,
            usage: None,
        },
        &outputs,
    )
    .await
    .expect("ordered turn");

    let durable: Vec<(String, serde_json::Value)> = athena_core_control_service::query_as_checked!(
        "SELECT kind, payload FROM session_transcript_items \
         WHERE transcript_id = $1 ORDER BY seq",
        seed.transcript_id
    )
    .fetch_all(&pool)
    .await
    .expect("ordered items");
    assert_eq!(
        durable
            .iter()
            .map(|(kind, _)| kind.as_str())
            .collect::<Vec<_>>(),
        vec!["tool_call", "assistant_text", "tool_call"]
    );
    assert_eq!(durable[0].1["tool_use_id"], "call-a");
    assert_eq!(durable[1].1["text"], "between calls");
    assert_eq!(durable[2].1["tool_use_id"], "call-b");
}

#[tokio::test]
async fn abandoning_question_siblings_invalidates_provider_continuation() {
    use athena_core_control_service::store::session_turns::{
        complete_call_result, create_turn_with_outputs, list_turn_calls, mark_calls_running,
        next_turn_context, CompleteCallResult, DeferredSessionQuestion, NewProviderReplayOutput,
        NewTurn, NewTurnCall, NewTurnCallOutput, NewTurnOutput,
    };

    let Some(store) = connect_store().await else {
        return;
    };
    let pool = store.pool().clone();
    let seed = seed(&pool).await;
    let directive_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO session_directives (id, transcript_id, kind, status, payload, created_at) \
         VALUES ($1, $2, 'user_message', 'processing', '{}'::jsonb, now())",
        directive_id,
        seed.transcript_id
    )
    .execute(&pool)
    .await
    .expect("source directive");
    let empty = serde_json::json!({});
    let run_list_input = serde_json::json!({"action": "list"});
    let meta = serde_json::json!({"mutation_tier": "read_only", "concurrency": "serial"});
    let allow = PermissionDecision {
        action: PermissionAction::Allow,
        mode: "ask".into(),
        reason: None,
        chain: vec![],
    };
    let question_call_payload = serde_json::json!({
        "type": "tool_use", "tool_use_id": "question", "name": "request_user_input", "input": {}
    });
    let sibling_call_payload = serde_json::json!({
        "type": "tool_use", "tool_use_id": "sibling", "name": "athena_run_get", "input": {"action": "list"}
    });
    let sibling_replay = serde_json::json!({
        "adapter": "openai_chat_completions",
        "provider_payload": {
            "type": "tool_call_extra_content", "tool_call_id": "sibling",
            "extra_content": {"google": {"thought_signature": "sibling-signature"}}
        }
    });
    let question_replay = serde_json::json!({
        "adapter": "openai_chat_completions",
        "provider_payload": {
            "type": "tool_call_extra_content", "tool_call_id": "question",
            "extra_content": {"google": {"thought_signature": "question-signature"}}
        }
    });
    let reasoning_replay = serde_json::json!({
        "adapter": "openai_responses",
        "provider_payload": {"type": "reasoning", "encrypted_content": "reasoning"}
    });
    let outputs = [
        NewTurnOutput::ToolCall(NewTurnCallOutput {
            call: NewTurnCall {
                tool_index: 0,
                tool_use_id: Some("question"),
                tool_name: "request_user_input",
                tool_input: &empty,
                routing_facts: &empty,
                invocation_meta: &meta,
                permission_decision: &allow,
            },
            item_payload: &question_call_payload,
        }),
        NewTurnOutput::ToolCall(NewTurnCallOutput {
            call: NewTurnCall {
                tool_index: 1,
                tool_use_id: Some("sibling"),
                tool_name: "athena_run_get",
                tool_input: &run_list_input,
                routing_facts: &empty,
                invocation_meta: &meta,
                permission_decision: &allow,
            },
            item_payload: &sibling_call_payload,
        }),
        NewTurnOutput::ProviderReplay(NewProviderReplayOutput {
            item_payload: sibling_replay,
        }),
        NewTurnOutput::ProviderReplay(NewProviderReplayOutput {
            item_payload: question_replay,
        }),
        NewTurnOutput::ProviderReplay(NewProviderReplayOutput {
            item_payload: reasoning_replay,
        }),
    ];
    let provider_state = serde_json::json!({
        "previous_response_id": "resp-with-unresolved-sibling",
        "context_generation": 1,
    });
    let turn_id = create_turn_with_outputs(
        &pool,
        &seed.driver_claim(),
        NewTurn {
            thinking: None,
            session_id: seed.session_id,
            transcript_id: seed.transcript_id,
            source_directive_id: Some(directive_id),
            turn_index: 0,
            model_route_id: seed.model_route_id,
            context_generation: 1,
            provider_state_before: None,
            provider_state_after: Some(&provider_state),
            diagnostics: None,
            provider_disposition: "complete",
            truncation_reason: "none",
            active_context_tokens: 0,
            usage: None,
        },
        &outputs,
    )
    .await
    .expect("question turn");
    let calls = list_turn_calls(&pool, turn_id).await.expect("calls");
    let call_ids = calls.iter().map(|call| call.id).collect::<Vec<_>>();
    mark_calls_running(&pool, &seed.driver_claim(), &call_ids)
        .await
        .expect("start calls");
    let result_block = serde_json::json!({
        "type": "tool_result", "tool_use_id": "question", "content": "waiting", "is_error": false
    });
    let item_payload = serde_json::json!({
        "tool_use_id": "question", "name": "request_user_input", "content": "waiting", "is_error": false
    });
    let question_request_id = format!("question-{}", Uuid::new_v4());
    let question_payload = serde_json::json!({
        "request_id": question_request_id,
        "questions": [{"id": "target", "question": "Which target?", "header": "Target", "options": []}]
    });
    assert!(complete_call_result(
        &pool,
        &seed.driver_claim(),
        CompleteCallResult {
            session_id: seed.session_id,
            transcript_id: seed.transcript_id,
            directive_id,
            turn_id,
            turn_call_id: calls[0].id,
            tool_index: 0,
            state: "succeeded",
            result_block: &result_block,
            item_payload: &item_payload,
            deferred_question: Some(DeferredSessionQuestion {
                request_id: &question_request_id,
                payload: &question_payload,
            }),
        },
    )
    .await
    .expect("park question"));
    assert_eq!(
        next_turn_context(&pool, seed.transcript_id)
            .await
            .expect("fenced context"),
        (1, 2, None)
    );
    let sibling: (String, bool) = athena_core_control_service::query_as_checked!("SELECT call.state, item.visible_to_model \
         FROM session_turn_calls call \
         JOIN session_transcript_items item ON item.turn_call_id = call.id AND item.kind = 'tool_call' \
         WHERE call.id = $1", calls[1].id)
    .fetch_one(&pool)
    .await
    .expect("abandoned sibling");
    assert_eq!(sibling, ("abandoned".to_string(), false));
    let replay_visibility = sqlx::query!(
        "SELECT payload, visible_to_model FROM session_transcript_items \
         WHERE turn_id = $1 AND kind = 'model_provider_replay' ORDER BY seq",
        turn_id,
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(replay_visibility.len(), 3);
    assert!(!replay_visibility[0].visible_to_model);
    assert!(
        replay_visibility[1].visible_to_model,
        "completed call metadata retained"
    );
    assert!(
        replay_visibility[2].visible_to_model,
        "independent reasoning retained"
    );

    // Stop the remaining parked graph. A fresh turn can still replay the
    // completed question and reasoning, but never the abandoned sibling.
    let interrupt_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO session_directives (id, transcript_id, kind, status, payload, created_at) \
         VALUES ($1, $2, 'interrupt', 'processing', '{}'::jsonb, now())",
        interrupt_id,
        seed.transcript_id,
    )
    .execute(&pool)
    .await
    .unwrap();
    athena_core_control_service::store::session_directives::interrupt_transcript(
        &pool,
        &seed.driver_claim(),
        seed.transcript_id,
        interrupt_id,
    )
    .await
    .unwrap();
    let replay_after_stop = sqlx::query!(
        "SELECT payload, visible_to_model FROM session_transcript_items \
         WHERE turn_id = $1 AND kind = 'model_provider_replay' ORDER BY seq",
        turn_id,
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(
        replay_after_stop
            .iter()
            .map(|row| row.visible_to_model)
            .collect::<Vec<_>>(),
        vec![false, true, true]
    );
}

/// A provider response that arrives after its session was archived or its
/// transcript was ended cannot create a turn or append model-visible output.
#[tokio::test]
async fn runtime_turn_output_rejects_archived_sessions_and_ended_transcripts() {
    use athena_core_control_service::store::session_turns::{
        create_turn_with_outputs, NewAssistantTextOutput, NewTurn, NewTurnOutput,
    };

    let Some(store) = connect_store().await else {
        return;
    };
    let pool = store.pool().clone();

    let archived = seed(&pool).await;
    sqlx::query!(
        "UPDATE athena_sessions SET archived_at = now() WHERE id = $1",
        archived.session_id
    )
    .execute(&pool)
    .await
    .expect("archive provider-response session");
    let archived_payload = serde_json::json!({"type": "text", "text": "too late"});
    let archived_outputs = [NewTurnOutput::AssistantText(NewAssistantTextOutput {
        item_payload: &archived_payload,
    })];
    let archived_result = create_turn_with_outputs(
        &pool,
        &archived.driver_claim(),
        NewTurn {
            thinking: None,
            session_id: archived.session_id,
            transcript_id: archived.transcript_id,
            source_directive_id: None,
            turn_index: 0,
            model_route_id: archived.model_route_id,
            context_generation: 1,
            provider_state_before: None,
            provider_state_after: None,
            diagnostics: None,
            provider_disposition: "complete",
            truncation_reason: "none",
            active_context_tokens: 0,
            usage: None,
        },
        &archived_outputs,
    )
    .await;
    assert_session_not_found(archived_result, archived.session_id);

    let archived_children: (i64, i64, i64) = athena_core_control_service::query_as_checked!(
        "SELECT \
             (SELECT count(*) FROM session_turns WHERE transcript_id = $1), \
             (SELECT count(*) FROM session_events WHERE transcript_id = $1), \
             (SELECT count(*) FROM session_transcript_items WHERE transcript_id = $1)",
        archived.transcript_id
    )
    .fetch_one(&pool)
    .await
    .expect("inspect rejected archived provider response");
    assert_eq!(archived_children, (0, 0, 0));

    let ended = seed(&pool).await;
    sqlx::query!(
        "UPDATE session_transcripts SET ended_at = now() WHERE id = $1",
        ended.transcript_id
    )
    .execute(&pool)
    .await
    .expect("end provider-response transcript");
    let ended_payload = serde_json::json!({"type": "text", "text": "also too late"});
    let ended_outputs = [NewTurnOutput::AssistantText(NewAssistantTextOutput {
        item_payload: &ended_payload,
    })];
    let ended_result = create_turn_with_outputs(
        &pool,
        &ended.driver_claim(),
        NewTurn {
            thinking: None,
            session_id: ended.session_id,
            transcript_id: ended.transcript_id,
            source_directive_id: None,
            turn_index: 0,
            model_route_id: ended.model_route_id,
            context_generation: 1,
            provider_state_before: None,
            provider_state_after: None,
            diagnostics: None,
            provider_disposition: "complete",
            truncation_reason: "none",
            active_context_tokens: 0,
            usage: None,
        },
        &ended_outputs,
    )
    .await;
    assert_transcript_not_found(ended_result, ended.transcript_id);

    let ended_children: (i64, i64, i64) = athena_core_control_service::query_as_checked!(
        "SELECT \
             (SELECT count(*) FROM session_turns WHERE transcript_id = $1), \
             (SELECT count(*) FROM session_events WHERE transcript_id = $1), \
             (SELECT count(*) FROM session_transcript_items WHERE transcript_id = $1)",
        ended.transcript_id
    )
    .fetch_one(&pool)
    .await
    .expect("inspect rejected ended provider response");
    assert_eq!(ended_children, (0, 0, 0));
}

/// An already-sampled response commits under its immutable model-route
/// snapshot even when the transcript selection advances before persistence.
#[tokio::test]
async fn runtime_turn_persistence_keeps_the_sampled_model_snapshot() {
    use athena_core_control_service::store::session_turns::{
        create_turn_with_calls, create_turn_with_outputs, persist_compaction_checkpoint,
        NewAssistantTextOutput, NewTurn, NewTurnOutput, PersistCompactionCheckpoint,
    };

    let Some(store) = connect_store().await else {
        return;
    };
    let pool = store.pool().clone();

    for persist_outputs in [false, true] {
        let seed = seed(&pool).await;
        let replacement_route =
            seed_model_route(&pool, seed.team_id, "openai_responses", "gpt-snapshot").await;
        sqlx::query!(
            "UPDATE session_transcripts \
             SET model_route_id = $2, context_generation = 2 WHERE id = $1",
            seed.transcript_id,
            replacement_route.model_route_id,
        )
        .execute(&pool)
        .await
        .expect("change transcript model before late provider response");
        let provider_state = serde_json::json!({
            "previous_response_id": "resp-sampled",
            "context_generation": 1,
        });
        let diagnostics = athena_core_control_service::store::session_turns::NewTurnDiagnostics {
            request_model_key: "sampled-model".into(),
            request_started_at: chrono::DateTime::from_timestamp_millis(1_700_000_000_000).unwrap(),
            system_prefix_sha256: "a".repeat(64),
            tool_schema_sha256: "b".repeat(64),
            tool_count: 4,
            usage_reported: true,
            cache_read_tokens_reported: persist_outputs,
            cache_write_tokens_reported: false,
            provider_request_id: Some("request-sampled".into()),
            provider_response_id: Some("response-sampled".into()),
            response_model_key: None,
        };
        let turn = NewTurn {
            thinking: None,
            session_id: seed.session_id,
            transcript_id: seed.transcript_id,
            source_directive_id: None,
            turn_index: 0,
            model_route_id: seed.model_route_id,
            context_generation: 1,
            provider_state_before: None,
            provider_state_after: Some(&provider_state),
            diagnostics: Some(&diagnostics),
            provider_disposition: "complete",
            truncation_reason: "none",
            active_context_tokens: 0,
            usage: None,
        };
        let result = if persist_outputs {
            let payload = serde_json::json!({"type": "text", "text": "late"});
            create_turn_with_outputs(
                &pool,
                &seed.driver_claim(),
                turn,
                &[NewTurnOutput::AssistantText(NewAssistantTextOutput {
                    item_payload: &payload,
                })],
            )
            .await
        } else {
            create_turn_with_calls(&pool, &seed.driver_claim(), turn, &[]).await
        };
        let turn_id = result.expect("commit response from immutable sample snapshot");
        let persisted: (Uuid, i64, serde_json::Value, Uuid, i64) =
            athena_core_control_service::query_as_checked!(
                "SELECT turn.model_route_id, turn.context_generation, turn.provider_state_after, \
                    transcript.model_route_id, transcript.context_generation \
             FROM session_turns turn \
             JOIN session_transcripts transcript ON transcript.id = turn.transcript_id \
             WHERE turn.id = $1",
                turn_id
            )
            .fetch_one(&pool)
            .await
            .expect("inspect sampled model turn");
        assert_eq!(persisted.0, seed.model_route_id);
        assert_eq!(persisted.1, 1);
        assert_eq!(persisted.2, provider_state);
        assert_eq!(persisted.3, replacement_route.model_route_id);
        assert_eq!(persisted.4, 2);
        let observed = sqlx::query!(
            "SELECT request_model_key, request_started_at, system_prefix_sha256, tool_schema_sha256, \
             tool_count, usage_reported, cache_read_tokens_reported, cache_write_tokens_reported, \
             provider_request_id, provider_response_id, response_model_key \
             FROM session_turn_diagnostics WHERE turn_id = $1",
            turn_id,
        )
        .fetch_one(&pool)
        .await
        .expect("diagnostics commit with either turn writer");
        assert_eq!(observed.request_model_key, diagnostics.request_model_key);
        assert_eq!(observed.request_started_at, diagnostics.request_started_at);
        assert_eq!(
            observed.system_prefix_sha256,
            diagnostics.system_prefix_sha256
        );
        assert_eq!(observed.tool_schema_sha256, diagnostics.tool_schema_sha256);
        assert_eq!(observed.tool_count, 4);
        assert!(observed.usage_reported);
        assert_eq!(observed.cache_read_tokens_reported, persist_outputs);
        assert!(!observed.cache_write_tokens_reported);
        assert_eq!(
            observed.provider_request_id,
            diagnostics.provider_request_id
        );
        assert_eq!(
            observed.provider_response_id,
            diagnostics.provider_response_id
        );
        assert!(observed.response_model_key.is_none());
    }

    let seed = seed(&pool).await;
    let replacement_route =
        seed_model_route(&pool, seed.team_id, "openai_responses", "gpt-snapshot").await;
    sqlx::query!(
        "UPDATE session_transcripts SET model_route_id = $2 WHERE id = $1",
        seed.transcript_id,
        replacement_route.model_route_id,
    )
    .execute(&pool)
    .await
    .expect("change transcript model before late compaction");
    let loaded_skills = serde_json::json!([]);
    let compaction = persist_compaction_checkpoint(
        &pool,
        &seed.driver_claim(),
        PersistCompactionCheckpoint {
            session_id: seed.session_id,
            transcript_id: seed.transcript_id,
            model_route_id: seed.model_route_id,
            directive_id: None,
            summary_text: "late old-model summary",
            loaded_skills: &loaded_skills,
            active_tools: &loaded_skills,
            covers_through_seq: 1,
            source_message_count: 1,
            tail_message_count: 0,
            preserved_recent_message_count: 0,
            strategy: "test",
            usage: None,
        },
    )
    .await;
    assert!(matches!(
        compaction,
        Err(StoreError::TurnModelSnapshotChanged)
    ));
}

#[tokio::test]
async fn agent_config_can_change_while_agent_work_is_pending() {
    use athena_core_control_service::store::session_agent_config::{
        set_public_agent_approval_mode, set_public_agent_model, SetPublicAgentApprovalMode,
        SetPublicAgentModel,
    };

    let Some(store) = connect_store().await else {
        return;
    };
    let pool = store.pool().clone();
    let seed = seed(&pool).await;
    let replacement_route =
        seed_model_route(&pool, seed.team_id, "openai_responses", "gpt-snapshot").await;
    sqlx::query!(
        "INSERT INTO session_directives \
             (id, transcript_id, kind, status, payload, created_at) \
         VALUES ($1, $2, 'user_message', 'pending', '{}'::jsonb, now())",
        Uuid::new_v4(),
        seed.transcript_id,
    )
    .execute(&pool)
    .await
    .expect("seed queued agent work");

    let outcome = set_public_agent_model(
        &pool,
        authorization(),
        SetPublicAgentModel {
            thinking: None,
            principal: SessionApiPrincipal::Human {
                user_id: seed.user_id,
            },
            agent_id: seed.transcript_id,
            model_route_id: Some(replacement_route.model_route_id),
            idempotency_key: request_id("active-agent-model"),
            request_digest: "4".repeat(64),
        },
    )
    .await
    .expect("change model at a sample boundary");
    assert!(!outcome.idempotent_replay);
    let selected: (Uuid, i64) = athena_core_control_service::query_as_checked!(
        "SELECT model_route_id, context_generation FROM session_transcripts WHERE id = $1",
        seed.transcript_id
    )
    .fetch_one(&pool)
    .await
    .expect("inspect selected model");
    assert_eq!(selected, (replacement_route.model_route_id, 2));

    let approval = set_public_agent_approval_mode(
        &pool,
        authorization(),
        SetPublicAgentApprovalMode {
            principal: SessionApiPrincipal::Human {
                user_id: seed.user_id,
            },
            agent_id: seed.transcript_id,
            approval_mode: "ask".to_string(),
            idempotency_key: request_id("active-agent-approval"),
            request_digest: "5".repeat(64),
        },
    )
    .await
    .expect("change approval mode while agent work is pending");
    assert!(!approval.idempotent_replay);
    let updated_mode = sqlx::query_scalar!(
        "SELECT approval_mode FROM session_transcripts WHERE id = $1",
        seed.transcript_id
    )
    .fetch_one(&pool)
    .await
    .expect("inspect updated approval mode");
    assert_eq!(updated_mode, "ask");
    let updated_gen: (Uuid, i64) = athena_core_control_service::query_as_checked!(
        "SELECT model_route_id, context_generation FROM session_transcripts WHERE id = $1",
        seed.transcript_id
    )
    .fetch_one(&pool)
    .await
    .expect("inspect updated context generation");
    assert_eq!(updated_gen, (replacement_route.model_route_id, 3));
}

#[tokio::test]
async fn post_tool_ingress_folds_wakes_exactly_once_in_source_order() {
    use athena_core_control_service::store::session_directives::admit_pending_ingress_after_tool_frontier;

    let Some(store) = connect_store().await else {
        return;
    };
    let pool = store.pool().clone();
    let seed = seed(&pool).await;
    let source_directive_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO session_directives \
             (id, transcript_id, turn_owner_directive_id, kind, status, payload, \
              started_at, created_at) \
         VALUES ($1, $2, $1, 'user_message', 'processing', '{}'::jsonb, now(), now())",
        source_directive_id,
        seed.transcript_id,
    )
    .execute(&pool)
    .await
    .expect("seed active source directive");
    sqlx::query!(
        "UPDATE session_transcripts SET status = 'processing' WHERE id = $1",
        seed.transcript_id,
    )
    .execute(&pool)
    .await
    .expect("mark transcript processing");

    let wake_event_id = Uuid::new_v4();
    let user_event_id = Uuid::new_v4();
    let wake_directive_id = Uuid::new_v4();
    let user_directive_id = Uuid::new_v4();
    let wake_payload = serde_json::json!({"content": "automatic wake"});
    let user_payload = serde_json::json!({"content": "queued user input"});
    sqlx::query!(
        "INSERT INTO session_events \
             (id, transcript_id, seq, kind, payload, created_at) \
         VALUES \
             ($1, $2, 1, 'run_wake', $3, now()), \
             ($4, $2, 2, 'user_message', $5, now())",
        wake_event_id,
        seed.transcript_id,
        &wake_payload,
        user_event_id,
        &user_payload,
    )
    .execute(&pool)
    .await
    .expect("seed queued ingress events");
    let wake_directive_payload = serde_json::json!({
        "_routing": {"cause_event_ids": [wake_event_id.to_string()]}
    });
    let user_directive_payload = serde_json::json!({
        "_routing": {"cause_event_ids": [user_event_id.to_string()]}
    });
    sqlx::query!(
        "INSERT INTO session_directives \
             (id, transcript_id, kind, status, payload, created_at) \
         VALUES \
             ($1, $3, 'system_event', 'pending', $2, now()), \
             ($4, $3, 'user_message', 'pending', $5, now())",
        wake_directive_id,
        &wake_directive_payload,
        seed.transcript_id,
        user_directive_id,
        &user_directive_payload,
    )
    .execute(&pool)
    .await
    .expect("seed queued ingress directives");

    let folded =
        admit_pending_ingress_after_tool_frontier(&pool, &seed.driver_claim(), source_directive_id)
            .await
            .expect("admit user and automatic input together");
    assert_eq!(folded, 2);
    let retry_count =
        admit_pending_ingress_after_tool_frontier(&pool, &seed.driver_claim(), source_directive_id)
            .await
            .expect("idempotent ingress retry");
    assert_eq!(retry_count, 0);

    let directives: Vec<(Uuid, String, Option<Uuid>)> =
        athena_core_control_service::query_as_checked!(
            "SELECT id, status, turn_owner_directive_id FROM session_directives \
             WHERE id = ANY($1) ORDER BY id",
            &[wake_directive_id, user_directive_id]
        )
        .fetch_all(&pool)
        .await
        .expect("inspect folded directives");
    assert!(directives
        .iter()
        .all(|(_, status, owner)| status == "processed" && *owner == Some(source_directive_id)));
    let delivered: Vec<Uuid> = sqlx::query_scalar!(
        "SELECT source_event_id AS \"source_event_id!\" FROM session_transcript_items \
         WHERE transcript_id = $1 AND source_event_id = ANY($2) AND visible_to_model \
         ORDER BY seq",
        seed.transcript_id,
        &[user_event_id, wake_event_id],
    )
    .fetch_all(&pool)
    .await
    .expect("inspect exactly-once deliveries");
    assert_eq!(delivered, vec![wake_event_id, user_event_id]);
}

#[tokio::test]
async fn claimed_system_event_owns_and_completes_its_own_turn() {
    use athena_core_control_service::store::session_directives::{
        claim_directive, complete_directive,
    };

    let Some(store) = connect_store().await else {
        return;
    };
    let pool = store.pool().clone();
    let seed = seed(&pool).await;
    let event_id = Uuid::new_v4();
    let directive_id = Uuid::new_v4();
    let event_payload = serde_json::json!({"content": "turn-owning wake"});
    sqlx::query!(
        "INSERT INTO session_events \
             (id, transcript_id, seq, kind, payload, created_at) \
         VALUES ($1, $2, 1, 'run_wake', $3, now())",
        event_id,
        seed.transcript_id,
        &event_payload,
    )
    .execute(&pool)
    .await
    .expect("seed system event");
    let directive_payload = serde_json::json!({
        "_routing": {"cause_event_ids": [event_id.to_string()]}
    });
    sqlx::query!(
        "INSERT INTO session_directives \
             (id, transcript_id, kind, status, payload, created_at) \
         VALUES ($1, $2, 'system_event', 'pending', $3, now())",
        directive_id,
        seed.transcript_id,
        &directive_payload,
    )
    .execute(&pool)
    .await
    .expect("seed system directive");

    assert!(claim_directive(&pool, &seed.driver_claim(), directive_id)
        .await
        .expect("claim system event"));
    complete_directive(&pool, &seed.driver_claim(), directive_id, "completed")
        .await
        .expect("complete turn-owning system event");

    let state: (String, Option<Uuid>, i64) = athena_core_control_service::query_as_checked!(
        "SELECT directive.status, directive.turn_owner_directive_id, \
                (SELECT count(*) FROM session_transcript_items item \
                 WHERE item.transcript_id = directive.transcript_id \
                   AND item.source_event_id = $2 AND item.visible_to_model) \
         FROM session_directives directive WHERE directive.id = $1",
        directive_id,
        event_id,
    )
    .fetch_one(&pool)
    .await
    .expect("inspect turn-owning system event");
    assert_eq!(state, ("completed".to_string(), Some(directive_id), 1));
}

/// A stale tool result cannot append output or create a deferred question once
/// archival or transcript closure has won the lifecycle race.
#[tokio::test]
async fn runtime_call_completion_rejects_archived_sessions_and_ended_transcripts() {
    use athena_core_control_service::store::session_turns::{
        complete_call_result, CompleteCallResult, DeferredSessionQuestion,
    };

    let Some(store) = connect_store().await else {
        return;
    };
    let pool = store.pool().clone();

    let archived = seed(&pool).await;
    let archived_call = seed_running_turn_call(&pool, &archived).await;
    sqlx::query!(
        "UPDATE athena_sessions SET archived_at = now() WHERE id = $1",
        archived.session_id
    )
    .execute(&pool)
    .await
    .expect("archive tool-result session");
    let archived_result_block = serde_json::json!({"type": "tool_result", "content": "late"});
    let archived_item_payload = serde_json::json!({"content": "late"});
    let archived_question_payload = serde_json::json!({"questions": []});
    let archived_result = complete_call_result(
        &pool,
        &archived.driver_claim(),
        CompleteCallResult {
            session_id: archived.session_id,
            transcript_id: archived.transcript_id,
            directive_id: archived_call.directive_id,
            turn_id: archived_call.turn_id,
            turn_call_id: archived_call.call_id,
            tool_index: 0,
            state: "succeeded",
            result_block: &archived_result_block,
            item_payload: &archived_item_payload,
            deferred_question: Some(DeferredSessionQuestion {
                request_id: "archived-runtime-question",
                payload: &archived_question_payload,
            }),
        },
    )
    .await;
    assert_session_not_found(archived_result, archived.session_id);

    let archived_state: (String, bool, bool, i64, i64, i64) =
        athena_core_control_service::query_as_checked!(
            "SELECT call.state, call.result_block IS NULL, call.completed_at IS NULL, \
                (SELECT count(*) FROM session_events WHERE transcript_id = $2), \
                (SELECT count(*) FROM session_transcript_items WHERE transcript_id = $2), \
                (SELECT count(*) FROM session_pending_requests WHERE turn_call_id = $1) \
         FROM session_turn_calls call WHERE call.id = $1",
            archived_call.call_id,
            archived.transcript_id
        )
        .fetch_one(&pool)
        .await
        .expect("inspect rejected archived tool result");
    assert_eq!(archived_state, ("running".to_string(), true, true, 0, 0, 0));

    let ended = seed(&pool).await;
    let ended_call = seed_running_turn_call(&pool, &ended).await;
    sqlx::query!(
        "UPDATE session_transcripts SET ended_at = now() WHERE id = $1",
        ended.transcript_id
    )
    .execute(&pool)
    .await
    .expect("end tool-result transcript");
    let ended_result_block = serde_json::json!({"type": "tool_result", "content": "late"});
    let ended_item_payload = serde_json::json!({"content": "late"});
    let ended_question_payload = serde_json::json!({"questions": []});
    let ended_result = complete_call_result(
        &pool,
        &ended.driver_claim(),
        CompleteCallResult {
            session_id: ended.session_id,
            transcript_id: ended.transcript_id,
            directive_id: ended_call.directive_id,
            turn_id: ended_call.turn_id,
            turn_call_id: ended_call.call_id,
            tool_index: 0,
            state: "succeeded",
            result_block: &ended_result_block,
            item_payload: &ended_item_payload,
            deferred_question: Some(DeferredSessionQuestion {
                request_id: "ended-runtime-question",
                payload: &ended_question_payload,
            }),
        },
    )
    .await;
    assert_transcript_not_found(ended_result, ended.transcript_id);

    let ended_state: (String, bool, bool, String, bool, i64, i64, i64) =
        athena_core_control_service::query_as_checked!(
            "SELECT call.state, call.result_block IS NULL, call.completed_at IS NULL, \
                transcript.status, transcript.ended_at IS NOT NULL, \
                (SELECT count(*) FROM session_events WHERE transcript_id = $2), \
                (SELECT count(*) FROM session_transcript_items WHERE transcript_id = $2), \
                (SELECT count(*) FROM session_pending_requests WHERE turn_call_id = $1) \
         FROM session_turn_calls call \
         JOIN session_turns turn ON turn.id = call.turn_id \
         JOIN session_transcripts transcript ON transcript.id = turn.transcript_id \
         WHERE call.id = $1",
            ended_call.call_id,
            ended.transcript_id
        )
        .fetch_one(&pool)
        .await
        .expect("inspect rejected ended tool result");
    assert_eq!(
        ended_state,
        (
            "running".to_string(),
            true,
            true,
            "idle".to_string(),
            true,
            0,
            0,
            0,
        )
    );
}

/// If archival owns the session row first, provider output waits, rechecks the
/// active predicate, and exits without any partial durable checkpoint.
#[tokio::test]
async fn runtime_turn_output_rechecks_after_waiting_for_archive() {
    use athena_core_control_service::store::session_turns::{
        create_turn_with_outputs, NewAssistantTextOutput, NewTurn, NewTurnOutput,
    };

    let Some(store) = connect_store().await else {
        return;
    };
    let observer = store.pool().clone();
    let seed = seed(&observer).await;
    let blocker_pool = connect_named_pool(&format!(
        "athena-runtime-archive-blocker-{}",
        Uuid::new_v4().simple()
    ))
    .await;
    let mut archive_tx = blocker_pool
        .begin()
        .await
        .expect("begin runtime archive transaction");
    sqlx::query_scalar!(
        "SELECT id FROM athena_sessions WHERE id = $1 FOR UPDATE",
        seed.session_id
    )
    .fetch_one(&mut *archive_tx)
    .await
    .expect("lock runtime session for archive");

    let runtime_application = format!("athena-runtime-turn-{}", Uuid::new_v4().simple());
    let runtime_pool = connect_named_pool(&runtime_application).await;
    let driver_claim = seed.driver_claim();
    let runtime_write = tokio::spawn(async move {
        let payload = serde_json::json!({"type": "text", "text": "late provider output"});
        let outputs = [NewTurnOutput::AssistantText(NewAssistantTextOutput {
            item_payload: &payload,
        })];
        create_turn_with_outputs(
            &runtime_pool,
            &driver_claim,
            NewTurn {
                thinking: None,
                session_id: seed.session_id,
                transcript_id: seed.transcript_id,
                source_directive_id: None,
                turn_index: 0,
                model_route_id: seed.model_route_id,
                context_generation: 1,
                provider_state_before: None,
                provider_state_after: None,
                diagnostics: None,
                provider_disposition: "complete",
                truncation_reason: "none",
                active_context_tokens: 0,
                usage: None,
            },
            &outputs,
        )
        .await
    });
    wait_for_database_lock(&observer, &runtime_application).await;

    sqlx::query!(
        "UPDATE athena_sessions SET archived_at = now() WHERE id = $1",
        seed.session_id
    )
    .execute(&mut *archive_tx)
    .await
    .expect("archive runtime session while locked");
    archive_tx.commit().await.expect("commit runtime archive");

    let result = timeout(Duration::from_secs(5), runtime_write)
        .await
        .expect("runtime output completed after archive")
        .expect("runtime output task joined");
    assert_session_not_found(result, seed.session_id);
    let child_rows: (i64, i64, i64) = athena_core_control_service::query_as_checked!(
        "SELECT \
             (SELECT count(*) FROM session_turns WHERE transcript_id = $1), \
             (SELECT count(*) FROM session_events WHERE transcript_id = $1), \
             (SELECT count(*) FROM session_transcript_items WHERE transcript_id = $1)",
        seed.transcript_id
    )
    .fetch_one(&observer)
    .await
    .expect("inspect runtime children after archive wins");
    assert_eq!(child_rows, (0, 0, 0));
}

/// Runtime checkpoints must revalidate every denormalized parent UUID. The
/// schema intentionally keeps simple foreign keys, so store admission owns the
/// stronger session/transcript/turn/directive/call relationship.
#[tokio::test]
async fn runtime_turn_primitives_reject_cross_transcript_parentage() {
    use athena_core_control_service::store::session_directives::append_system_notice;
    use athena_core_control_service::store::session_turns::{
        complete_call_result, create_turn_with_calls, persist_compaction_checkpoint,
        CompleteCallResult, NewTurn, PersistCompactionCheckpoint,
    };

    let Some(store) = connect_store().await else {
        return;
    };
    let pool = store.pool().clone();
    let left = seed(&pool).await;
    let right = seed(&pool).await;
    let left_runtime = seed_running_turn_call(&pool, &left).await;
    let right_runtime = seed_running_turn_call(&pool, &right).await;

    let cross_directive_turn = create_turn_with_calls(
        &pool,
        &left.driver_claim(),
        NewTurn {
            thinking: None,
            session_id: left.session_id,
            transcript_id: left.transcript_id,
            source_directive_id: Some(right_runtime.directive_id),
            turn_index: 1,
            model_route_id: left.model_route_id,
            context_generation: 1,
            provider_state_before: None,
            provider_state_after: None,
            diagnostics: None,
            provider_disposition: "complete",
            truncation_reason: "none",
            active_context_tokens: 0,
            usage: None,
        },
        &[],
    )
    .await;
    assert!(matches!(
        cross_directive_turn,
        Err(StoreError::NotFound {
            entity: "SessionDirective",
            id,
        }) if id == right_runtime.directive_id
    ));
    let cross_directive_notice = append_system_notice(
        &pool,
        left.transcript_id,
        Some(right_runtime.directive_id),
        "must not attach to the wrong directive",
    )
    .await;
    assert!(matches!(
        cross_directive_notice,
        Err(StoreError::NotFound {
            entity: "SessionDirective",
            id,
        }) if id == right_runtime.directive_id
    ));

    let payload = serde_json::json!({"content": "parentage seed"});
    let result_block = serde_json::json!({"type": "tool_result", "content": "wrong parent"});
    let cross_directive_completion = complete_call_result(
        &pool,
        &left.driver_claim(),
        CompleteCallResult {
            session_id: left.session_id,
            transcript_id: left.transcript_id,
            directive_id: right_runtime.directive_id,
            turn_id: left_runtime.turn_id,
            turn_call_id: left_runtime.call_id,
            tool_index: 0,
            state: "failed",
            result_block: &result_block,
            item_payload: &payload,
            deferred_question: None,
        },
    )
    .await;
    assert!(matches!(
        cross_directive_completion,
        Err(StoreError::Validation(_))
    ));

    let loaded_skills = serde_json::json!([]);
    let cross_directive_compaction = persist_compaction_checkpoint(
        &pool,
        &left.driver_claim(),
        PersistCompactionCheckpoint {
            session_id: left.session_id,
            transcript_id: left.transcript_id,
            model_route_id: left.model_route_id,
            directive_id: Some(right_runtime.directive_id),
            summary_text: "wrong directive",
            loaded_skills: &loaded_skills,
            active_tools: &loaded_skills,
            covers_through_seq: 1,
            source_message_count: 1,
            tail_message_count: 0,
            preserved_recent_message_count: 0,
            strategy: "test",
            usage: None,
        },
    )
    .await;
    assert!(matches!(
        cross_directive_compaction,
        Err(StoreError::NotFound {
            entity: "SessionDirective",
            id,
        }) if id == right_runtime.directive_id
    ));
}

/// Context assembly is admitted against the exact active session/open
/// transcript pair. It never returns an empty/default session projection for a
/// mismatched, archived, or ended parent.
#[tokio::test]
async fn turn_context_inputs_require_an_active_matching_parent_chain() {
    use athena_core_control_service::store::session_turns::turn_context_inputs;

    let Some(store) = connect_store().await else {
        return;
    };
    let pool = store.pool().clone();
    let left = seed(&pool).await;
    let right = seed(&pool).await;
    assert_transcript_not_found(
        turn_context_inputs(&pool, left.session_id, right.transcript_id).await,
        right.transcript_id,
    );

    let archived = seed(&pool).await;
    sqlx::query!(
        "UPDATE athena_sessions SET archived_at = now() WHERE id = $1",
        archived.session_id
    )
    .execute(&pool)
    .await
    .expect("archive context session");
    assert_session_not_found(
        turn_context_inputs(&pool, archived.session_id, archived.transcript_id).await,
        archived.session_id,
    );

    let ended = seed(&pool).await;
    sqlx::query!(
        "UPDATE session_transcripts SET ended_at = now() WHERE id = $1",
        ended.transcript_id
    )
    .execute(&pool)
    .await
    .expect("end context transcript");
    assert_transcript_not_found(
        turn_context_inputs(&pool, ended.session_id, ended.transcript_id).await,
        ended.transcript_id,
    );
}

/// A repeatable-read context snapshot can wait behind usage metering or
/// another session writer. If that writer commits a new session-row version,
/// PostgreSQL aborts the waiting snapshot with SQLSTATE 40001. Context
/// assembly must restart the whole transaction rather than failing the turn.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn turn_context_inputs_retry_after_concurrent_session_update() {
    use athena_core_control_service::store::session_turns::turn_context_inputs;

    let Some(store) = connect_store().await else {
        return;
    };
    let observer = store.pool().clone();
    let seed = seed(&observer).await;
    let session_id = seed.session_id;
    let transcript_id = seed.transcript_id;

    let blocker_pool = connect_named_pool(&format!(
        "athena-context-session-writer-{}",
        Uuid::new_v4().simple()
    ))
    .await;
    let mut blocker = blocker_pool.begin().await.expect("begin session writer");
    sqlx::query_scalar!(
        "SELECT id FROM athena_sessions WHERE id = $1 FOR UPDATE",
        session_id
    )
    .fetch_one(&mut *blocker)
    .await
    .expect("lock session before context snapshot");

    let context_application = format!("athena-context-retry-{}", Uuid::new_v4().simple());
    let context_pool = connect_named_pool(&context_application).await;
    let context_read =
        tokio::spawn(
            async move { turn_context_inputs(&context_pool, session_id, transcript_id).await },
        );
    wait_for_database_lock(&observer, &context_application).await;

    sqlx::query!(
        "UPDATE athena_sessions SET input_tokens = input_tokens + 1 WHERE id = $1",
        session_id
    )
    .execute(&mut *blocker)
    .await
    .expect("write a newer session-row version");
    blocker
        .commit()
        .await
        .expect("commit concurrent session writer");

    let inputs = timeout(Duration::from_secs(5), context_read)
        .await
        .expect("retried context read completed")
        .expect("context task joined")
        .expect("context projection succeeded after serialization retry");
    assert_eq!(inputs.model_route_id, seed.model_route_id);
    assert_eq!(inputs.context_generation, 1);
}

/// Context assembly keeps the lifecycle lock until every projection read has
/// completed. A model-route change waits and the returned route therefore
/// belongs to one database snapshot rather than a mixture of old continuation
/// rows and new session facts.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn turn_context_inputs_hold_the_transcript_model_snapshot_through_projection() {
    use athena_core_control_service::store::{
        session_lifecycle::lock_active_session, session_turns::turn_context_inputs,
    };

    let Some(store) = connect_store().await else {
        return;
    };
    let observer = store.pool().clone();
    let seed = seed(&observer).await;
    let session_id = seed.session_id;
    let transcript_id = seed.transcript_id;
    let attachment_id = seed.attachment_id;
    sqlx::query!(
        "UPDATE users SET display_name = 'Test User' WHERE id = $1",
        seed.user_id
    )
    .execute(&observer)
    .await
    .expect("name current Agent actor");
    let replacement_route = seed_model_route(
        &observer,
        seed.team_id,
        "openai_responses",
        "gpt-after-context",
    )
    .await;
    let replacement_model_route_id = replacement_route.model_route_id;
    let peer_user_id = Uuid::new_v4();
    let peer_attachment_id = Uuid::new_v4();
    test_support::seed_user_with_personal_team(
        &observer,
        peer_user_id,
        format!("turn-context-peer-{peer_user_id}@example.test"),
    )
    .await;
    sqlx::query!(
        "INSERT INTO team_members (id, team_id, user_id, role) \
         VALUES ($1, $2, $3, 'member')",
        Uuid::new_v4(),
        seed.team_id,
        peer_user_id
    )
    .execute(&observer)
    .await
    .expect("seed context peer team membership");
    sqlx::query!(
        "INSERT INTO lab_members (id, lab_id, user_id, role) \
         VALUES ($1, $2, $3, 'editor')",
        Uuid::new_v4(),
        seed.lab_id,
        peer_user_id
    )
    .execute(&observer)
    .await
    .expect("seed context peer lab membership");
    sqlx::query!(
        "INSERT INTO session_attachments \
             (id, session_id, user_id, workspace_id, position, seed_branch_name, \
              selected_authoring_context_id, preferred_compute_endpoint_id) \
         VALUES ($1, $2, $3, $4, 0, 'main', $5, $6)",
        peer_attachment_id,
        seed.session_id,
        peer_user_id,
        seed.workspace_id,
        seed.authoring_context_id,
        seed.compute_endpoint_id
    )
    .execute(&observer)
    .await
    .expect("seed peer-private attachment");

    let blocker_pool = connect_named_pool(&format!(
        "athena-context-table-blocker-{}",
        Uuid::new_v4().simple()
    ))
    .await;
    let mut blocker = blocker_pool.begin().await.expect("begin context blocker");
    sqlx::query!("LOCK TABLE session_transcript_items IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *blocker)
        .await
        .expect("block context projection table");

    let context_application = format!("athena-context-snapshot-{}", Uuid::new_v4().simple());
    let context_pool = connect_named_pool(&context_application).await;
    let context_read =
        tokio::spawn(
            async move { turn_context_inputs(&context_pool, session_id, transcript_id).await },
        );
    wait_for_database_lock(&observer, &context_application).await;

    let model_application = format!("athena-context-model-{}", Uuid::new_v4().simple());
    let model_pool = connect_named_pool(&model_application).await;
    let model_change = tokio::spawn(async move {
        let mut tx = model_pool.begin().await?;
        lock_active_session(&mut tx, session_id).await?;
        sqlx::query!(
            "UPDATE session_transcripts SET model_route_id = $2 WHERE id = $1",
            transcript_id,
            replacement_model_route_id,
        )
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok::<_, StoreError>(())
    });
    wait_for_database_lock(&observer, &model_application).await;

    blocker.commit().await.expect("release context projection");
    let inputs = timeout(Duration::from_secs(5), context_read)
        .await
        .expect("context read completed")
        .expect("context task joined")
        .expect("context projection succeeded");
    assert_eq!(inputs.model_route_id, seed.model_route_id);
    assert_eq!(inputs.actor.user_id, seed.user_id);
    assert_eq!(inputs.actor.display_name.as_deref(), Some("Test User"));
    assert_eq!(inputs.attachment_payloads.len(), 1);
    let attachment_payload = &inputs.attachment_payloads[0];
    assert_eq!(
        attachment_payload["attachment_id"],
        attachment_id.to_string()
    );
    assert_ne!(
        attachment_payload["attachment_id"],
        peer_attachment_id.to_string()
    );
    assert_eq!(inputs.attachment_pins.len(), 1);
    let attachment_pin = &inputs.attachment_pins[0];
    assert_eq!(attachment_pin.attachment_id, attachment_id);
    assert_ne!(attachment_pin.attachment_id, peer_attachment_id);
    assert_eq!(attachment_pin.selection_version, 1);
    assert_eq!(
        attachment_pin.authoring_context_id,
        seed.authoring_context_id
    );
    assert_eq!(attachment_pin.branch_name, "main");
    timeout(Duration::from_secs(5), model_change)
        .await
        .expect("model change completed")
        .expect("model task joined")
        .expect("model change succeeded");

    let current: Uuid = sqlx::query_scalar!(
        "SELECT model_route_id FROM session_transcripts WHERE id = $1",
        transcript_id
    )
    .fetch_one(&observer)
    .await
    .expect("inspect changed model");
    assert_eq!(current, replacement_route.model_route_id);
}

/// Crash recovery obeys the same session-first lock as archival. If archival
/// owns that lock, a stale read-only call cannot be moved running -> ready
/// after the session becomes historical.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn read_only_call_requeue_rechecks_after_waiting_for_archive() {
    use athena_core_control_service::store::session_turns::requeue_interrupted_read_only_call;

    let Some(store) = connect_store().await else {
        return;
    };
    let observer = store.pool().clone();
    let seed = seed(&observer).await;
    let runtime = seed_running_turn_call(&observer, &seed).await;
    sqlx::query!(
        "UPDATE session_turn_calls \
         SET invocation_meta = '{\"read_only\":true,\"mutation_tier\":\"read_only\"}'::jsonb \
         WHERE id = $1",
        runtime.call_id
    )
    .execute(&observer)
    .await
    .expect("mark recovery call read-only");

    let mut archive_tx = observer.begin().await.expect("begin recovery archive");
    sqlx::query_scalar!(
        "SELECT id FROM athena_sessions WHERE id = $1 FOR UPDATE",
        seed.session_id
    )
    .fetch_one(&mut *archive_tx)
    .await
    .expect("lock recovery session for archive");

    let application_name = format!("athena-recovery-requeue-{}", Uuid::new_v4().simple());
    let recovery_pool = connect_named_pool(&application_name).await;
    let driver_claim = seed.driver_claim();
    let recovery = tokio::spawn(async move {
        requeue_interrupted_read_only_call(
            &recovery_pool,
            &driver_claim,
            seed.session_id,
            seed.transcript_id,
            runtime.turn_id,
            runtime.call_id,
        )
        .await
    });
    wait_for_database_lock(&observer, &application_name).await;
    sqlx::query!(
        "UPDATE athena_sessions SET archived_at = now() WHERE id = $1",
        seed.session_id
    )
    .execute(&mut *archive_tx)
    .await
    .expect("archive recovery session");
    archive_tx.commit().await.expect("commit recovery archive");

    let result = timeout(Duration::from_secs(5), recovery)
        .await
        .expect("recovery requeue completed")
        .expect("recovery task joined");
    assert_session_not_found(result, seed.session_id);
    let state: String = sqlx::query_scalar!(
        "SELECT state FROM session_turn_calls WHERE id = $1",
        runtime.call_id
    )
    .fetch_one(&observer)
    .await
    .expect("inspect rejected recovery requeue");
    assert_eq!(state, "running");
}

/// Every lower-level turn mutation uses the same lifecycle admission as the
/// production provider/tool checkpoints. Test-only helpers cannot bypass the
/// archive boundary either.
#[tokio::test]
async fn runtime_turn_primitives_reject_archived_sessions() {
    use athena_core_control_service::store::session_turns::{
        create_turn_with_calls, mark_calls_running, persist_compaction_checkpoint, set_turn_phase,
        NewTurn, PersistCompactionCheckpoint,
    };

    let Some(store) = connect_store().await else {
        return;
    };
    let pool = store.pool().clone();
    let seed = seed(&pool).await;
    let fixture = seed_running_turn_call(&pool, &seed).await;
    sqlx::query!(
        "UPDATE session_turn_calls SET state = 'planned' WHERE id = $1",
        fixture.call_id
    )
    .execute(&pool)
    .await
    .expect("make runtime call planned");
    sqlx::query!(
        "UPDATE athena_sessions SET archived_at = now() WHERE id = $1",
        seed.session_id
    )
    .execute(&pool)
    .await
    .expect("archive turn primitive session");

    let create_result = create_turn_with_calls(
        &pool,
        &seed.driver_claim(),
        NewTurn {
            thinking: None,
            session_id: seed.session_id,
            transcript_id: seed.transcript_id,
            source_directive_id: None,
            turn_index: 1,
            model_route_id: seed.model_route_id,
            context_generation: 1,
            provider_state_before: None,
            provider_state_after: None,
            diagnostics: None,
            provider_disposition: "complete",
            truncation_reason: "none",
            active_context_tokens: 0,
            usage: None,
        },
        &[],
    )
    .await;
    assert_session_not_found(create_result, seed.session_id);

    let running_result = mark_calls_running(&pool, &seed.driver_claim(), &[fixture.call_id]).await;
    assert_session_not_found(running_result, seed.session_id);

    let loaded_skills = serde_json::json!([]);
    let compaction_result = persist_compaction_checkpoint(
        &pool,
        &seed.driver_claim(),
        PersistCompactionCheckpoint {
            session_id: seed.session_id,
            transcript_id: seed.transcript_id,
            model_route_id: seed.model_route_id,
            directive_id: Some(fixture.directive_id),
            summary_text: "must not persist",
            loaded_skills: &loaded_skills,
            active_tools: &loaded_skills,
            covers_through_seq: 1,
            source_message_count: 1,
            tail_message_count: 0,
            preserved_recent_message_count: 0,
            strategy: "test",
            usage: None,
        },
    )
    .await;
    assert_session_not_found(compaction_result, seed.session_id);

    let phase_result = set_turn_phase(
        &pool,
        &seed.driver_claim(),
        fixture.turn_id,
        "complete",
        true,
    )
    .await;
    assert_session_not_found(phase_result, seed.session_id);

    let durable_state: (i64, i64, i64, String, String, bool) =
        athena_core_control_service::query_as_checked!(
            "SELECT \
             (SELECT count(*) FROM session_turns WHERE transcript_id = $1), \
             (SELECT count(*) FROM session_events WHERE transcript_id = $1), \
             (SELECT count(*) FROM session_transcript_items WHERE transcript_id = $1), \
             turn.phase, call.state, turn.completed_at IS NULL \
         FROM session_turns turn \
         JOIN session_turn_calls call ON call.turn_id = turn.id \
         WHERE turn.id = $2 AND call.id = $3",
            seed.transcript_id,
            fixture.turn_id,
            fixture.call_id
        )
        .fetch_one(&pool)
        .await
        .expect("inspect archived turn primitives");
    assert_eq!(
        durable_state,
        (
            1,
            0,
            0,
            "scheduling".to_string(),
            "planned".to_string(),
            true,
        )
    );
}

#[tokio::test]
async fn unstarted_recovery_never_mutates_a_source_while_stop_is_pending_or_processing() {
    use athena_core_control_service::store::session_directives::recover_unstarted_processing;

    let Some(store) = connect_store().await else {
        return;
    };
    let pool = store.pool().clone();
    for interrupt_status in ["pending", "processing"] {
        let seed = seed(&pool).await;
        let source_id = Uuid::new_v4();
        let interrupt_id = Uuid::new_v4();
        sqlx::query!(
            "INSERT INTO session_directives \
                 (id, transcript_id, kind, status, payload, started_at, created_at) \
             VALUES \
                 ($1, $4, 'user_message', 'processing', '{}'::jsonb, now(), \
                  now() - interval '1 second'), \
                 ($2, $4, 'interrupt', $3, '{}'::jsonb, \
                  CASE WHEN $3::varchar = 'processing' THEN now() ELSE NULL END, now())",
            source_id,
            interrupt_id,
            interrupt_status,
            seed.transcript_id
        )
        .execute(&pool)
        .await
        .expect("seed Stop recovery boundary");
        sqlx::query!(
            "UPDATE session_transcripts \
             SET status = 'processing', pending_directive_count = 0 WHERE id = $1",
            seed.transcript_id
        )
        .execute(&pool)
        .await
        .expect("seed processing transcript");

        let error = recover_unstarted_processing(&pool, &seed.driver_claim(), seed.transcript_id)
            .await
            .expect_err("committed Stop must fence unstarted recovery");
        assert!(matches!(error, StoreError::InterruptPending));

        let (source_status, source_still_started, durable_interrupt_status, transcript_status): (
            String,
            bool,
            String,
            String,
        ) = athena_core_control_service::query_as_checked!("SELECT source.status, source.started_at IS NOT NULL, interrupt.status, transcript.status \
             FROM session_directives source, session_directives interrupt, \
                  session_transcripts transcript \
             WHERE source.id = $1 AND interrupt.id = $2 AND transcript.id = $3", source_id, interrupt_id, seed.transcript_id)
        .fetch_one(&pool)
        .await
        .expect("inspect fenced unstarted recovery");
        assert_eq!(source_status, "processing");
        assert!(source_still_started);
        assert_eq!(durable_interrupt_status, interrupt_status);
        assert_eq!(transcript_status, "processing");
    }
}

#[tokio::test]
async fn unstarted_recovery_rejects_a_stale_transcript_claim_without_mutation() {
    use athena_core_control_service::store::session_directives::recover_unstarted_processing;

    let Some(store) = connect_store().await else {
        return;
    };
    let pool = store.pool().clone();
    let seed = seed(&pool).await;
    let source_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO session_directives \
             (id, transcript_id, kind, status, payload, started_at, created_at) \
         VALUES ($1, $2, 'user_message', 'processing', '{}'::jsonb, now(), now())",
        source_id,
        seed.transcript_id
    )
    .execute(&pool)
    .await
    .expect("seed stale-claim recovery source");
    sqlx::query!(
        "UPDATE session_transcripts SET status = 'processing' WHERE id = $1",
        seed.transcript_id
    )
    .execute(&pool)
    .await
    .expect("seed stale-claim transcript");
    let mut stale_claim = seed.driver_claim();
    stale_claim.claim_token = Uuid::new_v4();

    let error = recover_unstarted_processing(&pool, &stale_claim, seed.transcript_id)
        .await
        .expect_err("stale owner must not recover directives");
    assert!(matches!(error, StoreError::TranscriptRuntimeClaimLost));
    let (status, still_started): (String, bool) = athena_core_control_service::query_as_checked!(
        "SELECT status, started_at IS NOT NULL FROM session_directives WHERE id = $1",
        source_id
    )
    .fetch_one(&pool)
    .await
    .expect("inspect stale-claim recovery source");
    assert_eq!(status, "processing");
    assert!(still_started);
}

#[tokio::test]
async fn unstarted_recovery_returns_the_directives_that_need_stream_resets() {
    use athena_core_control_service::store::session_directives::recover_unstarted_processing;

    let Some(store) = connect_store().await else {
        return;
    };
    let pool = store.pool().clone();
    let seed = seed(&pool).await;
    let directive_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO session_directives \
             (id, transcript_id, kind, status, payload, started_at, created_at) \
         VALUES ($1, $2, 'user_message', 'processing', '{}'::jsonb, now(), now())",
        directive_id,
        seed.transcript_id
    )
    .execute(&pool)
    .await
    .expect("seed unstarted directive");
    sqlx::query!(
        "UPDATE session_transcripts SET status = 'processing' WHERE id = $1",
        seed.transcript_id
    )
    .execute(&pool)
    .await
    .expect("seed processing transcript");

    let requeued = recover_unstarted_processing(&pool, &seed.driver_claim(), seed.transcript_id)
        .await
        .expect("recover unstarted directive");

    assert_eq!(requeued, vec![directive_id]);
    let status: String = sqlx::query_scalar!(
        "SELECT status FROM session_directives WHERE id = $1",
        directive_id
    )
    .fetch_one(&pool)
    .await
    .expect("inspect recovered directive");
    assert_eq!(status, "pending");
}

/// Driver recovery and terminalization helpers must not mutate directives,
/// transcript state, or append notices after archival has committed.
#[tokio::test]
async fn runtime_directive_primitives_reject_archived_sessions() {
    use athena_core_control_service::store::session_directives::{
        append_system_notice, claim_directive, complete_directive, interrupt_transcript,
        pending_directive_candidates, recover_unstarted_processing, requeue_processing,
        terminalize_with_notice,
    };

    let Some(store) = connect_store().await else {
        return;
    };
    let pool = store.pool().clone();
    let seed = seed(&pool).await;
    let fixture = seed_running_turn_call(&pool, &seed).await;
    let interrupt_id = Uuid::new_v4();
    let active_id = Uuid::new_v4();
    let pending_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO session_directives \
             (id, transcript_id, kind, status, payload, created_at) \
         VALUES \
             ($1, $4, 'interrupt', 'processing', '{}'::jsonb, now()), \
             ($2, $4, 'system_event', 'processing', '{}'::jsonb, now()), \
             ($3, $4, 'user_message', 'pending', '{}'::jsonb, now())",
        interrupt_id,
        active_id,
        pending_id,
        seed.transcript_id
    )
    .execute(&pool)
    .await
    .expect("seed directive primitive rows");
    sqlx::query!(
        "UPDATE session_transcripts \
         SET status = 'processing', pending_directive_count = 1 \
         WHERE id = $1",
        seed.transcript_id
    )
    .execute(&pool)
    .await
    .expect("seed directive transcript state");
    sqlx::query!(
        "UPDATE athena_sessions SET archived_at = now() WHERE id = $1",
        seed.session_id
    )
    .execute(&pool)
    .await
    .expect("archive directive primitive session");

    let claimed = claim_directive(&pool, &seed.driver_claim(), pending_id)
        .await
        .expect("archived claim resolves as a lost claim");
    assert!(!claimed);
    assert!(
        pending_directive_candidates(&pool, seed.transcript_id)
            .await
            .expect("archived pending read")
            .is_empty(),
        "driver admission must not discover archived work"
    );
    assert_session_not_found(
        complete_directive(
            &pool,
            &seed.driver_claim(),
            fixture.directive_id,
            "completed",
        )
        .await,
        seed.session_id,
    );
    assert_session_not_found(
        append_system_notice(&pool, seed.transcript_id, None, "must not append").await,
        seed.session_id,
    );
    assert_session_not_found(
        terminalize_with_notice(
            &pool,
            &seed.driver_claim(),
            fixture.directive_id,
            "failed",
            "error",
            athena_core_control_service::store::session_directives::DirectiveNotice::Message(
                "must not terminalize",
            ),
        )
        .await,
        seed.session_id,
    );
    assert_session_not_found(
        interrupt_transcript(
            &pool,
            &seed.driver_claim(),
            seed.transcript_id,
            interrupt_id,
        )
        .await,
        seed.session_id,
    );
    assert_session_not_found(
        requeue_processing(&pool, seed.transcript_id).await,
        seed.session_id,
    );
    assert_session_not_found(
        recover_unstarted_processing(&pool, &seed.driver_claim(), seed.transcript_id).await,
        seed.session_id,
    );
    let statuses: Vec<(Uuid, String)> = athena_core_control_service::query_as_checked!(
        "SELECT id, status FROM session_directives \
         WHERE id = ANY($1) ORDER BY id",
        &[fixture.directive_id, interrupt_id, active_id, pending_id]
    )
    .fetch_all(&pool)
    .await
    .expect("inspect archived directive states");
    let status_by_id: std::collections::HashMap<Uuid, String> = statuses.into_iter().collect();
    assert_eq!(
        status_by_id.get(&fixture.directive_id).map(String::as_str),
        Some("processing")
    );
    assert_eq!(
        status_by_id.get(&interrupt_id).map(String::as_str),
        Some("processing")
    );
    assert_eq!(
        status_by_id.get(&active_id).map(String::as_str),
        Some("processing")
    );
    assert_eq!(
        status_by_id.get(&pending_id).map(String::as_str),
        Some("pending")
    );
    let transcript_state: (String, i32, bool, i64, i64) =
        athena_core_control_service::query_as_checked!(
            "SELECT status, pending_directive_count, ended_at IS NULL, \
                (SELECT count(*) FROM session_events WHERE transcript_id = $1), \
                (SELECT count(*) FROM session_transcript_items WHERE transcript_id = $1) \
         FROM session_transcripts WHERE id = $1",
            seed.transcript_id
        )
        .fetch_one(&pool)
        .await
        .expect("inspect archived directive transcript");
    assert_eq!(transcript_state, ("processing".to_string(), 1, true, 0, 0));
    let turn_state: (String, String, bool, bool) = athena_core_control_service::query_as_checked!(
        "SELECT turn.phase, call.state, turn.completed_at IS NULL, call.completed_at IS NULL \
         FROM session_turns turn \
         JOIN session_turn_calls call ON call.turn_id = turn.id \
         WHERE turn.id = $1 AND call.id = $2",
        fixture.turn_id,
        fixture.call_id
    )
    .fetch_one(&pool)
    .await
    .expect("inspect archived directive turn");
    assert_eq!(
        turn_state,
        ("scheduling".to_string(), "running".to_string(), true, true,)
    );
}

/// Monitor policy is checked before resolving a lazy `new` wake target. The
/// firing remains auditable and consumes budget, but no private delivery state
/// exists to replay when monitoring is turned back on.
/// A published-ref run can be launched without a session or gate policy. Its
/// lifecycle remains durable and does not synthesize private agent delivery.
#[tokio::test]
async fn sessionless_run_without_gates_has_no_transcript_delivery() {
    let Some(store) = connect_store().await else {
        return;
    };
    let pool = store.pool().clone();
    let seed = seed(&pool).await;
    let mut command = prepared_run(&seed, default_plan());
    command.launch_source = published_ref_launch_source();
    command.root_selection_fence = None;
    replace_prepared_test_plan(&mut command, default_plan());
    command.launch_session_id = None;
    command.launch_transcript_id = None;
    let created = store
        .create_prepared_run(&request_id("sessionless-published-ref"), command)
        .await
        .expect("create sessionless published-ref run");
    let run_id = created.run_id;

    store
        .transition_run_status(
            &request_id("sessionless-published-ref-transition"),
            run_id,
            RunStatus::Created,
            RunStatus::Running,
            None,
        )
        .await
        .expect("transition sessionless published-ref run");

    let wake_count: i64 = sqlx::query_scalar!(
        "SELECT count(*) AS \"value!\" FROM session_directives \
         WHERE source_run_id = $1 AND kind = 'system_event'",
        run_id
    )
    .fetch_one(&pool)
    .await
    .expect("count sessionless wakes");
    assert_eq!(wake_count, 0);
}

/// Run lifecycle truth still commits after its launch session is archived.
/// Without a wake gate, the transition never synthesizes private delivery.
#[tokio::test]
async fn archived_session_run_without_gates_has_no_transcript_delivery() {
    let Some(store) = connect_store().await else {
        return;
    };
    let pool = store.pool().clone();
    let seed = seed(&pool).await;
    let run_id = create_run(&store, &seed, default_plan()).await.run_id;
    sqlx::query!(
        "UPDATE athena_sessions SET archived_at = now() WHERE id = $1",
        seed.session_id
    )
    .execute(&pool)
    .await
    .expect("archive launch session");

    let outcome = store
        .transition_run_status(
            &request_id("archived-session-run-transition"),
            run_id,
            RunStatus::Created,
            RunStatus::Running,
            None,
        )
        .await
        .expect("run transition remains authoritative");
    assert_eq!(outcome.status, RunStatus::Running);
    let durable_status: String =
        sqlx::query_scalar!("SELECT status FROM runs WHERE id = $1", run_id)
            .fetch_one(&pool)
            .await
            .expect("inspect transitioned run");
    assert_eq!(durable_status, "running");
    let session_writes: (i64, i64, i32) = athena_core_control_service::query_as_checked!(
        "SELECT \
             (SELECT count(*) FROM session_events WHERE transcript_id = $1), \
             (SELECT count(*) FROM session_directives WHERE transcript_id = $1), \
             pending_directive_count \
         FROM session_transcripts WHERE id = $1",
        seed.transcript_id
    )
    .fetch_one(&pool)
    .await
    .expect("inspect archived-session delivery state");
    assert_eq!(session_writes, (0, 0, 0));
}

/// Personal pools are invisible to other lab members (the visibility
/// clause); lab pools are visible to all members.
#[tokio::test]
async fn visible_compute_pools_hide_other_users_personal_pools() {
    use athena_core_control_service::store::compute_pools::{
        create_compute_pool, list_compute_pools, CreateComputePool,
    };

    let Some(store) = connect_store().await else {
        return;
    };
    let pool = store.pool().clone();
    let seed = seed(&pool).await;
    let other_user = Uuid::new_v4();
    test_support::seed_user_with_personal_team(
        &pool,
        other_user,
        format!("other-{}@example.com", other_user),
    )
    .await;
    sqlx::query!(
        "INSERT INTO lab_members (id, lab_id, user_id, role, created_at) \
         VALUES ($1, $2, $3, 'editor', now())",
        Uuid::new_v4(),
        seed.lab_id,
        other_user
    )
    .execute(&pool)
    .await
    .expect("other membership");

    create_compute_pool(
        &pool,
        authorization(),
        CreateComputePool {
            lab_id: seed.lab_id,
            scope: "personal".to_string(),
            name: "mine".to_string(),
            metadata: serde_json::json!({}),
            user_id: seed.user_id,
        },
    )
    .await
    .expect("personal pool");
    create_compute_pool(
        &pool,
        authorization(),
        CreateComputePool {
            lab_id: seed.lab_id,
            scope: "lab".to_string(),
            name: "shared".to_string(),
            metadata: serde_json::json!({}),
            user_id: seed.user_id,
        },
    )
    .await
    .expect("lab pool");

    let owner_view = list_compute_pools(&pool, seed.lab_id, seed.user_id)
        .await
        .expect("owner view");
    let owner_names: Vec<&str> = owner_view.iter().map(|p| p.name.as_str()).collect();
    assert!(owner_names.contains(&"mine"));
    assert!(owner_names.contains(&"shared"));

    let other_view = list_compute_pools(&pool, seed.lab_id, other_user)
        .await
        .expect("other view");
    let other_names: Vec<&str> = other_view.iter().map(|p| p.name.as_str()).collect();
    assert!(
        !other_names.contains(&"mine"),
        "personal pools must be invisible to other members"
    );
    assert!(other_names.contains(&"shared"));
}

/// Duplicate pool names conflict per scope (store-level guard behind the
/// Rust admission's normalized names).
#[tokio::test]
async fn compute_pool_create_rejects_duplicates_per_scope() {
    use athena_core_control_service::store::compute_pools::{
        create_compute_pool, CreateComputePool,
    };
    use athena_core_control_service::store::StoreError;

    let Some(store) = connect_store().await else {
        return;
    };
    let pool = store.pool().clone();
    let seed = seed(&pool).await;
    let make = |name: &str| CreateComputePool {
        lab_id: seed.lab_id,
        scope: "lab".to_string(),
        name: name.to_string(),
        metadata: serde_json::json!({}),
        user_id: seed.user_id,
    };
    create_compute_pool(&pool, authorization(), make("trainers"))
        .await
        .expect("first create");
    let duplicate = create_compute_pool(&pool, authorization(), make("trainers")).await;
    assert!(matches!(duplicate, Err(StoreError::Conflict(_))));
}

/// Retirement removes a drained pool from the live namespace. Idle credentials
/// do not block retirement; both identity and direct endpoints must stop first.
#[tokio::test]
async fn compute_pool_retirement_requires_stopped_capacity() {
    use athena_core_control_service::store::compute_pools::{
        compute_pool_retirement_readiness, create_compute_pool, list_compute_pools,
        retire_compute_pool, CreateComputePool,
    };
    use athena_core_control_service::store::StoreError;

    let Some(store) = connect_store().await else {
        return;
    };
    let pool = store.pool().clone();
    let seed = seed(&pool).await;

    let identity_id = Uuid::new_v4();
    let identity_token_id = Uuid::new_v4();
    let endpoint_credential_id = Uuid::new_v4();
    let identity_token_hash = format!("retirement-token-{identity_token_id}");
    let endpoint_token_hash = format!("retirement-endpoint-token-{endpoint_credential_id}");
    sqlx::query!("INSERT INTO compute_identities \
             (id, compute_pool_id, created_by_user_id, owner_user_id, name, status, daemon_enabled, \
              allowed_backends, metadata, created_at) \
         VALUES ($1, $2, $3, $3, 'retirement-identity', 'active', true, '[]'::jsonb, '{}'::jsonb, now())", identity_id, seed.compute_pool_id, seed.user_id)
    .execute(&pool)
    .await
    .expect("seed pool identity");
    sqlx::query!(
        "INSERT INTO compute_identity_tokens (id, compute_identity_id, token_hash, created_at) \
         VALUES ($1, $2, $3, now())",
        identity_token_id,
        identity_id,
        identity_token_hash
    )
    .execute(&pool)
    .await
    .expect("seed pool identity token");
    sqlx::query!(
        "INSERT INTO compute_endpoint_credentials \
             (id, compute_endpoint_id, kind, token_hash, expires_at, created_at) \
         VALUES ($1, $2, 'access', $3, now() + interval '1 hour', now())",
        endpoint_credential_id,
        seed.compute_endpoint_id,
        endpoint_token_hash
    )
    .execute(&pool)
    .await
    .expect("seed endpoint credential");

    let readiness =
        compute_pool_retirement_readiness(&pool, seed.lab_id, seed.user_id, seed.compute_pool_id)
            .await
            .expect("load retirement readiness");
    assert!(!readiness.can_retire());
    assert_eq!(readiness.active_or_queued_attempt_count, 0);
    assert_eq!(readiness.active_endpoint_count, 1);

    let error = retire_compute_pool(
        &pool,
        authorization(),
        seed.lab_id,
        seed.user_id,
        seed.compute_pool_id,
    )
    .await
    .expect_err("attached capacity must keep its pool live");
    assert!(matches!(error, StoreError::Conflict(_)));

    let endpoint = sqlx::query!(
        "SELECT status, connection_owner_id, connection_lease_expires_at \
         FROM compute_endpoints WHERE id = $1",
        seed.compute_endpoint_id
    )
    .fetch_one(&pool)
    .await
    .expect("read endpoint after rejected retirement");
    assert_eq!(endpoint.status, "connected");
    assert!(endpoint.connection_owner_id.is_some());

    let identity_state: (String, Option<chrono::DateTime<chrono::Utc>>) =
        athena_core_control_service::query_as_checked!(
            "SELECT status, revoked_at FROM compute_identities WHERE id = $1",
            identity_id
        )
        .fetch_one(&pool)
        .await
        .expect("read identity after rejected retirement");
    assert_eq!(identity_state.0, "active");
    assert!(identity_state.1.is_none());
    let identity_token_revoked_at: Option<chrono::DateTime<chrono::Utc>> = sqlx::query_scalar!(
        "SELECT revoked_at FROM compute_identity_tokens WHERE id = $1",
        identity_token_id
    )
    .fetch_one(&pool)
    .await
    .expect("read identity token after rejected retirement");
    assert!(identity_token_revoked_at.is_none());
    let endpoint_credential_revoked_at: Option<chrono::DateTime<chrono::Utc>> =
        sqlx::query_scalar!(
            "SELECT revoked_at FROM compute_endpoint_credentials WHERE id = $1",
            endpoint_credential_id
        )
        .fetch_one(&pool)
        .await
        .expect("read endpoint credential after rejected retirement");
    assert!(endpoint_credential_revoked_at.is_none());

    sqlx::query!(
        "UPDATE compute_endpoints SET status = 'disconnected', disconnected_at = now(), \
             connection_owner_id = NULL, connection_lease_expires_at = NULL \
         WHERE id = $1",
        seed.compute_endpoint_id
    )
    .execute(&pool)
    .await
    .expect("stop direct endpoint");
    sqlx::query!(
        "UPDATE compute_endpoint_backends SET status = 'disconnected', disconnected_at = now() \
         WHERE compute_endpoint_id = $1",
        seed.compute_endpoint_id
    )
    .execute(&pool)
    .await
    .expect("stop direct endpoint backends");
    retire_compute_pool(
        &pool,
        authorization(),
        seed.lab_id,
        seed.user_id,
        seed.compute_pool_id,
    )
    .await
    .expect("retire pool after direct endpoint stops");

    let backend_status: String = sqlx::query_scalar!(
        "SELECT status FROM compute_endpoint_backends WHERE id = $1",
        seed.compute_endpoint_backend_id,
    )
    .fetch_one(&pool)
    .await
    .expect("read stopped endpoint backend");
    assert_eq!(backend_status, "disconnected");

    let visible = list_compute_pools(&pool, seed.lab_id, seed.user_id)
        .await
        .expect("list active pools");
    assert!(!visible
        .iter()
        .any(|candidate| candidate.id == seed.compute_pool_id));

    let replacement = create_compute_pool(
        &pool,
        authorization(),
        CreateComputePool {
            lab_id: seed.lab_id,
            scope: "lab".to_string(),
            name: "default".to_string(),
            metadata: serde_json::json!({}),
            user_id: seed.user_id,
        },
    )
    .await
    .expect("reuse retired pool name");
    assert_ne!(replacement.id, seed.compute_pool_id);
}

/// A pool with queued work remains live. Callers must finish or cancel that
/// work before retiring its durable placement target.
#[tokio::test]
async fn compute_pool_retirement_rejects_a_pending_placement() {
    use athena_core_control_service::store::compute_pools::retire_compute_pool;

    let Some(store) = connect_store().await else {
        return;
    };
    let pool = store.pool().clone();
    let seed = seed(&pool).await;
    let (_run_id, attempt_id) = placed_attempt(&store, &seed).await;

    let error = retire_compute_pool(
        &pool,
        authorization(),
        seed.lab_id,
        seed.user_id,
        seed.compute_pool_id,
    )
    .await
    .expect_err("a pending placement must keep its pool live");
    assert!(matches!(error, StoreError::Conflict(_)));

    let retired_at: Option<chrono::DateTime<chrono::Utc>> = sqlx::query_scalar!(
        "SELECT retired_at FROM compute_pools WHERE id = $1",
        seed.compute_pool_id
    )
    .fetch_one(&pool)
    .await
    .expect("read live pool after rejection");
    assert!(retired_at.is_none());

    let status: String = sqlx::query_scalar!(
        "SELECT status FROM execution_attempts WHERE id = $1",
        attempt_id
    )
    .fetch_one(&pool)
    .await
    .expect("read queued attempt");
    assert_eq!(status, "pending_placement");
}

/// Revoking managed capacity cannot strand an attempt that has already been
/// assigned to one of its endpoints.
#[tokio::test]
async fn compute_capacity_revocation_rejects_an_assigned_attempt() {
    use athena_core_control_service::store::compute_identities::revoke_compute_identity;

    let Some(store) = connect_store().await else {
        return;
    };
    let pool = store.pool().clone();
    let seed = seed(&pool).await;
    let (_run_id, attempt_id) = placed_attempt(&store, &seed).await;
    store
        .claim_attempt_dispatch(
            &request_id("capacity-revocation-claim"),
            attempt_id,
            dispatch_claim("capacity-revocation", &seed),
        )
        .await
        .expect("claim active endpoint work");

    let identity_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO compute_identities \
             (id, compute_pool_id, created_by_user_id, owner_user_id, name, status, daemon_enabled, \
              allowed_backends, metadata, created_at) \
         VALUES ($1, $2, $3, $3, 'active-capacity', 'active', true, '[]'::jsonb, '{}'::jsonb, now())",
        identity_id,
        seed.compute_pool_id,
        seed.user_id,
    )
    .execute(&pool)
    .await
    .expect("seed active identity");
    sqlx::query!(
        "UPDATE compute_endpoints \
         SET compute_identity_id = $2, enrolled_by_user_id = NULL WHERE id = $1",
        seed.compute_endpoint_id,
        identity_id,
    )
    .execute(&pool)
    .await
    .expect("associate endpoint with identity");

    let identity_error = revoke_compute_identity(
        &pool,
        authorization(),
        seed.lab_id,
        seed.user_id,
        identity_id,
    )
    .await
    .expect_err("active identity work must block identity revocation");
    assert!(matches!(identity_error, StoreError::Conflict(_)));
}

// ---------------------------------------------------------------------------
// Artifact write flows.
// ---------------------------------------------------------------------------

mod artifact_writes {
    use super::*;
    use athena_core_control_service::store::artifacts_write::{
        artifact_upload_cleanup_candidate_ids, claim_artifact_upload_cleanup,
        claim_managed_blob_gc, claim_upload_promotion, complete_artifact_upload_cleanup,
        complete_managed_blob_gc, complete_upload_promotion, delete_artifact,
        preview_artifact_delete, register_artifact, register_artifact_tx, reserve_upload_session,
        ArtifactRegistration, ArtifactStorageRegistration, ArtifactUploadCleanupKind,
        ArtifactUploadOwner, ManagedArtifactUpload, UploadSessionCreate,
    };
    use athena_core_control_service::store::runtime_call_input_uploads::{
        finalize_runtime_call_input_upload_tx, reserve_runtime_call_input_upload_tx,
        runtime_call_input_upload, RuntimeCallInputUploadCreate,
    };

    async fn artifact_attempt(
        pool: &PgPool,
        run_id: Option<Uuid>,
        node_id: Option<&str>,
    ) -> Option<Uuid> {
        let (Some(run_id), Some(node_id)) = (run_id, node_id) else {
            return None;
        };
        Some(sqlx::query_scalar!(
            r#"INSERT INTO execution_attempts
               (id, execution_plan_id, run_id, node_id, attempt_number, status, resolution,
                execution_backend, queue_timeout_s, priority, system_retry_count,
                system_retry_limit, runner_reconnect_grace_s, placement_failures)
               SELECT $1, id, run_id, $3, 1, 'pending', 'executed', 'process', 30, 0, 0, 0, 0, '[]'::jsonb
               FROM compiled_execution_plans WHERE run_id = $2
               ON CONFLICT (run_id, node_id, attempt_number) DO UPDATE SET node_id = EXCLUDED.node_id
               RETURNING id"#,
            Uuid::new_v4(), run_id, node_id,
        ).fetch_one(pool).await.unwrap())
    }

    async fn registration(
        pool: &sqlx::PgPool,
        user_id: Uuid,
        lab_id: Uuid,
        run_id: Option<Uuid>,
        node_id: Option<&str>,
        content_hash: &str,
        _count_new: bool,
    ) -> ArtifactRegistration {
        let owner = artifact_attempt(pool, run_id, node_id)
            .await
            .map(ArtifactUploadOwner::Attempt)
            .unwrap_or(ArtifactUploadOwner::User(user_id));
        registration_for_owner(pool, owner, lab_id, run_id, node_id, content_hash).await
    }

    async fn registration_for_owner(
        pool: &sqlx::PgPool,
        owner: ArtifactUploadOwner,
        lab_id: Uuid,
        run_id: Option<Uuid>,
        node_id: Option<&str>,
        content_hash: &str,
    ) -> ArtifactRegistration {
        let upload_id = Uuid::new_v4();
        let upload = reserve_upload_session(
            pool,
            Some(authorization()),
            &UploadSessionCreate {
                upload_id,
                lab_id,
                content_hash: content_hash.to_string(),
                size_bytes: 1_024,
                mime_type: Some("application/octet-stream".to_string()),
                owner,
            },
            StorageAdmissionPolicy::hard_cap(i64::MAX).unwrap(),
        )
        .await
        .expect("reserve managed upload");
        if upload.status == "pending" {
            let claim = claim_upload_promotion(pool, Some(authorization()), upload_id, owner)
                .await
                .expect("claim managed upload promotion");
            complete_upload_promotion(
                pool,
                Some(authorization()),
                upload_id,
                owner,
                claim.claim_id.expect("pending upload has promotion claim"),
            )
            .await
            .expect("complete managed upload promotion");
        }
        ArtifactRegistration {
            lab_id,
            run_id,
            node_id: node_id.map(str::to_string),
            created_by: None,
            content_hash: Some(content_hash.to_string()),
            size_bytes: Some(1_024),
            name: "artifact".to_string(),
            format: None,
            mime_type: None,
            tags: Vec::new(),
            metadata: serde_json::json!({}),
            producer_attempt_id: match owner {
                ArtifactUploadOwner::Attempt(id) => Some(id),
                _ => None,
            },
            params_hash: None,
            code_sha: None,
            storage: ArtifactStorageRegistration::Managed {
                upload: ManagedArtifactUpload { upload_id, owner },
            },
        }
    }

    async fn external_registration(
        pool: &PgPool,
        lab_id: Uuid,
        run_id: Option<Uuid>,
        node_id: Option<&str>,
        content_hash: Option<&str>,
        provider_connection_id: Uuid,
        name: &str,
    ) -> ArtifactRegistration {
        ArtifactRegistration {
            lab_id,
            run_id,
            node_id: node_id.map(str::to_string),
            created_by: None,
            content_hash: content_hash.map(str::to_string),
            size_bytes: Some(2_048),
            name: name.to_string(),
            format: Some("bytes".to_string()),
            mime_type: Some("application/octet-stream".to_string()),
            tags: vec!["external".to_string()],
            metadata: serde_json::json!({"writer": name}),
            producer_attempt_id: artifact_attempt(pool, run_id, node_id).await,
            params_hash: Some("params-v1".to_string()),
            code_sha: Some("1".repeat(40)),
            storage: ArtifactStorageRegistration::External {
                external_uri: format!("s3://models/{name}.bin"),
                connection_name: provider_connection_id.to_string(),
            },
        }
    }

    async fn create_provider(pool: &sqlx::PgPool, lab_id: Uuid, provider_type: &str) -> Uuid {
        let provider_id = Uuid::new_v4();
        sqlx::query!(
            "INSERT INTO provider_connections \
                 (id, lab_id, name, provider_type, is_active, config_json) \
             VALUES ($1, $2, $3, $4, true, '{}'::jsonb)",
            provider_id,
            lab_id,
            provider_id.to_string(),
            provider_type
        )
        .execute(pool)
        .await
        .expect("create provider");
        provider_id
    }

    async fn create_s3_provider(pool: &sqlx::PgPool, lab_id: Uuid) -> Uuid {
        create_provider(pool, lab_id, "s3").await
    }

    async fn blob_state(
        pool: &sqlx::PgPool,
        lab_id: Uuid,
        content_hash: &str,
    ) -> Option<(i32, bool)> {
        athena_core_control_service::query_as_checked!(
            (i32, Option<chrono::DateTime<chrono::Utc>>),
            "SELECT ref_count, gc_pending_at FROM managed_artifact_blobs \
             WHERE lab_id = $1 AND content_hash = $2",
            lab_id,
            content_hash
        )
        .fetch_optional(pool)
        .await
        .expect("blob state")
        .map(|(ref_count, gc)| (ref_count, gc.is_some()))
    }

    async fn managed_blob_bytes(pool: &sqlx::PgPool, lab_id: Uuid) -> i64 {
        sqlx::query_scalar!(
            "SELECT COALESCE(usage.managed_blob_bytes, 0)::bigint AS \"value!\" \
             FROM labs lab \
             LEFT JOIN team_storage_usage usage ON usage.team_id = lab.team_id \
             WHERE lab.id = $1",
            lab_id
        )
        .fetch_one(pool)
        .await
        .expect("managed blob usage")
    }

    async fn terminal_managed_run_artifact_and_output(
        store: &PgCoreControlStore,
        seed: &Seed,
        label: &str,
        content_hash: &str,
    ) -> (Uuid, Uuid, Uuid) {
        let run_id = create_run(store, seed, xt::workflow(std::collections::BTreeMap::new()))
            .await
            .run_id;
        let artifact_id = register_artifact(
            store.pool(),
            Some(authorization()),
            &registration(
                store.pool(),
                seed.user_id,
                seed.lab_id,
                Some(run_id),
                Some(RUN_OUTPUT_NODE_ID),
                content_hash,
                true,
            )
            .await,
        )
        .await
        .expect("register managed Run artifact")
        .artifact_id;
        let output_id = store
            .create_execution_output(
                &request_id(&format!("{label}-output")),
                ExecutionOutputCreate {
                    owner: ExecutionOutputOwner::Run,
                    lab_id: seed.lab_id,
                    run_id,
                    node_id: RUN_OUTPUT_NODE_ID.to_string(),
                    output_name: label.to_string(),
                    resolution_origin: "executed".to_string(),
                    effective_cache_key: None,
                    output_generation_id: Uuid::new_v4(),

                    name: Some(format!("{label}.bin")),
                    tags: Vec::new(),
                    metadata: serde_json::json!({}),

                    source_execution_output_id: None,
                    code_sha: None,
                    value: LogicalValue::BlobRef(BlobRef {
                        blob_id: format!("sha256:{}", content_hash.to_string()),
                        content_digest: content_hash.to_string(),
                        size_bytes: 1_024,
                        media_type: Some("application/octet-stream".to_string()),
                        codec: Some("bytes".to_string()),
                    }),
                    blob_sources: BTreeMap::from([(
                        "".into(),
                        ManagedExecutionOutputSource::Artifact {
                            artifact_id: artifact_id,
                        },
                    )]),
                },
            )
            .await
            .expect("create linked managed Run output")
            .output
            .execution_output_id;
        store
            .transition_run_status(
                &request_id(&format!("{label}-terminal")),
                run_id,
                RunStatus::Created,
                RunStatus::Killed,
                None,
            )
            .await
            .expect("terminalize managed Run fixture");
        drain_run_policy(store, run_id).await;
        (run_id, artifact_id, output_id)
    }

    #[tokio::test]
    async fn managed_output_creation_takes_the_lab_fence_before_the_run_lock() {
        let Some(store) = connect_store().await else {
            return;
        };
        let seed = seed(store.pool()).await;
        let run_id = create_run(
            &store,
            &seed,
            xt::workflow(std::collections::BTreeMap::new()),
        )
        .await
        .run_id;
        let content_hash = "0".repeat(64);
        let artifact_id = register_artifact(
            store.pool(),
            Some(authorization()),
            &registration(
                store.pool(),
                seed.user_id,
                seed.lab_id,
                Some(run_id),
                Some(RUN_OUTPUT_NODE_ID),
                &content_hash,
                true,
            )
            .await,
        )
        .await
        .expect("register managed Run artifact")
        .artifact_id;

        let mut lab_deletion = store.pool().begin().await.expect("begin Lab deletion");
        sqlx::query_scalar!("SELECT id FROM labs WHERE id = $1 FOR UPDATE", seed.lab_id)
            .fetch_one(&mut *lab_deletion)
            .await
            .expect("lock Lab deletion fence");

        let application_name = format!("output-create-lab-{}", Uuid::new_v4().simple());
        let create_store = PgCoreControlStore::new(connect_named_pool(&application_name).await);
        let lab_id = seed.lab_id;
        let creation = tokio::spawn(async move {
            create_store
                .create_execution_output(
                    &request_id("managed-output-lab-before-run"),
                    ExecutionOutputCreate {
                        owner: ExecutionOutputOwner::Run,
                        lab_id,
                        run_id,
                        node_id: RUN_OUTPUT_NODE_ID.to_string(),
                        output_name: "lab-before-run".to_string(),
                        resolution_origin: "executed".to_string(),
                        effective_cache_key: None,
                        output_generation_id: Uuid::new_v4(),

                        name: Some("lab-before-run.bin".to_string()),
                        tags: Vec::new(),
                        metadata: serde_json::json!({}),

                        source_execution_output_id: None,
                        code_sha: None,
                        value: LogicalValue::BlobRef(BlobRef {
                            blob_id: format!("sha256:{}", content_hash),
                            content_digest: content_hash,
                            size_bytes: 1_024,
                            media_type: Some("application/octet-stream".to_string()),
                            codec: Some("bytes".to_string()),
                        }),
                        blob_sources: BTreeMap::from([(
                            "".into(),
                            ManagedExecutionOutputSource::Artifact {
                                artifact_id: artifact_id,
                            },
                        )]),
                    },
                )
                .await
        });
        wait_for_database_lock(store.pool(), &application_name).await;

        let mut run_probe = store.pool().begin().await.expect("begin Run probe");
        timeout(
            Duration::from_secs(1),
            sqlx::query_scalar!("SELECT id FROM runs WHERE id = $1 FOR UPDATE", run_id)
                .fetch_one(&mut *run_probe),
        )
        .await
        .expect("output creation waiting on the Lab must not hold the Run")
        .expect("lock Run probe");
        run_probe.rollback().await.expect("release Run probe");
        lab_deletion
            .rollback()
            .await
            .expect("release Lab deletion fence");

        timeout(Duration::from_secs(5), creation)
            .await
            .expect("output creation resumes after Lab deletion releases its fence")
            .expect("output creation task")
            .expect("create managed output");
    }

    #[tokio::test]
    async fn managed_reference_release_rolls_back_on_corrupt_undercount() {
        let Some(store) = connect_store().await else {
            return;
        };
        let seed = seed(store.pool()).await;
        let content_hash = "1".repeat(64);
        let (_run_id, artifact_id, output_id) = terminal_managed_run_artifact_and_output(
            &store,
            &seed,
            "reference-undercount",
            &content_hash,
        )
        .await;
        assert_eq!(
            blob_state(store.pool(), seed.lab_id, &content_hash).await,
            Some((2, false))
        );
        sqlx::query!(
            "UPDATE managed_artifact_blobs SET ref_count = 1 \
             WHERE lab_id = $1 AND content_hash = $2",
            seed.lab_id,
            &content_hash,
        )
        .execute(store.pool())
        .await
        .expect("corrupt managed reference count");

        let error = delete_artifact(store.pool(), artifact_id, "reference_undercount")
            .await
            .expect_err("corrupt reference undercount must reject deletion");
        assert!(matches!(
            error,
            StoreError::Conflict(message) if message.contains("below the requested release count")
        ));
        let artifact_count = sqlx::query_scalar!(
            "SELECT COUNT(*)::bigint AS \"count!\" FROM artifacts WHERE id = $1",
            artifact_id,
        )
        .fetch_one(store.pool())
        .await
        .expect("read retained Artifact");
        let live_output_count = sqlx::query_scalar!(
            "SELECT COUNT(*)::bigint AS \"count!\" FROM execution_outputs \
             WHERE id = $1 AND deleted_at IS NULL",
            output_id,
        )
        .fetch_one(store.pool())
        .await
        .expect("read retained output");
        assert_eq!(artifact_count, 1);
        assert_eq!(live_output_count, 1);
        assert_eq!(
            blob_state(store.pool(), seed.lab_id, &content_hash).await,
            Some((1, false))
        );
    }

    #[tokio::test]
    async fn lab_deletion_serializes_with_managed_artifact_finalization() {
        let Some(store) = connect_store().await else {
            return;
        };
        let seed = seed(store.pool()).await;
        let content_hash = "7".repeat(64);
        let registration = registration(
            store.pool(),
            seed.user_id,
            seed.lab_id,
            None,
            None,
            &content_hash,
            true,
        )
        .await;
        let mut writer = store.pool().begin().await.expect("begin artifact writer");
        register_artifact_tx(&mut writer, Some(authorization()), &registration)
            .await
            .expect("finalize managed artifact in writer transaction");

        let application_name = format!("lab-delete-storage-{}", Uuid::new_v4());
        let delete_store = PgCoreControlStore::new(connect_named_pool(&application_name).await);
        let lab_id = seed.lab_id;
        let user_id = seed.user_id;
        let deletion = tokio::spawn(async move {
            delete_store
                .delete_lab_with_terminal_runs(user_id, lab_id, chrono::Utc::now())
                .await
        });
        wait_for_database_lock(store.pool(), &application_name).await;
        assert!(!deletion.is_finished());

        writer.commit().await.expect("commit artifact writer");
        timeout(Duration::from_secs(5), deletion)
            .await
            .expect("Lab deletion resumes after writer commit")
            .expect("Lab deletion task")
            .expect("Lab deletion");
        let managed_blob_bytes = sqlx::query_scalar!(
            "SELECT managed_blob_bytes FROM team_storage_usage WHERE team_id = $1",
            seed.team_id,
        )
        .fetch_one(store.pool())
        .await
        .expect("read post-deletion storage aggregate");
        assert_eq!(managed_blob_bytes, 1_024);
        let queued_deletions = sqlx::query_scalar!(
            "SELECT COUNT(*)::bigint AS \"count!\" \
             FROM managed_storage_deletions WHERE lab_id = $1",
            seed.lab_id,
        )
        .fetch_one(store.pool())
        .await
        .expect("read serialized storage deletion queue");
        assert!(queued_deletions >= 1);
    }

    #[tokio::test]
    async fn artifact_delete_preview_takes_the_lab_fence_before_the_artifact_lock() {
        let Some(store) = connect_store().await else {
            return;
        };
        let seed = seed(store.pool()).await;
        let content_hash = "8".repeat(64);
        let artifact_id = register_artifact(
            store.pool(),
            Some(authorization()),
            &registration(
                store.pool(),
                seed.user_id,
                seed.lab_id,
                None,
                None,
                &content_hash,
                true,
            )
            .await,
        )
        .await
        .expect("register managed artifact")
        .artifact_id;

        // Model the outer fence held by Lab deletion. A preview that follows
        // canonical lock order must wait here without first locking a child
        // Artifact row that the eventual Lab cascade needs to delete.
        let mut lab_deletion = store.pool().begin().await.expect("begin Lab deletion");
        let locked_team_id = sqlx::query_scalar!(
            "SELECT team_id FROM labs WHERE id = $1 FOR UPDATE",
            seed.lab_id,
        )
        .fetch_one(&mut *lab_deletion)
        .await
        .expect("lock Lab deletion fence");
        assert_eq!(locked_team_id, seed.team_id);

        let application_name = format!("artifact-preview-lock-{}", Uuid::new_v4().simple());
        let preview_pool = connect_named_pool(&application_name).await;
        let preview =
            tokio::spawn(async move { preview_artifact_delete(&preview_pool, artifact_id).await });
        wait_for_database_lock(store.pool(), &application_name).await;
        assert!(!preview.is_finished());

        let mut artifact_probe = store.pool().begin().await.expect("begin Artifact probe");
        timeout(
            Duration::from_secs(1),
            sqlx::query_scalar!(
                "SELECT id AS \"id!\" FROM artifacts WHERE id = $1 FOR UPDATE",
                artifact_id,
            )
            .fetch_one(&mut *artifact_probe),
        )
        .await
        .expect("preview waiting on the Lab must not hold the Artifact lock")
        .expect("lock Artifact probe");
        artifact_probe
            .rollback()
            .await
            .expect("release Artifact probe");
        lab_deletion
            .rollback()
            .await
            .expect("release Lab deletion fence");

        let plan = timeout(Duration::from_secs(5), preview)
            .await
            .expect("preview resumes after Lab deletion releases its fence")
            .expect("preview task")
            .expect("preview managed artifact deletion");
        assert_eq!(plan.artifact_id, artifact_id);
        assert_eq!(plan.lab_id, seed.lab_id);
    }

    #[tokio::test]
    async fn managed_registration_fence_precedes_artifact_lock_in_delete_preview() {
        let Some(store) = connect_store().await else {
            return;
        };
        let seed = seed(store.pool()).await;
        let content_hash = "9".repeat(64);
        let artifact_id = register_artifact(
            store.pool(),
            Some(authorization()),
            &registration(
                store.pool(),
                seed.user_id,
                seed.lab_id,
                None,
                None,
                &content_hash,
                true,
            )
            .await,
        )
        .await
        .expect("register managed artifact")
        .artifact_id;

        // Managed registration/finalization holds this team fence before it
        // reaches the Artifact FK. Preview must wait here without holding the
        // Artifact, otherwise the two operations can deadlock.
        let mut registration_fence = store
            .pool()
            .begin()
            .await
            .expect("begin registration fence");
        athena_core_control_service::store::storage_usage::lock_team_storage_usage_tx(
            &mut registration_fence,
            seed.team_id,
        )
        .await
        .expect("lock managed registration fence");

        let application_name = format!("preview-team-{}", Uuid::new_v4().simple());
        let preview_pool = connect_named_pool(&application_name).await;
        let preview =
            tokio::spawn(async move { preview_artifact_delete(&preview_pool, artifact_id).await });
        wait_for_database_lock(store.pool(), &application_name).await;

        let mut artifact_probe = store.pool().begin().await.expect("begin Artifact probe");
        timeout(
            Duration::from_secs(1),
            sqlx::query_scalar!(
                "SELECT id AS \"id!\" FROM artifacts WHERE id = $1 FOR UPDATE",
                artifact_id,
            )
            .fetch_one(&mut *artifact_probe),
        )
        .await
        .expect("preview waiting on team storage must not hold the Artifact")
        .expect("lock Artifact probe");
        artifact_probe
            .rollback()
            .await
            .expect("release Artifact probe");
        registration_fence
            .rollback()
            .await
            .expect("release registration fence");

        timeout(Duration::from_secs(5), preview)
            .await
            .expect("preview resumes after registration fence")
            .expect("preview task")
            .expect("preview managed artifact deletion");
    }

    #[tokio::test]
    async fn managed_finalization_fence_precedes_artifact_and_output_locks_in_delete() {
        let Some(store) = connect_store().await else {
            return;
        };
        let seed = seed(store.pool()).await;
        let (_run_id, artifact_id, output_id) = terminal_managed_run_artifact_and_output(
            &store,
            &seed,
            "artifact-delete-order",
            &"a".repeat(64),
        )
        .await;

        let mut finalization_fence = store
            .pool()
            .begin()
            .await
            .expect("begin finalization fence");
        athena_core_control_service::store::storage_usage::lock_team_storage_usage_tx(
            &mut finalization_fence,
            seed.team_id,
        )
        .await
        .expect("lock managed finalization fence");

        let application_name = format!("artifact-delete-team-{}", Uuid::new_v4().simple());
        let delete_pool = connect_named_pool(&application_name).await;
        let deletion = tokio::spawn(async move {
            delete_artifact(&delete_pool, artifact_id, "lock_order_test").await
        });
        wait_for_database_lock(store.pool(), &application_name).await;

        let mut child_probe = store
            .pool()
            .begin()
            .await
            .expect("begin storage child probe");
        timeout(
            Duration::from_secs(1),
            sqlx::query_scalar!(
                "SELECT id AS \"id!\" FROM artifacts WHERE id = $1 FOR UPDATE",
                artifact_id,
            )
            .fetch_one(&mut *child_probe),
        )
        .await
        .expect("delete waiting on team storage must not hold the Artifact")
        .expect("lock Artifact probe");
        timeout(
            Duration::from_secs(1),
            sqlx::query_scalar!(
                "SELECT id AS \"id!\" FROM execution_outputs WHERE id = $1 FOR UPDATE",
                output_id,
            )
            .fetch_one(&mut *child_probe),
        )
        .await
        .expect("delete waiting on team storage must not hold the linked output")
        .expect("lock linked-output probe");
        child_probe
            .rollback()
            .await
            .expect("release storage child probe");
        finalization_fence
            .rollback()
            .await
            .expect("release finalization fence");

        let outcome = timeout(Duration::from_secs(5), deletion)
            .await
            .expect("delete resumes after finalization fence")
            .expect("delete task")
            .expect("delete managed artifact");
        assert_eq!(outcome.execution_outputs_tombstoned, 1);
    }

    #[tokio::test]
    async fn managed_output_finalization_fence_precedes_tombstone_output_lock() {
        let Some(store) = connect_store().await else {
            return;
        };
        let seed = seed(store.pool()).await;
        let (_run_id, _artifact_id, output_id) = terminal_managed_run_artifact_and_output(
            &store,
            &seed,
            "output-tombstone-order",
            &"b".repeat(64),
        )
        .await;

        let mut finalization_fence = store
            .pool()
            .begin()
            .await
            .expect("begin finalization fence");
        athena_core_control_service::store::storage_usage::lock_team_storage_usage_tx(
            &mut finalization_fence,
            seed.team_id,
        )
        .await
        .expect("lock managed finalization fence");

        let application_name = format!("output-delete-team-{}", Uuid::new_v4().simple());
        let delete_store = PgCoreControlStore::new(connect_named_pool(&application_name).await);
        let tombstone = tokio::spawn(async move {
            delete_store
                .tombstone_execution_outputs(
                    &request_id("output-tombstone-lock-order"),
                    vec![output_id],
                    "lock_order_test".to_string(),
                )
                .await
        });
        wait_for_database_lock(store.pool(), &application_name).await;

        let mut output_probe = store.pool().begin().await.expect("begin output probe");
        timeout(
            Duration::from_secs(1),
            sqlx::query_scalar!(
                "SELECT id AS \"id!\" FROM execution_outputs WHERE id = $1 FOR UPDATE",
                output_id,
            )
            .fetch_one(&mut *output_probe),
        )
        .await
        .expect("tombstone waiting on team storage must not hold the output")
        .expect("lock output probe");
        output_probe.rollback().await.expect("release output probe");
        finalization_fence
            .rollback()
            .await
            .expect("release finalization fence");

        let outcome = timeout(Duration::from_secs(5), tombstone)
            .await
            .expect("tombstone resumes after finalization fence")
            .expect("tombstone task")
            .expect("tombstone managed output");
        assert_eq!(outcome.tombstoned_count, 1);
    }

    #[tokio::test]
    async fn managed_finalization_fence_precedes_run_storage_child_locks_in_deletion() {
        let Some(store) = connect_store().await else {
            return;
        };
        let seed = seed(store.pool()).await;
        let (run_id, artifact_id, output_id) = terminal_managed_run_artifact_and_output(
            &store,
            &seed,
            "run-delete-order",
            &"c".repeat(64),
        )
        .await;

        let mut finalization_fence = store
            .pool()
            .begin()
            .await
            .expect("begin finalization fence");
        athena_core_control_service::store::storage_usage::lock_team_storage_usage_tx(
            &mut finalization_fence,
            seed.team_id,
        )
        .await
        .expect("lock managed finalization fence");

        let application_name = format!("run-delete-team-{}", Uuid::new_v4().simple());
        let delete_store = PgCoreControlStore::new(connect_named_pool(&application_name).await);
        let deletion = tokio::spawn(async move {
            delete_store
                .delete_run(&request_id("run-storage-lock-order"), run_id)
                .await
        });
        wait_for_database_lock(store.pool(), &application_name).await;

        let mut child_probe = store
            .pool()
            .begin()
            .await
            .expect("begin storage child probe");
        timeout(
            Duration::from_secs(1),
            sqlx::query_scalar!(
                "SELECT id AS \"id!\" FROM artifacts WHERE id = $1 FOR UPDATE",
                artifact_id,
            )
            .fetch_one(&mut *child_probe),
        )
        .await
        .expect("Run deletion waiting on team storage must not hold an Artifact")
        .expect("lock Artifact probe");
        timeout(
            Duration::from_secs(1),
            sqlx::query_scalar!(
                "SELECT id AS \"id!\" FROM execution_outputs WHERE id = $1 FOR UPDATE",
                output_id,
            )
            .fetch_one(&mut *child_probe),
        )
        .await
        .expect("Run deletion waiting on team storage must not hold an output")
        .expect("lock output probe");
        child_probe
            .rollback()
            .await
            .expect("release storage child probe");
        finalization_fence
            .rollback()
            .await
            .expect("release finalization fence");

        timeout(Duration::from_secs(5), deletion)
            .await
            .expect("Run deletion resumes after finalization fence")
            .expect("Run deletion task")
            .expect("delete managed Run");
    }

    #[tokio::test]
    async fn run_input_upload_is_owned_once_retained_by_gc_and_released_on_deletion() {
        let Some(store) = connect_store().await else {
            return;
        };
        let seed = seed(store.pool()).await;
        let registration = registration_for_owner(
            store.pool(),
            ArtifactUploadOwner::User(seed.user_id),
            seed.lab_id,
            None,
            None,
            &"6".repeat(64),
        )
        .await;
        let ArtifactStorageRegistration::Managed { upload } = registration.storage else {
            unreachable!()
        };
        let lineage = vec![RunInputLineageCreate {
            input_path: "/dataset/payload".into(),
            source_execution_output_id: None,
            artifact_id: None,
            upload_id: Some(upload.upload_id),
        }];
        let key = format!("run-input-{}", Uuid::new_v4());
        let parent = create_run(&store, &seed, default_plan()).await;
        start_run(&store, parent.run_id, "upload-owner-parent").await;
        let action = activate_action_attempt(
            &store,
            &seed,
            parent.run_id,
            "node-a",
            "upload-owner-action",
            Vec::new(),
        )
        .await;
        let wrong_owner = prepared_public_launch(
            &seed,
            &format!("{key}-wrong-owner"),
            &"f".repeat(64),
            Some(action),
            lineage.clone(),
        );
        assert!(matches!(
            store
                .create_prepared_run(&request_id("upload-wrong-owner"), wrong_owner)
                .await,
            Err(StoreError::NotFound {
                entity: "ArtifactUpload",
                ..
            })
        ));
        let create = prepared_public_launch(&seed, &key, &"d".repeat(64), None, lineage.clone());
        let admitted = store
            .create_prepared_run(&request_id("upload-run"), create.clone())
            .await
            .unwrap();
        let run_id = admitted.run_id;
        let replay = store
            .create_prepared_run(&request_id("upload-run-replay"), create)
            .await
            .unwrap();
        assert_eq!(replay.run_id, run_id);
        assert_eq!(
            blob_state(store.pool(), seed.lab_id, &"6".repeat(64)).await,
            Some((1, false))
        );
        let duplicate = prepared_public_launch(
            &seed,
            &format!("{key}-different"),
            &"e".repeat(64),
            None,
            lineage,
        );
        assert!(store
            .create_prepared_run(&request_id("upload-run-double-owner"), duplicate)
            .await
            .is_err());
        sqlx::query!(
            "UPDATE managed_artifact_blobs SET ref_count = 0, gc_pending_at = now() WHERE lab_id = $1 AND content_hash = $2",
            seed.lab_id, &"6".repeat(64),
        ).execute(store.pool()).await.unwrap();
        assert!(
            claim_managed_blob_gc(store.pool(), seed.lab_id, &"6".repeat(64))
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(
            blob_state(store.pool(), seed.lab_id, &"6".repeat(64)).await,
            Some((1, false))
        );
        start_run(&store, run_id, "upload-run-start").await;
        store
            .transition_run_status(
                &request_id("upload-run-finish"),
                run_id,
                RunStatus::Running,
                RunStatus::Succeeded,
                None,
            )
            .await
            .unwrap();
        drain_run_policy(&store, run_id).await;
        store
            .delete_run(&request_id("upload-run-delete"), run_id)
            .await
            .unwrap();
        assert_eq!(
            blob_state(store.pool(), seed.lab_id, &"6".repeat(64)).await,
            Some((0, true))
        );
    }

    #[tokio::test]
    async fn upload_reservation_uses_canonical_keys_and_claimed_promotion() {
        let Some(store) = connect_store().await else {
            return;
        };
        let seed = seed(store.pool()).await;
        let hash = "a".repeat(64);
        let upload_id = Uuid::new_v4();
        let owner = ArtifactUploadOwner::User(seed.user_id);
        let reserved = reserve_upload_session(
            store.pool(),
            Some(authorization()),
            &UploadSessionCreate {
                upload_id,
                lab_id: seed.lab_id,
                content_hash: hash.clone(),
                size_bytes: 10,
                mime_type: None,
                owner,
            },
            StorageAdmissionPolicy::hard_cap(10).unwrap(),
        )
        .await
        .expect("reserve upload");
        assert_eq!(reserved.status, "pending");
        assert_eq!(
            reserved.blob_key,
            athena_data_plane::managed_blob_key(&seed.lab_id.to_string(), &hash)
        );
        assert_eq!(
            reserved.staging_key.as_deref(),
            Some(
                athena_data_plane::managed_artifact_upload_staging_key(&upload_id.to_string())
                    .as_str()
            )
        );

        let claim = claim_upload_promotion(store.pool(), Some(authorization()), upload_id, owner)
            .await
            .expect("claim promotion");
        assert!(claim.promotion_required);
        complete_upload_promotion(
            store.pool(),
            Some(authorization()),
            upload_id,
            owner,
            claim.claim_id.expect("claim id"),
        )
        .await
        .expect("complete promotion");
        let status: String = sqlx::query_scalar!(
            "SELECT status FROM artifact_uploads WHERE id = $1",
            upload_id
        )
        .fetch_one(store.pool())
        .await
        .expect("upload status");
        assert_eq!(status, "uploaded");
    }

    #[tokio::test]
    async fn finalized_upload_retains_staging_evidence_until_claimed_cleanup_completes() {
        let Some(store) = connect_store().await else {
            return;
        };
        let seed = seed(store.pool()).await;
        let content_hash = "d".repeat(64);
        let upload_id = Uuid::new_v4();
        let blob_key = athena_data_plane::managed_blob_key(&seed.lab_id.to_string(), &content_hash);
        let staging_key =
            athena_data_plane::managed_artifact_upload_staging_key(&upload_id.to_string());
        sqlx::query!(
            "INSERT INTO artifact_uploads \
                 (id, lab_id, expected_content_hash, expected_size_bytes, blob_key, \
                  staging_key, status, owner_kind, created_by, created_at, finalized_at) \
             VALUES ($1, $2, $3, 10, $4, $5, 'finalized', 'user', $6, now(), now())",
            upload_id,
            seed.lab_id,
            &content_hash,
            &blob_key,
            &staging_key,
            seed.user_id
        )
        .execute(store.pool())
        .await
        .expect("seed finalized upload");

        let cutoff = chrono::Utc::now() - chrono::Duration::hours(1);
        let candidates = artifact_upload_cleanup_candidate_ids(store.pool(), cutoff, None, 32)
            .await
            .expect("list upload cleanup candidates");
        assert!(candidates.contains(&upload_id));
        let claim = claim_artifact_upload_cleanup(
            store.pool(),
            upload_id,
            cutoff,
            chrono::Utc::now() + chrono::Duration::minutes(5),
        )
        .await
        .expect("claim finalized staging cleanup")
        .expect("finalized staging cleanup candidate");
        assert_eq!(claim.kind, ArtifactUploadCleanupKind::FinalizedStaging);
        assert_eq!(claim.staging_key.as_deref(), Some(staging_key.as_str()));
        assert!(claim.final_blob_key.is_none());

        let claimed: (String, Option<String>, Option<Uuid>) =
            athena_core_control_service::query_as_checked!(
                "SELECT status, staging_key, promotion_claim_id \
             FROM artifact_uploads WHERE id = $1",
                upload_id
            )
            .fetch_one(store.pool())
            .await
            .expect("claimed finalized upload");
        assert_eq!(claimed.0, "finalized");
        assert_eq!(claimed.1.as_deref(), Some(staging_key.as_str()));
        assert_eq!(claimed.2, Some(claim.claim_id));

        assert!(complete_artifact_upload_cleanup(store.pool(), &claim)
            .await
            .expect("complete finalized staging cleanup"));
        let completed: (
            String,
            Option<String>,
            Option<Uuid>,
            Option<chrono::DateTime<chrono::Utc>>,
        ) = athena_core_control_service::query_as_checked!(
            "SELECT status, staging_key, promotion_claim_id, promotion_claim_expires_at \
                 FROM artifact_uploads WHERE id = $1",
            upload_id
        )
        .fetch_one(store.pool())
        .await
        .expect("completed finalized upload");
        assert_eq!(completed, ("finalized".to_string(), None, None, None));
    }

    #[tokio::test]
    async fn orphan_final_cleanup_survives_promoting_to_abandoning_claim_retry() {
        let Some(store) = connect_store().await else {
            return;
        };
        let seed = seed(store.pool()).await;
        let cutoff = chrono::Utc::now() - chrono::Duration::hours(1);

        let uploaded_hash = "e".repeat(64);
        let uploaded_id = Uuid::new_v4();
        let uploaded_blob_key =
            athena_data_plane::managed_blob_key(&seed.lab_id.to_string(), &uploaded_hash);
        sqlx::query!(
            "INSERT INTO artifact_uploads \
                 (id, lab_id, expected_content_hash, expected_size_bytes, blob_key, status, \
                  owner_kind, created_by, created_at, uploaded_at) \
             VALUES ($1, $2, $3, 10, $4, 'uploaded', 'user', $5, \
                     now() - interval '2 hours', now() - interval '2 hours')",
            uploaded_id,
            seed.lab_id,
            &uploaded_hash,
            &uploaded_blob_key,
            seed.user_id
        )
        .execute(store.pool())
        .await
        .expect("seed uploaded orphan");
        let uploaded_claim = claim_artifact_upload_cleanup(
            store.pool(),
            uploaded_id,
            cutoff,
            chrono::Utc::now() + chrono::Duration::minutes(5),
        )
        .await
        .expect("claim uploaded orphan")
        .expect("uploaded cleanup candidate");
        assert_eq!(uploaded_claim.kind, ArtifactUploadCleanupKind::Abandon);
        assert_eq!(
            uploaded_claim.final_blob_key.as_deref(),
            Some(uploaded_blob_key.as_str())
        );
        complete_artifact_upload_cleanup(store.pool(), &uploaded_claim)
            .await
            .expect("complete uploaded cleanup");

        // With two stale sessions for one content identity, the first claimant
        // must leave the final object for the still-publishable sibling. Once
        // that sibling is also durably abandoning, it becomes the final-object
        // deleter; concurrent cleanup cannot leave an ownerless blob behind.
        let shared_hash = "1".repeat(64);
        let shared_blob_key =
            athena_data_plane::managed_blob_key(&seed.lab_id.to_string(), &shared_hash);
        let first_shared_id = Uuid::new_v4();
        let second_shared_id = Uuid::new_v4();
        for upload_id in [first_shared_id, second_shared_id] {
            sqlx::query!(
                "INSERT INTO artifact_uploads \
                     (id, lab_id, expected_content_hash, expected_size_bytes, blob_key, status, \
                      owner_kind, created_by, created_at, uploaded_at) \
                 VALUES ($1, $2, $3, 10, $4, 'uploaded', 'user', $5, \
                         now() - interval '2 hours', now() - interval '2 hours')",
                upload_id,
                seed.lab_id,
                &shared_hash,
                &shared_blob_key,
                seed.user_id
            )
            .execute(store.pool())
            .await
            .expect("seed shared uploaded orphan");
        }
        let first_shared_claim = claim_artifact_upload_cleanup(
            store.pool(),
            first_shared_id,
            cutoff,
            chrono::Utc::now() + chrono::Duration::minutes(5),
        )
        .await
        .expect("claim first shared orphan")
        .expect("first shared cleanup candidate");
        assert!(first_shared_claim.final_blob_key.is_none());
        let second_shared_claim = claim_artifact_upload_cleanup(
            store.pool(),
            second_shared_id,
            cutoff,
            chrono::Utc::now() + chrono::Duration::minutes(5),
        )
        .await
        .expect("claim second shared orphan")
        .expect("second shared cleanup candidate");
        assert_eq!(
            second_shared_claim.final_blob_key.as_deref(),
            Some(shared_blob_key.as_str())
        );
        complete_artifact_upload_cleanup(store.pool(), &first_shared_claim)
            .await
            .expect("complete first shared cleanup");
        complete_artifact_upload_cleanup(store.pool(), &second_shared_claim)
            .await
            .expect("complete second shared cleanup");

        let promoting_hash = "f".repeat(64);
        let promoting_id = Uuid::new_v4();
        let promoting_blob_key =
            athena_data_plane::managed_blob_key(&seed.lab_id.to_string(), &promoting_hash);
        sqlx::query!(
            "INSERT INTO artifact_uploads \
                 (id, lab_id, expected_content_hash, expected_size_bytes, blob_key, status, \
                  owner_kind, created_by, created_at, promotion_claim_id, \
                  promotion_claim_expires_at) \
             VALUES ($1, $2, $3, 10, $4, 'promoting', 'user', $5, \
                     now() - interval '2 hours', $6, now() - interval '1 minute')",
            promoting_id,
            seed.lab_id,
            &promoting_hash,
            &promoting_blob_key,
            seed.user_id,
            Uuid::new_v4()
        )
        .execute(store.pool())
        .await
        .expect("seed expired promotion");

        let first_claim = claim_artifact_upload_cleanup(
            store.pool(),
            promoting_id,
            cutoff,
            chrono::Utc::now() + chrono::Duration::minutes(5),
        )
        .await
        .expect("claim expired promotion")
        .expect("expired promotion candidate");
        assert_eq!(first_claim.kind, ArtifactUploadCleanupKind::Abandon);
        assert_eq!(
            first_claim.final_blob_key.as_deref(),
            Some(promoting_blob_key.as_str())
        );

        // Simulate remote cleanup or DB finalization failing until the durable
        // abandoning claim expires. The successor must inherit the same final
        // object deletion obligation rather than leaking the promoted bytes.
        sqlx::query!(
            "UPDATE artifact_uploads SET promotion_claim_expires_at = now() - interval '1 minute' \
             WHERE id = $1",
            promoting_id
        )
        .execute(store.pool())
        .await
        .expect("expire first cleanup claim");
        let retry_claim = claim_artifact_upload_cleanup(
            store.pool(),
            promoting_id,
            cutoff,
            chrono::Utc::now() + chrono::Duration::minutes(5),
        )
        .await
        .expect("reclaim abandoned promotion")
        .expect("expired abandoning candidate");
        assert_eq!(retry_claim.kind, ArtifactUploadCleanupKind::Abandon);
        assert_eq!(
            retry_claim.final_blob_key.as_deref(),
            Some(promoting_blob_key.as_str())
        );
        complete_artifact_upload_cleanup(store.pool(), &retry_claim)
            .await
            .expect("complete retried cleanup");
        let status: String = sqlx::query_scalar!(
            "SELECT status FROM artifact_uploads WHERE id = $1",
            promoting_id
        )
        .fetch_one(store.pool())
        .await
        .expect("promoting cleanup status");
        assert_eq!(status, "abandoned");
    }

    #[tokio::test]
    async fn registration_dedups_per_attempt_and_tracks_references() {
        let Some(store) = connect_store().await else {
            return;
        };
        let seed = seed(store.pool()).await;
        let hash = "b".repeat(64);
        let run_id = create_run(&store, &seed, default_plan()).await.run_id;

        // First write: artifact + blob row (ref 1) + team accounting.
        let first = register_artifact(
            store.pool(),
            Some(authorization()),
            &registration(
                store.pool(),
                seed.user_id,
                seed.lab_id,
                Some(run_id),
                Some("node-a"),
                &hash,
                true,
            )
            .await,
        )
        .await
        .expect("register");
        assert!(first.inserted);
        assert_eq!(
            blob_state(store.pool(), seed.lab_id, &hash).await,
            Some((1, false))
        );

        // Same (hash, run, node): dedup returns the existing artifact and
        // does NOT bump the ref count.
        let dedup = register_artifact(
            store.pool(),
            Some(authorization()),
            &registration(
                store.pool(),
                seed.user_id,
                seed.lab_id,
                Some(run_id),
                Some("node-a"),
                &hash,
                true,
            )
            .await,
        )
        .await
        .expect("register");
        assert!(!dedup.inserted);
        assert_eq!(dedup.artifact_id, first.artifact_id);
        assert_eq!(
            blob_state(store.pool(), seed.lab_id, &hash).await,
            Some((1, false))
        );

        // Different node, same bytes: new artifact, ref count 2.
        let second = register_artifact(
            store.pool(),
            Some(authorization()),
            &registration(
                store.pool(),
                seed.user_id,
                seed.lab_id,
                Some(run_id),
                Some("node-b"),
                &hash,
                false,
            )
            .await,
        )
        .await
        .expect("register");
        assert!(second.inserted);
        assert_ne!(second.artifact_id, first.artifact_id);
        assert_eq!(
            blob_state(store.pool(), seed.lab_id, &hash).await,
            Some((2, false))
        );
    }

    #[tokio::test]
    async fn reused_managed_output_survives_producer_and_owns_its_blob_reference() {
        let Some(store) = connect_store().await else {
            return;
        };
        let seed = seed(store.pool()).await;
        let hash = "e".repeat(64);
        let empty_plan = xt::workflow(std::collections::BTreeMap::new());
        let source_run_id = create_run(&store, &seed, empty_plan.clone()).await.run_id;
        let target_run_id = create_run(&store, &seed, empty_plan).await.run_id;
        let source_artifact = register_artifact(
            store.pool(),
            Some(authorization()),
            &registration(
                store.pool(),
                seed.user_id,
                seed.lab_id,
                Some(source_run_id),
                Some(RUN_OUTPUT_NODE_ID),
                &hash,
                true,
            )
            .await,
        )
        .await
        .expect("register source managed artifact");
        let source_output = store
            .create_execution_output(
                &request_id("managed-reuse-source-output"),
                ExecutionOutputCreate {
                    owner: ExecutionOutputOwner::Run,
                    lab_id: seed.lab_id,
                    run_id: source_run_id,
                    node_id: RUN_OUTPUT_NODE_ID.to_string(),
                    output_name: "result".to_string(),
                    resolution_origin: "executed".to_string(),
                    effective_cache_key: Some("managed-reuse".to_string()),
                    output_generation_id: Uuid::new_v4(),

                    name: Some("result.bin".to_string()),
                    tags: Vec::new(),
                    metadata: serde_json::json!({}),

                    source_execution_output_id: None,
                    code_sha: None,
                    value: LogicalValue::BlobRef(BlobRef {
                        blob_id: format!("sha256:{}", hash.clone()),
                        content_digest: hash.clone(),
                        size_bytes: 1_024,
                        media_type: Some("application/octet-stream".to_string()),
                        codec: Some("bytes".to_string()),
                    }),
                    blob_sources: BTreeMap::from([(
                        "".into(),
                        ManagedExecutionOutputSource::Artifact {
                            artifact_id: source_artifact.artifact_id,
                        },
                    )]),
                },
            )
            .await
            .expect("create source managed execution output")
            .output;
        assert_eq!(
            blob_state(store.pool(), seed.lab_id, &hash).await,
            Some((2, false)),
            "the source run owns one artifact and one data-output reference"
        );

        let target_output = store
            .clone_execution_output(
                &request_id("managed-reuse-target-output"),
                source_output.execution_output_id,
                ExecutionOutputTarget {
                    owner: ExecutionOutputOwner::Run,
                    lab_id: seed.lab_id,
                    run_id: target_run_id,
                    node_id: RUN_OUTPUT_NODE_ID.to_string(),
                    output_name: "result".to_string(),
                    resolution_origin: "cached".to_string(),
                    effective_cache_key: Some("managed-reuse".to_string()),
                    code_sha: None,
                },
            )
            .await
            .expect("clone managed output into target run")
            .output;
        assert_eq!(
            target_output
                .references
                .iter()
                .find_map(|reference| reference.artifact_id),
            source_output
                .references
                .iter()
                .find_map(|reference| reference.artifact_id)
        );
        assert_eq!(
            target_output.source_execution_output_id,
            Some(source_output.execution_output_id)
        );
        assert_eq!(
            blob_state(store.pool(), seed.lab_id, &hash).await,
            Some((3, false)),
            "one producer artifact and two data-output references"
        );

        store
            .transition_run_status(
                &request_id("managed-reuse-source-terminal"),
                source_run_id,
                RunStatus::Created,
                RunStatus::Killed,
                None,
            )
            .await
            .expect("terminalize managed reuse source");
        drain_run_policy(&store, source_run_id).await;
        store
            .delete_run(&request_id("managed-reuse-source-delete"), source_run_id)
            .await
            .expect("delete producer and retain its referenced artifact");
        let surviving_target = store
            .get_execution_output(target_output.execution_output_id)
            .await
            .expect("target managed output survives source deletion");
        assert_eq!(
            surviving_target.source_execution_output_id,
            Some(source_output.execution_output_id)
        );
        assert_eq!(
            surviving_target
                .references
                .iter()
                .find_map(|reference| reference.artifact_id),
            target_output
                .references
                .iter()
                .find_map(|reference| reference.artifact_id)
        );
        assert_eq!(
            blob_state(store.pool(), seed.lab_id, &hash).await,
            Some((2, false)),
            "the retained artifact and consumer output still own their content"
        );

        store
            .transition_run_status(
                &request_id("managed-reuse-target-terminal"),
                target_run_id,
                RunStatus::Created,
                RunStatus::Killed,
                None,
            )
            .await
            .expect("terminalize managed reuse target");
        drain_run_policy(&store, target_run_id).await;
        store
            .delete_run(&request_id("managed-reuse-target-delete"), target_run_id)
            .await
            .expect("delete managed reuse target");
        assert_eq!(
            blob_state(store.pool(), seed.lab_id, &hash).await,
            Some((0, true)),
            "the blob becomes collectable only after the final target references disappear"
        );
    }

    #[tokio::test]
    async fn registration_rejects_a_run_from_another_lab_before_identity_lookup() {
        let Some(store) = connect_store().await else {
            return;
        };
        let caller = seed(store.pool()).await;
        let owner = seed(store.pool()).await;
        let hash = "4".repeat(64);
        let owner_run_id = create_run(&store, &owner, default_plan()).await.run_id;
        let owner_artifact = register_artifact(
            store.pool(),
            Some(authorization()),
            &registration(
                store.pool(),
                owner.user_id,
                owner.lab_id,
                Some(owner_run_id),
                Some("foreign-node"),
                &hash,
                true,
            )
            .await,
        )
        .await
        .expect("seed owner artifact");
        let before_managed = managed_blob_bytes(store.pool(), caller.lab_id).await;

        let result = register_artifact(
            store.pool(),
            Some(authorization()),
            &registration(
                store.pool(),
                caller.user_id,
                caller.lab_id,
                Some(owner_run_id),
                Some("foreign-node"),
                &hash,
                true,
            )
            .await,
        )
        .await;
        assert!(matches!(result, Err(StoreError::Forbidden(_))));

        let caller_artifacts: i64 = sqlx::query_scalar!(
            "SELECT COUNT(*)::bigint AS \"value!\" FROM artifacts WHERE lab_id = $1",
            caller.lab_id
        )
        .fetch_one(store.pool())
        .await
        .expect("caller artifact count");
        let owner_artifacts: Vec<Uuid> = sqlx::query_scalar!(
            "SELECT id FROM artifacts WHERE run_id = $1 AND node_id = 'foreign-node'",
            owner_run_id
        )
        .fetch_all(store.pool())
        .await
        .expect("owner artifacts");
        let owner_events: i64 = sqlx::query_scalar!(
            "SELECT COUNT(*)::bigint AS \"value!\" FROM events \
             WHERE run_id = $1 AND event_type = 'artifact_written'",
            owner_run_id
        )
        .fetch_one(store.pool())
        .await
        .expect("owner event count");
        assert_eq!(caller_artifacts, 0);
        assert_eq!(owner_artifacts, vec![owner_artifact.artifact_id]);
        assert_eq!(owner_events, 1);
        assert_eq!(
            managed_blob_bytes(store.pool(), caller.lab_id).await,
            before_managed
        );
    }

    #[tokio::test]
    async fn artifact_lineage_follows_exact_producing_attempt_and_deduplicates_bytes() {
        let Some(store) = connect_store().await else {
            return;
        };
        let seed = seed(store.pool()).await;
        let run = create_run(&store, &seed, default_plan()).await;
        let input = register_artifact(
            store.pool(),
            Some(authorization()),
            &registration(
                store.pool(),
                seed.user_id,
                seed.lab_id,
                None,
                None,
                &"1".repeat(64),
                true,
            )
            .await,
        )
        .await
        .unwrap();
        let first_attempt = create_attempt(&store, run.run_id, "node-a").await;
        let second_attempt_id = Uuid::new_v4();
        sqlx::query!(
            r#"INSERT INTO execution_attempts
               (id, execution_plan_id, run_id, node_id, attempt_number, status, resolution,
                execution_backend, queue_timeout_s, priority, system_retry_count,
                system_retry_limit, runner_reconnect_grace_s, placement_failures)
               SELECT $2, execution_plan_id, run_id, node_id, 2, 'pending', resolution,
                      execution_backend, queue_timeout_s, priority, 0,
                      system_retry_limit, runner_reconnect_grace_s, placement_failures
               FROM execution_attempts WHERE id = $1"#,
            first_attempt.execution_attempt_id,
            second_attempt_id,
        )
        .execute(store.pool())
        .await
        .unwrap();
        use athena_core_control::{
            logical_value::{ArtifactRef, LogicalValue, ObjectField},
            runtime_input::RuntimeInput,
        };
        let reference = LogicalValue::ArtifactRef(ArtifactRef {
            artifact_id: input.artifact_id.to_string(),
            name: None,
            external_uri: None,
            content: None,
        });
        let nested = RuntimeInput::Object(vec![(
            "checkpoints".into(),
            RuntimeInput::List(vec![
                RuntimeInput::NewValue(LogicalValue::Object(vec![ObjectField {
                    name: "checkpoint".into(),
                    value: reference.clone(),
                }])),
                RuntimeInput::NewValue(reference),
            ]),
        )]);
        for attempt_id in [first_attempt.execution_attempt_id, second_attempt_id] {
            let mut update = placement_update();
            update.node_inputs =
                Some(serde_json::to_value(BTreeMap::from([("inputs", nested.clone())])).unwrap());
            store
                .mark_attempt_pending_placement(
                    &request_id("artifact-inputs"),
                    attempt_id,
                    seed.compute_pool_id,
                    update,
                )
                .await
                .unwrap();
            assert_eq!(
                store
                    .get_attempt(attempt_id)
                    .await
                    .unwrap()
                    .input_artifact_ids,
                vec![input.artifact_id.to_string()]
            );
        }
        let mut ids = Vec::new();
        for (attempt, node) in [
            (first_attempt.execution_attempt_id, "node-a"),
            (second_attempt_id, "node-a"),
        ] {
            let registration = registration_for_owner(
                store.pool(),
                ArtifactUploadOwner::Attempt(attempt),
                seed.lab_id,
                Some(run.run_id),
                Some(node),
                &"2".repeat(64),
            )
            .await;
            let first = register_artifact(store.pool(), Some(authorization()), &registration)
                .await
                .unwrap();
            let replay = register_artifact(store.pool(), Some(authorization()), &registration)
                .await
                .unwrap();
            assert_eq!(first.artifact_id, replay.artifact_id);
            assert!(!replay.inserted);
            let lineage =
                athena_core_control_service::store::artifact_lineage::get_artifact_lineage(
                    store.pool(),
                    first.artifact_id,
                )
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                lineage
                    .inputs
                    .iter()
                    .map(|input| input.id)
                    .collect::<Vec<_>>(),
                vec![input.artifact_id]
            );
            ids.push(first.artifact_id);
        }
        assert_ne!(ids[0], ids[1]);
        let lineage = athena_core_control_service::store::artifact_lineage::get_artifact_lineage(
            store.pool(),
            input.artifact_id,
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(
            lineage
                .outputs
                .iter()
                .map(|output| output.id)
                .collect::<BTreeSet<_>>(),
            ids.into_iter().collect()
        );
        let blob_count = sqlx::query_scalar!(
            "SELECT COUNT(*) FROM managed_artifact_blobs WHERE lab_id = $1 AND content_hash = $2",
            seed.lab_id,
            "2".repeat(64),
        )
        .fetch_one(store.pool())
        .await
        .unwrap();
        assert_eq!(blob_count, Some(1));
    }

    #[tokio::test]
    async fn external_registration_enforces_provider_ownership_type_and_uri_scheme() {
        let Some(store) = connect_store().await else {
            return;
        };
        let caller = seed(store.pool()).await;
        let other = seed(store.pool()).await;
        let run_id = create_run(&store, &caller, default_plan()).await.run_id;
        let foreign_provider = create_s3_provider(store.pool(), other.lab_id).await;
        let wrong_type_provider = create_provider(store.pool(), caller.lab_id, "gcs").await;
        let s3_provider = create_s3_provider(store.pool(), caller.lab_id).await;
        let inactive_provider = create_s3_provider(store.pool(), caller.lab_id).await;
        sqlx::query!(
            "UPDATE provider_connections SET is_active = false WHERE id = $1",
            inactive_provider
        )
        .execute(store.pool())
        .await
        .expect("deactivate provider");
        let before_managed = managed_blob_bytes(store.pool(), caller.lab_id).await;

        let foreign = register_artifact(
            store.pool(),
            Some(authorization()),
            &external_registration(
                store.pool(),
                caller.lab_id,
                Some(run_id),
                Some("foreign-provider"),
                Some(&"3".repeat(64)),
                foreign_provider,
                "foreign-provider",
            )
            .await,
        )
        .await;
        assert!(matches!(foreign, Err(StoreError::Validation(_))));

        let wrong_type = register_artifact(
            store.pool(),
            Some(authorization()),
            &external_registration(
                store.pool(),
                caller.lab_id,
                Some(run_id),
                Some("wrong-type"),
                Some(&"2".repeat(64)),
                wrong_type_provider,
                "wrong-type",
            )
            .await,
        )
        .await;
        assert!(matches!(wrong_type, Err(StoreError::Validation(_))));

        let inactive = register_artifact(
            store.pool(),
            Some(authorization()),
            &external_registration(
                store.pool(),
                caller.lab_id,
                Some(run_id),
                Some("inactive-provider"),
                Some(&"0".repeat(64)),
                inactive_provider,
                "inactive-provider",
            )
            .await,
        )
        .await;
        assert!(matches!(inactive, Err(StoreError::Validation(_))));

        let mut wrong_uri = external_registration(
            store.pool(),
            caller.lab_id,
            Some(run_id),
            Some("wrong-uri"),
            Some(&"1".repeat(64)),
            s3_provider,
            "wrong-uri",
        )
        .await;
        if let ArtifactStorageRegistration::External { external_uri, .. } = &mut wrong_uri.storage {
            *external_uri = "gs://models/wrong-uri.bin".to_string();
        }
        let wrong_uri = register_artifact(store.pool(), Some(authorization()), &wrong_uri).await;
        assert!(matches!(wrong_uri, Err(StoreError::Validation(_))));

        let artifact_count: i64 = sqlx::query_scalar!(
            "SELECT COUNT(*)::bigint AS \"value!\" FROM artifacts WHERE lab_id = $1",
            caller.lab_id
        )
        .fetch_one(store.pool())
        .await
        .expect("artifact count");
        let event_count: i64 = sqlx::query_scalar!(
            "SELECT COUNT(*)::bigint AS \"value!\" FROM events \
             WHERE run_id = $1 AND event_type = 'artifact_written'",
            run_id
        )
        .fetch_one(store.pool())
        .await
        .expect("event count");
        assert_eq!(artifact_count, 0);
        assert_eq!(event_count, 0);
        assert_eq!(
            managed_blob_bytes(store.pool(), caller.lab_id).await,
            before_managed
        );
    }

    #[tokio::test]
    async fn concurrent_registration_converges_on_one_artifact_blob_and_charge() {
        let Some(store) = connect_store().await else {
            return;
        };
        let seed = seed(store.pool()).await;
        let hash = "9".repeat(64);
        let run_id = create_run(&store, &seed, default_plan()).await.run_id;
        let left = registration(
            store.pool(),
            seed.user_id,
            seed.lab_id,
            Some(run_id),
            Some("node-concurrent"),
            &hash,
            true,
        )
        .await;
        let right = registration(
            store.pool(),
            seed.user_id,
            seed.lab_id,
            Some(run_id),
            Some("node-concurrent"),
            &hash,
            true,
        )
        .await;

        let (left_id, right_id) = tokio::join!(
            register_artifact(store.pool(), Some(authorization()), &left),
            register_artifact(store.pool(), Some(authorization()), &right),
        );
        let left = left_id.expect("left registration");
        let right = right_id.expect("right registration");
        assert_eq!(left.artifact_id, right.artifact_id);
        assert_ne!(left.inserted, right.inserted);

        let artifact_count: i64 = sqlx::query_scalar!(
            "SELECT COUNT(*)::bigint AS \"value!\" FROM artifacts \
             WHERE content_hash = $1 AND run_id = $2 AND node_id = 'node-concurrent'",
            &hash,
            run_id
        )
        .fetch_one(store.pool())
        .await
        .expect("artifact count");
        assert_eq!(artifact_count, 1);
        assert_eq!(
            blob_state(store.pool(), seed.lab_id, &hash).await,
            Some((1, false))
        );

        let managed_bytes: i64 = sqlx::query_scalar!(
            "SELECT usage.managed_blob_bytes \
             FROM team_storage_usage usage \
             JOIN labs lab ON lab.team_id = usage.team_id \
             WHERE lab.id = $1",
            seed.lab_id
        )
        .fetch_one(store.pool())
        .await
        .expect("managed bytes");
        assert_eq!(managed_bytes, 1_024);
    }

    #[tokio::test]
    async fn concurrent_managed_reservations_cannot_exceed_the_team_storage_limit() {
        let Some(store) = connect_store().await else {
            return;
        };
        let seed = seed(store.pool()).await;
        let owner = ArtifactUploadOwner::User(seed.user_id);
        let left = UploadSessionCreate {
            upload_id: Uuid::new_v4(),
            lab_id: seed.lab_id,
            content_hash: "a".repeat(64),
            size_bytes: 1_024,
            mime_type: None,
            owner,
        };
        let right = UploadSessionCreate {
            upload_id: Uuid::new_v4(),
            lab_id: seed.lab_id,
            content_hash: "b".repeat(64),
            size_bytes: 1_024,
            mime_type: None,
            owner,
        };

        let (left, right) = tokio::join!(
            reserve_upload_session(
                store.pool(),
                Some(authorization()),
                &left,
                StorageAdmissionPolicy::hard_cap(1_024).unwrap(),
            ),
            reserve_upload_session(
                store.pool(),
                Some(authorization()),
                &right,
                StorageAdmissionPolicy::hard_cap(1_024).unwrap(),
            ),
        );
        let accepted = [&left, &right]
            .into_iter()
            .filter(|result| result.is_ok())
            .count();
        let rejected = [&left, &right]
            .into_iter()
            .filter(|result| matches!(result, Err(StoreError::Forbidden(_))))
            .count();
        assert_eq!(accepted, 1);
        assert_eq!(rejected, 1);

        let upload_count: i64 = sqlx::query_scalar!(
            "SELECT COUNT(*)::bigint AS \"value!\" FROM artifact_uploads \
             WHERE id = ANY($1) AND status = 'pending'",
            &[
                left.as_ref().map(|row| row.id).unwrap_or(Uuid::nil()),
                right.as_ref().map(|row| row.id).unwrap_or(Uuid::nil()),
            ]
        )
        .fetch_one(store.pool())
        .await
        .expect("quota reservation count");
        assert_eq!(upload_count, 1);
    }

    #[tokio::test]
    async fn external_registration_retries_preserve_first_metadata_and_full_projection() {
        let Some(store) = connect_store().await else {
            return;
        };
        let seed = seed(store.pool()).await;
        let run_id = create_run(&store, &seed, default_plan()).await.run_id;
        let provider_id = create_s3_provider(store.pool(), seed.lab_id).await;
        let hash = "8".repeat(64);
        let before_managed = managed_blob_bytes(store.pool(), seed.lab_id).await;

        let first_registration = external_registration(
            store.pool(),
            seed.lab_id,
            Some(run_id),
            Some("external-node"),
            Some(&hash),
            provider_id,
            "first",
        )
        .await;
        let first = register_artifact(store.pool(), Some(authorization()), &first_registration)
            .await
            .expect("first external registration");
        assert!(first.inserted);

        let retry_registration = external_registration(
            store.pool(),
            seed.lab_id,
            Some(run_id),
            Some("external-node"),
            Some(&hash),
            provider_id,
            "retry-metadata-must-not-win",
        )
        .await;
        let retry = register_artifact(store.pool(), Some(authorization()), &retry_registration)
            .await
            .expect("retry external registration");
        assert!(!retry.inserted);
        assert_eq!(retry.artifact_id, first.artifact_id);

        let projection: (String, String, Option<String>, Option<String>) =
            athena_core_control_service::query_as_checked!(
                "SELECT name, source_kind, external_uri, params_hash \
             FROM artifacts WHERE id = $1",
                first.artifact_id
            )
            .fetch_one(store.pool())
            .await
            .expect("artifact projection");
        assert_eq!(projection.0, "first");
        assert_eq!(projection.1, "external_s3");
        assert_eq!(projection.2.as_deref(), Some("s3://models/first.bin"));
        assert_eq!(projection.3.as_deref(), Some("params-v1"));
        assert_eq!(
            managed_blob_bytes(store.pool(), seed.lab_id).await,
            before_managed
        );
        let written_events: Vec<(Option<String>, Option<String>, serde_json::Value)> =
            athena_core_control_service::query_as_checked!(
                "SELECT event_name, node_id, payload FROM events \
                 WHERE run_id = $1 AND event_type = 'artifact_written' ORDER BY id",
                run_id
            )
            .fetch_all(store.pool())
            .await
            .expect("artifact-written events");
        assert_eq!(written_events.len(), 1);
        assert_eq!(written_events[0].0.as_deref(), Some("artifact/first"));
        assert_eq!(written_events[0].1.as_deref(), Some("external-node"));
        assert_eq!(
            written_events[0].2["artifact_id"],
            first.artifact_id.to_string()
        );
        assert_eq!(written_events[0].2["tags"], serde_json::json!(["external"]));
    }

    #[tokio::test]
    async fn concurrent_external_registration_converges_and_missing_identity_stays_distinct() {
        let Some(store) = connect_store().await else {
            return;
        };
        let seed = seed(store.pool()).await;
        let run_id = create_run(&store, &seed, default_plan()).await.run_id;
        let provider_id = create_s3_provider(store.pool(), seed.lab_id).await;
        let hash = "7".repeat(64);
        let registration = external_registration(
            store.pool(),
            seed.lab_id,
            Some(run_id),
            Some("concurrent-external"),
            Some(&hash),
            provider_id,
            "external",
        )
        .await;
        let (left, right) = tokio::join!(
            register_artifact(store.pool(), Some(authorization()), &registration),
            register_artifact(store.pool(), Some(authorization()), &registration),
        );
        let left = left.expect("left external registration");
        let right = right.expect("right external registration");
        assert_eq!(left.artifact_id, right.artifact_id);
        assert_ne!(left.inserted, right.inserted);

        let hashless = external_registration(
            store.pool(),
            seed.lab_id,
            Some(run_id),
            Some("hashless"),
            None,
            provider_id,
            "hashless",
        )
        .await;
        let first_hashless = register_artifact(store.pool(), Some(authorization()), &hashless)
            .await
            .expect("first hashless registration");
        let second_hashless = register_artifact(store.pool(), Some(authorization()), &hashless)
            .await
            .expect("second hashless registration");
        assert!(first_hashless.inserted);
        assert!(!second_hashless.inserted);
        assert_eq!(first_hashless.artifact_id, second_hashless.artifact_id);

        let runless = external_registration(
            store.pool(),
            seed.lab_id,
            None,
            Some("runless"),
            Some(&hash),
            provider_id,
            "runless",
        )
        .await;
        let first_runless = register_artifact(store.pool(), Some(authorization()), &runless)
            .await
            .expect("first runless registration");
        let second_runless = register_artifact(store.pool(), Some(authorization()), &runless)
            .await
            .expect("second runless registration");
        assert_ne!(first_runless.artifact_id, second_runless.artifact_id);
    }

    #[tokio::test]
    async fn failed_managed_blob_integrity_rolls_back_artifact_and_accounting() {
        let Some(store) = connect_store().await else {
            return;
        };
        let seed = seed(store.pool()).await;
        let run_id = create_run(&store, &seed, default_plan()).await.run_id;
        let hash = "6".repeat(64);
        let before_managed = managed_blob_bytes(store.pool(), seed.lab_id).await;
        let mut missing = registration(
            store.pool(),
            seed.user_id,
            seed.lab_id,
            Some(run_id),
            Some("missing-blob"),
            &hash,
            false,
        )
        .await;
        missing.storage = ArtifactStorageRegistration::Managed {
            upload: ManagedArtifactUpload {
                upload_id: Uuid::new_v4(),
                owner: ArtifactUploadOwner::User(seed.user_id),
            },
        };
        let result = register_artifact(store.pool(), Some(authorization()), &missing).await;
        assert!(matches!(
            result,
            Err(athena_core_control_service::store::StoreError::NotFound {
                entity: "ArtifactUpload",
                ..
            })
        ));
        let artifacts: i64 = sqlx::query_scalar!(
            "SELECT COUNT(*)::bigint AS \"value!\" FROM artifacts \
             WHERE content_hash = $1 AND run_id = $2 AND node_id = 'missing-blob'",
            &hash,
            run_id
        )
        .fetch_one(store.pool())
        .await
        .expect("artifact count");
        assert_eq!(artifacts, 0);
        assert_eq!(
            managed_blob_bytes(store.pool(), seed.lab_id).await,
            before_managed
        );
    }

    #[tokio::test]
    async fn artifact_registration_and_upload_finalization_roll_back_together() {
        let Some(store) = connect_store().await else {
            return;
        };
        let seed = seed(store.pool()).await;
        let run_id = create_run(&store, &seed, default_plan()).await.run_id;
        let hash = "5".repeat(64);
        let registration = registration(
            store.pool(),
            seed.user_id,
            seed.lab_id,
            Some(run_id),
            Some("atomic-upload"),
            &hash,
            true,
        )
        .await;
        let upload_id = match &registration.storage {
            ArtifactStorageRegistration::Managed { upload } => upload.upload_id,
            ArtifactStorageRegistration::External { .. } => unreachable!("fixture is managed"),
        };
        let before_managed = managed_blob_bytes(store.pool(), seed.lab_id).await;

        let mut tx = store.pool().begin().await.expect("begin transaction");
        register_artifact_tx(&mut tx, Some(authorization()), &registration)
            .await
            .expect("register in transaction");
        tx.rollback().await.expect("rollback transaction");

        let artifact_count: i64 = sqlx::query_scalar!(
            "SELECT COUNT(*)::bigint AS \"value!\" FROM artifacts \
             WHERE content_hash = $1 AND run_id = $2 AND node_id = 'atomic-upload'",
            &hash,
            run_id
        )
        .fetch_one(store.pool())
        .await
        .expect("artifact count");
        assert_eq!(artifact_count, 0);
        assert_eq!(blob_state(store.pool(), seed.lab_id, &hash).await, None);
        assert_eq!(
            managed_blob_bytes(store.pool(), seed.lab_id).await,
            before_managed
        );
        let status: String = sqlx::query_scalar!(
            "SELECT status FROM artifact_uploads WHERE id = $1",
            upload_id
        )
        .fetch_one(store.pool())
        .await
        .expect("upload status");
        assert_eq!(status, "uploaded");
    }

    #[tokio::test]
    async fn registration_without_tracking_requires_size_for_new_blobs() {
        let Some(store) = connect_store().await else {
            return;
        };
        let seed = seed(store.pool()).await;
        let hash = "c".repeat(64);
        let mut untracked = registration(
            store.pool(),
            seed.user_id,
            seed.lab_id,
            None,
            None,
            &hash,
            true,
        )
        .await;
        untracked.size_bytes = None;
        let result = register_artifact(store.pool(), Some(authorization()), &untracked).await;
        assert!(matches!(
            result,
            Err(athena_core_control_service::store::StoreError::Validation(
                _
            ))
        ));
    }

    #[tokio::test]
    async fn external_artifact_delete_removes_only_athena_metadata() {
        let Some(store) = connect_store().await else {
            return;
        };
        let seed = seed(store.pool()).await;
        let provider_id = create_s3_provider(store.pool(), seed.lab_id).await;
        let artifact_id = register_artifact(
            store.pool(),
            Some(authorization()),
            &external_registration(
                store.pool(),
                seed.lab_id,
                None,
                None,
                Some(&"5".repeat(64)),
                provider_id,
                "reference-only-delete",
            )
            .await,
        )
        .await
        .expect("register external artifact")
        .artifact_id;

        let preview = preview_artifact_delete(store.pool(), artifact_id)
            .await
            .expect("preview external artifact delete");
        assert_eq!(preview.managed_content_hash, None);
        assert_eq!(preview.managed_bytes_to_delete, 0);
        assert!(!preview.managed_bytes_shared);

        let deleted = delete_artifact(store.pool(), artifact_id, "test_external_delete")
            .await
            .expect("delete external artifact metadata");
        assert_eq!(deleted.plan.managed_content_hash, None);
        assert_eq!(deleted.plan.managed_bytes_to_delete, 0);
        assert!(!deleted.plan.managed_bytes_shared);
        assert!(matches!(
            preview_artifact_delete(store.pool(), artifact_id).await,
            Err(StoreError::NotFound { .. })
        ));
    }

    #[tokio::test]
    async fn delete_plan_reports_shared_then_last_managed_reference_exactly() {
        let Some(store) = connect_store().await else {
            return;
        };
        let seed = seed(store.pool()).await;
        let hash = "4".repeat(64);
        let first = register_artifact(
            store.pool(),
            Some(authorization()),
            &registration(
                store.pool(),
                seed.user_id,
                seed.lab_id,
                None,
                Some("first-shared-ref"),
                &hash,
                true,
            )
            .await,
        )
        .await
        .expect("register first ref")
        .artifact_id;
        let second = register_artifact(
            store.pool(),
            Some(authorization()),
            &registration(
                store.pool(),
                seed.user_id,
                seed.lab_id,
                None,
                Some("second-shared-ref"),
                &hash,
                true,
            )
            .await,
        )
        .await
        .expect("register second ref")
        .artifact_id;

        let shared = preview_artifact_delete(store.pool(), first)
            .await
            .expect("preview shared delete");
        assert!(shared.managed_bytes_shared);
        assert_eq!(shared.managed_bytes_to_delete, 0);

        let deleted = delete_artifact(store.pool(), first, "test_shared_preview")
            .await
            .expect("delete shared ref");
        assert!(deleted.plan.managed_bytes_shared);
        assert_eq!(deleted.plan.managed_bytes_to_delete, 0);

        let last = preview_artifact_delete(store.pool(), second)
            .await
            .expect("preview last delete");
        assert!(!last.managed_bytes_shared);
        assert_eq!(last.managed_bytes_to_delete, 1_024);

        let deleted = delete_artifact(store.pool(), second, "test_last_preview")
            .await
            .expect("delete last ref");
        assert!(!deleted.plan.managed_bytes_shared);
        assert_eq!(deleted.plan.managed_bytes_to_delete, 1_024);
    }

    #[tokio::test]
    async fn successful_runtime_call_outputs_preserve_pins_and_consumption_lifecycle() {
        let Some(store) = connect_store().await else {
            return;
        };
        let seed = seed(store.pool()).await;
        let run = create_run(&store, &seed, {
            let plan = xt::workflow(std::collections::BTreeMap::from([
                ("node-a".into(), {
                    let mut node = {
                        let mut node = xt::leaf("node-a");
                        if let ExecutableNodeKind::Leaf(leaf) = &mut node.kind {
                            leaf.output_names =
                                serde_json::from_value(serde_json::json!(["published"])).unwrap();
                        }
                        node
                    };
                    node.plan_node_id = "node-a".into();
                    node
                }),
                ("node-b".into(), xt::leaf("node-b")),
            ]));
            plan
        })
        .await;
        let run_id = run.run_id;
        let parent_attempt_id = create_attempt(&store, run_id, "node-a")
            .await
            .execution_attempt_id;
        create_attempt(&store, run_id, "node-b").await;
        store
            .mark_attempt_pending_placement(
                &request_id("runtime-output-grant-parent-placement"),
                parent_attempt_id,
                seed.compute_pool_id,
                placement_update(),
            )
            .await
            .expect("place runtime-output parent");
        start_run(&store, run_id, "runtime-output-grant-run").await;
        let dispatch_tag = "runtime-output-grant-parent";
        store
            .claim_attempt_dispatch(
                &request_id("runtime-output-grant-parent-claim"),
                parent_attempt_id,
                dispatch_claim(dispatch_tag, &seed),
            )
            .await
            .expect("claim runtime-output parent");
        store
            .transition_attempt_status(
                &request_id("runtime-output-grant-parent-running"),
                run_id,
                "node-a",
                1,
                AttemptStatus::Dispatched,
                AttemptStatus::Running,
                empty_status_update(),
            )
            .await
            .expect("start runtime-output parent");

        let source_call_id = Uuid::new_v4();
        let source_child_node_id = format!("runtime/{source_call_id}/source");
        let content_hash = "9".repeat(64);
        sqlx::query!(
            r#"
            INSERT INTO runtime_calls (
                id,
                parent_execution_attempt_id, run_id,
                call_key,
                request_hash,
                state,
                source,
                exact_code_ref,
                expected_output_names
            )
            VALUES (
                $1, $2, (SELECT run_id FROM execution_attempts WHERE id = $2), 'artifact-source', $3, 'pending',
                '{"kind":"block","block_key":"blocks/source.py:source"}'::jsonb,
                '{"repo_url":"example.test/store-fixture","commit_sha":"abc123"}'::jsonb,
                '["checkpoint"]'::jsonb
            )
            "#,
            source_call_id,
            parent_attempt_id,
            "8".repeat(64),
        )
        .execute(store.pool())
        .await
        .expect("seed pending runtime call");
        let mut source_child = initial_attempt_spec_with_output_names(
            &source_child_node_id,
            vec!["checkpoint".to_string()],
        );
        source_child.parent_node_id = Some("node-a".to_string());
        source_child.parent_attempt_id = Some(parent_attempt_id);
        let materialized = store
            .materialize_runtime_call_children(RuntimeCallChildrenMaterialize {
                runtime_call_id: source_call_id,
                expected_version: 1,
                child_root_node_id: source_child_node_id.clone(),
                child_attempts: vec![source_child],
                admission: athena_core_control_service::store::ExpansionAdmission {
                    max_state_bytes: 1_000_000,
                },
            })
            .await
            .expect("materialize canonical runtime-call child");
        let source_child_attempt_id = materialized.child_attempts[0].execution_attempt_id;
        let artifact_id = register_artifact(
            store.pool(),
            Some(authorization()),
            &registration_for_owner(
                store.pool(),
                ArtifactUploadOwner::Attempt(source_child_attempt_id),
                seed.lab_id,
                Some(run_id),
                Some(&source_child_node_id),
                &content_hash,
            )
            .await,
        )
        .await
        .expect("register canonical child-owned artifact")
        .artifact_id;
        store
            .mark_attempt_pending_placement(
                &request_id("runtime-output-grant-child-placement"),
                source_child_attempt_id,
                seed.compute_pool_id,
                placement_update(),
            )
            .await
            .expect("place canonical runtime-call child");
        drain_run_policy(&store, run_id).await;
        let source_child_dispatch_tag = "runtime-output-grant-child";
        store
            .claim_attempt_dispatch(
                &request_id("runtime-output-grant-child-claim"),
                source_child_attempt_id,
                dispatch_claim(source_child_dispatch_tag, &seed),
            )
            .await
            .expect("claim canonical runtime-call child");
        let child_completed = store
            .commit_attempt_callback(
                |output| output.value.validate("output"),
                &request_id("runtime-output-grant-child-complete"),
                AttemptCallbackCommit {
                    identity: action_callback_identity(
                        source_child_dispatch_tag,
                        source_child_attempt_id,
                        seed.compute_endpoint_id,
                        seed.compute_endpoint_backend_id,
                        seed.connection_generation,
                    ),
                    kind: RuntimeCallbackKind::BlockComplete,
                    completion: Some(BlockCompletion::Outputs {
                        outputs: BTreeMap::from([(
                            "checkpoint".to_string(),
                            LogicalValue::ArtifactRef(ArtifactRef {
                                artifact_id: artifact_id.to_string(),
                                name: None,
                                external_uri: None,
                                content: None,
                            }),
                        )]),
                    }),
                    failure: None,
                },
            )
            .await
            .expect("publish canonical child-owned artifact output");
        assert_eq!(
            child_completed
                .attempt
                .as_ref()
                .map(|attempt| attempt.status),
            Some(AttemptStatus::Succeeded)
        );
        let source_output_id = child_completed.outputs[0].execution_output_id;
        let reconciled = store
            .reconcile_runtime_call(RuntimeCallReconcile {
                runtime_call_id: source_call_id,
                expected_version: materialized.call.version,
                new_state: RuntimeCallState::Succeeded,
                child_root_node_id: None,
                outputs: BTreeMap::from([("checkpoint".to_string(), source_output_id)]),
                error_kind: None,
                error_message: None,
            })
            .await
            .expect("publish canonical child-owned runtime output");
        assert_eq!(
            reconciled.call.as_ref().map(|call| call.state),
            Some(RuntimeCallState::Succeeded)
        );

        assert!(matches!(
            preview_artifact_delete(store.pool(), artifact_id).await,
            Err(StoreError::Conflict(_))
        ));
        assert!(matches!(
            store
                .tombstone_execution_outputs(
                    &request_id("runtime-output-pin-tombstone"),
                    vec![source_output_id],
                    "runtime_output_pin".to_string(),
                )
                .await,
            Err(StoreError::Conflict(_))
        ));

        let action_match = ActionAttemptMatch {
            identity: ActionAttemptIdentity {
                execution_attempt_id: parent_attempt_id,
                compute_endpoint_id: seed.compute_endpoint_id,
                compute_endpoint_backend_id: seed.compute_endpoint_backend_id,

                dispatch_id: format!("dispatch-{dispatch_tag}"),
                capability: ActionAttemptCapability::new(format!("token-{dispatch_tag}"))
                    .expect("action capability"),
            },
            accepted_statuses: vec![AttemptStatus::Running],
        };
        store
            .consume_runtime_call(RuntimeCallActionRequest {
                action_match: action_match.clone(),
                call_key: "artifact-source".to_string(),
            })
            .await
            .expect("consume successful artifact output");

        let artifact_child = store
            .create_prepared_run(
                &request_id("runtime-output-grant-child-run"),
                prepared_public_launch(
                    &seed,
                    &format!("launch:runtime-artifact:{}", Uuid::new_v4()),
                    &"a".repeat(64),
                    Some(action_match.clone()),
                    vec![artifact_launch_input("/checkpoint", artifact_id)],
                ),
            )
            .await
            .expect("consuming parent may pass the artifact to an independent child Run");
        let child_lineage_artifact = sqlx::query_scalar!(
            "SELECT artifact_id \
             FROM run_input_lineage \
             WHERE run_id = $1 AND input_path = '/checkpoint'",
            artifact_child.run_id,
        )
        .fetch_one(store.pool())
        .await
        .expect("read consumed runtime artifact child lineage");
        assert_eq!(child_lineage_artifact, Some(artifact_id));
        start_run(
            &store,
            artifact_child.run_id,
            "runtime-output-grant-child-run-start",
        )
        .await;
        store
            .transition_run_status(
                &request_id("runtime-output-grant-child-run-complete"),
                artifact_child.run_id,
                RunStatus::Running,
                RunStatus::Succeeded,
                None,
            )
            .await
            .expect("terminal child Run releases its input pin");

        let authored_request = serde_json::json!({
            "source": {"kind": "block", "block_key": "blocks/consumer.py:consumer"},
            "exact_code_ref": {
                "repo_url": "example.test/store-fixture",
                "commit_sha": "abc123"
            },
            "inputs": {
                "checkpoint": {
                    "__artifact_ref__": true,
                    "artifact_id": artifact_id,
                }
            },
        });
        let consumer = store
            .create_runtime_call(RuntimeCallCreate {
                action_match: action_match.clone(),
                call_key: "artifact-consumer".to_string(),
                request_hash: athena_core_control::canonical_runtime_call_request_hash(
                    &authored_request,
                ),
                source: authored_request["source"].clone(),
                exact_code_ref: authored_request["exact_code_ref"].clone(),
                expected_output_names: Vec::new(),
                inputs: vec![RuntimeCallInputCreate {
                    input_name: "checkpoint".to_string(),
                    value: RuntimeInput::NewValue(LogicalValue::ArtifactRef(ArtifactRef {
                        artifact_id: artifact_id.to_string(),
                        name: Some("forged-name".to_string()),
                        external_uri: Some("file:///forged".to_string()),
                        content: None,
                    })),
                }],
            })
            .await
            .expect("consuming parent may reuse the artifact in a later runtime call");
        sqlx::query!(
            r#"
            UPDATE runtime_calls
            SET state = 'failed',
                updated_at = now()
            WHERE id = $1
            "#,
            consumer.call.runtime_call_id,
        )
        .execute(store.pool())
        .await
        .expect("terminalize dependent runtime call");
        store
            .consume_runtime_call(RuntimeCallActionRequest {
                action_match,
                call_key: "artifact-consumer".to_string(),
            })
            .await
            .expect("consume terminal dependent runtime call");
        let completed = store
            .commit_attempt_callback(
                |output| output.value.validate("output"),
                &request_id("runtime-output-grant-parent-complete"),
                AttemptCallbackCommit {
                    identity: action_callback_identity(
                        dispatch_tag,
                        parent_attempt_id,
                        seed.compute_endpoint_id,
                        seed.compute_endpoint_backend_id,
                        seed.connection_generation,
                    ),
                    kind: RuntimeCallbackKind::BlockComplete,
                    completion: Some(BlockCompletion::Outputs {
                        outputs: BTreeMap::from([(
                            "published".to_string(),
                            LogicalValue::ArtifactRef(ArtifactRef {
                                artifact_id: artifact_id.to_string(),
                                name: None,
                                external_uri: None,
                                content: None,
                            }),
                        )]),
                    }),
                    failure: None,
                },
            )
            .await
            .expect("publish consumed runtime output as the parent result");
        assert_eq!(
            completed.attempt.as_ref().map(|attempt| attempt.status),
            Some(AttemptStatus::Succeeded)
        );
        assert_eq!(completed.outputs.len(), 1);
        assert_eq!(
            completed.outputs[0].owner,
            ExecutionOutputOwner::Attempt(parent_attempt_id)
        );
        assert_eq!(
            completed.outputs[0]
                .references
                .iter()
                .find_map(|reference| reference.artifact_id),
            Some(artifact_id)
        );

        delete_artifact(
            store.pool(),
            artifact_id,
            "terminal_parent_releases_runtime_output_pin",
        )
        .await
        .expect("parent terminalization releases the successful output pin");
    }

    #[tokio::test]
    async fn runtime_call_artifact_inputs_use_action_access_and_active_only_pins() {
        let Some(store) = connect_store().await else {
            return;
        };
        let seed = seed(store.pool()).await;
        let allowed_artifact_id = register_artifact(
            store.pool(),
            Some(authorization()),
            &registration(
                store.pool(),
                seed.user_id,
                seed.lab_id,
                None,
                Some("allowed-input"),
                &"a".repeat(64),
                true,
            )
            .await,
        )
        .await
        .expect("register declared input artifact")
        .artifact_id;
        sqlx::query!(
            r#"
            UPDATE artifacts
            SET name = 'canonical-artifact',
                format = 'bytes',
                mime_type = 'application/octet-stream',
                tags = ARRAY['server-tag']::varchar[],
                metadata = '{"server":"metadata"}'::jsonb
            WHERE id = $1
            "#,
            allowed_artifact_id,
        )
        .execute(store.pool())
        .await
        .expect("set canonical artifact metadata");
        let unrelated_artifact_id = register_artifact(
            store.pool(),
            Some(authorization()),
            &registration(
                store.pool(),
                seed.user_id,
                seed.lab_id,
                None,
                Some("unrelated-input"),
                &"b".repeat(64),
                true,
            )
            .await,
        )
        .await
        .expect("register unrelated same-lab artifact")
        .artifact_id;

        let (run_id, parent_attempt_id) = placed_attempt(&store, &seed).await;
        let dispatch_tag = "runtime-call-artifact-input";
        let claim = dispatch_claim(dispatch_tag, &seed);
        seed_attempt_artifact_inputs(
            store.pool(),
            parent_attempt_id,
            vec![allowed_artifact_id.to_string()],
        )
        .await;
        store
            .claim_attempt_dispatch(
                &request_id("runtime-call-artifact-input-claim"),
                parent_attempt_id,
                claim,
            )
            .await
            .expect("claim parent attempt with immutable artifact inputs");
        store
            .transition_attempt_status(
                &request_id("runtime-call-artifact-input-running"),
                run_id,
                "node-a",
                1,
                AttemptStatus::Dispatched,
                AttemptStatus::Running,
                empty_status_update(),
            )
            .await
            .expect("start parent attempt");
        let action_match = ActionAttemptMatch {
            identity: ActionAttemptIdentity {
                execution_attempt_id: parent_attempt_id,
                compute_endpoint_id: seed.compute_endpoint_id,
                compute_endpoint_backend_id: seed.compute_endpoint_backend_id,

                dispatch_id: format!("dispatch-{dispatch_tag}"),
                capability: ActionAttemptCapability::new(format!("token-{dispatch_tag}"))
                    .expect("action capability"),
            },
            accepted_statuses: vec![AttemptStatus::Running],
        };
        let create_for_artifact = |call_key: &str, artifact_id: Uuid| {
            let authored_request = serde_json::json!({
                "source": {"kind": "block", "block_key": "blocks/consumer.py:consumer"},
                "exact_code_ref": {
                    "repo_url": "example.test/store-fixture",
                    "commit_sha": "abc123"
                },
                "inputs": {
                    "artifact": {
                        "__artifact_ref__": true,
                        "artifact_id": artifact_id,
                        "name": "forged-name",
                        "uri": "file:///forged",
                    }
                },
            });
            RuntimeCallCreate {
                action_match: action_match.clone(),
                call_key: call_key.to_string(),
                request_hash: athena_core_control::canonical_runtime_call_request_hash(
                    &authored_request,
                ),
                source: authored_request["source"].clone(),
                exact_code_ref: authored_request["exact_code_ref"].clone(),
                expected_output_names: Vec::new(),
                inputs: vec![RuntimeCallInputCreate {
                    input_name: "artifact".to_string(),
                    value: RuntimeInput::NewValue(LogicalValue::ArtifactRef(ArtifactRef {
                        artifact_id: artifact_id.to_string(),
                        name: Some("forged-name".to_string()),
                        external_uri: Some("file:///forged".to_string()),
                        content: None,
                    })),
                }],
            }
        };

        let unrelated = store
            .create_runtime_call(create_for_artifact(
                "artifact:unrelated",
                unrelated_artifact_id,
            ))
            .await
            .expect("same-lab artifact needs no declared-input grant");
        let lineage = sqlx::query_scalar!(
            "SELECT artifact_id FROM runtime_call_input_lineage WHERE runtime_call_id = $1 AND input_path = 'artifact'",
            unrelated.call.runtime_call_id,
        ).fetch_one(store.pool()).await.expect("unrelated artifact lineage");
        assert_eq!(lineage, Some(unrelated_artifact_id));
        let created = store
            .create_runtime_call(create_for_artifact(
                "artifact:declared",
                allowed_artifact_id,
            ))
            .await
            .expect("declared action input is valid runtime-call lineage");
        assert_eq!(
            created.call.inputs[0].value,
            RuntimeInput::NewValue(LogicalValue::ArtifactRef(ArtifactRef {
                artifact_id: allowed_artifact_id.to_string(),
                name: Some("canonical-artifact".into()),
                external_uri: None,
                content: None,
            }))
        );

        let mut data_create = create_for_artifact("artifact:nested", allowed_artifact_id);
        let leaf = data_create.inputs[0].value.clone();
        data_create.inputs[0].value = RuntimeInput::Object(vec![(
            "items".into(),
            RuntimeInput::List(vec![
                leaf.clone(),
                RuntimeInput::NewValue(LogicalValue::String("literal".into())),
                leaf,
            ]),
        )]);
        data_create.request_hash = "7".repeat(64);
        let data_created = store
            .create_runtime_call(data_create.clone())
            .await
            .expect("nested repeated artifact input");
        let expected_leaf = created.call.inputs[0].value.clone();
        assert_eq!(
            data_created.call.inputs[0].value,
            RuntimeInput::Object(vec![(
                "items".into(),
                RuntimeInput::List(vec![
                    expected_leaf.clone(),
                    RuntimeInput::NewValue(LogicalValue::String("literal".into())),
                    expected_leaf,
                ])
            )])
        );
        let data_replay = store
            .create_runtime_call(data_create.clone())
            .await
            .expect("replay canonical managed artifact input");
        assert!(data_replay.idempotent_replay);
        assert_eq!(data_replay.call.inputs, data_created.call.inputs);

        let mut conflicting_replay = data_create.clone();
        conflicting_replay.request_hash = "8".repeat(64);
        conflicting_replay.inputs[0].value = RuntimeInput::NewValue(LogicalValue::Null);
        assert!(matches!(
            store.create_runtime_call(conflicting_replay).await,
            Err(StoreError::Conflict(message))
                if message.contains("different authored request")
        ));

        assert!(matches!(
            preview_artifact_delete(store.pool(), allowed_artifact_id).await,
            Err(StoreError::Conflict(_))
        ));
        assert!(matches!(
            delete_artifact(store.pool(), allowed_artifact_id, "active_runtime_call_pin",).await,
            Err(StoreError::Conflict(_))
        ));

        sqlx::query!(
            "UPDATE runtime_calls \
             SET state = 'failed', updated_at = now() \
             WHERE id = $1",
            created.call.runtime_call_id,
        )
        .execute(store.pool())
        .await
        .expect("terminalize runtime-call fixture");
        sqlx::query!(
            "UPDATE runtime_calls \
             SET state = 'failed', updated_at = now() \
             WHERE id = $1",
            data_created.call.runtime_call_id,
        )
        .execute(store.pool())
        .await
        .expect("terminalize canonical-data runtime-call fixture");
        delete_artifact(
            store.pool(),
            allowed_artifact_id,
            "terminal_runtime_call_lineage",
        )
        .await
        .expect("terminal call no longer pins source artifact");

        let retained_lineage = sqlx::query_scalar!(
            "SELECT artifact_id FROM runtime_call_input_lineage \
             WHERE runtime_call_id = $1 AND input_path = 'artifact'",
            created.call.runtime_call_id,
        )
        .fetch_one(store.pool())
        .await
        .expect("runtime-call lineage remains inspectable");
        assert_eq!(retained_lineage, Some(allowed_artifact_id));
    }

    #[tokio::test]
    async fn release_and_gc_lifecycle() {
        let Some(store) = connect_store().await else {
            return;
        };
        let seed = seed(store.pool()).await;
        let hash = "d".repeat(64);
        let run_id = create_run(&store, &seed, default_plan()).await.run_id;

        let artifact_id = register_artifact(
            store.pool(),
            Some(authorization()),
            &registration(
                store.pool(),
                seed.user_id,
                seed.lab_id,
                Some(run_id),
                Some("node-gc"),
                &hash,
                true,
            )
            .await,
        )
        .await
        .expect("register")
        .artifact_id;

        // Metadata deletion and reference release are one transaction.
        delete_artifact(store.pool(), artifact_id, "test_gc")
            .await
            .expect("delete artifact");
        assert_eq!(
            blob_state(store.pool(), seed.lab_id, &hash).await,
            Some((0, true))
        );

        // Managed-object deletion is fenced by a durable claim and only that claimant
        // may finalize the accounting row.
        let claim = claim_managed_blob_gc(store.pool(), seed.lab_id, &hash)
            .await
            .expect("claim gc")
            .expect("unreferenced blob is claimable");
        assert_eq!(claim.size_bytes, 1_024);
        assert!(complete_managed_blob_gc(store.pool(), &claim)
            .await
            .expect("complete gc"));
        assert_eq!(blob_state(store.pool(), seed.lab_id, &hash).await, None);
        assert_eq!(managed_blob_bytes(store.pool(), seed.lab_id).await, 0);
    }

    #[tokio::test]
    async fn reused_reservation_preserves_pending_gc_until_consumed_or_abandoned() {
        let Some(store) = connect_store().await else {
            return;
        };
        let seed = seed(store.pool()).await;
        let hash = "2".repeat(64);
        let artifact_id = register_artifact(
            store.pool(),
            Some(authorization()),
            &registration(
                store.pool(),
                seed.user_id,
                seed.lab_id,
                None,
                Some("reused-pending-gc"),
                &hash,
                true,
            )
            .await,
        )
        .await
        .expect("register managed content")
        .artifact_id;
        delete_artifact(store.pool(), artifact_id, "reused_pending_gc")
            .await
            .expect("release the final durable reference");
        assert_eq!(
            blob_state(store.pool(), seed.lab_id, &hash).await,
            Some((0, true))
        );
        assert_eq!(managed_blob_bytes(store.pool(), seed.lab_id).await, 1_024);

        let upload_id = Uuid::new_v4();
        let owner = ArtifactUploadOwner::User(seed.user_id);
        let reservation = reserve_upload_session(
            store.pool(),
            Some(authorization()),
            &UploadSessionCreate {
                upload_id,
                lab_id: seed.lab_id,
                content_hash: hash.clone(),
                size_bytes: 1_024,
                mime_type: Some("application/octet-stream".to_string()),
                owner,
            },
            StorageAdmissionPolicy::hard_cap(i64::MAX).expect("storage policy"),
        )
        .await
        .expect("reuse pending managed content");
        assert_eq!(reservation.status, "reused");
        assert!(claim_managed_blob_gc(store.pool(), seed.lab_id, &hash)
            .await
            .expect("defer GC for active reused reservation")
            .is_none());
        assert_eq!(
            blob_state(store.pool(), seed.lab_id, &hash).await,
            Some((0, true)),
            "an upload reservation is not yet a durable reference"
        );

        sqlx::query!(
            "UPDATE artifact_uploads SET created_at = now() - interval '2 hours' WHERE id = $1",
            upload_id,
        )
        .execute(store.pool())
        .await
        .expect("expire reused reservation");
        let cutoff = chrono::Utc::now() - chrono::Duration::hours(1);
        let cleanup = claim_artifact_upload_cleanup(
            store.pool(),
            upload_id,
            cutoff,
            chrono::Utc::now() + chrono::Duration::minutes(5),
        )
        .await
        .expect("claim expired reused reservation")
        .expect("expired reused reservation is a cleanup candidate");
        assert_eq!(cleanup.kind, ArtifactUploadCleanupKind::Abandon);
        assert!(cleanup.final_blob_key.is_none());
        assert!(complete_artifact_upload_cleanup(store.pool(), &cleanup)
            .await
            .expect("abandon reused reservation"));
        assert_eq!(
            blob_state(store.pool(), seed.lab_id, &hash).await,
            Some((0, true))
        );
        assert_eq!(managed_blob_bytes(store.pool(), seed.lab_id).await, 1_024);

        let gc = claim_managed_blob_gc(store.pool(), seed.lab_id, &hash)
            .await
            .expect("claim pending content after abandonment")
            .expect("abandoned reservation no longer defers GC");
        assert!(complete_managed_blob_gc(store.pool(), &gc)
            .await
            .expect("complete pending content GC"));
        assert_eq!(blob_state(store.pool(), seed.lab_id, &hash).await, None);
        assert_eq!(managed_blob_bytes(store.pool(), seed.lab_id).await, 0);
        assert!(claim_managed_blob_gc(store.pool(), seed.lab_id, &hash)
            .await
            .expect("recheck completed GC")
            .is_none());
        assert_eq!(managed_blob_bytes(store.pool(), seed.lab_id).await, 0);
    }

    #[tokio::test]
    async fn gc_claim_repairs_live_artifact_references() {
        let Some(store) = connect_store().await else {
            return;
        };
        let seed = seed(store.pool()).await;
        let hash = "e".repeat(64);
        let run_id = create_run(&store, &seed, default_plan()).await.run_id;
        register_artifact(
            store.pool(),
            Some(authorization()),
            &registration(
                store.pool(),
                seed.user_id,
                seed.lab_id,
                Some(run_id),
                Some("live-gc"),
                &hash,
                true,
            )
            .await,
        )
        .await
        .expect("register live artifact");
        sqlx::query!(
            "UPDATE managed_artifact_blobs SET ref_count = 0, gc_pending_at = now() \
             WHERE lab_id = $1 AND content_hash = $2",
            seed.lab_id,
            &hash
        )
        .execute(store.pool())
        .await
        .expect("corrupt ref count for repair test");

        assert!(claim_managed_blob_gc(store.pool(), seed.lab_id, &hash)
            .await
            .expect("gc claim")
            .is_none());
        assert_eq!(
            blob_state(store.pool(), seed.lab_id, &hash).await,
            Some((1, false))
        );
    }

    #[tokio::test]
    async fn gc_claim_repairs_live_runtime_call_input_references() {
        let Some(store) = connect_store().await else {
            return;
        };
        let seed = seed(store.pool()).await;
        let (_run_id, parent_attempt_id) = placed_attempt(&store, &seed).await;
        let hash = "3".repeat(64);
        let upload_id = Uuid::new_v4();
        let owner = ArtifactUploadOwner::Attempt(parent_attempt_id);
        let call_key = "gc-input:0";
        let input_name = "dataset";

        let mut tx = store.pool().begin().await.expect("begin input reservation");
        let reservation = reserve_runtime_call_input_upload_tx(
            &mut tx,
            &RuntimeCallInputUploadCreate {
                parent_execution_attempt_id: parent_attempt_id,
                call_key: call_key.to_string(),
                input_name: input_name.to_string(),
                upload: UploadSessionCreate {
                    upload_id,
                    lab_id: seed.lab_id,
                    content_hash: hash.clone(),
                    size_bytes: 42,
                    mime_type: Some("application/json".to_string()),
                    owner,
                },
            },
            StorageAdmissionPolicy::hard_cap(i64::MAX).unwrap(),
        )
        .await
        .expect("reserve runtime-call input upload");
        tx.commit().await.expect("commit input reservation");
        assert!(reservation.inserted);

        assert!(
            runtime_call_input_upload(
                store.pool(),
                Uuid::new_v4(),
                call_key,
                input_name,
                upload_id,
            )
            .await
            .expect("probe another attempt")
            .is_none(),
            "the input reservation is private to its exact parent attempt"
        );

        let claim = claim_upload_promotion(store.pool(), Some(authorization()), upload_id, owner)
            .await
            .expect("claim runtime-call input promotion");
        complete_upload_promotion(
            store.pool(),
            Some(authorization()),
            upload_id,
            owner,
            claim
                .claim_id
                .expect("new runtime-call input upload has a promotion claim"),
        )
        .await
        .expect("complete runtime-call input promotion");

        let value_ref = athena_core_control::logical_value::BlobRef {
            blob_id: upload_id.to_string(),
            content_digest: hash.clone(),
            size_bytes: 42,
            media_type: Some("application/json".into()),
            codec: Some("json".into()),
        };
        let mut missing_size = serde_json::to_value(&value_ref).unwrap();
        missing_size.as_object_mut().unwrap().remove("size_bytes");
        assert!(
            serde_json::from_value::<athena_core_control::logical_value::BlobRef>(missing_size)
                .is_err()
        );

        let mut wrong_size = value_ref.clone();
        wrong_size.size_bytes = 41;
        let mut wrong_tx = store
            .pool()
            .begin()
            .await
            .expect("begin conflicting input finalization");
        assert!(matches!(
            finalize_runtime_call_input_upload_tx(
                &mut wrong_tx,
                parent_attempt_id,
                call_key,
                input_name,
                upload_id,
                &wrong_size,
            )
            .await,
            Err(StoreError::Conflict(message)) if message.contains("does not match")
        ));
        wrong_tx
            .rollback()
            .await
            .expect("rollback conflicting input finalization");

        let mut tx = store
            .pool()
            .begin()
            .await
            .expect("begin input finalization");
        finalize_runtime_call_input_upload_tx(
            &mut tx,
            parent_attempt_id,
            call_key,
            input_name,
            upload_id,
            &value_ref,
        )
        .await
        .expect("finalize runtime-call input upload");
        tx.commit().await.expect("commit input finalization");
        assert_eq!(
            blob_state(store.pool(), seed.lab_id, &hash).await,
            Some((1, false))
        );

        sqlx::query!(
            "UPDATE managed_artifact_blobs SET ref_count = 0, gc_pending_at = now() \
             WHERE lab_id = $1 AND content_hash = $2",
            seed.lab_id,
            &hash,
        )
        .execute(store.pool())
        .await
        .expect("corrupt runtime-call input ref count for repair test");

        assert!(claim_managed_blob_gc(store.pool(), seed.lab_id, &hash)
            .await
            .expect("runtime-call input gc claim")
            .is_none());
        assert_eq!(
            blob_state(store.pool(), seed.lab_id, &hash).await,
            Some((1, false))
        );
    }

    #[tokio::test]
    async fn runtime_input_finalization_takes_storage_fence_before_ledger_and_upload_locks() {
        let Some(store) = connect_store().await else {
            return;
        };
        let seed = seed(store.pool()).await;
        let (_run_id, parent_attempt_id) = placed_attempt(&store, &seed).await;
        let hash = "d".repeat(64);
        let upload_id = Uuid::new_v4();
        let owner = ArtifactUploadOwner::Attempt(parent_attempt_id);
        let call_key = "runtime-input-lock-order";
        let input_name = "dataset";

        let mut reservation_tx = store.pool().begin().await.expect("begin input reservation");
        reserve_runtime_call_input_upload_tx(
            &mut reservation_tx,
            &RuntimeCallInputUploadCreate {
                parent_execution_attempt_id: parent_attempt_id,
                call_key: call_key.to_string(),
                input_name: input_name.to_string(),
                upload: UploadSessionCreate {
                    upload_id,
                    lab_id: seed.lab_id,
                    content_hash: hash.clone(),
                    size_bytes: 42,
                    mime_type: Some("application/json".to_string()),
                    owner,
                },
            },
            StorageAdmissionPolicy::hard_cap(i64::MAX).unwrap(),
        )
        .await
        .expect("reserve runtime-call input upload");
        reservation_tx
            .commit()
            .await
            .expect("commit input reservation");
        let claim = claim_upload_promotion(store.pool(), Some(authorization()), upload_id, owner)
            .await
            .expect("claim runtime-call input promotion");
        complete_upload_promotion(
            store.pool(),
            Some(authorization()),
            upload_id,
            owner,
            claim.claim_id.expect("runtime-call input claim"),
        )
        .await
        .expect("complete runtime-call input promotion");
        let value_ref = athena_core_control::logical_value::BlobRef {
            blob_id: upload_id.to_string(),
            content_digest: hash.clone(),
            size_bytes: 42,
            media_type: Some("application/json".into()),
            codec: Some("json".into()),
        };

        let mut storage_fence = store.pool().begin().await.expect("begin storage fence");
        athena_core_control_service::store::storage_usage::lock_team_storage_usage_tx(
            &mut storage_fence,
            seed.team_id,
        )
        .await
        .expect("lock managed finalization storage fence");

        let application_name = format!("runtime-input-team-{}", Uuid::new_v4().simple());
        let finalize_pool = connect_named_pool(&application_name).await;
        let finalize_value = value_ref.clone();
        let finalization = tokio::spawn(async move {
            let mut tx = finalize_pool.begin().await?;
            let value = finalize_runtime_call_input_upload_tx(
                &mut tx,
                parent_attempt_id,
                call_key,
                input_name,
                upload_id,
                &finalize_value,
            )
            .await?;
            tx.commit().await?;
            Ok::<_, StoreError>(value)
        });
        wait_for_database_lock(store.pool(), &application_name).await;

        let mut row_probe = store.pool().begin().await.expect("begin row probe");
        timeout(
            Duration::from_secs(1),
            sqlx::query_scalar!(
                "SELECT upload_id AS \"upload_id!\" FROM runtime_call_input_uploads \
                 WHERE upload_id = $1 FOR UPDATE",
                upload_id,
            )
            .fetch_one(&mut *row_probe),
        )
        .await
        .expect("finalization waiting on team storage must not hold the input ledger")
        .expect("lock runtime-call input ledger probe");
        timeout(
            Duration::from_secs(1),
            sqlx::query_scalar!(
                "SELECT id AS \"id!\" FROM artifact_uploads WHERE id = $1 FOR UPDATE",
                upload_id,
            )
            .fetch_one(&mut *row_probe),
        )
        .await
        .expect("finalization waiting on team storage must not hold the upload")
        .expect("lock upload probe");
        row_probe.rollback().await.expect("release row probe");
        storage_fence
            .rollback()
            .await
            .expect("release storage fence");

        let finalized = timeout(Duration::from_secs(5), finalization)
            .await
            .expect("input finalization resumes after storage fence")
            .expect("input finalization task")
            .expect("finalize runtime-call input upload");
        assert_eq!(finalized, value_ref);
    }

    #[tokio::test]
    async fn upload_session_lifecycle_persists_each_owner_and_finalizes() {
        let Some(store) = connect_store().await else {
            return;
        };
        let seed = seed(store.pool()).await;
        let hash = "f".repeat(64);
        let upload_id = Uuid::new_v4();
        let user_owner = ArtifactUploadOwner::User(seed.user_id);
        reserve_upload_session(
            store.pool(),
            Some(authorization()),
            &UploadSessionCreate {
                upload_id,
                lab_id: seed.lab_id,
                content_hash: hash.clone(),
                size_bytes: 42,
                mime_type: Some("application/octet-stream".to_string()),
                owner: user_owner,
            },
            StorageAdmissionPolicy::hard_cap(i64::MAX).unwrap(),
        )
        .await
        .expect("reserve user upload");
        let user_claim =
            claim_upload_promotion(store.pool(), Some(authorization()), upload_id, user_owner)
                .await
                .expect("claim user upload");
        complete_upload_promotion(
            store.pool(),
            Some(authorization()),
            upload_id,
            user_owner,
            user_claim.claim_id.expect("user claim id"),
        )
        .await
        .expect("complete user upload");

        let run_id = create_run(&store, &seed, default_plan()).await.run_id;
        let attempt_id = create_attempt(&store, run_id, "node-a")
            .await
            .execution_attempt_id;
        let attempt_upload_id = Uuid::new_v4();
        let attempt_owner = ArtifactUploadOwner::Attempt(attempt_id);
        reserve_upload_session(
            store.pool(),
            Some(authorization()),
            &UploadSessionCreate {
                upload_id: attempt_upload_id,
                lab_id: seed.lab_id,
                content_hash: "1".repeat(64),
                size_bytes: 21,
                mime_type: Some("application/octet-stream".to_string()),
                owner: attempt_owner,
            },
            StorageAdmissionPolicy::hard_cap(i64::MAX).unwrap(),
        )
        .await
        .expect("reserve attempt-owned upload");
        let attempt_claim = claim_upload_promotion(
            store.pool(),
            Some(authorization()),
            attempt_upload_id,
            attempt_owner,
        )
        .await
        .expect("claim attempt upload");
        complete_upload_promotion(
            store.pool(),
            Some(authorization()),
            attempt_upload_id,
            attempt_owner,
            attempt_claim.claim_id.expect("attempt claim id"),
        )
        .await
        .expect("complete attempt upload");

        let owner_rows: Vec<(Uuid, String, Option<Uuid>, Option<Uuid>, String)> =
            athena_core_control_service::query_as_checked!(
                "SELECT id, owner_kind, created_by, execution_attempt_id, status \
             FROM artifact_uploads WHERE id = ANY($1) ORDER BY id",
                &[upload_id, attempt_upload_id]
            )
            .fetch_all(store.pool())
            .await
            .expect("load upload owners");
        assert!(owner_rows.contains(&(
            upload_id,
            "user".to_string(),
            Some(seed.user_id),
            None,
            "uploaded".to_string(),
        )));
        assert!(owner_rows.contains(&(
            attempt_upload_id,
            "attempt".to_string(),
            None,
            Some(attempt_id),
            "uploaded".to_string(),
        )));

        let artifact_id = register_artifact(
            store.pool(),
            Some(authorization()),
            &ArtifactRegistration {
                lab_id: seed.lab_id,
                run_id: Some(run_id),
                node_id: Some("node-u".to_string()),
                created_by: Some(seed.user_id),
                content_hash: Some(hash.clone()),
                size_bytes: Some(42),
                name: "artifact".to_string(),
                format: None,
                mime_type: Some("application/octet-stream".to_string()),
                tags: Vec::new(),
                metadata: serde_json::json!({}),
                producer_attempt_id: None,
                params_hash: None,
                code_sha: None,
                storage: ArtifactStorageRegistration::Managed {
                    upload: ManagedArtifactUpload {
                        upload_id,
                        owner: user_owner,
                    },
                },
            },
        )
        .await
        .expect("register")
        .artifact_id;
        let (status, backref): (String, Option<Uuid>) =
            athena_core_control_service::query_as_checked!(
                "SELECT status, artifact_id FROM artifact_uploads WHERE id = $1",
                upload_id
            )
            .fetch_one(store.pool())
            .await
            .expect("row");
        assert_eq!(status, "finalized");
        assert_eq!(backref, Some(artifact_id));

        sqlx::query!("DELETE FROM execution_attempts WHERE id = $1", attempt_id)
            .execute(store.pool())
            .await
            .expect("delete attempt owner");
        let remaining_attempt_uploads: i64 = sqlx::query_scalar!(
            "SELECT COUNT(*) AS \"value!\" FROM artifact_uploads WHERE id = $1",
            attempt_upload_id
        )
        .fetch_one(store.pool())
        .await
        .expect("count retained attempt uploads");
        assert_eq!(remaining_attempt_uploads, 1);
    }
}

#[tokio::test]
async fn direct_process_ownership_is_attachment_scoped_and_independent_of_agents() {
    use athena_core_control_service::store::session_process_sessions::load_for_actor;
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let binding_id = seed_process_materialization(store.pool(), &seed).await;
    let process_id = Uuid::new_v4();
    let route = create_process_session(
        store.pool(),
        CreateProcessSessionRoute {
            id: process_id,
            session_id: seed.session_id,
            transcript_id: None,
            user_id: seed.user_id,
            attachment_id: seed.attachment_id,
            start_turn_call_id: None,
            compute_endpoint_id: seed.compute_endpoint_id,
            connection_generation: seed.connection_generation,
            materialization_binding_id: binding_id,
            tty: false,
        },
    )
    .await
    .expect("direct process requires no transcript or turn");
    assert_eq!(route.transcript_id, None);
    assert_eq!(route.start_turn_call_id, None);
    assert!(load_for_actor(
        store.pool(),
        process_id,
        seed.session_id,
        None,
        seed.user_id
    )
    .await
    .unwrap()
    .is_some());
    assert!(load_for_actor(
        store.pool(),
        process_id,
        seed.session_id,
        None,
        Uuid::new_v4()
    )
    .await
    .unwrap()
    .is_none());
    assert!(
        load_for_actor(store.pool(), process_id, Uuid::new_v4(), None, seed.user_id)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        load_for_actor(
            store.pool(),
            process_id,
            seed.session_id,
            Some(seed.transcript_id),
            seed.user_id
        )
        .await
        .unwrap()
        .is_none(),
        "Agent interruption must not acquire a direct process"
    );
    sqlx::query!(
        "UPDATE session_transcripts SET ended_at = now() WHERE id = $1",
        seed.transcript_id
    )
    .execute(store.pool())
    .await
    .unwrap();
    assert!(
        load_for_actor(
            store.pool(),
            process_id,
            seed.session_id,
            None,
            seed.user_id
        )
        .await
        .unwrap()
        .is_some(),
        "closing an Agent must not revoke an independent process"
    );
}

#[tokio::test]
async fn direct_process_recovery_pages_are_bounded_and_exclude_private_agent_handles() {
    use athena_core_control_service::store::session_process_sessions::{
        list_direct_for_actor_tx, record_outcome_unknown,
    };
    let Some(store) = connect_store().await else {
        return;
    };
    let owner = seed(store.pool()).await;
    let peer = seed(store.pool()).await;
    let binding_id = seed_process_materialization(store.pool(), &owner).await;
    let peer_attachment_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO session_attachments \
             (id, session_id, user_id, workspace_id, position, seed_branch_name, selected_authoring_context_id) \
         VALUES ($1, $2, $3, $4, 0, 'main', $5)",
        peer_attachment_id,
        owner.session_id,
        peer.user_id,
        owner.workspace_id,
        owner.authoring_context_id,
    )
    .execute(store.pool())
    .await
    .unwrap();
    let managed = seed_running_turn_call(store.pool(), &owner).await;
    let mut direct_ids = [Uuid::new_v4(), Uuid::new_v4()];
    direct_ids.sort();
    for (id, user_id, attachment_id, transcript_id, call_id) in [
        (
            direct_ids[0],
            owner.user_id,
            owner.attachment_id,
            None,
            None,
        ),
        (
            direct_ids[1],
            owner.user_id,
            owner.attachment_id,
            None,
            None,
        ),
        (Uuid::new_v4(), peer.user_id, peer_attachment_id, None, None),
        (
            managed.call_id,
            owner.user_id,
            owner.attachment_id,
            Some(owner.transcript_id),
            Some(managed.call_id),
        ),
    ] {
        let route = create_process_session(
            store.pool(),
            CreateProcessSessionRoute {
                id,
                session_id: owner.session_id,
                transcript_id,
                user_id,
                attachment_id,
                start_turn_call_id: call_id,
                compute_endpoint_id: owner.compute_endpoint_id,
                connection_generation: owner.connection_generation,
                materialization_binding_id: binding_id,
                tty: false,
            },
        )
        .await
        .unwrap();
        if id == direct_ids[0] {
            record_outcome_unknown(store.pool(), &route, Uuid::new_v4())
                .await
                .unwrap();
        } else if id == direct_ids[1] {
            record_process_observation(
                store.pool(),
                &route,
                Uuid::new_v4(),
                "exited",
                Some(0),
                &serde_json::json!({"process_session_id":id,"phase":"exited"}),
            )
            .await
            .unwrap();
        }
    }
    sqlx::query!(
        "UPDATE session_process_sessions SET created_at = '2026-01-01T00:00:00Z' WHERE id = ANY($1)",
        &direct_ids,
    ).execute(store.pool()).await.unwrap();
    let mut tx = store.pool().begin().await.unwrap();
    let first = list_direct_for_actor_tx(&mut tx, owner.session_id, owner.user_id, 1, 0)
        .await
        .unwrap();
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].id, direct_ids[1]);
    assert_eq!(first[0].state, "exited");
    assert_eq!(first[0].exit_code, Some(0));
    let next = list_direct_for_actor_tx(&mut tx, owner.session_id, owner.user_id, 1, 1)
        .await
        .unwrap();
    assert_eq!(next.len(), 1);
    assert_eq!(next[0].id, direct_ids[0]);
    assert_eq!(next[0].state, "outcome_unknown");
    assert_eq!(next[0].attachment_id, owner.attachment_id);
    assert!(
        list_direct_for_actor_tx(&mut tx, owner.session_id, owner.user_id, 100, 2)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        list_direct_for_actor_tx(&mut tx, owner.session_id, peer.user_id, 100, 0)
            .await
            .unwrap()
            .len(),
        1
    );
    assert!(
        list_direct_for_actor_tx(&mut tx, owner.session_id, Uuid::new_v4(), 100, 0)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        list_direct_for_actor_tx(&mut tx, peer.session_id, owner.user_id, 100, 0)
            .await
            .unwrap()
            .is_empty()
    );
    for (limit, offset) in [(0, 0), (102, 0), (1, -1)] {
        assert!(
            list_direct_for_actor_tx(&mut tx, owner.session_id, owner.user_id, limit, offset)
                .await
                .is_err()
        );
    }
    tx.commit().await.unwrap();
}

#[path = "store_pg/control_plane_pg.rs"]
mod control_plane_pg;

#[tokio::test]
async fn agent_rename_requires_current_membership_and_ownership() {
    use athena_core_control::{
        AuthorizationDecision, AuthorizationReason, LabAction, PolicyEvaluationError,
        RolePolicyEvaluator, RolePolicyRequest,
    };
    use athena_core_control_service::store::authorization::AuthorizationService;
    use athena_core_control_service::store::{
        session_agent_config::{rename_public_agent, RenamePublicAgent},
        session_live::agent_snapshot,
    };

    #[derive(Debug)]
    struct DenySessionUse;
    impl RolePolicyEvaluator for DenySessionUse {
        fn policy_revision(&self) -> &str {
            "rename-denied"
        }
        fn evaluate(
            &self,
            request: &RolePolicyRequest,
        ) -> Result<AuthorizationDecision, PolicyEvaluationError> {
            assert_eq!(request.action(), LabAction::UseSessions.into());
            Ok(AuthorizationDecision::deny(
                self.policy_revision(),
                AuthorizationReason::ActionNotGranted,
            ))
        }
    }
    let Some(store) = connect_store().await else {
        return;
    };
    let pool = store.pool();
    let owner = seed(pool).await;
    require_explicit_lab_membership(&store, &owner).await;
    let other = seed(pool).await;
    sqlx::query!(
        "INSERT INTO lab_members (id, lab_id, user_id, role) \
         VALUES ($1, $2, $3, 'editor')",
        Uuid::new_v4(),
        owner.lab_id,
        other.user_id,
    )
    .execute(pool)
    .await
    .expect("add non-owner to same lab");
    let command = RenamePublicAgent {
        principal: SessionApiPrincipal::Human {
            user_id: owner.user_id,
        },
        lab_id: owner.lab_id,
        session_id: owner.session_id,
        agent_id: owner.transcript_id,
        title: Some("  My   Agent  ".into()),
    };
    rename_public_agent(pool, authorization(), command.clone())
        .await
        .expect("owner rename");
    let snapshot = agent_snapshot(pool, owner.session_id, owner.transcript_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(snapshot.transcript.title.as_deref(), Some("My Agent"));

    let denied_policy = AuthorizationService::new(std::sync::Arc::new(DenySessionUse));
    let mut denied_permission = command.clone();
    denied_permission.title = Some("permission denied".into());
    assert!(matches!(
        rename_public_agent(pool, &denied_policy, denied_permission).await,
        Err(StoreError::Forbidden(_))
    ));
    let snapshot = agent_snapshot(pool, owner.session_id, owner.transcript_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(snapshot.transcript.title.as_deref(), Some("My Agent"));

    let mut denied = command.clone();
    denied.principal = SessionApiPrincipal::Human {
        user_id: other.user_id,
    };
    denied.title = Some("unauthorized".into());
    assert!(matches!(
        rename_public_agent(pool, authorization(), denied).await,
        Err(StoreError::NotFound { .. })
    ));
    let mut wrong_path = command.clone();
    wrong_path.session_id = other.session_id;
    assert!(matches!(
        rename_public_agent(pool, authorization(), wrong_path).await,
        Err(StoreError::NotFound { .. })
    ));
    let mut wrong_lab = command.clone();
    wrong_lab.lab_id = other.lab_id;
    assert!(matches!(
        rename_public_agent(pool, authorization(), wrong_lab).await,
        Err(StoreError::NotFound { .. })
    ));

    let mut clear = command.clone();
    clear.title = None;
    rename_public_agent(pool, authorization(), clear)
        .await
        .expect("clear title");
    let snapshot = agent_snapshot(pool, owner.session_id, owner.transcript_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(snapshot.transcript.title, None);
    rename_public_agent(pool, authorization(), command.clone())
        .await
        .expect("restore title");

    sqlx::query!(
        "DELETE FROM lab_members WHERE lab_id = $1 AND user_id = $2",
        owner.lab_id,
        owner.user_id
    )
    .execute(pool)
    .await
    .expect("revoke owner membership");
    let mut revoked = command;
    revoked.title = Some("revoked".into());
    assert!(matches!(
        rename_public_agent(pool, authorization(), revoked).await,
        Err(StoreError::Forbidden(_))
    ));
    let snapshot = agent_snapshot(pool, owner.session_id, owner.transcript_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(snapshot.transcript.title.as_deref(), Some("My Agent"));
}
