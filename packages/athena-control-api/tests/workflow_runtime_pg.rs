//! PostgreSQL-backed behavioral oracle for first-class adaptive block expansion.
//!
//! The test deliberately uses the public compiler, coordinator, and durable
//! store commands.

#[path = "../../athena-core-control-service/test_support/postgres_fixtures.rs"]
mod test_support;

use athena_core_control::workflow_model::executable::ExecutableWorkflow;
use std::{collections::BTreeMap, time::Duration};

use athena_control_api::{
    config::{ExpansionSafetyLimits, RunEngineConfig},
    run_engine::{initial_attempt_specs_from_payload, spawn_run_coordinator, wake_scheduler},
};
use athena_core_control::{
    cross_repo::CodeRef,
    discovery_model::{
        AuthoredResourceSpec, BlockConfigEntry, BlockEnvironment, BlockInput, BlockRegistry,
        DiscoveredBlock, DiscoveredWorkflow, ExecutionBackend, NativeDiscoverySnapshot,
        BLOCK_CONFIG_CODEC, BLOCK_CONFIG_MEDIA_TYPE, BLOCK_CONFIG_SCHEMA_URI, REGISTRY_REVISION_V2,
    },
    logical_value::{ArtifactRef, EncodedValue, EncodedValueBody, LogicalValue},
    workflow_compile_native::{
        compile_native_workflow_snapshot, project_logical_value, NativeCompileRequest,
    },
    workflow_model::{
        CallNode, CallSource, NamedValueExpression, ValueExpression, WorkflowInterface, WorkflowIr,
        WorkflowNode, WorkflowNodeKind, WorkflowSpec, WorkflowValidationMode, WorkflowValueType,
    },
    AttemptStatus, PublishedRefSelector, RunLaunchSource, RunStatus, RunnerCapabilities,
    RuntimeCallState,
};
use athena_core_control_service::store::{
    storage_usage::StorageAdmissionPolicy, ActionAttemptCapability, AttemptCallbackIdentity,
    AttemptCallbackOwner, AttemptDispatchClaim, AttemptProjectionRow, PgCoreControlStore,
    PreparedRunAdmission, PreparedRunCreate, RuntimeCallProjectionRow,
};
use athena_runtime_plane_service::state::RuntimePlaneState;
use sha2::{Digest, Sha256};
use sqlx::{postgres::PgPoolOptions, PgPool};
use tokio::{task::JoinHandle, time::sleep};
use uuid::Uuid;

const WORKFLOW_KEY: &str = "workflows/root.py:root";
const RUNTIME_WORKFLOW_KEY: &str = "workflows/nested.py:nested";
const EMPTY_RUNTIME_WORKFLOW_KEY: &str = "workflows/empty.py:empty";
const PARENT_NODE_ID: &str = "generate";

#[derive(Debug, Clone)]
struct Fixture {
    user_id: Uuid,
    lab_id: Uuid,
    compute_pool_id: Uuid,
    compute_endpoint_id: Uuid,
    compute_endpoint_backend_id: Uuid,
    connection_generation: i64,
    repo_url: String,
    commit_sha: String,
    discovery_snapshot: NativeDiscoverySnapshot,
}

fn discovery_snapshot(empty_workflow_artifact_id: Uuid) -> NativeDiscoverySnapshot {
    let environment = |backends: Vec<ExecutionBackend>, cpu: Option<&str>| BlockEnvironment {
        image: None,
        image_spec: None,
        executable: vec!["python".into()],
        resources: AuthoredResourceSpec {
            cpu: cpu.map(str::to_string),
            ..Default::default()
        },
        backends,
        environment_variables: vec![],
    };
    let block = |block_key: &str,
                 inputs: Vec<BlockInput>,
                 backends: Vec<ExecutionBackend>,
                 cpu: Option<&str>| DiscoveredBlock {
        block_key: block_key.into(),
        name: block_key.into(),
        inputs,
        outputs: vec!["result".into()],
        config_ref: None,
        secrets: vec![],
        environment: environment(backends, cpu),
        description: None,
        language: "python".into(),
    };
    let call_workflow =
        |workflow_key: &str, node_id: &str, label: &str, block_key: &str| DiscoveredWorkflow {
            workflow_key: workflow_key.into(),
            name: workflow_key.into(),
            spec: WorkflowSpec::try_new(
                WorkflowInterface {
                    inputs: vec![],
                    outputs: vec!["result".into()],
                },
                WorkflowIr {
                    nodes: vec![WorkflowNode {
                        id: node_id.into(),
                        label: label.into(),
                        kind: WorkflowNodeKind::Call(CallNode {
                            source: CallSource::Block(block_key.into()),
                            code_selector: None,
                            allow_failure: false,
                        }),
                        inputs: vec![],
                    }],
                    outputs: vec![NamedValueExpression {
                        name: "result".into(),
                        value: ValueExpression::OutputReference {
                            node_id: node_id.into(),
                            output_name: "result".into(),
                        },
                    }],
                },
                WorkflowValidationMode::Complete,
            )
            .unwrap(),
            description: None,
            language: "python".into(),
        };
    let blocks = vec![
        block(
            "blocks/generate.py:generate",
            vec![],
            vec![ExecutionBackend::Process],
            None,
        ),
        block(
            "blocks/first.py:first",
            vec![],
            vec![ExecutionBackend::Process],
            None,
        ),
        block(
            "blocks/second.py:second",
            vec![BlockInput {
                name: "upstream".into(),
                source_type: "ArtifactRef".into(),
                value_type: WorkflowValueType::ArtifactRef,
                required: true,
            }],
            vec![ExecutionBackend::Process],
            None,
        ),
        block(
            "blocks/runtime_heavy.py:runtime_heavy",
            vec![],
            vec![ExecutionBackend::Docker],
            Some("500m"),
        ),
    ];
    let workflows = vec![
        call_workflow(
            WORKFLOW_KEY,
            PARENT_NODE_ID,
            "Generate work",
            "blocks/generate.py:generate",
        ),
        call_workflow(
            RUNTIME_WORKFLOW_KEY,
            "nested",
            "Nested child",
            "blocks/runtime_heavy.py:runtime_heavy",
        ),
        DiscoveredWorkflow {
            workflow_key: EMPTY_RUNTIME_WORKFLOW_KEY.into(),
            name: "Empty".into(),
            spec: WorkflowSpec::try_new(
                WorkflowInterface {
                    inputs: vec![],
                    outputs: vec!["result".into()],
                },
                WorkflowIr {
                    nodes: vec![],
                    outputs: vec![NamedValueExpression {
                        name: "result".into(),
                        value: ValueExpression::Literal(LogicalValue::ArtifactRef(ArtifactRef {
                            artifact_id: empty_workflow_artifact_id.to_string(),
                            name: None,
                            external_uri: None,
                            content: None,
                        })),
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

async fn connect() -> Option<PgPool> {
    let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
        println!("skipped: ATHENA_TEST_DATABASE_URL not set");
        return None;
    };
    Some(
        PgPoolOptions::new()
            .max_connections(8)
            .connect(&url)
            .await
            .expect("connect workflow runtime test database"),
    )
}

async fn seed_fixture(pool: &PgPool) -> Fixture {
    let user_id = Uuid::new_v4();
    let team_id = Uuid::new_v4();
    let lab_id = Uuid::new_v4();
    let compute_pool_id = Uuid::new_v4();
    let compute_endpoint_id = Uuid::new_v4();
    let compute_endpoint_backend_id = Uuid::new_v4();
    let empty_workflow_artifact_id = Uuid::new_v4();
    let unique = Uuid::new_v4().simple().to_string();
    let repo_url = format!("https://example.test/adaptive-{unique}.git");
    let commit_sha = format!("{:x}", Sha256::digest(unique.as_bytes()))[..40].to_string();
    let snapshot = discovery_snapshot(empty_workflow_artifact_id);
    let stored_snapshot = snapshot.to_storage_json().expect("storage projection");

    test_support::seed_user_with_personal_team(
        pool,
        user_id,
        format!("workflow-runtime-{unique}@example.test"),
    )
    .await;
    sqlx::query!(
        "INSERT INTO teams (id, name, slug) VALUES ($1, $2, $3)",
        team_id,
        "Workflow Runtime Test",
        format!("workflow-runtime-{unique}")
    )
    .execute(pool)
    .await
    .expect("seed workflow runtime team");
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
    .expect("seed workflow runtime team membership");
    sqlx::query!(
        "INSERT INTO labs \
             (id, creator_id, team_id, name, slug, default_branch) \
         VALUES ($1, $2, $3, $4, $5, 'main')",
        lab_id,
        user_id,
        team_id,
        "Workflow Runtime Lab",
        format!("workflow-runtime-lab-{unique}")
    )
    .execute(pool)
    .await
    .expect("seed workflow runtime lab");
    sqlx::query!(
        "INSERT INTO lab_members (id, lab_id, user_id, role) \
         VALUES ($1, $2, $3, 'editor')",
        Uuid::new_v4(),
        lab_id,
        user_id
    )
    .execute(pool)
    .await
    .expect("seed workflow runtime lab membership");
    sqlx::query!(
        "INSERT INTO compute_pools (id, lab_id, scope, owner_user_id, name, metadata) \
         VALUES ($1, $2, 'personal', $3, 'default', '{}'::jsonb)",
        compute_pool_id,
        lab_id,
        user_id
    )
    .execute(pool)
    .await
    .expect("seed personal default compute pool");
    sqlx::query!(
        "INSERT INTO compute_endpoints \
         (id, endpoint_instance_id, compute_pool_id, enrolled_by_user_id, kind, machine_id, launch_id, name, \
          status, telemetry_json, connection_owner_id, connection_generation, \
          connection_lease_expires_at) \
         VALUES ($1, $1, $2, $3, 'runner', $4, $5, $6, 'connected', '{}'::jsonb, $7, $8, \
                 now() + interval '5 minutes')",
        compute_endpoint_id,
        compute_pool_id,
        user_id,
        format!("workflow-runtime-machine-{unique}"),
        Uuid::new_v4(),
        format!("workflow-runtime-runner-{unique}"),
        Uuid::new_v4(),
        1_i64,
    )
    .execute(pool)
    .await
    .expect("seed workflow runtime endpoint");
    sqlx::query!(
        "INSERT INTO compute_endpoint_backends \
         (id, compute_endpoint_id, backend, status) \
         VALUES ($1, $2, 'process', 'connected')",
        compute_endpoint_backend_id,
        compute_endpoint_id
    )
    .execute(pool)
    .await
    .expect("seed workflow runtime process backend");
    sqlx::query!(
        "INSERT INTO published_snapshots \
             (id, lab_id, repo_id, commit_sha, manifest, discovery_payload, scan_errors) \
         VALUES ($1, $2, $3, $4, '{}'::jsonb, $5, '[]'::jsonb)",
        Uuid::new_v4(),
        lab_id,
        athena_core_control::normalize_repo_identity(&repo_url),
        &commit_sha,
        &stored_snapshot
    )
    .execute(pool)
    .await
    .expect("seed exact published workflow snapshot");
    sqlx::query!(
        "INSERT INTO artifacts \
         (id, lab_id, created_by, name, tags, metadata, source_kind, external_uri) \
         VALUES ($1, $2, $3, 'callback-result', ARRAY[]::varchar[], '{}'::jsonb, \
                 'external', 's3://workflow-runtime/callback-result')",
        empty_workflow_artifact_id,
        lab_id,
        user_id
    )
    .execute(pool)
    .await
    .expect("seed empty-workflow result artifact");

    Fixture {
        user_id,
        lab_id,
        compute_pool_id,
        compute_endpoint_id,
        compute_endpoint_backend_id,
        connection_generation: 1,
        repo_url,
        commit_sha,
        discovery_snapshot: snapshot,
    }
}

fn compile_plan(fixture: &Fixture) -> ExecutableWorkflow {
    let code_ref = CodeRef::try_new(&fixture.repo_url, &fixture.commit_sha).unwrap();
    let payload = compile_native_workflow_snapshot(
        &NativeCompileRequest {
            discovery_snapshot: &fixture.discovery_snapshot,
            workflow_key: WORKFLOW_KEY,
            code_ref: &code_ref,
            input_values: &[],
            config_overrides: None,
            launch_policy: Some(&serde_json::json!({
                "defaults": {"placement": {"queue_timeout_s": 123}},
                "overrides": [{
                    "block": {"repo_url": fixture.repo_url,
                    "block_key": "blocks/first.py:first"},
                    "placement": {"priority": 8}
                }, {"node": PARENT_NODE_ID, "placement": {"priority": 1}}]
            })),
            gates: Vec::new(),
            cross_repo: &BTreeMap::new(),
        },
        &project_logical_value,
    )
    .expect("compile adaptive workflow");
    let stored_spec = &payload.workflow_spec;
    let WorkflowNodeKind::Call(root_call) = &stored_spec.ir.nodes[0].kind else {
        panic!("root node must remain a call")
    };
    assert_eq!(
        root_call.source,
        CallSource::Block("blocks/generate.py:generate".into()),
        "authored workflow remains a generic block call"
    );
    assert_eq!(
        payload.execution[PARENT_NODE_ID]
            .leaf()
            .unwrap()
            .path_and_entrypoint()
            .0,
        "blocks/generate.py",
        "ordinary block calls stay worker-executable leaves"
    );
    payload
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

async fn create_started_run(
    store: &PgCoreControlStore,
    fixture: &Fixture,
    compiled_plan: &ExecutableWorkflow,
    _safety: ExpansionSafetyLimits,
) -> Uuid {
    let initial_attempts =
        initial_attempt_specs_from_payload(compiled_plan).expect("initial attempt specs");
    let created = store
        .create_prepared_run(
            &format!("workflow-runtime-create-{}", Uuid::new_v4()),
            PreparedRunCreate {
                lab_id: fixture.lab_id,
                experiment_id: None,
                principal_user_id: fixture.user_id,
                principal_credential_id: None,
                authority: athena_core_control::AgentAuthority::Owner,
                launch_source: launch_source(fixture),
                root_selection_fence: None,
                name: Some("Adaptive runtime oracle".to_string()),
                workflow_key: WORKFLOW_KEY.to_string(),
                launch_session_id: None,
                launch_transcript_id: None,
                wake_transcript_seed: None,
                admission: PreparedRunAdmission {
                    max_concurrent_runs_for_team: i64::MAX,
                    storage_policy: StorageAdmissionPolicy::hard_cap(i64::MAX)
                        .expect("unlimited test storage policy"),
                },
                compiled_plan: compiled_plan.clone(),
                gates: Vec::new(),
                initial_attempts,
                launch_command: None,
            },
        )
        .await
        .expect("create sessionless published-ref run");
    let run_id = created.run_id;
    store
        .transition_run_status(
            &format!("workflow-runtime-start-{}", Uuid::new_v4()),
            run_id,
            RunStatus::Created,
            RunStatus::Running,
            None,
        )
        .await
        .expect("start adaptive runtime run");
    run_id
}

async fn attempts_until(
    store: &PgCoreControlStore,
    run_id: Uuid,
    description: &str,
    predicate: impl Fn(&[AttemptProjectionRow]) -> bool,
) -> Vec<AttemptProjectionRow> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    loop {
        let attempts = store
            .list_run_attempts(run_id)
            .await
            .expect("list run attempts");
        if predicate(&attempts) {
            return attempts;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for {description}; attempts={:?}",
            attempts
                .iter()
                .map(|attempt| (&attempt.node_id, attempt.status, &attempt.resolution))
                .collect::<Vec<_>>()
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
        .expect("read workflow runtime policy cursor");
        if caught_up {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for run {run_id} policy evaluation"
        );
        sleep(Duration::from_millis(20)).await;
    }
}

async fn claim_and_start(
    store: &PgCoreControlStore,
    fixture: &Fixture,
    attempt: &AttemptProjectionRow,
    tag: &str,
) -> AttemptCallbackIdentity {
    claim_and_start_with_backend(
        store,
        fixture,
        attempt,
        tag,
        fixture.compute_endpoint_backend_id,
        RunnerCapabilities::Process,
    )
    .await
}

async fn claim_and_start_with_backend(
    store: &PgCoreControlStore,
    fixture: &Fixture,
    attempt: &AttemptProjectionRow,
    tag: &str,
    compute_endpoint_backend_id: Uuid,
    runner_capabilities: RunnerCapabilities,
) -> AttemptCallbackIdentity {
    wait_for_policy_barrier(store, attempt.run_id).await;
    let dispatch_id = format!("workflow-runtime-{tag}-{}", attempt.execution_attempt_id);
    let dispatch_token = format!(
        "workflow-runtime-token-{tag}-{}",
        attempt.execution_attempt_id
    );
    store
        .claim_attempt_dispatch(
            &format!("workflow-runtime-claim-{tag}-{}", Uuid::new_v4()),
            attempt.execution_attempt_id,
            AttemptDispatchClaim {
                max_concurrent_attempts_per_run: 10_000,
                dispatch_id: dispatch_id.clone(),
                dispatch_token: dispatch_token.clone(),
                claimed_connection_generation: fixture.connection_generation,
                connection_owner_id: None,
                workspace_id: None,
                compute_pool_id: fixture.compute_pool_id,
                effective_cache_key: attempt.effective_cache_key.clone(),
                execution_backend: match &runner_capabilities {
                    RunnerCapabilities::Process => {
                        athena_core_control::discovery_model::ExecutionBackend::Process
                    }
                    RunnerCapabilities::Docker { .. } => {
                        athena_core_control::discovery_model::ExecutionBackend::Docker
                    }
                    RunnerCapabilities::Kubernetes { .. } => {
                        athena_core_control::discovery_model::ExecutionBackend::Kubernetes
                    }
                },
                compute_endpoint_id: Some(fixture.compute_endpoint_id),
                compute_endpoint_backend_id,
                node_config: attempt.node_config.clone(),
                node_inputs: attempt.node_inputs.clone(),
                node_environment: attempt.node_environment.clone(),
                code_bundle_ref: None,
                lease_expires_at: None,
                dispatch_message: None,
                runner_capabilities,
            },
        )
        .await
        .expect("claim queued runtime attempt");
    wait_for_policy_barrier(store, attempt.run_id).await;
    let identity = AttemptCallbackIdentity {
        dispatch_id,
        capability: ActionAttemptCapability::new(dispatch_token)
            .expect("runtime callback capability"),
        owner: AttemptCallbackOwner::ComputeEndpoint {
            execution_attempt_id: attempt.execution_attempt_id,
            run_id: attempt.run_id,
            node_id: attempt.node_id.clone(),
            compute_endpoint_id: fixture.compute_endpoint_id,
            compute_endpoint_backend_id,
            connection_generation: fixture.connection_generation,
        },
    };
    let started = athena_core_control_service::store::action_tasks::claim_action_task(
        store.pool(),
        None,
        athena_core_control_service::store::ActionTaskClaim {
            identity: athena_core_control_service::store::ActionAttemptIdentity {
                execution_attempt_id: attempt.execution_attempt_id,
                compute_endpoint_id: fixture.compute_endpoint_id,
                compute_endpoint_backend_id,

                dispatch_id: identity.dispatch_id.clone(),
                capability: identity.capability.clone(),
            },
            lease_ttl_seconds: 120,
        },
    )
    .await
    .expect("claim runtime task inputs");
    assert_eq!(
        started.attempt.expect("started attempt").status,
        AttemptStatus::Running
    );
    identity
}

fn attempt<'a>(attempts: &'a [AttemptProjectionRow], node_id: &str) -> &'a AttemptProjectionRow {
    attempts
        .iter()
        .find(|attempt| attempt.node_id == node_id)
        .unwrap_or_else(|| panic!("missing attempt {node_id}"))
}

async fn runtime_calls_until(
    store: &PgCoreControlStore,
    parent_execution_attempt_id: Uuid,
    description: &str,
    predicate: impl Fn(&[RuntimeCallProjectionRow]) -> bool,
) -> Vec<RuntimeCallProjectionRow> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    loop {
        let calls = store
            .list_runtime_calls_for_parent_attempt(parent_execution_attempt_id)
            .await
            .expect("list runtime calls for parent attempt");
        if predicate(&calls) {
            return calls;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for {description}; calls={:?}",
            calls
                .iter()
                .map(|call| (
                    &call.call_key,
                    call.state,
                    call.child_root_node_id.as_deref()
                ))
                .collect::<Vec<_>>()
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn runtime_call_coordinator_pages_past_waiting_prefix_oracle() {
    let Some(pool) = connect().await else {
        return;
    };
    let store = PgCoreControlStore::new(pool.clone());
    let fixture = seed_fixture(&pool).await;
    let safety = ExpansionSafetyLimits::default();
    let compiled_plan = compile_plan(&fixture);
    let runtime = RuntimePlaneState::default();
    let coordinator = spawn_run_coordinator(
        athena_control_api::data_plane::DataPlaneState::default(),
        store.clone(),
        runtime.clone(),
        athena_control_api::edition::core_edition().limits,
        RunEngineConfig {
            max_concurrent_ticks: 2,
            poll_interval: Duration::from_secs(60),
            lease_ttl: std::time::Duration::from_secs(15),
            idle_recheck: std::time::Duration::from_millis(50),
            expansion_safety: safety,
        },
    );
    let policy_evaluator = spawn_test_policy_evaluator(store.clone(), runtime.clone());

    let run_id = create_started_run(&store, &fixture, &compiled_plan, safety).await;
    wake_scheduler(&runtime);
    let attempts = attempts_until(
        &store,
        run_id,
        "fairness parent pending placement",
        |attempts| attempt(attempts, PARENT_NODE_ID).status == AttemptStatus::PendingPlacement,
    )
    .await;
    let parent = attempt(&attempts, PARENT_NODE_ID).clone();
    let _parent_identity =
        claim_and_start(&store, &fixture, &parent, "reconciliation-fairness-parent").await;

    let waiting_call_ids = (0..128).map(|_| Uuid::new_v4()).collect::<Vec<_>>();
    let waiting_attempt_ids = (0..128).map(|_| Uuid::new_v4()).collect::<Vec<_>>();
    let waiting_call_keys = (0..128)
        .map(|index| format!("waiting-{index:03}"))
        .collect::<Vec<_>>();
    let waiting_child_root_node_ids = waiting_call_ids
        .iter()
        .map(|runtime_call_id| format!("runtime/{runtime_call_id}/root"))
        .collect::<Vec<_>>();
    let later_pending_id = Uuid::new_v4();
    let later_terminal_id = Uuid::new_v4();
    let later_terminal_attempt_id = Uuid::new_v4();
    let later_terminal_child_root_node_id = format!("runtime/{later_terminal_id}/root");

    let mut seed_tx = pool.begin().await.expect("begin fairness fixture");
    sqlx::query_scalar!(
        r#"SELECT id AS "id!" FROM runs WHERE id = $1 FOR UPDATE"#,
        run_id,
    )
    .fetch_one(&mut *seed_tx)
    .await
    .expect("lock fairness run before seeding child state");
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
            version,
            created_at,
            updated_at
        )
        SELECT seeded.runtime_call_id,
               $4, (SELECT run_id FROM execution_attempts WHERE id = $4),
               seeded.call_key,
               $5,
               'running',
               '{"kind":"block","block_key":"blocks/first.py:first"}'::jsonb,
               jsonb_build_object('repo_url', $6::text, 'commit_sha', $7::text),
               '[]'::jsonb,
               seeded.child_root_node_id,
               1,
               now() - interval '1 day',
               now() - interval '1 day'
        FROM UNNEST($1::uuid[], $2::text[], $3::text[])
             AS seeded(runtime_call_id, call_key, child_root_node_id)
        "#,
        &waiting_call_ids,
        &waiting_call_keys,
        &waiting_child_root_node_ids,
        parent.execution_attempt_id,
        "a".repeat(64),
        &fixture.repo_url,
        &fixture.commit_sha,
    )
    .execute(&mut *seed_tx)
    .await
    .expect("seed nonprogressing runtime-call prefix");
    sqlx::query!(
        r#"
        INSERT INTO execution_attempts (
            id,
            execution_plan_id,
            run_id,
            node_id,
            parent_node_id,
            parent_attempt_id,
            runtime_call_id,
            attempt_number,
            status,
            resolution,
            materialized_node,
            placement_backends,
            execution_backend,
            queue_timeout_s,
            priority,
            system_retry_count,
            system_retry_limit,
            runner_reconnect_grace_s,
            placement_failures,
            started_at,
            created_at
        )
        SELECT seeded.execution_attempt_id,
               parent.execution_plan_id,
               parent.run_id,
               seeded.child_root_node_id,
               parent.node_id,
               parent.id,
               seeded.runtime_call_id,
               1,
               'running',
               'executed',
               parent.materialized_node,
               '["process"]'::jsonb,
               'process',
               86400,
               5,
               0,
               2,
               60,
               '[]'::jsonb,
               now() - interval '1 day',
               now() - interval '1 day'
        FROM UNNEST($1::uuid[], $2::uuid[], $3::text[])
             AS seeded(execution_attempt_id, runtime_call_id, child_root_node_id)
        CROSS JOIN execution_attempts AS parent
        WHERE parent.id = $4
        "#,
        &waiting_attempt_ids,
        &waiting_call_ids,
        &waiting_child_root_node_ids,
        parent.execution_attempt_id,
    )
    .execute(&mut *seed_tx)
    .await
    .expect("seed nonterminal children for runtime-call prefix");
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
            version,
            created_at,
            updated_at
        )
        VALUES (
            $1,
            $2, (SELECT run_id FROM execution_attempts WHERE id = $2),
            'later-pending',
            $3,
            'pending',
            '{"kind":"block","block_key":"blocks/first.py:first"}'::jsonb,
            jsonb_build_object('repo_url', $4::text, 'commit_sha', $5::text),
            '["result"]'::jsonb,
            1,
            now() - interval '1 hour',
            now() - interval '1 hour'
        )
        "#,
        later_pending_id,
        parent.execution_attempt_id,
        "b".repeat(64),
        &fixture.repo_url,
        &fixture.commit_sha,
    )
    .execute(&mut *seed_tx)
    .await
    .expect("seed later pending runtime call");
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
            version,
            created_at,
            updated_at
        )
        VALUES (
            $1,
            $2, (SELECT run_id FROM execution_attempts WHERE id = $2),
            'later-terminal',
            $3,
            'running',
            '{"kind":"block","block_key":"blocks/first.py:first"}'::jsonb,
            jsonb_build_object('repo_url', $5::text, 'commit_sha', $6::text),
            '[]'::jsonb,
            $4,
            1,
            now() - interval '30 minutes',
            now() - interval '30 minutes'
        )
        "#,
        later_terminal_id,
        parent.execution_attempt_id,
        "c".repeat(64),
        &later_terminal_child_root_node_id,
        &fixture.repo_url,
        &fixture.commit_sha,
    )
    .execute(&mut *seed_tx)
    .await
    .expect("seed later terminal runtime call");
    sqlx::query!(
        r#"
        INSERT INTO execution_attempts (
            id,
            execution_plan_id,
            run_id,
            node_id,
            parent_node_id,
            parent_attempt_id,
            runtime_call_id,
            attempt_number,
            status,
            resolution,
            materialized_node,
            placement_backends,
            execution_backend,
            queue_timeout_s,
            priority,
            system_retry_count,
            system_retry_limit,
            runner_reconnect_grace_s,
            placement_failures,
            started_at,
            completed_at,
            created_at
        )
        SELECT $1,
               parent.execution_plan_id,
               parent.run_id,
               $3,
               parent.node_id,
               parent.id,
               $2,
               1,
               'succeeded',
               'executed',
               parent.materialized_node,
               '["process"]'::jsonb,
               'process',
               86400,
               5,
               0,
               2,
               60,
               '[]'::jsonb,
               now() - interval '30 minutes',
               now() - interval '30 minutes',
               now() - interval '30 minutes'
        FROM execution_attempts AS parent
        WHERE parent.id = $4
        "#,
        later_terminal_attempt_id,
        later_terminal_id,
        &later_terminal_child_root_node_id,
        parent.execution_attempt_id,
    )
    .execute(&mut *seed_tx)
    .await
    .expect("seed succeeded child for later runtime call");
    seed_tx.commit().await.expect("commit fairness fixture");

    wake_scheduler(&runtime);
    let reconciled_calls = runtime_calls_until(
        &store,
        parent.execution_attempt_id,
        "coordinator reconciliation beyond a full waiting page",
        |calls| {
            let states = calls
                .iter()
                .map(|call| (call.runtime_call_id, call.state))
                .collect::<BTreeMap<_, _>>();
            states.get(&later_pending_id) == Some(&RuntimeCallState::Running)
                && states.get(&later_terminal_id) == Some(&RuntimeCallState::Succeeded)
        },
    )
    .await;
    assert_eq!(reconciled_calls.len(), 130);
    let calls_by_id = reconciled_calls
        .iter()
        .map(|call| (call.runtime_call_id, call))
        .collect::<BTreeMap<_, _>>();
    assert!(
        waiting_call_ids.iter().all(|runtime_call_id| {
            calls_by_id
                .get(runtime_call_id)
                .is_some_and(|call| call.state == RuntimeCallState::Running)
        }),
        "the full older page must remain Running while the coordinator progresses later calls"
    );
    let later_pending = calls_by_id
        .get(&later_pending_id)
        .expect("later pending runtime call");
    assert_eq!(later_pending.state, RuntimeCallState::Running);
    assert_eq!(
        later_pending.child_root_node_id.as_deref(),
        Some(format!("runtime/{later_pending_id}/root").as_str())
    );
    let later_terminal = calls_by_id
        .get(&later_terminal_id)
        .expect("later terminal runtime call");
    assert_eq!(later_terminal.state, RuntimeCallState::Succeeded);
    assert!(later_terminal.outputs.is_empty());

    let final_attempts = store
        .list_run_attempts(run_id)
        .await
        .expect("list fairness attempts");
    let child = final_attempts
        .iter()
        .find(|attempt| attempt.runtime_call_id == Some(later_pending_id))
        .expect("materialized later child");
    let child_node = child
        .materialized_node
        .as_ref()
        .expect("persisted child node");
    assert_eq!(child_node.policy.placement.priority, 8);
    assert_eq!(child_node.policy.placement.queue_timeout_s, 123);
    assert!(child.parent_attempt_id.is_some());
    assert!(waiting_call_ids.iter().all(|runtime_call_id| {
        final_attempts.iter().any(|attempt| {
            attempt.runtime_call_id == Some(*runtime_call_id)
                && attempt.status == AttemptStatus::Running
        })
    }));

    runtime.shutdown.cancel();
    tokio::time::timeout(Duration::from_secs(5), coordinator)
        .await
        .expect("run coordinator shutdown timeout")
        .expect("run coordinator task");
    tokio::time::timeout(Duration::from_secs(5), policy_evaluator)
        .await
        .expect("policy evaluator shutdown timeout")
        .expect("policy evaluator task");
}
