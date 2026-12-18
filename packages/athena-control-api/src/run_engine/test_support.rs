//! Durable fixtures shared by the execution lifecycle regression tests.
use athena_core_control::workflow_model::executable::ExecutableWorkflow;
use athena_core_control::{
    cross_repo::CodeRef,
    discovery_model::*,
    logical_value::{EncodedValue, EncodedValueBody},
    workflow_compile_native::{
        compile_native_workflow_snapshot, project_logical_value, NativeCompileRequest,
    },
    workflow_model::*,
    AttemptStatus, PublishedRefSelector, RunLaunchSource, RunStatus,
};
use athena_core_control_service::store::{
    storage_usage::StorageAdmissionPolicy, AttemptProjectionRow, PgCoreControlStore,
    PreparedRunAdmission, PreparedRunCreate,
};
use std::collections::BTreeMap;
use uuid::Uuid;

#[path = "../../../athena-core-control-service/test_support/postgres_fixtures.rs"]
mod postgres;

pub(crate) struct Fixture {
    pub(crate) store: PgCoreControlStore,
    pub(crate) user_id: Uuid,
    pub(crate) lab_id: Uuid,
    pub(crate) pool_id: Uuid,
    pub(crate) run_id: Uuid,
    pub(crate) plan: ExecutableWorkflow,
}

impl Fixture {
    pub(crate) async fn scheduler_store(
        &self,
    ) -> athena_core_control_service::store::RunSchedulerStore {
        scheduler_store(&self.store, self.run_id).await
    }

    pub(crate) async fn sibling(&self) -> Fixture {
        let run_id = create_run(&self.store, self.lab_id, self.user_id, &self.plan).await;
        let sibling = Fixture {
            store: self.store.clone(),
            user_id: self.user_id,
            lab_id: self.lab_id,
            pool_id: self.pool_id,
            run_id,
            plan: self.plan.clone(),
        };
        sibling.settle_policy().await;
        sibling
    }

    pub(crate) async fn attempt(&self, node_id: &str) -> AttemptProjectionRow {
        self.store
            .list_run_attempts(self.run_id)
            .await
            .unwrap()
            .into_iter()
            .find(|a| a.node_id == node_id)
            .unwrap()
    }

    pub(crate) async fn settle_policy(&self) {
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                let caught_up = sqlx::query_scalar!(
                    "SELECT policy.applied_sequence = head.available_sequence AS \"caught_up!\" \
                     FROM run_policy_state policy JOIN run_event_heads head ON head.run_id = policy.run_id \
                     WHERE policy.run_id = $1", self.run_id)
                    .fetch_one(self.store.pool()).await.unwrap();
                if caught_up { break; }
                self.store.evaluate_next_policy_batch(512).await.unwrap();
            }
        }).await.unwrap();
    }

    pub(crate) async fn complete_producer(&self, cache_key: Option<&str>) -> Uuid {
        let producer = self.attempt("producer").await;
        let output_id = Uuid::new_v4();
        // A retained completed producer is the starting point for scheduling
        // recovery. The tests exercise readers and reuse, not upload admission.
        sqlx::query!(
            "INSERT INTO managed_artifact_blobs (id, lab_id, content_hash, size_bytes, ref_count) \
             VALUES ($1, $2, $3, 4, 1)",
            Uuid::new_v4(),
            self.lab_id,
            "ab".repeat(32),
        )
        .execute(self.store.pool())
        .await
        .unwrap();
        sqlx::query!(
            "UPDATE team_storage_usage usage SET managed_blob_bytes = managed_blob_bytes + 4 \
             FROM labs WHERE labs.id = $1 AND usage.team_id = labs.team_id",
            self.lab_id,
        )
        .execute(self.store.pool())
        .await
        .unwrap();
        let value =
            serde_json::to_value(athena_core_control::logical_value::LogicalValue::BlobRef(
                athena_core_control::logical_value::BlobRef {
                    blob_id: format!("sha256:{}", "ab".repeat(32)),
                    content_digest: "ab".repeat(32),
                    size_bytes: 4,
                    media_type: Some("application/json".into()),
                    codec: Some("json".into()),
                },
            ))
            .unwrap();
        sqlx::query!(
            "INSERT INTO execution_outputs (id, owner_kind, execution_attempt_id, lab_id, run_id, node_id, \
             output_name, resolution_origin, effective_cache_key, output_generation_id, value, tags, output_metadata) \
             VALUES ($1, 'attempt', $2, $3, $4, 'producer', 'result', 'executed', $5, $6, $7, '[]', '{}')",
            output_id, producer.execution_attempt_id, self.lab_id, self.run_id, cache_key,
            Uuid::new_v4(), value,
        ).execute(self.store.pool()).await.unwrap();
        sqlx::query!("INSERT INTO execution_output_references (execution_output_id, path, content_hash) VALUES ($1, '', $2)",
            output_id, "ab".repeat(32)).execute(self.store.pool()).await.unwrap();
        sqlx::query!(
            "UPDATE execution_attempts SET status = 'succeeded', completed_at = now(), \
             effective_cache_key = $2 WHERE id = $1",
            producer.execution_attempt_id,
            cache_key,
        )
        .execute(self.store.pool())
        .await
        .unwrap();
        output_id
    }
}

pub(crate) async fn fixture(with_branch: bool) -> Option<Fixture> {
    fixture_with_map(with_branch, None).await
}

pub(crate) async fn map_fixture(map: MapNode) -> Option<Fixture> {
    fixture_with_map(false, Some(map)).await
}

async fn fixture_with_map(with_branch: bool, map: Option<MapNode>) -> Option<Fixture> {
    let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
        return None;
    };
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(8)
        .connect(&url)
        .await
        .unwrap();
    let user_id = Uuid::new_v4();
    let lab_id = Uuid::new_v4();
    let pool_id = Uuid::new_v4();
    postgres::seed_user_with_personal_team(
        &pool,
        user_id,
        format!("execution-{user_id}@example.test"),
    )
    .await;
    let team_id = sqlx::query_scalar!("SELECT personal_team_id FROM users WHERE id = $1", user_id)
        .fetch_one(&pool)
        .await
        .unwrap();
    sqlx::query!("INSERT INTO labs (id, creator_id, team_id, name, slug, default_branch) VALUES ($1, $2, $3, 'Execution test', $4, 'main')",
        lab_id, user_id, team_id, format!("execution-{lab_id}")).execute(&pool).await.unwrap();
    sqlx::query!(
        "INSERT INTO lab_members (id, lab_id, user_id, role) VALUES ($1, $2, $3, 'editor')",
        Uuid::new_v4(),
        lab_id,
        user_id
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query!(
        "INSERT INTO team_storage_usage (id, team_id, managed_blob_bytes) VALUES ($1, $2, 0)",
        Uuid::new_v4(),
        team_id
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query!("INSERT INTO compute_pools (id, lab_id, scope, owner_user_id, name, metadata) VALUES ($1, $2, 'personal', $3, 'default', '{}')",
        pool_id, lab_id, user_id).execute(&pool).await.unwrap();
    let mut nodes = vec![WorkflowNode {
        id: "producer".into(),
        label: "Producer".into(),
        inputs: vec![],
        kind: WorkflowNodeKind::Call(CallNode {
            source: CallSource::Block("blocks/producer.py:producer".into()),
            code_selector: None,
            allow_failure: false,
        }),
    }];
    if with_branch {
        nodes.push(WorkflowNode {
            id: "branch".into(),
            label: "Branch".into(),
            inputs: vec![],
            kind: WorkflowNodeKind::Branch(BranchNode {
                condition: ValueExpression::OutputReference {
                    node_id: "producer".into(),
                    output_name: "result".into(),
                },
                then_ir: WorkflowIr {
                    nodes: vec![],
                    outputs: vec![],
                },
                else_ir: None,
            }),
        });
    }
    let outputs = if let Some(map) = map {
        let outputs = map
            .body_ir
            .outputs
            .iter()
            .map(|output| NamedValueExpression {
                name: output.name.clone(),
                value: ValueExpression::OutputReference {
                    node_id: "producer".into(),
                    output_name: output.name.clone(),
                },
            })
            .collect::<Vec<_>>();
        nodes[0].kind = WorkflowNodeKind::Map(map);
        outputs
    } else {
        Vec::new()
    };
    let workflow = WorkflowSpec::try_new(
        WorkflowInterface {
            inputs: vec![],
            outputs: outputs.iter().map(|output| output.name.clone()).collect(),
        },
        WorkflowIr { nodes, outputs },
        WorkflowValidationMode::Complete,
    )
    .unwrap();
    let snapshot = NativeDiscoverySnapshot::try_new(
        BlockRegistry::try_new(
            REGISTRY_REVISION_V2,
            vec![DiscoveredBlock {
                block_key: "blocks/producer.py:producer".into(),
                name: "Producer".into(),
                inputs: vec![],
                outputs: vec!["result".into()],
                config_ref: None,
                secrets: vec![],
                description: None,
                language: "python".into(),
                environment: BlockEnvironment {
                    image: None,
                    image_spec: None,
                    executable: vec!["python".into()],
                    resources: AuthoredResourceSpec::default(),
                    backends: vec![ExecutionBackend::Process],
                    environment_variables: vec![],
                },
            }],
            vec![DiscoveredWorkflow {
                workflow_key: "workflows/test.py:test".into(),
                name: "Test".into(),
                spec: workflow,
                description: None,
                language: "python".into(),
            }],
        )
        .unwrap(),
        vec![BlockConfigEntry {
            block_key: "blocks/producer.py:producer".into(),
            is_composed: false,
            config: EncodedValue {
                codec: BLOCK_CONFIG_CODEC.into(),
                body: EncodedValueBody::InlineBytes(b"{}".to_vec()),
                media_type: Some(BLOCK_CONFIG_MEDIA_TYPE.into()),
                schema_uri: Some(BLOCK_CONFIG_SCHEMA_URI.into()),
            },
        }],
        vec![],
        vec![],
        BTreeMap::from([("python".into(), "test".into())]),
    )
    .unwrap();
    let code_ref = CodeRef::try_new("https://example.test/execution.git", &"a".repeat(40)).unwrap();
    let plan = compile_native_workflow_snapshot(
        &NativeCompileRequest {
            discovery_snapshot: &snapshot,
            workflow_key: "workflows/test.py:test",
            code_ref: &code_ref,
            input_values: &[],
            config_overrides: None,
            launch_policy: None,
            gates: vec![],
            cross_repo: &BTreeMap::new(),
        },
        &project_logical_value,
    )
    .unwrap();
    sqlx::query!("INSERT INTO published_snapshots (id, lab_id, repo_id, commit_sha, manifest, discovery_payload, scan_errors) VALUES ($1, $2, $3, $4, '{}', $5, '[]')",
        Uuid::new_v4(), lab_id, code_ref.repo_url, code_ref.commit_sha, snapshot.to_storage_json().unwrap())
        .execute(&pool).await.unwrap();
    let store = PgCoreControlStore::new(pool);
    let run_id = create_run(&store, lab_id, user_id, &plan).await;
    let fixture = Fixture {
        store,
        user_id,
        lab_id,
        pool_id,
        run_id,
        plan,
    };
    fixture.settle_policy().await;
    assert_eq!(
        fixture.attempt("producer").await.status,
        AttemptStatus::Pending
    );
    Some(fixture)
}

async fn create_run(
    store: &PgCoreControlStore,
    lab_id: Uuid,
    user_id: Uuid,
    plan: &ExecutableWorkflow,
) -> Uuid {
    let code_ref = CodeRef::try_new("https://example.test/execution.git", &"a".repeat(40)).unwrap();
    let created = store
        .create_prepared_run(
            &format!("execution-create-{}", Uuid::new_v4()),
            PreparedRunCreate {
                lab_id,
                experiment_id: None,
                principal_user_id: user_id,
                principal_credential_id: None,
                authority: athena_core_control::AgentAuthority::Owner,
                launch_source: RunLaunchSource::PublishedRef {
                    repo_id: code_ref.repo_url.clone(),
                    repo_url: code_ref.repo_url.clone(),
                    requested_ref: PublishedRefSelector::Commit {
                        commit_sha: code_ref.commit_sha.clone(),
                    },
                    commit_sha: code_ref.commit_sha.clone(),
                },
                root_selection_fence: None,
                name: None,
                workflow_key: "workflows/test.py:test".into(),
                launch_session_id: None,
                launch_transcript_id: None,
                wake_transcript_seed: None,
                admission: PreparedRunAdmission {
                    max_concurrent_runs_for_team: i64::MAX,
                    storage_policy: StorageAdmissionPolicy::hard_cap(i64::MAX).unwrap(),
                },
                compiled_plan: plan.clone(),
                gates: vec![],
                initial_attempts: super::initial_attempt_specs_from_payload(&plan).unwrap(),
                launch_command: None,
            },
        )
        .await
        .unwrap();
    let run_id = created.run_id;
    store
        .transition_run_status(
            &format!("execution-start-{}", Uuid::new_v4()),
            run_id,
            RunStatus::Created,
            RunStatus::Running,
            None,
        )
        .await
        .unwrap();
    run_id
}

#[tokio::test]
async fn loop_request_identity_tracks_durable_state_independently_of_user_config() {
    use athena_core_control::AttemptExpansionState;
    let Some(fixture) = fixture(false).await else {
        return;
    };
    let mut attempt = fixture.attempt("producer").await;
    attempt.status = AttemptStatus::Running;
    let config = serde_json::json!({"_athena_expansion": {"user": "owned"}});
    attempt.node_config = Some(config.clone());
    let identity = |attempt: &AttemptProjectionRow| {
        super::engine_request_id(
            "advance-loop",
            attempt.execution_attempt_id,
            super::attempt_phase(attempt),
        )
    };
    let before = identity(&attempt);
    attempt.expansion_state = Some(AttemptExpansionState::Loop {
        iteration: 0,
        child_node_ids: vec!["loop/iter_0/child".into()],
        output_exprs: Default::default(),
        next_state: Default::default(),
    });
    let first = identity(&attempt);
    assert_ne!(before, first);
    let durable_value = attempt.expansion_state.clone().unwrap().into_value();
    attempt.expansion_state = Some(AttemptExpansionState::from_value(&durable_value).unwrap());
    assert_eq!(
        identity(&attempt),
        first,
        "restart reuses the committed phase identity"
    );
    if let Some(AttemptExpansionState::Loop {
        iteration,
        child_node_ids,
        ..
    }) = &mut attempt.expansion_state
    {
        *iteration = 1;
        *child_node_ids = vec!["loop/iter_1/child".into()];
    }
    assert_ne!(
        identity(&attempt),
        first,
        "the next iteration cannot replay an earlier phase"
    );
    assert_eq!(attempt.node_config, Some(config));
}

/// Bind direct tick regression tests to a real durable ownership generation.
pub(crate) async fn scheduler_store(
    store: &PgCoreControlStore,
    run_id: Uuid,
) -> athena_core_control_service::store::RunSchedulerStore {
    let owner = Uuid::new_v4();
    let claim = sqlx::query_as!(
        athena_core_control_service::store::RunSchedulerClaim,
        r#"UPDATE run_schedules SET owner_process_id = $2, generation = generation + 1,
            lease_expires_at = clock_timestamp() + interval '2 minutes',
            next_tick_at = clock_timestamp()
            WHERE run_id = $1
            RETURNING run_id, owner_process_id AS "owner_process_id!", generation"#,
        run_id,
        owner,
    )
    .fetch_one(store.pool())
    .await
    .unwrap();
    store.for_run_scheduler(claim)
}
