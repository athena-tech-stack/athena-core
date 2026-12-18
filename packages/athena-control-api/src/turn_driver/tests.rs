use super::*;
use athena_core_control::tool_permission::{PermissionAction, PermissionDecision};
use athena_proto::common::v1::{Failure, FailureCertainty, FailureKind};
use athena_proto::runtime::worker::v1 as pb;

#[path = "inference_admission_tests.rs"]
mod inference_admission_tests;

#[path = "tool_selection_tests.rs"]
mod tool_selection_tests;

#[path = "session_context_tests.rs"]
mod session_context_tests;

fn test_failure(code: &str, message: &str, retryable: bool) -> Failure {
    let kind = match code {
        "provider_auth" => FailureKind::Unauthenticated,
        "provider_context_limit" => FailureKind::ResourceExhausted,
        "provider_timeout" | "provider_error" => FailureKind::Unavailable,
        "provider_protocol" | "provider_malformed_tool_call" => FailureKind::FailedPrecondition,
        _ => FailureKind::Internal,
    };
    Failure {
        kind: kind as i32,
        code: code.to_owned(),
        message: message.to_owned(),
        retryable,
        certainty: FailureCertainty::Known as i32,
    }
}

fn test_error_info(code: &str, message: &str, retryable: bool) -> pb::ErrorInfo {
    pb::ErrorInfo {
        failure: Some(test_failure(code, message, retryable)),
        ..Default::default()
    }
}

fn authorization(
) -> &'static athena_core_control_service::store::authorization::AuthorizationService {
    static AUTHORIZATION: std::sync::OnceLock<
        athena_core_control_service::store::authorization::AuthorizationService,
    > = std::sync::OnceLock::new();
    AUTHORIZATION.get_or_init(Default::default)
}

fn test_inference_config() -> &'static crate::config::InferenceConfig {
    static CONFIG: std::sync::OnceLock<crate::config::InferenceConfig> = std::sync::OnceLock::new();
    CONFIG.get_or_init(Default::default)
}

fn test_credential_cipher() -> athena_core_control_service::crypto::CredentialCipher {
    athena_core_control_service::crypto::CredentialCipher::from_keys(
        "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
        None,
    )
    .expect("test credential cipher")
}

fn test_tool_executor(pool: &PgPool) -> SessionToolExecutor {
    let runtime = RuntimePlaneState::default();
    SessionToolExecutor::new(
        crate::tool_application::execution::test_application(pool.clone(), 256)
            .expect("test tool application"),
        crate::session_fanout::SessionStreamFanout::new(pool.clone(), runtime),
    )
}

fn turn_driver_config() -> TurnDriverConfig {
    TurnDriverConfig {
        transcript_capacity_per_replica: 4,
        scheduler_interval: std::time::Duration::from_millis(250),
        claim_lease_ttl: std::time::Duration::from_secs(90),
        claim_heartbeat: std::time::Duration::from_secs(30),
    }
}

#[derive(Debug, Clone, Copy)]
struct TestModelRoute {
    model_id: Uuid,
    connection_id: Uuid,
    route_id: Uuid,
}

struct DeniedModelAccess;

struct DepletingInstallationAccess {
    remaining_admissions: std::sync::atomic::AtomicUsize,
}

#[tonic::async_trait]
impl crate::edition::DeploymentLimitsProvider for DeniedModelAccess {
    async fn default_team_limits(
        &self,
        _pool: &PgPool,
    ) -> Result<crate::edition::ResolvedTeamLimits, StoreError> {
        Ok(crate::edition::ResolvedTeamLimits::core_defaults())
    }

    async fn check_agent_access(
        &self,
        _pool: &PgPool,
        _team_id: Uuid,
    ) -> crate::edition::ModelAccessCheck {
        crate::edition::ModelAccessCheck {
            allowed: false,
            indeterminate: false,
            reason: "No platform credits remain. Add credits or upgrade to continue.".to_string(),
        }
    }
}

#[tonic::async_trait]
impl crate::edition::DeploymentLimitsProvider for DepletingInstallationAccess {
    async fn default_team_limits(
        &self,
        _pool: &PgPool,
    ) -> Result<crate::edition::ResolvedTeamLimits, StoreError> {
        Ok(crate::edition::ResolvedTeamLimits::core_defaults())
    }

    async fn check_installation_route_access(
        &self,
        _pool: &PgPool,
        _team_id: Uuid,
        _model_route_id: Uuid,
    ) -> crate::edition::ModelAccessCheck {
        let allowed = self
            .remaining_admissions
            .fetch_update(
                std::sync::atomic::Ordering::SeqCst,
                std::sync::atomic::Ordering::SeqCst,
                |remaining| remaining.checked_sub(1),
            )
            .is_ok();
        crate::edition::ModelAccessCheck {
            allowed,
            indeterminate: false,
            reason: "No platform credits remain. Add credits or upgrade to continue.".to_string(),
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn seed_test_model_route(
    pool: &PgPool,
    team_id: Uuid,
    model_key: &str,
    adapter: &str,
    connection_scope: &str,
    encrypted_credential: Option<String>,
    pricing: Option<(rust_decimal::Decimal, rust_decimal::Decimal)>,
) -> TestModelRoute {
    let model_id = Uuid::new_v4();
    let connection_id = Uuid::new_v4();
    let route_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO models \
             (id, scope, team_id, model_key, name, label, provenance, \
              context_window_tokens, auto_compact_input_tokens, is_active, sort_order) \
         VALUES ($1, 'team', $2, $3, $3, $3, 'test', 100000, 90000, true, 0)",
        model_id,
        team_id,
        model_key,
    )
    .execute(pool)
    .await
    .expect("test model");
    let (auth_mode, secret_source) = if encrypted_credential.is_some() {
        ("api_key_header", "encrypted")
    } else {
        ("none", "none")
    };
    let (connection_team_id, bootstrap_key) = match connection_scope {
        "installation" => (None, Some(format!("test-connection-{connection_id}"))),
        "team" => (Some(team_id), None),
        scope => panic!("invalid test connection scope {scope:?}"),
    };
    sqlx::query!(
        "INSERT INTO inference_connections \
             (id, scope, team_id, name, endpoint_url, auth_mode, auth_header_name, \
              secret_source, encrypted_credential, is_active, bootstrap_key) \
         VALUES ($1, $2, $3, $4, 'https://inference.test/v1', $5, $6, $7, $8, true, $9)",
        connection_id,
        connection_scope,
        connection_team_id,
        format!("test-{connection_id}"),
        auth_mode,
        (auth_mode == "api_key_header").then_some("x-api-key"),
        secret_source,
        encrypted_credential,
        bootstrap_key,
    )
    .execute(pool)
    .await
    .expect("test inference connection");
    let quota_pool = format!("test-quota-{route_id}");
    sqlx::query!(
        "INSERT INTO inference_quota_pools (key, requests_per_minute, tokens_per_minute) \
         VALUES ($1, 60000, 100000000)",
        &quota_pool,
    )
    .execute(pool)
    .await
    .expect("test quota pool");
    sqlx::query!(
        "INSERT INTO model_routes \
             (id, model_id, inference_connection_id, adapter, \
              is_active, sort_order, quota_pool_key) \
         VALUES ($1, $2, $3, $4, true, 0, $5)",
        route_id,
        model_id,
        connection_id,
        adapter,
        quota_pool,
    )
    .execute(pool)
    .await
    .expect("test model route");
    if let Some((input_rate, output_rate)) = pricing {
        sqlx::query!(
            "INSERT INTO model_route_pricing \
                 (id, model_route_id, input_rate_per_m, output_rate_per_m) \
             VALUES ($1, $2, $3, $4)",
            Uuid::new_v4(),
            route_id,
            input_rate,
            output_rate,
        )
        .execute(pool)
        .await
        .expect("test model route pricing");
    }
    TestModelRoute {
        model_id,
        connection_id,
        route_id,
    }
}

async fn test_model_access(
    pool: &PgPool,
    facts: &SessionFacts,
) -> model_access::ResolvedModelAccess {
    model_access::resolve_test_model_access(
        pool,
        facts.team_id,
        facts.model_route_id,
        "test-credential",
    )
    .await
    .expect("test model access")
}

async fn test_transcript_claim(
    pool: &PgPool,
    transcript_id: Uuid,
) -> runtime_claims::TranscriptDriverClaim {
    let (team_id, lifecycle_generation, adapter): (Uuid, i64, String) =
        athena_core_control_service::query_as_checked!(
            "SELECT lab.team_id, transcript.lifecycle_generation, route.adapter \
         FROM session_transcripts transcript \
         JOIN model_routes route ON route.id = transcript.model_route_id \
         JOIN athena_sessions session ON session.id = transcript.session_id \
         JOIN labs lab ON lab.id = session.lab_id WHERE transcript.id = $1",
            transcript_id
        )
        .fetch_one(pool)
        .await
        .expect("transcript claim facts");
    let candidate = runtime_claims::TranscriptRuntimeCandidate {
        transcript_id,
        team_id,
        lifecycle_generation,
        adapter,
        requires_inference_worker: true,
    };
    match runtime_claims::try_claim_transcript(
        pool,
        &candidate,
        Uuid::new_v4(),
        i64::MAX,
        std::time::Duration::from_secs(90),
    )
    .await
    .expect("claim transcript")
    {
        runtime_claims::TranscriptClaimOutcome::Claimed(claim) => claim,
        outcome => panic!("test transcript was not claimable: {outcome:?}"),
    }
}

fn model_content_blocks(blocks: Vec<Value>) -> Vec<worker_pb::ModelContentBlock> {
    blocks
        .into_iter()
        .map(|block| match block.get("type").and_then(Value::as_str) {
            Some("text") => worker_pb::ModelContentBlock {
                kind: Some(worker_pb::model_content_block::Kind::Text(
                    worker_pb::ModelTextBlock {
                        text: block
                            .get("text")
                            .and_then(Value::as_str)
                            .unwrap_or_default()
                            .to_string(),
                        stream_key: block
                            .get("stream_key")
                            .and_then(Value::as_str)
                            .unwrap_or_default()
                            .to_string(),
                    },
                )),
            },
            Some("tool_use") => worker_pb::ModelContentBlock {
                kind: Some(worker_pb::model_content_block::Kind::ToolCall(
                    worker_pb::ModelToolCall {
                        tool_use_id: block
                            .get("id")
                            .and_then(Value::as_str)
                            .unwrap_or_default()
                            .to_string(),
                        tool_name: block
                            .get("name")
                            .and_then(Value::as_str)
                            .unwrap_or_default()
                            .to_string(),
                        input_json_utf8: block
                            .get("input_json_utf8")
                            .and_then(Value::as_str)
                            .map(str::as_bytes)
                            .map(ToOwned::to_owned)
                            .unwrap_or_else(|| {
                                serde_json::to_vec(
                                    &block.get("input").cloned().unwrap_or(Value::Null),
                                )
                                .expect("test input serializes")
                            }),
                        model_tool_format: block
                            .get("model_tool_format")
                            .and_then(Value::as_str)
                            .unwrap_or_default()
                            .to_string(),
                    },
                )),
            },
            other => panic!("unsupported test content block: {other:?}"),
        })
        .collect()
}

fn test_inference_target(
    adapter: worker_pb::InferenceAdapter,
    model_key: &str,
) -> worker_pb::InferenceTarget {
    worker_pb::InferenceTarget {
        thinking: None,
        route_id: Uuid::new_v4().to_string(),
        adapter: adapter as i32,
        endpoint_url: "https://inference.test/v1".to_string(),
        model_key: model_key.to_string(),
        auth_scheme: worker_pb::InferenceAuthScheme::None as i32,
        ephemeral_credential: String::new(),
        auth_header_name: String::new(),
    }
}

fn assigned_target(spec: &worker_pb::ModelTurnSpec) -> &worker_pb::InferenceTarget {
    spec.inference_target
        .as_ref()
        .expect("assigned inference target")
}

fn all_visible_tool_revisions() -> std::collections::BTreeMap<String, String> {
    athena_core_control::session_tool_catalog_records()
        .into_iter()
        .map(|record| (record.name, record.revision))
        .collect()
}

fn stable_visible_tool_revisions() -> std::collections::BTreeMap<String, String> {
    athena_core_control::stable_session_tool_records()
        .into_iter()
        .map(|record| (record.name, record.revision))
        .collect()
}

fn classified_calls(blocks: Vec<Value>) -> Vec<ClassifiedToolCall> {
    let blocks = model_content_blocks(blocks);
    classify_tool_calls(
        observed_tool_calls(&blocks).expect("canonical provider blocks"),
        &all_visible_tool_revisions(),
    )
}

fn test_tool_actor() -> ToolActorRoute {
    ToolActorRoute {
        session_id: Uuid::new_v4(),
        transcript_id: Uuid::new_v4(),
        user_id: Uuid::new_v4(),
    }
}

fn session_server_routing_facts(facts: &SessionFacts) -> Value {
    ToolRoutingFacts {
        actor: ToolActorRoute {
            session_id: facts.session_id,
            transcript_id: facts.transcript_id,
            user_id: facts.user_id,
        },
        target_attachment_id: None,
        attachment_snapshot: Vec::new(),
        routing_error: None,
        input_error: None,
        model_tool_format: "function".to_string(),
    }
    .into_value()
}

#[test]
fn build_planned_calls_classifies_a_session_tool_from_content() {
    let calls = classified_calls(vec![json!({
        "type": "tool_use",
        "id": "tu_1",
        "name": "athena_run_get",
        "input": {"action": "list", "scope": "session"},
    })]);
    let planned = build_planned_calls(&calls, "skip", test_tool_actor(), &[], &[]);
    assert_eq!(planned.len(), 1);
    assert_eq!(planned[0].tool_name, "athena_run_get");
    assert_eq!(planned[0].tool_use_id.as_deref(), Some("tu_1"));
    assert_eq!(planned[0].tool_input["scope"], "session");
    assert_eq!(
        tool_dispatch_kind(&planned[0].invocation_meta),
        Some("session")
    );
    assert_eq!(
        planned[0].permission_decision.action,
        PermissionAction::Allow
    );
}

#[test]
fn step_planning_uses_the_approval_mode_shown_to_the_model() {
    let calls = classified_calls(vec![
        json!({
            "type": "tool_use",
            "id": "tu_snapshot_read",
            "name": "athena_run_get",
            "input": {"action": "list", "scope": "session"},
        }),
        json!({
            "type": "tool_use",
            "id": "tu_snapshot_mutation",
            "name": "athena_run_control",
            "input": {"action": "pause", "run_number": 1},
        }),
    ]);
    let step = ResolvedAgentStep {
        thinking: None,
        approval_mode: "ask".into(),
        context_inputs: worker_pb::TurnContextInputs::default(),
        actor: test_tool_actor(),
        attachments: Vec::new(),
        visible_tool_revisions: all_visible_tool_revisions(),
    };

    let planned = build_step_planned_calls(&step, &calls, &[], &[]);

    assert_eq!(planned.len(), 2);
    assert_eq!(planned[0].permission_decision.mode, "ask");
    assert_eq!(
        planned[0].permission_decision.action,
        PermissionAction::Allow
    );
    assert_eq!(planned[1].permission_decision.mode, "ask");
    assert_eq!(
        planned[1].permission_decision.action,
        PermissionAction::NeedsConfirmation
    );
}

#[test]
fn workflow_source_routing_pins_only_the_attachment_variant() {
    let attachment_id = Uuid::new_v4();
    let attachment = SessionAttachmentRoute {
        attachment_id,
        workspace_id: Uuid::new_v4(),
        selection_version: 3,
        authoring_context_id: Uuid::new_v4(),
        repo_id: "github.com/athena/repo".to_string(),
        branch_name: "main".to_string(),
        published_head_sha: Some("a".repeat(40)),
        materialization_binding_id: None,
        compute_endpoint_id: None,
        connection_generation: None,
        target_kind: None,
        worktree_path: None,
    };
    let step = ResolvedAgentStep {
        thinking: None,
        approval_mode: "ask".into(),
        context_inputs: worker_pb::TurnContextInputs::default(),
        actor: test_tool_actor(),
        attachments: vec![attachment.clone()],
        visible_tool_revisions: all_visible_tool_revisions(),
    };

    let attachment_calls = classified_calls(vec![json!({
        "type": "tool_use",
        "id": "tu_attachment",
        "name": "athena_run_plan",
        "input": {
            "action": "create",
            "workflow": {
                "source_id": format!("attachment:{attachment_id}"),
                "workflow_key": "workflows/train.py:train",
            },
        },
    })]);
    let attachment_routes = resolve_call_routes(&step, &attachment_calls);
    assert_eq!(attachment_routes.len(), 1);
    assert_eq!(attachment_routes[0].attachment, Some(attachment.clone()));
    assert_eq!(attachment_routes[0].routing_error, None);

    for workflow in [
        json!({
            "repo_url": "github.com/athena/repo",
            "branch_name": "main",
            "workflow_key": "workflows/train.py:train",
        }),
        json!({
            "repo_url": "github.com/athena/repo",
            "commit_sha": "abc123",
            "workflow_key": "workflows/train.py:train",
        }),
    ] {
        let published_calls = classified_calls(vec![json!({
            "type": "tool_use",
            "id": "tu_published",
            "name": "athena_run_plan",
            "input": {"action": "create", "workflow": workflow},
        })]);
        let published_routes = resolve_call_routes(&step, &published_calls);
        assert_eq!(published_routes.len(), 1);
        assert_eq!(published_routes[0].attachment, None);
        assert_eq!(published_routes[0].routing_error, None);
    }

    let attachment_discovery = classified_calls(vec![json!({
        "type": "tool_use",
        "id": "tu_attachment_discovery",
        "name": "athena_get_discovery",
        "input": {"source_id": format!("attachment:{attachment_id}")},
    })]);
    let attachment_discovery_routes = resolve_call_routes(&step, &attachment_discovery);
    assert_eq!(attachment_discovery_routes[0].attachment, Some(attachment));
    assert_eq!(attachment_discovery_routes[0].routing_error, None);

    let attachment_free_step = ResolvedAgentStep {
        thinking: None,
        approval_mode: "ask".into(),
        context_inputs: worker_pb::TurnContextInputs::default(),
        actor: test_tool_actor(),
        attachments: vec![],
        visible_tool_revisions: all_visible_tool_revisions(),
    };
    for input in [
        json!({
            "repo_url": "github.com/athena/repo",
            "branch_name": "main",
        }),
        json!({
            "repo_url": "github.com/athena/repo",
            "commit_sha": "abc123",
        }),
    ] {
        let published_discovery = classified_calls(vec![json!({
            "type": "tool_use",
            "id": "tu_published_discovery",
            "name": "athena_get_discovery",
            "input": input,
        })]);
        let published_discovery_routes = resolve_call_routes(&step, &published_discovery);
        assert_eq!(published_discovery_routes[0].attachment, None);
        assert_eq!(published_discovery_routes[0].routing_error, None);
        let attachment_free_routes =
            resolve_call_routes(&attachment_free_step, &published_discovery);
        assert_eq!(attachment_free_routes[0].attachment, None);
        assert_eq!(attachment_free_routes[0].routing_error, None);
    }
}

#[test]
fn web_tool_routing_pins_only_explicit_attachment_affinity() {
    let attachment_id = Uuid::new_v4();
    let attachment = SessionAttachmentRoute {
        attachment_id,
        workspace_id: Uuid::new_v4(),
        selection_version: 4,
        authoring_context_id: Uuid::new_v4(),
        repo_id: "github.com/athena/web-affinity".to_string(),
        branch_name: "main".to_string(),
        published_head_sha: Some("a".repeat(40)),
        materialization_binding_id: Some(Uuid::new_v4()),
        compute_endpoint_id: Some(Uuid::new_v4()),
        connection_generation: Some(9),
        target_kind: Some("managed_worktree".to_string()),
        worktree_path: Some("/tmp/web-affinity".to_string()),
    };
    let step = ResolvedAgentStep {
        thinking: None,
        approval_mode: "ask".into(),
        context_inputs: worker_pb::TurnContextInputs::default(),
        actor: test_tool_actor(),
        attachments: vec![attachment.clone()],
        visible_tool_revisions: all_visible_tool_revisions(),
    };

    let server_calls = classified_calls(vec![json!({
        "type": "tool_use",
        "id": "tu_web_server",
        "name": "athena_web",
        "input": {
            "action": "open",
            "url": "https://example.com",
        },
    })]);
    let server_routes = resolve_call_routes(&step, &server_calls);
    assert_eq!(server_routes.len(), 1);
    assert_eq!(server_routes[0].attachment, None);
    assert_eq!(server_routes[0].routing_error, None);
}

#[test]
fn attachment_tools_default_only_when_the_snapshot_has_exactly_one_attachment() {
    let one = SessionAttachmentRoute {
        attachment_id: Uuid::new_v4(),
        workspace_id: Uuid::new_v4(),
        selection_version: 1,
        authoring_context_id: Uuid::new_v4(),
        repo_id: "github.com/athena/one".to_string(),
        branch_name: "main".to_string(),
        published_head_sha: Some("a".repeat(40)),
        materialization_binding_id: Some(Uuid::new_v4()),
        compute_endpoint_id: Some(Uuid::new_v4()),
        connection_generation: Some(1),
        target_kind: Some("managed_worktree".to_string()),
        worktree_path: Some("/tmp/one".to_string()),
    };
    let two = SessionAttachmentRoute {
        attachment_id: Uuid::new_v4(),
        workspace_id: Uuid::new_v4(),
        selection_version: 1,
        authoring_context_id: Uuid::new_v4(),
        repo_id: "github.com/athena/two".to_string(),
        branch_name: "main".to_string(),
        published_head_sha: Some("b".repeat(40)),
        materialization_binding_id: Some(Uuid::new_v4()),
        compute_endpoint_id: Some(Uuid::new_v4()),
        connection_generation: Some(2),
        target_kind: Some("managed_worktree".to_string()),
        worktree_path: Some("/tmp/two".to_string()),
    };
    let calls = classified_calls(vec![json!({
        "type": "tool_use",
        "id": "tu_implicit_attachment",
        "name": "exec_command",
        "input": {"cmd": "git status --short"},
    })]);
    let mut step = ResolvedAgentStep {
        thinking: None,
        approval_mode: "ask".into(),
        context_inputs: worker_pb::TurnContextInputs::default(),
        actor: test_tool_actor(),
        attachments: vec![one.clone()],
        visible_tool_revisions: all_visible_tool_revisions(),
    };

    let single = resolve_call_routes(&step, &calls);
    assert_eq!(single[0].attachment, Some(one.clone()));
    assert_eq!(single[0].routing_error, None);

    step.attachments.push(two);
    let multiple = resolve_call_routes(&step, &calls);
    assert_eq!(multiple[0].attachment, None);
    assert_eq!(
        multiple[0].routing_error.as_deref(),
        Some("attachment_id is required because this session has multiple attachments.")
    );
}

#[test]
fn build_planned_calls_denies_schema_invalid_input() {
    let calls = classified_calls(vec![json!({
        "type": "tool_use",
        "id": "tu_2",
        "name": "apply_patch",
        "input": {},
    })]);
    let planned = build_planned_calls(&calls, "skip", test_tool_actor(), &[], &[]);
    assert_eq!(
        planned[0].permission_decision.action,
        PermissionAction::Deny
    );
    assert_eq!(
        planned[0].routing_facts["routing_error"],
        "$.patch is required"
    );
    assert_eq!(planned[0].invocation_meta, json!({}));
}

#[test]
fn build_planned_calls_is_empty_without_tool_content() {
    let calls = classified_calls(vec![json!({"type": "text", "text": "done"})]);
    assert!(build_planned_calls(&calls, "skip", test_tool_actor(), &[], &[]).is_empty());
}

#[test]
fn build_planned_calls_carries_resolved_attachment_compute_endpoint() {
    let attachment_id = Uuid::new_v4();
    let compute_endpoint_id = Uuid::new_v4();
    let calls = classified_calls(vec![json!({
        "type": "tool_use",
        "id": "tu_daemon",
        "name": "exec_command",
        "input": {"attachment_id": attachment_id, "cmd": "sed -n '1,20p' a.py"},
    })]);
    let attachment_route = SessionAttachmentRoute {
        attachment_id,
        workspace_id: Uuid::new_v4(),
        selection_version: 3,
        authoring_context_id: Uuid::new_v4(),
        repo_id: "github.com/athena/repo".to_string(),
        branch_name: "main".to_string(),
        published_head_sha: Some("a".repeat(40)),
        materialization_binding_id: Some(Uuid::new_v4()),
        compute_endpoint_id: Some(compute_endpoint_id),
        connection_generation: Some(7),
        target_kind: Some("managed_worktree".to_string()),
        worktree_path: Some("/tmp/worktree".to_string()),
    };
    let planned = build_planned_calls(
        &calls,
        "skip",
        test_tool_actor(),
        std::slice::from_ref(&attachment_route),
        &[ResolvedCallRoute {
            attachment: Some(attachment_route.clone()),
            routing_error: None,
        }],
    );
    assert_eq!(
        tool_dispatch_kind(&planned[0].invocation_meta),
        Some("daemon")
    );
    let routing_facts =
        ToolRoutingFacts::from_value(&planned[0].routing_facts).expect("typed routing facts");
    assert_eq!(routing_facts.target_attachment_id, Some(attachment_id));
    assert_eq!(
        routing_facts
            .attachment_route()
            .expect("exact target attachment route"),
        Some(attachment_route)
    );
    assert_eq!(
        routing_facts
            .compute_endpoint_id()
            .expect("exact pinned endpoint"),
        Some(compute_endpoint_id)
    );
    assert_eq!(
        planned[0].permission_decision.action,
        PermissionAction::Allow
    );
    let payload = tool_call_payload(&planned[0]);
    assert_eq!(
        payload["compute_endpoint_id"],
        compute_endpoint_id.to_string()
    );
}

#[test]
fn build_planned_calls_denies_unknown_tools_without_inventing_policy() {
    let calls = classified_calls(vec![json!({
        "type": "tool_use",
        "id": "tu_unknown",
        "name": "athena_not_a_tool",
        "input": {},
    })]);
    let planned = build_planned_calls(&calls, "skip", test_tool_actor(), &[], &[]);
    assert_eq!(
        planned[0].permission_decision.action,
        PermissionAction::Deny
    );
    assert_eq!(planned[0].invocation_meta, json!({}));
    assert_eq!(
        planned[0].routing_facts["routing_error"],
        "Unknown session tool: athena_not_a_tool"
    );
}

#[test]
fn tool_search_is_non_terminal_but_request_user_input_remains_terminal() {
    let search_then_visible = model_content_blocks(vec![
        json!({
            "type": "tool_use",
            "id": "search",
            "name": "tool_search",
            "input": {"query": "run control"},
        }),
        json!({
            "type": "tool_use",
            "id": "visible",
            "name": "athena_run_get",
            "input": {"action": "list"},
        }),
    ]);
    validate_model_content_blocks(&search_then_visible)
        .expect("tool_search allows already-visible sibling calls");

    let input_then_call = model_content_blocks(vec![
        json!({
            "type": "tool_use",
            "id": "input",
            "name": "request_user_input",
            "input": {"questions": [{
                "question": "Continue?",
                "multi_select": false,
                "allow_other": false,
                "secret": false,
            }]},
        }),
        json!({
            "type": "tool_use",
            "id": "later",
            "name": "athena_run_get",
            "input": {"action": "list"},
        }),
    ]);
    assert!(validate_model_content_blocks(&input_then_call).is_err());
}

#[test]
fn chat_completions_accepts_its_provider_replay_shapes() {
    let replay = |adapter, payload_type| worker_pb::ModelContentBlock {
        kind: Some(worker_pb::model_content_block::Kind::ProviderReplay(
            worker_pb::ModelProviderReplayBlock {
                provider_payload_json_utf8: serde_json::to_vec(&json!({
                    "type": payload_type
                }))
                .expect("test replay serializes"),
                adapter: adapter as i32,
            },
        )),
    };

    validate_model_content_blocks(&[replay(
        worker_pb::InferenceAdapter::OpenaiChatCompletions,
        "tool_call_extra_content",
    )])
    .expect("Chat Completions owns tool-call replay metadata");
    validate_model_content_blocks(&[replay(
        worker_pb::InferenceAdapter::OpenaiChatCompletions,
        "reasoning_details",
    )])
    .expect("Chat Completions owns reasoning replay metadata");
    assert!(validate_model_content_blocks(&[replay(
        worker_pb::InferenceAdapter::OpenaiResponses,
        "reasoning_details",
    )])
    .is_err());
}

#[test]
fn invisible_same_response_tool_is_planned_as_a_durable_error() {
    let blocks = model_content_blocks(vec![
        json!({
            "type": "tool_use",
            "id": "search",
            "name": "tool_search",
            "input": {"query": "kill a run"},
        }),
        json!({
            "type": "tool_use",
            "id": "not-yet-visible",
            "name": "athena_run_control",
            "input": {"action": "kill", "run_number": 9},
        }),
    ]);
    validate_model_content_blocks(&blocks).expect("the response itself is structurally valid");
    let calls = classify_tool_calls(
        observed_tool_calls(&blocks).expect("provider calls"),
        &stable_visible_tool_revisions(),
    );
    let planned = build_planned_calls(&calls, "skip", test_tool_actor(), &[], &[]);
    assert_eq!(planned.len(), 2);
    assert_eq!(
        planned[0].permission_decision.action,
        PermissionAction::Allow
    );
    assert_eq!(
        planned[1].permission_decision.action,
        PermissionAction::Deny
    );
    assert_eq!(
        planned[1].routing_facts["input_error"],
        "Tool 'athena_run_control' was not available in the sampled tool schema."
    );
}

#[test]
fn build_planned_calls_preserves_a_missing_provider_call_id_as_absent() {
    let calls = classified_calls(vec![json!({
        "type": "tool_use",
        "name": "athena_run_get",
        "input": {},
    })]);
    let planned = build_planned_calls(&calls, "skip", test_tool_actor(), &[], &[]);
    assert_eq!(planned[0].tool_use_id, None);
    assert_eq!(
        planned[0].permission_decision.action,
        PermissionAction::Deny
    );
    assert_eq!(
        planned[0].routing_facts["routing_error"],
        "tool use id is required"
    );
    assert_eq!(planned[0].invocation_meta, json!({}));
}

#[test]
fn build_planned_calls_requires_an_exact_catalog_name() {
    let calls = classified_calls(vec![json!({
        "type": "tool_use",
        "id": "tu_spaced",
        "name": " athena_run_get ",
        "input": {},
    })]);
    let planned = build_planned_calls(&calls, "skip", test_tool_actor(), &[], &[]);
    assert_eq!(
        planned[0].permission_decision.action,
        PermissionAction::Deny
    );
    assert_eq!(planned[0].tool_name, " athena_run_get ");
    assert_eq!(planned[0].invocation_meta, json!({}));
}

#[test]
fn build_planned_calls_denies_every_provider_parse_error_shape() {
    let calls = classified_calls(vec![json!({
        "type": "tool_use",
        "id": "tu_parse",
        "name": "athena_run_get",
        "input_json_utf8": "{not valid JSON}",
    })]);
    let planned = build_planned_calls(&calls, "skip", test_tool_actor(), &[], &[]);
    assert_eq!(
        planned[0].permission_decision.action,
        PermissionAction::Deny
    );
    assert_eq!(
        planned[0].routing_facts["routing_error"],
        "tool input must be valid JSON"
    );
    assert_eq!(planned[0].invocation_meta, json!({}));
}

#[test]
fn model_turn_spec_carries_complete_context_and_directive_inputs() {
    let context_inputs = worker_pb::TurnContextInputs {
        transcript_items: vec![worker_pb::TurnContextTranscriptItem {
            seq: 41,
            kind: "user_message".to_string(),
            payload: Some(json_to_object(json!({"content": "earlier message"})).unwrap()),
            role: "user".to_string(),
            turn_id: String::new(),
            session_context_change: None,
        }],
        context_generation: 1,
        ..Default::default()
    };
    let model_access = model_access::ResolvedModelAccess {
        model_route_id: Uuid::new_v4(),
        model_id: Uuid::new_v4(),
        model_key: "claude".to_string(),
        connection_id: Uuid::new_v4(),
        adapter: "anthropic_messages".to_string(),
        endpoint_url: "https://api.anthropic.com/v1/messages".to_string(),
        auth_mode: "api_key_header".to_string(),
        auth_header_name: Some("x-api-key".to_string()),
        credential: Some("secret".to_string()),
        connection_scope: "installation".to_string(),
        context_window_tokens: 200_000,
        auto_compact_input_tokens: 180_000,
    };
    let dispatch = ModelTurnDispatch {
        thinking: None,
        transcript_id: Uuid::new_v4(),
        directive_id: Uuid::new_v4(),
        stream_occurrence_id: Uuid::new_v4(),
        model_access: &model_access,
        directive_kind: "user_message",
        context_inputs,
        sample_index: 1,
        context_limit_recovery_attempt: 0,
        provider_attempt: 1,
    };
    let spec = model_turn_spec(&dispatch).expect("canonical model turn spec");
    let target = spec.inference_target.as_ref().expect("inference target");
    assert_eq!(target.route_id, model_access.model_route_id.to_string());
    assert_eq!(target.model_key, "claude");
    assert_eq!(target.ephemeral_credential, "secret");
    assert!(spec.prompt_cache_key.starts_with("athena:"));
    let carried_context = spec.context_inputs.as_ref().expect("context inputs");
    assert_eq!(carried_context.transcript_items.len(), 1);
    assert_eq!(carried_context.transcript_items[0].seq, 41);
}

#[test]
fn assistant_text_payloads_scope_stream_identity_to_one_model_response() {
    let directive_id = Uuid::new_v4();
    let first_occurrence_id = Uuid::new_v4();
    let second_occurrence_id = Uuid::new_v4();
    let blocks = model_content_blocks(vec![json!({
        "type": "text",
        "text": "hello",
        "stream_key": "anthropic:text:0",
    })]);

    let first = assistant_text_payloads(directive_id, first_occurrence_id, &blocks)
        .expect("first assistant payload");
    let second = assistant_text_payloads(directive_id, second_occurrence_id, &blocks)
        .expect("second assistant payload");

    assert_eq!(
        first[0]["stream_id"],
        format!("{directive_id}:{first_occurrence_id}:anthropic:text:0")
    );
    assert_eq!(
        second[0]["stream_id"],
        format!("{directive_id}:{second_occurrence_id}:anthropic:text:0")
    );
    assert_ne!(first[0]["stream_id"], second[0]["stream_id"]);
}

#[test]
fn typed_model_failures_use_canonical_user_facing_notices() {
    let public_notice = |error: &pb::ErrorInfo| {
        let (status, failure) = model_failure_notice(error);
        (status, failure.message)
    };
    let timeout = pb::ErrorInfo {
        failure: Some(test_failure("provider_timeout", "socket closed", true)),
        provider_status: 0,
        ..Default::default()
    };
    assert_eq!(model_failure_category(&timeout), "provider_timeout");
    assert_eq!(
        public_notice(&timeout),
        (
            "idle",
            "The model provider did not respond in time. This message was not completed."
                .to_string(),
        )
    );

    let provider = pb::ErrorInfo {
        failure: Some(test_failure(
            "provider_error",
            "sensitive provider detail",
            false,
        )),
        provider_status: 500,
        ..Default::default()
    };
    assert_eq!(model_failure_category(&provider), "provider_error");
    assert_eq!(
        public_notice(&provider),
        (
            "error",
            "The model provider could not complete this turn. This message was not completed."
                .to_string(),
        )
    );

    let auth = test_error_info("provider_auth", "sensitive provider detail", false);
    assert_eq!(model_failure_category(&auth), "provider_auth");
    assert_eq!(
        public_notice(&auth),
        (
            "error",
            "The model provider rejected this turn's credentials. Check the provider connection before trying again."
                .to_string(),
        )
    );
}

#[test]
fn provider_failure_projection_keeps_only_safe_diagnostics() {
    for (code, expected) in [
        ("provider_malformed_tool_call", "malformed tool call"),
        ("provider_protocol", "invalid response"),
        ("provider_incomplete_stream", "stopped streaming"),
        ("provider_context_limit", "context limit"),
    ] {
        let retryable = code == "provider_incomplete_stream";
        let error = test_error_info(code, "sensitive provider payload", retryable);
        let (status, failure) = model_failure_notice(&error);
        assert_eq!(status, "error");
        assert_eq!(failure.code, code);
        assert_eq!(failure.retryable, retryable);
        assert!(failure.message.contains(expected));
        assert!(!failure.message.contains("sensitive"));
    }
    let unknown = test_error_info("private_code", "sensitive detail", false);
    let (_, failure) = model_failure_notice(&unknown);
    assert_eq!(failure.code, "session_failure");
    assert_eq!(failure.message, INTERNAL_SESSION_FAILURE_NOTICE);
}

#[test]
fn context_limit_recovery_keeps_the_logical_sample_identity_without_a_product_cap() {
    let sample_index = 31_u64;
    let transcript_id = Uuid::new_v4();
    let directive_id = Uuid::new_v4();
    let original_task_id = model_turn_task_id(transcript_id, directive_id, sample_index, 0, 1);
    let recovery_task_id = model_turn_task_id(transcript_id, directive_id, sample_index, 1, 1);
    assert_ne!(original_task_id, recovery_task_id);
    assert!(original_task_id.contains(":31:"));
}

// ---- Live end-to-end verification against a scripted worker (needs PG) ----

use crate::runtime::RuntimeWorkerGateway;
use sqlx::PgPool;
use tokio::sync::mpsc::Receiver;
use tonic::Status;

async fn recv_assignment(
    rx: &mut Receiver<Result<pb::WorkerSessionResponse, Status>>,
) -> pb::AssignTask {
    let deadline =
        provider_retry_delay(MAX_PROVIDER_ATTEMPTS - 1) + std::time::Duration::from_secs(15);
    let message = tokio::time::timeout(deadline, rx.recv())
        .await
        .expect("control frame arrived before the test deadline")
        .expect("control frame")
        .expect("ok frame");
    match message.body {
        Some(pb::worker_session_response::Body::AssignTask(assign)) => assign,
        other => panic!("expected AssignTask, got {other:?}"),
    }
}

async fn recv_task_id(rx: &mut Receiver<Result<pb::WorkerSessionResponse, Status>>) -> String {
    recv_assignment(rx).await.task_id
}

fn model_completed(task_id: &str, result: pb::ModelTurnResult) -> pb::WorkerSessionRequest {
    pb::WorkerSessionRequest {
        body: Some(pb::worker_session_request::Body::TaskCompleted(
            pb::TaskCompleted {
                task_id: task_id.to_string(),
                result: Some(pb::task_completed::Result::ModelTurn(result)),
            },
        )),
    }
}

fn model_failed(
    task_id: &str,
    code: &str,
    message: &str,
    retryable: bool,
) -> pb::WorkerSessionRequest {
    pb::WorkerSessionRequest {
        body: Some(pb::worker_session_request::Body::TaskFailed(
            pb::TaskFailed {
                task_id: task_id.to_string(),
                error: Some(test_error_info(code, message, retryable)),
            },
        )),
    }
}

fn compaction_completed(task_id: &str, covers_through_seq: u64) -> pb::WorkerSessionRequest {
    pb::WorkerSessionRequest {
        body: Some(pb::worker_session_request::Body::TaskCompleted(
            pb::TaskCompleted {
                task_id: task_id.to_string(),
                result: Some(pb::task_completed::Result::Compaction(
                    pb::CompactionResult {
                        compacted: true,
                        summary_text: "durable handoff".to_string(),
                        covers_through_seq,
                        usage: Some(pb::TokenUsage::default()),
                        source_message_count: 1,
                        tail_message_count: 0,
                        preserved_recent_message_count: 0,
                        strategy: "checkpoint_replay".to_string(),
                        ..Default::default()
                    },
                )),
            },
        )),
    }
}

fn text_turn() -> pb::ModelTurnResult {
    pb::ModelTurnResult {
        content_blocks: model_content_blocks(vec![json!({"type": "text", "text": "all done"})]),
        usage: Some(pb::TokenUsage::default()),
        disposition: pb::ModelTurnDisposition::Complete as i32,
        truncation_reason: pb::TruncationReason::None as i32,
        ..Default::default()
    }
}

fn truncated_text_turn(text: &str) -> pb::ModelTurnResult {
    pb::ModelTurnResult {
        content_blocks: model_content_blocks(vec![json!({"type": "text", "text": text})]),
        usage: Some(pb::TokenUsage::default()),
        disposition: pb::ModelTurnDisposition::Truncated as i32,
        truncation_reason: pb::TruncationReason::OutputLimit as i32,
        ..Default::default()
    }
}

fn context_limited_text_turn(text: &str) -> pb::ModelTurnResult {
    pb::ModelTurnResult {
        content_blocks: model_content_blocks(vec![json!({"type": "text", "text": text})]),
        usage: Some(pb::TokenUsage::default()),
        disposition: pb::ModelTurnDisposition::Truncated as i32,
        truncation_reason: pb::TruncationReason::ContextLimit as i32,
        ..Default::default()
    }
}

async fn seed_tool_turn(pool: &PgPool) -> (Uuid, Uuid) {
    let user = Uuid::new_v4();
    crate::test_support::seed_user_with_personal_team(
        pool,
        user,
        format!("driver-{user}@test.local"),
    )
    .await;
    let team = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO teams (id, name, slug, created_at) VALUES ($1, 'd', $2, now())",
        team,
        format!("d-{team}")
    )
    .execute(pool)
    .await
    .unwrap();
    let lab = Uuid::new_v4();
    sqlx::query!("INSERT INTO labs (id, creator_id, team_id, name, slug, default_branch, created_at) VALUES ($1, $2, $3, 'd', $4, 'main', now())",
            lab, user, team, format!("d-{lab}")).execute(pool).await.unwrap();
    sqlx::query!("INSERT INTO lab_members (id, lab_id, user_id, role, created_at) VALUES (gen_random_uuid(), $1, $2, 'editor', now())",
            lab, user).execute(pool).await.unwrap();
    let route = seed_test_model_route(
        pool,
        team,
        &format!("claude-{team}"),
        "anthropic_messages",
        "installation",
        None,
        Some((
            rust_decimal::Decimal::new(3, 0),
            rust_decimal::Decimal::new(15, 0),
        )),
    )
    .await;
    let session = Uuid::new_v4();
    sqlx::query!("INSERT INTO athena_sessions (id, lab_id, created_by_user_id, title, input_tokens, output_tokens, total_turns, total_cost_microusd, created_at, last_activity) \
         VALUES ($1, $2, $3, 'd', 0, 0, 0, 0, now(), now())", session, lab, user)
    .execute(pool)
    .await
    .unwrap();
    sqlx::query!(
        "INSERT INTO session_user_states \
             (id, session_id, user_id) \
         VALUES ($1, $2, $3)",
        Uuid::new_v4(),
        session,
        user
    )
    .execute(pool)
    .await
    .unwrap();
    let transcript = Uuid::new_v4();
    sqlx::query!("INSERT INTO session_transcripts (id, session_id, user_id, ordinal, starter_preview, status, pending_directive_count, model_route_id) VALUES ($1, $2, $3, 1, 'hi', 'processing', 1, $4)",
            transcript, session, user, route.route_id).execute(pool).await.unwrap();
    let directive = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO session_directives \
            (id, transcript_id, kind, status, payload, turn_owner_directive_id, created_at) \
         VALUES ($1, $2, 'user_message', 'processing', '{}'::jsonb, $1, now())",
        directive,
        transcript
    )
    .execute(pool)
    .await
    .unwrap();
    (transcript, directive)
}

async fn seed_running_tool_call(
    pool: &PgPool,
    claim: &runtime_claims::TranscriptDriverClaim,
    facts: &SessionFacts,
    directive_id: Uuid,
    tool_use_id: &str,
    tool_name: &str,
    tool_input: Value,
) -> (Uuid, Uuid) {
    let planned = PlannedCall {
        tool_index: 0,
        tool_use_id: Some(tool_use_id.to_string()),
        tool_name: tool_name.to_string(),
        invocation_meta: validate_and_classify_session_tool(tool_name, &tool_input)
            .expect("canonical test tool input")
            .into_value(),
        tool_input,
        routing_facts: session_server_routing_facts(facts),
        permission_decision: PermissionDecision {
            action: PermissionAction::Allow,
            mode: "skip".into(),
            reason: None,
            chain: vec![],
        },
    };
    let item_payload = tool_call_payload(&planned);
    let call = turns::NewTurnCallOutput {
        call: turns::NewTurnCall {
            tool_index: planned.tool_index,
            tool_use_id: planned.tool_use_id.as_deref(),
            tool_name: &planned.tool_name,
            tool_input: &planned.tool_input,
            routing_facts: &planned.routing_facts,
            invocation_meta: &planned.invocation_meta,
            permission_decision: &planned.permission_decision,
        },
        item_payload: &item_payload,
    };
    let turn_id = turns::create_turn_with_outputs(
        pool,
        claim,
        turns::NewTurn {
            thinking: None,
            session_id: facts.session_id,
            transcript_id: facts.transcript_id,
            source_directive_id: Some(directive_id),
            turn_index: 0,
            model_route_id: facts.model_route_id,
            context_generation: 1,
            provider_state_before: None,
            provider_state_after: None,
            diagnostics: None,
            provider_disposition: "complete",
            truncation_reason: "none",
            active_context_tokens: 0,
            usage: None,
        },
        &[turns::NewTurnOutput::ToolCall(call)],
    )
    .await
    .expect("durable tool turn");
    let call_id: Uuid = sqlx::query_scalar!(
        "SELECT id FROM session_turn_calls WHERE turn_id = $1 AND tool_index = 0",
        turn_id
    )
    .fetch_one(pool)
    .await
    .expect("durable tool call");
    turns::mark_calls_running(pool, claim, &[call_id])
        .await
        .expect("first tool execution attempt");
    (turn_id, call_id)
}

async fn replace_expired_tool_owner(
    pool: &PgPool,
    old_claim: &runtime_claims::TranscriptDriverClaim,
) -> runtime_claims::TranscriptDriverClaim {
    let expired = sqlx::query!(
        "UPDATE session_transcript_runtime_claims \
         SET lease_expires_at = now() - interval '1 second' \
         WHERE transcript_id = $1 AND claim_token = $2 AND owner_process_id = $3",
        old_claim.transcript_id,
        old_claim.claim_token,
        old_claim.owner_process_id,
    )
    .execute(pool)
    .await
    .expect("expire abandoned tool-executor owner");
    assert_eq!(expired.rows_affected(), 1);
    assert!(
        !runtime_claims::validate_transcript_claim(pool, old_claim)
            .await
            .expect("validate abandoned owner"),
        "the abandoned owner must be durably fenced before recovery"
    );

    let replacement = test_transcript_claim(pool, old_claim.transcript_id).await;
    assert_ne!(replacement.claim_token, old_claim.claim_token);
    assert_ne!(replacement.owner_process_id, old_claim.owner_process_id);
    replacement
}

#[tokio::test]
async fn attached_run_admitted_at_tool_frontier_focuses_the_terminal_run() {
    let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
        return;
    };
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(4)
        .connect(&url)
        .await
        .expect("connect to ATHENA_TEST_DATABASE_URL");
    let store = PgCoreControlStore::new(pool.clone());
    let (transcript_id, directive) = seed_tool_turn(&pool).await;
    let facts = session_facts(&pool, transcript_id)
        .await
        .expect("session facts")
        .expect("active transcript");
    let experiment_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO experiments (id, lab_id, name, status, plan, created_by) \
         VALUES ($1, $2, 'wake focus', 'active', '{}'::jsonb, $3)",
        experiment_id,
        facts.lab_id,
        facts.user_id,
    )
    .execute(&pool)
    .await
    .expect("experiment");
    let launch_source = json!({
        "kind": "published_ref",
        "repo_id": "example.com/wake-focus",
        "repo_url": "https://example.com/wake-focus.git",
        "requested_ref": {"kind": "commit", "commit_sha": "abc123"},
        "commit_sha": "abc123",
    });
    let terminal_run_id = Uuid::new_v4();
    let active_run_id = Uuid::new_v4();
    for (run_id, run_number, name, status) in [
        (terminal_run_id, 1, "terminal wake source", "succeeded"),
        (active_run_id, 2, "unrelated active run", "running"),
    ] {
        sqlx::query!(
            "INSERT INTO runs \
                 (id, lab_id, experiment_id, principal_user_id, launch_source, \
                  launch_session_id, launch_transcript_id, name, run_number, workflow_key, status) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, 'wake-focus', $10)",
            run_id,
            facts.lab_id,
            experiment_id,
            facts.user_id,
            &launch_source,
            facts.session_id,
            facts.transcript_id,
            name,
            run_number,
            status,
        )
        .execute(&pool)
        .await
        .expect("run");
        sqlx::query!(
            "INSERT INTO compiled_execution_plans (id, run_id, workflow_key, payload) \
             VALUES ($1, $2, 'wake-focus', '{\"execution\":{}}'::jsonb)",
            Uuid::new_v4(),
            run_id,
        )
        .execute(&pool)
        .await
        .expect("compiled plan");
    }

    use athena_core_control_service::store::{message_attachments, session_ingress};
    let claim = test_transcript_claim(&pool, transcript_id).await;
    session_ingress::ingest_user_message(&pool, authorization(), session_ingress::IngestUserMessage {
        session_id: facts.session_id, transcript_id,
        principal: athena_core_control_service::store::session_api_authority::SessionApiPrincipal::Human { user_id: facts.user_id },
        idempotency_key: Uuid::new_v4().to_string(), request_digest: "a".repeat(64),
        content: "Inspect the finished run".into(),
        attachments: message_attachments::parse_attachment_inputs(vec![json!({"type":"run","runId":terminal_run_id})]).unwrap(),
    }).await.unwrap();
    let inputs = turns::turn_context_inputs(&pool, facts.session_id, transcript_id)
        .await
        .unwrap();
    assert!(sample_focus(&inputs).run_ids.is_empty());
    assert_eq!(
        queue::admit_pending_ingress_after_tool_frontier(&pool, &claim, directive)
            .await
            .unwrap(),
        1
    );
    let inputs = turns::turn_context_inputs(&pool, facts.session_id, transcript_id)
        .await
        .unwrap();
    let focus = sample_focus(&inputs);
    assert_eq!(focus.run_ids, vec![terminal_run_id]);
    let runtime_context = build_session_runtime_context(&store, &facts, &focus.run_ids)
        .await
        .expect("runtime context");
    assert_eq!(
        session_context::visible_facts(&inputs, &runtime_context, &focus).unwrap()["focus"]
            ["run_id"],
        terminal_run_id.to_string()
    );
    let runs = runtime_context["runs"]
        .as_array()
        .expect("runtime context runs");
    assert_eq!(runs.len(), 2);
    assert_eq!(runs[0]["run_id"], terminal_run_id.to_string());
    assert_eq!(runs[0]["status"], "succeeded");
    assert_eq!(runs[1]["run_id"], active_run_id.to_string());

    let cutoff = i32::try_from(inputs.transcript_items.last().unwrap().seq).unwrap();
    let empty = json!([]);
    assert!(turns::persist_compaction_checkpoint(
        &pool,
        &claim,
        turns::PersistCompactionCheckpoint {
            session_id: facts.session_id,
            transcript_id,
            model_route_id: facts.model_route_id,
            directive_id: None,
            summary_text: "Inspect the requested Run.",
            loaded_skills: &empty,
            active_tools: &empty,
            covers_through_seq: cutoff,
            source_message_count: 1,
            tail_message_count: 0,
            preserved_recent_message_count: 0,
            strategy: "test",
            usage: None,
        }
    )
    .await
    .unwrap());
    let compacted = turns::turn_context_inputs(&pool, facts.session_id, transcript_id)
        .await
        .unwrap();
    assert!(compacted.transcript_items.is_empty());
    assert_eq!(sample_focus(&compacted).run_ids, vec![terminal_run_id]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn owner_loss_requeues_a_read_only_tool_exactly_once_through_the_real_frontier() {
    let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
        return;
    };
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(4)
        .connect(&url)
        .await
        .expect("connect to ATHENA_TEST_DATABASE_URL");
    let (transcript_id, directive_id) = seed_tool_turn(&pool).await;
    let facts = session_facts(&pool, transcript_id).await.unwrap().unwrap();
    let abandoned_claim = test_transcript_claim(&pool, transcript_id).await;
    let (turn_id, call_id) = seed_running_tool_call(
        &pool,
        &abandoned_claim,
        &facts,
        directive_id,
        "tu_read_only",
        "tool_search",
        json!({"query": "inspect a run", "limit": 4}),
    )
    .await;
    let recovery_claim = replace_expired_tool_owner(&pool, &abandoned_claim).await;

    let gateway = RuntimeWorkerGateway::new(None, std::time::Duration::from_secs(30));
    let (worker_session, mut control_rx) = gateway
        .test_connect_worker("read-only-owner-loss-test")
        .await;
    let snapshot = TurnModelSnapshot {
        session_id: facts.session_id,
        transcript_id,
        model_route_id: facts.model_route_id,
        team_id: facts.team_id,
        has_lab_access: facts.has_lab_access,
    };
    let edition = crate::edition::core_edition();
    let auth = test_tool_executor(&pool);
    let model_access = test_model_access(&pool, &facts).await;
    let driver_stop = tokio_util::sync::CancellationToken::new();
    let recovery = recover_active_turn(
        &pool,
        &gateway,
        &edition,
        &auth,
        &recovery_claim,
        transcript_id,
        &model_access,
        &snapshot,
        turn_driver_config(),
        &driver_stop,
    );
    tokio::pin!(recovery);
    let assignment = tokio::select! {
        result = &mut recovery => panic!(
            "read-only owner-loss recovery finished before its tool-result model turn: {result:?}"
        ),
        assignment = recv_assignment(&mut control_rx) => assignment,
    };
    let spec = match assignment.spec.as_ref() {
        Some(pb::assign_task::Spec::ModelTurn(spec)) => spec,
        other => panic!("expected post-tool model turn, got {other:?}"),
    };
    assert_eq!(spec.directive_kind, "tool_results");
    gateway
        .test_feed(
            &worker_session,
            model_completed(&assignment.task_id, text_turn()),
        )
        .await;
    let waiting = recovery.await;
    assert!(!waiting.expect("recovery outcome"));
    let (state, attempts, result): (String, i32, Value) =
        athena_core_control_service::query_as_checked!(
            "SELECT state, execution_attempt_count, result_block \
             FROM session_turn_calls WHERE id = $1",
            call_id
        )
        .fetch_one(&pool)
        .await
        .expect("replayed read-only call");
    assert_eq!(state, "succeeded");
    assert_eq!(
        attempts, 2,
        "one owner-loss requeue means exactly two attempts"
    );
    assert_eq!(result["status"], "completed");
    let executed: Value = serde_json::from_str(
        result["content"]
            .as_str()
            .expect("tool_search result content"),
    )
    .expect("tool_search JSON result");
    assert_eq!(executed["activation_effect"], "next_model_sample");
    let result_count: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*) AS \"value!\" FROM session_transcript_items \
         WHERE turn_id = $1 AND turn_call_id = $2 AND kind = 'tool_result'",
        turn_id,
        call_id,
    )
    .fetch_one(&pool)
    .await
    .expect("read-only tool results");
    assert_eq!(result_count, 1);

    assert!(
        !recover_active_turn(
            &pool,
            &gateway,
            &edition,
            &auth,
            &recovery_claim,
            transcript_id,
            &model_access,
            &snapshot,
            turn_driver_config(),
            &driver_stop,
        )
        .await
        .expect("idempotent recovery pass"),
        "a completed source has no active turn to recover again"
    );
    let unchanged_attempts: i32 = sqlx::query_scalar!(
        "SELECT execution_attempt_count FROM session_turn_calls WHERE id = $1",
        call_id
    )
    .fetch_one(&pool)
    .await
    .expect("read-only attempt count after repeated recovery");
    assert_eq!(unchanged_attempts, 2, "recovery must not requeue twice");
}

#[tokio::test]
async fn queued_tool_checks_current_driver_after_capacity_becomes_available() {
    let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
        return;
    };
    let pool = PgPool::connect(&url).await.unwrap();
    let (transcript_id, directive_id) = seed_tool_turn(&pool).await;
    let facts = session_facts(&pool, transcript_id).await.unwrap().unwrap();
    let claim = test_transcript_claim(&pool, transcript_id).await;
    let (turn_id, _) = seed_running_tool_call(
        &pool,
        &claim,
        &facts,
        directive_id,
        "queued_pause",
        "athena_run_control",
        json!({"action": "pause", "run_id": Uuid::new_v4()}),
    )
    .await;
    let call = turns::list_turn_calls(&pool, turn_id)
        .await
        .unwrap()
        .remove(0);
    let executor = SessionToolExecutor::new(
        crate::tool_application::execution::test_application(pool.clone(), 1).unwrap(),
        crate::session_fanout::SessionStreamFanout::new(pool.clone(), RuntimePlaneState::default()),
    );
    let stop = tokio_util::sync::CancellationToken::new();
    let occupied = executor.reserve().await.unwrap();
    let queued = dispatch_one_call(
        &pool,
        &executor,
        &stop,
        &claim,
        &facts,
        transcript_id,
        directive_id,
        &call,
    );
    tokio::pin!(queued);
    assert!(futures_util::poll!(queued.as_mut()).is_pending());
    let _replacement = replace_expired_tool_owner(&pool, &claim).await;
    drop(occupied);
    assert!(
        queued.await.is_err(),
        "a fenced call must never enter the mutation adapter"
    );

    let _occupied = executor.reserve().await.unwrap();
    let queued = dispatch_one_call(
        &pool,
        &executor,
        &stop,
        &claim,
        &facts,
        transcript_id,
        directive_id,
        &call,
    );
    tokio::pin!(queued);
    assert!(futures_util::poll!(queued.as_mut()).is_pending());
    stop.cancel();
    assert!(
        tokio::time::timeout(std::time::Duration::from_secs(1), queued)
            .await
            .unwrap()
            .is_err(),
        "driver shutdown releases a queued call even with no capacity"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn owner_loss_fences_a_mutating_tool_as_outcome_unknown_without_requeue_or_resample() {
    let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
        return;
    };
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(4)
        .connect(&url)
        .await
        .expect("connect to ATHENA_TEST_DATABASE_URL");
    let (transcript_id, directive_id) = seed_tool_turn(&pool).await;
    let facts = session_facts(&pool, transcript_id).await.unwrap().unwrap();
    let abandoned_claim = test_transcript_claim(&pool, transcript_id).await;
    let (turn_id, call_id) = seed_running_tool_call(
        &pool,
        &abandoned_claim,
        &facts,
        directive_id,
        "tu_mutating",
        "athena_run_control",
        json!({"action": "pause", "run_id": Uuid::new_v4()}),
    )
    .await;
    let recovery_claim = replace_expired_tool_owner(&pool, &abandoned_claim).await;

    let gateway = RuntimeWorkerGateway::new(None, std::time::Duration::from_secs(30));
    let (_worker_session, mut control_rx) = gateway.test_connect_worker("mutation-loss-test").await;
    let snapshot = TurnModelSnapshot {
        session_id: facts.session_id,
        transcript_id,
        model_route_id: facts.model_route_id,
        team_id: facts.team_id,
        has_lab_access: facts.has_lab_access,
    };
    let no_model_dispatch = async {
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(500), control_rx.recv())
                .await
                .is_err(),
            "outcome-unknown mutation must not feed another model sample"
        );
    };
    let edition = crate::edition::core_edition();
    let auth = test_tool_executor(&pool);
    let model_access = test_model_access(&pool, &facts).await;
    let driver_stop = tokio_util::sync::CancellationToken::new();
    let (waiting, ()) = tokio::join!(
        recover_active_turn(
            &pool,
            &gateway,
            &edition,
            &auth,
            &recovery_claim,
            transcript_id,
            &model_access,
            &snapshot,
            turn_driver_config(),
            &driver_stop,
        ),
        no_model_dispatch,
    );
    assert!(!waiting.expect("recovery outcome"));
    let (state, attempts, result): (String, i32, Value) =
        athena_core_control_service::query_as_checked!(
            "SELECT state, execution_attempt_count, result_block \
             FROM session_turn_calls WHERE id = $1",
            call_id
        )
        .fetch_one(&pool)
        .await
        .expect("unknown mutation");
    assert_eq!(state, "failed");
    assert_eq!(attempts, 1, "mutating work must never be replayed");
    assert_eq!(result["status"], "outcome_unknown");
    let uncertain: Value = serde_json::from_str(
        result["content"]
            .as_str()
            .expect("outcome-unknown result content"),
    )
    .expect("outcome-unknown JSON result");
    assert_eq!(uncertain["failure"]["certainty"], "unknown");
    assert_eq!(
        uncertain["failure"]["code"],
        "tool_execution_outcome_unknown"
    );
    let result_count: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*) AS \"value!\" FROM session_transcript_items \
         WHERE turn_id = $1 AND turn_call_id = $2 AND kind = 'tool_result'",
        turn_id,
        call_id,
    )
    .fetch_one(&pool)
    .await
    .expect("mutation recovery results");
    assert_eq!(result_count, 1);

    assert!(!recover_active_turn(
        &pool,
        &gateway,
        &edition,
        &auth,
        &recovery_claim,
        transcript_id,
        &model_access,
        &snapshot,
        turn_driver_config(),
        &driver_stop,
    )
    .await
    .expect("idempotent mutation recovery pass"));
    let unchanged: (i32, i64) = athena_core_control_service::query_as_checked!(
        "SELECT call.execution_attempt_count, \
                (SELECT COUNT(*) FROM session_transcript_items item \
                 WHERE item.turn_call_id = call.id AND item.kind = 'tool_result') AS \"result_count!\" \
         FROM session_turn_calls call WHERE call.id = $1",
        call_id,
    )
    .fetch_one(&pool)
    .await
    .expect("mutation state after repeated recovery");
    assert_eq!(unchanged, (1, 1));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn continuation_rechecks_installation_billing_before_provider_egress() {
    let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
        return;
    };
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(4)
        .connect(&url)
        .await
        .expect("connect to ATHENA_TEST_DATABASE_URL");
    let (transcript_id, directive_id) = seed_tool_turn(&pool).await;
    let gateway = RuntimeWorkerGateway::new(None, std::time::Duration::from_secs(30));
    let (worker_session, mut control_rx) = gateway
        .test_connect_worker("continuation-billing-recheck")
        .await;
    let gate = std::sync::Arc::new(DepletingInstallationAccess {
        remaining_admissions: std::sync::atomic::AtomicUsize::new(1),
    });
    let mut edition = crate::edition::core_edition();
    edition.limits = gate.clone();

    let feeder = async {
        let first = recv_assignment(&mut control_rx).await;
        gateway
            .test_feed(
                &worker_session,
                model_completed(
                    &first.task_id,
                    pb::ModelTurnResult {
                        content_blocks: model_content_blocks(vec![json!({
                            "type": "tool_use",
                            "id": "billing-recheck-run-list",
                            "name": "athena_run_get",
                            "input": {"action": "list", "scope": "session"},
                        })]),
                        usage: Some(pb::TokenUsage::default()),
                        disposition: pb::ModelTurnDisposition::Complete as i32,
                        truncation_reason: pb::TruncationReason::None as i32,
                        ..Default::default()
                    },
                ),
            )
            .await;
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(500), control_rx.recv())
                .await
                .is_err(),
            "depleted installation billing must block the continuation before provider egress"
        );
    };
    let auth = test_tool_executor(&pool);
    let (outcome, ()) = tokio::join!(
        drive_directive(
            &pool,
            &gateway,
            &edition,
            &auth,
            transcript_id,
            directive_id,
            turn_driver_config(),
        ),
        feeder,
    );

    assert_eq!(outcome.expect("driver outcome"), DirectiveOutcome::Drop);
    assert_eq!(
        gate.remaining_admissions
            .load(std::sync::atomic::Ordering::SeqCst),
        0,
        "one provider sample consumed the only commercial admission"
    );
    let durable_turns: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*) AS \"value!\" FROM session_turns WHERE transcript_id = $1",
        transcript_id
    )
    .fetch_one(&pool)
    .await
    .expect("turn count");
    assert_eq!(
        durable_turns, 1,
        "the denied continuation never reached a worker"
    );
    let notice: Value = sqlx::query_scalar!(
        "SELECT payload FROM session_transcript_items \
         WHERE transcript_id = $1 AND kind = 'system_notice' ORDER BY seq DESC LIMIT 1",
        transcript_id
    )
    .fetch_one(&pool)
    .await
    .expect("billing denial notice");
    assert_eq!(
        notice["content"].as_str(),
        Some("No platform credits remain. Add credits or upgrade to continue.")
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn output_limit_disposition_is_terminal_without_synthetic_continuation() {
    let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
        return;
    };
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(4)
        .connect(&url)
        .await
        .expect("connect to ATHENA_TEST_DATABASE_URL");
    let (transcript_id, directive_id) = seed_tool_turn(&pool).await;
    let gateway = RuntimeWorkerGateway::new(None, std::time::Duration::from_secs(30));
    let (worker_session, mut control_rx) = gateway.test_connect_worker("output-limit-test").await;
    let feeder = async {
        let first = recv_assignment(&mut control_rx).await;
        let first_spec = match first.spec.as_ref() {
            Some(pb::assign_task::Spec::ModelTurn(spec)) => spec,
            other => panic!("expected model turn, got {other:?}"),
        };
        assert!(!first_spec.prompt_cache_key.is_empty());
        gateway
            .test_feed(
                &worker_session,
                model_completed(&first.task_id, truncated_text_turn("part one")),
            )
            .await;
    };
    let edition = crate::edition::core_edition();
    let auth = test_tool_executor(&pool);
    let (outcome, ()) = tokio::join!(
        drive_directive(
            &pool,
            &gateway,
            &edition,
            &auth,
            transcript_id,
            directive_id,
            turn_driver_config(),
        ),
        feeder,
    );
    assert_eq!(outcome.expect("driver outcome"), DirectiveOutcome::Complete);
    let dispositions: Vec<(String, String)> = athena_core_control_service::query_as_checked!(
        "SELECT provider_disposition, truncation_reason FROM session_turns \
         WHERE transcript_id = $1 ORDER BY turn_index",
        transcript_id
    )
    .fetch_all(&pool)
    .await
    .expect("durable dispositions");
    assert_eq!(
        dispositions,
        vec![("truncated".to_string(), "output_limit".to_string())]
    );
}

async fn drive_with_session_snapshots(
    pool: &PgPool,
    transcript_id: Uuid,
    directive_id: Uuid,
    result: pb::ModelTurnResult,
) -> (DirectiveOutcome, Vec<Value>) {
    let fanout = crate::session_fanout::SessionStreamFanout::new(
        pool.clone(),
        athena_runtime_plane_service::state::RuntimePlaneState::default(),
    );
    let gateway = RuntimeWorkerGateway::with_options(crate::runtime::GatewayOptions {
        worker_token: None,
        heartbeat_timeout: std::time::Duration::from_secs(30),
        shutdown_grace: std::time::Duration::from_secs(5),
        echo_selftest: false,
        session_fanout: Some(fanout.clone()),
    });
    let (worker_session, mut control_rx) = gateway.test_connect_worker("session-state-test").await;
    let feeder = async {
        let task_id = recv_task_id(&mut control_rx).await;
        gateway
            .test_feed(&worker_session, model_completed(&task_id, result))
            .await;
    };
    let edition = crate::edition::core_edition();
    let auth = test_tool_executor(pool);
    let (outcome, ()) = tokio::join!(
        drive_directive(
            pool,
            &gateway,
            &edition,
            &auth,
            transcript_id,
            directive_id,
            turn_driver_config(),
        ),
        feeder,
    );
    let snapshots = fanout
        .subscribe_durable(
            transcript_id,
            Uuid::new_v4(),
            crate::session_fanout::SessionStreamStart::Resume(0),
        )
        .await
        .expect("durable transcript stream")
        .replay
        .into_iter()
        .map(|envelope| athena_runtime_plane::session_stream_payload_value(&envelope.payload))
        .filter(|payload| payload.get("session").is_some())
        .collect::<Vec<_>>();
    (outcome.expect("drive directive"), snapshots)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn waiting_session_state_publishes_the_actionable_question() {
    let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
        return;
    };
    let pool = PgPool::connect(&url).await.unwrap();
    let (transcript_id, directive_id) = seed_tool_turn(&pool).await;
    let question = pb::ModelTurnResult {
        content_blocks: model_content_blocks(vec![json!({
            "type": "tool_use",
            "id": "ask-purpose",
            "name": "request_user_input",
            "input": {"questions": [{
                "id": "purpose", "header": "Purpose", "question": "Which task?",
                "multi_select": false, "allow_other": false, "secret": false,
                "options": [
                    {"label": "Testing", "description": "Test the change"},
                    {"label": "Review", "description": "Review the change"}
                ]
            }]}
        })]),
        ..text_turn()
    };
    let (outcome, snapshots) =
        drive_with_session_snapshots(&pool, transcript_id, directive_id, question).await;
    assert_eq!(outcome, DirectiveOutcome::Wait);
    let state = &snapshots.last().expect("waiting snapshot")["session"];
    assert_eq!(
        state["session"]["status"],
        "SESSION_ACTIVITY_STATUS_WAITING"
    );
    assert_eq!(state["agent"]["status"], "SESSION_ACTIVITY_STATUS_WAITING");
    let runtime = &state["agent"]["activeRuntime"];
    assert_eq!(runtime["turnPhase"], "waiting_session_question");
    let pending = &runtime["pendingRequest"];
    assert_eq!(pending["state"], "PENDING_REQUEST_STATE_PENDING");
    assert_eq!(pending["question"]["questions"][0]["questionId"], "purpose");
    assert!(pending["question"]["requestId"]
        .as_str()
        .is_some_and(|id| !id.is_empty()));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn terminal_session_state_is_published_after_directive_finalization() {
    let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
        return;
    };
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(4)
        .connect(&url)
        .await
        .expect("connect to ATHENA_TEST_DATABASE_URL");
    let (transcript_id, directive_id) = seed_tool_turn(&pool).await;
    // A previous process may have terminalized a source directive through the
    // fallback path after losing the richer turn-graph cleanup transaction.
    // Its orphaned child turn is historical state, not active execution, and
    // must not keep a later completed directive's transcript processing.
    let orphaned_directive_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO session_directives \
             (id, transcript_id, kind, status, payload, completed_at, created_at) \
         VALUES ($1, $2, 'user_message', 'failed', '{}'::jsonb, now(), now())",
        orphaned_directive_id,
        transcript_id,
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query!(
        "INSERT INTO session_turns \
             (id, session_id, transcript_id, source_directive_id, turn_index, phase, \
              model_id, model_route_id, inference_connection_id, created_at) \
         SELECT $1, transcript.session_id, transcript.id, $2, 0, 'scheduling', \
                route.model_id, route.id, route.inference_connection_id, now() \
         FROM session_transcripts transcript \
         JOIN model_routes route ON route.id = transcript.model_route_id \
         WHERE transcript.id = $3",
        Uuid::new_v4(),
        orphaned_directive_id,
        transcript_id,
    )
    .execute(&pool)
    .await
    .unwrap();
    let (outcome, terminal_session_payloads) =
        drive_with_session_snapshots(&pool, transcript_id, directive_id, text_turn()).await;
    assert_eq!(outcome, DirectiveOutcome::Complete);

    let transcript_status: String = sqlx::query_scalar!(
        "SELECT status FROM session_transcripts WHERE id = $1",
        transcript_id
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(transcript_status, "idle");

    assert_eq!(terminal_session_payloads.len(), 1);
    assert_eq!(
        terminal_session_payloads[0]["session"]["agent"]["status"],
        "SESSION_ACTIVITY_STATUS_IDLE"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn committed_interrupt_fences_a_new_model_assignment() {
    let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
        return;
    };
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(4)
        .connect(&url)
        .await
        .expect("connect to ATHENA_TEST_DATABASE_URL");
    let (transcript_id, directive_id) = seed_tool_turn(&pool).await;
    sqlx::query!(
        "INSERT INTO session_directives \
             (id, transcript_id, kind, status, payload, created_at) \
         VALUES ($1, $2, 'interrupt', 'pending', '{}'::jsonb, now())",
        Uuid::new_v4(),
        transcript_id
    )
    .execute(&pool)
    .await
    .expect("interrupt");

    let gateway = RuntimeWorkerGateway::new(None, std::time::Duration::from_secs(30));
    let (_worker_session, mut control_rx) = gateway
        .test_connect_worker("pre-assignment-interrupt-test")
        .await;
    let edition = crate::edition::core_edition();
    let auth = test_tool_executor(&pool);
    let (outcome, assignment) = tokio::join!(
        drive_directive(
            &pool,
            &gateway,
            &edition,
            &auth,
            transcript_id,
            directive_id,
            turn_driver_config(),
        ),
        tokio::time::timeout(std::time::Duration::from_millis(500), control_rx.recv()),
    );
    assert_eq!(
        outcome.expect("driver outcome"),
        DirectiveOutcome::Interrupt
    );
    assert!(assignment.is_err(), "Stop must fence model assignment");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn durable_interrupt_cancels_the_actual_assigned_model_task() {
    let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
        return;
    };
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(4)
        .connect(&url)
        .await
        .expect("connect to ATHENA_TEST_DATABASE_URL");
    let (transcript_id, directive_id) = seed_tool_turn(&pool).await;
    let gateway = RuntimeWorkerGateway::new(None, std::time::Duration::from_secs(30));
    let (worker_session, mut control_rx) = gateway.test_connect_worker("interrupt-test").await;

    let feeder = async {
        let model_task = recv_task_id(&mut control_rx).await;
        sqlx::query!(
            "INSERT INTO session_directives \
                     (id, transcript_id, kind, status, payload, created_at) \
                 VALUES ($1, $2, 'interrupt', 'pending', '{}'::jsonb, now())",
            Uuid::new_v4(),
            transcript_id
        )
        .execute(&pool)
        .await
        .expect("interrupt");
        let control = tokio::time::timeout(std::time::Duration::from_secs(2), control_rx.recv())
            .await
            .expect("cancel before timeout")
            .expect("cancel frame")
            .expect("valid control frame");
        match control.body {
            Some(pb::worker_session_response::Body::CancelTask(cancel)) => {
                assert_eq!(cancel.task_id, model_task);
                assert_eq!(cancel.reason, "session interrupt committed");
            }
            other => panic!("expected CancelTask, got {other:?}"),
        }
        gateway
            .test_feed(
                &worker_session,
                pb::WorkerSessionRequest {
                    body: Some(pb::worker_session_request::Body::TaskCancelled(
                        pb::TaskCancelled {
                            task_id: model_task,
                        },
                    )),
                },
            )
            .await;
    };
    let edition = crate::edition::core_edition();
    let auth = test_tool_executor(&pool);
    let (outcome, ()) = tokio::join!(
        drive_directive(
            &pool,
            &gateway,
            &edition,
            &auth,
            transcript_id,
            directive_id,
            turn_driver_config(),
        ),
        feeder,
    );
    assert_eq!(
        outcome.expect("driver outcome"),
        DirectiveOutcome::Interrupt
    );
    let status: String = sqlx::query_scalar!(
        "SELECT status FROM session_directives WHERE id = $1",
        directive_id
    )
    .fetch_one(&pool)
    .await
    .expect("source directive");
    assert_eq!(status, "interrupted");
}

#[tokio::test]
async fn driver_stop_cancels_an_inflight_worker_task_before_relinquishing_ownership() {
    let pool = sqlx::postgres::PgPoolOptions::new()
        .connect_lazy("postgresql://unused:unused@127.0.0.1/unused")
        .expect("lazy pool");
    let gateway = RuntimeWorkerGateway::new(None, std::time::Duration::from_secs(30));
    let (worker_session, mut control_rx) = gateway.test_connect_worker("driver-stop-test").await;
    let task_id = "driver-stop-task";
    let assigned = gateway
        .assign_model_turn(
            &worker_session,
            task_id,
            pb::ModelTurnSpec {
                inference_target: Some(test_inference_target(
                    pb::InferenceAdapter::AnthropicMessages,
                    "test",
                )),
                ..Default::default()
            },
        )
        .await
        .expect("assignment accepted");
    let assignment = control_rx
        .recv()
        .await
        .expect("assignment frame")
        .expect("valid assignment frame");
    assert!(matches!(
        assignment.body,
        Some(pb::worker_session_response::Body::AssignTask(_))
    ));

    let driver_stop = tokio_util::sync::CancellationToken::new();
    driver_stop.cancel();
    let feeder = async {
        let control = tokio::time::timeout(std::time::Duration::from_secs(2), control_rx.recv())
            .await
            .expect("cancel before timeout")
            .expect("cancel frame")
            .expect("valid cancel frame");
        match control.body {
            Some(pb::worker_session_response::Body::CancelTask(cancel)) => {
                assert_eq!(cancel.task_id, task_id);
                assert_eq!(cancel.reason, "transcript driver ownership ended");
            }
            other => panic!("expected CancelTask, got {other:?}"),
        }
        gateway
            .test_feed(
                &worker_session,
                pb::WorkerSessionRequest {
                    body: Some(pb::worker_session_request::Body::TaskCancelled(
                        pb::TaskCancelled {
                            task_id: task_id.to_string(),
                        },
                    )),
                },
            )
            .await;
    };

    let (outcome, ()) = tokio::join!(
        await_task_outcome_or_interrupt(
            &pool,
            &gateway,
            Uuid::new_v4(),
            &worker_session,
            task_id,
            assigned,
            &driver_stop,
        ),
        feeder,
    );
    assert!(matches!(
        outcome.expect("driver stop outcome"),
        AwaitTaskOutcome::DriverStopped
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stop_fence_after_model_completion_is_interrupted_without_a_failure_notice() {
    let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
        return;
    };
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(4)
        .connect(&url)
        .await
        .expect("connect to ATHENA_TEST_DATABASE_URL");
    let (transcript_id, directive_id) = seed_tool_turn(&pool).await;
    let gateway = RuntimeWorkerGateway::new(None, std::time::Duration::from_secs(30));
    let (worker_session, mut control_rx) = gateway
        .test_connect_worker("post-model-checkpoint-stop-fence")
        .await;
    let feeder = async {
        let model_task = recv_task_id(&mut control_rx).await;
        sqlx::query!(
            "INSERT INTO session_directives \
                 (id, transcript_id, kind, status, payload, created_at) \
             VALUES ($1, $2, 'interrupt', 'pending', '{}'::jsonb, now())",
            Uuid::new_v4(),
            transcript_id
        )
        .execute(&pool)
        .await
        .expect("committed Stop");
        // Complete before the interruption polling tick: the model result is
        // in hand, but its durable checkpoint must still be fenced by Stop.
        gateway
            .test_feed(&worker_session, model_completed(&model_task, text_turn()))
            .await;
    };
    let edition = crate::edition::core_edition();
    let auth = test_tool_executor(&pool);
    let (outcome, ()) = tokio::join!(
        drive_directive(
            &pool,
            &gateway,
            &edition,
            &auth,
            transcript_id,
            directive_id,
            turn_driver_config(),
        ),
        feeder,
    );
    assert_eq!(
        outcome.expect("driver outcome"),
        DirectiveOutcome::Interrupt
    );
    let status: String = sqlx::query_scalar!(
        "SELECT status FROM session_directives WHERE id = $1",
        directive_id
    )
    .fetch_one(&pool)
    .await
    .expect("source directive");
    assert_eq!(status, "interrupted");
    let notices: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*) AS \"value!\" FROM session_transcript_items \
         WHERE transcript_id = $1 AND kind = 'system_notice'",
        transcript_id
    )
    .fetch_one(&pool)
    .await
    .expect("system notices");
    assert_eq!(notices, 0, "Stop owns this terminal transition");
    let turns: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*) AS \"value!\" FROM session_turns WHERE transcript_id = $1",
        transcript_id
    )
    .fetch_one(&pool)
    .await
    .expect("model checkpoints");
    assert_eq!(turns, 0, "fenced model output was never committed");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn provider_timeout_persists_a_safe_notice_and_drops_the_directive() {
    let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
        return;
    };
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(4)
        .connect(&url)
        .await
        .expect("connect to ATHENA_TEST_DATABASE_URL");
    let (transcript_id, directive_id) = seed_tool_turn(&pool).await;
    let gateway = RuntimeWorkerGateway::new(None, std::time::Duration::from_secs(30));
    let (worker_session, mut control_rx) = gateway.test_connect_worker("timeout-test").await;

    let feeder = async {
        let mut task_ids = Vec::new();
        for _ in 0..MAX_PROVIDER_ATTEMPTS {
            let task_id = recv_task_id(&mut control_rx).await;
            task_ids.push(task_id.clone());
            gateway
                .test_feed(
                    &worker_session,
                    pb::WorkerSessionRequest {
                        body: Some(pb::worker_session_request::Body::TaskFailed(
                            pb::TaskFailed {
                                task_id,
                                error: Some(pb::ErrorInfo {
                                    failure: Some(test_failure(
                                        "provider_timeout",
                                        "provider socket timed out",
                                        true,
                                    )),
                                    provider_status: 0,
                                    ..Default::default()
                                }),
                            },
                        )),
                    },
                )
                .await;
        }
        task_ids.sort();
        task_ids.dedup();
        assert_eq!(task_ids.len(), MAX_PROVIDER_ATTEMPTS as usize);
    };
    let edition = crate::edition::core_edition();
    let auth = test_tool_executor(&pool);
    let config = turn_driver_config();
    let (outcome, ()) = tokio::join!(
        drive_directive(
            &pool,
            &gateway,
            &edition,
            &auth,
            transcript_id,
            directive_id,
            config,
        ),
        feeder,
    );
    assert_eq!(outcome.expect("driver outcome"), DirectiveOutcome::Drop);
    let status: String = sqlx::query_scalar!(
        "SELECT status FROM session_directives WHERE id = $1",
        directive_id
    )
    .fetch_one(&pool)
    .await
    .expect("source directive");
    assert_eq!(status, "dropped");
    let transcript_status: String = sqlx::query_scalar!(
        "SELECT status FROM session_transcripts WHERE id = $1",
        transcript_id
    )
    .fetch_one(&pool)
    .await
    .expect("transcript");
    assert_eq!(transcript_status, "idle");
    let notice: Value = sqlx::query_scalar!(
        "SELECT payload FROM session_transcript_items \
             WHERE transcript_id = $1 AND kind = 'system_notice' \
             ORDER BY seq DESC LIMIT 1",
        transcript_id
    )
    .fetch_one(&pool)
    .await
    .expect("notice");
    assert_eq!(
        notice["content"].as_str(),
        Some("The model provider did not respond in time. This message was not completed.")
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retryable_provider_failure_reuses_the_selected_model_and_commits_once() {
    let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
        return;
    };
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(4)
        .connect(&url)
        .await
        .expect("test database");
    let (transcript_id, directive_id) = seed_tool_turn(&pool).await;
    let gateway = RuntimeWorkerGateway::new(None, std::time::Duration::from_secs(30));
    let (worker_session, mut control_rx) =
        gateway.test_connect_worker("provider-retry-success").await;

    let feeder = async {
        let first = recv_assignment(&mut control_rx).await;
        let first_spec = match first.spec.as_ref() {
            Some(pb::assign_task::Spec::ModelTurn(spec)) => spec,
            other => panic!("expected model assignment, got {other:?}"),
        };
        let first_target = assigned_target(first_spec);
        inference_admission_tests::assert_receipts(&pool, transcript_id, 1).await;
        assert_eq!(
            first_target.adapter,
            pb::InferenceAdapter::AnthropicMessages as i32
        );
        assert!(first_target.model_key.starts_with("claude-"));
        gateway
            .test_feed(
                &worker_session,
                model_failed(
                    &first.task_id,
                    "provider_timeout",
                    "temporary timeout",
                    true,
                ),
            )
            .await;

        let second = recv_assignment(&mut control_rx).await;
        assert_ne!(first.task_id, second.task_id);
        let second_spec = match second.spec.as_ref() {
            Some(pb::assign_task::Spec::ModelTurn(spec)) => spec,
            other => panic!("expected model retry, got {other:?}"),
        };
        assert_eq!(assigned_target(second_spec), first_target);
        assert_eq!(first_spec.context_inputs, second_spec.context_inputs);
        inference_admission_tests::assert_receipts(&pool, transcript_id, 2).await;
        gateway
            .test_feed(
                &worker_session,
                model_completed(&second.task_id, text_turn()),
            )
            .await;
    };
    let edition = crate::edition::core_edition();
    let auth = test_tool_executor(&pool);
    let (outcome, ()) = tokio::join!(
        drive_directive(
            &pool,
            &gateway,
            &edition,
            &auth,
            transcript_id,
            directive_id,
            turn_driver_config(),
        ),
        feeder,
    );
    assert_eq!(outcome.expect("driver outcome"), DirectiveOutcome::Complete);
    let durable_turns: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*) AS \"value!\" FROM session_turns WHERE transcript_id = $1",
        transcript_id
    )
    .fetch_one(&pool)
    .await
    .expect("turn count");
    assert_eq!(durable_turns, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn nonretryable_provider_failure_never_dispatches_a_second_attempt() {
    let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
        return;
    };
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(4)
        .connect(&url)
        .await
        .expect("test database");
    let (transcript_id, directive_id) = seed_tool_turn(&pool).await;
    let gateway = RuntimeWorkerGateway::new(None, std::time::Duration::from_secs(30));
    let (worker_session, mut control_rx) = gateway.test_connect_worker("provider-no-retry").await;

    let feeder = async {
        let task_id = recv_task_id(&mut control_rx).await;
        gateway
            .test_feed(
                &worker_session,
                model_failed(
                    &task_id,
                    "provider_auth",
                    "invalid provider credential",
                    false,
                ),
            )
            .await;
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(400), control_rx.recv())
                .await
                .is_err(),
            "nonretryable failure dispatched another assignment"
        );
    };
    let edition = crate::edition::core_edition();
    let auth = test_tool_executor(&pool);
    let (outcome, ()) = tokio::join!(
        drive_directive(
            &pool,
            &gateway,
            &edition,
            &auth,
            transcript_id,
            directive_id,
            turn_driver_config(),
        ),
        feeder,
    );
    assert_eq!(outcome.expect("driver outcome"), DirectiveOutcome::Drop);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stop_committed_during_provider_backoff_fences_the_retry() {
    let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
        return;
    };
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(4)
        .connect(&url)
        .await
        .expect("test database");
    let (transcript_id, directive_id) = seed_tool_turn(&pool).await;
    let gateway = RuntimeWorkerGateway::new(None, std::time::Duration::from_secs(30));
    let (worker_session, mut control_rx) =
        gateway.test_connect_worker("provider-backoff-stop").await;

    let feeder = async {
        let task_id = recv_task_id(&mut control_rx).await;
        gateway
            .test_feed(
                &worker_session,
                model_failed(&task_id, "provider_timeout", "temporary timeout", true),
            )
            .await;
        sqlx::query!(
            "INSERT INTO session_directives \
                 (id, transcript_id, kind, status, payload, created_at) \
             VALUES ($1, $2, 'interrupt', 'pending', '{}'::jsonb, now())",
            Uuid::new_v4(),
            transcript_id
        )
        .execute(&pool)
        .await
        .expect("durable Stop");
        assert!(
            tokio::time::timeout(
                provider_retry_delay(1) + std::time::Duration::from_millis(500),
                control_rx.recv(),
            )
            .await
            .is_err(),
            "Stop during backoff allowed a retry assignment"
        );
    };
    let edition = crate::edition::core_edition();
    let auth = test_tool_executor(&pool);
    let (outcome, ()) = tokio::join!(
        drive_directive(
            &pool,
            &gateway,
            &edition,
            &auth,
            transcript_id,
            directive_id,
            turn_driver_config(),
        ),
        feeder,
    );
    assert_eq!(
        outcome.expect("driver outcome"),
        DirectiveOutcome::Interrupt
    );
    let durable_turns: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*) AS \"value!\" FROM session_turns WHERE transcript_id = $1",
        transcript_id
    )
    .fetch_one(&pool)
    .await
    .expect("turn count");
    assert_eq!(durable_turns, 0);
}

#[test]
fn provider_retry_delay_uses_thirty_then_sixty_seconds() {
    assert_eq!(MAX_PROVIDER_ATTEMPTS, 3);
    assert_eq!(provider_retry_delay(0), std::time::Duration::from_secs(30));
    assert_eq!(provider_retry_delay(1), std::time::Duration::from_secs(30));
    assert_eq!(provider_retry_delay(2), std::time::Duration::from_secs(60));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn uncorrelated_worker_cancellation_retries_instead_of_interrupting_the_user_turn() {
    let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
        return;
    };
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(4)
        .connect(&url)
        .await
        .expect("connect to ATHENA_TEST_DATABASE_URL");
    let (transcript_id, directive_id) = seed_tool_turn(&pool).await;
    let gateway = RuntimeWorkerGateway::new(None, std::time::Duration::from_secs(30));
    let (worker_session, mut control_rx) = gateway.test_connect_worker("cancel-retry-test").await;

    let feeder = async {
        let cancelled_task = recv_task_id(&mut control_rx).await;
        gateway
            .test_feed(
                &worker_session,
                pb::WorkerSessionRequest {
                    body: Some(pb::worker_session_request::Body::TaskCancelled(
                        pb::TaskCancelled {
                            task_id: cancelled_task,
                        },
                    )),
                },
            )
            .await;
        let retry_task = recv_task_id(&mut control_rx).await;
        gateway
            .test_feed(&worker_session, model_completed(&retry_task, text_turn()))
            .await;
    };
    let edition = crate::edition::core_edition();
    let auth = test_tool_executor(&pool);
    let (outcome, ()) = tokio::join!(
        drive_directive(
            &pool,
            &gateway,
            &edition,
            &auth,
            transcript_id,
            directive_id,
            turn_driver_config(),
        ),
        feeder,
    );
    assert_eq!(outcome.expect("driver outcome"), DirectiveOutcome::Complete);
    let status: String = sqlx::query_scalar!(
        "SELECT status FROM session_directives WHERE id = $1",
        directive_id
    )
    .fetch_one(&pool)
    .await
    .expect("source directive");
    assert_eq!(status, "completed");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancellation_resistant_worker_is_fenced_after_the_grace_deadline() {
    let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
        return;
    };
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(4)
        .connect(&url)
        .await
        .expect("connect to ATHENA_TEST_DATABASE_URL");
    let (transcript_id, directive_id) = seed_tool_turn(&pool).await;
    let gateway = RuntimeWorkerGateway::new(None, std::time::Duration::from_secs(30));
    let (_worker_session, mut control_rx) =
        gateway.test_connect_worker("cancel-resistant-test").await;

    let feeder = async {
        let model_task = recv_task_id(&mut control_rx).await;
        sqlx::query!(
            "INSERT INTO session_directives \
                 (id, transcript_id, kind, status, payload, created_at) \
             VALUES ($1, $2, 'interrupt', 'pending', '{}'::jsonb, now())",
            Uuid::new_v4(),
            transcript_id
        )
        .execute(&pool)
        .await
        .expect("interrupt");
        let control = tokio::time::timeout(std::time::Duration::from_secs(2), control_rx.recv())
            .await
            .expect("cancel before timeout")
            .expect("cancel frame")
            .expect("valid control frame");
        match control.body {
            Some(pb::worker_session_response::Body::CancelTask(cancel)) => {
                assert_eq!(cancel.task_id, model_task);
            }
            other => panic!("expected CancelTask, got {other:?}"),
        }
        // Deliberately never acknowledge cancellation.
    };
    let edition = crate::edition::core_edition();
    let auth = test_tool_executor(&pool);
    let driven = tokio::time::timeout(
        std::time::Duration::from_secs(4),
        drive_directive(
            &pool,
            &gateway,
            &edition,
            &auth,
            transcript_id,
            directive_id,
            turn_driver_config(),
        ),
    );
    let (outcome, ()) = tokio::join!(driven, feeder);
    assert_eq!(
        outcome
            .expect("driver returns after cancellation grace")
            .expect("driver outcome"),
        DirectiveOutcome::Interrupt
    );
    assert!(
        !gateway
            .has_connected_worker_for_adapter(pb::InferenceAdapter::AnthropicMessages)
            .await
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn context_limited_model_turn_compacts_and_retries_without_committing_partial_output() {
    let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
        return;
    };
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(4)
        .connect(&url)
        .await
        .expect("connect to ATHENA_TEST_DATABASE_URL");
    let (transcript_id, directive_id) = seed_tool_turn(&pool).await;
    let session_id: Uuid = sqlx::query_scalar!(
        "SELECT session_id FROM session_transcripts WHERE id = $1",
        transcript_id
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    let record = session_tool_record("athena_run_control").unwrap();
    let activation =
        json!({"tool_id": record.tool_id, "name": record.name, "revision": record.revision});
    let history_claim = test_transcript_claim(&pool, transcript_id).await;
    let history_facts = session_facts(&pool, transcript_id).await.unwrap().unwrap();
    let mut history_call = None;
    for (seq, role, kind, payload) in [
        (
            1,
            "user",
            "user_message",
            json!({"content": "find run control"}),
        ),
        (
            2,
            "assistant",
            "tool_call",
            json!({"tool_use_id": "search", "name": "tool_search", "input": {"query": "control a run"}}),
        ),
        (
            3,
            "user",
            "tool_result",
            json!({
                "tool_use_id": "search", "name": "tool_search", "is_error": false,
                "content": "display text has no activation records",
                "response_payload": {"query": "x".repeat(16_000), "activated_tools": [activation.clone()]}
            }),
        ),
        (
            4,
            "user",
            "user_message",
            json!({"content": "recover after provider context rejection"}),
        ),
    ] {
        if kind == "tool_call" {
            history_call = Some(
                seed_running_tool_call(
                    &pool,
                    &history_claim,
                    &history_facts,
                    directive_id,
                    "search",
                    "tool_search",
                    json!({"query": "control a run"}),
                )
                .await,
            );
            continue;
        }
        if kind == "tool_result" {
            let (turn_id, turn_call_id) = history_call.unwrap();
            turns::complete_call_result(&pool, &history_claim, turns::CompleteCallResult {
                session_id,
                transcript_id,
                directive_id,
                turn_id,
                turn_call_id,
                tool_index: 0,
                state: "succeeded",
                result_block: &json!({"type": "tool_result", "tool_use_id": "search", "content": "discovered", "is_error": false}),
                item_payload: &payload,
                deferred_question: None,
            }).await.unwrap();
            turns::set_turn_phase(&pool, &history_claim, turn_id, "complete", true)
                .await
                .unwrap();
            continue;
        }
        sqlx::query!(
            "INSERT INTO session_transcript_items \
                     (id, session_id, transcript_id, seq, role, kind, payload, \
                      visible_to_ui, visible_to_model, created_at) \
                 VALUES ($1, $2, $3, $4, $5, $6, $7, true, true, now())",
            Uuid::new_v4(),
            session_id,
            transcript_id,
            seq,
            role,
            kind,
            payload
        )
        .execute(&pool)
        .await
        .unwrap();
    }
    runtime_claims::release_transcript_claim(&pool, &history_claim)
        .await
        .unwrap();

    let gateway = RuntimeWorkerGateway::new(None, std::time::Duration::from_secs(30));
    let (worker_session, mut control_rx) = gateway
        .test_connect_worker("context-limit-recovery-test")
        .await;
    let feeder = async {
        let first_assignment = recv_assignment(&mut control_rx).await;
        let Some(pb::assign_task::Spec::ModelTurn(first_spec)) = first_assignment.spec.as_ref()
        else {
            panic!("expected model turn")
        };
        let first_selection = first_spec
            .context_inputs
            .as_ref()
            .unwrap()
            .selected_tools
            .clone();
        assert!(first_selection
            .iter()
            .any(|tool| tool.tool_id == record.tool_id && tool.revision == record.revision));
        let original = first_assignment.task_id;
        inference_admission_tests::assert_receipts(&pool, transcript_id, 1).await;
        assert_eq!(
            original,
            model_turn_task_id(transcript_id, directive_id, 1, 0, 1)
        );
        gateway
            .test_feed(
                &worker_session,
                model_completed(&original, context_limited_text_turn("discard me")),
            )
            .await;

        let compact_task = recv_task_id(&mut control_rx).await;
        assert!(compact_task.starts_with("compact:"));
        inference_admission_tests::assert_receipts(&pool, transcript_id, 2).await;
        gateway
            .test_feed(&worker_session, compaction_completed(&compact_task, 3))
            .await;

        let resumed_assignment = recv_assignment(&mut control_rx).await;
        let Some(pb::assign_task::Spec::ModelTurn(resumed_spec)) = resumed_assignment.spec.as_ref()
        else {
            panic!("expected resumed model turn")
        };
        let resumed = resumed_spec.context_inputs.as_ref().unwrap();
        assert_eq!(resumed.selected_tools, first_selection);
        assert_eq!(resumed.context_generation, 2);
        assert!(!resumed
            .transcript_items
            .iter()
            .any(|item| item.kind == "tool_result"));
        let summary = json_object_to_value(resumed.latest_summary.as_ref().unwrap()).unwrap();
        assert_eq!(summary["active_tools"], json!([activation.clone()]));
        let recovery = resumed_assignment.task_id;
        inference_admission_tests::assert_receipts(&pool, transcript_id, 3).await;
        assert_eq!(
            recovery,
            model_turn_task_id(transcript_id, directive_id, 1, 1, 1)
        );
        assert_ne!(recovery, original);
        gateway
            .test_feed(&worker_session, model_completed(&recovery, text_turn()))
            .await;
    };
    let edition = crate::edition::core_edition();
    let auth = test_tool_executor(&pool);
    let (outcome, ()) = tokio::join!(
        drive_directive(
            &pool,
            &gateway,
            &edition,
            &auth,
            transcript_id,
            directive_id,
            turn_driver_config(),
        ),
        feeder,
    );
    assert_eq!(outcome.expect("driver outcome"), DirectiveOutcome::Complete);

    let reloaded = resolved_agent_step(
        turns::turn_context_inputs(&pool, session_id, transcript_id)
            .await
            .unwrap(),
    )
    .unwrap();
    assert!(reloaded
        .context_inputs
        .selected_tools
        .iter()
        .any(|tool| tool.tool_id == record.tool_id && tool.revision == record.revision));
    let assistant_texts: Vec<Value> = sqlx::query_scalar!(
        "SELECT payload FROM session_transcript_items \
         WHERE transcript_id = $1 AND kind = 'assistant_text' ORDER BY seq",
        transcript_id
    )
    .fetch_all(&pool)
    .await
    .expect("durable assistant output");
    assert_eq!(assistant_texts.len(), 1);
    assert_eq!(assistant_texts[0]["text"], "all done");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn context_limited_compaction_retries_with_a_smaller_complete_unit_plan() {
    let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
        return;
    };
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(4)
        .connect(&url)
        .await
        .expect("connect to ATHENA_TEST_DATABASE_URL");
    let (transcript_id, directive_id) = seed_tool_turn(&pool).await;
    let session_id: Uuid = sqlx::query_scalar!(
        "SELECT session_id FROM session_transcripts WHERE id = $1",
        transcript_id
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    sqlx::query!(
        "INSERT INTO session_transcript_items \
                 (id, session_id, transcript_id, seq, role, kind, payload, \
                  visible_to_ui, visible_to_model, created_at) \
             SELECT gen_random_uuid(), $1, $2, unit.seq, 'user', 'user_message', \
                    jsonb_build_object( \
                        'content', unit.seq::text || ':' || repeat('x', 7000) \
                    ), true, true, now() \
             FROM generate_series(1, 35) AS unit(seq)",
        session_id,
        transcript_id,
    )
    .execute(&pool)
    .await
    .unwrap();

    let gateway = RuntimeWorkerGateway::new(None, std::time::Duration::from_secs(30));
    let (worker_session, mut control_rx) = gateway
        .test_connect_worker("compaction-context-limit-test")
        .await;
    let feeder = async {
        let mut baseline_inputs = None;
        let mut previous_task_id = None;
        for deferred_units in 0..4 {
            let assignment = recv_assignment(&mut control_rx).await;
            inference_admission_tests::assert_receipts(
                &pool,
                transcript_id,
                i64::from(deferred_units) + 1,
            )
            .await;
            let spec = match assignment.spec.as_ref() {
                Some(pb::assign_task::Spec::Compaction(spec)) => spec,
                other => panic!("expected reduced compaction assignment, got {other:?}"),
            };
            assert_eq!(spec.additional_history_units_to_defer, deferred_units);
            if let Some(inputs) = baseline_inputs.as_ref() {
                assert_eq!(spec.context_inputs.as_ref(), Some(inputs));
            } else {
                baseline_inputs = spec.context_inputs.clone();
            }
            if let Some(previous_task_id) = previous_task_id.as_ref() {
                assert_ne!(&assignment.task_id, previous_task_id);
            }
            previous_task_id = Some(assignment.task_id.clone());
            gateway
                .test_feed(
                    &worker_session,
                    model_failed(
                        &assignment.task_id,
                        "provider_context_limit",
                        "provider tokenizer rejected this complete-unit boundary",
                        false,
                    ),
                )
                .await;
        }

        let fifth = recv_assignment(&mut control_rx).await;
        inference_admission_tests::assert_receipts(&pool, transcript_id, 5).await;
        let fifth_spec = match fifth.spec.as_ref() {
            Some(pb::assign_task::Spec::Compaction(spec)) => spec,
            other => panic!("expected four-times-reduced compaction assignment, got {other:?}"),
        };
        assert_eq!(fifth_spec.additional_history_units_to_defer, 4);
        assert_eq!(fifth_spec.context_inputs, baseline_inputs);
        assert_ne!(Some(&fifth.task_id), previous_task_id.as_ref());
        gateway
            .test_feed(&worker_session, compaction_completed(&fifth.task_id, 29))
            .await;

        let model_task = recv_task_id(&mut control_rx).await;
        assert!(model_task.starts_with("turn:"));
        inference_admission_tests::assert_receipts(&pool, transcript_id, 6).await;
        gateway
            .test_feed(&worker_session, model_completed(&model_task, text_turn()))
            .await;
    };
    let edition = crate::edition::core_edition();
    let auth = test_tool_executor(&pool);
    let (outcome, ()) = tokio::join!(
        drive_directive(
            &pool,
            &gateway,
            &edition,
            &auth,
            transcript_id,
            directive_id,
            turn_driver_config(),
        ),
        feeder,
    );
    assert_eq!(outcome.expect("driver outcome"), DirectiveOutcome::Complete);

    let checkpoint: Value = sqlx::query_scalar!(
        "SELECT payload FROM session_transcript_items \
         WHERE transcript_id = $1 AND kind = 'compaction_summary'",
        transcript_id
    )
    .fetch_one(&pool)
    .await
    .expect("compaction checkpoint");
    assert_eq!(checkpoint["covers_through_seq"], 29);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn required_compaction_failure_blocks_the_ordinary_model_dispatch() {
    let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
        return;
    };
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(4)
        .connect(&url)
        .await
        .expect("connect to ATHENA_TEST_DATABASE_URL");
    let (transcript_id, directive_id) = seed_tool_turn(&pool).await;
    let session_id: Uuid = sqlx::query_scalar!(
        "SELECT session_id FROM session_transcripts WHERE id = $1",
        transcript_id
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    sqlx::query!(
        "INSERT INTO session_transcript_items \
                 (id, session_id, transcript_id, seq, role, kind, payload, \
                  visible_to_ui, visible_to_model, created_at) \
             VALUES ($1, $2, $3, 1, 'user', 'user_message', $4, true, true, now())",
        Uuid::new_v4(),
        session_id,
        transcript_id,
        json!({"content": "x".repeat(300_000)})
    )
    .execute(&pool)
    .await
    .unwrap();

    let gateway = RuntimeWorkerGateway::new(None, std::time::Duration::from_secs(30));
    let (worker_session, mut control_rx) =
        gateway.test_connect_worker("compaction-fail-test").await;
    let feeder = async {
        let compact_task = recv_task_id(&mut control_rx).await;
        assert!(compact_task.starts_with("compact:"));
        gateway
            .test_feed(
                &worker_session,
                pb::WorkerSessionRequest {
                    body: Some(pb::worker_session_request::Body::TaskFailed(
                        pb::TaskFailed {
                            task_id: compact_task,
                            error: Some(test_error_info(
                                "provider_protocol",
                                "malformed compaction response",
                                false,
                            )),
                        },
                    )),
                },
            )
            .await;
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(500), control_rx.recv())
                .await
                .is_err(),
            "ordinary model dispatch must not follow failed required compaction"
        );
    };
    let edition = crate::edition::core_edition();
    let auth = test_tool_executor(&pool);
    let (outcome, ()) = tokio::join!(
        drive_directive(
            &pool,
            &gateway,
            &edition,
            &auth,
            transcript_id,
            directive_id,
            turn_driver_config(),
        ),
        feeder,
    );
    assert_eq!(outcome.expect("driver outcome"), DirectiveOutcome::Drop);
    let turn_count: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*) AS \"value!\" FROM session_turns WHERE transcript_id = $1",
        transcript_id
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(turn_count, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn recovery_does_not_replay_an_interrupted_mutating_tool() {
    let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
        return;
    };
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(4)
        .connect(&url)
        .await
        .expect("connect to ATHENA_TEST_DATABASE_URL");
    let (transcript_id, directive_id) = seed_tool_turn(&pool).await;
    let facts = session_facts(&pool, transcript_id).await.unwrap().unwrap();
    let claim = test_transcript_claim(&pool, transcript_id).await;
    let planned = PlannedCall {
        tool_index: 0,
        tool_use_id: Some("tu_mutating".to_string()),
        tool_name: "apply_patch".to_string(),
        tool_input: json!({"patch": "*** Begin Patch\n*** End Patch\n"}),
        routing_facts: session_server_routing_facts(&facts),
        invocation_meta: json!({
            "mutation_tier": "mutating",
            "concurrency": "serial",
            "executor_surface": "session_server",
        }),
        permission_decision: PermissionDecision {
            action: PermissionAction::Allow,
            mode: "skip".into(),
            reason: None,
            chain: vec![],
        },
    };
    let item_payload = tool_call_payload(&planned);
    let call = turns::NewTurnCallOutput {
        call: turns::NewTurnCall {
            tool_index: planned.tool_index,
            tool_use_id: planned.tool_use_id.as_deref(),
            tool_name: &planned.tool_name,
            tool_input: &planned.tool_input,
            routing_facts: &planned.routing_facts,
            invocation_meta: &planned.invocation_meta,
            permission_decision: &planned.permission_decision,
        },
        item_payload: &item_payload,
    };
    let turn_id = turns::create_turn_with_outputs(
        &pool,
        &claim,
        turns::NewTurn {
            thinking: None,
            session_id: facts.session_id,
            transcript_id,
            source_directive_id: Some(directive_id),
            turn_index: 0,
            model_route_id: facts.model_route_id,
            context_generation: 1,
            provider_state_before: None,
            provider_state_after: None,
            diagnostics: None,
            provider_disposition: "complete",
            truncation_reason: "none",
            active_context_tokens: 0,
            usage: None,
        },
        &[turns::NewTurnOutput::ToolCall(call)],
    )
    .await
    .unwrap();
    sqlx::query!(
        "UPDATE session_turn_calls SET state = 'running', started_at = now() WHERE turn_id = $1",
        turn_id
    )
    .execute(&pool)
    .await
    .unwrap();

    let gateway = RuntimeWorkerGateway::new(None, std::time::Duration::from_secs(30));
    let edition = crate::edition::core_edition();
    let auth = test_tool_executor(&pool);
    let snapshot = TurnModelSnapshot {
        session_id: facts.session_id,
        transcript_id,
        model_route_id: facts.model_route_id,
        team_id: facts.team_id,
        has_lab_access: facts.has_lab_access,
    };
    let model_access = test_model_access(&pool, &facts).await;
    let driver_stop = tokio_util::sync::CancellationToken::new();
    let waiting = recover_active_turn(
        &pool,
        &gateway,
        &edition,
        &auth,
        &claim,
        transcript_id,
        &model_access,
        &snapshot,
        turn_driver_config(),
        &driver_stop,
    )
    .await;
    assert!(!waiting.unwrap());
    let (state, result): (String, Value) = athena_core_control_service::query_as_checked!(
        "SELECT state, result_block FROM session_turn_calls WHERE turn_id = $1",
        turn_id
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(state, "failed");
    assert_eq!(result["status"], "outcome_unknown");
    assert!(result["content"]
        .as_str()
        .unwrap()
        .contains("outcome is unknown"));
    let source_status: String = sqlx::query_scalar!(
        "SELECT status FROM session_directives WHERE id = $1",
        directive_id
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(source_status, "failed");
}

/// A session the Rust driver can drive on its own: a personal team with one
/// exact externally-authenticated route, its pricing, and a pending directive.
async fn seed_drivable_session(
    pool: &PgPool,
    cipher: &athena_core_control_service::crypto::CredentialCipher,
) -> (Uuid, Uuid, Uuid) {
    let model = "e2e-flip-model";
    let user = Uuid::new_v4();
    crate::test_support::seed_user_with_personal_team(pool, user, format!("e2e-{user}@test.local"))
        .await;
    let team = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO teams (id, name, slug, created_at) VALUES ($1, 'e', $2, now())",
        team,
        format!("e-{team}")
    )
    .execute(pool)
    .await
    .unwrap();
    sqlx::query!("INSERT INTO team_members (id, team_id, user_id, role) VALUES (gen_random_uuid(), $1, $2, 'admin')",
            team, user).execute(pool).await.unwrap();
    let lab = Uuid::new_v4();
    sqlx::query!("INSERT INTO labs (id, creator_id, team_id, name, slug, default_branch, created_at) VALUES ($1, $2, $3, 'e', $4, 'main', now())",
            lab, user, team, format!("e-{lab}")).execute(pool).await.unwrap();
    sqlx::query!("INSERT INTO lab_members (id, lab_id, user_id, role, created_at) VALUES (gen_random_uuid(), $1, $2, 'editor', now())",
            lab, user).execute(pool).await.unwrap();
    let route = seed_test_model_route(
        pool,
        team,
        model,
        "anthropic_messages",
        "installation",
        Some(cipher.encrypt("sk-e2e")),
        Some((
            rust_decimal::Decimal::new(3, 0),
            rust_decimal::Decimal::new(15, 0),
        )),
    )
    .await;
    let session = Uuid::new_v4();
    sqlx::query!("INSERT INTO athena_sessions (id, lab_id, created_by_user_id, title, input_tokens, output_tokens, total_turns, total_cost_microusd, created_at, last_activity) \
         VALUES ($1, $2, $3, 'e', 0, 0, 0, 0, now(), now())", session, lab, user)
    .execute(pool)
    .await
    .unwrap();
    sqlx::query!(
        "INSERT INTO session_user_states \
             (id, session_id, user_id) \
         VALUES ($1, $2, $3)",
        Uuid::new_v4(),
        session,
        user
    )
    .execute(pool)
    .await
    .unwrap();
    let transcript = Uuid::new_v4();
    sqlx::query!("INSERT INTO session_transcripts (id, session_id, user_id, ordinal, starter_preview, status, pending_directive_count, model_route_id) VALUES ($1, $2, $3, 1, 'hi', 'idle', 1, $4)",
            transcript, session, user, route.route_id).execute(pool).await.unwrap();
    let event_id = Uuid::new_v4();
    let user_payload = json!({"content": "hello"});
    sqlx::query!(
        "INSERT INTO session_events (id, transcript_id, seq, kind, payload, created_at) \
                  VALUES ($1, $2, 1, 'user_message', $3, now())",
        event_id,
        transcript,
        user_payload
    )
    .execute(pool)
    .await
    .unwrap();
    sqlx::query!(
        "INSERT INTO session_transcript_items \
                  (id, session_id, transcript_id, seq, source_event_id, role, kind, payload, \
                   visible_to_ui, visible_to_model, created_at) \
                  VALUES ($1, $2, $3, 1, $4, 'user', 'user_message', $5, true, false, now())",
        Uuid::new_v4(),
        session,
        transcript,
        event_id,
        user_payload
    )
    .execute(pool)
    .await
    .unwrap();
    let directive = Uuid::new_v4();
    let directive_payload = json!({"_routing": {"cause_event_ids": [event_id]}});
    sqlx::query!("INSERT INTO session_directives (id, transcript_id, kind, status, payload, created_at) VALUES ($1, $2, 'user_message', 'pending', $3, now())",
            directive, transcript, directive_payload).execute(pool).await.unwrap();
    (transcript, directive, session)
}

async fn ingest_midturn_user_message(
    pool: &PgPool,
    session_id: Uuid,
    transcript_id: Uuid,
    content: &str,
) -> athena_core_control_service::store::session_ingress::IngestUserMessageOutcome {
    let user_id: Uuid = sqlx::query_scalar!(
        "SELECT transcript.user_id \
         FROM session_transcripts transcript \
         WHERE transcript.session_id = $1 AND transcript.id = $2",
        session_id,
        transcript_id
    )
    .fetch_one(pool)
    .await
    .expect("transcript principal");
    athena_core_control_service::store::session_ingress::ingest_user_message(
        pool,
        authorization(),
        athena_core_control_service::store::session_ingress::IngestUserMessage {
            session_id,
            transcript_id,
            principal:
                athena_core_control_service::store::session_api_authority::SessionApiPrincipal::Human {
                    user_id,
                },
            idempotency_key: format!("turn-driver-midturn-{}", Uuid::new_v4()),
            request_digest: "9".repeat(64),
            content: content.to_string(),
            attachments: Vec::new(),
        },
    )
    .await
    .expect("mid-turn user ingress")
}

#[tokio::test]
async fn turn_credentials_preserve_the_policy_denial_message() {
    let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
        return;
    };
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(4)
        .connect(&url)
        .await
        .expect("connect to ATHENA_TEST_DATABASE_URL");
    let cipher = std::sync::Arc::new(test_credential_cipher());
    let (transcript_id, _directive_id, _session_id) = seed_drivable_session(&pool, &cipher).await;
    let mut edition = crate::edition::core_edition();
    edition.limits = std::sync::Arc::new(DeniedModelAccess);

    let resolution = resolve_turn_credentials(
        &pool,
        Some(&cipher),
        test_inference_config(),
        &edition,
        transcript_id,
    )
    .await
    .expect("credential resolution");
    let TurnCredentialResolution::Unavailable { message, .. } = resolution else {
        panic!("policy denial must stop model access");
    };
    assert_eq!(
        message,
        "No platform credits remain. Add credits or upgrade to continue."
    );
}

#[tokio::test]
async fn inaccessible_transcript_model_fails_closed_without_mutation() {
    let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
        return;
    };
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(4)
        .connect(&url)
        .await
        .expect("connect to ATHENA_TEST_DATABASE_URL");
    let cipher = std::sync::Arc::new(test_credential_cipher());
    let (transcript_id, _directive_id, session_id) = seed_drivable_session(&pool, &cipher).await;
    let team_id: Uuid = sqlx::query_scalar!(
        "SELECT lab.team_id \
         FROM athena_sessions session JOIN labs lab ON lab.id = session.lab_id \
         WHERE session.id = $1",
        session_id,
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    let unavailable_model = format!("unavailable-{}", Uuid::new_v4());
    let unavailable_route = seed_test_model_route(
        &pool,
        team_id,
        &unavailable_model,
        "anthropic_messages",
        "installation",
        None,
        None,
    )
    .await;
    sqlx::query!(
        "UPDATE session_transcripts SET model_route_id = $2 WHERE id = $1",
        transcript_id,
        unavailable_route.route_id,
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query!(
        "UPDATE model_routes SET is_active = false WHERE id = $1",
        unavailable_route.route_id,
    )
    .execute(&pool)
    .await
    .unwrap();
    let historical_transcript_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO session_transcripts \
             (id, session_id, user_id, ordinal, starter_preview, status, pending_directive_count, \
              model_route_id, ended_at) \
         SELECT $1, $2, user_id, 2, 'Historical transcript', 'idle', 0, $3, now() \
         FROM session_transcripts WHERE id = $4",
        historical_transcript_id,
        session_id,
        unavailable_route.route_id,
        transcript_id,
    )
    .execute(&pool)
    .await
    .unwrap();
    for transcript in [transcript_id, historical_transcript_id] {
        sqlx::query!(
            "INSERT INTO session_turns \
                 (id, session_id, transcript_id, turn_index, model_id, model_route_id, \
                  inference_connection_id, phase, provider_state_after, created_at) \
             VALUES ($1, $2, $3, 0, $4, $5, $6, 'complete', \
                     '{\"continuation\":true}'::jsonb, now())",
            Uuid::new_v4(),
            session_id,
            transcript,
            unavailable_route.model_id,
            unavailable_route.route_id,
            unavailable_route.connection_id,
        )
        .execute(&pool)
        .await
        .unwrap();
    }

    let resolution = resolve_turn_credentials(
        &pool,
        Some(&cipher),
        test_inference_config(),
        &crate::edition::core_edition(),
        transcript_id,
    )
    .await
    .expect("resolution");
    let TurnCredentialResolution::Unavailable { message, snapshot } = resolution else {
        panic!("inaccessible transcript model must fail closed");
    };
    assert!(message.contains(&unavailable_model));
    assert_eq!(snapshot.transcript_id, transcript_id);
    let retained_route: Uuid = sqlx::query_scalar!(
        "SELECT model_route_id FROM session_transcripts WHERE id = $1",
        transcript_id
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(retained_route, unavailable_route.route_id);
    let remaining_continuations: i64 = sqlx::query_scalar!(
        "SELECT count(*) AS \"value!\" FROM session_turns turn \
         JOIN session_transcripts transcript ON transcript.id = turn.transcript_id \
         WHERE transcript.session_id = $1 AND turn.provider_state_after IS NOT NULL",
        session_id
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(remaining_continuations, 2);
}

#[tokio::test]
async fn resolved_credentials_are_bound_to_the_transcript_model_snapshot() {
    let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
        return;
    };
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(4)
        .connect(&url)
        .await
        .expect("connect to ATHENA_TEST_DATABASE_URL");
    let cipher = std::sync::Arc::new(test_credential_cipher());
    let (transcript_id, _directive_id, session_id) = seed_drivable_session(&pool, &cipher).await;
    let claim = test_transcript_claim(&pool, transcript_id).await;
    let TurnCredentialResolution::Ready(credentials) = resolve_turn_credentials(
        &pool,
        Some(&cipher),
        test_inference_config(),
        &crate::edition::core_edition(),
        transcript_id,
    )
    .await
    .expect("resolve credential snapshot") else {
        panic!("seeded model should resolve");
    };

    let team_id: Uuid = sqlx::query_scalar!(
        "SELECT lab.team_id FROM athena_sessions session \
         JOIN labs lab ON lab.id = session.lab_id WHERE session.id = $1",
        session_id,
    )
    .fetch_one(&pool)
    .await
    .expect("session team");
    let changed_route = seed_test_model_route(
        &pool,
        team_id,
        &format!("changed-after-resolution-{team_id}"),
        "openai_responses",
        "team",
        None,
        None,
    )
    .await;
    sqlx::query!(
        "UPDATE session_transcripts SET model_route_id = $2 WHERE id = $1",
        transcript_id,
        changed_route.route_id,
    )
    .execute(&pool)
    .await
    .expect("change model after resolving credentials");
    let error = revalidate_turn_model_snapshot(&pool, &claim, transcript_id, &credentials.snapshot)
        .await
        .expect_err("stale provider credential must not validate");
    assert!(is_turn_model_snapshot_change(&error));
}

#[tokio::test]
async fn lost_lab_membership_terminalizes_before_provider_dispatch() {
    let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
        return;
    };
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(4)
        .connect(&url)
        .await
        .expect("connect to ATHENA_TEST_DATABASE_URL");
    let cipher = std::sync::Arc::new(test_credential_cipher());
    let (transcript_id, directive_id, session_id) = seed_drivable_session(&pool, &cipher).await;
    let (lab_id, user_id): (Uuid, Uuid) = athena_core_control_service::query_as_checked!(
        "SELECT session.lab_id, transcript.user_id \
         FROM athena_sessions session \
         JOIN session_transcripts transcript ON transcript.session_id = session.id \
         WHERE session.id = $1 AND transcript.id = $2",
        session_id,
        transcript_id
    )
    .fetch_one(&pool)
    .await
    .expect("transcript principal");
    crate::test_support::require_explicit_lab_membership(&pool, lab_id, user_id).await;
    sqlx::query!(
        "DELETE FROM lab_members WHERE lab_id = $1 AND user_id = $2",
        lab_id,
        user_id
    )
    .execute(&pool)
    .await
    .expect("remove lab membership");

    run_transcript_loop(
        pool.clone(),
        RuntimeWorkerGateway::new(None, std::time::Duration::from_secs(30)),
        crate::edition::core_edition(),
        test_tool_executor(&pool),
        Some(cipher),
        std::sync::Arc::new(test_inference_config().clone()),
        transcript_id,
        turn_driver_config(),
        test_transcript_claim(&pool, transcript_id).await,
        tokio_util::sync::CancellationToken::new(),
        tokio_util::sync::CancellationToken::new(),
    )
    .await;

    let directive_status: String = sqlx::query_scalar!(
        "SELECT status FROM session_directives WHERE id = $1",
        directive_id
    )
    .fetch_one(&pool)
    .await
    .expect("directive status");
    assert_eq!(directive_status, "dropped");
    let transcript_status: String = sqlx::query_scalar!(
        "SELECT status FROM session_transcripts WHERE id = $1",
        transcript_id
    )
    .fetch_one(&pool)
    .await
    .expect("transcript status");
    assert_eq!(transcript_status, "error");
    let turns: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*) AS \"value!\" FROM session_turns WHERE transcript_id = $1",
        transcript_id
    )
    .fetch_one(&pool)
    .await
    .expect("turn count");
    assert_eq!(turns, 0);
    let notice: Value = sqlx::query_scalar!(
        "SELECT payload FROM session_transcript_items \
         WHERE transcript_id = $1 AND kind = 'system_notice' ORDER BY seq DESC LIMIT 1",
        transcript_id
    )
    .fetch_one(&pool)
    .await
    .expect("membership notice");
    assert_eq!(
        notice["content"].as_str(),
        Some("You no longer have access to this session's lab.")
    );
}

/// The flip's live path end to end: run_transcript_loop resolves the session
/// external connection, claims the pending directive, drives it against the worker to
/// completion, and meters the turn — no Python manager, no injected key.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn run_transcript_loop_drives_a_seeded_session_end_to_end() {
    let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
        return;
    };
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(4)
        .connect(&url)
        .await
        .expect("connect to ATHENA_TEST_DATABASE_URL");
    let cipher = std::sync::Arc::new(test_credential_cipher());
    let (transcript_id, directive_id, session_id) = seed_drivable_session(&pool, &cipher).await;

    let gateway = RuntimeWorkerGateway::new(None, std::time::Duration::from_secs(30));
    let (worker_session, mut control_rx) = gateway.test_connect_worker("e2e-flip").await;

    // A single text turn carrying usage -> the directive completes + meters.
    let feeder = async {
        let t1 = recv_task_id(&mut control_rx).await;
        let mut result = text_turn();
        result.usage = Some(pb::TokenUsage {
            input_tokens: 1_000_000,
            output_tokens: 500_000,
            ..Default::default()
        });
        gateway
            .test_feed(&worker_session, model_completed(&t1, result))
            .await;
    };

    tokio::join!(
        run_transcript_loop(
            pool.clone(),
            gateway.clone(),
            crate::edition::core_edition(),
            test_tool_executor(&pool),
            Some(cipher.clone()),
            std::sync::Arc::new(test_inference_config().clone()),
            transcript_id,
            turn_driver_config(),
            test_transcript_claim(&pool, transcript_id).await,
            tokio_util::sync::CancellationToken::new(),
            tokio_util::sync::CancellationToken::new(),
        ),
        feeder,
    );

    let status: String = sqlx::query_scalar!(
        "SELECT status FROM session_directives WHERE id = $1",
        directive_id
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(status, "completed");
    let exact_route: (Uuid, Uuid, Uuid, Uuid) = athena_core_control_service::query_as_checked!(
        "SELECT transcript.model_route_id, turn.model_route_id, turn.model_id, \
                    turn.inference_connection_id \
             FROM session_transcripts transcript \
             JOIN session_turns turn ON turn.transcript_id = transcript.id \
             WHERE transcript.id = $1",
        transcript_id,
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(exact_route.0, exact_route.1);
    let turns: i64 = sqlx::query_scalar!(
        r#"SELECT COUNT(*) AS "count!" FROM session_turns WHERE transcript_id = $1"#,
        transcript_id
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(turns, 1);
    // Metered via the resolved key: $10.50 recorded on the ledger.
    let ledger_cost: Option<rust_decimal::Decimal> = sqlx::query_scalar!(
        "SELECT cost_usd FROM usage_ledger WHERE session_id = $1",
        session_id.to_string()
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(ledger_cost, Some(rust_decimal::Decimal::new(1050, 2)));
    let turn_id: Uuid = sqlx::query_scalar!(
        "SELECT id FROM session_turns WHERE transcript_id = $1",
        transcript_id
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    usage::record_turn_usage(&pool, &crate::edition::core_edition(), turn_id)
        .await
        .unwrap();
    let ledger_count: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*) AS \"value!\" FROM usage_ledger WHERE turn_id = $1",
        turn_id
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(ledger_count, 1);
    let totals: (i64, i64, i64, i64) = athena_core_control_service::query_as_checked!(
        "SELECT input_tokens, output_tokens, total_turns, total_cost_microusd \
             FROM athena_sessions WHERE id = $1",
        session_id
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(totals, (1_000_000, 500_000, 1, 10_500_000));
}

#[tokio::test]
async fn nonzero_usage_without_pricing_fails_closed() {
    let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
        return;
    };
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(2)
        .connect(&url)
        .await
        .expect("test database");
    let model_route_id = Uuid::new_v4();
    let usage_identity = format!("test:{model_route_id}");

    let error = usage::record_llm_usage(
        &pool,
        &crate::edition::core_edition(),
        crate::accounting::UsageRecord {
            session_id: Uuid::new_v4(),
            user_id: Uuid::new_v4(),
            lab_id: Uuid::new_v4(),
            provider: athena_core_control_service::store::session_turns::CompactionUsage {
                model_id: Uuid::new_v4(),
                model_route_id: model_route_id,
                inference_connection_id: Uuid::new_v4(),
                pricing_status:
                    athena_core_control_service::store::session_turns::CompactionPricing::Pending,
                input_tokens: 1,
                output_tokens: 1,
                cache_read_tokens: 0,
                cache_write_tokens: 0,
                reasoning_output_tokens: 0,
            },
            num_turns: 1,
            kind: "test",
            identity: &usage_identity,
        },
    )
    .await
    .expect_err("nonzero usage must not be silently treated as free");
    assert!(
        matches!(error, usage::TurnUsageError::MissingPricing(missing) if missing == model_route_id)
    );

    let ledger_rows: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*) AS \"value!\" FROM usage_ledger WHERE usage_identity = $1",
        &usage_identity
    )
    .fetch_one(&pool)
    .await
    .expect("usage ledger count");
    assert_eq!(ledger_rows, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mid_sample_user_input_is_delivered_after_the_inflight_response() {
    let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
        return;
    };
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(6)
        .connect(&url)
        .await
        .expect("test database");
    let cipher = std::sync::Arc::new(test_credential_cipher());
    let (transcript_id, first_directive_id, session_id) =
        seed_drivable_session(&pool, &cipher).await;
    let gateway = RuntimeWorkerGateway::new(None, std::time::Duration::from_secs(30));
    let (worker_session, mut control_rx) = gateway
        .test_connect_worker("mid-sample-causal-boundary")
        .await;

    let feeder = async {
        let first = recv_assignment(&mut control_rx).await;
        let first_spec = match first.spec.as_ref() {
            Some(pb::assign_task::Spec::ModelTurn(spec)) => spec,
            other => panic!("expected first model assignment, got {other:?}"),
        };
        assert_eq!(first_spec.directive_kind, "user_message");
        let baseline = first_spec
            .context_inputs
            .as_ref()
            .unwrap()
            .transcript_items
            .last()
            .unwrap();
        assert_eq!(baseline.kind, "session_context");
        let change = json_object_to_value(
            baseline
                .session_context_change
                .as_ref()
                .unwrap()
                .initial
                .as_ref()
                .unwrap(),
        )
        .unwrap();
        assert_eq!(change["agent_id"], transcript_id.to_string());

        let ingested =
            ingest_midturn_user_message(&pool, session_id, transcript_id, "second causal message")
                .await;
        gateway
            .test_feed(
                &worker_session,
                model_completed(&first.task_id, text_turn()),
            )
            .await;

        let second = recv_assignment(&mut control_rx).await;
        let second_spec = match second.spec.as_ref() {
            Some(pb::assign_task::Spec::ModelTurn(spec)) => spec,
            other => panic!("expected second model assignment, got {other:?}"),
        };
        assert_eq!(second_spec.directive_kind, "user_message");
        let items = second_spec
            .context_inputs
            .as_ref()
            .expect("second context snapshot")
            .transcript_items
            .iter()
            .filter(|item| matches!(item.kind.as_str(), "assistant_text" | "user_message"))
            .map(|item| {
                (
                    item.kind.as_str(),
                    item.payload
                        .as_ref()
                        .map(|payload| {
                            json_object_to_value(payload).expect("exact transcript payload")
                        })
                        .expect("canonical transcript payload"),
                )
            })
            .collect::<Vec<_>>();
        let response_index = items
            .iter()
            .position(|(kind, payload)| *kind == "assistant_text" && payload["text"] == "all done")
            .expect("in-flight response precedes the next input");
        let second_input_indices = items
            .iter()
            .enumerate()
            .filter_map(|(index, (kind, payload))| {
                (*kind == "user_message" && payload["content"] == "second causal message")
                    .then_some(index)
            })
            .collect::<Vec<_>>();
        assert_eq!(second_input_indices.len(), 1);
        assert!(response_index < second_input_indices[0]);

        gateway
            .test_feed(
                &worker_session,
                model_completed(&second.task_id, text_turn()),
            )
            .await;
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(300), control_rx.recv())
                .await
                .is_err(),
            "causal input was sampled more than once"
        );
        ingested
    };

    let ((), ingested) = tokio::join!(
        run_transcript_loop(
            pool.clone(),
            gateway.clone(),
            crate::edition::core_edition(),
            test_tool_executor(&pool),
            Some(cipher),
            std::sync::Arc::new(test_inference_config().clone()),
            transcript_id,
            turn_driver_config(),
            test_transcript_claim(&pool, transcript_id).await,
            tokio_util::sync::CancellationToken::new(),
            tokio_util::sync::CancellationToken::new(),
        ),
        feeder,
    );

    let statuses: Vec<(Uuid, String)> = athena_core_control_service::query_as_checked!(
        "SELECT id, status FROM session_directives WHERE id = ANY($1) ORDER BY created_at",
        &[first_directive_id, ingested.directive_id]
    )
    .fetch_all(&pool)
    .await
    .expect("directive statuses");
    assert_eq!(statuses.len(), 2);
    assert!(statuses.iter().all(|(_, status)| status == "completed"));
    let model_deliveries: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*) AS \"value!\" FROM session_transcript_items \
         WHERE transcript_id = $1 AND source_event_id = $2 AND visible_to_model",
        transcript_id,
        ingested.event_id
    )
    .fetch_one(&pool)
    .await
    .expect("model delivery count");
    assert_eq!(model_deliveries, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cross_provider_model_change_keeps_inflight_turn_and_switches_tool_continuation() {
    use athena_core_control_service::store::{
        session_agent_config::{set_public_agent_model, SetPublicAgentModel},
        session_api_authority::SessionApiPrincipal,
    };

    let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
        return;
    };
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(8)
        .connect(&url)
        .await
        .expect("test database");
    let cipher = std::sync::Arc::new(test_credential_cipher());
    let (transcript_id, directive_id, session_id) = seed_drivable_session(&pool, &cipher).await;
    let initial_route_id: Uuid = sqlx::query_scalar!(
        "SELECT model_route_id FROM session_transcripts WHERE id = $1",
        transcript_id,
    )
    .fetch_one(&pool)
    .await
    .expect("initial route");
    let (team_id, user_id): (Uuid, Uuid) = athena_core_control_service::query_as_checked!(
        "SELECT lab.team_id, transcript.user_id \
         FROM session_transcripts transcript \
         JOIN athena_sessions session ON session.id = transcript.session_id \
         JOIN labs lab ON lab.id = session.lab_id \
         WHERE transcript.id = $1",
        transcript_id,
    )
    .fetch_one(&pool)
    .await
    .expect("cross-provider Agent owner");
    let openai_model = format!("e2e-openai-{}", &Uuid::new_v4().simple().to_string()[..12]);
    let openai_route = seed_test_model_route(
        &pool,
        team_id,
        &openai_model,
        "openai_responses",
        "team",
        Some(cipher.encrypt("sk-openai-boundary")),
        None,
    )
    .await;

    let gateway = RuntimeWorkerGateway::new(None, std::time::Duration::from_secs(30));
    let (worker_session, mut control_rx) = gateway
        .test_connect_worker_for_adapters(
            "cross-adapter-boundary",
            &[
                pb::InferenceAdapter::AnthropicMessages,
                pb::InferenceAdapter::OpenaiResponses,
            ],
        )
        .await;
    let feeder = async {
        let first = recv_assignment(&mut control_rx).await;
        let first_spec = match first.spec.as_ref() {
            Some(pb::assign_task::Spec::ModelTurn(spec)) => spec,
            other => panic!("expected Anthropic model assignment, got {other:?}"),
        };
        let first_target = assigned_target(first_spec);
        assert_eq!(
            first_target.adapter,
            pb::InferenceAdapter::AnthropicMessages as i32
        );
        assert_eq!(first_target.model_key, "e2e-flip-model");
        assert_eq!(
            first_spec
                .context_inputs
                .as_ref()
                .expect("first context snapshot")
                .context_generation,
            1
        );

        set_public_agent_model(
            &pool,
            authorization(),
            SetPublicAgentModel {
                thinking: None,
                principal: SessionApiPrincipal::Human { user_id },
                agent_id: transcript_id,
                model_route_id: Some(openai_route.route_id),
                idempotency_key: Uuid::new_v4().to_string(),
                request_digest: "a".repeat(64),
            },
        )
        .await
        .expect("switch model while Anthropic response is in flight");

        let first_result = pb::ModelTurnResult {
            content_blocks: model_content_blocks(vec![json!({
                "type": "tool_use",
                "id": "cross-provider-run-list",
                "name": "athena_run_get",
                "input": {"action": "list", "scope": "session"},
            })]),
            usage: Some(pb::TokenUsage::default()),
            disposition: pb::ModelTurnDisposition::Complete as i32,
            truncation_reason: pb::TruncationReason::None as i32,
            ..Default::default()
        };
        gateway
            .test_feed(
                &worker_session,
                model_completed(&first.task_id, first_result),
            )
            .await;

        let continuation = recv_assignment(&mut control_rx).await;
        inference_admission_tests::assert_receipts(&pool, transcript_id, 2).await;
        let continuation_spec = match continuation.spec.as_ref() {
            Some(pb::assign_task::Spec::ModelTurn(spec)) => spec,
            other => panic!("expected OpenAI tool-result continuation, got {other:?}"),
        };
        let continuation_target = assigned_target(continuation_spec);
        assert_eq!(
            continuation_target.adapter,
            pb::InferenceAdapter::OpenaiResponses as i32
        );
        assert_eq!(
            continuation_target.route_id,
            openai_route.route_id.to_string()
        );
        assert_eq!(continuation_target.model_key, openai_model);
        assert_eq!(continuation_spec.directive_kind, "tool_results");
        let continuation_inputs = continuation_spec
            .context_inputs
            .as_ref()
            .expect("continuation context snapshot");
        assert_eq!(continuation_inputs.context_generation, 2);
        assert!(continuation_inputs.transcript_items.iter().any(|item| {
            item.kind == "tool_result"
                && item
                    .payload
                    .as_ref()
                    .and_then(|payload| json_object_to_value(payload).ok())
                    .is_some_and(|payload| payload["name"] == "athena_run_get")
        }));

        gateway
            .test_feed(
                &worker_session,
                model_completed(&continuation.task_id, text_turn()),
            )
            .await;
    };

    tokio::join!(
        run_transcript_loop(
            pool.clone(),
            gateway.clone(),
            crate::edition::core_edition(),
            test_tool_executor(&pool),
            Some(cipher),
            std::sync::Arc::new(test_inference_config().clone()),
            transcript_id,
            turn_driver_config(),
            test_transcript_claim(&pool, transcript_id).await,
            tokio_util::sync::CancellationToken::new(),
            tokio_util::sync::CancellationToken::new(),
        ),
        feeder,
    );

    let turns: Vec<(Uuid, i64)> = athena_core_control_service::query_as_checked!(
        "SELECT model_route_id, context_generation FROM session_turns \
         WHERE transcript_id = $1 ORDER BY turn_index",
        transcript_id,
    )
    .fetch_all(&pool)
    .await
    .expect("sampled turns");
    assert_eq!(
        turns,
        vec![(initial_route_id, 1), (openai_route.route_id, 2)]
    );
    let directive_status: String = sqlx::query_scalar!(
        "SELECT status FROM session_directives WHERE id = $1",
        directive_id,
    )
    .fetch_one(&pool)
    .await
    .expect("source directive status");
    assert_eq!(directive_status, "completed");
    let selected: (Uuid, i64) = athena_core_control_service::query_as_checked!(
        "SELECT model_route_id, context_generation FROM session_transcripts WHERE id = $1",
        transcript_id,
    )
    .fetch_one(&pool)
    .await
    .expect("selected cross-provider model");
    assert_eq!(selected, (openai_route.route_id, 2));
    let _ = session_id;
}

#[tokio::test]
async fn installed_compaction_checkpoint_is_the_recoverable_usage_outbox() {
    let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
        return;
    };
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(4)
        .connect(&url)
        .await
        .expect("connect to ATHENA_TEST_DATABASE_URL");
    let cipher = test_credential_cipher();
    let (transcript_id, _directive_id, session_id) = seed_drivable_session(&pool, &cipher).await;
    let claim = test_transcript_claim(&pool, transcript_id).await;
    let route: (Uuid, Uuid, Uuid) = athena_core_control_service::query_as_checked!(
        "SELECT route.model_id, route.id, route.inference_connection_id \
         FROM session_transcripts transcript \
         JOIN model_routes route ON route.id = transcript.model_route_id \
         WHERE transcript.id = $1",
        transcript_id,
    )
    .fetch_one(&pool)
    .await
    .expect("compaction route");
    let empty = json!([]);
    turns::persist_compaction_checkpoint(
        &pool,
        &claim,
        turns::PersistCompactionCheckpoint {
            session_id,
            transcript_id,
            model_route_id: route.1,
            directive_id: None,
            summary_text: "durable checkpoint before metering",
            loaded_skills: &empty,
            active_tools: &empty,
            covers_through_seq: 1,
            source_message_count: 1,
            tail_message_count: 0,
            preserved_recent_message_count: 0,
            strategy: "checkpoint_replay",
            usage: Some(turns::CompactionUsage {
                model_id: route.0,
                model_route_id: route.1,
                inference_connection_id: route.2,
                pricing_status: turns::CompactionPricing::Pending,
                input_tokens: 1_000_000,
                output_tokens: 100_000,
                cache_read_tokens: 20_000,
                cache_write_tokens: 10_000,
                reasoning_output_tokens: 5_000,
            }),
        },
    )
    .await
    .expect("persist checkpoint")
    .then_some(())
    .expect("checkpoint installed");

    let before: (i64, i64) = athena_core_control_service::query_as_checked!(
        "SELECT input_tokens, output_tokens FROM athena_sessions WHERE id = $1",
        session_id
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(before, (0, 0));

    let edition = crate::edition::core_edition();
    let (recovery, duplicate) = tokio::join!(
        usage::reconcile_pending_turn_usage(&pool, &edition, 100),
        usage::record_compaction_usage(&pool, &edition, transcript_id, 1),
    );
    recovery.expect("recover checkpoint usage");
    duplicate.expect("concurrent checkpoint delivery");
    usage::reconcile_pending_turn_usage(&pool, &edition, 100)
        .await
        .expect("idempotent recovery");

    let ledger: (i64, i64, i64, i64, i64) = athena_core_control_service::query_as_checked!(
        "SELECT input_tokens, output_tokens, cache_read_tokens, cache_write_tokens, \
                reasoning_output_tokens FROM usage_ledger \
         WHERE usage_identity = $1",
        format!("session_compaction:{transcript_id}:1")
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(ledger, (1_000_000, 100_000, 20_000, 10_000, 5_000));
    let ledger_count: i64 = sqlx::query_scalar!(
        "SELECT count(*) AS \"value!\" FROM usage_ledger WHERE usage_identity = $1",
        format!("session_compaction:{transcript_id}:1")
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(ledger_count, 1);
    let metered: bool = sqlx::query_scalar!(
        "SELECT payload ? 'usage_metered_at' AS \"value!\" FROM session_transcript_items \
         WHERE transcript_id = $1 AND kind = 'compaction_summary'",
        transcript_id
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(metered);
}

/// An interrupt claimed as primary terminalizes the active source directive
/// and marks itself processed — without dispatching a model turn.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn run_transcript_loop_handles_an_interrupt_without_driving() {
    let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
        return;
    };
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(4)
        .connect(&url)
        .await
        .expect("connect to ATHENA_TEST_DATABASE_URL");
    let cipher = std::sync::Arc::new(test_credential_cipher());
    let (transcript_id, user_directive_id, _session_id) =
        seed_drivable_session(&pool, &cipher).await;
    // Model an already-active source directive, then queue Stop against it.
    sqlx::query!(
        "UPDATE session_directives SET status = 'processing', started_at = now() WHERE id = $1",
        user_directive_id
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query!(
        "UPDATE session_transcripts SET status = 'processing' WHERE id = $1",
        transcript_id
    )
    .execute(&pool)
    .await
    .unwrap();
    let interrupt_id = Uuid::new_v4();
    sqlx::query!("INSERT INTO session_directives (id, transcript_id, kind, status, payload, created_at) VALUES ($1, $2, 'interrupt', 'pending', '{}'::jsonb, now())",
            interrupt_id, transcript_id).execute(&pool).await.unwrap();

    // No worker turn is dispatched: the interrupt is primary and handled inline.
    let gateway = RuntimeWorkerGateway::new(None, std::time::Duration::from_secs(5));
    run_transcript_loop(
        pool.clone(),
        gateway,
        crate::edition::core_edition(),
        test_tool_executor(&pool),
        Some(cipher.clone()),
        std::sync::Arc::new(test_inference_config().clone()),
        transcript_id,
        turn_driver_config(),
        test_transcript_claim(&pool, transcript_id).await,
        tokio_util::sync::CancellationToken::new(),
        tokio_util::sync::CancellationToken::new(),
    )
    .await;

    let interrupt_status: String = sqlx::query_scalar!(
        "SELECT status FROM session_directives WHERE id = $1",
        interrupt_id
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(interrupt_status, "processed");
    let source_status: String = sqlx::query_scalar!(
        "SELECT status FROM session_directives WHERE id = $1",
        user_directive_id
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(source_status, "interrupted");
    let turns: i64 = sqlx::query_scalar!(
        r#"SELECT COUNT(*) AS "count!" FROM session_turns WHERE transcript_id = $1"#,
        transcript_id
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(turns, 0);
    let transcript_status: String = sqlx::query_scalar!(
        "SELECT status FROM session_transcripts WHERE id = $1",
        transcript_id
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(transcript_status, "idle");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stop_committed_at_the_recovery_lock_cannot_requeue_the_active_source() {
    let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
        return;
    };
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(4)
        .connect(&url)
        .await
        .expect("connect to ATHENA_TEST_DATABASE_URL");
    let cipher = std::sync::Arc::new(test_credential_cipher());
    let (transcript_id, source_directive_id, session_id) =
        seed_drivable_session(&pool, &cipher).await;
    let claim = test_transcript_claim(&pool, transcript_id).await;
    sqlx::query!(
        "UPDATE session_directives SET status = 'processing', started_at = now() \
         WHERE id = $1",
        source_directive_id
    )
    .execute(&pool)
    .await
    .expect("model active source");
    sqlx::query!(
        "UPDATE session_transcripts \
         SET status = 'processing', pending_directive_count = 0 WHERE id = $1",
        transcript_id
    )
    .execute(&pool)
    .await
    .expect("model active transcript");

    // Hold the canonical lifecycle rows so the new driver reaches recovery
    // and waits before it can decide whether the active source is safe to
    // requeue.
    let mut boundary = pool.begin().await.expect("begin recovery boundary");
    sqlx::query_scalar!(
        "SELECT id FROM athena_sessions WHERE id = $1 FOR UPDATE",
        session_id
    )
    .fetch_one(&mut *boundary)
    .await
    .expect("lock recovery session");
    sqlx::query_scalar!(
        "SELECT id FROM session_transcripts WHERE id = $1 FOR UPDATE",
        transcript_id
    )
    .fetch_one(&mut *boundary)
    .await
    .expect("lock recovery transcript");

    let application_name = format!("athena-stop-recovery-{}", Uuid::new_v4().simple());
    let driver_options = url
        .parse::<sqlx::postgres::PgConnectOptions>()
        .expect("parse test database URL")
        .application_name(&application_name);
    let driver_pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(4)
        .connect_with(driver_options)
        .await
        .expect("connect named driver pool");
    let gateway = RuntimeWorkerGateway::new(None, std::time::Duration::from_secs(30));
    let (_worker_session, mut control_rx) = gateway
        .test_connect_worker("stop-at-recovery-boundary")
        .await;
    let cancellation = tokio_util::sync::CancellationToken::new();
    let mut driver = tokio::spawn(run_transcript_loop(
        driver_pool.clone(),
        gateway.clone(),
        crate::edition::core_edition(),
        test_tool_executor(&driver_pool),
        Some(cipher),
        std::sync::Arc::new(test_inference_config().clone()),
        transcript_id,
        turn_driver_config(),
        claim,
        cancellation.clone(),
        tokio_util::sync::CancellationToken::new(),
    ));

    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            let waiting: bool = sqlx::query_scalar!(
                "SELECT EXISTS( \
                     SELECT 1 FROM pg_stat_activity \
                     WHERE application_name = $1 AND wait_event_type = 'Lock' \
                 ) AS \"value!\"",
                &application_name
            )
            .fetch_one(&pool)
            .await
            .expect("inspect recovery lock wait");
            if waiting {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("driver reached the recovery lock");

    // Commit Stop while recovery is waiting. Once the lifecycle lock is
    // released, recovery must observe this row before changing the source to
    // pending.
    let interrupt_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO session_directives \
             (id, transcript_id, kind, status, payload, created_at) \
         VALUES ($1, $2, 'interrupt', 'pending', '{}'::jsonb, now())",
        interrupt_id,
        transcript_id
    )
    .execute(&mut *boundary)
    .await
    .expect("commit Stop at recovery boundary");
    boundary.commit().await.expect("release recovery boundary");

    let replay = tokio::select! {
        result = &mut driver => {
            result.expect("driver task joined");
            None
        }
        assignment = control_rx.recv() => {
            Some(format!("unexpected provider replay assignment: {assignment:?}"))
        }
        _ = tokio::time::sleep(std::time::Duration::from_secs(5)) => {
            Some("driver did not settle after Stop".to_string())
        }
    };
    if let Some(replay) = replay {
        cancellation.cancel();
        let _ = tokio::time::timeout(std::time::Duration::from_secs(5), &mut driver).await;
        panic!("{replay}");
    }
    assert!(
        control_rx.try_recv().is_err(),
        "recovered source must not be dispatched after Stop"
    );

    let (source_status, interrupt_status): (String, String) =
        athena_core_control_service::query_as_checked!(
            "SELECT source.status, interrupt.status \
         FROM session_directives source, session_directives interrupt \
         WHERE source.id = $1 AND interrupt.id = $2",
            source_directive_id,
            interrupt_id
        )
        .fetch_one(&pool)
        .await
        .expect("inspect Stop recovery outcome");
    assert_eq!(source_status, "interrupted");
    assert_eq!(interrupt_status, "processed");
    let turns: i64 = sqlx::query_scalar!(
        "SELECT count(*) AS \"value!\" FROM session_turns WHERE transcript_id = $1",
        transcript_id
    )
    .fetch_one(&pool)
    .await
    .expect("inspect replayed turns");
    assert_eq!(turns, 0);
}

#[tokio::test]
async fn transcript_scheduler_notifications_coalesce_and_are_shutdown_fenced() {
    let runtime = RuntimePlaneState::default();
    notify_transcript_scheduler(&runtime);
    notify_transcript_scheduler(&runtime);
    tokio::time::timeout(
        std::time::Duration::from_millis(10),
        runtime.transcript_scheduler_wake.notified(),
    )
    .await
    .expect("one dirty wake is retained");
    assert!(tokio::time::timeout(
        std::time::Duration::from_millis(10),
        runtime.transcript_scheduler_wake.notified(),
    )
    .await
    .is_err());

    runtime.shutdown.cancel();
    notify_transcript_scheduler(&runtime);
    assert!(tokio::time::timeout(
        std::time::Duration::from_millis(10),
        runtime.transcript_scheduler_wake.notified(),
    )
    .await
    .is_err());
}
