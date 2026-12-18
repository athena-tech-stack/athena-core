use super::*;
use athena_core_control_service::store::{
    session_api_authority::SessionApiPrincipal, session_lifecycle,
};

fn append_ingress(inputs: &mut turns::TurnContextInputs, kind: &str, payload: Value) {
    inputs
        .transcript_items
        .push(turns::TurnContextTranscriptItem {
            seq: inputs.transcript_items.len() as i64 + 1,
            kind: kind.into(),
            payload,
            turn_id: String::new(),
            role: "user".into(),
        });
}

#[test]
fn samples_only_agent_visible_facts() {
    let mut inputs = tool_selection_tests::context_inputs();
    inputs.actor.display_name = Some("Owner".into());
    let pool = Uuid::new_v4();
    let run = Uuid::new_v4();
    inputs.session_user_settings.authoring_compute_pool_id = Some(pool);
    inputs.attachment_payloads = vec![
        json!({"attachment_id":"Z", "workspace_name":"repo",
        "repo_url":"example.org/org/repo","head_sha":"abc","host_connected":false,
        "branch_name":"None","worktree_path":"/work","workspace_sync_root":"/root",
        "host_compute_endpoint_id":"endpoint","state":"ready","publish_block_reason":"offline"}),
        json!({"attachment_id":"B","workspace_name":"repo","head_sha":null}),
    ];
    inputs.process_session_payloads = vec![
        json!({"process_session_id":"P","attachment_id":"Z","state":"running","tty":false,"pid":25}),
    ];
    let runtime = json!({
        "agent_family": [{
            "id": Uuid::new_v4(), "session_id": Uuid::new_v4(),
            "relationship": "sibling", "display_name": "Reviewer", "pending_count": 0,
            "status": "running", "activity": "tool", "active_tools": ["exec_command", "athena_python"]
        }],
        "compute":{"waiting_runs_total":2, "pools":[{"id":pool,"scope":"lab","name":"research",
            "endpoints":[{"status":"live","limit":0,"backends":[{"status":"live"}]}],
            "slots":{"limit":null,"claim_budget":2,"active_count":1}}]},
        "runs":[{"run_id":run,"name":"Experiment","status":"failed","workspace_name":"repo",
            "failure":{"message":"  stage failed:\n index.lock   exists ","retryable":false}},
            {"run_id":"two","failure":{"message":"λ".repeat(145)}},{"run_id":"three"},{"run_id":"four"}]
    });
    let second = Uuid::new_v4();
    append_ingress(
        &mut inputs,
        "user_message",
        json!({"attachments":[{"type":"artifact","runId":run},{"type":"run","runId":second}]}),
    );
    assert_eq!(sample_focus(&inputs).run_ids, vec![run, second]);
    let facts = session_context::visible_facts(&inputs, &runtime, &sample_focus(&inputs)).unwrap();
    assert_eq!(facts["permissions"], "skip");
    assert_eq!(
        facts["agent_family"][0]["active_tools"],
        json!(["exec_command", "athena_python"])
    );
    assert_eq!(facts["session_id"], inputs.actor.session_id.to_string());
    assert_eq!(facts["agent_id"], inputs.actor.transcript_id.to_string());
    assert_eq!(facts["user_id"], inputs.actor.user_id.to_string());
    assert_eq!(facts["user_display_name"], "Owner");
    assert_eq!(facts["session_title"], inputs.session_title);
    assert_eq!(facts["eligible_authoring_endpoints"], 0);
    assert_eq!(
        facts["authoring_pool"],
        json!({"id":pool,"name":"research","scope":"lab","version":0})
    );
    assert_eq!(
        facts["compute"],
        json!({"limit":"unbounded","available_slots":2,"active_attempts":1,"waiting_attempts":2,"live_endpoints":0,"live_pools":0})
    );
    assert_eq!(
        facts["focus"],
        json!({"run_id":run,"name":"Experiment","workspace":"repo"})
    );
    assert_eq!(
        facts["process/P"],
        json!({"attachment_id":"Z","state":"running","tty":false})
    );
    assert_eq!(facts["attachments"][0]["branch_name"], "None");
    assert_eq!(facts["attachments"][0]["host_connected"], false);
    assert!(facts["attachments"][1].get("head_sha").is_none());
    assert_eq!(facts["runs"][0]["error"], "stage failed: index.lock exists");
    assert_eq!(
        facts["runs"][1]["error"].as_str().unwrap().chars().count(),
        120
    );
    assert_eq!(
        facts["runs"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| r["run_id"].clone())
            .collect::<Vec<_>>(),
        vec![json!(run), json!("two"), json!("three")]
    );
    assert_eq!(facts["attachments"][0]["attachment_id"], "Z");
    assert_eq!(facts["blockers"].as_array().unwrap().len(), 3);

    let runtime = json!({"compute":{"pools":[{"slots":{"limit":null,"claim_budget":null,"active_count":0},"endpoints":[{"status":"live","backends":[{"status":"live"}]}]}]}});
    append_ingress(&mut inputs, "run_wake", json!({"run_id": second}));
    assert_eq!(sample_focus(&inputs).run_ids, vec![second]);
    append_ingress(
        &mut inputs,
        "user_message",
        json!({"attachments":[{"type":"workflow","workflowName":"train"}]}),
    );
    assert_eq!(
        session_context::visible_facts(&inputs, &runtime, &sample_focus(&inputs)).unwrap()["focus"],
        json!({"workflow":"train"})
    );
    append_ingress(
        &mut inputs,
        "user_message",
        json!({"attachments":[{"type":"run_node","runId":second,"runName":"Node Run"}]}),
    );
    assert_eq!(sample_focus(&inputs).run_ids, vec![second]);
    assert_eq!(
        session_context::visible_facts(&inputs, &runtime, &sample_focus(&inputs)).unwrap()["focus"],
        json!({"run_id":second,"name":"Node Run","workspace":null})
    );
    append_ingress(
        &mut inputs,
        "user_message",
        json!({"attachments":[{"type":"node","workflowName":"evaluate"}]}),
    );
    assert_eq!(
        session_context::visible_facts(&inputs, &runtime, &sample_focus(&inputs)).unwrap()["focus"],
        json!({"workflow":"evaluate"})
    );
    append_ingress(&mut inputs, "user_message", json!({"content":"new topic"}));
    let facts = session_context::visible_facts(&inputs, &runtime, &sample_focus(&inputs)).unwrap();
    assert_eq!(facts["focus"], json!({"workspaces":["repo"]}));
    assert_eq!(facts["compute"]["live_endpoints"], 1);
}

async fn record_sample(
    pool: &PgPool,
    claim: &runtime_claims::TranscriptDriverClaim,
    directive: Uuid,
    step: &mut ResolvedAgentStep,
    facts: &serde_json::Map<String, Value>,
) -> Result<(), StoreError> {
    if let Some(receipt) = session_context::prepare(pool, claim, directive, step, facts).await? {
        receipt.commit(pool, claim).await?;
    }
    Ok(())
}

#[tokio::test]
async fn permission_requests_cannot_grant_a_missing_lab_action() {
    use athena_core_control::{AgentAuthority, LabRole, LabRoleRef};
    use athena_core_control_service::store::session_agent_config::{
        set_public_agent_role, SetPublicAgentRole,
    };

    let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
        return;
    };
    let pool = PgPool::connect(&url).await.unwrap();
    let (agent_id, _, session_id) = seed_drivable_session(&pool, &test_credential_cipher()).await;
    let facts = session_facts(&pool, agent_id).await.unwrap().unwrap();
    let user_id = facts.user_id;
    let actor = ToolActorRoute {
        session_id,
        transcript_id: agent_id,
        user_id,
    };
    let store = PgCoreControlStore::new(pool.clone());
    let mut calls = [PlannedCall {
        tool_index: 0,
        tool_name: "athena_python".into(),
        tool_use_id: Some("python".into()),
        tool_input: json!({"attachment_id": Uuid::new_v4(), "code": "print(26)"}),
        routing_facts: json!({}),
        invocation_meta: json!({}),
        permission_decision: PermissionDecision {
            mode: "ask".into(),
            action: PermissionAction::NeedsConfirmation,
            reason: None,
            chain: vec![],
        },
    }];
    authorize_planned_calls(&store, facts.lab_id, actor, &mut calls)
        .await
        .unwrap();
    assert_eq!(
        calls[0].permission_decision.action,
        PermissionAction::NeedsConfirmation
    );
    set_public_agent_role(
        &pool,
        authorization(),
        SetPublicAgentRole {
            principal: SessionApiPrincipal::Human { user_id },
            agent_id,
            authority: AgentAuthority::LabRole {
                role: LabRoleRef::built_in(LabRole::Viewer),
            },
            idempotency_key: Uuid::new_v4().to_string(),
            request_digest: "a".repeat(64),
        },
    )
    .await
    .unwrap();
    authorize_planned_calls(&store, facts.lab_id, actor, &mut calls)
        .await
        .unwrap();
    let decision = &calls[0].permission_decision;
    assert_eq!(decision.action, PermissionAction::Deny);
    assert!(decision
        .reason
        .as_deref()
        .unwrap()
        .contains("lab.code.exec"));
}

#[tokio::test]
async fn failed_assignment_resamples_history_and_attachment_pins_on_reclaim() {
    let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
        return;
    };
    let pool = PgPool::connect(&url).await.unwrap();
    let (agent, directive, session) = seed_drivable_session(&pool, &test_credential_cipher()).await;
    let actor = session_facts(&pool, agent).await.unwrap().unwrap();
    let claim = test_transcript_claim(&pool, agent).await;
    assert!(queue::claim_directive(&pool, &claim, directive)
        .await
        .unwrap());
    let load = || read_resolved_agent_step(&pool, session, agent, actor.model_route_id);
    let access = test_model_access(&pool, &actor).await;
    let mut first = load().await.unwrap();
    first.attachments.push(SessionAttachmentRoute {
        attachment_id: Uuid::new_v4(),
        workspace_id: Uuid::new_v4(),
        selection_version: 1,
        authoring_context_id: Uuid::new_v4(),
        repo_id: "repo".into(),
        branch_name: "old".into(),
        published_head_sha: None,
        materialization_binding_id: None,
        compute_endpoint_id: None,
        connection_generation: None,
        target_kind: None,
        worktree_path: None,
    });
    let proposed = json!({"attachments":[{"branch_name":"old"}]});
    let receipt = session_context::prepare(
        &pool,
        &claim,
        directive,
        &mut first,
        proposed.as_object().unwrap(),
    )
    .await
    .unwrap();
    let gateway = RuntimeWorkerGateway::new(None, std::time::Duration::from_secs(30));
    let (worker, mut frames) = gateway.test_connect_worker("receipt").await;
    let dispatch = |inputs| ModelTurnDispatch {
        transcript_id: agent,
        directive_id: directive,
        stream_occurrence_id: Uuid::new_v4(),
        model_access: &access,
        thinking: None,
        directive_kind: "user_message",
        context_inputs: inputs,
        sample_index: 1,
        context_limit_recovery_attempt: 0,
        provider_attempt: 1,
    };
    let first = dispatch(first.context_inputs);
    let id = model_turn_task_id(agent, directive, 1, 0, 1);
    let occupied = gateway
        .assign_model_turn(&worker, id, model_turn_spec(&first).unwrap())
        .await
        .unwrap();
    let occupied_frame = recv_assignment(&mut frames).await;
    assert!(matches!(
        dispatch_model_turn(&gateway, first, &pool, &claim, receipt).await,
        Err(ModelTurnDispatchError::Assignment(
            crate::runtime::AssignmentError::DuplicateTask(_)
        ))
    ));
    gateway
        .test_feed(
            &worker,
            model_completed(&occupied_frame.task_id, text_turn()),
        )
        .await;
    let _ = occupied.outcome().await;
    queue::complete_directive(&pool, &claim, directive, "pending")
        .await
        .unwrap();
    assert!(runtime_claims::release_transcript_claim(&pool, &claim)
        .await
        .unwrap());
    queue::append_system_notice(&pool, agent, None, "arrived while pending")
        .await
        .unwrap();

    let claim = test_transcript_claim(&pool, agent).await;
    assert!(queue::claim_directive(&pool, &claim, directive)
        .await
        .unwrap());
    let mut fresh = load().await.unwrap();
    assert!(fresh
        .context_inputs
        .transcript_items
        .iter()
        .all(|i| i.kind != "session_context"));
    let current = json!({"attachments":[]});
    let receipt = session_context::prepare(
        &pool,
        &claim,
        directive,
        &mut fresh,
        current.as_object().unwrap(),
    )
    .await
    .unwrap();
    assert!(receipt.is_some());
    assert!(fresh.attachments.is_empty());
    let assigned = dispatch_model_turn(
        &gateway,
        dispatch(fresh.context_inputs.clone()),
        &pool,
        &claim,
        receipt,
    )
    .await
    .unwrap();
    let sent = recv_assignment(&mut frames).await;
    let Some(worker_pb::assign_task::Spec::ModelTurn(spec)) = sent.spec else {
        panic!("model turn")
    };
    let items = spec.context_inputs.unwrap().transcript_items;
    assert!(items
        .iter()
        .filter(|i| i.kind == "system_notice")
        .any(|i| json_object_to_value(i.payload.as_ref().unwrap())
            .unwrap()
            .to_string()
            .contains("arrived while pending")));
    assert_eq!(
        json_object_to_value(
            items
                .last()
                .unwrap()
                .session_context_change
                .as_ref()
                .unwrap()
                .initial
                .as_ref()
                .unwrap()
        )
        .unwrap(),
        current
    );
    let mut replay = load().await.unwrap();
    assert!(session_context::prepare(
        &pool,
        &claim,
        directive,
        &mut replay,
        proposed.as_object().unwrap()
    )
    .await
    .unwrap()
    .is_none());
    assert_eq!(replay.context_inputs, fresh.context_inputs);
    gateway
        .test_feed(&worker, model_completed(&sent.task_id, text_turn()))
        .await;
    let _ = assigned.outcome().await;
}

#[tokio::test]
async fn prepared_samples_replay_after_reclaim_and_compact_at_the_selected_cutoff() {
    let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
        return;
    };
    let pool = PgPool::connect(&url).await.unwrap();
    let (agent, directive) = seed_tool_turn(&pool).await;
    let actor = session_facts(&pool, agent).await.unwrap().unwrap();
    let session = actor.session_id;
    let route = actor.model_route_id;
    let claim = test_transcript_claim(&pool, agent).await;
    let load = || read_resolved_agent_step(&pool, session, agent, route);
    let before = json!({"attachments":[{"attachment_id":"A"}],"process/old":{"state":"running"}});
    let after = json!({"attachments":[], "process/P":"active"});
    let mut first = load().await.unwrap();
    record_sample(
        &pool,
        &claim,
        directive,
        &mut first,
        before.as_object().unwrap(),
    )
    .await
    .unwrap();
    let first_item = first.context_inputs.transcript_items.last().unwrap();
    assert_eq!(first_item.kind, "session_context");
    assert_eq!(
        json_object_to_value(
            first_item
                .session_context_change
                .as_ref()
                .unwrap()
                .initial
                .as_ref()
                .unwrap()
        )
        .unwrap(),
        before
    );
    let cutoff = i32::try_from(first_item.seq).unwrap();

    assert!(runtime_claims::release_transcript_claim(&pool, &claim)
        .await
        .unwrap());
    let claim = test_transcript_claim(&pool, agent).await;
    let mut restarted = load().await.unwrap();
    restarted.approval_mode = "skip".into();
    record_sample(
        &pool,
        &claim,
        directive,
        &mut restarted,
        after.as_object().unwrap(),
    )
    .await
    .unwrap();
    assert_eq!(restarted.context_inputs, first.context_inputs);
    assert_eq!(restarted.approval_mode, first.approval_mode);

    let peer = session_lifecycle::create_public_agent(
        &pool,
        authorization(),
        session_lifecycle::CreatePublicAgent {
            principal: SessionApiPrincipal::Human {
                user_id: actor.user_id,
            },
            session_id: session,
            model_route_id: Some(route),
            thinking: None,
            approval_mode: Some(athena_core_control::AgentApprovalMode::Ask),
            requested_authority: None,
            memory_namespaces: None,
            title: None,
            controller_visible: false,
            idempotency_key: Uuid::new_v4().to_string(),
            request_digest: "a".repeat(64),
        },
    )
    .await
    .unwrap()
    .transcript;
    let peer_inputs = turns::turn_context_inputs(&pool, session, peer.id)
        .await
        .unwrap();
    assert!(peer_inputs
        .transcript_items
        .iter()
        .all(|i| i.kind != "session_context"));

    seed_running_tool_call(
        &pool,
        &claim,
        &actor,
        directive,
        "clock",
        "current_time",
        json!({}),
    )
    .await;
    let mut next = load().await.unwrap();
    record_sample(
        &pool,
        &claim,
        directive,
        &mut next,
        after.as_object().unwrap(),
    )
    .await
    .unwrap();
    let last = next.context_inputs.transcript_items.last().unwrap();
    assert_eq!(
        json_object_to_value(
            last.session_context_change
                .as_ref()
                .unwrap()
                .updated
                .as_ref()
                .unwrap()
        )
        .unwrap(),
        after
    );
    assert_eq!(
        last.session_context_change.as_ref().unwrap().removed,
        ["process/old"]
    );
    let empty = json!([]);
    assert!(turns::persist_compaction_checkpoint(
        &pool,
        &claim,
        turns::PersistCompactionCheckpoint {
            session_id: session,
            transcript_id: agent,
            model_route_id: route,
            directive_id: None,
            summary_text: "Earlier conversation",
            loaded_skills: &empty,
            active_tools: &empty,
            covers_through_seq: cutoff,
            source_message_count: 1,
            tail_message_count: 2,
            preserved_recent_message_count: 0,
            strategy: "test",
            usage: None,
        }
    )
    .await
    .unwrap());
    let mut compacted = load().await.unwrap();
    assert_eq!(
        json_object_to_value(compacted.context_inputs.latest_summary.as_ref().unwrap()).unwrap()
            ["session_context"],
        before
    );
    let retained = compacted.context_inputs.transcript_items.clone();
    assert_eq!(
        retained
            .iter()
            .filter(|i| i.kind == "session_context")
            .count(),
        1
    );
    record_sample(
        &pool,
        &claim,
        directive,
        &mut compacted,
        after.as_object().unwrap(),
    )
    .await
    .unwrap();
    assert_eq!(compacted.context_inputs.transcript_items, retained);
    let mut restarted = load().await.unwrap();
    record_sample(
        &pool,
        &claim,
        directive,
        &mut restarted,
        before.as_object().unwrap(),
    )
    .await
    .unwrap();
    assert_eq!(restarted.context_inputs, compacted.context_inputs);
}
