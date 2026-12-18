use athena_proto::{execution::v1 as execution_pb, session::v1 as pb};
use chrono::{TimeZone, Utc};
use uuid::Uuid;

use super::{projection, wire};
use crate::session_api::{
    AgentApprovalFileChange, AgentApprovalMode, AgentApprovalRequest, AgentApprovalRequestKind,
    AgentInterruptReceipt, AgentItem, AgentItemContent, AgentItemPageAnchor, AgentLifecycleReceipt,
    AgentMessageReceipt, AgentModelSelection, AgentModelSelector, AgentQuestion,
    AgentQuestionOption, AgentQuestionRequest, AgentQuestionResponse, AgentRequestResponse,
    AgentResource, AgentSubmissionOrigin, AgentTurn, AgentTurnStatus, AgentUserMessage,
    AnswerValue, ListAgentItemsPage, RepoResource, SessionRepoAuthoring, SessionRepoAuthoringState,
    SessionRepoResource, SessionResource, TurnPendingRequest,
};

mod mounted;

#[test]
fn create_session_decodes_presence_and_order_without_transport_aliases() {
    let lab_id = Uuid::new_v4();
    let command = wire::create_session(pb::CreateSessionRequest {
        lab_id: Some(lab_id.to_string()),
        title: Some("Candidate search".to_string()),
        repos: vec![
            pb::RequestedRepoSelection {
                canonical_ref: "https://github.com/acme/training.git".to_string(),
                branch_name: "candidate".to_string(),
            },
            pb::RequestedRepoSelection {
                canonical_ref: "https://github.com/acme/training.git".to_string(),
                branch_name: "main".to_string(),
            },
        ],
        idempotency_key: "search:42".to_string(),
        authoring_pool: Some(execution_pb::ComputePoolRef {
            scope: execution_pb::ComputePoolScope::Personal as i32,
            name: "default".to_string(),
        }),
    })
    .expect("decode");

    assert_eq!(command.requested_lab_id, Some(lab_id));
    assert_eq!(command.title.as_deref(), Some("Candidate search"));
    assert_eq!(command.repos.len(), 2);
    assert_eq!(
        command.authoring_pool,
        Some(("personal".to_string(), "default".to_string()))
    );
    assert_eq!(command.repos[0].branch_name, "candidate");
    assert_eq!(command.repos[1].branch_name, "main");
    assert!(!command.visible);
    assert_eq!(command.idempotency_key, "search:42");
}

#[test]
fn session_pool_mutation_decodes_exact_ref_and_any_visible() {
    let session_id = Uuid::new_v4();
    let exact = wire::set_session_authoring_pool(pb::SetSessionAuthoringPoolRequest {
        session_id: session_id.to_string(),
        authoring_pool: Some(execution_pb::ComputePoolRef {
            scope: execution_pb::ComputePoolScope::Lab as i32,
            name: "gpu".to_string(),
        }),
        expected_version: 4,
        idempotency_key: "pool:4".to_string(),
    })
    .expect("exact pool");
    assert_eq!(exact.session_id, session_id);
    assert_eq!(
        exact.authoring_pool,
        Some(("lab".to_string(), "gpu".to_string()))
    );
    assert_eq!(exact.expected_version, 4);

    let automatic = wire::set_session_authoring_pool(pb::SetSessionAuthoringPoolRequest {
        session_id: session_id.to_string(),
        authoring_pool: None,
        expected_version: 5,
        idempotency_key: "pool:5".to_string(),
    })
    .expect("any visible pool");
    assert_eq!(automatic.authoring_pool, None);
}

#[test]
fn create_agent_preserves_default_exact_selector_and_approval_presence() {
    let session_id = Uuid::new_v4();
    let model_route_id = Uuid::new_v4();
    let default = wire::create_agent(pb::CreateAgentRequest {
        thinking: None,
        session_id: session_id.to_string(),
        idempotency_key: "agent:default".to_string(),
        approval_mode: None,
        model_route_id: None,
        model_selector: None,
        authority: None,
        memory_namespaces: None,
        title: None,
    })
    .expect("default");
    assert_eq!(default.model_selection, None);
    assert_eq!(default.approval_mode, None);
    assert_eq!(default.authority, None);
    assert!(!default.controller_visible);

    let explicit = wire::create_agent(pb::CreateAgentRequest {
        thinking: None,
        session_id: session_id.to_string(),
        idempotency_key: "agent:explicit".to_string(),
        approval_mode: Some(athena_proto::common::v1::AgentApprovalMode::Skip as i32),
        model_route_id: Some(model_route_id.to_string()),
        model_selector: None,
        authority: None,
        memory_namespaces: None,
        title: None,
    })
    .expect("explicit");
    assert_eq!(
        explicit.model_selection,
        Some(AgentModelSelection::ExactRoute(model_route_id))
    );
    assert_eq!(explicit.approval_mode, Some(AgentApprovalMode::Skip));

    let selector = wire::create_agent(pb::CreateAgentRequest {
        thinking: None,
        session_id: session_id.to_string(),
        idempotency_key: "agent:selector".to_string(),
        approval_mode: None,
        model_route_id: None,
        model_selector: Some(pb::AgentModelSelector {
            model_key: "claude-opus-5".to_string(),
            connection_name: Some("Acme inference".to_string()),
        }),
        authority: None,
        memory_namespaces: None,
        title: None,
    })
    .expect("selector");
    assert_eq!(
        selector.model_selection,
        Some(AgentModelSelection::Selector(AgentModelSelector {
            model_key: "claude-opus-5".to_string(),
            connection_name: Some("Acme inference".to_string()),
        }))
    );

    let edits = wire::create_agent(pb::CreateAgentRequest {
        thinking: None,
        session_id: session_id.to_string(),
        idempotency_key: "agent:edits".to_string(),
        approval_mode: Some(athena_proto::common::v1::AgentApprovalMode::Edits as i32),
        model_route_id: None,
        model_selector: None,
        authority: None,
        memory_namespaces: None,
        title: None,
    })
    .expect("edits");
    assert_eq!(edits.approval_mode, Some(AgentApprovalMode::Edits));

    let error = wire::create_agent(pb::CreateAgentRequest {
        thinking: None,
        session_id: session_id.to_string(),
        idempotency_key: "agent:invalid".to_string(),
        approval_mode: Some(athena_proto::common::v1::AgentApprovalMode::Unspecified as i32),
        model_route_id: None,
        model_selector: None,
        authority: None,
        memory_namespaces: None,
        title: None,
    })
    .expect_err("unspecified approval mode must fail closed");
    assert_eq!(
        error.failure.message,
        "approval_mode must select ask, edits, or skip"
    );
}

#[test]
fn list_agent_items_wire_preserves_optional_turn_and_opaque_page_token() {
    let agent_id = Uuid::new_v4();
    let turn_id = Uuid::new_v4();
    let command = wire::list_agent_items(pb::ListAgentItemsRequest {
        agent_id: agent_id.to_string(),
        turn_id: Some(turn_id.to_string()),
        page: Some(athena_proto::common::v1::PageRequest {
            page_size: 17,
            page_token: Some("opaque-signed-token".to_string()),
        }),
        page_anchor: pb::AgentItemPageAnchor::Latest as i32,
    })
    .expect("decode");

    assert_eq!(command.agent_id, agent_id);
    assert_eq!(command.turn_id, Some(turn_id));
    assert_eq!(command.page_size, 17);
    assert_eq!(command.page_token, "opaque-signed-token");
    assert_eq!(command.page_anchor, AgentItemPageAnchor::Latest);

    let whole_agent = wire::list_agent_items(pb::ListAgentItemsRequest {
        agent_id: agent_id.to_string(),
        turn_id: None,
        page: None,
        page_anchor: pb::AgentItemPageAnchor::Unspecified as i32,
    })
    .expect("whole Agent");
    assert_eq!(whole_agent.turn_id, None);
    assert_eq!(whole_agent.page_size, 0);
    assert!(whole_agent.page_token.is_empty());
    assert_eq!(whole_agent.page_anchor, AgentItemPageAnchor::Beginning);
}

#[test]
fn agent_mutation_wire_preserves_exact_content_and_explicit_choices() {
    let agent_id = Uuid::new_v4();
    let model_route_id = Uuid::new_v4();
    let message = wire::send_message(pb::SendMessageRequest {
        agent_id: agent_id.to_string(),
        text: "  preserve meaningful whitespace\n".to_string(),
        idempotency_key: "message:1".to_string(),
        attachments: vec![pb::MessageAttachmentInput {
            attachment: Some(pb::message_attachment_input::Attachment::Artifact(
                pb::MessageArtifactInput {
                    artifact_id: "00000000-0000-4000-8000-000000000001".into(),
                },
            )),
        }],
    })
    .expect("message");
    assert_eq!(message.text, "  preserve meaningful whitespace\n");
    assert_eq!(
        message.attachments,
        vec![serde_json::json!({
            "type": "artifact",
            "artifactId": "00000000-0000-4000-8000-000000000001"
        })]
    );

    let model = wire::set_agent_model(pb::SetAgentModelRequest {
        thinking: None,
        agent_id: agent_id.to_string(),
        idempotency_key: "model:1".to_string(),
        model_route_id: model_route_id.to_string(),
        model_selector: None,
    })
    .expect("model");
    assert_eq!(
        model.model_selection,
        Some(AgentModelSelection::ExactRoute(model_route_id))
    );

    let selected_model = wire::set_agent_model(pb::SetAgentModelRequest {
        thinking: None,
        agent_id: agent_id.to_string(),
        idempotency_key: "model:selector".to_string(),
        model_route_id: String::new(),
        model_selector: Some(pb::AgentModelSelector {
            model_key: "gpt-5.6-sol".to_string(),
            connection_name: None,
        }),
    })
    .expect("selected model");
    assert_eq!(
        selected_model.model_selection,
        Some(AgentModelSelection::Selector(AgentModelSelector {
            model_key: "gpt-5.6-sol".to_string(),
            connection_name: None,
        }))
    );

    let approval = wire::set_agent_approval_mode(pb::SetAgentApprovalModeRequest {
        agent_id: agent_id.to_string(),
        approval_mode: athena_proto::common::v1::AgentApprovalMode::Ask as i32,
        idempotency_key: "approval:1".to_string(),
    })
    .expect("approval");
    assert_eq!(approval.approval_mode, AgentApprovalMode::Ask);

    let edits = wire::set_agent_approval_mode(pb::SetAgentApprovalModeRequest {
        agent_id: agent_id.to_string(),
        approval_mode: athena_proto::common::v1::AgentApprovalMode::Edits as i32,
        idempotency_key: "approval:edits".to_string(),
    })
    .expect("edits approval");
    assert_eq!(edits.approval_mode, AgentApprovalMode::Edits);

    let stop = wire::stop_agent(pb::StopAgentRequest {
        agent_id: agent_id.to_string(),
        reason: Some("operator requested".to_string()),
        idempotency_key: "stop:1".to_string(),
    })
    .expect("stop");
    assert_eq!(stop.agent_id, agent_id);
    assert_eq!(stop.reason.as_deref(), Some("operator requested"));

    let close = wire::close_agent(pb::CloseAgentRequest {
        agent_id: agent_id.to_string(),
        idempotency_key: "close:1".to_string(),
    })
    .expect("close");
    assert_eq!(close.agent_id, agent_id);

    let resume = wire::resume_agent(pb::ResumeAgentRequest {
        agent_id: agent_id.to_string(),
        idempotency_key: "resume:1".to_string(),
    })
    .expect("resume");
    assert_eq!(resume.agent_id, agent_id);
}

#[test]
fn stop_receipt_projection_exposes_only_public_acceptance() {
    let agent_id = Uuid::new_v4();
    let accepted_at = Utc
        .with_ymd_and_hms(2026, 7, 29, 20, 0, 0)
        .single()
        .expect("timestamp");
    let receipt = projection::stop_receipt(AgentInterruptReceipt {
        agent_id,
        directive_id: Some(Uuid::new_v4()),
        event_id: Some(Uuid::new_v4()),
        accepted_at,
        had_active_work: true,
        agent_status: "processing".to_string(),
    });
    assert_eq!(receipt.agent_id, agent_id.to_string());
    assert!(receipt.had_active_work);
    assert!(receipt.accepted_at.is_some());

    let lifecycle = projection::lifecycle_receipt(AgentLifecycleReceipt { agent_id });
    assert_eq!(lifecycle.agent_id, agent_id.to_string());
}

#[test]
fn message_receipt_projection_preserves_closed_human_and_action_origin() {
    let accepted_at = Utc
        .with_ymd_and_hms(2026, 7, 29, 20, 0, 0)
        .single()
        .expect("timestamp");
    let receipt_id = Uuid::new_v4();
    let agent_id = Uuid::new_v4();
    let principal_user_id = Uuid::new_v4();

    let human = projection::message_receipt(AgentMessageReceipt {
        id: receipt_id,
        agent_id,
        accepted_at,
        origin: AgentSubmissionOrigin::Human { principal_user_id },
    });
    let human_origin = human.origin.expect("human origin");
    assert_eq!(
        human_origin.principal_user_id,
        principal_user_id.to_string()
    );
    assert!(matches!(
        human_origin.source,
        Some(pb::agent_submission_origin::Source::Human(_))
    ));

    let run_id = Uuid::new_v4();
    let execution_attempt_id = Uuid::new_v4();
    let action = projection::message_receipt(AgentMessageReceipt {
        id: receipt_id,
        agent_id,
        accepted_at,
        origin: AgentSubmissionOrigin::Action {
            principal_user_id,
            run_id,
            node_id: "train".to_string(),
            execution_attempt_id,
        },
    });
    let action_origin = action.origin.expect("action origin");
    let Some(pb::agent_submission_origin::Source::Action(action)) = action_origin.source else {
        panic!("action origin");
    };
    assert_eq!(action.run_id, run_id.to_string());
    assert_eq!(action.node_id, "train");
    assert_eq!(
        action.execution_attempt_id,
        execution_attempt_id.to_string()
    );
}

#[test]
fn response_answers_preserve_single_multiple_and_reject_duplicate_ids() {
    let agent_id = Uuid::new_v4();
    let request = || pb::RespondToAgentRequestRequest {
        agent_id: agent_id.to_string(),
        request_id: "request-1".to_string(),
        response: Some(pb::respond_to_agent_request_request::Response::Answers(
            pb::AnswerAgentQuestions {
                answers: vec![
                    pb::AgentQuestionAnswer {
                        question_id: "q1".to_string(),
                        answer: Some(pb::agent_question_answer::Answer::Single("one".to_string())),
                    },
                    pb::AgentQuestionAnswer {
                        question_id: "q2".to_string(),
                        answer: Some(pb::agent_question_answer::Answer::Multiple(
                            pb::AgentQuestionAnswerList {
                                values: vec!["two".to_string(), "three".to_string()],
                            },
                        )),
                    },
                ],
            },
        )),
        idempotency_key: "answer:1".to_string(),
    };
    let decoded = wire::respond_to_agent_request(request()).expect("decode");
    let AgentRequestResponse::Answers(answers) = decoded.response else {
        panic!("answers");
    };
    assert_eq!(
        answers.get("q1"),
        Some(&AnswerValue::Single("one".to_string()))
    );
    assert_eq!(
        answers.get("q2"),
        Some(&AnswerValue::Multiple(vec![
            "two".to_string(),
            "three".to_string()
        ]))
    );

    let mut duplicate = request();
    let Some(pb::respond_to_agent_request_request::Response::Answers(answers)) =
        duplicate.response.as_mut()
    else {
        panic!("answers");
    };
    answers.answers[1].question_id = "q1".to_string();
    assert!(wire::respond_to_agent_request(duplicate).is_err());
}

#[test]
fn session_projection_preserves_attachment_identity_and_optional_false() {
    let session_id = Uuid::new_v4();
    let attachment_id = Uuid::new_v4();
    let projected = projection::session(SessionResource {
        settings: Default::default(),
        id: session_id,
        title: "Candidate search".to_string(),
        repos: vec![SessionRepoResource {
            id: attachment_id,
            position: 0,
            repo: RepoResource {
                canonical_ref: "https://github.com/acme/training.git".to_string(),
                name: "training".to_string(),
            },
            branch_name: "candidate".to_string(),
            seed_branch_name: Some("main".to_string()),
            selection_version: 7,
            authoring: SessionRepoAuthoring {
                state: SessionRepoAuthoringState::Available,
                head_sha: Some("a".repeat(40)),
                dirty: Some(false),
                preparation_failure: None,
            },
        }],
    });

    assert_eq!(projected.id, session_id.to_string());
    assert_eq!(projected.repos[0].id, attachment_id.to_string());
    assert_eq!(projected.repos[0].selection_version, 7);
    assert_eq!(
        projected.repos[0]
            .repo
            .as_ref()
            .expect("repo")
            .canonical_ref,
        "https://github.com/acme/training.git"
    );
    assert_eq!(
        projected.repos[0]
            .authoring
            .as_ref()
            .expect("authoring")
            .dirty,
        Some(false)
    );
}

#[test]
fn turn_projection_uses_canonical_value_and_microsecond_timestamp_helpers() {
    let large_integer =
        serde_json::from_str::<serde_json::Value>("1234567890123456789012345678901234567890")
            .expect("exact integer");
    let receipt_id = Uuid::new_v4();
    let agent_id = Uuid::new_v4();
    let turn_id = Uuid::new_v4();
    let projected = projection::turn(AgentTurn {
        final_text: None,
        receipt_id,
        agent_id,
        turn_id: Some(turn_id),
        status: AgentTurnStatus::WaitingForApproval,
        pending_request: Some(TurnPendingRequest::Approval(AgentApprovalRequest {
            request_id: "permission-1".to_string(),
            kind: AgentApprovalRequestKind::Tool,
            summary: "Run tool".to_string(),
            reason: Some("needed".to_string()),
            tool_name: Some("evaluate".to_string()),
            parameters: Some(serde_json::json!({"integer": large_integer})),
            command: Vec::new(),
            cwd: None,
            file_changes: vec![AgentApprovalFileChange {
                path: "workflow.py".to_string(),
                kind: "update".to_string(),
            }],
            ordinal: 1,
            total: 1,
        })),
    })
    .expect("project");

    let Some(pb::agent_turn::PendingRequest::Approval(approval)) = projected.pending_request else {
        panic!("approval");
    };
    let parameters = approval.parameters.expect("parameters");
    let Some(athena_proto::value::v1::value::Kind::ObjectValue(parameters)) = parameters.kind
    else {
        panic!("object");
    };
    let integer = parameters
        .fields
        .into_iter()
        .find(|field| field.name == "integer")
        .and_then(|field| field.value)
        .and_then(|value| value.kind)
        .expect("integer");
    assert_eq!(
        integer,
        athena_proto::value::v1::value::Kind::IntegerDecimal(
            "1234567890123456789012345678901234567890".to_string()
        )
    );

    let closed_at = Utc
        .timestamp_opt(1_700_000_100, 987_654_321)
        .single()
        .expect("closed timestamp");
    let agent = projection::agent(AgentResource {
        activity: None,
        active_tools: vec![],
        parent_agent_id: None,
        status: "idle".into(),
        thinking: None,
        id: agent_id,
        session_id: Uuid::new_v4(),
        model_route_id: Uuid::new_v4(),
        approval_mode: AgentApprovalMode::Ask,
        effective_approval_mode: AgentApprovalMode::Ask,
        authority: athena_core_control::AgentAuthority::Owner,
        memory_namespaces: None,
        created_at: Utc
            .timestamp_opt(1_700_000_000, 123_456_789)
            .single()
            .expect("timestamp"),
        closed_at: Some(closed_at),
    });
    let timestamp = agent.created_at.expect("timestamp");
    assert_eq!(timestamp.nanos, 123_456_000);
    assert_eq!(
        agent.closed_at.expect("closed timestamp").nanos,
        987_654_000
    );
}

#[test]
fn question_projection_remains_typed() {
    let projected = projection::turn(AgentTurn {
        final_text: None,
        receipt_id: Uuid::new_v4(),
        agent_id: Uuid::new_v4(),
        turn_id: None,
        status: AgentTurnStatus::WaitingForInput,
        pending_request: Some(TurnPendingRequest::Question(AgentQuestionRequest {
            request_id: "question-1".to_string(),
            questions: vec![AgentQuestion {
                question_id: "q1".to_string(),
                question: "Choose".to_string(),
                header: "Choice".to_string(),
                options: vec![AgentQuestionOption {
                    label: "A".to_string(),
                    description: "First".to_string(),
                }],
                multi_select: false,
                allow_other: true,
                secret: false,
            }],
            ordinal: 1,
            total: 1,
        })),
    })
    .expect("project");

    let Some(pb::agent_turn::PendingRequest::Question(question)) = projected.pending_request else {
        panic!("question");
    };
    assert_eq!(question.questions[0].question_id, "q1");
    assert!(question.questions[0].allow_other);
}

#[test]
fn agent_item_projection_preserves_exact_values_receipt_and_redaction() {
    let call_id = Uuid::new_v4();
    let agent_id = Uuid::new_v4();
    let receipt_id = Uuid::new_v4();
    let turn_id = Uuid::new_v4();
    let created_at = Utc
        .timestamp_opt(1_700_000_000, 123_456_789)
        .single()
        .expect("timestamp");
    let exact_attachment = serde_json::json!({
        "type": "artifact", "artifactId": Uuid::new_v4(), "artifactName": "large.bin",
        "sizeBytes": 1_u64 << 60
    });
    let sender = crate::session_api::application::AgentSender {
        display_name: Some("Researcher".into()),
        agent_id: Uuid::new_v4(),
        session_id: Uuid::new_v4(),
    };
    let projected = projection::agent_item_page(ListAgentItemsPage {
        items: vec![
            AgentItem {
                id: Uuid::new_v4(),
                agent_id,
                sequence: 7,
                turn_id: Some(turn_id),
                created_at,
                content: AgentItemContent::UserMessage(AgentUserMessage {
                    sender: Some(sender.clone()),
                    text: "evaluate".to_string(),
                    attachments: vec![exact_attachment],
                    receipt_id,
                    idempotency_key: "message:exact-projection".to_string(),
                }),
            },
            AgentItem {
                id: Uuid::new_v4(),
                agent_id,
                sequence: 8,
                turn_id: Some(turn_id),
                created_at,
                content: AgentItemContent::InputResponse(
                    crate::session_api::application::AgentInputInteraction {
                        request_state: Some("resolved".into()),
                        call_id: Some(call_id),
                        interaction: AgentQuestionResponse {
                            request_id: "question-1".to_string(),
                            answers: vec![(
                                "public".to_string(),
                                AnswerValue::Single("answer".to_string()),
                            )],
                            redacted_question_ids: vec!["secret".to_string()],
                            public_text: "Public: answer\nSecret: [redacted]".to_string(),
                        },
                    },
                ),
            },
        ],
        next_page_token: "opaque-next".to_string(),
        stream_cursor: Some("ssc1.opaque.signature".to_string()),
    })
    .expect("project");

    assert_eq!(
        projected
            .page
            .as_ref()
            .and_then(|page| page.next_page_token.as_deref()),
        Some("opaque-next")
    );
    assert_eq!(
        projected.stream_cursor.as_deref(),
        Some("ssc1.opaque.signature")
    );
    let Some(pb::agent_item::Content::UserMessage(message)) = projected.items[0].content.as_ref()
    else {
        panic!("user message");
    };
    assert_eq!(message.receipt_id, receipt_id.to_string());
    assert_eq!(message.idempotency_key, "message:exact-projection");
    let projected_sender = message.sender.as_ref().unwrap();
    assert_eq!(projected_sender.agent_id, sender.agent_id.to_string());
    assert_eq!(projected_sender.session_id, sender.session_id.to_string());
    let Some(pb::message_attachment::Attachment::Artifact(attachment)) =
        &message.attachments[0].attachment
    else {
        panic!("artifact attachment")
    };
    assert_eq!(attachment.size_bytes, Some(1_u64 << 60));
    assert_eq!(
        projected.items[0]
            .created_at
            .as_ref()
            .expect("timestamp")
            .nanos,
        123_456_000
    );
    let Some(pb::agent_item::Content::Input(input)) = projected.items[1].content.as_ref() else {
        panic!("input response");
    };
    assert_eq!(input.call_id, Some(call_id.to_string()));
    let Some(pb::agent_input_interaction::Interaction::Response(response)) =
        input.interaction.as_ref()
    else {
        panic!("input response");
    };
    assert_eq!(response.answers.len(), 1);
    assert_eq!(response.answers[0].question_id, "public");
    assert_eq!(response.public_text, "Public: answer\nSecret: [redacted]");
    assert_eq!(response.redacted_question_ids, vec!["secret"]);
}

#[test]
fn reconciliation_decodes_modes_and_requires_an_exact_selection() {
    let request = pb::ReconcileSessionRepoRequest {
        session_id: Uuid::new_v4().to_string(),
        attachment_id: Uuid::new_v4().to_string(),
        expected_selection_version: 7,
        mode: pb::SessionRepoReconcileMode::FfOnly as i32,
        expected_remote_head_sha: Some("a".repeat(40)),
    };
    for (mode, expected) in [
        (pb::SessionRepoReconcileMode::FfOnly, "ff_only"),
        (pb::SessionRepoReconcileMode::Merge, "merge"),
        (pb::SessionRepoReconcileMode::Rebase, "rebase"),
    ] {
        let command = wire::reconcile_session_repo(pb::ReconcileSessionRepoRequest {
            mode: mode as i32,
            ..request.clone()
        })
        .expect("valid mode");
        assert_eq!(command.mode.as_str(), expected);
        assert_eq!(command.expected_selection_version, 7);
        assert_eq!(
            command.expected_remote_head_sha,
            request.expected_remote_head_sha
        );
    }
    for mode in [0, 999] {
        assert!(
            wire::reconcile_session_repo(pb::ReconcileSessionRepoRequest {
                mode,
                ..request.clone()
            })
            .is_err()
        );
    }
    for expected_selection_version in [0, i32::MAX as u64 + 1] {
        assert!(
            wire::reconcile_session_repo(pb::ReconcileSessionRepoRequest {
                expected_selection_version,
                ..request.clone()
            })
            .is_err()
        );
    }
}

#[test]
fn prepare_repo_rejects_missing_or_out_of_range_selection_version() {
    for version in [0, i32::MAX as u64 + 1, u64::MAX] {
        let error = wire::prepare_session_repo(pb::PrepareSessionRepoRequest {
            session_id: uuid::Uuid::new_v4().to_string(),
            attachment_id: uuid::Uuid::new_v4().to_string(),
            expected_selection_version: version,
        })
        .unwrap_err();
        assert_eq!(error.failure.code, "invalid_selection_version");
    }
}
