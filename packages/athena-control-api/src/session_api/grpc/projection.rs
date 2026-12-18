//! Canonical Session application resource projections into Protobuf messages.

use athena_proto::{common::v1 as common_pb, session::v1 as pb};

use crate::run_api::{
    encode_agent_approval_mode, encode_json_value, proto_timestamp, ApplicationError,
};

use super::super::{
    AgentApprovalRequest, AgentApprovalRequestKind, AgentItem, AgentItemContent,
    AgentMessageReceipt, AgentQuestion, AgentQuestionRequest, AgentRequestResponseReceipt,
    AgentResource, AgentSubmissionOrigin, AgentTurn, AgentTurnStatus, AnswerValue,
    ListAgentItemsPage, ListAgentsPage, RepoResource, SessionOrigin, SessionRepoAuthoring,
    SessionRepoAuthoringState, SessionRepoResource, SessionResource, TurnPendingRequest,
};

pub(super) fn repo(resource: RepoResource) -> pb::Repo {
    pb::Repo {
        canonical_ref: resource.canonical_ref,
        name: resource.name,
    }
}

pub(super) fn repo_retirement(
    status: super::super::repo_retirement::RepoRetirementStatus,
) -> pb::RepoBranchRetirement {
    pb::RepoBranchRetirement {
        operation_id: status.operation_id.to_string(),
        cleanup: Some(pb::RepoBranchRetirementCleanup {
            pending: status.cleanup.pending,
            completed: status.cleanup.completed,
            retained_repository_roots: status.cleanup.retained_repository_roots,
        }),
    }
}

pub(super) fn session(resource: SessionResource) -> pb::Session {
    pb::Session {
        id: resource.id.to_string(),
        title: resource.title,
        repos: resource.repos.into_iter().map(session_repo).collect(),
        authoring_compute_pool_id: resource
            .settings
            .authoring_compute_pool_id
            .map(|id| id.to_string()),
        authoring_pool_version: resource.settings.authoring_pool_version,
    }
}

pub(super) fn origin(resource: SessionOrigin) -> pb::SessionOrigin {
    pb::SessionOrigin {
        session: Some(session(resource.session)),
        agent: Some(agent(resource.agent)),
    }
}

pub(super) fn agent(resource: AgentResource) -> pb::Agent {
    pb::Agent {
        parent_agent_id: resource.parent_agent_id.map(|id| id.to_string()),
        status: resource.status,
        activity: resource.activity,
        active_tools: resource.active_tools,
        id: resource.id.to_string(),
        session_id: resource.session_id.to_string(),
        approval_mode: encode_agent_approval_mode(resource.approval_mode),
        effective_approval_mode: encode_agent_approval_mode(resource.effective_approval_mode),
        created_at: Some(proto_timestamp(resource.created_at)),
        model_route_id: resource.model_route_id.to_string(),
        thinking: resource.thinking.map(crate::inference_thinking::to_wire),
        closed_at: resource.closed_at.map(proto_timestamp),
        authority: Some(agent_authority(resource.authority)),
        memory_namespaces: resource
            .memory_namespaces
            .map(|names| athena_proto::common::v1::MemoryNamespaces { names }),
    }
}

fn agent_authority(authority: athena_core_control::AgentAuthority) -> common_pb::AgentAuthority {
    use common_pb::agent_authority::Authority;
    let authority = match authority {
        athena_core_control::AgentAuthority::Owner => {
            Authority::Owner(common_pb::AgentOwnerAuthority {})
        }
        athena_core_control::AgentAuthority::LabRole { role } => match role {
            athena_core_control::LabRoleRef::BuiltIn { role } => {
                Authority::BuiltInRole(match role {
                    athena_core_control::LabRole::Admin => common_pb::BuiltInLabRole::Admin as i32,
                    athena_core_control::LabRole::Editor => {
                        common_pb::BuiltInLabRole::Editor as i32
                    }
                    athena_core_control::LabRole::Viewer => {
                        common_pb::BuiltInLabRole::Viewer as i32
                    }
                })
            }
            athena_core_control::LabRoleRef::Custom { role_id } => {
                Authority::CustomRoleId(role_id.to_string())
            }
        },
    };
    common_pb::AgentAuthority {
        authority: Some(authority),
    }
}

pub(super) fn stop_receipt(receipt: super::super::AgentInterruptReceipt) -> pb::AgentStopReceipt {
    pb::AgentStopReceipt {
        agent_id: receipt.agent_id.to_string(),
        accepted_at: Some(proto_timestamp(receipt.accepted_at)),
        had_active_work: receipt.had_active_work,
    }
}

pub(super) fn lifecycle_receipt(
    receipt: super::super::AgentLifecycleReceipt,
) -> pb::AgentLifecycleReceipt {
    pb::AgentLifecycleReceipt {
        agent_id: receipt.agent_id.to_string(),
    }
}

pub(super) fn agent_page(page: ListAgentsPage) -> pb::ListAgentsResponse {
    pb::ListAgentsResponse {
        agents: page.agents.into_iter().map(agent).collect(),
        page: Some(common_pb::PageResponse {
            next_page_token: (!page.next_page_token.is_empty()).then_some(page.next_page_token),
        }),
    }
}

pub(crate) fn agent_item_page(
    page: ListAgentItemsPage,
) -> Result<pb::ListAgentItemsResponse, ApplicationError> {
    Ok(pb::ListAgentItemsResponse {
        items: page
            .items
            .into_iter()
            .map(agent_item)
            .collect::<Result<Vec<_>, _>>()?,
        page: Some(common_pb::PageResponse {
            next_page_token: (!page.next_page_token.is_empty()).then_some(page.next_page_token),
        }),
        stream_cursor: page.stream_cursor,
    })
}

pub(crate) fn agent_item(item: AgentItem) -> Result<pb::AgentItem, ApplicationError> {
    use pb::agent_item::Content;

    let content = match item.content {
        AgentItemContent::UserMessage(message) => Content::UserMessage(pb::AgentUserMessage {
            sender: message.sender.map(|sender| pb::AgentMessageSender {
                display_name: sender.display_name,
                agent_id: sender.agent_id.to_string(),
                session_id: sender.session_id.to_string(),
            }),
            text: message.text,
            attachments: message
                .attachments
                .iter()
                .map(|value| {
                    athena_core_control_service::store::message_attachments::snapshot_from_native(
                        value,
                    )
                    .map_err(ApplicationError::known_internal)
                })
                .collect::<Result<Vec<_>, _>>()?,
            receipt_id: message.receipt_id.to_string(),
            idempotency_key: message.idempotency_key,
        }),
        AgentItemContent::AssistantMessage(message) => {
            Content::AssistantMessage(pb::AgentAssistantMessage {
                text: message.text,
                stream_id: message.stream_id,
            })
        }
        AgentItemContent::ToolCall(call) => Content::ToolCall(pb::AgentToolCall {
            call_id: call.call_id.to_string(),
            provider_call_id: call.provider_call_id,
            tool_name: call.tool_name,
            input: Some(encode_json_value(&call.input)?),
            state: call.state,
        }),
        AgentItemContent::ToolResult(result) => Content::ToolResult(pb::AgentToolResult {
            call_id: result.call_id.to_string(),
            provider_call_id: result.provider_call_id,
            tool_name: result.tool_name,
            content: result.content,
            is_error: result.is_error,
            output: Some(encode_json_value(&result.output)?),
            status: result.status,
            run_target_id: result.run_target_id.map(|id| id.to_string()),
        }),
        AgentItemContent::ApprovalRequest(approval) => {
            Content::Approval(pb::AgentApprovalInteraction {
                call_id: approval.call_id.to_string(),
                call_state: approval.call_state,
                interaction: Some(pb::agent_approval_interaction::Interaction::Request(
                    approval_request(approval.interaction)?,
                )),
            })
        }
        AgentItemContent::ApprovalResponse(approval) => {
            let response = approval.interaction;
            Content::Approval(pb::AgentApprovalInteraction {
                call_id: approval.call_id.to_string(),
                call_state: approval.call_state,
                interaction: Some(pb::agent_approval_interaction::Interaction::Response(
                    pb::AgentApprovalResponse {
                        request_id: response.request_id,
                        approved: response.approved,
                    },
                )),
            })
        }
        AgentItemContent::InputRequest(input) => Content::Input(pb::AgentInputInteraction {
            request_state: input.request_state,
            call_id: input.call_id.map(|id| id.to_string()),
            interaction: Some(pb::agent_input_interaction::Interaction::Request(
                question_request(input.interaction),
            )),
        }),
        AgentItemContent::InputResponse(input) => {
            let response = input.interaction;
            Content::Input(pb::AgentInputInteraction {
                request_state: input.request_state,
                call_id: input.call_id.map(|id| id.to_string()),
                interaction: Some(pb::agent_input_interaction::Interaction::Response(
                    pb::AgentQuestionResponse {
                        request_id: response.request_id,
                        answers: response
                            .answers
                            .into_iter()
                            .map(|(question_id, answer)| pb::AgentQuestionAnswer {
                                question_id,
                                answer: Some(match answer {
                                    AnswerValue::Single(value) => {
                                        pb::agent_question_answer::Answer::Single(value)
                                    }
                                    AnswerValue::Multiple(values) => {
                                        pb::agent_question_answer::Answer::Multiple(
                                            pb::AgentQuestionAnswerList { values },
                                        )
                                    }
                                }),
                            })
                            .collect(),
                        redacted_question_ids: response.redacted_question_ids,
                        public_text: response.public_text,
                    },
                )),
            })
        }
        AgentItemContent::SystemMessage(text) => {
            Content::SystemMessage(pb::AgentSystemMessage { text })
        }
        AgentItemContent::Interrupt(reason) => Content::Interrupt(pb::AgentInterrupt { reason }),
    };
    Ok(pb::AgentItem {
        id: item.id.to_string(),
        agent_id: item.agent_id.to_string(),
        sequence: item.sequence,
        turn_id: item.turn_id.map(|id| id.to_string()),
        created_at: Some(proto_timestamp(item.created_at)),
        content: Some(content),
    })
}

pub(super) fn message_receipt(receipt: AgentMessageReceipt) -> pb::AgentMessageReceipt {
    let (principal_user_id, source) = match receipt.origin {
        AgentSubmissionOrigin::Human { principal_user_id } => (
            principal_user_id,
            pb::agent_submission_origin::Source::Human(pb::HumanAgentSubmission {}),
        ),
        AgentSubmissionOrigin::ManagedAgent {
            principal_user_id,
            agent_id,
            session_id,
        } => (
            principal_user_id,
            pb::agent_submission_origin::Source::ManagedAgent(pb::ManagedAgentSubmission {
                agent_id: agent_id.to_string(),
                session_id: session_id.to_string(),
            }),
        ),
        AgentSubmissionOrigin::Action {
            principal_user_id,
            run_id,
            node_id,
            execution_attempt_id,
        } => (
            principal_user_id,
            pb::agent_submission_origin::Source::Action(pb::ActionAgentSubmission {
                run_id: run_id.to_string(),
                node_id,
                execution_attempt_id: execution_attempt_id.to_string(),
            }),
        ),
    };
    pb::AgentMessageReceipt {
        id: receipt.id.to_string(),
        agent_id: receipt.agent_id.to_string(),
        accepted_at: Some(proto_timestamp(receipt.accepted_at)),
        origin: Some(pb::AgentSubmissionOrigin {
            principal_user_id: principal_user_id.to_string(),
            source: Some(source),
        }),
    }
}

pub(super) fn turn(turn: AgentTurn) -> Result<pb::AgentTurn, ApplicationError> {
    let pending_request = turn.pending_request.map(project_pending).transpose()?;
    Ok(pb::AgentTurn {
        final_text: turn.final_text,
        receipt_id: turn.receipt_id.to_string(),
        agent_id: turn.agent_id.to_string(),
        turn_id: turn.turn_id.map(|id| id.to_string()),
        status: match turn.status {
            AgentTurnStatus::Completed => pb::AgentTurnStatus::Completed as i32,
            AgentTurnStatus::Failed => pb::AgentTurnStatus::Failed as i32,
            AgentTurnStatus::Interrupted => pb::AgentTurnStatus::Interrupted as i32,
            AgentTurnStatus::WaitingForApproval => pb::AgentTurnStatus::WaitingForApproval as i32,
            AgentTurnStatus::WaitingForInput => pb::AgentTurnStatus::WaitingForInput as i32,
        },
        pending_request,
    })
}

pub(super) fn response_receipt(
    receipt: AgentRequestResponseReceipt,
) -> pb::AgentRequestResponseReceipt {
    pb::AgentRequestResponseReceipt {
        id: receipt.id.to_string(),
        agent_id: receipt.agent_id.to_string(),
        request_id: receipt.request_id,
        accepted_at: Some(proto_timestamp(receipt.accepted_at)),
    }
}

pub(super) fn session_repo(resource: SessionRepoResource) -> pb::SessionRepo {
    pb::SessionRepo {
        id: resource.id.to_string(),
        position: resource.position,
        repo: Some(repo(resource.repo)),
        branch_name: resource.branch_name,
        seed_branch_name: resource.seed_branch_name,
        selection_version: resource.selection_version,
        authoring: Some(authoring(resource.authoring)),
    }
}

fn authoring(resource: SessionRepoAuthoring) -> pb::SessionRepoAuthoringProjection {
    pb::SessionRepoAuthoringProjection {
        state: match resource.state {
            SessionRepoAuthoringState::Unknown => pb::SessionRepoAuthoringState::Unknown as i32,
            SessionRepoAuthoringState::Available => pb::SessionRepoAuthoringState::Available as i32,
            SessionRepoAuthoringState::Unavailable => {
                pb::SessionRepoAuthoringState::Unavailable as i32
            }
        },
        head_sha: resource.head_sha,
        dirty: resource.dirty,
        preparation_failure: resource
            .preparation_failure
            .map(crate::application_error::encode_protocol_failure),
    }
}

fn project_pending(
    request: TurnPendingRequest,
) -> Result<pb::agent_turn::PendingRequest, ApplicationError> {
    Ok(match request {
        TurnPendingRequest::Approval(request) => {
            pb::agent_turn::PendingRequest::Approval(approval_request(request)?)
        }
        TurnPendingRequest::Question(request) => {
            pb::agent_turn::PendingRequest::Question(question_request(request))
        }
    })
}

pub(crate) fn approval_request(
    request: AgentApprovalRequest,
) -> Result<pb::AgentApprovalRequest, ApplicationError> {
    Ok(pb::AgentApprovalRequest {
        request_id: request.request_id,
        kind: match request.kind {
            AgentApprovalRequestKind::Command => pb::AgentApprovalRequestKind::Command as i32,
            AgentApprovalRequestKind::FileChange => pb::AgentApprovalRequestKind::FileChange as i32,
            AgentApprovalRequestKind::Tool => pb::AgentApprovalRequestKind::Tool as i32,
        },
        summary: request.summary,
        reason: request.reason,
        tool_name: request.tool_name,
        parameters: request
            .parameters
            .as_ref()
            .map(encode_json_value)
            .transpose()?,
        command: request.command,
        cwd: request.cwd,
        file_changes: request
            .file_changes
            .into_iter()
            .map(|change| pb::AgentApprovalFileChange {
                path: change.path,
                kind: change.kind,
            })
            .collect(),
        ordinal: request.ordinal,
        total: request.total,
    })
}

pub(crate) fn question_request(request: AgentQuestionRequest) -> pb::AgentQuestionRequest {
    pb::AgentQuestionRequest {
        request_id: request.request_id,
        questions: request.questions.into_iter().map(question).collect(),
        ordinal: request.ordinal,
        total: request.total,
    }
}

fn question(question: AgentQuestion) -> pb::AgentQuestion {
    pb::AgentQuestion {
        question_id: question.question_id,
        question: question.question,
        header: question.header,
        options: question
            .options
            .into_iter()
            .map(|option| pb::AgentQuestionOption {
                label: option.label,
                description: option.description,
            })
            .collect(),
        multi_select: question.multi_select,
        allow_other: question.allow_other,
        secret: question.secret,
    }
}
