//! Strict Protobuf request decoding into native Session application commands.

use std::collections::BTreeMap;

use athena_proto::session::v1 as pb;

use crate::run_api::{grpc_support::parse_uuid, ApplicationError};

use super::super::{
    AddSessionReposCommand, AgentApprovalMode, AgentItemPageAnchor, AgentModelSelection,
    AgentModelSelector, AgentRequestResponse, AnswerValue, CloseAgentCommand, CreateAgentCommand,
    CreateSessionCommand, GetRepoCommand, InterruptAgentCommand, ListAgentItemsCommand,
    ListAgentsCommand, PublishSessionRepoCommand, ReconcileSessionRepoCommand, RequestedRepo,
    RespondToAgentRequestCommand, ResumeAgentCommand, SendMessageCommand, SessionRepoReconcileMode,
    SetAgentApprovalModeCommand, SetAgentMemoryNamespacesCommand, SetAgentModelCommand,
    SetSessionAuthoringPoolCommand,
};

pub(super) fn prepare_session_repo(
    request: pb::PrepareSessionRepoRequest,
) -> Result<super::super::PrepareSessionCommand, ApplicationError> {
    let expected_selection_version = selection_version(request.expected_selection_version)?;
    Ok(super::super::PrepareSessionCommand {
        session_id: parse_uuid(&request.session_id, "session_id")?,
        target: super::super::SessionPreparationTarget::Repo {
            attachment_id: parse_uuid(&request.attachment_id, "attachment_id")?,
            expected_selection_version,
        },
    })
}

fn selection_version(value: u64) -> Result<i32, ApplicationError> {
    i32::try_from(value)
        .ok()
        .filter(|version| *version > 0)
        .ok_or_else(|| {
            ApplicationError::known_invalid(
                "invalid_selection_version",
                "expected_selection_version",
                "expected_selection_version must be between 1 and 2147483647",
            )
        })
}

pub(super) fn reconcile_session_repo(
    request: pb::ReconcileSessionRepoRequest,
) -> Result<ReconcileSessionRepoCommand, ApplicationError> {
    let mode = match pb::SessionRepoReconcileMode::try_from(request.mode) {
        Ok(pb::SessionRepoReconcileMode::FfOnly) => SessionRepoReconcileMode::FfOnly,
        Ok(pb::SessionRepoReconcileMode::Merge) => SessionRepoReconcileMode::Merge,
        Ok(pb::SessionRepoReconcileMode::Rebase) => SessionRepoReconcileMode::Rebase,
        Ok(pb::SessionRepoReconcileMode::Unspecified) | Err(_) => {
            return Err(ApplicationError::known_invalid(
                "invalid_enum",
                "mode",
                "mode must select ff_only, merge, or rebase",
            ));
        }
    };
    let expected_selection_version = selection_version(request.expected_selection_version)?;
    Ok(ReconcileSessionRepoCommand {
        session_id: parse_uuid(&request.session_id, "session_id")?,
        attachment_id: parse_uuid(&request.attachment_id, "attachment_id")?,
        expected_selection_version,
        mode,
        expected_remote_head_sha: request.expected_remote_head_sha,
    })
}

pub(super) fn publish_session_repo(
    request: pb::PublishSessionRepoRequest,
) -> Result<PublishSessionRepoCommand, ApplicationError> {
    let expected_selection_version = selection_version(request.expected_selection_version)?;
    Ok(PublishSessionRepoCommand {
        session_id: parse_uuid(&request.session_id, "session_id")?,
        attachment_id: parse_uuid(&request.attachment_id, "attachment_id")?,
        expected_selection_version,
        expected_published_head_sha: request.expected_published_head_sha,
        upload_code_bundle: request.upload_code_bundle,
    })
}

pub(super) fn get_repo(request: pb::GetRepoRequest) -> Result<GetRepoCommand, ApplicationError> {
    Ok(GetRepoCommand {
        requested_lab_id: request
            .lab_id
            .map(|value| parse_uuid(&value, "lab_id"))
            .transpose()?,
        canonical_ref: request.canonical_ref,
    })
}

pub(super) fn create_session(
    request: pb::CreateSessionRequest,
) -> Result<CreateSessionCommand, ApplicationError> {
    Ok(CreateSessionCommand {
        requested_lab_id: request
            .lab_id
            .map(|value| parse_uuid(&value, "lab_id"))
            .transpose()?,
        title: request.title,
        repos: requested_repos(request.repos),
        authoring_pool: request.authoring_pool.map(compute_pool_ref).transpose()?,
        visible: false,
        idempotency_key: request.idempotency_key,
    })
}

pub(super) fn set_session_authoring_pool(
    request: pb::SetSessionAuthoringPoolRequest,
) -> Result<SetSessionAuthoringPoolCommand, ApplicationError> {
    Ok(SetSessionAuthoringPoolCommand {
        session_id: parse_uuid(&request.session_id, "session_id")?,
        authoring_pool: request.authoring_pool.map(compute_pool_ref).transpose()?,
        expected_version: request.expected_version,
        idempotency_key: request.idempotency_key,
    })
}

fn compute_pool_ref(
    value: athena_proto::execution::v1::ComputePoolRef,
) -> Result<(String, String), ApplicationError> {
    let scope = match athena_proto::execution::v1::ComputePoolScope::try_from(value.scope) {
        Ok(athena_proto::execution::v1::ComputePoolScope::Personal) => "personal",
        Ok(athena_proto::execution::v1::ComputePoolScope::Lab) => "lab",
        Ok(athena_proto::execution::v1::ComputePoolScope::Unspecified) | Err(_) => {
            return Err(ApplicationError::known_invalid(
                "invalid_enum",
                "authoring_pool.scope",
                "authoring_pool.scope must select personal or lab",
            ));
        }
    };
    Ok((scope.to_string(), value.name))
}

pub(super) fn add_session_repos(
    request: pb::AddSessionReposRequest,
) -> Result<AddSessionReposCommand, ApplicationError> {
    Ok(AddSessionReposCommand {
        session_id: parse_uuid(&request.session_id, "session_id")?,
        repos: requested_repos(request.repos),
        idempotency_key: request.idempotency_key,
    })
}

pub(super) fn create_agent(
    request: pb::CreateAgentRequest,
) -> Result<CreateAgentCommand, ApplicationError> {
    let model_selection =
        agent_model_selection(request.model_selector, request.model_route_id.as_deref())?;
    let authority = request
        .authority
        .map(|value| decode_agent_authority(value, "authority"))
        .transpose()?;
    Ok(CreateAgentCommand {
        session_id: parse_uuid(&request.session_id, "session_id")?,
        model_selection,
        thinking: request
            .thinking
            .map(crate::inference_thinking::from_wire)
            .transpose()?,
        approval_mode: request
            .approval_mode
            .map(|mode| approval_mode(mode, "approval_mode"))
            .transpose()?,
        authority,
        memory_namespaces: request.memory_namespaces.map(|scope| scope.names),
        title: request.title,
        controller_visible: false,
        idempotency_key: request.idempotency_key,
    })
}

pub(super) fn list_agents(
    request: pb::ListAgentsRequest,
) -> Result<ListAgentsCommand, ApplicationError> {
    let page = request.page.unwrap_or_default();
    Ok(ListAgentsCommand {
        include_unlisted: request.include_unlisted,
        session_id: parse_uuid(&request.session_id, "session_id")?,
        page_size: usize::try_from(page.page_size)
            .map_err(|_| ApplicationError::known_internal("page_size does not fit usize"))?,
        page_token: page.page_token.unwrap_or_default(),
    })
}

pub(super) fn list_agent_items(
    request: pb::ListAgentItemsRequest,
) -> Result<ListAgentItemsCommand, ApplicationError> {
    let page = request.page.unwrap_or_default();
    Ok(ListAgentItemsCommand {
        agent_id: parse_uuid(&request.agent_id, "agent_id")?,
        turn_id: request
            .turn_id
            .map(|value| parse_uuid(&value, "turn_id"))
            .transpose()?,
        page_size: usize::try_from(page.page_size)
            .map_err(|_| ApplicationError::known_internal("page_size does not fit usize"))?,
        page_token: page.page_token.unwrap_or_default(),
        page_anchor: agent_item_page_anchor(request.page_anchor)?,
    })
}

pub(super) fn set_agent_model(
    request: pb::SetAgentModelRequest,
) -> Result<SetAgentModelCommand, ApplicationError> {
    let route = (!request.model_route_id.is_empty()).then_some(request.model_route_id.as_str());
    let model_selection = agent_model_selection(request.model_selector, route)?;
    Ok(SetAgentModelCommand {
        agent_id: parse_uuid(&request.agent_id, "agent_id")?,
        model_selection,
        thinking: request
            .thinking
            .map(crate::inference_thinking::from_wire)
            .transpose()?,
        idempotency_key: request.idempotency_key,
    })
}

fn agent_model_selection(
    selector: Option<pb::AgentModelSelector>,
    route_id: Option<&str>,
) -> Result<Option<AgentModelSelection>, ApplicationError> {
    match (selector, route_id) {
        (Some(_), Some(_)) => Err(ApplicationError::known_invalid(
            "ambiguous_model_selection",
            "model_selector",
            "supply either a named model selector or an exact route ID",
        )),
        (Some(selector), None) => Ok(Some(agent_model_selector(selector))),
        (None, Some(value)) => Ok(Some(AgentModelSelection::ExactRoute(parse_uuid(
            value,
            "model_route_id",
        )?))),
        (None, None) => Ok(None),
    }
}

fn agent_model_selector(selector: pb::AgentModelSelector) -> AgentModelSelection {
    AgentModelSelection::Selector(AgentModelSelector {
        model_key: selector.model_key,
        connection_name: selector.connection_name,
    })
}

pub(super) fn set_agent_approval_mode(
    request: pb::SetAgentApprovalModeRequest,
) -> Result<SetAgentApprovalModeCommand, ApplicationError> {
    Ok(SetAgentApprovalModeCommand {
        agent_id: parse_uuid(&request.agent_id, "agent_id")?,
        approval_mode: approval_mode(request.approval_mode, "approval_mode")?,
        idempotency_key: request.idempotency_key,
    })
}

pub(super) fn set_agent_role(
    request: pb::SetAgentRoleRequest,
) -> Result<super::super::SetAgentRoleCommand, ApplicationError> {
    let authority = request.authority.ok_or_else(|| {
        ApplicationError::known_invalid("required", "authority", "authority is required")
    })?;
    Ok(super::super::SetAgentRoleCommand {
        agent_id: parse_uuid(&request.agent_id, "agent_id")?,
        authority: decode_agent_authority(authority, "authority")?,
        idempotency_key: request.idempotency_key,
    })
}

pub(super) fn set_agent_memory_namespaces(
    request: pb::SetAgentMemoryNamespacesRequest,
) -> Result<SetAgentMemoryNamespacesCommand, ApplicationError> {
    Ok(SetAgentMemoryNamespacesCommand {
        agent_id: parse_uuid(&request.agent_id, "agent_id")?,
        memory_namespaces: request.memory_namespaces.map(|v| v.names),
        idempotency_key: request.idempotency_key,
    })
}

fn decode_agent_authority(
    value: athena_proto::common::v1::AgentAuthority,
    field: &'static str,
) -> Result<athena_core_control::AgentAuthority, ApplicationError> {
    use athena_proto::common::v1::{agent_authority::Authority, BuiltInLabRole};
    match value.authority {
        Some(Authority::Owner(_)) => Ok(athena_core_control::AgentAuthority::Owner),
        Some(Authority::BuiltInRole(raw)) => {
            let role = match BuiltInLabRole::try_from(raw) {
                Ok(BuiltInLabRole::Admin) => athena_core_control::LabRole::Admin,
                Ok(BuiltInLabRole::Editor) => athena_core_control::LabRole::Editor,
                Ok(BuiltInLabRole::Viewer) => athena_core_control::LabRole::Viewer,
                _ => {
                    return Err(ApplicationError::known_invalid(
                        "invalid_enum",
                        field,
                        "built_in_role must be admin, editor, or viewer",
                    ))
                }
            };
            Ok(athena_core_control::AgentAuthority::LabRole {
                role: athena_core_control::LabRoleRef::built_in(role),
            })
        }
        Some(Authority::CustomRoleId(raw)) => {
            let role_id = parse_uuid(&raw, "authority.custom_role_id")?;
            Ok(athena_core_control::AgentAuthority::LabRole {
                role: athena_core_control::LabRoleRef::custom(role_id),
            })
        }
        None => Err(ApplicationError::known_invalid(
            "required",
            field,
            "authority must specify owner, built_in_role, or custom_role_id",
        )),
    }
}

pub(super) fn send_message(
    request: pb::SendMessageRequest,
) -> Result<SendMessageCommand, ApplicationError> {
    let attachments = request
        .attachments
        .into_iter()
        .map(|value| {
            athena_core_control_service::store::message_attachments::input_to_native(&value)
                .map_err(|error| {
                    ApplicationError::known_invalid("invalid_attachment", "attachments", error)
                })
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(SendMessageCommand {
        agent_id: parse_uuid(&request.agent_id, "agent_id")?,
        text: request.text,
        attachments,
        idempotency_key: request.idempotency_key,
    })
}

pub(super) fn stop_agent(
    request: pb::StopAgentRequest,
) -> Result<InterruptAgentCommand, ApplicationError> {
    Ok(InterruptAgentCommand {
        agent_id: parse_uuid(&request.agent_id, "agent_id")?,
        reason: request.reason,
        idempotency_key: request.idempotency_key,
    })
}

pub(super) fn close_agent(
    request: pb::CloseAgentRequest,
) -> Result<CloseAgentCommand, ApplicationError> {
    Ok(CloseAgentCommand {
        agent_id: parse_uuid(&request.agent_id, "agent_id")?,
        idempotency_key: request.idempotency_key,
    })
}

pub(super) fn resume_agent(
    request: pb::ResumeAgentRequest,
) -> Result<ResumeAgentCommand, ApplicationError> {
    Ok(ResumeAgentCommand {
        agent_id: parse_uuid(&request.agent_id, "agent_id")?,
        idempotency_key: request.idempotency_key,
    })
}

pub(super) fn respond_to_agent_request(
    request: pb::RespondToAgentRequestRequest,
) -> Result<RespondToAgentRequestCommand, ApplicationError> {
    use pb::respond_to_agent_request_request::Response;

    let response = match request.response.ok_or_else(|| {
        ApplicationError::known_invalid(
            "required",
            "response",
            "response must select approve, reject, or answers",
        )
    })? {
        Response::Approve(_) => AgentRequestResponse::Approve,
        Response::Reject(_) => AgentRequestResponse::Reject,
        Response::Answers(answers) => {
            let mut decoded = BTreeMap::new();
            for (index, answer) in answers.answers.into_iter().enumerate() {
                let field = format!("response.answers[{index}]");
                let value = match answer.answer.ok_or_else(|| {
                    ApplicationError::known_invalid(
                        "required",
                        format!("{field}.answer"),
                        format!("{field}.answer must select single or multiple"),
                    )
                })? {
                    pb::agent_question_answer::Answer::Single(value) => AnswerValue::Single(value),
                    pb::agent_question_answer::Answer::Multiple(values) => {
                        AnswerValue::Multiple(values.values)
                    }
                };
                if decoded.insert(answer.question_id.clone(), value).is_some() {
                    return Err(ApplicationError::known_invalid(
                        "duplicate_question_id",
                        format!("{field}.question_id"),
                        format!(
                            "response.answers contains duplicate question_id {:?}",
                            answer.question_id
                        ),
                    ));
                }
            }
            AgentRequestResponse::Answers(decoded)
        }
    };
    Ok(RespondToAgentRequestCommand {
        agent_id: parse_uuid(&request.agent_id, "agent_id")?,
        request_id: request.request_id,
        response,
        idempotency_key: request.idempotency_key,
    })
}

fn requested_repos(repos: Vec<pb::RequestedRepoSelection>) -> Vec<RequestedRepo> {
    repos
        .into_iter()
        .map(|repo| RequestedRepo {
            canonical_ref: repo.canonical_ref,
            branch_name: repo.branch_name,
        })
        .collect()
}

fn approval_mode(value: i32, field: &str) -> Result<AgentApprovalMode, ApplicationError> {
    match athena_proto::common::v1::AgentApprovalMode::try_from(value) {
        Ok(athena_proto::common::v1::AgentApprovalMode::Ask) => Ok(AgentApprovalMode::Ask),
        Ok(athena_proto::common::v1::AgentApprovalMode::Edits) => Ok(AgentApprovalMode::Edits),
        Ok(athena_proto::common::v1::AgentApprovalMode::Skip) => Ok(AgentApprovalMode::Skip),
        Ok(athena_proto::common::v1::AgentApprovalMode::Unspecified) | Err(_) => {
            Err(ApplicationError::known_invalid(
                "invalid_enum",
                field,
                format!("{field} must select ask, edits, or skip"),
            ))
        }
    }
}

fn agent_item_page_anchor(value: i32) -> Result<AgentItemPageAnchor, ApplicationError> {
    match pb::AgentItemPageAnchor::try_from(value) {
        Ok(pb::AgentItemPageAnchor::Unspecified | pb::AgentItemPageAnchor::Beginning) => {
            Ok(AgentItemPageAnchor::Beginning)
        }
        Ok(pb::AgentItemPageAnchor::Latest) => Ok(AgentItemPageAnchor::Latest),
        Err(_) => Err(ApplicationError::known_invalid(
            "invalid_enum",
            "page_anchor",
            "page_anchor must select beginning or latest",
        )),
    }
}

pub(super) fn create_repo_branch(
    request: pb::CreateRepoBranchRequest,
) -> Result<super::super::CreateRepoBranchCommand, ApplicationError> {
    Ok(super::super::CreateRepoBranchCommand {
        requested_lab_id: request
            .lab_id
            .map(|value| parse_uuid(&value, "lab_id"))
            .transpose()?,
        canonical_ref: request.canonical_ref,
        name: request.name,
        from_commit: request.from_commit,
        from_branch: request.from_branch,
        idempotency_key: request.idempotency_key,
    })
}

pub(super) fn retire_repo_branch(
    request: pb::RetireRepoBranchRequest,
) -> Result<super::super::RetireRepoBranchCommand, ApplicationError> {
    Ok(super::super::RetireRepoBranchCommand {
        requested_lab_id: request
            .lab_id
            .map(|value| parse_uuid(&value, "lab_id"))
            .transpose()?,
        canonical_ref: request.canonical_ref,
        branch_name: request.branch_name,
        idempotency_key: request.idempotency_key,
    })
}
