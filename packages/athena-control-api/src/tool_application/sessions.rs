//! Thin model adapters for the existing Session and Agent application commands.

use super::{decode, project};
use crate::{run_api::RunCaller, session_api::*, ApplicationError};
use serde_json::{json, Value};
use uuid::Uuid;

fn key(input: &Value) -> Result<String, ApplicationError> {
    decode(&input["idempotency_key"])
}
fn session(input: &Value) -> Result<Uuid, ApplicationError> {
    decode(&input["session_id"])
}
fn agent(input: &Value) -> Result<Uuid, ApplicationError> {
    decode(&input["agent_id"])
}

fn agent_item_page_anchor(input: &Value) -> AgentItemPageAnchor {
    match input.get("direction").and_then(Value::as_str) {
        Some("forward") => AgentItemPageAnchor::Beginning,
        None | Some("backward") => AgentItemPageAnchor::Latest,
        Some(_) => unreachable!("validated Agent item direction"),
    }
}

fn repos(input: &Value) -> Result<Vec<RequestedRepo>, ApplicationError> {
    let values: Vec<Value> = decode(&input["repos"])?;
    values
        .into_iter()
        .map(|repo| {
            Ok(RequestedRepo {
                canonical_ref: decode(&repo["canonical_ref"])?,
                branch_name: decode(&repo["branch_name"])?,
            })
        })
        .collect()
}

fn model(input: &Value) -> Result<Option<AgentModelSelection>, ApplicationError> {
    if let Some(route_id) = input.get("model_route_id") {
        if input.get("model").is_some() {
            return Err(ApplicationError::known_invalid(
                "ambiguous_model_selection",
                "model",
                "supply one model selector",
            ));
        }
        return Ok(Some(AgentModelSelection::ExactRoute(decode(route_id)?)));
    }
    input
        .get("model")
        .map(|model| {
            Ok(AgentModelSelection::Selector(AgentModelSelector {
                model_key: decode(&model["model_key"])?,
                connection_name: decode(&model["connection"])?,
            }))
        })
        .transpose()
}

fn approval_mode(input: &Value) -> Result<Option<AgentApprovalMode>, ApplicationError> {
    match input.get("approval_mode").and_then(Value::as_str) {
        None => Ok(None),
        Some("ask") => Ok(Some(AgentApprovalMode::Ask)),
        Some("edits") => Ok(Some(AgentApprovalMode::Edits)),
        Some("skip") => Ok(Some(AgentApprovalMode::Skip)),
        _ => Err(ApplicationError::known_invalid(
            "invalid_approval_mode",
            "approval_mode",
            "Unknown approval mode",
        )),
    }
}

fn request_response(input: &Value) -> Result<AgentRequestResponse, ApplicationError> {
    match input["response"].as_str() {
        Some("approve") => Ok(AgentRequestResponse::Approve),
        Some("reject") => Ok(AgentRequestResponse::Reject),
        Some("answers") => {
            let answers: std::collections::BTreeMap<String, Value> = decode(&input["answers"])?;
            Ok(AgentRequestResponse::Answers(
                answers
                    .into_iter()
                    .map(|(id, value)| {
                        let answer = if value.is_array() {
                            AnswerValue::Multiple(decode(&value)?)
                        } else {
                            AnswerValue::Single(decode(&value)?)
                        };
                        Ok((id, answer))
                    })
                    .collect::<Result<_, ApplicationError>>()?,
            ))
        }
        _ => Err(ApplicationError::known_invalid(
            "invalid_response",
            "response",
            "Unknown request response",
        )),
    }
}

pub(crate) async fn execute(
    application: &SessionApplication,
    user_id: Uuid,
    tool_name: &str,
    input: &Value,
) -> Result<Value, ApplicationError> {
    let caller = RunCaller::Human { user_id };
    match (tool_name, input["action"].as_str()) {
        ("athena_session", Some("list")) => {
            application
                .list_sessions(
                    user_id,
                    decode(&input["lab_id"])?,
                    input["limit"].as_i64().unwrap_or(50),
                    input["offset"].as_i64().unwrap_or(0),
                    decode(&input["run_id"])?,
                    decode(&input["node_id"])?,
                )
                .await
        }
        ("athena_session", Some("set_authoring_pool")) => project(
            application
                .set_authoring_pool(
                    user_id,
                    session(input)?,
                    decode(&input["authoring_compute_pool_id"])?,
                    decode(&input["expected_version"])?,
                )
                .await?,
        ),
        ("athena_session", Some("get")) => {
            project(application.get_session(&caller, session(input)?).await?)
        }
        ("athena_session", Some("prepare")) => {
            let command = PrepareSessionCommand {
                session_id: session(input)?,
                target: SessionPreparationTarget::All,
            };
            let timeout = std::time::Duration::from_secs(input["timeout_s"].as_u64().unwrap_or(60));
            let prepared =
                tokio::time::timeout(timeout, application.prepare_session(&caller, command))
                    .await
                    .map_err(|_| {
                        ApplicationError::known_unavailable(
                            "session_prepare_deadline",
                            "Session preparation wait timed out",
                        )
                    })??;
            project(prepared)
        }
        ("athena_session", Some("processes")) => project(
            application
                .list_direct_processes(
                    user_id,
                    session(input)?,
                    input["limit"].as_i64().unwrap_or(50),
                    input["offset"].as_i64().unwrap_or(0),
                )
                .await?,
        ),
        ("athena_session", Some("create")) => project(
            application
                .create_session(
                    &caller,
                    CreateSessionCommand {
                        requested_lab_id: Some(decode(&input["lab_id"])?),
                        title: decode(&input["title"])?,
                        repos: repos(input)?,
                        authoring_pool: None,
                        visible: input["visible"].as_bool().unwrap_or(true),
                        idempotency_key: key(input)?,
                    },
                )
                .await?,
        ),
        ("athena_session", Some("rename")) => {
            let session_id = session(input)?;
            application
                .rename_session(user_id, session_id, decode(&input["title"])?)
                .await?;
            Ok(json!({"session_id":session_id, "renamed":true}))
        }
        ("athena_session", Some("archive")) => {
            application
                .archive_session(
                    &caller,
                    Some(decode(&input["lab_id"])?),
                    session(input)?,
                    decode(&input["operation_id"])?,
                )
                .await
        }
        ("athena_session_repo", Some("list")) => {
            let result = application.get_session(&caller, session(input)?).await?;
            Ok(json!({"repos":result.repos}))
        }
        ("athena_session_repo", Some("add")) => project(
            application
                .add_session_repos(
                    &caller,
                    AddSessionReposCommand {
                        session_id: session(input)?,
                        repos: repos(input)?,
                        idempotency_key: key(input)?,
                    },
                )
                .await?,
        ),
        ("athena_session_repo", Some("remove")) => {
            application
                .remove_repo(
                    &caller,
                    session(input)?,
                    decode(&input["attachment_id"])?,
                    decode(&input["operation_id"])?,
                )
                .await
        }
        ("athena_session_repo", Some("select_branch")) => {
            let selected = application
                .select_repo_branch(
                    user_id,
                    session(input)?,
                    decode(&input["attachment_id"])?,
                    decode(&input["branch_name"])?,
                    decode(&input["expected_version"])?,
                )
                .await?;
            Ok(json!({
                "attachment_id": selected["attachment_id"],
                "branch_name": selected["branch_name"],
                "selection_version": selected["version"],
            }))
        }
        ("athena_agent_get", Some("list")) => project(
            application
                .list_agents(
                    &caller,
                    ListAgentsCommand {
                        include_unlisted: input["include_unlisted"].as_bool().unwrap_or(false),
                        session_id: session(input)?,
                        page_size: input["page_size"].as_u64().unwrap_or(50) as usize,
                        page_token: input["page_token"].as_str().unwrap_or_default().to_owned(),
                    },
                )
                .await?,
        ),
        ("athena_agent_get", Some("get")) => {
            project(application.get_agent(&caller, agent(input)?).await?)
        }
        ("athena_agent_get", Some("items")) => project(
            application
                .list_agent_items(
                    &caller,
                    ListAgentItemsCommand {
                        agent_id: agent(input)?,
                        turn_id: decode(&input["turn_id"])?,
                        page_size: input["page_size"].as_u64().unwrap_or(50) as usize,
                        page_token: input["page_token"].as_str().unwrap_or_default().to_owned(),
                        page_anchor: agent_item_page_anchor(input),
                    },
                )
                .await?,
        ),
        ("athena_agent_get", Some("inputs")) => {
            application
                .pending_inputs(
                    user_id,
                    agent(input)?,
                    input["limit"].as_u64().unwrap_or(50) as usize,
                    input["offset"].as_u64().unwrap_or(0) as usize,
                )
                .await
        }
        ("athena_agent_get", Some("turn")) => {
            let receipt_id = decode(&input["receipt_id"])?;
            let turn = application.inspect_turn(&caller, receipt_id).await?;
            Ok(json!({"receipt_id":receipt_id,"settled":turn.is_some(),"turn":turn}))
        }
        ("athena_agent_control", Some("create")) => project(
            application
                .create_agent(
                    &caller,
                    CreateAgentCommand {
                        thinking: input.get("thinking").map(decode).transpose()?,
                        session_id: session(input)?,
                        model_selection: model(input)?,
                        approval_mode: approval_mode(input)?,
                        authority: None,
                        memory_namespaces: match input.get("memory_namespaces") {
                            None | Some(serde_json::Value::Null) => None,
                            Some(value) => Some(decode(value)?),
                        },
                        title: match input.get("title") {
                            None | Some(serde_json::Value::Null) => None,
                            Some(value) => Some(decode(value)?),
                        },
                        controller_visible: false,
                        idempotency_key: key(input)?,
                    },
                )
                .await?,
        ),
        ("athena_agent_control", Some("send")) => project(
            application
                .send_message(
                    &caller,
                    SendMessageCommand {
                        agent_id: agent(input)?,
                        text: decode(&input["text"])?,
                        attachments: input
                            .get("attachments")
                            .map(|value| decode::<Vec<athena_proto::json::ProtoJson<athena_proto::session::v1::MessageAttachmentInput>>>(value))
                            .transpose()?
                            .unwrap_or_default()
                            .into_iter().map(|attachment| athena_core_control_service::store::message_attachments::input_to_native(&attachment.0)
                                .map_err(ApplicationError::known_internal)).collect::<Result<_, _>>()?,
                        idempotency_key: key(input)?,
                    },
                )
                .await?,
        ),
        ("athena_agent_control", Some("stop")) => project(
            application
                .interrupt_agent(
                    &caller,
                    InterruptAgentCommand {
                        agent_id: agent(input)?,
                        reason: decode(&input["reason"])?,
                        idempotency_key: key(input)?,
                    },
                )
                .await?,
        ),
        ("athena_agent_control", Some("close")) => project(
            application
                .close_agent(
                    &caller,
                    CloseAgentCommand {
                        agent_id: agent(input)?,
                        idempotency_key: key(input)?,
                    },
                )
                .await?,
        ),
        ("athena_agent_control", Some("resume")) => project(
            application
                .resume_agent(
                    &caller,
                    ResumeAgentCommand {
                        agent_id: agent(input)?,
                        idempotency_key: key(input)?,
                    },
                )
                .await?,
        ),
        ("athena_agent_control", Some("set_model")) => project(
            application
                .set_agent_model(
                    &caller,
                    SetAgentModelCommand {
                        thinking: input.get("thinking").map(decode).transpose()?,
                        agent_id: agent(input)?,
                        model_selection: model(input)?,
                        idempotency_key: key(input)?,
                    },
                )
                .await?,
        ),
        ("athena_agent_control", Some("set_approval_mode")) => project(
            application
                .set_agent_approval_mode(
                    &caller,
                    SetAgentApprovalModeCommand {
                        agent_id: agent(input)?,
                        approval_mode: approval_mode(input)?.ok_or_else(|| {
                            ApplicationError::known_invalid(
                                "required",
                                "approval_mode",
                                "Approval mode is required",
                            )
                        })?,
                        idempotency_key: key(input)?,
                    },
                )
                .await?,
        ),
        ("athena_agent_control", Some("set_memory_namespaces")) => project(
            application
                .set_agent_memory_namespaces(
                    &caller,
                    SetAgentMemoryNamespacesCommand {
                        agent_id: agent(input)?,
                        memory_namespaces: match input.get("memory_namespaces") {
                            None | Some(serde_json::Value::Null) => None,
                            Some(value) => Some(decode(value)?),
                        },
                        idempotency_key: key(input)?,
                    },
                )
                .await?,
        ),
        ("athena_agent_control", Some("respond")) => project(
            application
                .respond_to_agent_request(
                    &caller,
                    RespondToAgentRequestCommand {
                        agent_id: agent(input)?,
                        request_id: decode(&input["request_id"])?,
                        response: request_response(input)?,
                        idempotency_key: key(input)?,
                    },
                )
                .await?,
        ),
        _ => Err(ApplicationError::known_invalid(
            "unknown_tool_operation",
            "action",
            "Unknown Session or Agent operation",
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn agent_item_direction_defaults_backward_and_maps_to_existing_application_order() {
        assert_eq!(
            agent_item_page_anchor(&json!({})),
            AgentItemPageAnchor::Latest
        );
        assert_eq!(
            agent_item_page_anchor(&json!({"direction": "backward"})),
            AgentItemPageAnchor::Latest
        );
        assert_eq!(
            agent_item_page_anchor(&json!({"direction": "forward"})),
            AgentItemPageAnchor::Beginning
        );
    }
}
