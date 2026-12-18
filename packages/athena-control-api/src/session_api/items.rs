//! Typed, snapshot-consistent projection of durable user-visible Agent items.

use std::collections::BTreeMap;

use athena_core_control_service::store::{
    session_agent_items, session_api_authority, session_receipts::PendingTurnRequest,
    session_stream, StoreError,
};
use serde_json::Value;
use uuid::Uuid;

use crate::run_api::{ApplicationError, RunCaller};

use super::application::{normalized_page_size, AgentApprovalInteraction};
use super::reads::principal;
use super::{
    item_page_token, resources, AgentApprovalResponse, AgentAssistantMessage, AgentItem,
    AgentItemContent, AgentItemPageAnchor, AgentQuestionResponse, AgentToolCall, AgentToolResult,
    AgentUserMessage, AnswerValue, ListAgentItemsCommand, ListAgentItemsPage, SessionApplication,
    TurnPendingRequest,
};

impl SessionApplication {
    pub(crate) async fn list_agent_items(
        &self,
        caller: &RunCaller,
        command: ListAgentItemsCommand,
    ) -> Result<ListAgentItemsPage, ApplicationError> {
        resources::retry_session_projection(|| async {
            let page_size = normalized_page_size(command.page_size)?;
            let mut tx = resources::begin_session_projection(self.store.pool()).await?;
            let authorized = session_api_authority::authorize_agent_historical_read_tx(
                &mut tx,
                self.store.authorization(),
                &principal(caller),
                command.agent_id,
            )
            .await
            .map_err(application_store_error)?;
            if let Some(turn_id) = command.turn_id {
                session_agent_items::require_agent_turn_tx(&mut tx, command.agent_id, turn_id)
                    .await
                    .map_err(application_store_error)?;
            }
            let authority_scope = match authorized.authority.controller.as_ref() {
                None => match authorized.authority.managed_agent_id {
                    Some(agent_id) => item_page_token::AuthorityScope::ManagedAgent { agent_id },
                    None => item_page_token::AuthorityScope::Human,
                },
                Some(controller) => item_page_token::AuthorityScope::Action {
                    controller_run_id: controller.run_id(),
                    controller_node_id: controller.node_id().to_string(),
                },
            };
            let position = match item_page_token::decode(
                &command.page_token,
                &self.page_token_secret,
                command.agent_id,
                command.turn_id,
                authorized.authority.principal_user_id,
                &authority_scope,
                command.page_anchor,
            )? {
                Some(position) => position,
                None => {
                    let fence = session_agent_items::agent_item_snapshot_fence_tx(
                        &mut tx,
                        command.agent_id,
                    )
                    .await
                    .map_err(application_store_error)?;
                    let stream_position = session_stream::head_tx(&mut tx, command.agent_id)
                        .await
                        .map_err(application_store_error)?;
                    item_page_token::Position {
                        snapshot_sequence: fence.snapshot_sequence,
                        snapshot_ui_visibility_generation: fence.ui_visibility_generation,
                        stream_position,
                        sequence_cursor: match command.page_anchor {
                            AgentItemPageAnchor::Beginning => 0,
                            AgentItemPageAnchor::Latest => fence.snapshot_sequence,
                        },
                    }
                }
            };
            let latest = command.page_anchor == AgentItemPageAnchor::Latest;
            let limit_plus_one = i64::try_from(page_size.saturating_add(1))
                .map_err(|_| ApplicationError::known_internal("Agent item page size overflow"))?;
            let mut rows = session_agent_items::list_visible_agent_items_tx(
                &mut tx,
                session_agent_items::VisibleAgentItemsPageQuery {
                    agent_id: command.agent_id,
                    scope: command.turn_id.map_or(
                        session_agent_items::VisibleAgentItemScope::Agent,
                        session_agent_items::VisibleAgentItemScope::CausalTurn,
                    ),
                    cursor_sequence: position.sequence_cursor,
                    snapshot_sequence: position.snapshot_sequence,
                    snapshot_ui_visibility_generation: position.snapshot_ui_visibility_generation,
                    latest,
                    limit: limit_plus_one,
                },
            )
            .await
            .map_err(application_store_error)?;
            let mut has_more = rows.len() > page_size;
            if has_more {
                rows.truncate(page_size);
            }
            // Keep the projected gRPC page well under the default 4 MiB client
            // receive limit even when multiple items contain large display frames.
            const AGENT_ITEM_PAGE_MAX_ESTIMATED_BYTES: usize = 2_500_000;
            let mut kept = 0usize;
            let mut estimated_bytes = 0usize;
            for row in &rows {
                let item_bytes = row
                    .payload
                    .to_string()
                    .len()
                    .saturating_mul(2)
                    .saturating_add(512);
                if kept > 0
                    && estimated_bytes.saturating_add(item_bytes)
                        > AGENT_ITEM_PAGE_MAX_ESTIMATED_BYTES
                {
                    has_more = true;
                    break;
                }
                estimated_bytes = estimated_bytes.saturating_add(item_bytes);
                kept += 1;
            }
            if kept < rows.len() {
                rows.truncate(kept);
            }
            let next_page_token = if has_more {
                let edge_sequence = rows
                    .last()
                    .expect("an Agent item page with another row has a last item")
                    .sequence;
                let sequence_cursor = match command.page_anchor {
                    AgentItemPageAnchor::Beginning => edge_sequence,
                    AgentItemPageAnchor::Latest => {
                        edge_sequence.checked_sub(1).ok_or_else(|| {
                            ApplicationError::known_internal(
                                "Latest Agent item page cursor underflow",
                            )
                        })?
                    }
                };
                item_page_token::encode(
                    &self.page_token_secret,
                    command.agent_id,
                    command.turn_id,
                    authorized.authority.principal_user_id,
                    authority_scope,
                    command.page_anchor,
                    item_page_token::Position {
                        snapshot_sequence: position.snapshot_sequence,
                        snapshot_ui_visibility_generation: position
                            .snapshot_ui_visibility_generation,
                        stream_position: position.stream_position,
                        sequence_cursor,
                    },
                )
            } else {
                String::new()
            };
            if latest {
                rows.reverse();
            }
            let items = rows
                .into_iter()
                .map(|row| project_item(command.agent_id, row))
                .collect::<Result<Vec<_>, _>>()?;
            let stream_cursor = if command.turn_id.is_none() {
                Some(crate::session_stream_cursor::encode(
                    &self.page_token_secret,
                    command.agent_id,
                    authorized.authority.principal_user_id,
                    u64::try_from(position.stream_position).map_err(|_| {
                        ApplicationError::known_internal("Agent stream position is invalid")
                    })?,
                ))
            } else {
                None
            };
            tx.commit().await.map_err(super::application::store_error)?;
            Ok(ListAgentItemsPage {
                items,
                next_page_token,
                stream_cursor,
            })
        })
        .await
    }
}

pub(super) fn project_item(
    agent_id: Uuid,
    row: session_agent_items::VisibleAgentItemRow,
) -> Result<AgentItem, ApplicationError> {
    let sequence = u64::try_from(row.sequence)
        .map_err(|_| ApplicationError::known_internal("Agent item sequence is invalid"))?;
    let content = match row.kind.as_str() {
        "user_message" => AgentItemContent::UserMessage(AgentUserMessage {
            sender: row
                .payload
                .get("sender")
                .map(|sender| {
                    let mut sender: super::application::AgentSender =
                        serde_json::from_value(sender.clone()).map_err(|_| {
                            ApplicationError::known_internal("Invalid Agent message sender")
                        })?;
                    sender.display_name = row.sender_display_name.clone();
                    Ok::<_, ApplicationError>(sender)
                })
                .transpose()?,
            text: string_field(&row.payload, "content", true)?,
            attachments: project_attachments(&row.payload)?,
            receipt_id: row.receipt_id.ok_or_else(|| {
                ApplicationError::known_internal("User Agent item has no durable receipt ID")
            })?,
            idempotency_key: string_field(&row.payload, "idempotency_key", false)?,
        }),
        "assistant_text" => AgentItemContent::AssistantMessage(AgentAssistantMessage {
            text: string_field(&row.payload, "text", false)?,
            stream_id: optional_string_field(&row.payload, "stream_id")?,
        }),
        "tool_call" => {
            let call_id = row.turn_call_id.ok_or_else(|| {
                ApplicationError::known_internal("Tool call has no stable call ID")
            })?;
            AgentItemContent::ToolCall(AgentToolCall {
                call_id,
                provider_call_id: optional_string_field(&row.payload, "tool_use_id")?,
                tool_name: string_field(&row.payload, "name", false)?,
                input: required_field(&row.payload, "input")?.clone(),
                state: row.tool_call_state,
            })
        }
        "tool_result" => {
            let call_id = row.turn_call_id.ok_or_else(|| {
                ApplicationError::known_internal("Tool result has no stable call ID")
            })?;
            AgentItemContent::ToolResult(AgentToolResult {
                call_id,
                provider_call_id: optional_string_field(&row.payload, "tool_use_id")?,
                tool_name: string_field(&row.payload, "name", false)?,
                content: string_field(&row.payload, "content", true)?,
                is_error: bool_field(&row.payload, "is_error")?,
                output: required_field(&row.payload, "response_payload")?.clone(),
                status: string_field(&row.payload, "status", false)?,
                run_target_id: run_target_id(&row.payload)?,
            })
        }
        "permission_request" => {
            let pending = pending_projection(
                &row,
                "permission_request",
                Value::Object(
                    [("public_request".to_string(), row.payload.clone())]
                        .into_iter()
                        .collect(),
                ),
            )?;
            let TurnPendingRequest::Approval(request) =
                super::wait::project_pending_request(pending)?
            else {
                return Err(ApplicationError::known_internal(
                    "Permission request projected as the wrong interaction",
                ));
            };
            AgentItemContent::ApprovalRequest(approval_interaction(&row, request)?)
        }
        "session_question" => {
            let pending = pending_projection(&row, "session_question", row.payload.clone())?;
            let TurnPendingRequest::Question(request) =
                super::wait::project_pending_request(pending)?
            else {
                return Err(ApplicationError::known_internal(
                    "Session question projected as the wrong interaction",
                ));
            };
            AgentItemContent::InputRequest(super::application::AgentInputInteraction {
                request_state: row.request_state.clone(),
                call_id: row.turn_call_id,
                interaction: request,
            })
        }
        "manual_response" => project_manual_response(&row)?,
        "system_notice" => {
            AgentItemContent::SystemMessage(string_field(&row.payload, "content", false)?)
        }
        "interrupt_requested" => {
            AgentItemContent::Interrupt(optional_string_field(&row.payload, "reason")?)
        }
        other => {
            return Err(ApplicationError::known_internal(format!(
                "Visible Agent item kind {other:?} has no canonical contract arm"
            )))
        }
    };
    Ok(AgentItem {
        id: row.id,
        agent_id,
        sequence,
        turn_id: row.turn_id,
        created_at: row.created_at,
        content,
    })
}

fn run_target_id(payload: &Value) -> Result<Option<Uuid>, ApplicationError> {
    if payload.get("is_error").and_then(Value::as_bool) != Some(false)
        // Only newly planned runs request navigation. Controlling an existing
        // run must preserve the user's run-list scope and selection.
        || payload.get("name").and_then(Value::as_str) != Some("athena_run_plan")
    {
        return Ok(None);
    }
    payload
        .pointer("/response_payload/run_id")
        .and_then(Value::as_str)
        .map(|id| {
            Uuid::parse_str(id).map_err(|_| {
                ApplicationError::known_internal("Run tool result has an invalid navigation target")
            })
        })
        .transpose()
}

fn pending_projection(
    row: &session_agent_items::VisibleAgentItemRow,
    kind: &str,
    payload: Value,
) -> Result<PendingTurnRequest, ApplicationError> {
    let request_id = string_field(&row.payload, "request_id", false)?;
    Ok(PendingTurnRequest {
        request_id,
        kind: kind.to_string(),
        payload,
        ordinal: row.pending_ordinal.ok_or_else(|| {
            ApplicationError::known_internal("Agent request has no stable ordinal")
        })?,
        total: row.pending_total.ok_or_else(|| {
            ApplicationError::known_internal("Agent request has no stable batch size")
        })?,
    })
}

fn approval_interaction<T>(
    row: &session_agent_items::VisibleAgentItemRow,
    interaction: T,
) -> Result<AgentApprovalInteraction<T>, ApplicationError> {
    Ok(AgentApprovalInteraction {
        call_id: row
            .turn_call_id
            .ok_or_else(|| ApplicationError::known_internal("Approval has no tool call"))?,
        call_state: row
            .tool_call_state
            .clone()
            .ok_or_else(|| ApplicationError::known_internal("Approval has no tool call state"))?,
        interaction,
    })
}

fn project_manual_response(
    row: &session_agent_items::VisibleAgentItemRow,
) -> Result<AgentItemContent, ApplicationError> {
    let payload = athena_core_control::public_session_question_response_payload(&row.payload)
        .map_err(|error| {
            ApplicationError::known_internal(format!(
                "Stored Agent question response has no canonical public projection: {error}"
            ))
        })?;
    let action = string_field(&payload, "action", false)?;
    let request_id = string_field(&payload, "request_id", false)?;
    match action.as_str() {
        "permission_request_response" => {
            Ok(AgentItemContent::ApprovalResponse(approval_interaction(
                row,
                AgentApprovalResponse {
                    request_id,
                    approved: bool_field(&payload, "approved")?,
                },
            )?))
        }
        "session_question_response" => {
            let answers = required_field(&payload, "answers")?
                .as_object()
                .ok_or_else(|| {
                    ApplicationError::known_internal("Agent question response answers are invalid")
                })?
                .iter()
                .map(|(question_id, value)| {
                    let answer = match value {
                        Value::String(value) => AnswerValue::Single(value.clone()),
                        Value::Array(values) => AnswerValue::Multiple(
                            values
                                .iter()
                                .map(|value| {
                                    value.as_str().map(str::to_string).ok_or_else(|| {
                                        ApplicationError::known_internal(
                                            "Agent question multi-answer is invalid",
                                        )
                                    })
                                })
                                .collect::<Result<Vec<_>, _>>()?,
                        ),
                        _ => {
                            return Err(ApplicationError::known_internal(
                                "Agent question answer is invalid",
                            ))
                        }
                    };
                    Ok((question_id.clone(), answer))
                })
                .collect::<Result<BTreeMap<_, _>, _>>()?
                .into_iter()
                .collect();
            let redacted_question_ids = required_field(&payload, "secret_answer_ids")?
                .as_array()
                .ok_or_else(|| {
                    ApplicationError::known_internal("Agent secret-answer projection is invalid")
                })?
                .iter()
                .map(|value| {
                    value.as_str().map(str::to_string).ok_or_else(|| {
                        ApplicationError::known_internal("Agent secret-answer identity is invalid")
                    })
                })
                .collect::<Result<Vec<_>, _>>()?;
            Ok(AgentItemContent::InputResponse(
                super::application::AgentInputInteraction {
                    request_state: row.request_state.clone(),
                    call_id: row.turn_call_id,
                    interaction: AgentQuestionResponse {
                        request_id,
                        answers,
                        redacted_question_ids,
                        public_text: string_field(&payload, "content", true)?,
                    },
                },
            ))
        }
        _ => Err(ApplicationError::known_internal(
            "Manual Agent response kind is invalid",
        )),
    }
}

fn project_attachments(payload: &Value) -> Result<Vec<Value>, ApplicationError> {
    let Some(attachments) = payload.get("attachments") else {
        return Ok(Vec::new());
    };
    let attachments = attachments
        .as_array()
        .ok_or_else(|| ApplicationError::known_internal("Agent message attachments are invalid"))?;
    Ok(attachments.clone())
}

fn required_field<'a>(payload: &'a Value, field: &str) -> Result<&'a Value, ApplicationError> {
    payload.get(field).ok_or_else(|| {
        ApplicationError::known_internal(format!("Stored Agent item is missing {field:?}"))
    })
}

fn string_field(
    payload: &Value,
    field: &str,
    allow_empty: bool,
) -> Result<String, ApplicationError> {
    let value = required_field(payload, field)?.as_str().ok_or_else(|| {
        ApplicationError::known_internal(format!("Agent item {field:?} is invalid"))
    })?;
    if !allow_empty && value.is_empty() {
        return Err(ApplicationError::known_internal(format!(
            "Agent item {field:?} is empty"
        )));
    }
    Ok(value.to_string())
}

fn optional_string_field(payload: &Value, field: &str) -> Result<Option<String>, ApplicationError> {
    match payload.get(field) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(value)) => Ok(Some(value.clone())),
        Some(_) => Err(ApplicationError::known_internal(format!(
            "Agent item {field:?} is invalid"
        ))),
    }
}

fn bool_field(payload: &Value, field: &str) -> Result<bool, ApplicationError> {
    required_field(payload, field)?
        .as_bool()
        .ok_or_else(|| ApplicationError::known_internal(format!("Agent item {field:?} is invalid")))
}

fn application_store_error(error: StoreError) -> ApplicationError {
    super::application::application_store_error(error)
}

#[cfg(test)]
mod tests {
    use chrono::Utc;

    use super::*;

    fn row(kind: &str, payload: Value) -> session_agent_items::VisibleAgentItemRow {
        session_agent_items::VisibleAgentItemRow {
            id: Uuid::new_v4(),
            sequence: 1,
            turn_id: Some(Uuid::new_v4()),
            turn_call_id: Some(Uuid::new_v4()),
            pending_request_id: Some(Uuid::new_v4()),
            receipt_id: None,
            directive_id: None,
            tool_call_state: None,
            request_state: None,
            sender_display_name: None,
            pending_ordinal: Some(1),
            pending_total: Some(1),
            kind: kind.to_string(),
            payload,
            created_at: Utc::now(),
        }
    }

    #[test]
    fn only_successful_run_planning_requests_navigation() {
        let run_id = Uuid::new_v4();
        for (name, is_error, expected) in [
            ("athena_run_plan", false, Some(run_id)),
            ("athena_run_plan", true, None),
            ("athena_run_control", false, None),
            ("athena_run_control", true, None),
            ("athena_run_get", false, None),
        ] {
            let payload = serde_json::json!({
                "name": name,
                "is_error": is_error,
                "response_payload": { "run_id": run_id },
            });
            assert_eq!(run_target_id(&payload).unwrap(), expected, "{name}");
        }
        assert_eq!(
            run_target_id(&serde_json::json!({
                "name": "athena_run_plan",
                "is_error": false,
                "response_payload": {},
            }))
            .unwrap(),
            None
        );
    }

    #[test]
    fn question_response_redacts_secret_values() {
        let row = row(
            "manual_response",
            serde_json::json!({
                "action": "session_question_response",
                "request_id": "request",
                "answers": {"public": "answer"},
                "secret_answer_ids": ["secret"],
                "content": "Public: answer\nSecret: top secret",
                "public_content": "Public: answer\nSecret: [redacted]",
            }),
        );
        let call_id = row.turn_call_id;
        let item = project_item(Uuid::new_v4(), row).unwrap();
        let AgentItemContent::InputResponse(input) = item.content else {
            panic!("expected input response");
        };
        assert_eq!(input.call_id, call_id);
        let response = input.interaction;
        assert_eq!(
            response.answers,
            vec![(
                "public".to_string(),
                AnswerValue::Single("answer".to_string())
            )]
        );
        assert_eq!(response.public_text, "Public: answer\nSecret: [redacted]");
        assert_eq!(response.redacted_question_ids, vec!["secret"]);
    }

    #[test]
    fn unknown_visible_kind_has_no_generic_escape_hatch() {
        let error = project_item(
            Uuid::new_v4(),
            row("future_internal_event", serde_json::json!({})),
        )
        .expect_err("unknown visible item must fail closed");
        assert_eq!(
            error.failure.message,
            "Visible Agent item kind \"future_internal_event\" has no canonical contract arm"
        );
    }
}
