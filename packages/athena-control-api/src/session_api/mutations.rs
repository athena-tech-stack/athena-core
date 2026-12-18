// Request fingerprints retain their original `chat_id` byte label so a retry
// after the Agent cutover matches the durable idempotency ledger. This is not wire JSON.
use athena_core_control::SessionQuestionAnswerValue;
use athena_core_control_service::store::{
    message_attachments::{parse_attachment_inputs, AGENT_MESSAGE_TOO_LARGE},
    session_ingress::{
        IngestInterrupt, IngestManualResponse, IngestUserMessage, SessionManualResponse,
    },
    StoreError,
};

use crate::run_api::{ApplicationError, RunCaller};

use super::application::{canonical_digest, session_mutation_error, validate_idempotency_key};
use super::reads::principal;
use super::{
    AgentInterruptReceipt, AgentMessageReceipt, AgentRequestResponse, AgentRequestResponseReceipt,
    AnswerValue, InterruptAgentCommand, RespondToAgentRequestCommand, SendMessageCommand,
    SessionApplication,
};

pub(crate) use athena_core_control_service::store::message_attachments::MAX_INLINE_AGENT_MESSAGE_BYTES;

fn normalize_message_attachments(
    attachments: Vec<serde_json::Value>,
) -> Result<Vec<athena_proto::session::v1::MessageAttachmentInput>, ApplicationError> {
    parse_attachment_inputs(attachments).map_err(|error| {
        ApplicationError::known_invalid("invalid_attachment", "attachments", error)
    })
}

impl SessionApplication {
    pub(crate) async fn interrupt_agent(
        &self,
        caller: &RunCaller,
        command: InterruptAgentCommand,
    ) -> Result<AgentInterruptReceipt, ApplicationError> {
        validate_idempotency_key(&command.idempotency_key)?;
        let reason = command
            .reason
            .map(|reason| reason.trim().to_string())
            .filter(|reason| !reason.is_empty());
        let request_digest = canonical_digest(serde_json::json!({
            "chat_id": command.agent_id,
            "reason": reason,
        }))?;
        let outcome = self
            .store
            .ingest_interrupt(IngestInterrupt {
                transcript_id: command.agent_id,
                principal: principal(caller),
                idempotency_key: command.idempotency_key,
                request_digest,
                reason,
            })
            .await
            .map_err(session_mutation_error)?;
        if !outcome.idempotent_replay {
            crate::sessions_read::publish_session_state(
                &self.store,
                &self.gateway,
                outcome.session_id,
                command.agent_id,
            )
            .await;
        }
        Ok(AgentInterruptReceipt {
            agent_id: command.agent_id,
            directive_id: outcome.directive_id,
            event_id: outcome.event_id,
            accepted_at: outcome.accepted_at,
            had_active_work: outcome.had_active_work,
            agent_status: outcome.transcript_status,
        })
    }

    pub(crate) async fn send_message(
        &self,
        caller: &RunCaller,
        command: SendMessageCommand,
    ) -> Result<AgentMessageReceipt, ApplicationError> {
        validate_idempotency_key(&command.idempotency_key)?;
        let attachments = normalize_message_attachments(command.attachments)?;
        let attachment_identity = attachments
            .iter()
            .map(athena_core_control_service::store::message_attachments::input_to_native)
            .collect::<Result<Vec<_>, _>>()
            .map_err(ApplicationError::known_internal)?;
        if command.text.trim().is_empty() && attachments.is_empty() {
            return Err(ApplicationError::known_invalid(
                "required",
                "text",
                "text or attachments must be non-empty",
            ));
        }
        let mut message_payload = serde_json::json!({ "content": &command.text });
        if !attachments.is_empty() {
            message_payload["attachments"] = serde_json::json!(attachment_identity);
        }
        let encoded_message_bytes = serde_json::to_vec(&message_payload)
            .map_err(|error| {
                ApplicationError::known_internal(format!("message encoding failed: {error}"))
            })?
            .len();
        if encoded_message_bytes > MAX_INLINE_AGENT_MESSAGE_BYTES {
            return Err(ApplicationError::known_invalid(
                "message_too_large",
                "text",
                AGENT_MESSAGE_TOO_LARGE,
            ));
        }
        let request_digest = canonical_digest(serde_json::json!({
            "chat_id": command.agent_id,
            "text": command.text,
            "attachments": attachment_identity,
        }))?;
        // Session ID is durable Agent geometry, not caller input.
        let session_id = sqlx::query_scalar!(
            "SELECT session_id FROM session_transcripts WHERE id = $1",
            command.agent_id
        )
        .fetch_optional(self.store.pool())
        .await
        .map_err(super::application::store_error)?
        .ok_or_else(|| ApplicationError::known_not_found("Agent", command.agent_id))?;
        let outcome = self
            .store
            .ingest_user_message(IngestUserMessage {
                session_id,
                transcript_id: command.agent_id,
                principal: principal(caller),
                idempotency_key: command.idempotency_key,
                request_digest,
                content: command.text,
                attachments,
            })
            .await
            .map_err(message_admission_error)?;
        if !outcome.idempotent_replay {
            crate::sessions_read::publish_transcript_item(
                &self.store,
                &self.gateway,
                command.agent_id,
                outcome.transcript_item_id,
            )
            .await;
            crate::sessions_read::publish_user_message_directive(
                &self.store,
                &self.gateway,
                command.agent_id,
                outcome.directive_id,
                outcome.event_id,
            )
            .await;
            crate::sessions_read::publish_session_state(
                &self.store,
                &self.gateway,
                session_id,
                command.agent_id,
            )
            .await;
        }
        let origin = outcome.submission_origin.ok_or_else(|| {
            ApplicationError::outcome_unknown_from_status(
                axum::http::StatusCode::INTERNAL_SERVER_ERROR,
                "Agent message receipt has no submission origin",
            )
        })?;
        Ok(AgentMessageReceipt {
            id: outcome.directive_id,
            agent_id: command.agent_id,
            accepted_at: outcome.accepted_at,
            origin,
        })
    }

    pub(crate) async fn respond_to_agent_request(
        &self,
        caller: &RunCaller,
        command: RespondToAgentRequestCommand,
    ) -> Result<AgentRequestResponseReceipt, ApplicationError> {
        validate_idempotency_key(&command.idempotency_key)?;
        if !matches!(caller, RunCaller::Human { .. } | RunCaller::McpRepl(_)) {
            return Err(ApplicationError::known_forbidden(
                "Only the human owner can respond to Agent requests",
            ));
        }
        let request_id = command.request_id.trim().to_string();
        if request_id.is_empty() {
            return Err(ApplicationError::known_invalid(
                "required",
                "request_id",
                "request_id must be non-empty",
            ));
        }
        let response_digest = match &command.response {
            AgentRequestResponse::Approve => serde_json::json!({"kind": "approve"}),
            AgentRequestResponse::Reject => serde_json::json!({"kind": "reject"}),
            AgentRequestResponse::Answers(answers) => serde_json::json!({
                "kind": "answers",
                "answers": answers.iter().map(|(id, answer)| {
                    let value = match answer {
                        AnswerValue::Single(value) => serde_json::json!({
                            "kind": "single",
                            "value": value,
                        }),
                        AnswerValue::Multiple(values) => serde_json::json!({
                            "kind": "multiple",
                            "values": values,
                        }),
                    };
                    (id.clone(), value)
                }).collect::<serde_json::Map<_, _>>(),
            }),
        };
        let request_digest = canonical_digest(serde_json::json!({
            "chat_id": command.agent_id,
            "request_id": request_id,
            "response": response_digest,
        }))?;
        let session_id = sqlx::query_scalar!(
            "SELECT session_id FROM session_transcripts WHERE id = $1",
            command.agent_id
        )
        .fetch_optional(self.store.pool())
        .await
        .map_err(super::application::store_error)?
        .ok_or_else(|| ApplicationError::known_not_found("Agent", command.agent_id))?;
        let response = match command.response {
            AgentRequestResponse::Approve => SessionManualResponse::PermissionRequest {
                request_id: request_id.clone(),
                approved: true,
            },
            AgentRequestResponse::Reject => SessionManualResponse::PermissionRequest {
                request_id: request_id.clone(),
                approved: false,
            },
            AgentRequestResponse::Answers(answers) => {
                let answers = answers
                    .into_iter()
                    .map(|(id, answer)| {
                        let answer = match answer {
                            AnswerValue::Single(value) => SessionQuestionAnswerValue::Single(value),
                            AnswerValue::Multiple(values) => {
                                SessionQuestionAnswerValue::Multiple(values)
                            }
                        };
                        (id, answer)
                    })
                    .collect();
                SessionManualResponse::SessionQuestion {
                    request_id: request_id.clone(),
                    answers,
                }
            }
        };
        let outcome = self
            .store
            .ingest_manual_response(IngestManualResponse {
                session_id,
                transcript_id: command.agent_id,
                principal: principal(caller),
                idempotency_key: command.idempotency_key,
                request_digest,
                response,
            })
            .await
            .map_err(session_mutation_error)?;
        if !outcome.idempotent_replay {
            crate::sessions_read::publish_transcript_item(
                &self.store,
                &self.gateway,
                command.agent_id,
                outcome.transcript_item_id,
            )
            .await;
            crate::sessions_read::publish_session_state(
                &self.store,
                &self.gateway,
                session_id,
                command.agent_id,
            )
            .await;
        }
        Ok(AgentRequestResponseReceipt {
            id: outcome.directive_id,
            agent_id: command.agent_id,
            request_id,
            accepted_at: outcome.accepted_at,
        })
    }
}

fn message_admission_error(error: StoreError) -> ApplicationError {
    if matches!(&error, StoreError::Validation(message) if message == AGENT_MESSAGE_TOO_LARGE) {
        return ApplicationError::known_invalid(
            "message_too_large",
            "text",
            AGENT_MESSAGE_TOO_LARGE,
        );
    }
    // Once atomic ingress is dispatched, a database error cannot prove that
    // the idempotency ledger commit was not applied. Exact-key replay resolves
    // the outcome. Reads before this call keep their normal known failures.
    session_mutation_error(error)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn message_admission_accepts_only_the_canonical_attachment_union() {
        let attachment = serde_json::json!({
            "type": "artifact",
            "artifactId": "00000000-0000-4000-8000-000000000001",
        });
        assert_eq!(
            athena_core_control_service::store::message_attachments::input_to_native(
                &normalize_message_attachments(vec![attachment.clone()])
                    .expect("canonical attachment")[0]
            )
            .unwrap(),
            attachment
        );

        let mut forged = attachment;
        forged["artifactName"] = serde_json::json!("caller-chosen label");
        assert_eq!(
            normalize_message_attachments(vec![forged])
                .unwrap_err()
                .failure
                .code,
            "invalid_attachment"
        );

        let error = normalize_message_attachments(vec![serde_json::json!({
            "artifact_id": "artifact-1"
        })])
        .expect_err("noncanonical attachment must be rejected");
        assert_eq!(error.failure.code, "invalid_attachment");
        assert_eq!(error.field_violations[0].field, "attachments");
    }

    #[test]
    fn dispatched_session_database_failures_have_unknown_outcomes() {
        let message_error =
            message_admission_error(StoreError::Database(sqlx::Error::PoolTimedOut));
        assert_eq!(
            message_error.failure.certainty,
            athena_core_control::FailureCertainty::Unknown
        );

        let read_error = crate::session_api::application::application_store_error(
            StoreError::Database(sqlx::Error::PoolTimedOut),
        );
        assert_eq!(
            read_error.failure.certainty,
            athena_core_control::FailureCertainty::Known
        );

        let rejected_message = message_admission_error(StoreError::Validation("invalid".into()));
        assert_eq!(
            rejected_message.failure.certainty,
            athena_core_control::FailureCertainty::Known
        );
    }
}
